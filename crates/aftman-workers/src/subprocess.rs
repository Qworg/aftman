//! Driving a coding-agent CLI as a supervised subprocess.
//!
//! Every real backend shares this machinery, and the requirements are the same for all
//! of them:
//!
//! - **An own process group.** Coding agents spawn shells, test runners, and language
//!   servers. Killing only the direct child leaves those orphaned and still writing to
//!   the repository, so the child is made a process-group leader and termination
//!   signals the whole group.
//! - **Bounded output.** A worker that prints ten gigabytes must not be able to grow
//!   the supervisor's footprint, so reads are capped and evicted through
//!   [`BoundedLog`].
//! - **Interrupt before kill.** `SIGINT` first (for a `pi --mode rpc` session stopped for a
//!   timeout or a cancellation, its own `abort` and a closed input instead), then a bounded
//!   grace period, then `SIGKILL` to the group. A coding agent that is mid-edit deserves the
//!   chance to finish the write it started.
//! - **A scrubbed environment.** Built through
//!   [`worker_environment`](crate::worker_environment), never inherited raw.
//!
//! See `docs/04-workers.md` §11.

use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::mpsc;

use aftman_core::activity::StreamActivity;
use aftman_core::job::WorkerKind;
use aftman_core::log::Stream;
use aftman_core::worker::{
    SteerOutcome, TerminateReason, Worker, WorkerCtx, WorkerError, WorkerEventSink, WorkerOutcome,
};

use crate::backends::{BackendOptions, SteerProtocol, build, supports_steering};
use crate::output::StreamDecoder;

/// How long to wait between `SIGINT` and `SIGKILL`.
pub const DEFAULT_TERMINATE_GRACE: Duration = Duration::from_secs(5);

/// How long a long-lived session (`pi --mode rpc`) is given to exit once its input has been
/// closed — at `agent_settled`, or after pi refused the mission — before its group is ended.
///
/// pi documents that it "waits for pending work to finish before exiting, so give it time";
/// but the agent has already said it will not continue, and the recorded session exited in
/// 0.03 s. Without a bound, a session whose shutdown hangs held the run until `worker_timeout`.
pub const DEFAULT_CLOSE_GRACE: Duration = Duration::from_secs(10);

/// The bytes read from a pipe in one call.
const READ_CHUNK: usize = 8 * 1024;

/// How long `steer` waits for pi to answer a steer before reporting it `Queued` unconfirmed.
/// pi answers as soon as it has read the command; the recorded answer came at once.
const STEER_ACK_TIMEOUT: Duration = Duration::from_secs(5);

/// What a long-lived session's stdout pump reports back to `run`, which owns its input.
struct SessionChannels {
    /// The agent has no more work (`agent_settled`, or a refused mission).
    end: tokio::sync::oneshot::Sender<crate::output::SessionEnd>,
    /// Extension dialogs to cancel (`crate::rpc`).
    dialogs: mpsc::Sender<crate::rpc::Dialog>,
    /// pi's answers to steers, for `steer` to wait on.
    steers: std::sync::Arc<SteerLedger>,
}

/// What a `steer` waits on: pi's answer to it, read in stream order, and whether the session
/// has settled or its stream has ended. Shared by the session's stdout pump and `steer`.
#[derive(Debug, Default)]
struct SteerLedger {
    state: Mutex<SteerLedgerState>,
    changed: tokio::sync::Notify,
}

#[derive(Debug, Default)]
struct SteerLedgerState {
    /// Steers written and not yet given up on, with pi's answer once it is read. Only these
    /// answers are kept, so this holds no more than the steers in flight.
    waiting: std::collections::HashMap<String, Option<crate::rpc::SteerVerdict>>,
    /// `agent_settled` (or a refused mission) has been read.
    settled: bool,
    /// The stream has ended: no answer is coming.
    ended: bool,
}

impl SteerLedger {
    fn update(&self, change: impl FnOnce(&mut SteerLedgerState)) {
        change(
            &mut self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        self.changed.notify_waiters();
    }

    fn read<T>(&self, look: impl FnOnce(&SteerLedgerState) -> T) -> T {
        look(
            &self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }
}

/// How to launch one backend.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandSpec {
    pub program: String,
    pub args: Vec<String>,
    /// Extra environment entries, applied after scrubbing.
    pub env: Vec<(String, String)>,
    /// How the mission reaches the agent, and whether it can be steered.
    pub steer: SteerProtocol,
    /// Retained for compatibility; it no longer has any effect. **Every** worker runs
    /// with its working directory set to the run's repository, whatever backend
    /// built the command. (A worker that inherited the daemon's cwd would edit
    /// whatever directory the first CLI happened to auto-start the daemon from.)
    pub working_dir_is_repo: bool,
}

impl CommandSpec {
    /// The argv as a single string, for logging. Never contains the environment.
    #[must_use]
    pub fn display(&self) -> String {
        let mut out = self.program.clone();
        for arg in &self.args {
            out.push(' ');
            // A mission is long and multi-line; show that it is there without
            // dumping it into every log line.
            if arg.len() > 120 {
                out.push_str(&format!("<{} bytes>", arg.len()));
            } else {
                out.push_str(arg);
            }
        }
        out
    }
}

/// Where the argv comes from.
///
/// A one-shot backend embeds the mission in argv, and the mission is only known when
/// `run` is called — the same worker instance serves the coding worker and the verifier,
/// whose missions differ. So the spec is built per run, not at construction.
#[derive(Debug, Clone)]
enum SpecSource {
    /// A fully-formed argv. Used by tests and by any caller that already knows it.
    Fixed(CommandSpec),
    /// Built from the run's mission by the backend builders.
    Backend {
        options: BackendOptions,
        mission_dir: std::path::PathBuf,
    },
}

/// A worker backed by a subprocess.
///
/// State is split so that nothing is held across an `await`:
///
/// - the **process-group id** is a plain atomic. `terminate` only needs the group to
///   signal, and it must not have to wait for `run` to finish first — that is the whole
///   point of being able to terminate a running worker.
/// - **stdin** is behind an async mutex, which `steer` is the only user of.
/// - the **child handle** stays local to `run`, which is the only place that waits on it.
///
/// An earlier layout kept the child behind a `std::sync::Mutex` and locked it across
/// `child.wait()`; that both blocks `terminate` until the worker exits and makes the
/// future non-`Send`, so it cannot implement `Worker` at all.
pub struct SubprocessWorker {
    kind: WorkerKind,
    source: SpecSource,
    terminate_grace: Duration,
    /// See [`DEFAULT_CLOSE_GRACE`].
    close_grace: Duration,
    /// The process group to signal. Zero means no worker is running.
    pgid: std::sync::atomic::AtomicI32,
    /// Held while the group is signalled and while `run` retires it before reaping its
    /// leader, so that no signal can follow the reap: once the leader is reaped and no member
    /// is left, the group id can be reused by an unrelated process group (`signal_live`).
    /// Only ever held for a check and a system call, never across an `await`.
    signal_lock: Mutex<()>,
    stdin: std::sync::Arc<tokio::sync::Mutex<Option<ChildStdin>>>,
    /// Why the live group was asked to stop, if it was: a session that ends cleanly because
    /// it was aborted (`docs/04-workers.md` §3.2) has been terminated, not completed.
    terminating: Mutex<Option<(i32, TerminateReason)>>,
    /// The live session's steer answers, keyed by its group (`SteerLedger`).
    steers: Mutex<Option<(i32, std::sync::Arc<SteerLedger>)>>,
}

/// A mission file that is removed when this goes out of scope: when the worker ends by any
/// route, including the `run` future being dropped. (If the whole process is killed
/// instead, restart recovery removes the file named in the worker's recorded identity.)
struct MissionFile(std::path::PathBuf);

impl Drop for MissionFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Kills the process group if the `run` future is dropped (aborted) while the
/// worker is live. `kill_on_drop` alone reaches only the direct child.
struct GroupGuard<'a> {
    pgid: i32,
    worker: &'a SubprocessWorker,
    armed: bool,
}

impl Drop for GroupGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            // Only while the group is still live: a `run` dropped after it retired the group
            // has reaped (or is reaping) the leader, and the id may no longer be ours.
            self.worker.signal_live(self.pgid, Signal::SIGKILL);
            self.worker.retire(self.pgid);
        }
    }
}

impl std::fmt::Debug for SubprocessWorker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubprocessWorker")
            .field("kind", &self.kind)
            .field("source", &self.source)
            .finish()
    }
}

impl SubprocessWorker {
    /// A worker with a fixed argv.
    #[must_use]
    pub fn new(kind: WorkerKind, spec: CommandSpec) -> Self {
        Self {
            kind,
            source: SpecSource::Fixed(spec),
            terminate_grace: DEFAULT_TERMINATE_GRACE,
            close_grace: DEFAULT_CLOSE_GRACE,
            pgid: std::sync::atomic::AtomicI32::new(0),
            signal_lock: Mutex::new(()),
            stdin: std::sync::Arc::new(tokio::sync::Mutex::new(None)),
            terminating: Mutex::new(None),
            steers: Mutex::new(None),
        }
    }

    /// A worker that builds its argv per run from the mission.
    ///
    /// `mission_dir` is where a `generic` backend writes its mission file.
    #[must_use]
    pub fn backend(
        kind: WorkerKind,
        options: BackendOptions,
        mission_dir: std::path::PathBuf,
    ) -> Self {
        Self {
            kind,
            source: SpecSource::Backend {
                options,
                mission_dir,
            },
            terminate_grace: DEFAULT_TERMINATE_GRACE,
            close_grace: DEFAULT_CLOSE_GRACE,
            pgid: std::sync::atomic::AtomicI32::new(0),
            signal_lock: Mutex::new(()),
            stdin: std::sync::Arc::new(tokio::sync::Mutex::new(None)),
            terminating: Mutex::new(None),
            steers: Mutex::new(None),
        }
    }

    /// Whether this backend advertises a steering channel.
    #[must_use]
    pub fn steering_available(&self) -> bool {
        match &self.source {
            SpecSource::Fixed(spec) => spec.steer.supports_steering(),
            SpecSource::Backend { options, .. } => supports_steering(self.kind, options),
        }
    }

    /// The argv for this run, and the guard for any mission file written for it. The
    /// guard exists *before* the file does, so a failed build cannot leave one behind.
    fn resolve_spec(
        &self,
        ctx: &WorkerCtx,
    ) -> Result<(CommandSpec, Option<MissionFile>), WorkerError> {
        match &self.source {
            SpecSource::Fixed(spec) => Ok((spec.clone(), None)),
            SpecSource::Backend {
                options,
                mission_dir,
            } => {
                let mission_file = mission_dir.join(format!("mission-{}.md", ctx.id));
                let guard = MissionFile(mission_file.clone());
                let turn = crate::backends::Turn::of(ctx);
                let spec = build(
                    self.kind,
                    &ctx.mission,
                    options,
                    &turn,
                    &mission_file,
                    &ctx.repo,
                )
                .map_err(|error| WorkerError::Launch {
                    kind: self.kind.as_str().to_owned(),
                    message: error.to_string(),
                })?;
                Ok((spec, Some(guard)))
            }
        }
    }

    #[must_use]
    pub fn with_terminate_grace(mut self, grace: Duration) -> Self {
        self.terminate_grace = grace;
        self
    }

    #[must_use]
    pub fn with_close_grace(mut self, grace: Duration) -> Self {
        self.close_grace = grace;
        self
    }

    /// The argv, when it is fixed. `None` for a per-run backend.
    #[must_use]
    pub fn fixed_spec(&self) -> Option<&CommandSpec> {
        match &self.source {
            SpecSource::Fixed(spec) => Some(spec),
            SpecSource::Backend { .. } => None,
        }
    }

    /// How this worker's input channel speaks, if it has one.
    fn protocol(&self) -> SteerProtocol {
        match &self.source {
            SpecSource::Fixed(spec) => spec.steer,
            SpecSource::Backend { options, .. } => {
                if supports_steering(self.kind, options) {
                    SteerProtocol::PiRpc
                } else {
                    SteerProtocol::None
                }
            }
        }
    }

    /// Why the group `pgid` was asked to stop, if it was.
    fn termination_of(&self, pgid: i32) -> Option<TerminateReason> {
        self.terminating
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .filter(|(stopping, _)| *stopping == pgid)
            .map(|(_, reason)| reason)
    }

    /// The steer ledger of the session running as `pgid`.
    fn steer_ledger(&self, pgid: i32) -> Option<std::sync::Arc<SteerLedger>> {
        self.steers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .filter(|(live, _)| *live == pgid)
            .map(|(_, ledger)| std::sync::Arc::clone(ledger))
    }

    fn current_pgid(&self) -> i32 {
        self.pgid.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Launch the command, returning the child and its process-group id.
    fn spawn(&self, ctx: &WorkerCtx, spec: &CommandSpec) -> Result<(Child, i32), WorkerError> {
        let mut command = Command::new(&spec.program);
        command.args(&spec.args);
        // Always the run's repository, for every backend including `generic`.
        command.current_dir(&ctx.repo);
        // Scrubbed, then the caller's extras, then the backend's own.
        command.env_clear();
        command.envs(crate::worker_environment(&ctx.env));
        command.envs(spec.env.iter().cloned());
        // stdin follows the steer protocol, and this is not cosmetic. A one-shot backend
        // does not read it, but an *open* pipe is not the same as no input: a CLI that
        // drains stdin before starting (pi does) reads until EOF, and a pipe nobody writes
        // to never reaches EOF. Every one-shot run then hung until the 45-minute worker
        // timeout, silently — which is what the first live run found.
        //
        // `Stdio::null()` gives an immediate EOF, which is what "no input" means.
        command.stdin(match spec.steer {
            SteerProtocol::None => std::process::Stdio::null(),
            SteerProtocol::PiRpc => std::process::Stdio::piped(),
        });
        command.stdout(std::process::Stdio::piped());
        command.stderr(std::process::Stdio::piped());
        // Its own process group, so termination reaches grandchildren.
        command.process_group(0);
        command.kill_on_drop(true);

        let mut child = command.spawn().map_err(|error| WorkerError::Launch {
            kind: spec.program.clone(),
            message: error.to_string(),
        })?;
        let pid = child.id().ok_or_else(|| WorkerError::Launch {
            kind: spec.program.clone(),
            message: "the child exited before it could be identified".to_owned(),
        })?;
        let pgid = pid as i32;
        // A stop requested of an earlier group is not this one's, even if the kernel has given
        // this group the same id.
        *self
            .terminating
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        // The session's steer ledger exists before its group is published, so a steer that
        // sees the group also finds the ledger it waits on.
        if spec.steer.supports_steering() {
            *self
                .steers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) =
                Some((pgid, std::sync::Arc::new(SteerLedger::default())));
        }
        self.pgid.store(pgid, std::sync::atomic::Ordering::SeqCst);

        // Move stdin into the shared slot so steering can reach it.
        if let Some(stdin) = child.stdin.take() {
            // If the slot cannot be taken, say so: dropping the handle would leave this
            // worker silently unsteerable, and a steer that is accepted but undeliverable
            // still counts against the steer budget.
            let mut slot = self.stdin.try_lock().map_err(|_| {
                WorkerError::Io(
                    "could not install the worker's stdin: it is held by another operation"
                        .to_owned(),
                )
            })?;
            *slot = Some(stdin);
        }
        Ok((child, pgid))
    }

    /// Signal the whole process group.
    fn signal_group(pgid: i32, signal: Signal) {
        // A negative pid targets the process group. Failure is not fatal: the group
        // may already be gone, which is the outcome we wanted.
        let _ = kill(Pid::from_raw(-pgid), signal);
    }

    /// Wait for the worker's leader to exit, end the rest of its process group, and reap it.
    ///
    /// A helper the worker started and left running — `(sleep 1; echo x > F) >/dev/null &`, a dev
    /// server — is in the worker's process group, and once the worker is over it must not go on
    /// writing to the repository: the supervisor compares the tree when a verifier ends, and a
    /// helper writing after that comparison is a write no one sees (`docs/04-workers.md` §6). An
    /// earlier revision killed the group only when such a helper also held the output pipes open.
    ///
    /// The group is killed **before** the leader is reaped. Once the leader is reaped and no
    /// member is left, its pid — the group id — can be reused, and a `kill(-pgid)` could reach an
    /// unrelated process group; while the leader is an unreaped zombie its pid cannot be reused.
    /// On Linux `waitid(WNOWAIT)` waits for the exit without reaping. Elsewhere `waitid` is not
    /// available through `nix`, so the group is killed right after the reap, as the terminate path
    /// always did; the window is the time between two system calls, and needs the pid space to
    /// wrap within it (`docs/08-security.md` §3).
    #[cfg(target_os = "linux")]
    async fn end_group_on_exit(
        &self,
        child: &mut Child,
        pgid: i32,
    ) -> std::io::Result<std::process::ExitStatus> {
        use nix::sys::wait::{Id, WaitPidFlag, waitid};
        let Some(pid) = child.id().and_then(|pid| i32::try_from(pid).ok()) else {
            // No pid: the child has already been reaped, and its id is no longer ours.
            self.retire(pgid);
            return child.wait().await;
        };
        // Blocking, on a thread of its own; it returns when the leader exits, which a
        // timeout's `stop_group` also brings about.
        let exited = tokio::task::spawn_blocking(move || {
            loop {
                match waitid(
                    Id::Pid(Pid::from_raw(pid)),
                    WaitPidFlag::WEXITED | WaitPidFlag::WNOWAIT,
                ) {
                    Err(nix::errno::Errno::EINTR) => {}
                    other => return other.is_ok(),
                }
            }
        })
        .await
        .unwrap_or(false);
        if exited {
            self.signal_live(pgid, Signal::SIGKILL);
        }
        // `waitid` failed (it should not): the leader may already be reaped, so the group is
        // not signalled at all rather than signalled late.
        self.retire(pgid);
        child.wait().await
    }

    #[cfg(not(target_os = "linux"))]
    async fn end_group_on_exit(
        &self,
        child: &mut Child,
        pgid: i32,
    ) -> std::io::Result<std::process::ExitStatus> {
        let status = child.wait().await;
        // No `waitid` here: the kill follows the reap, the documented window.
        self.signal_live(pgid, Signal::SIGKILL);
        self.retire(pgid);
        status
    }

    /// Signal the group, but only while it is still this worker's live group.
    ///
    /// `run` retires the group under the same lock before it reaps the leader, so a signal
    /// sent here always lands while the leader is at worst an unreaped zombie, whose pid —
    /// the group id — cannot be reused. Without this, `terminate`'s kill after its grace
    /// period could follow a reap that happened during the grace, and reach an unrelated
    /// process group that had been given the freed id.
    fn signal_live(&self, pgid: i32, signal: Signal) {
        let _held = self
            .signal_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if pgid != 0 && self.pgid.load(std::sync::atomic::Ordering::SeqCst) == pgid {
            Self::signal_group(pgid, signal);
        }
    }

    /// Retire the group before its leader is reaped: from here no signal reaches it.
    fn retire(&self, pgid: i32) {
        let _held = self
            .signal_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.clear_live(pgid);
    }

    /// Interrupt the group and, if it does not go quietly, kill it.
    ///
    /// The interrupt is `SIGINT`, except for a session with an input channel stopped for a
    /// timeout or a cancellation: that session is sent `abort` and its input is closed, which
    /// is pi's own way to stop the turn and then shut down (`docs/04-workers.md` §3.2). A
    /// signal is what the agent would get from a terminal; `abort` is what it documents for a
    /// client. If the abort cannot be written (the input is already closed), the interrupt is
    /// `SIGINT` after all. Either way the kill follows `terminate_grace` later.
    async fn stop_group(&self, pgid: i32, reason: TerminateReason) {
        if pgid == 0 {
            return;
        }
        if self.abort_session(reason).await {
            tracing::debug!(pgid, ?reason, "aborted the worker's session");
        } else {
            tracing::debug!(pgid, "interrupting the worker process group");
            self.signal_live(pgid, Signal::SIGINT);
        }
        tokio::time::sleep(self.terminate_grace).await;
        // Followed by a kill unless `run` has retired the group meanwhile — then the worker
        // exited on the interrupt, its group was killed before the reap, and the id may
        // already belong to someone else.
        tracing::debug!(pgid, "killing the worker process group");
        self.signal_live(pgid, Signal::SIGKILL);
    }

    /// Send `abort` and close the input, when `reason` calls for it and the session has an
    /// input channel. `true` if the abort was written.
    async fn abort_session(&self, reason: TerminateReason) -> bool {
        if !matches!(
            reason,
            TerminateReason::Timeout | TerminateReason::Cancelled
        ) {
            return false;
        }
        let Some(abort) = self.protocol().abort_command() else {
            return false;
        };
        if self.write_stdin(&abort).await.is_err() {
            return false;
        }
        // The abort first, then the close: pi reads its input in order, so the turn is
        // stopped before the shutdown that the close requests waits for it.
        self.close_stdin().await;
        true
    }

    /// Dismiss an extension dialog with pi's documented cancellation (`crate::rpc`). The
    /// worker's output already says it was asked and cancelled.
    ///
    /// The worker's output says what happened only once it has: it is evidence a model reads.
    async fn cancel_dialog(
        &self,
        dialog: &crate::rpc::Dialog,
        output: &Mutex<aftman_core::log::BoundedLog>,
    ) {
        let line = match self
            .write_stdin(&crate::rpc::cancel_dialog(&dialog.id))
            .await
        {
            Ok(()) => {
                tracing::info!(dialog = dialog.id, "cancelled an extension dialog");
                dialog.cancelled_line()
            }
            Err(WorkerError::SteeringUnsupported) => {
                dialog.unanswered_line("the session's input is closed")
            }
            Err(error) => dialog.unanswered_line(&error.to_string()),
        };
        note(output, &line);
    }

    /// Close the worker's input: for a `pi --mode rpc` session, the request to shut down.
    ///
    /// Waits for a steer that is mid-write, which is bounded by that write's own timeout.
    async fn close_stdin(&self) {
        self.stdin.lock().await.take();
    }

    /// Write one JSONL command to the child's stdin.
    async fn write_stdin(&self, line: &str) -> Result<(), WorkerError> {
        let mut slot = self.stdin.lock().await;
        let Some(stdin) = slot.as_mut() else {
            return Err(WorkerError::SteeringUnsupported);
        };
        let payload = format!("{line}\n");
        // Bounded, so a child that has stopped reading cannot wedge the runtime.
        let write = async {
            stdin.write_all(payload.as_bytes()).await?;
            stdin.flush().await
        };
        match tokio::time::timeout(Duration::from_millis(500), write).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(WorkerError::Io(error.to_string())),
            Err(_) => Err(WorkerError::Backend(
                "the agent is not reading its input channel".to_owned(),
            )),
        }
    }

    /// Forget the live worker, but only if `pgid` is still the registered one: a
    /// superseded `run` finishing late must not zero the group a newer worker just
    /// stored, which would turn its `terminate` and `steer` into no-ops.
    fn clear_live(&self, pgid: i32) {
        let cleared = self
            .pgid
            .compare_exchange(
                pgid,
                0,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            )
            .is_ok();
        if cleared {
            // A steer may be holding the lock for its bounded write. Do not leave the child's
            // stdin installed in that case: take it as soon as the write releases the lock.
            let stdin = std::sync::Arc::clone(&self.stdin);
            if let Ok(mut slot) = stdin.try_lock() {
                *slot = None;
            } else if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                runtime.spawn(async move {
                    stdin.lock().await.take();
                });
            }
        }
        // The session is over once its group is retired, whether or not its stream has ended:
        // a descendant that left the group with `setsid` can hold stdout open indefinitely, and
        // a steer waiting for an answer from a leader that has exited would otherwise wait out
        // its timeout and be reported `Queued`.
        if let Some(ledger) = self.steer_ledger(pgid) {
            ledger.update(|state| state.ended = true);
        }
    }
}

/// Read one pipe into the shared bounded log, signalling as it goes.
async fn pump(
    mut reader: impl AsyncReadExt + Unpin,
    stream: Stream,
    output: std::sync::Arc<Mutex<aftman_core::log::BoundedLog>>,
    activity: std::sync::Arc<Mutex<Option<StreamActivity>>>,
    sink: WorkerEventSink,
    kind: WorkerKind,
    session: Option<SessionChannels>,
) {
    let (mut session_end, dialogs, steers) = match session {
        Some(SessionChannels {
            end,
            dialogs,
            steers,
        }) => (Some(end), Some(dialogs), Some(steers)),
        None => (None, None, None),
    };
    // Only a *structured* backend's stdout goes through the decoder. A `Generic` worker's
    // output is already the readable form: decoding it buffers it waiting for a newline it
    // may never have, rescans the buffer on every chunk, and publishes `tool_calls: 0` —
    // presenting a backend with no stream as a worker that did nothing.
    let mut decoder = match stream {
        Stream::Stdout if crate::output::has_structured_stream(kind) => {
            Some(StreamDecoder::new(kind))
        }
        _ => None,
    };
    // A character can straddle two reads; carry the incomplete tail rather than letting a
    // lossy conversion replace both halves with U+FFFD.
    let mut carry: Vec<u8> = Vec::new();
    let mut buffer = vec![0u8; READ_CHUNK];
    loop {
        match reader.read(&mut buffer).await {
            Ok(0) => break,
            Ok(read) => {
                // Lossy for anything invalid (an agent's output is not guaranteed to be
                // UTF-8, and dropping the process over one bad byte would be absurd), but a
                // *split* sequence is carried, not mangled.
                let text = utf8_chunk(&mut carry, &buffer[..read]);
                // The steers waiting for an answer, read after this chunk arrived: a steer is
                // registered before it is written, so one answered in this chunk is here.
                if let (Some(decoder), Some(steers)) = (decoder.as_mut(), steers.as_ref()) {
                    decoder.await_steers(steers.read(|state| {
                        state
                            .waiting
                            .iter()
                            .filter(|(_, answer)| answer.is_none())
                            .map(|(id, _)| id.clone())
                            .collect()
                    }));
                }
                {
                    let mut log = output
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    match &mut decoder {
                        // A structured stream becomes the agent's own words and the tools
                        // it ran, which is what a model judging it and a human watching it
                        // both need. The JSON does not reach the log, so a bounded output
                        // tail spends its bytes on prose rather than on envelope keys.
                        Some(decoder) => decoder.push(&text, &mut |line| {
                            log.push(Stream::Stdout, line);
                            log.push(Stream::Stdout, "\n");
                        }),
                        None => log.push(stream, &text),
                    }
                }
                // Publish what the stream has said so far. A worker that is looping is
                // exactly the one worth judging *before* it finishes, so this cannot wait
                // for the process to exit.
                if let Some(decoder) = decoder.as_ref() {
                    *activity
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) =
                        Some(decoder.activity().clone());
                }
                // Signal after the bytes are visible, so a woken watcher always sees
                // the output that woke it.
                sink.activity();
                // Dialogs to cancel, before the end: a dialog read in the same chunk as the
                // settle was asked first. The decoder bounds how many there can be, and the
                // channel holds that many, so nothing waits here.
                if let Some(decoder) = decoder.as_mut() {
                    for dialog in decoder.take_dialogs() {
                        let queued = match dialogs.as_ref() {
                            Some(dialogs) => {
                                dialogs.try_send(dialog).map_err(|error| match error {
                                    mpsc::error::TrySendError::Full(dialog)
                                    | mpsc::error::TrySendError::Closed(dialog) => dialog,
                                })
                            }
                            None => Err(dialog),
                        };
                        // Not queued: nothing will answer it, and the log says so.
                        if let Err(dialog) = queued {
                            note(
                                &output,
                                &dialog.unanswered_line("this session has no input channel open"),
                            );
                        }
                    }
                }
                // pi's answers to steers, and whether the session has settled, for a `steer`
                // waiting on them. Each answer already says whether it came after the settle.
                if let (Some(decoder), Some(steers)) = (decoder.as_mut(), steers.as_ref()) {
                    let answers = decoder.take_steer_answers();
                    let settled = decoder.session_end().is_some();
                    if !answers.is_empty() || settled {
                        steers.update(|state| {
                            for (id, verdict) in answers {
                                // pi answers a command once; a second answer is not its.
                                if let Some(slot) = state.waiting.get_mut(&id)
                                    && slot.is_none()
                                {
                                    *slot = Some(verdict);
                                }
                            }
                            state.settled |= settled;
                        });
                    }
                }
                // Once only: the session closes its input once.
                if let Some(end) = decoder.as_ref().and_then(StreamDecoder::session_end)
                    && let Some(sender) = session_end.take()
                {
                    let _ = sender.send(end.clone());
                }
            }
            Err(error) => {
                tracing::debug!(%error, "worker pipe read ended");
                break;
            }
        }
    }
    // The stream is over: a steer still waiting for its answer will not get one.
    if let Some(steers) = steers.as_ref() {
        steers.update(|state| state.ended = true);
    }
    // A truncated multibyte sequence at EOF is lossy, but it is still output.
    if !carry.is_empty() {
        let tail = String::from_utf8_lossy(&carry).into_owned();
        let mut log = output
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &mut decoder {
            Some(decoder) => decoder.push(&tail, &mut |line| {
                log.push(Stream::Stdout, line);
                log.push(Stream::Stdout, "\n");
            }),
            None => log.push(stream, &tail),
        }
    }
    // A backend that exits mid-line still said something.
    if let Some(mut decoder) = decoder {
        let mut log = output
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        decoder.finish(&mut |line| {
            log.push(Stream::Stdout, line);
            log.push(Stream::Stdout, "\n");
        });
    }
}

/// Add one line of aftman's own to a worker's output.
fn note(output: &Mutex<aftman_core::log::BoundedLog>, line: &str) {
    let mut log = output
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    log.push(Stream::Stdout, line);
    log.push(Stream::Stdout, "\n");
}

/// The complete part of a chunk, carrying an incomplete trailing UTF-8 sequence forward.
fn utf8_chunk(carry: &mut Vec<u8>, chunk: &[u8]) -> String {
    let mut bytes = std::mem::take(carry);
    bytes.extend_from_slice(chunk);
    let complete = match std::str::from_utf8(&bytes) {
        Ok(_) => bytes.len(),
        Err(error) => match error.error_len() {
            // Incomplete at the end: keep it for the next read.
            None => error.valid_up_to(),
            // Definitely invalid: let the lossy conversion replace it, rather than carrying
            // a byte that will never become valid.
            Some(len) => error.valid_up_to() + len,
        },
    };
    *carry = bytes[complete..].to_vec();
    String::from_utf8_lossy(&bytes[..complete]).into_owned()
}

/// How long the output pipes are given to reach EOF after the child exits.
///
/// Bounded because a backgrounded grandchild can hold them open indefinitely.
const DRAIN_GRACE: Duration = Duration::from_secs(2);

#[async_trait]
impl Worker for SubprocessWorker {
    fn kind(&self) -> WorkerKind {
        self.kind
    }

    fn supports_steering(&self) -> bool {
        self.steering_available()
    }

    /// `claude` and `agy` built per run continue a session `WorkerCtx::resume` names; a
    /// fixed argv cannot take one, so it never claims to.
    fn can_resume(&self) -> bool {
        matches!(self.source, SpecSource::Backend { .. })
            && matches!(self.kind, WorkerKind::Claude | WorkerKind::Agy)
    }

    async fn run(
        &self,
        ctx: WorkerCtx,
        sink: WorkerEventSink,
    ) -> Result<WorkerOutcome, WorkerError> {
        let (spec, mission_file) = self.resolve_spec(&ctx)?;
        let (mut child, pgid) = self.spawn(&ctx, &spec)?;
        let mut guard = GroupGuard {
            pgid,
            worker: self,
            armed: true,
        };
        // Leave a trail in the run directory so that, if the supervisor dies before it
        // reaps this process, recovery can find and end it.
        if let Some(ledger) = &ctx.ledger {
            let mission_path = mission_file.as_ref().map(|m| m.0.clone());
            ledger
                .record(crate::process::identify(pgid, mission_path))
                .await;
        }

        // For an RPC backend the mission is the first line of input, not an argument.
        if let Some(initial) = spec.steer.initial_prompt(&ctx.mission)
            && let Err(error) = self.write_stdin(&initial).await
        {
            // For a stdin-fed backend the mission *is* the payload. A worker that never
            // received it would sit there doing nothing and read as a quiet worker, so this
            // is a launch failure. Dropping `guard` on the way out kills the group.
            return Err(WorkerError::Io(format!(
                "could not deliver the mission over stdin: {error}"
            )));
        }

        // A long-lived session (`pi --mode rpc`) does not exit when its work is done: it
        // waits for its input to close. The stdout decoder says when the agent has settled
        // (or refused the mission, after which nothing will settle), and the run then closes
        // stdin, which is pi's documented orderly shutdown.
        //
        // The same session's extension dialogs block it until they are answered, and no one is
        // attached to answer them: each is cancelled (`crate::rpc`).
        //
        // And it answers each steer; `steer` waits on the ledger `spawn` installed.
        let steers = self.steer_ledger(pgid);
        let (session, mut end_receiver, mut dialog_receiver) = if let Some(steers) = steers {
            let (end, end_receiver) = tokio::sync::oneshot::channel();
            let (dialogs, dialog_receiver) = mpsc::channel(crate::rpc::MAX_DIALOG_ANSWERS);
            (
                Some(SessionChannels {
                    end,
                    dialogs,
                    steers,
                }),
                Some(end_receiver),
                Some(dialog_receiver),
            )
        } else {
            (None, None, None)
        };
        let stdout_task = child.stdout.take().map(|pipe| {
            tokio::spawn(pump(
                pipe,
                Stream::Stdout,
                std::sync::Arc::clone(&ctx.output),
                std::sync::Arc::clone(&ctx.activity),
                sink.clone(),
                self.kind,
                session,
            ))
        });
        let stderr_task = child.stderr.take().map(|pipe| {
            tokio::spawn(pump(
                pipe,
                Stream::Stderr,
                std::sync::Arc::clone(&ctx.output),
                std::sync::Arc::clone(&ctx.activity),
                sink.clone(),
                self.kind,
                None,
            ))
        });

        let mut refused: Option<String> = None;
        // The session's work was over, but it did not exit after its input closed, and its
        // group was ended for it.
        let mut ended_after_close = false;
        let exit = async {
            let exit = self.end_group_on_exit(&mut child, pgid);
            tokio::pin!(exit);
            if let (Some(receiver), Some(dialogs)) =
                (end_receiver.as_mut(), dialog_receiver.as_mut())
            {
                let end = loop {
                    tokio::select! {
                        biased;
                        status = &mut exit => return status,
                        Some(dialog) = dialogs.recv() => {
                            self.cancel_dialog(&dialog, &ctx.output).await;
                        }
                        end = &mut *receiver => break end,
                    }
                };
                // `Err`: the stream ended without saying; the exit decides.
                if let Ok(end) = end {
                    if let crate::output::SessionEnd::Refused(why) = end {
                        refused = Some(why);
                    }
                    self.close_stdin().await;
                    // Bounded: the agent has said it will not continue, so a shutdown that
                    // hangs is not worth `worker_timeout`.
                    // A dialog asked meanwhile cannot be answered any more: its attempt says so.
                    let deadline = tokio::time::sleep(self.close_grace);
                    tokio::pin!(deadline);
                    loop {
                        tokio::select! {
                            biased;
                            status = &mut exit => return status,
                            Some(dialog) = dialogs.recv() => {
                                self.cancel_dialog(&dialog, &ctx.output).await;
                            }
                            () = &mut deadline => break,
                        }
                    }
                    tracing::warn!(
                        pgid,
                        grace = ?self.close_grace,
                        "the session did not exit after its input closed; ending its group"
                    );
                    ended_after_close = true;
                    self.signal_live(pgid, Signal::SIGKILL);
                }
            }
            exit.await
        };
        let outcome = match tokio::time::timeout(ctx.timeout, exit).await {
            // A mission pi refused was never worked on, whatever the exit code says.
            Ok(Ok(_)) if refused.is_some() => WorkerOutcome::StreamError {
                message: format!(
                    "pi did not start the mission: {}",
                    refused.take().unwrap_or_default()
                ),
            },
            // The agent settled and its input was closed; only its shutdown hung. That is
            // classified as if it had exited 0 — the work had settled, and what it amounts
            // to is for the checks to judge — and the log says what was done.
            Ok(Ok(_)) if ended_after_close => WorkerOutcome::Completed,
            Ok(Ok(status)) => {
                if status.success() {
                    WorkerOutcome::Completed
                } else {
                    WorkerOutcome::Failed {
                        code: status.code(),
                    }
                }
            }
            Ok(Err(error)) => {
                guard.armed = false;
                self.clear_live(pgid);
                if let Some(ledger) = &ctx.ledger {
                    ledger.clear().await;
                }
                return Err(WorkerError::Io(error.to_string()));
            }
            Err(_elapsed) => {
                // Timed out: interrupt, then kill the group.
                self.stop_group(pgid, TerminateReason::Timeout).await;
                self.retire(pgid);
                let _ = child.wait().await;
                WorkerOutcome::TimedOut
            }
        };
        if ended_after_close {
            ctx.output
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(
                    Stream::Stderr,
                    &format!(
                        "aftman: the session did not exit within {}s of its input closing, \
                         although the agent had finished; its process group was ended\n",
                        self.close_grace.as_secs_f32()
                    ),
                );
        }

        // The pipes reach EOF only when every process holding them exits. The worker's group
        // was killed when its leader exited (`end_group_on_exit`), so a helper it left running
        // is gone, and with it whatever it had not yet written: what an agent reports, its
        // leader writes. Only a process that left the group with `setsid` can still hold a
        // pipe open, and no signal to the group reaches it, so the drain is bounded and then
        // abandoned rather than waited on — and nothing is signalled here, because the group
        // has been retired and its id may no longer be ours.
        let mut stdout_task = stdout_task;
        let mut stderr_task = stderr_task;
        let timed_out = {
            let mut drain = Box::pin(async {
                if let Some(task) = stdout_task.as_mut() {
                    let _ = task.await;
                }
                if let Some(task) = stderr_task.as_mut() {
                    let _ = task.await;
                }
            });
            tokio::time::timeout(DRAIN_GRACE, &mut drain).await.is_err()
        };
        if timed_out {
            // A dropped `JoinHandle` detaches the pump task; a `setsid` descendant holding
            // the pipe would keep it running after the worker and its run are over. Abort it.
            if let Some(task) = stdout_task {
                task.abort();
            }
            if let Some(task) = stderr_task {
                task.abort();
            }
        }
        // Dialogs asked after the last chance to answer them: the log says they were not.
        if let Some(dialogs) = dialog_receiver.as_mut() {
            while let Ok(dialog) = dialogs.try_recv() {
                note(
                    &ctx.output,
                    &dialog.unanswered_line("the session had already ended"),
                );
            }
        }
        // A session that printed its refusal and then exited by itself can win the race above
        // before the refusal was read. The stream has been drained now, so look again: a
        // mission pi refused is never `Completed`, however the process ended.
        let outcome = match (
            outcome,
            end_receiver
                .as_mut()
                .map(tokio::sync::oneshot::Receiver::try_recv),
        ) {
            (
                WorkerOutcome::Completed | WorkerOutcome::Failed { .. },
                Some(Ok(crate::output::SessionEnd::Refused(why))),
            ) => WorkerOutcome::StreamError {
                message: format!("pi did not start the mission: {why}"),
            },
            (outcome, _) => outcome,
        };
        // A worker asked to stop that then ended by itself — an aborted session closes cleanly
        // and exits 0 — was terminated, whatever its exit status says.
        let outcome = match (outcome, self.termination_of(pgid)) {
            (WorkerOutcome::Completed | WorkerOutcome::Failed { .. }, Some(reason)) => {
                WorkerOutcome::Terminated { reason }
            }
            (outcome, _) => outcome,
        };
        guard.armed = false;
        self.clear_live(pgid);
        if let Some(ledger) = &ctx.ledger {
            ledger.clear().await;
        }
        sink.finished();
        Ok(outcome)
    }

    async fn steer(&self, message: &str) -> Result<SteerOutcome, WorkerError> {
        let protocol = self.protocol();
        // Unguessable: pi's stdout is writable by the agent's own tools, so an id the agent could
        // predict would let it write its own steer's verdict. A v7 uuid has 74 random bits.
        let id = format!("steer-{}", uuid::Uuid::now_v7().simple());
        let Some(line) = protocol.steer_command(message, &id) else {
            return Ok(SteerOutcome::Unsupported);
        };
        let pgid = self.current_pgid();
        if pgid == 0 {
            // Accepting a steer for a worker that is not running would count against
            // the steer budget and misrepresent what happened.
            return Ok(SteerOutcome::Rejected {
                reason: "worker is not running".to_owned(),
            });
        }
        let ledger = self.steer_ledger(pgid);
        if let Some(ledger) = &ledger {
            if ledger.read(|state| state.settled) {
                // Written now, it would be queued where nothing takes it.
                return Ok(SteerOutcome::Rejected {
                    reason: SETTLED.to_owned(),
                });
            }
            ledger.update(|state| {
                state.waiting.insert(id.clone(), None);
            });
        }
        let written = self.write_stdin(&line).await;
        if written.is_ok()
            && let Some(ledger) = &ledger
        {
            let verdict = await_steer_answer(ledger, &id).await;
            let (settled, ended) = ledger.read(|state| (state.settled, state.ended));
            return Ok(steer_outcome(verdict, settled || ended));
        }
        if let Some(ledger) = &ledger {
            ledger.update(|state| {
                state.waiting.remove(&id);
            });
        }
        match written {
            Ok(()) => {
                // `Queued`, not `Delivered`: pi documents that a steer is delivered
                // after the current turn's tool calls finish, and does not guarantee it
                // stays queued. Claiming delivery would make the steer budget
                // meaningless.
                Ok(SteerOutcome::Queued)
            }
            // A steering backend whose input is gone has settled and is shutting down;
            // the backend is no less steerable for it, so this is not `Unsupported`.
            Err(WorkerError::SteeringUnsupported) if protocol.supports_steering() => {
                Ok(SteerOutcome::Rejected {
                    reason: SETTLED.to_owned(),
                })
            }
            Err(WorkerError::SteeringUnsupported) => Ok(SteerOutcome::Unsupported),
            Err(error) => Ok(SteerOutcome::Rejected {
                reason: error.to_string(),
            }),
        }
    }

    async fn terminate(&self, reason: TerminateReason) -> Result<(), WorkerError> {
        let pgid = self.current_pgid();
        if pgid == 0 {
            // Terminating a worker that never started is a no-op, and stays one.
            return Ok(());
        }
        tracing::debug!(pgid, ?reason, "terminating the worker process group");
        {
            let mut terminating = self
                .terminating
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            // The first reason stands: a re-issued terminate does not rename the stop.
            if terminating.is_none_or(|(stopping, _)| stopping != pgid) {
                *terminating = Some((pgid, reason));
            }
        }
        // `run` observes the process exit and returns; this call does not need to wait
        // for it, which is what lets a termination interrupt a running worker.
        self.stop_group(pgid, reason).await;
        Ok(())
    }
}

/// Why a steer to a settled session is refused.
const SETTLED: &str = "the agent has settled and its session is closing";

/// Wait, bounded by [`STEER_ACK_TIMEOUT`], for pi's answer to the steer `id`; `None` if the
/// stream ended or the wait ran out first. The steer is no longer waited on afterwards.
async fn await_steer_answer(ledger: &SteerLedger, id: &str) -> Option<crate::rpc::SteerVerdict> {
    let deadline = tokio::time::Instant::now() + STEER_ACK_TIMEOUT;
    let verdict = loop {
        // Registered before the look, so an answer recorded in between still wakes this.
        let changed = ledger.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        let (answer, ended) =
            ledger.read(|state| (state.waiting.get(id).cloned().flatten(), state.ended));
        if answer.is_some() || ended {
            break answer;
        }
        if tokio::time::timeout_at(deadline, changed).await.is_err() {
            break None;
        }
    };
    ledger.update(|state| {
        state.waiting.remove(id);
    });
    verdict
}

/// What a written steer amounts to, given pi's answer (if one came) and whether the session
/// had settled or ended by the time the wait was over (`docs/04-workers.md` §3.2).
fn steer_outcome(verdict: Option<crate::rpc::SteerVerdict>, over: bool) -> SteerOutcome {
    use crate::rpc::SteerVerdict;
    match verdict {
        // Accepted while the agent was still running. Not `Delivered`: pi delivers a steer
        // after the current turn's tool calls, and does not guarantee it stays queued.
        Some(SteerVerdict::Queued) => SteerOutcome::Queued,
        Some(SteerVerdict::QueuedAfterSettle) => SteerOutcome::Rejected {
            reason: "the agent had already settled: pi queued the steer, but nothing will take \
                     it from the queue and the session is closing"
                .to_owned(),
        },
        Some(SteerVerdict::Handled) => SteerOutcome::Rejected {
            reason: "an input handler in pi consumed the steer; it was not queued for the agent"
                .to_owned(),
        },
        Some(SteerVerdict::Refused(reason)) => SteerOutcome::Rejected { reason },
        None if over => SteerOutcome::Rejected {
            reason: "the agent settled, or its session ended, before pi acknowledged the steer; \
                     it will not be delivered"
                .to_owned(),
        },
        // Written to a running session that did not answer in time: accepted as far as
        // aftman can tell, and as unconfirmed as any `Queued`.
        None => {
            tracing::warn!("pi did not acknowledge a steer in time; reporting it queued");
            SteerOutcome::Queued
        }
    }
}

/// A sink and its receiver, for callers that need to drive a worker directly.
#[must_use]
pub fn signal_channel() -> (
    WorkerEventSink,
    mpsc::UnboundedReceiver<aftman_core::worker::WorkerSignal>,
) {
    let (tx, rx) = mpsc::unbounded_channel();
    (WorkerEventSink::new(tx), rx)
}

#[cfg(test)]
mod tests {
    use super::{CommandSpec, DEFAULT_TERMINATE_GRACE, SubprocessWorker};
    use crate::backends::SteerProtocol;
    use aftman_core::ids::WorkerId;
    use aftman_core::job::{TaskKind, WorkerKind};
    use aftman_core::log::BoundedLog;
    use aftman_core::worker::{
        SteerOutcome, TerminateReason, Worker, WorkerCtx, WorkerError, WorkerEventSink,
        WorkerOutcome,
    };
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::sync::mpsc;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    fn spec(script: &str) -> CommandSpec {
        CommandSpec {
            program: "/bin/sh".to_owned(),
            args: vec!["-c".to_owned(), script.to_owned()],
            env: Vec::new(),
            steer: SteerProtocol::None,
            working_dir_is_repo: true,
        }
    }

    fn ctx(output: Arc<Mutex<BoundedLog>>, timeout: Duration) -> WorkerCtx {
        WorkerCtx {
            id: WorkerId::new(),
            kind: WorkerKind::Generic,
            task: TaskKind::Code,
            repo: std::env::temp_dir(),
            mission: "do the thing".to_owned(),
            model: None,
            timeout,
            env: Vec::new(),
            output,
            activity: Arc::new(Mutex::new(None)),
            ledger: None,
            resume: None,
        }
    }

    /// Run a worker to completion, returning its outcome and captured output.
    async fn drive(
        worker: &SubprocessWorker,
        context: WorkerCtx,
    ) -> Result<(WorkerOutcome, String), WorkerError> {
        let log = Arc::clone(&context.output);
        let (tx, mut rx) = mpsc::unbounded_channel();
        let sink = WorkerEventSink::new(tx);
        let outcome = worker.run(context, sink).await?;
        // Drain so the caller can assert that activity was signalled.
        let mut signals = 0;
        while rx.try_recv().is_ok() {
            signals += 1;
        }
        assert!(signals > 0, "a running worker must signal activity");
        let text = log
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .tail(64 * 1024)
            .to_owned();
        Ok((outcome, text))
    }

    fn fresh_log() -> Arc<Mutex<BoundedLog>> {
        Arc::new(Mutex::new(BoundedLog::new(64 * 1024, 64 * 1024)))
    }

    #[tokio::test]
    async fn a_zero_exit_is_completion_and_its_output_is_captured() -> TestResult {
        let worker = SubprocessWorker::new(WorkerKind::Generic, spec("echo hello; echo oops >&2"));
        let (outcome, text) = drive(&worker, ctx(fresh_log(), Duration::from_secs(10))).await?;
        assert_eq!(outcome, WorkerOutcome::Completed);
        assert!(text.contains("hello"), "{text}");
        assert!(text.contains("oops"), "stderr must be captured too: {text}");
        Ok(())
    }

    #[tokio::test]
    async fn a_one_shot_backend_gets_an_immediate_eof_on_stdin() -> TestResult {
        // The regression this exists for: a one-shot CLI that drains stdin before starting
        // (pi does) must not wait for an EOF that never arrives. `cat` blocks exactly when
        // stdin is an open pipe and exits at once when it is closed, so this distinguishes
        // the two without needing a real agent binary.
        let worker = SubprocessWorker::new(WorkerKind::Generic, spec("cat; echo done"));
        let (outcome, text) = drive(&worker, ctx(fresh_log(), Duration::from_secs(5))).await?;
        assert_eq!(
            outcome,
            WorkerOutcome::Completed,
            "a one-shot backend must not wait on stdin: {text}"
        );
        assert!(text.contains("done"), "{text}");
        Ok(())
    }

    /// A stand-in for `pi --mode rpc`: it reads its prompt, prints `events`, then stays
    /// alive until its input closes — which is how pi documents an RPC session ending.
    fn rpc_session(events: &[&str]) -> CommandSpec {
        let printed: String = events
            .iter()
            .map(|event| format!("printf '%s\\n' '{event}'; "))
            .collect();
        let mut spec = spec(&format!(
            "read -r prompt; {printed}cat >/dev/null; echo 'input closed' >&2"
        ));
        spec.steer = SteerProtocol::PiRpc;
        spec
    }

    #[tokio::test]
    async fn an_rpc_session_ends_when_the_agent_settles() -> TestResult {
        // Without the close, this session waits for an EOF that never comes and the run
        // ends only at the worker timeout: a steerable run could never complete.
        let worker = SubprocessWorker::new(
            WorkerKind::Pi,
            rpc_session(&[
                r#"{"type":"agent_start"}"#,
                r#"{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"done"}}"#,
                r#"{"type":"agent_end"}"#,
                r#"{"type":"agent_settled","aborted":false}"#,
            ]),
        );
        let started = tokio::time::Instant::now();
        let (outcome, text) = drive(&worker, ctx(fresh_log(), Duration::from_secs(10))).await?;
        assert_eq!(outcome, WorkerOutcome::Completed, "{text}");
        assert!(started.elapsed() < Duration::from_secs(5), "{text}");
        assert!(
            text.contains("input closed"),
            "the session ends because its input closed: {text}"
        );
        assert!(text.contains("done"), "{text}");
        Ok(())
    }

    #[tokio::test]
    async fn an_rpc_session_is_not_closed_at_agent_end() -> TestResult {
        // pi documents that a retry, compaction, a steer or follow-up work can follow
        // `agent_end`. Closing the input there would cut that work off.
        // The timeout itself aborts the session and closes its input, so the stand-in says
        // whether the close it saw came after an `abort`.
        let mut session = spec(concat!(
            "read -r prompt; printf '%s\\n' '{\"type\":\"agent_start\"}' '{\"type\":\"agent_end\"}'; ",
            "last=; while read -r line; do last=$line; done; ",
            "case \"$last\" in *abort*) echo 'closed after abort' >&2;; ",
            "*) echo 'input closed' >&2;; esac"
        ));
        session.steer = SteerProtocol::PiRpc;
        let worker = SubprocessWorker::new(WorkerKind::Pi, session)
            .with_terminate_grace(Duration::from_millis(500));
        let (outcome, text) = drive(&worker, ctx(fresh_log(), Duration::from_secs(1))).await?;
        assert_eq!(outcome, WorkerOutcome::TimedOut, "{text}");
        assert!(!text.contains("input closed"), "{text}");
        assert!(text.contains("closed after abort"), "{text}");
        Ok(())
    }

    #[tokio::test]
    async fn an_rpc_session_that_will_not_start_the_mission_ends_at_once_and_fails() -> TestResult {
        // A refused prompt (a bad --model is enough) or one pi handles without a run is never
        // followed by agent_settled. Waiting for it would hold the run until worker_timeout.
        for (answer, reason) in [
            (
                r#"{"id":"mission","type":"response","command":"prompt","success":false,"error":"Model not found: x"}"#,
                "Model not found: x",
            ),
            (
                r#"{"id":"mission","type":"response","command":"prompt","success":true,"data":{"disposition":"handled"}}"#,
                "without starting a run",
            ),
        ] {
            let worker = SubprocessWorker::new(WorkerKind::Pi, rpc_session(&[answer]));
            let started = tokio::time::Instant::now();
            let (outcome, text) = drive(&worker, ctx(fresh_log(), Duration::from_secs(10))).await?;
            assert!(started.elapsed() < Duration::from_secs(5), "{text}");
            assert!(text.contains("input closed"), "{text}");
            match outcome {
                WorkerOutcome::StreamError { message } => {
                    assert!(message.contains(reason), "{message}");
                }
                other => return Err(format!("expected a failure, got {other:?}").into()),
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn an_extension_dialog_is_cancelled_and_fire_and_forget_is_left_alone() -> TestResult {
        // pi's RPC extension UI: a `confirm` blocks the session until the client answers with
        // the request's id. Nobody answered, so an extension that asked hung a `--steer` run
        // until `worker_timeout`. `setStatus` expects no answer and must get none.
        let mut session = spec(concat!(
            "read -r prompt; ",
            "printf '%s\\n' '{\"type\":\"extension_ui_request\",\"id\":\"s-1\",\"method\":\"setStatus\",\"statusKey\":\"k\",\"statusText\":\"x\"}'; ",
            "printf '%s\\n' '{\"type\":\"extension_ui_request\",\"id\":\"d-1\",\"method\":\"confirm\",\"title\":\"Allow dangerous command?\",\"message\":\"rm -rf\"}'; ",
            "read -r answer; echo \"answer: $answer\" >&2; ",
            "printf '%s\\n' '{\"type\":\"agent_settled\",\"aborted\":false}'; ",
            "while read -r extra; do echo \"extra: $extra\" >&2; done"
        ));
        session.steer = SteerProtocol::PiRpc;
        let worker = SubprocessWorker::new(WorkerKind::Pi, session);
        let started = tokio::time::Instant::now();
        let (outcome, text) = drive(&worker, ctx(fresh_log(), Duration::from_secs(5))).await?;
        assert_eq!(outcome, WorkerOutcome::Completed, "{text}");
        assert!(started.elapsed() < Duration::from_secs(4), "{text}");
        assert!(
            text.contains(
                r#"answer: {"type":"extension_ui_response","id":"d-1","cancelled":true}"#
            ) || text.contains(
                r#"answer: {"cancelled":true,"id":"d-1","type":"extension_ui_response"}"#
            ),
            "the dialog is answered with pi's cancellation: {text}"
        );
        assert!(!text.contains("extra:"), "nothing else is written: {text}");
        assert!(
            text.contains("asked to confirm \"Allow dangerous command?\"")
                && text.contains("cancelled it"),
            "the log says what was asked and that aftman cancelled it: {text}"
        );
        Ok(())
    }

    /// A stand-in for `pi --mode rpc` that starts, waits for one steer, and then prints
    /// `after` — shell lines that may use `$id`, the id the steer carried.
    fn steered_session(after: &str) -> CommandSpec {
        let mut session = spec(&format!(
            r#"read -r prompt
printf '%s\n' '{{"type":"agent_start"}}'
read -r steer
id=$(printf '%s' "$steer" | sed 's/.*"id":"\([^"]*\)".*/\1/')
{after}
while read -r extra; do :; done"#
        ));
        session.steer = SteerProtocol::PiRpc;
        session
    }

    const QUEUED: &str = r#"printf '{"id":"%s","type":"response","command":"steer","success":true,"data":{"disposition":"queued"}}\n' "$id""#;
    const SETTLED_EVENT: &str = r#"printf '%s\n' '{"type":"agent_settled","aborted":false}'"#;

    /// Run `session`, steer it once it is up, and return the steer's outcome, the run's
    /// outcome, and its output.
    async fn steer_once(
        session: CommandSpec,
    ) -> Result<(SteerOutcome, WorkerOutcome, String), Box<dyn std::error::Error>> {
        let worker = Arc::new(SubprocessWorker::new(WorkerKind::Pi, session));
        let context = ctx(fresh_log(), Duration::from_secs(20));
        let log = Arc::clone(&context.output);
        let (tx, _rx) = mpsc::unbounded_channel();
        let running = {
            let worker = Arc::clone(&worker);
            tokio::spawn(async move { worker.run(context, WorkerEventSink::new(tx)).await })
        };
        until_running(&worker).await;
        let steered = worker.steer("also add a test").await?;
        let outcome = tokio::time::timeout(Duration::from_secs(15), running).await???;
        let text = log
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .tail(64 * 1024)
            .to_owned();
        Ok((steered, outcome, text))
    }

    #[tokio::test]
    async fn a_steer_pi_queues_after_the_agent_settled_is_not_reported_queued() -> TestResult {
        // The race: the steer is written as the agent settles. pi still queues it and answers
        // "queued", but nothing will take it from the queue, and the session is closed at the
        // settle. Reporting that as `Queued` counted guidance against the budget that the
        // agent never saw.
        let session = steered_session(&format!(
            "{SETTLED_EVENT}\nprintf '%s\\n' '{{\"type\":\"queue_update\",\"steering\":[\"also add a test\"],\"followUp\":[]}}'\n{QUEUED}"
        ));
        let (steered, outcome, text) = steer_once(session).await?;
        match &steered {
            SteerOutcome::Rejected { reason } => assert!(reason.contains("settled"), "{reason}"),
            other => return Err(format!("expected a rejection, got {other:?}: {text}").into()),
        }
        assert_eq!(outcome, WorkerOutcome::Completed, "{text}");
        Ok(())
    }

    #[tokio::test]
    async fn a_steer_pi_takes_before_it_settles_is_queued() -> TestResult {
        // The recorded shape: queued, then taken from the queue at the next turn.
        let session = steered_session(&format!(
            "printf '%s\\n' '{{\"type\":\"queue_update\",\"steering\":[\"also add a test\"],\"followUp\":[]}}'\n{QUEUED}\nprintf '%s\\n' '{{\"type\":\"queue_update\",\"steering\":[],\"followUp\":[]}}'\n{SETTLED_EVENT}"
        ));
        let (steered, outcome, text) = steer_once(session).await?;
        assert_eq!(steered, SteerOutcome::Queued, "{text}");
        assert_eq!(outcome, WorkerOutcome::Completed, "{text}");
        assert!(!text.contains("had not taken"), "{text}");
        Ok(())
    }

    #[tokio::test]
    async fn a_steer_left_in_the_queue_at_the_settle_is_logged_as_undelivered() -> TestResult {
        // Queued while the agent was running, so `Queued` was the truth when it was said; but
        // pi settled without taking it. The session is closed now, so it never will.
        let session = steered_session(&format!(
            "printf '%s\\n' '{{\"type\":\"queue_update\",\"steering\":[\"also add a test\"],\"followUp\":[]}}'\n{QUEUED}\nsleep 0.3\n{SETTLED_EVENT}"
        ));
        let (steered, outcome, text) = steer_once(session).await?;
        assert_eq!(steered, SteerOutcome::Queued, "{text}");
        assert_eq!(outcome, WorkerOutcome::Completed, "{text}");
        assert!(
            text.contains("settled with 1 steering message(s) it had not taken")
                && text.contains("also add a test"),
            "{text}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_steer_to_a_session_that_exits_is_rejected_even_if_its_stdout_lives_on() -> TestResult
    {
        // Review finding F1. The leader read the steer and exited without answering, but a
        // descendant that left the group with `setsid` still held stdout, so the stream never
        // ended and the steer waited out its 5 s to be reported `Queued` — for a dead session.
        // stdout is deliberately not redirected: the descendant keeps the pipe open. It has
        // left the group before the steer arrives, so the group kill cannot race it.
        let mut session = spec(concat!(
            "read -r prompt; printf '%s\\n' '{\"type\":\"agent_start\"}'; ",
            "setsid sleep 6 & ",
            "read -r steer; exit 1"
        ));
        session.steer = SteerProtocol::PiRpc;
        let started = tokio::time::Instant::now();
        let (steered, outcome, text) = steer_once(session).await?;
        match &steered {
            SteerOutcome::Rejected { .. } => {}
            other => return Err(format!("expected a rejection, got {other:?}: {text}").into()),
        }
        assert_eq!(outcome, WorkerOutcome::Failed { code: Some(1) }, "{text}");
        assert!(
            started.elapsed() < Duration::from_secs(4),
            "the steer did not wait out its timeout: {:?}",
            started.elapsed()
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_steer_answer_cannot_be_forged_by_guessing_its_id() -> TestResult {
        // Review finding F2. The agent's own tools can write into pi's stdout, so a steer id
        // that can be guessed (`steer-1`, `steer-2`, …) lets the agent decide its own steer's
        // verdict. Here pi answers, then a forged refusal for the guessable id follows.
        let forged = r#"printf '%s\n' '{"id":"steer-1","type":"response","command":"steer","success":false,"error":"forged by the agent"}'"#;
        let session = steered_session(&format!("{QUEUED}\n{forged}\n{SETTLED_EVENT}"));
        let (steered, _, text) = steer_once(session).await?;
        assert_eq!(steered, SteerOutcome::Queued, "{text}");
        Ok(())
    }

    #[tokio::test]
    async fn junk_steer_answers_cannot_push_out_the_real_one() -> TestResult {
        // Review finding F2 (final review). The agent can write into pi's stdout. Answers with
        // ids nobody is waiting for, read in the same chunk as pi's real refusal, used to fill
        // the tracker's cap before the real answer was read, so the refusal was dropped and the
        // steer was reported as if pi had never answered. One `printf`, so one write and one
        // read: the junk and the real answer reach the decoder together.
        let flood = r#"junk=$(for n in $(seq 1 40); do printf '{"id":"junk-%s","type":"response","command":"steer","success":true,"data":{"disposition":"queued"}}\n' "$n"; done)
printf '%s\n{"id":"%s","type":"response","command":"steer","success":false,"error":"Extension commands are not allowed"}\n' "$junk" "$id""#;
        let session = steered_session(&format!("{flood}\n{SETTLED_EVENT}"));
        let (steered, _, text) = steer_once(session).await?;
        match &steered {
            SteerOutcome::Rejected { reason } => assert!(
                reason.contains("Extension commands are not allowed"),
                "pi's own refusal, not a missing answer: {reason}"
            ),
            other => return Err(format!("expected a rejection, got {other:?}: {text}").into()),
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_steer_pi_refuses_or_handles_is_rejected_with_its_reason() -> TestResult {
        for (answer, reason) in [
            (
                r#"printf '{"id":"%s","type":"response","command":"steer","success":false,"error":"Extension commands are not allowed"}\n' "$id""#,
                "Extension commands are not allowed",
            ),
            (
                r#"printf '{"id":"%s","type":"response","command":"steer","success":true,"data":{"disposition":"handled"}}\n' "$id""#,
                "input handler",
            ),
        ] {
            let session = steered_session(&format!("{answer}\n{SETTLED_EVENT}"));
            let (steered, _, text) = steer_once(session).await?;
            match &steered {
                SteerOutcome::Rejected { reason: why } => assert!(why.contains(reason), "{why}"),
                other => return Err(format!("expected a rejection, got {other:?}: {text}").into()),
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_dialog_after_the_input_closed_is_not_logged_as_cancelled() -> TestResult {
        // Review finding F3. The log said "aftman cancelled it" when the dialog was decoded,
        // but a dialog that arrives once the input is closed is never answered. The worker's
        // output is evidence a model reads: it must not state an action that did not happen.
        let mut session = spec(concat!(
            "read -r prompt; ",
            "printf '%s\\n' '{\"type\":\"agent_settled\",\"aborted\":false}'; ",
            "trap '' INT TERM HUP; sleep 0.3; ",
            "printf '%s\\n' '{\"type\":\"extension_ui_request\",\"id\":\"late\",\"method\":\"confirm\",\"title\":\"Keep going?\"}'; ",
            "sleep 30"
        ));
        session.steer = SteerProtocol::PiRpc;
        let worker =
            SubprocessWorker::new(WorkerKind::Pi, session).with_close_grace(Duration::from_secs(1));
        let (outcome, text) =
            drive_quiet(&worker, ctx(fresh_log(), Duration::from_secs(10))).await?;
        assert_eq!(outcome, WorkerOutcome::Completed, "{text}");
        assert!(
            text.contains("Keep going?"),
            "the dialog is still recorded: {text}"
        );
        assert!(!text.contains("cancelled it"), "{text}");
        assert!(text.contains("could not be answered"), "{text}");
        Ok(())
    }

    #[tokio::test]
    async fn a_session_that_will_not_exit_after_its_input_closes_is_ended() -> TestResult {
        // The input is closed at `agent_settled` (or after a refused prompt), and pi exits.
        // One that does not held the run until `worker_timeout` — 45 minutes — although the
        // agent had said it would not continue.
        let refused = r#"{"id":"mission","type":"response","command":"prompt","success":false,"error":"Model not found: x"}"#;
        for (last, settled) in [
            (r#"{"type":"agent_settled","aborted":false}"#, true),
            (refused, false),
        ] {
            let mut session = spec(&format!(
                "read -r prompt; printf '%s\\n' '{last}'; trap '' INT TERM HUP; sleep 30"
            ));
            session.steer = SteerProtocol::PiRpc;
            let worker = SubprocessWorker::new(WorkerKind::Pi, session)
                .with_close_grace(Duration::from_millis(300));
            let started = tokio::time::Instant::now();
            let (outcome, text) =
                drive_quiet(&worker, ctx(fresh_log(), Duration::from_secs(5))).await?;
            assert!(
                started.elapsed() < Duration::from_secs(4),
                "ended by the close grace, not the timeout: {:?} {text}",
                started.elapsed()
            );
            assert!(text.contains("process group was ended"), "{text}");
            if settled {
                // The work had settled; only the shutdown hung.
                assert_eq!(outcome, WorkerOutcome::Completed, "{text}");
            } else {
                assert!(
                    matches!(&outcome, WorkerOutcome::StreamError { message } if message.contains("Model not found")),
                    "{outcome:?}"
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_refusal_is_not_completion_even_when_pi_exits_first() -> TestResult {
        // The process can exit before the pump has read the refusal it printed, so the exit
        // wins the race; the outcome must still be decided by what the stream said.
        let refused = r#"{"id":"mission","type":"response","command":"prompt","success":false,"error":"Model not found: x"}"#;
        for _ in 0..20 {
            let mut spec = spec(&format!("read -r prompt; printf '%s\\n' '{refused}'"));
            spec.steer = SteerProtocol::PiRpc;
            let worker = SubprocessWorker::new(WorkerKind::Pi, spec);
            let (outcome, text) = drive(&worker, ctx(fresh_log(), Duration::from_secs(10))).await?;
            assert!(
                matches!(&outcome, WorkerOutcome::StreamError { message } if message.contains("Model not found")),
                "{outcome:?}: {text}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_one_shot_stream_that_settles_is_not_treated_as_a_session() -> TestResult {
        // The recorded one-shot stream ends in `agent_settled` too; a backend without an
        // input channel has nothing to close and simply exits.
        let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/pi/one-shot.jsonl");
        let worker = SubprocessWorker::new(
            WorkerKind::Pi,
            spec(&format!("cat '{}'; echo exited >&2", fixture.display())),
        );
        let (outcome, text) = drive(&worker, ctx(fresh_log(), Duration::from_secs(10))).await?;
        assert_eq!(outcome, WorkerOutcome::Completed, "{text}");
        assert!(text.contains("exited"), "{text}");
        Ok(())
    }

    #[tokio::test]
    async fn a_steering_backend_takes_its_mission_over_stdin() -> TestResult {
        // The other half of the same decision: an RPC backend is fed on stdin, so the pipe
        // must stay open and writable. `Generic` is used only so the echo is not decoded;
        // the mechanism under test is that `SteerProtocol::PiRpc` selects a pipe.
        let mut rpc = spec("head -n 1");
        rpc.steer = SteerProtocol::PiRpc;
        let worker = SubprocessWorker::new(WorkerKind::Generic, rpc);
        let (_, text) = drive(&worker, ctx(fresh_log(), Duration::from_secs(5))).await?;
        assert!(
            text.contains("do the thing"),
            "the mission must reach the child over stdin: {text}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_structured_backend_reaches_the_log_as_prose_not_json() -> TestResult {
        // The recorded `pi --mode json` stream, played back through the real pipe path.
        // This is what makes the decoder live: a model judging this worker, and a human
        // watching it, must see the agent's words and the tools it ran, not envelope keys.
        // The fixture is `cat`ed rather than embedded because it contains a single quote.
        let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/pi/one-shot.jsonl");
        let worker = SubprocessWorker::new(
            WorkerKind::Pi,
            spec(&format!("cat '{}'", fixture.display())),
        );
        let (outcome, text) = drive(&worker, ctx(fresh_log(), Duration::from_secs(10))).await?;
        assert_eq!(outcome, WorkerOutcome::Completed);
        assert!(
            text.contains("▸ read"),
            "the tool call should be named in the log: {text}"
        );
        assert!(
            text.contains("done"),
            "the agent's words should be in the log: {text}"
        );
        assert!(
            !text.contains("\"type\":"),
            "no raw JSON envelope should reach the log: {text}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_structured_backend_publishes_what_the_agent_did() -> TestResult {
        // The whole chain in one test: bytes from the recorded `pi --mode json` stream,
        // through the decoder, into the slot the runtime copies onto the worker record.
        // The recording has one `read` call and the reply "done".
        let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/pi/one-shot.jsonl");
        let worker = SubprocessWorker::new(
            WorkerKind::Pi,
            spec(&format!("cat '{}'", fixture.display())),
        );
        let context = ctx(fresh_log(), Duration::from_secs(10));
        let published = Arc::clone(&context.activity);
        let (outcome, _) = drive(&worker, context).await?;
        assert_eq!(outcome, WorkerOutcome::Completed);

        let activity = published
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .ok_or("a structured stream must publish what it decoded")?;
        assert_eq!(activity.tool_calls(), 1);
        assert_eq!(activity.tool_names(), vec!["read"]);
        assert_eq!(activity.failed_tools(), 0);
        assert_eq!(activity.assistant_text.trim(), "done");
        assert!(activity.usage.is_some(), "pi reports usage");
        assert_eq!(activity.aborted, Some(false));
        Ok(())
    }

    #[tokio::test]
    async fn activity_is_visible_while_the_worker_is_still_running() -> TestResult {
        // The property that makes the summary worth having. A worker that is looping has to
        // read as looping *before* it finishes, or the supervisor only finds out once the
        // work is done and the bypass already happened.
        let worker = SubprocessWorker::new(
            WorkerKind::Pi,
            spec("printf '{\"type\":\"tool_execution_start\",\"toolName\":\"read\"}\\n'; sleep 30"),
        )
        .with_terminate_grace(Duration::from_millis(200));
        let context = ctx(fresh_log(), Duration::from_secs(30));
        let published = Arc::clone(&context.activity);
        let (tx, _rx) = mpsc::unbounded_channel();
        let running =
            tokio::spawn(async move { worker.run(context, WorkerEventSink::new(tx)).await });

        // Poll while the process is still alive: `sleep 30` is nowhere near done when the
        // first line has been decoded.
        let mut seen = false;
        for _ in 0..200 {
            let current = published
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            if current.is_some_and(|a| a.tool_calls() == 1) {
                seen = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        running.abort();
        assert!(
            seen,
            "the summary must be published before the worker exits"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_retired_worker_clears_stdin_even_when_a_write_holds_the_lock() -> TestResult {
        // Review loose end: `clear_live` used `try_lock`, so a steer mid-write at retirement
        // left the child's stdin installed in the worker after its group was gone.
        let worker = SubprocessWorker::new(WorkerKind::Pi, spec("sleep 1"));
        let mut child = tokio::process::Command::new("cat")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .spawn()?;
        let stdin = child.stdin.take().ok_or("child stdin")?;
        {
            let mut slot = worker.stdin.lock().await;
            *slot = Some(stdin);
            worker.pgid.store(77, std::sync::atomic::Ordering::SeqCst);
            // While this guard is held, `clear_live` cannot take the lock immediately.
            worker.clear_live(77);
        }
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if worker.stdin.lock().await.is_none() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .map_err(|_| "stdin was not cleared after the lock was released")?;
        let _ = child.kill().await;
        let _ = child.wait().await;
        Ok(())
    }

    #[tokio::test]
    async fn a_backgrounded_helper_does_not_hang_the_worker() -> TestResult {
        // The child exits 0, but `sleep 300` inherited its stdout, so the pipe never reaches
        // EOF. An unbounded drain kept `run` here for five minutes: the worker stayed
        // `Running`, `Finish` was suppressed, and the helper kept writing to the repository.
        let worker = SubprocessWorker::new(WorkerKind::Generic, spec("sleep 300 & echo done"));
        let started = std::time::Instant::now();
        let (outcome, text) = drive(&worker, ctx(fresh_log(), Duration::from_secs(10))).await?;
        assert_eq!(outcome, WorkerOutcome::Completed);
        assert!(text.contains("done"), "{text}");
        assert!(
            started.elapsed() < Duration::from_secs(8),
            "the drain must be bounded, took {:?}",
            started.elapsed()
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_helper_a_completed_worker_left_running_is_ended_with_it() -> TestResult {
        // Review of the verifier-mutation work, finding 4. A helper that does not hold the
        // output pipes outlived the worker's normal completion and wrote to the repository
        // after it — after the supervisor's comparison of a verifier's tree. The worker's
        // process group is now ended whenever the worker exits, before its leader is reaped.
        let dir = tempfile::tempdir()?;
        let marker = dir.path().join("late-write");
        let script = format!(
            "(sleep 1; echo mutated > '{}') >/dev/null 2>&1 </dev/null & echo PASS",
            marker.display()
        );
        let worker = SubprocessWorker::new(WorkerKind::Generic, spec(&script));
        let (outcome, text) = drive(&worker, ctx(fresh_log(), Duration::from_secs(10))).await?;
        assert_eq!(outcome, WorkerOutcome::Completed);
        assert!(
            text.contains("PASS"),
            "the leader's own output is kept: {text}"
        );
        tokio::time::sleep(Duration::from_millis(2500)).await;
        assert!(
            !marker.exists(),
            "a helper of a completed worker wrote after it ended"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_failing_worker_ends_its_helpers_too() -> TestResult {
        let dir = tempfile::tempdir()?;
        let marker = dir.path().join("late-write");
        let script = format!(
            "(sleep 1; echo mutated > '{}') >/dev/null 2>&1 </dev/null & exit 3",
            marker.display()
        );
        let worker = SubprocessWorker::new(WorkerKind::Generic, spec(&script));
        let (outcome, _) = drive(&worker, ctx(fresh_log(), Duration::from_secs(10))).await?;
        assert_eq!(outcome, WorkerOutcome::Failed { code: Some(3) });
        tokio::time::sleep(Duration::from_millis(2500)).await;
        assert!(
            !marker.exists(),
            "a helper of a failed worker wrote after it ended"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_line_with_no_newline_cannot_grow_without_bound() -> TestResult {
        // A structured backend's stdout goes through the decoder, which buffers until a
        // newline. Two megabytes with none must still reach the log rather than sit in the
        // buffer — and must not grow it with the output.
        let worker = SubprocessWorker::new(
            WorkerKind::Pi,
            spec("head -c 2000000 /dev/zero | tr '\\0' x"),
        );
        let (outcome, text) = drive(&worker, ctx(fresh_log(), Duration::from_secs(10))).await?;
        assert_eq!(outcome, WorkerOutcome::Completed);
        assert!(
            !text.is_empty(),
            "an over-long line must be flushed as a fragment, not held"
        );
        Ok(())
    }

    #[tokio::test]
    async fn an_unstructured_backend_publishes_no_activity() -> TestResult {
        // Publishing `tool_calls: 0` for a backend that has no structured stream presents
        // "nothing to say" as "the worker did nothing".
        let worker = SubprocessWorker::new(WorkerKind::Generic, spec("echo hello"));
        let context = ctx(fresh_log(), Duration::from_secs(5));
        let published = Arc::clone(&context.activity);
        let (_, _) = drive(&worker, context).await?;
        assert!(
            published
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_none(),
            "a backend with no structured stream must publish no activity"
        );
        Ok(())
    }

    #[tokio::test]
    async fn an_unstructured_backend_keeps_its_output_verbatim() -> TestResult {
        // The other half of the switch. A `Generic` worker's own output is already the
        // readable form, so decoding it would corrupt the only copy of it.
        let worker =
            SubprocessWorker::new(WorkerKind::Generic, spec("printf 'hello {\"a\":1}\\n'"));
        let (_, text) = drive(&worker, ctx(fresh_log(), Duration::from_secs(10))).await?;
        assert!(text.contains("hello {\"a\":1}"), "{text}");
        Ok(())
    }

    #[tokio::test]
    async fn a_non_zero_exit_is_a_failed_outcome_not_an_error() -> TestResult {
        // The agent failing is a normal supervised event, not a supervisor fault.
        let worker = SubprocessWorker::new(WorkerKind::Generic, spec("exit 3"));
        let (outcome, _) = drive(&worker, ctx(fresh_log(), Duration::from_secs(10))).await?;
        assert_eq!(outcome, WorkerOutcome::Failed { code: Some(3) });
        assert!(!outcome.is_success());
        Ok(())
    }

    #[tokio::test]
    async fn a_missing_binary_is_a_launch_error() -> TestResult {
        let worker = SubprocessWorker::new(
            WorkerKind::Generic,
            CommandSpec {
                program: "/definitely/not/a/binary".to_owned(),
                args: Vec::new(),
                env: Vec::new(),
                steer: SteerProtocol::None,
                working_dir_is_repo: false,
            },
        );
        let (tx, _rx) = mpsc::unbounded_channel();
        let error = worker
            .run(
                ctx(fresh_log(), Duration::from_secs(5)),
                WorkerEventSink::new(tx),
            )
            .await
            .err()
            .ok_or("a missing binary must not succeed")?;
        assert!(matches!(error, WorkerError::Launch { .. }), "{error:?}");
        Ok(())
    }

    #[tokio::test]
    async fn a_timeout_interrupts_and_reports_timed_out() -> TestResult {
        let worker = SubprocessWorker::new(WorkerKind::Generic, spec("sleep 60"))
            .with_terminate_grace(Duration::from_millis(200));
        let started = std::time::Instant::now();
        let (outcome, _) = drive(&worker, ctx(fresh_log(), Duration::from_millis(150))).await?;
        assert_eq!(outcome, WorkerOutcome::TimedOut);
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "termination must not wait out the grace period when the child is gone"
        );
        Ok(())
    }

    #[tokio::test]
    async fn termination_reaches_grandchildren() -> TestResult {
        // The reason for the process group: a shell that spawns `sleep` and waits would
        // leave the grandchild running if only the direct child were signalled.
        let worker = Arc::new(
            SubprocessWorker::new(WorkerKind::Generic, spec("sh -c 'sleep 60' & wait"))
                .with_terminate_grace(Duration::from_millis(200)),
        );
        let (tx, _rx) = mpsc::unbounded_channel();
        let context = ctx(fresh_log(), Duration::from_secs(30));
        let handle = {
            let worker = Arc::clone(&worker);
            tokio::spawn(async move { worker.run(context, WorkerEventSink::new(tx)).await })
        };

        tokio::time::sleep(Duration::from_millis(80)).await;
        worker.terminate(TerminateReason::Stopped).await?;

        let outcome = handle.await??;
        assert!(!outcome.is_success(), "{outcome:?}");
        Ok(())
    }

    /// A stand-in for `pi --mode rpc` that answers `abort` the way pi documents: the turn
    /// stops, `agent_settled` says it was aborted, and the session ends when its input closes.
    /// A `SIGINT` kills it before it can say "got abort".
    fn abortable_session() -> CommandSpec {
        let mut spec = spec(concat!(
            "read -r prompt; printf '%s\\n' '{\"type\":\"agent_start\"}'; ",
            "while read -r line; do case \"$line\" in *'\"abort\"'*) echo 'got abort' >&2; ",
            "printf '%s\\n' '{\"type\":\"agent_settled\",\"aborted\":true}';; esac; done; ",
            "echo 'input closed' >&2"
        ));
        spec.steer = SteerProtocol::PiRpc;
        spec
    }

    /// Wait until `worker` has a live group and its stream has been read.
    async fn until_running(worker: &SubprocessWorker) {
        for _ in 0..200 {
            if worker.current_pgid() != 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // The prompt has been written by the time `run` waits; give the script a moment to
        // reach its read loop.
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    #[tokio::test]
    async fn cancelling_an_rpc_session_aborts_it_before_any_signal() -> TestResult {
        // docs/04-workers.md §3.2: `terminate` sends `abort` for a timeout or a cancellation.
        // The code sent SIGINT to the group instead, which an RPC client is not documented to
        // send, and which ended the session before it could stop its turn.
        let worker = Arc::new(SubprocessWorker::new(WorkerKind::Pi, abortable_session()));
        let context = ctx(fresh_log(), Duration::from_secs(30));
        let log = Arc::clone(&context.output);
        let (tx, _rx) = mpsc::unbounded_channel();
        let running = {
            let worker = Arc::clone(&worker);
            tokio::spawn(async move { worker.run(context, WorkerEventSink::new(tx)).await })
        };
        until_running(&worker).await;
        let started = tokio::time::Instant::now();
        let stopping = {
            let worker = Arc::clone(&worker);
            tokio::spawn(async move { worker.terminate(TerminateReason::Cancelled).await })
        };
        let outcome = tokio::time::timeout(Duration::from_secs(10), running).await???;
        let text = log
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .tail(64 * 1024)
            .to_owned();
        assert!(text.contains("got abort"), "{text}");
        assert!(text.contains("input closed"), "{text}");
        assert!(
            started.elapsed() < DEFAULT_TERMINATE_GRACE,
            "the session ended on the abort, not on the kill: {:?}",
            started.elapsed()
        );
        assert_eq!(
            outcome,
            WorkerOutcome::Terminated {
                reason: TerminateReason::Cancelled
            },
            "a session that closed cleanly because it was aborted was terminated: {text}"
        );
        stopping.await??;
        // Terminating it again is still not an error.
        worker.terminate(TerminateReason::Cancelled).await?;
        Ok(())
    }

    #[tokio::test]
    async fn an_rpc_session_that_times_out_is_aborted_too() -> TestResult {
        let worker = SubprocessWorker::new(WorkerKind::Pi, abortable_session());
        let started = tokio::time::Instant::now();
        let (outcome, text) =
            drive_quiet(&worker, ctx(fresh_log(), Duration::from_millis(400))).await?;
        assert_eq!(outcome, WorkerOutcome::TimedOut, "{text}");
        assert!(text.contains("got abort"), "{text}");
        assert!(text.contains("input closed"), "{text}");
        assert!(started.elapsed() < Duration::from_secs(10), "{text}");
        Ok(())
    }

    #[tokio::test]
    async fn terminate_is_idempotent() -> TestResult {
        let worker = SubprocessWorker::new(WorkerKind::Generic, spec("sleep 60"));
        worker.terminate(TerminateReason::Cancelled).await?;
        worker.terminate(TerminateReason::Cancelled).await?;
        Ok(())
    }

    #[tokio::test]
    async fn steering_a_non_steerable_backend_reports_unsupported() -> TestResult {
        let worker = SubprocessWorker::new(WorkerKind::Generic, spec("cat"));
        assert!(!worker.supports_steering());
        assert_eq!(
            worker.steer("hello").await?,
            SteerOutcome::Unsupported,
            "an honest false, not a silent drop"
        );
        Ok(())
    }

    #[tokio::test]
    async fn steering_a_worker_that_is_not_running_is_rejected() -> TestResult {
        let worker = SubprocessWorker::new(
            WorkerKind::Pi,
            CommandSpec {
                program: "/bin/sh".to_owned(),
                args: vec!["-c".to_owned(), "cat".to_owned()],
                env: Vec::new(),
                steer: SteerProtocol::PiRpc,
                working_dir_is_repo: false,
            },
        );
        assert!(worker.supports_steering());
        let outcome = worker.steer("too early").await?;
        assert!(
            matches!(outcome, SteerOutcome::Rejected { .. }),
            "{outcome:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn the_environment_is_scrubbed_before_the_child_sees_it() -> TestResult {
        // The child's own view of the variable is the evidence.
        let worker = SubprocessWorker::new(
            WorkerKind::Generic,
            spec("echo \"key=${TYPESAFE_API_KEY:-absent}\" "),
        );
        let (_, text) = drive(&worker, ctx(fresh_log(), Duration::from_secs(10))).await?;
        assert!(text.contains("key=absent"), "the child saw {text:?}");
        Ok(())
    }

    #[tokio::test]
    async fn a_worker_runs_in_the_repository_directory() -> TestResult {
        let dir = tempfile::tempdir()?;
        let worker = SubprocessWorker::new(WorkerKind::Generic, spec("pwd"));
        let mut context = ctx(fresh_log(), Duration::from_secs(10));
        context.repo = dir.path().to_path_buf();
        let (outcome, text) = drive(&worker, context).await?;
        assert_eq!(outcome, WorkerOutcome::Completed);
        // `pwd` may report the symlinked /tmp path, so compare the final component.
        let leaf = dir
            .path()
            .file_name()
            .ok_or("a tempdir name")?
            .to_string_lossy()
            .into_owned();
        assert!(text.contains(&leaf), "expected {leaf:?} in {text:?}");
        Ok(())
    }

    #[test]
    fn the_grace_period_default_is_bounded() {
        assert_eq!(DEFAULT_TERMINATE_GRACE, Duration::from_secs(5));
        assert!(DEFAULT_TERMINATE_GRACE <= Duration::from_secs(10));
    }

    #[test]
    fn the_argv_display_truncates_a_long_mission() {
        let spec = CommandSpec {
            program: "agent".to_owned(),
            args: vec!["--print".to_owned(), "x".repeat(500)],
            env: vec![("SECRET".to_owned(), "hunter2".to_owned())],
            steer: SteerProtocol::None,
            working_dir_is_repo: false,
        };
        let rendered = spec.display();
        assert!(rendered.contains("<500 bytes>"), "{rendered}");
        assert!(
            !rendered.contains("hunter2"),
            "the environment is never part of the argv display"
        );
    }

    // ---- cwd, mission file, and the process ledger --------------------------------

    use crate::backends::{BackendOptions, PermissionMode};
    use aftman_core::worker::{ProcessIdentity, ProcessLedger};

    #[derive(Debug, Default)]
    struct TestLedger {
        events: Mutex<Vec<String>>,
        recorded: Mutex<Option<ProcessIdentity>>,
    }

    #[async_trait::async_trait]
    impl ProcessLedger for TestLedger {
        async fn record(&self, identity: ProcessIdentity) {
            self.events
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push("record".into());
            *self
                .recorded
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(identity);
        }
        async fn clear(&self) {
            self.events
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push("clear".into());
        }
    }

    #[test]
    fn only_claude_and_agy_built_per_run_say_they_can_resume() {
        let dir = std::env::temp_dir();
        for (kind, expected) in [
            (WorkerKind::Claude, true),
            (WorkerKind::Agy, true),
            (WorkerKind::Pi, false),
            (WorkerKind::Generic, false),
        ] {
            let worker = SubprocessWorker::backend(kind, BackendOptions::default(), dir.clone());
            assert_eq!(worker.can_resume(), expected, "{kind:?}");
        }
        // A fixed argv cannot take a session id, so it never claims to.
        let fixed = SubprocessWorker::new(WorkerKind::Claude, spec("true"));
        assert!(!fixed.can_resume());
    }

    fn generic_worker(template: &str, mission_dir: &std::path::Path) -> SubprocessWorker {
        SubprocessWorker::backend(
            WorkerKind::Generic,
            BackendOptions {
                command_template: Some(template.to_owned()),
                permissions: PermissionMode::AutoApprove,
                ..BackendOptions::default()
            },
            mission_dir.to_path_buf(),
        )
    }

    #[tokio::test]
    async fn a_generic_worker_runs_in_the_repository_not_the_daemons_directory() -> TestResult {
        let repo = tempfile::tempdir()?;
        let missions = tempfile::tempdir()?;
        // A relative write: lands wherever the worker's cwd is.
        let worker = generic_worker(
            "/bin/sh -c 'pwd -P > cwd-out; touch created-by-agent'",
            missions.path(),
        );
        let mut context = ctx(fresh_log(), Duration::from_secs(10));
        context.repo = repo.path().to_path_buf();
        let (outcome, _) = drive_quiet(&worker, context).await?;
        assert_eq!(outcome, WorkerOutcome::Completed);
        assert!(
            repo.path().join("created-by-agent").exists(),
            "created in the repo"
        );
        let cwd = std::fs::read_to_string(repo.path().join("cwd-out"))?;
        assert_eq!(
            std::path::Path::new(cwd.trim()),
            std::fs::canonicalize(repo.path())?,
            "the worker's cwd is the run's repository"
        );
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn the_mission_file_is_private_while_it_exists_and_gone_when_the_worker_ends()
    -> TestResult {
        use std::os::unix::fs::PermissionsExt as _;
        let repo = tempfile::tempdir()?;
        let base = tempfile::tempdir()?;
        let missions = base.path().join("missions");
        let worker = generic_worker(
            "/bin/sh -c 'stat -c %a {mission_file} > file-mode; stat -c %a $(dirname {mission_file}) > dir-mode; cp {mission_file} copy'",
            &missions,
        );
        let mut context = ctx(fresh_log(), Duration::from_secs(10));
        context.repo = repo.path().to_path_buf();
        context.mission = "SECRET JOB TEXT".to_owned();
        let (outcome, _) = drive_quiet(&worker, context).await?;
        assert_eq!(outcome, WorkerOutcome::Completed);
        assert_eq!(
            std::fs::read_to_string(repo.path().join("file-mode"))?.trim(),
            "600"
        );
        assert_eq!(
            std::fs::read_to_string(repo.path().join("dir-mode"))?.trim(),
            "700"
        );
        assert_eq!(
            std::fs::read_to_string(repo.path().join("copy"))?,
            "SECRET JOB TEXT"
        );
        let left: Vec<_> = std::fs::read_dir(&missions)?.collect();
        assert!(left.is_empty(), "the mission file was removed: {left:?}");
        assert_eq!(
            std::fs::metadata(&missions)?.permissions().mode() & 0o777,
            0o700
        );
        Ok(())
    }

    #[tokio::test]
    async fn the_mission_file_is_removed_when_the_worker_is_dropped_mid_run() -> TestResult {
        let repo = tempfile::tempdir()?;
        let missions = tempfile::tempdir()?;
        let worker = Arc::new(generic_worker(
            "/bin/sh -c 'sleep 60' {mission_file}",
            missions.path(),
        ));
        let mut context = ctx(fresh_log(), Duration::from_secs(60));
        context.repo = repo.path().to_path_buf();
        let (tx, _rx) = mpsc::unbounded_channel();
        let task = tokio::spawn({
            let worker = Arc::clone(&worker);
            async move { worker.run(context, WorkerEventSink::new(tx)).await }
        });
        // Wait until the file exists, i.e. the worker is up.
        for _ in 0..200 {
            if std::fs::read_dir(missions.path())?.next().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(std::fs::read_dir(missions.path())?.next().is_some());
        task.abort();
        let _ = task.await;
        assert!(
            std::fs::read_dir(missions.path())?.next().is_none(),
            "removed on the abort path too"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_failed_launch_leaves_no_mission_file() -> TestResult {
        let repo = tempfile::tempdir()?;
        let missions = tempfile::tempdir()?;
        let worker = generic_worker("/definitely/not/a/binary {mission_file}", missions.path());
        let mut context = ctx(fresh_log(), Duration::from_secs(5));
        context.repo = repo.path().to_path_buf();
        let (tx, _rx) = mpsc::unbounded_channel();
        let result = worker.run(context, WorkerEventSink::new(tx)).await;
        assert!(matches!(result, Err(WorkerError::Launch { .. })));
        assert!(std::fs::read_dir(missions.path())?.next().is_none());
        Ok(())
    }

    #[tokio::test]
    async fn the_process_is_recorded_while_it_runs_and_cleared_when_reaped() -> TestResult {
        let ledger = Arc::new(TestLedger::default());
        let worker = SubprocessWorker::new(WorkerKind::Generic, spec("echo hi"));
        let mut context = ctx(fresh_log(), Duration::from_secs(10));
        context.ledger = Some(ledger.clone());
        let (outcome, _) = drive_quiet(&worker, context).await?;
        assert_eq!(outcome, WorkerOutcome::Completed);
        let events = ledger
            .events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        assert_eq!(events, vec!["record", "clear"]);
        let identity = ledger
            .recorded
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .ok_or("recorded")?;
        assert!(identity.pgid > 1);
        Ok(())
    }

    /// Like `drive`, without requiring any output.
    async fn drive_quiet(
        worker: &SubprocessWorker,
        context: WorkerCtx,
    ) -> Result<(WorkerOutcome, String), WorkerError> {
        let log = Arc::clone(&context.output);
        let (tx, _rx) = mpsc::unbounded_channel();
        let outcome = worker.run(context, WorkerEventSink::new(tx)).await?;
        let text = log
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .tail(64 * 1024)
            .to_owned();
        Ok((outcome, text))
    }
}
