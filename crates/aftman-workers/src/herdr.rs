//! The optional herdr backend: workers in herdr panes (`docs/04-workers.md` §10).
//!
//! This module is the **only** place in the workspace that names `HERDR_ENV` or runs the
//! `herdr` binary outside the surface composition (AGENTS.md hard rule 6). With
//! `HERDR_ENV` unset nothing here launches a process; the factory falls back to the
//! ordinary subprocess backend and records why.
//!
//! Sequence (verified herdr commands):
//! `pane split --current --direction right --cwd <repo> --no-focus` →
//! `agent start <name> --kind <kind> --pane <id> -- <agent args>` →
//! `agent prompt <name> <mission> --wait --until …`, which returns as soon as herdr has
//! seen the agent take the mission → poll `agent get` and read
//! `agent read --source recent-unwrapped --lines 200`. `blocked` is signalled as a
//! `WorkerSignal::Blocked` escalation, never treated as stuck; `unknown` never completes
//! and `done`/`idle` only end the *worker turn*, never the run — and end it only once the
//! mission is known to have been delivered.
//!
//! The response shapes are recorded from herdr 0.9.5 (`tests/fixtures/herdr/`).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;
use tokio::process::Command;
use tokio::sync::Notify;

use aftman_core::job::WorkerKind;
use aftman_core::log::Stream;
use aftman_core::notify::{RunNotification, RunNotifier};
use aftman_core::worker::{
    SteerOutcome, TerminateReason, Worker, WorkerCtx, WorkerError, WorkerEventSink, WorkerOutcome,
};

/// The environment variable herdr injects into managed panes. Its value must be `1` for
/// aftman to call herdr at all.
pub const HERDR_ENV: &str = "HERDR_ENV";

/// The default binary name. Resolved through the worker's environment (`PATH`).
pub const DEFAULT_PROGRAM: &str = "herdr";

/// How often the run loop polls `agent get` / reads the pane. Each poll is two herdr
/// processes for as long as the agent works, so this is not a tight loop.
pub const DEFAULT_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// How long herdr may take to see the agent take a prompt, in milliseconds. herdr itself
/// gives up after five seconds without activity (`agent_prompt_stalled`); this bounds the
/// submission as a whole and stays inside [`COMMAND_TIMEOUT`].
const SUBMIT_TIMEOUT_MS: &str = "20000";

/// A single herdr control invocation is bounded by this.
const COMMAND_TIMEOUT: Duration = Duration::from_secs(30);

/// The most output one herdr CLI invocation may produce before it is truncated.
const MAX_CLI_OUTPUT_BYTES: usize = 1024 * 1024;

/// The longest body a notifier passes to `herdr notification show --body`.
const MAX_NOTIFICATION_BODY_CHARS: usize = 240;

/// Options for [`HerdrPaneWorker`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HerdrOptions {
    /// Binary name or path, default [`DEFAULT_PROGRAM`].
    pub program: String,
    /// The herdr agent kind (`pi`, `claude`, `agy`, `codex`, …).
    pub kind: String,
    /// Herdr context inherited from the client/daemon (`HERDR_ENV`, pane/tab/workspace ids,
    /// socket path, …). Added to the worker's scrubbed environment through
    /// [`crate::worker_environment`] like any other extra.
    pub context: BTreeMap<String, String>,
    /// Arguments for the agent itself, after herdr's `--`: its model, effort and permission
    /// posture ([`crate::backends::herdr_agent_args`]).
    pub agent_args: Vec<String>,
    pub poll_interval: Duration,
}

impl HerdrOptions {
    #[must_use]
    pub fn new(kind: impl Into<String>, context: BTreeMap<String, String>) -> Self {
        Self {
            program: DEFAULT_PROGRAM.to_owned(),
            kind: kind.into(),
            context,
            agent_args: Vec::new(),
            poll_interval: DEFAULT_POLL_INTERVAL,
        }
    }

    #[must_use]
    pub fn with_agent_args(mut self, args: Vec<String>) -> Self {
        self.agent_args = args;
        self
    }

    #[must_use]
    pub fn with_program(mut self, program: impl Into<String>) -> Self {
        self.program = program.into();
        self
    }

    #[must_use]
    pub fn with_poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }
}

#[derive(Debug)]
struct Live {
    agent: String,
    pane: String,
    extra: Vec<(String, String)>,
    active: AtomicBool,
    terminated: Mutex<Option<TerminateReason>>,
    stop: Notify,
}

struct ActiveGuard(Arc<Live>);

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.0.active.store(false, Ordering::SeqCst);
    }
}

/// A worker running as a herdr agent in a sibling pane.
#[derive(Debug)]
pub struct HerdrPaneWorker {
    options: HerdrOptions,
    live: Mutex<Option<Arc<Live>>>,
}

impl HerdrPaneWorker {
    #[must_use]
    pub fn new(options: HerdrOptions) -> Self {
        Self {
            options,
            live: Mutex::new(None),
        }
    }

    #[must_use]
    pub fn options(&self) -> &HerdrOptions {
        &self.options
    }

    /// Whether herdr is allowed to be called in this context: `HERDR_ENV=1`.
    #[must_use]
    pub fn herdr_enabled(context: &BTreeMap<String, String>) -> bool {
        context.get(HERDR_ENV).is_some_and(|value| value == "1")
    }

    fn extra_env(&self, ctx: &WorkerCtx) -> Vec<(String, String)> {
        let mut map = self.options.context.clone();
        for (name, value) in &ctx.env {
            map.insert(name.clone(), value.clone());
        }
        map.into_iter().collect()
    }

    async fn cli(
        &self,
        args: &[&str],
        extra: &[(String, String)],
    ) -> Result<CliOutput, WorkerError> {
        let mut command = Command::new(&self.options.program);
        command
            .args(args)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            // A call given up on, or a run aborted during one, must not leave herdr waiting.
            .kill_on_drop(true);
        command.env_clear();
        command.envs(crate::worker_environment(extra));
        let output = match tokio::time::timeout(COMMAND_TIMEOUT, command.output()).await {
            Ok(Ok(output)) => output,
            Ok(Err(error)) => {
                return Err(WorkerError::Launch {
                    kind: "herdr:pane".to_owned(),
                    message: format!("could not run herdr: {error}"),
                });
            }
            Err(_) => {
                return Err(WorkerError::Io(format!(
                    "herdr {} timed out after {}s",
                    args.first().copied().unwrap_or("?"),
                    COMMAND_TIMEOUT.as_secs()
                )));
            }
        };
        Ok(CliOutput {
            success: output.status.success(),
            stdout: cap_cli_output(&String::from_utf8_lossy(&output.stdout)),
            stderr: cap_cli_output(&String::from_utf8_lossy(&output.stderr)),
        })
    }

    fn live(&self) -> Option<Arc<Live>> {
        self.live
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    async fn state(&self, live: &Live) -> HerdrState {
        self.cli(&["agent", "get", &live.agent], &live.extra)
            .await
            .map_or(HerdrState::Unknown, |out| agent_status(&out))
    }

    /// Submit a prompt and learn whether the agent took it.
    ///
    /// `--wait` makes herdr require observed activity after the submission, and naming every
    /// state in `--until` makes it return at once when it has seen some, rather than holding
    /// this call for the whole turn: the turn is watched by polling, so its output and its
    /// approval prompts are seen while it runs.
    async fn submit(&self, live: &Live, text: &str) -> Result<Submission, WorkerError> {
        let out = self
            .cli(
                &[
                    "agent",
                    "prompt",
                    &live.agent,
                    text,
                    "--wait",
                    "--until",
                    "working",
                    "--until",
                    "blocked",
                    "--until",
                    "idle",
                    "--until",
                    "done",
                    "--timeout",
                    SUBMIT_TIMEOUT_MS,
                ],
                &live.extra,
            )
            .await?;
        if out.success {
            return Ok(Submission::Delivered);
        }
        if error_code(&out).as_deref() == Some("agent_blocked") {
            return Ok(Submission::NotSent);
        }
        // It may have been taken late: an agent seen at work has the prompt.
        if matches!(
            self.state(live).await,
            HerdrState::Working | HerdrState::Blocked
        ) {
            return Ok(Submission::Delivered);
        }
        Ok(Submission::Unproven(cli_detail(&out, 300)))
    }

    async fn send_stop_keys(&self, live: &Live) {
        let _ = self
            .cli(&["agent", "send-keys", &live.agent, "ctrl+c"], &live.extra)
            .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let _ = self
            .cli(&["agent", "send-keys", &live.agent, "esc"], &live.extra)
            .await;
    }
}

#[derive(Debug)]
struct CliOutput {
    success: bool,
    stdout: String,
    stderr: String,
}

fn cap_cli_output(text: &str) -> String {
    if text.len() <= MAX_CLI_OUTPUT_BYTES {
        return text.to_owned();
    }
    let mut end = MAX_CLI_OUTPUT_BYTES;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = text[..end].to_owned();
    out.push('…');
    out
}

fn parse_json(text: &str) -> Option<Value> {
    serde_json::from_str(text.trim()).ok()
}

fn first_line_bounded(text: &str, max: usize) -> String {
    let flat: String = aftman_core::ansi::strip_terminal_noise(text)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    if flat.chars().count() <= max {
        return flat;
    }
    let mut out: String = flat.chars().take(max.saturating_sub(1)).collect();
    out.push('…');
    out
}

fn valid_pane_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b':' | b'_' | b'-'))
}

fn extract_pane_id(value: &Value) -> Option<String> {
    fn walk(value: &Value) -> Option<String> {
        match value {
            Value::Object(map) => {
                if let Some(id) = map.get("pane_id").and_then(Value::as_str)
                    && valid_pane_id(id)
                {
                    return Some(id.to_owned());
                }
                map.values().find_map(walk)
            }
            Value::Array(items) => items.iter().find_map(walk),
            _ => None,
        }
    }
    walk(value)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HerdrState {
    Working,
    Idle,
    Blocked,
    Done,
    Unknown,
}

impl HerdrState {
    fn parse(text: &str) -> Option<Self> {
        match text {
            "working" => Some(Self::Working),
            "idle" => Some(Self::Idle),
            "blocked" => Some(Self::Blocked),
            "done" => Some(Self::Done),
            "unknown" => Some(Self::Unknown),
            _ => None,
        }
    }
}

/// The lifecycle state in an `agent get` response: `.result.agent.agent_status`.
fn agent_status(out: &CliOutput) -> HerdrState {
    if !out.success {
        return HerdrState::Unknown;
    }
    parse_json(&out.stdout)
        .as_ref()
        .and_then(|value| value.pointer("/result/agent/agent_status"))
        .and_then(Value::as_str)
        .and_then(HerdrState::parse)
        .unwrap_or(HerdrState::Unknown)
}

/// herdr's own error code, from the JSON it prints on stderr: `.error.code`.
fn error_code(out: &CliOutput) -> Option<String> {
    parse_json(&out.stderr)?
        .pointer("/error/code")
        .and_then(Value::as_str)
        .map(str::to_owned)
}

/// What became of a prompt.
enum Submission {
    /// herdr saw the agent take it.
    Delivered,
    /// herdr refused it before sending any input: the agent is at an approval prompt. Safe
    /// to submit again once it is not.
    NotSent,
    /// It may or may not have reached the agent, so it is never submitted again.
    Unproven(String),
}

/// Append what a pane snapshot adds to the last one.
///
/// Line by line: an agent's screen ends in a footer that is redrawn on every poll, so
/// comparing whole snapshots would log the entire pane once a second.
fn append_snapshot(
    output: &Mutex<aftman_core::log::BoundedLog>,
    previous: &mut String,
    text: &str,
) {
    let snapshot = text.trim_end_matches('\n');
    if snapshot.trim().is_empty() || snapshot == previous {
        return;
    }
    let old: Vec<&str> = previous.lines().collect();
    let new: Vec<&str> = snapshot.lines().collect();
    // The window may have scrolled: find where its first lines were last time.
    let common = (0..old.len())
        .map(|start| {
            old[start..]
                .iter()
                .zip(&new)
                .take_while(|(a, b)| a == b)
                .count()
        })
        .max()
        .unwrap_or(0);
    let mut log = output
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if !old.is_empty() && common == 0 {
        log.push(Stream::Stdout, "--- herdr pane output ---\n");
    }
    for line in &new[common..] {
        log.push(Stream::Stdout, line);
        log.push(Stream::Stdout, "\n");
    }
    *previous = snapshot.to_owned();
}

fn agent_name(id: aftman_core::ids::WorkerId) -> String {
    let text = id.to_string();
    let hex: String = text
        .chars()
        .filter(char::is_ascii_hexdigit)
        .take(12)
        .collect();
    format!("aftman-{hex}")
}

fn cli_detail(out: &CliOutput, max: usize) -> String {
    let detail = if out.stderr.trim().is_empty() {
        &out.stdout
    } else {
        &out.stderr
    };
    first_line_bounded(detail, max)
}

fn cli_error(what: &str, out: &CliOutput) -> WorkerError {
    WorkerError::Launch {
        kind: "herdr:pane".to_owned(),
        message: format!("herdr {what} failed: {}", cli_detail(out, 300)),
    }
}

#[async_trait]
impl Worker for HerdrPaneWorker {
    fn kind(&self) -> WorkerKind {
        WorkerKind::HerdrPane
    }

    fn supports_steering(&self) -> bool {
        true
    }

    fn artifact_ref(&self) -> Option<String> {
        self.live().map(|live| live.pane.clone())
    }

    async fn run(
        &self,
        ctx: WorkerCtx,
        sink: WorkerEventSink,
    ) -> Result<WorkerOutcome, WorkerError> {
        let mut extra_map = self.options.context.clone();
        for (name, value) in &ctx.env {
            extra_map.insert(name.clone(), value.clone());
        }
        if !Self::herdr_enabled(&extra_map) {
            return Err(WorkerError::Launch {
                kind: "herdr:pane".to_owned(),
                message: "HERDR_ENV is not 1; refusing to drive herdr outside a herdr pane"
                    .to_owned(),
            });
        }
        let extra = self.extra_env(&ctx);
        let repo = ctx
            .repo
            .to_str()
            .ok_or_else(|| WorkerError::Launch {
                kind: "herdr:pane".to_owned(),
                message: "the repository path is not valid UTF-8".to_owned(),
            })?
            .to_owned();
        let name = agent_name(ctx.id);
        let mut deadline = tokio::time::Instant::now() + ctx.timeout;

        let split = self
            .cli(
                &[
                    "pane",
                    "split",
                    "--current",
                    "--direction",
                    "right",
                    "--cwd",
                    &repo,
                    "--no-focus",
                ],
                &extra,
            )
            .await?;
        if !split.success {
            return Err(cli_error("pane split", &split));
        }
        let pane_id = parse_json(&split.stdout)
            .as_ref()
            .and_then(extract_pane_id)
            .ok_or_else(|| WorkerError::Launch {
                kind: "herdr:pane".to_owned(),
                message: format!(
                    "herdr pane split returned no pane_id: {}",
                    first_line_bounded(&split.stdout, 200)
                ),
            })?;

        let live = Arc::new(Live {
            agent: name.clone(),
            pane: pane_id.clone(),
            extra: extra.clone(),
            active: AtomicBool::new(true),
            terminated: Mutex::new(None),
            stop: Notify::new(),
        });
        *self
            .live
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Arc::clone(&live));
        let _active = ActiveGuard(Arc::clone(&live));
        sink.artifact(pane_id.clone());

        let mut start_args = vec![
            "agent",
            "start",
            &name,
            "--kind",
            &self.options.kind,
            "--pane",
            &pane_id,
        ];
        if !self.options.agent_args.is_empty() {
            start_args.push("--");
            start_args.extend(self.options.agent_args.iter().map(String::as_str));
        }
        let start = self.cli(&start_args, &extra).await?;
        // Blocked during startup (a trust dialog, say): the agent is there and keeps its
        // name, and the mission waits until a person has answered.
        let mut ready = start.success;
        if !ready && error_code(&start).as_deref() != Some("agent_not_ready") {
            // We created this pane; clean it up before failing. Never close a pane we did
            // not create (docs/04-workers.md §10).
            let _ = self.cli(&["pane", "close", &pane_id], &extra).await;
            return Err(cli_error("agent start", &start));
        }

        let mut delivered = false;
        let mut blocked_reported = false;
        let mut previous_output = String::new();
        let mut last_poll = tokio::time::Instant::now();
        loop {
            if let Some(reason) = *live
                .terminated
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
            {
                return Ok(WorkerOutcome::Terminated { reason });
            }

            // Until the mission is delivered, `idle` means "ready for it", not "finished".
            if ready && !delivered {
                match self.submit(&live, &ctx.mission).await? {
                    Submission::Delivered => delivered = true,
                    Submission::NotSent => ready = false,
                    Submission::Unproven(detail) => {
                        // Never submitted twice, and never reported as completed work. Stopped,
                        // in case it did arrive and the agent is about to act on it.
                        self.send_stop_keys(&live).await;
                        return Ok(WorkerOutcome::StreamError {
                            message: format!("herdr could not deliver the mission: {detail}"),
                        });
                    }
                }
            }

            let state = self.state(&live).await;
            if let Ok(read) = self
                .cli(
                    &[
                        "agent",
                        "read",
                        &name,
                        "--source",
                        "recent-unwrapped",
                        "--lines",
                        "200",
                    ],
                    &extra,
                )
                .await
                && read.success
                && !read.stdout.trim().is_empty()
            {
                let before = previous_output.clone();
                append_snapshot(&ctx.output, &mut previous_output, &read.stdout);
                if previous_output != before {
                    sink.activity();
                }
            }

            let now = tokio::time::Instant::now();
            match state {
                HerdrState::Blocked => {
                    if !blocked_reported {
                        blocked_reported = true;
                        sink.blocked();
                    }
                    // The run is waiting for a person, and that time is not the worker's.
                    deadline += now.saturating_duration_since(last_poll);
                }
                HerdrState::Working => blocked_reported = false,
                // `idle`/`done` settle the worker turn only: the runtime still has to
                // assess the work; `done` alone never finishes a run.
                HerdrState::Idle | HerdrState::Done if delivered => {
                    return Ok(WorkerOutcome::Completed);
                }
                HerdrState::Idle | HerdrState::Done => ready = true,
                // `unknown` proves nothing: keep polling until a real state or the timeout.
                HerdrState::Unknown => {}
            }
            last_poll = now;
            if now >= deadline {
                self.send_stop_keys(&live).await;
                return Ok(WorkerOutcome::TimedOut);
            }

            let wait = tokio::time::sleep(
                self.options
                    .poll_interval
                    .min(deadline.saturating_duration_since(now)),
            );
            tokio::pin!(wait);
            let stopped = live.stop.notified();
            tokio::pin!(stopped);
            tokio::select! {
                () = &mut wait => {}
                () = &mut stopped => {}
            }
        }
    }

    async fn steer(&self, message: &str) -> Result<SteerOutcome, WorkerError> {
        let Some(live) = self
            .live()
            .filter(|live| live.active.load(Ordering::SeqCst))
        else {
            return Ok(SteerOutcome::Rejected {
                reason: "worker is not running".to_owned(),
            });
        };
        if self.state(&live).await == HerdrState::Blocked {
            return Ok(SteerOutcome::Rejected {
                reason: "the agent is waiting at an approval prompt".to_owned(),
            });
        }
        let out = self
            .cli(&["agent", "prompt", &live.agent, message], &live.extra)
            .await?;
        if out.success {
            Ok(SteerOutcome::Delivered)
        } else {
            Ok(SteerOutcome::Rejected {
                reason: cli_detail(&out, 200),
            })
        }
    }

    async fn terminate(&self, reason: TerminateReason) -> Result<(), WorkerError> {
        let Some(live) = self.live() else {
            return Ok(());
        };
        let first = {
            let mut slot = live
                .terminated
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if slot.is_some() {
                false
            } else {
                *slot = Some(reason);
                true
            }
        };
        live.stop.notify_waiters();
        if first {
            self.send_stop_keys(&live).await;
        }
        Ok(())
    }
}

/// Level-1 herdr notifications: `herdr notification show` on escalations and terminal
/// transitions, when `HERDR_ENV=1` and a herdr binary is reachable. Never blocks the
/// runtime; spawns the CLI call on the current tokio runtime.
#[derive(Debug)]
pub struct HerdrNotifier {
    program: String,
    context: BTreeMap<String, String>,
    seen: Mutex<std::collections::HashSet<String>>,
}

impl HerdrNotifier {
    #[must_use]
    pub fn new(context: BTreeMap<String, String>) -> Self {
        Self {
            program: DEFAULT_PROGRAM.to_owned(),
            context,
            seen: Mutex::new(std::collections::HashSet::new()),
        }
    }

    #[must_use]
    pub fn with_program(mut self, program: impl Into<String>) -> Self {
        self.program = program.into();
        self
    }

    fn enabled(&self) -> bool {
        HerdrPaneWorker::herdr_enabled(&self.context)
    }

    fn redacted_run(run_id: aftman_core::ids::RunId) -> String {
        let text = run_id.to_string();
        text.chars().take(8).collect()
    }
}

impl RunNotifier for HerdrNotifier {
    fn notify(&self, event: RunNotification) {
        if !self.enabled() {
            return;
        }
        let (key, title, body) = match &event {
            RunNotification::Escalation {
                run_id,
                kind,
                title,
                body,
            } => (
                format!("{run_id}:escalation:{kind:?}"),
                if title.trim().is_empty() {
                    "aftman needs you".to_owned()
                } else {
                    first_line_bounded(title, 80)
                },
                first_line_bounded(body, MAX_NOTIFICATION_BODY_CHARS),
            ),
            RunNotification::Terminal { run_id, status } => (
                format!("{run_id}:terminal"),
                format!("aftman run {}", status.as_str()),
                format!("run {} is {}", Self::redacted_run(*run_id), status.as_str()),
            ),
        };
        {
            let mut seen = self
                .seen
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !seen.insert(key) {
                return;
            }
            if seen.len() > 512 {
                seen.clear();
            }
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let program = self.program.clone();
        let extra: Vec<(String, String)> = self
            .context
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        runtime.spawn(async move {
            let mut command = Command::new(program);
            command
                .args(["notification", "show", &title, "--body", &body])
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null());
            command.env_clear();
            command.envs(crate::worker_environment(&extra));
            let _ = tokio::time::timeout(COMMAND_TIMEOUT, command.status()).await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::{
        HerdrNotifier, HerdrOptions, HerdrPaneWorker, append_snapshot, first_line_bounded,
    };
    use aftman_core::ids::{RunId, WorkerId};
    use aftman_core::job::{FactoryStatus, TaskKind, WorkerKind};
    use aftman_core::log::BoundedLog;
    use aftman_core::notify::{RunNotification, RunNotifier};
    use aftman_core::worker::{
        SteerOutcome, TerminateReason, Worker, WorkerCtx, WorkerError, WorkerEventSink,
        WorkerOutcome, WorkerSignal,
    };
    use std::collections::BTreeMap;
    use std::os::unix::fs::PermissionsExt as _;
    use std::path::Path;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::sync::mpsc;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    /// Replies with the recorded responses, so a field aftman reads is one herdr sends. The
    /// state the test wants replaces the recorded one; `prompt-fails` and `start-fails` name
    /// the recorded error to answer with.
    const FAKE_HERDR: &str = r#"#!/bin/sh
dir="${FAKE_HERDR_DIR:?}"
printf '%s\n' "$*" >> "$dir/invocations"
fail() { cat "$dir/error-$(cat "$1").json" >&2; exit 1; }
state=$(cat "$dir/state" 2>/dev/null || echo unknown)
case "$1 $2" in
  "pane split") cat "$dir/pane-split.json" ;;
  "agent start")
    [ -f "$dir/start-fails" ] && fail "$dir/start-fails"
    cat "$dir/agent-start.json"
    ;;
  "agent prompt")
    [ -f "$dir/prompt-fails" ] && fail "$dir/prompt-fails"
    [ -f "$dir/after-prompt" ] && cp "$dir/after-prompt" "$dir/state"
    cat "$dir/agent-prompt.json"
    ;;
  "agent get")
    sed "s/\"agent_status\":\"[a-z]*\"/\"agent_status\":\"$state\"/" "$dir/agent-get.json"
    ;;
  "agent read") printf '%s\n' 'pane output line' ;;
esac
"#;

    const RECORDED: &[(&str, &str)] = &[
        (
            "pane-split.json",
            include_str!("../tests/fixtures/herdr/pane-split.json"),
        ),
        (
            "agent-start.json",
            include_str!("../tests/fixtures/herdr/agent-start.json"),
        ),
        (
            "agent-prompt.json",
            include_str!("../tests/fixtures/herdr/agent-prompt.json"),
        ),
        (
            "agent-get.json",
            include_str!("../tests/fixtures/herdr/agent-get.json"),
        ),
        (
            "error-agent-blocked.json",
            include_str!("../tests/fixtures/herdr/error-agent-blocked.json"),
        ),
        (
            "error-agent-not-ready.json",
            include_str!("../tests/fixtures/herdr/error-agent-not-ready.json"),
        ),
        (
            "error-agent-prompt-stalled.json",
            include_str!("../tests/fixtures/herdr/error-agent-prompt-stalled.json"),
        ),
        (
            "error-agent-not-found.json",
            include_str!("../tests/fixtures/herdr/error-agent-not-found.json"),
        ),
    ];

    fn fake_herdr(dir: &Path) -> Result<std::path::PathBuf, std::io::Error> {
        let path = dir.join("herdr");
        std::fs::write(&path, FAKE_HERDR)?;
        for (name, text) in RECORDED {
            std::fs::write(dir.join(name), text)?;
        }
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))?;
        // Another test starting a process in this moment inherits the handle this was written
        // through, and until it execs, running the script is `ETXTBSY`. Wait that out here.
        for _ in 0..500 {
            match std::process::Command::new(&path)
                .env("FAKE_HERDR_DIR", dir)
                .output()
            {
                Err(e) if e.kind() == std::io::ErrorKind::ExecutableFileBusy => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(e) => return Err(e),
                Ok(_) => {
                    std::fs::remove_file(dir.join("invocations"))?;
                    return Ok(path);
                }
            }
        }
        Err(std::io::ErrorKind::ExecutableFileBusy.into())
    }

    fn ctx(
        output: Arc<Mutex<BoundedLog>>,
        timeout: Duration,
        env: Vec<(String, String)>,
    ) -> WorkerCtx {
        WorkerCtx {
            id: WorkerId::new(),
            kind: WorkerKind::HerdrPane,
            task: TaskKind::Code,
            repo: std::env::temp_dir(),
            mission: "do the thing".to_owned(),
            model: None,
            timeout,
            resume: None,
            env,
            output,
            activity: Arc::new(Mutex::new(None)),
            ledger: None,
        }
    }

    fn options(dir: &Path, program: &Path, env: &[(&str, &str)]) -> HerdrOptions {
        let mut context: BTreeMap<String, String> = env
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        context.insert("HERDR_ENV".to_owned(), "1".to_owned());
        context.insert("FAKE_HERDR_DIR".to_owned(), dir.display().to_string());
        HerdrOptions::new("claude", context)
            .with_program(program.display().to_string())
            .with_poll_interval(Duration::from_millis(10))
    }

    #[tokio::test]
    async fn without_herdr_env_no_process_is_run() -> TestResult {
        let dir = tempfile::tempdir()?;
        let herdr = fake_herdr(dir.path())?;
        let marker = dir.path().join("invocations");
        let mut context = BTreeMap::new();
        context.insert(
            "FAKE_HERDR_DIR".to_owned(),
            dir.path().display().to_string(),
        );
        let worker = HerdrPaneWorker::new(
            HerdrOptions::new("claude", context).with_program(herdr.display().to_string()),
        );
        let mut context = ctx(
            Arc::new(Mutex::new(BoundedLog::new(10, 1000))),
            Duration::from_millis(200),
            Vec::new(),
        );
        context.repo = dir.path().to_path_buf();
        let (tx, _rx) = mpsc::unbounded_channel();
        let error = worker
            .run(context, WorkerEventSink::new(tx))
            .await
            .err()
            .ok_or("must refuse without HERDR_ENV")?;
        assert!(error.to_string().contains("HERDR_ENV"), "{error}");
        assert!(!marker.exists(), "no herdr process may be executed");
        Ok(())
    }

    #[tokio::test]
    async fn run_uses_the_documented_sequence_and_records_the_pane_id() -> TestResult {
        let dir = tempfile::tempdir()?;
        let _herdr = fake_herdr(dir.path())?;
        std::fs::write(dir.path().join("state"), "idle")?;
        // The fake is resolved through the worker's forwarded PATH, as a real herdr would be.
        let mut context = options(dir.path(), &_herdr, &[]);
        context.program = "herdr".to_owned();
        let worker = HerdrPaneWorker::new(context);
        let output = Arc::new(Mutex::new(BoundedLog::new(100, 4000)));
        let (tx, mut rx) = mpsc::unbounded_channel();
        let path = format!(
            "{}:{}",
            dir.path().display(),
            std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".to_owned())
        );
        let outcome = worker
            .run(
                ctx(
                    Arc::clone(&output),
                    Duration::from_secs(3),
                    vec![("PATH".to_owned(), path)],
                ),
                WorkerEventSink::new(tx),
            )
            .await?;
        assert_eq!(outcome, WorkerOutcome::Completed);
        let log = std::fs::read_to_string(dir.path().join("invocations"))?;
        let lines: Vec<&str> = log.lines().collect();
        assert!(lines[0].starts_with("pane split --current --direction right --cwd"));
        assert!(lines[0].ends_with("--no-focus"), "{}", lines[0]);
        assert!(
            lines
                .iter()
                .any(|l| l.starts_with("agent start aftman-") && l.contains("--kind claude")),
            "{lines:?}"
        );
        assert!(
            lines
                .iter()
                .any(|l| l.starts_with("agent prompt aftman-") && l.contains("--wait")),
            "{lines:?}"
        );
        assert_eq!(worker.artifact_ref().as_deref(), Some("w1:p2"));
        let mut artifact = None;
        while let Ok(signal) = rx.try_recv() {
            if let WorkerSignal::Artifact(id) = signal {
                artifact = Some(id);
            }
        }
        assert_eq!(artifact.as_deref(), Some("w1:p2"));
        let log = output
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let text = log.tail(usize::MAX);
        assert!(text.contains("pane output line"), "{text}");
        Ok(())
    }

    type Running = tokio::task::JoinHandle<Result<WorkerOutcome, WorkerError>>;

    /// Start a worker against the fake in `dir`, returning its task and its signals.
    fn start(
        dir: &Path,
        herdr: &Path,
        timeout: Duration,
    ) -> (Running, mpsc::UnboundedReceiver<WorkerSignal>) {
        let worker = HerdrPaneWorker::new(options(dir, herdr, &[]));
        let (tx, rx) = mpsc::unbounded_channel();
        let output = Arc::new(Mutex::new(BoundedLog::new(100, 4000)));
        let task = tokio::spawn(async move {
            worker
                .run(ctx(output, timeout, Vec::new()), WorkerEventSink::new(tx))
                .await
        });
        (task, rx)
    }

    async fn blocked_signal(rx: &mut mpsc::UnboundedReceiver<WorkerSignal>) -> TestResult {
        tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(signal) = rx.recv().await {
                if matches!(signal, WorkerSignal::Blocked) {
                    return Ok(());
                }
            }
            Err("the worker ended without signalling blocked".into())
        })
        .await?
    }

    fn prompts(dir: &Path) -> Result<usize, std::io::Error> {
        Ok(std::fs::read_to_string(dir.join("invocations"))?
            .lines()
            .filter(|line| line.starts_with("agent prompt"))
            .count())
    }

    #[tokio::test]
    async fn an_agent_that_blocks_mid_turn_is_signalled_and_unknown_never_completes() -> TestResult
    {
        let dir = tempfile::tempdir()?;
        let herdr = fake_herdr(dir.path())?;
        std::fs::write(dir.path().join("after-prompt"), "blocked")?;
        let (running, mut rx) = start(dir.path(), &herdr, Duration::from_secs(30));
        blocked_signal(&mut rx).await?;
        std::fs::write(dir.path().join("state"), "unknown")?;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!running.is_finished(), "unknown must not complete the turn");
        std::fs::write(dir.path().join("state"), "done")?;
        let outcome = tokio::time::timeout(Duration::from_secs(10), running).await???;
        assert_eq!(outcome, WorkerOutcome::Completed);
        assert_eq!(prompts(dir.path())?, 1, "delivered once");
        Ok(())
    }

    #[tokio::test]
    async fn an_agent_blocked_at_startup_gets_its_mission_once_it_is_ready() -> TestResult {
        let dir = tempfile::tempdir()?;
        let herdr = fake_herdr(dir.path())?;
        std::fs::write(dir.path().join("start-fails"), "agent-not-ready")?;
        std::fs::write(dir.path().join("state"), "blocked")?;
        let (running, mut rx) = start(dir.path(), &herdr, Duration::from_secs(30));
        blocked_signal(&mut rx).await?;
        assert_eq!(prompts(dir.path())?, 0, "nothing is sent to a trust dialog");
        // A person answers the dialog: `idle` now means ready, not finished.
        std::fs::write(dir.path().join("after-prompt"), "done")?;
        std::fs::write(dir.path().join("state"), "idle")?;
        let outcome = tokio::time::timeout(Duration::from_secs(10), running).await???;
        assert_eq!(outcome, WorkerOutcome::Completed);
        assert_eq!(prompts(dir.path())?, 1);
        Ok(())
    }

    #[tokio::test]
    async fn a_prompt_refused_at_an_approval_prompt_is_sent_again_once_it_clears() -> TestResult {
        let dir = tempfile::tempdir()?;
        let herdr = fake_herdr(dir.path())?;
        std::fs::write(dir.path().join("prompt-fails"), "agent-blocked")?;
        std::fs::write(dir.path().join("state"), "blocked")?;
        let (running, mut rx) = start(dir.path(), &herdr, Duration::from_secs(30));
        blocked_signal(&mut rx).await?;
        std::fs::remove_file(dir.path().join("prompt-fails"))?;
        std::fs::write(dir.path().join("state"), "idle")?;
        let outcome = tokio::time::timeout(Duration::from_secs(10), running).await???;
        assert_eq!(outcome, WorkerOutcome::Completed);
        assert_eq!(prompts(dir.path())?, 2, "refused before input, then sent");
        Ok(())
    }

    #[tokio::test]
    async fn a_mission_that_was_not_delivered_is_a_failure_not_a_completion() -> TestResult {
        for code in ["agent-prompt-stalled", "agent-not-found"] {
            let dir = tempfile::tempdir()?;
            let herdr = fake_herdr(dir.path())?;
            std::fs::write(dir.path().join("prompt-fails"), code)?;
            std::fs::write(dir.path().join("state"), "idle")?;
            let (running, _rx) = start(dir.path(), &herdr, Duration::from_secs(30));
            let outcome = tokio::time::timeout(Duration::from_secs(10), running).await???;
            let WorkerOutcome::StreamError { message } = &outcome else {
                return Err(format!("{code}: {outcome:?}").into());
            };
            assert!(message.contains(&code.replace('-', "_")), "{message}");
            assert_eq!(prompts(dir.path())?, 1, "never submitted twice");
            let log = std::fs::read_to_string(dir.path().join("invocations"))?;
            assert!(log.contains("send-keys"), "stopped in case it arrived late");
        }
        Ok(())
    }

    #[tokio::test]
    async fn time_spent_waiting_for_a_person_is_not_the_workers() -> TestResult {
        let dir = tempfile::tempdir()?;
        let herdr = fake_herdr(dir.path())?;
        std::fs::write(dir.path().join("after-prompt"), "blocked")?;
        let (running, mut rx) = start(dir.path(), &herdr, Duration::from_secs(2));
        blocked_signal(&mut rx).await?;
        tokio::time::sleep(Duration::from_millis(2500)).await;
        assert!(!running.is_finished(), "blocked past its timeout");
        // Back at work, its own limit applies again.
        std::fs::write(dir.path().join("state"), "working")?;
        let outcome = tokio::time::timeout(Duration::from_secs(10), running).await???;
        assert_eq!(outcome, WorkerOutcome::TimedOut);
        Ok(())
    }

    #[tokio::test]
    async fn agent_arguments_follow_the_separator() -> TestResult {
        let dir = tempfile::tempdir()?;
        let herdr = fake_herdr(dir.path())?;
        std::fs::write(dir.path().join("state"), "idle")?;
        let worker = HerdrPaneWorker::new(
            options(dir.path(), &herdr, &[])
                .with_agent_args(vec!["--model".to_owned(), "opus".to_owned()]),
        );
        let (tx, _rx) = mpsc::unbounded_channel();
        let output = Arc::new(Mutex::new(BoundedLog::new(100, 4000)));
        worker
            .run(
                ctx(output, Duration::from_secs(10), Vec::new()),
                WorkerEventSink::new(tx),
            )
            .await?;
        let log = std::fs::read_to_string(dir.path().join("invocations"))?;
        assert!(log.contains("--pane w1:p2 -- --model opus\n"), "{log}");
        Ok(())
    }

    #[tokio::test]
    async fn steer_is_rejected_while_blocked_and_delivered_otherwise() -> TestResult {
        let dir = tempfile::tempdir()?;
        let herdr = fake_herdr(dir.path())?;
        std::fs::write(dir.path().join("state"), "blocked")?;
        std::fs::write(dir.path().join("prompt-fails"), "agent-blocked")?;
        let worker = Arc::new(HerdrPaneWorker::new(options(dir.path(), &herdr, &[])));
        let output = Arc::new(Mutex::new(BoundedLog::new(100, 4000)));
        let (tx, _rx) = mpsc::unbounded_channel();
        let running = {
            let worker = Arc::clone(&worker);
            let output = Arc::clone(&output);
            tokio::spawn(async move {
                worker
                    .run(
                        ctx(output, Duration::from_secs(3), Vec::new()),
                        WorkerEventSink::new(tx),
                    )
                    .await
            })
        };
        // Wait until the pane is live.
        for _ in 0..100 {
            if worker.artifact_ref().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let rejected = worker.steer("keep going").await?;
        assert!(
            matches!(rejected, SteerOutcome::Rejected { .. }),
            "{rejected:?}"
        );
        std::fs::remove_file(dir.path().join("prompt-fails"))?;
        std::fs::write(dir.path().join("state"), "working")?;
        let delivered = worker.steer("keep going").await?;
        assert_eq!(delivered, SteerOutcome::Delivered);
        worker.terminate(TerminateReason::Stopped).await?;
        let outcome = tokio::time::timeout(Duration::from_secs(2), running).await???;
        assert!(
            matches!(outcome, WorkerOutcome::Terminated { .. }),
            "{outcome:?}"
        );
        Ok(())
    }

    #[test]
    fn notification_bodies_are_flat_and_bounded() {
        let text = "line one\u{202e}\nline two ".to_owned() + &"x".repeat(500);
        let flat = first_line_bounded(&text, 40);
        assert!(!flat.contains('\u{202e}'));
        assert!(!flat.contains('\n'));
        assert!(flat.chars().count() <= 40);
    }

    #[tokio::test]
    async fn herdr_notifier_is_silent_without_the_env_and_rate_limits_per_event() -> TestResult {
        let dir = tempfile::tempdir()?;
        let herdr = fake_herdr(dir.path())?;
        // No HERDR_ENV: no process is executed even though the binary is reachable.
        let mut context = BTreeMap::new();
        context.insert(
            "FAKE_HERDR_DIR".to_owned(),
            dir.path().display().to_string(),
        );
        let notifier = HerdrNotifier::new(context).with_program(herdr.display().to_string());
        let run_id = RunId::new();
        notifier.notify(RunNotification::Terminal {
            run_id,
            status: FactoryStatus::Finished,
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!dir.path().join("invocations").exists());

        // With HERDR_ENV=1, the first terminal event is delivered and a repeat is dropped.
        let mut context = BTreeMap::new();
        context.insert("HERDR_ENV".to_owned(), "1".to_owned());
        context.insert(
            "FAKE_HERDR_DIR".to_owned(),
            dir.path().display().to_string(),
        );
        let notifier = HerdrNotifier::new(context).with_program(herdr.display().to_string());
        for _ in 0..3 {
            notifier.notify(RunNotification::Terminal {
                run_id,
                status: FactoryStatus::Finished,
            });
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            if let Ok(log) = std::fs::read_to_string(dir.path().join("invocations"))
                && log.contains("notification show")
            {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                return Err("notification was not delivered".into());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let log = std::fs::read_to_string(dir.path().join("invocations"))?;
        assert_eq!(
            log.lines()
                .filter(|l| l.starts_with("notification show"))
                .count(),
            1,
            "{log}"
        );
        Ok(())
    }

    #[test]
    fn append_snapshot_only_adds_what_is_new() {
        let output = Mutex::new(BoundedLog::new(10, 1000));
        let mut previous = String::new();
        append_snapshot(&output, &mut previous, "one\n");
        append_snapshot(&output, &mut previous, "one\ntwo\n");
        append_snapshot(&output, &mut previous, "one\ntwo\n");
        let log = output
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let text = log.tail(usize::MAX);
        assert_eq!(text.matches("one").count(), 1, "{text}");
        assert_eq!(text.matches("two").count(), 1, "{text}");
    }

    #[test]
    fn a_redrawn_footer_or_a_scrolled_window_does_not_log_the_whole_pane_again() {
        let output = Mutex::new(BoundedLog::new(10_000, 10_000));
        let mut previous = String::new();
        append_snapshot(&output, &mut previous, "one\ntwo\n(1s)\n");
        append_snapshot(&output, &mut previous, "one\ntwo\nthree\n(2s)\n");
        append_snapshot(&output, &mut previous, "two\nthree\nfour\n(3s)\n");
        let log = output
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let text = log.tail(usize::MAX);
        for line in ["one", "two", "three", "four"] {
            assert_eq!(text.matches(line).count(), 1, "{line}: {text}");
        }
        assert!(!text.contains("herdr pane output"), "{text}");
    }
}
