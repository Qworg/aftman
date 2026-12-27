//! The optional herdr backend: workers in herdr panes (`docs/04-workers.md` §10).
//!
//! This module is the **only** place in the workspace that names `HERDR_ENV` or runs the
//! `herdr` binary outside the surface composition (AGENTS.md hard rule 6). With
//! `HERDR_ENV` unset nothing here launches a process; the factory falls back to the
//! ordinary subprocess backend and records why.
//!
//! Sequence (verified herdr commands):
//! `pane split --current --direction right --cwd <repo> --no-focus` →
//! `agent start <name> --kind <kind> --pane <id>` →
//! `agent prompt <name> <mission> --wait --timeout <ms>` → poll `agent get` and read
//! `agent read --source recent-unwrapped --lines 200`. `blocked` is signalled as a
//! `WorkerSignal::Blocked` escalation, never treated as stuck; `unknown` never completes
//! and `done`/`idle` only end the *worker turn*, never the run.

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

/// How often the run loop polls `agent get` / reads the pane.
pub const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// A single herdr control invocation is bounded by this unless a longer caller timeout is
/// passed (as for `agent prompt --wait`).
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
    pub poll_interval: Duration,
}

impl HerdrOptions {
    #[must_use]
    pub fn new(kind: impl Into<String>, context: BTreeMap<String, String>) -> Self {
        Self {
            program: DEFAULT_PROGRAM.to_owned(),
            kind: kind.into(),
            context,
            poll_interval: DEFAULT_POLL_INTERVAL,
        }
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
        timeout: Duration,
    ) -> Result<CliOutput, WorkerError> {
        let mut command = Command::new(&self.options.program);
        command
            .args(args)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        command.env_clear();
        command.envs(crate::worker_environment(extra));
        let output = match tokio::time::timeout(timeout, command.output()).await {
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
                    timeout.as_secs()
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

    async fn send_stop_keys(&self, live: &Live) {
        let _ = self
            .cli(
                &["agent", "send-keys", &live.agent, "ctrl+c"],
                &live.extra,
                COMMAND_TIMEOUT,
            )
            .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let _ = self
            .cli(
                &["agent", "send-keys", &live.agent, "esc"],
                &live.extra,
                COMMAND_TIMEOUT,
            )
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

fn extract_state(value: &Value) -> HerdrState {
    fn walk(value: &Value) -> Option<HerdrState> {
        match value {
            Value::Object(map) => {
                for key in ["state", "agent_state", "lifecycle_state"] {
                    if let Some(state) = map
                        .get(key)
                        .and_then(Value::as_str)
                        .and_then(HerdrState::parse)
                    {
                        return Some(state);
                    }
                }
                map.values().find_map(walk)
            }
            Value::Array(items) => items.iter().find_map(walk),
            _ => None,
        }
    }
    walk(value).unwrap_or(HerdrState::Unknown)
}

fn extract_text(value: &Value) -> Option<String> {
    fn walk(value: &Value) -> Option<String> {
        match value {
            Value::String(text) => Some(text.clone()),
            Value::Array(items) => {
                let strings: Vec<&str> = items.iter().filter_map(Value::as_str).collect();
                (!strings.is_empty()).then(|| strings.join("\n"))
            }
            Value::Object(map) => {
                for key in ["text", "output", "content", "lines"] {
                    if let Some(found) = map.get(key).and_then(walk) {
                        return Some(found);
                    }
                }
                map.get("result").and_then(walk)
            }
            _ => None,
        }
    }
    let found = walk(value)?;
    if found.trim().is_empty() {
        None
    } else {
        Some(found)
    }
}

fn append_snapshot(
    output: &Mutex<aftman_core::log::BoundedLog>,
    previous: &mut String,
    text: &str,
) {
    let snapshot = text.trim_end_matches('\n');
    if snapshot.trim().is_empty() || snapshot == previous {
        return;
    }
    let mut log = output
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(suffix) = snapshot.strip_prefix(previous.as_str()) {
        if !suffix.is_empty() {
            log.push(Stream::Stdout, suffix);
            if !suffix.ends_with('\n') {
                log.push(Stream::Stdout, "\n");
            }
        }
    } else {
        log.push(Stream::Stdout, "\n--- herdr pane output ---\n");
        log.push(Stream::Stdout, snapshot);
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

fn is_blocked_error(out: &CliOutput) -> bool {
    let combined = format!("{} {}", out.stderr, out.stdout).to_ascii_lowercase();
    combined.contains("agent_blocked")
        || combined.contains("agent_not_ready")
        || combined.contains("blocked")
}

fn is_not_ready_start(out: &CliOutput) -> bool {
    let combined = format!("{} {}", out.stderr, out.stdout).to_ascii_lowercase();
    combined.contains("agent_not_ready")
}

fn cli_error(what: &str, out: &CliOutput) -> WorkerError {
    let detail = if out.stderr.trim().is_empty() {
        &out.stdout
    } else {
        &out.stderr
    };
    WorkerError::Launch {
        kind: "herdr:pane".to_owned(),
        message: format!("herdr {what} failed: {}", first_line_bounded(detail, 300)),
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
        let deadline = tokio::time::Instant::now() + ctx.timeout;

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
                COMMAND_TIMEOUT,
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

        let start = self
            .cli(
                &[
                    "agent",
                    "start",
                    &name,
                    "--kind",
                    &self.options.kind,
                    "--pane",
                    &pane_id,
                ],
                &extra,
                COMMAND_TIMEOUT,
            )
            .await?;
        if !start.success && !is_not_ready_start(&start) {
            // We created this pane; clean it up before failing. Never close a pane we did
            // not create (docs/04-workers.md §10).
            let _ = self
                .cli(&["pane", "close", &pane_id], &extra, COMMAND_TIMEOUT)
                .await;
            return Err(cli_error("agent start", &start));
        }

        let timeout_ms = u64::try_from(ctx.timeout.as_millis())
            .unwrap_or(u64::MAX)
            .max(1)
            .to_string();
        let prompt = self
            .cli(
                &[
                    "agent",
                    "prompt",
                    &name,
                    &ctx.mission,
                    "--wait",
                    "--timeout",
                    &timeout_ms,
                ],
                &extra,
                ctx.timeout.saturating_add(COMMAND_TIMEOUT),
            )
            .await;
        let mut blocked_reported = false;
        if let Ok(out) = &prompt
            && !out.success
            && is_blocked_error(out)
        {
            blocked_reported = true;
            sink.blocked();
        }

        let mut previous_output = String::new();
        loop {
            if let Some(reason) = *live
                .terminated
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
            {
                return Ok(WorkerOutcome::Terminated { reason });
            }

            let get = self
                .cli(&["agent", "get", &name], &extra, COMMAND_TIMEOUT)
                .await;
            let state = match get {
                Ok(out) if out.success => parse_json(&out.stdout)
                    .as_ref()
                    .map(extract_state)
                    .unwrap_or(HerdrState::Unknown),
                _ => HerdrState::Unknown,
            };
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
                    COMMAND_TIMEOUT,
                )
                .await
                && read.success
            {
                let text = parse_json(&read.stdout)
                    .as_ref()
                    .and_then(extract_text)
                    .or_else(|| (!read.stdout.trim().is_empty()).then(|| read.stdout.clone()));
                if let Some(text) = text {
                    let before = previous_output.clone();
                    append_snapshot(&ctx.output, &mut previous_output, &text);
                    if previous_output != before {
                        sink.activity();
                    }
                }
            }

            match state {
                HerdrState::Blocked => {
                    if !blocked_reported {
                        blocked_reported = true;
                        sink.blocked();
                    }
                }
                HerdrState::Working => blocked_reported = false,
                // `idle`/`done` settle the worker turn only: the runtime still has to
                // assess the work; `done` alone never finishes a run.
                HerdrState::Idle | HerdrState::Done => return Ok(WorkerOutcome::Completed),
                // `unknown` proves nothing: keep polling until a real state or the timeout.
                HerdrState::Unknown => {}
            }
            if tokio::time::Instant::now() >= deadline {
                self.send_stop_keys(&live).await;
                return Ok(WorkerOutcome::TimedOut);
            }

            let wait = tokio::time::sleep(
                self.options
                    .poll_interval
                    .min(deadline.saturating_duration_since(tokio::time::Instant::now())),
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
        let get = self
            .cli(&["agent", "get", &live.agent], &live.extra, COMMAND_TIMEOUT)
            .await?;
        let state = match get {
            ref out if out.success => parse_json(&out.stdout)
                .as_ref()
                .map(extract_state)
                .unwrap_or(HerdrState::Unknown),
            _ => HerdrState::Unknown,
        };
        if state == HerdrState::Blocked {
            return Ok(SteerOutcome::Rejected {
                reason: "the agent is waiting at an approval prompt".to_owned(),
            });
        }
        let out = self
            .cli(
                &["agent", "prompt", &live.agent, message],
                &live.extra,
                COMMAND_TIMEOUT,
            )
            .await?;
        if out.success {
            Ok(SteerOutcome::Delivered)
        } else {
            let detail = if out.stderr.trim().is_empty() {
                &out.stdout
            } else {
                &out.stderr
            };
            Ok(SteerOutcome::Rejected {
                reason: first_line_bounded(detail, 200),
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
        SteerOutcome, TerminateReason, Worker, WorkerCtx, WorkerEventSink, WorkerOutcome,
    };
    use std::collections::BTreeMap;
    use std::os::unix::fs::PermissionsExt as _;
    use std::path::Path;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::sync::mpsc;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    const FAKE_HERDR: &str = r#"#!/bin/sh
dir="${FAKE_HERDR_DIR:?}"
printf '%s\n' "$*" >> "$dir/invocations"
case "$1 $2" in
  "pane split")
    printf '%s\n' '{"result":{"pane":{"pane_id":"w1:p9"}}}'
    ;;
  "agent start")
    if [ -f "$dir/start-fails" ]; then
      printf '%s\n' '{"error":{"code":"agent_not_ready"}}' >&2
      exit 1
    fi
    printf '%s\n' '{"result":{"agent":{"name":"ok"}}}'
    ;;
  "agent prompt")
    if [ -f "$dir/prompt-blocked" ]; then
      printf '%s\n' '{"error":{"code":"agent_blocked"}}' >&2
      exit 1
    fi
    printf '%s\n' '{"result":{"submitted":true}}'
    ;;
  "agent get")
    state=$(cat "$dir/state" 2>/dev/null || echo unknown)
    printf '{"result":{"agent":{"state":"%s"}}}\n' "$state"
    ;;
  "agent read")
    printf '%s\n' '{"result":{"text":"pane output line"}}'
    ;;
  "agent send-keys")
    printf '%s\n' '{"result":{"ok":true}}'
    ;;
  "pane close")
    printf '%s\n' '{"result":{"ok":true}}'
    ;;
  *)
    printf '%s\n' '{"result":{"ok":true}}'
    ;;
esac
"#;

    fn fake_herdr(dir: &Path) -> Result<std::path::PathBuf, std::io::Error> {
        let path = dir.join("herdr");
        std::fs::write(&path, FAKE_HERDR)?;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))?;
        Ok(path)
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
        assert_eq!(worker.artifact_ref().as_deref(), Some("w1:p9"));
        let mut artifact = None;
        while let Ok(signal) = rx.try_recv() {
            if let aftman_core::worker::WorkerSignal::Artifact(id) = signal {
                artifact = Some(id);
            }
        }
        assert_eq!(artifact.as_deref(), Some("w1:p9"));
        let log = output
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let text = log.tail(usize::MAX);
        assert!(text.contains("pane output line"), "{text}");
        Ok(())
    }

    #[tokio::test]
    async fn blocked_is_signalled_and_unknown_never_completes() -> TestResult {
        let dir = tempfile::tempdir()?;
        let herdr = fake_herdr(dir.path())?;
        std::fs::write(dir.path().join("state"), "blocked")?;
        std::fs::write(dir.path().join("prompt-blocked"), "1")?;
        let worker = Arc::new(HerdrPaneWorker::new(options(dir.path(), &herdr, &[])));
        let output = Arc::new(Mutex::new(BoundedLog::new(100, 4000)));
        let (tx, mut rx) = mpsc::unbounded_channel();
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
        // Wait for the blocked signal, then make the agent unknown: it must not complete.
        let mut saw_blocked = false;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while tokio::time::Instant::now() < deadline && !saw_blocked {
            if let Some(aftman_core::worker::WorkerSignal::Blocked) = rx.recv().await {
                saw_blocked = true;
            }
        }
        assert!(saw_blocked, "blocked must be signalled");
        std::fs::write(dir.path().join("state"), "unknown")?;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!running.is_finished(), "unknown must not complete the turn");
        std::fs::write(dir.path().join("state"), "done")?;
        let outcome = tokio::time::timeout(Duration::from_secs(2), running).await???;
        assert_eq!(outcome, WorkerOutcome::Completed);
        Ok(())
    }

    #[tokio::test]
    async fn steer_is_rejected_while_blocked_and_delivered_otherwise() -> TestResult {
        let dir = tempfile::tempdir()?;
        let herdr = fake_herdr(dir.path())?;
        std::fs::write(dir.path().join("state"), "blocked")?;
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
}
