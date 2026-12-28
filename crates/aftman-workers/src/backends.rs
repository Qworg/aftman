//! Per-CLI command construction.
//!
//! These are pure functions from options to a [`CommandSpec`], which is deliberate:
//! argv construction is where a backend silently breaks, and a pure function can be
//! tested against the documented command line without the binary being installed.
//!
//! Three facts were established by reading the installed CLIs and are encoded here:
//!
//! - **`agy` requires the mission attached to the flag.** A bare `--print` consumes the
//!   next token as its prompt, so `agy --print --model x` fails immediately with
//!   *"print took `--model` as its prompt"*. The form is `--print="<mission>"`.
//! - **`pi` has no sandbox flag and no tool-permission flag.** Its `--approve` /
//!   `--no-approve` govern trust of *project-local files*, not tool permissions, so
//!   `sandboxed` cannot be expressed and is refused rather than silently downgraded.
//! - **`claude` has real non-interactive permission control**:
//!   `--permission-mode` and `--permission-prompts`, which is what keeps a headless
//!   run from blocking on a prompt nobody can answer.
//!
//! What stays the same for every worker of a run is [`BackendOptions`]; what changes from
//! one worker to the next is a [`Turn`].
//!
//! See `docs/04-workers.md` §4, §5, and §8.1.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use aftman_core::job::WorkerKind;

use crate::subprocess::CommandSpec;

/// The most bytes allowed in a single argv element.
///
/// Linux caps one argument at 128 KiB (`MAX_ARG_STRLEN`); aftman refuses at half that
/// rather than letting the kernel fail the launch opaquely.
pub const MAX_ARG_BYTES: usize = 64 * 1024;

/// Most entries in Claude's per-repository allowed-tool list (`[workers.claude.allowed_tools]`,
/// docs/04-workers.md §8.1).
pub const MAX_ALLOWED_TOOLS: usize = 32;

/// Longest single Claude allowed-tool entry, in characters. Entries are operator-supplied
/// permission patterns such as `Bash(python3 -m unittest:*)`, not shells.
pub const MAX_ALLOWED_TOOL_CHARS: usize = 256;

/// How a session accepts a mission and further guidance.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SteerProtocol {
    /// No live input channel. `steer` is honestly unsupported.
    None,
    /// `pi --mode rpc`: one JSON object per line on stdin.
    PiRpc,
}

impl SteerProtocol {
    #[must_use]
    pub const fn supports_steering(self) -> bool {
        matches!(self, Self::PiRpc)
    }

    /// The first line to write, when the mission is delivered over stdin.
    #[must_use]
    pub fn initial_prompt(self, mission: &str) -> Option<String> {
        match self {
            Self::None => None,
            Self::PiRpc => Some(pi_rpc_message("prompt", mission, Some("mission"))),
        }
    }

    /// The line that delivers guidance into a running turn.
    ///
    /// `id` is repeated in pi's `response`, which is how the steer learns whether pi queued
    /// it before or after the agent settled (`docs/04-workers.md` §3.2). pi documents that
    /// clients "should correlate by ID rather than response order".
    #[must_use]
    pub fn steer_command(self, message: &str, id: &str) -> Option<String> {
        match self {
            Self::None => None,
            Self::PiRpc => Some(pi_rpc_message("steer", message, Some(id))),
        }
    }

    /// The line that stops the current turn: pi's `abort`, which "aborts the current
    /// operation and waits for the session to become idle". `None` without an input channel.
    #[must_use]
    pub fn abort_command(self) -> Option<String> {
        match self {
            Self::None => None,
            Self::PiRpc => Some(r#"{"type":"abort"}"#.to_owned()),
        }
    }
}

/// Build one pi RPC JSONL command.
///
/// `serde_json` does the escaping: a mission contains newlines, quotes, and braces, and
/// hand-rolling that is how a steering channel silently corrupts.
fn pi_rpc_message(kind: &str, message: &str, id: Option<&str>) -> String {
    let mut object = serde_json::Map::new();
    if let Some(id) = id {
        object.insert("id".to_owned(), serde_json::Value::String(id.to_owned()));
    }
    object.insert(
        "type".to_owned(),
        serde_json::Value::String(kind.to_owned()),
    );
    object.insert(
        "message".to_owned(),
        serde_json::Value::String(message.to_owned()),
    );
    // Cannot fail: the value is a flat object of strings.
    serde_json::to_string(&object).unwrap_or_default()
}

/// What a backend is allowed to do without asking.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PermissionMode {
    /// Apply the strongest non-interactive restriction the backend offers.
    #[default]
    Sandboxed,
    /// Suppress approvals entirely. Requires an explicit acknowledgement.
    AutoApprove,
    /// Leave approvals in place. Only valid where a human can answer.
    Interactive,
}

/// Per-run backend options.
#[derive(Debug, Clone, Default)]
pub struct BackendOptions {
    pub model: Option<String>,
    /// Reasoning effort, where the backend accepts one.
    pub effort: Option<String>,
    /// Override the executable name or path.
    pub executable: Option<String>,
    pub permissions: PermissionMode,
    /// Assert that isolation is provided externally (a container, a VM, or a
    /// throwaway checkout), which is what makes `Sandboxed` honest for `pi`.
    pub external_sandbox: bool,
    /// Whether a human can answer an approval prompt. True only on the herdr surface.
    pub human_available: bool,
    /// The argv template for `WorkerKind::Generic`, with `{mission_file}`,
    /// `{repo}`, and `{model}` placeholders.
    pub command_template: Option<String>,
    /// Prefer a live-input mode where one exists. Only `pi` has one, and it changes the
    /// entire launch shape (`--mode rpc` versus `--print --mode json`).
    pub prefer_steering: bool,
    /// Claude's per-repository tool allowlist, passed as `--allowedTools` under the
    /// `sandboxed` posture (`docs/04-workers.md` §8.1). Each entry is a Claude tool
    /// permission pattern such as `Bash(python3 -m unittest:*)`.
    pub allowed_tools: Vec<String>,
    pub extra_args: Vec<String>,
}

impl BackendOptions {
    fn program(&self, default: &str, kind: WorkerKind) -> String {
        let _ = kind;
        self.executable
            .clone()
            .unwrap_or_else(|| default.to_owned())
    }
}

/// What changes from one worker to the next on the same backend.
///
/// [`BackendOptions`] is the run's; a `Turn` is the worker's, built from its
/// `WorkerCtx`. Kept apart so a per-worker value can never leak into the next worker
/// through options that outlive it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Turn {
    /// The supervisor's own limit for this worker (`WorkerCtx::timeout`). `agy` is given
    /// a little less of it as `--print-timeout` ([`print_timeout`]); `None` passes no
    /// limit to the CLI.
    pub timeout: Option<Duration>,
    /// The worker is a verifier. `claude` then runs `--no-session-persistence`, so the
    /// verifier's session is never written to disk: it is not the coding session, nothing
    /// may resume it, and it must not pollute the operator's session list.
    pub verifier: bool,
    /// The backend session this worker continues (`WorkerCtx::resume`): `claude --resume
    /// <id>`, `agy --conversation <id>`. Checked again here, where it becomes an argument.
    pub resume: Option<String>,
}

impl Turn {
    /// The turn a worker's context describes.
    #[must_use]
    pub fn of(ctx: &aftman_core::worker::WorkerCtx) -> Self {
        Self {
            timeout: Some(ctx.timeout),
            verifier: ctx.task == aftman_core::job::TaskKind::Verify,
            resume: ctx.resume.clone(),
        }
    }
}

/// The session a turn continues, checked where it becomes an argument.
///
/// Defence in depth: the runtime only passes an id `activity::is_valid_session_id`
/// accepted when the stream was decoded, and this checks it again rather than trust that
/// nothing changed it on the way. A verifier never continues a session: it is not the
/// coding session, and the runtime never asks for it.
fn resume_id(turn: &Turn) -> Result<Option<&str>, SpecError> {
    let Some(id) = turn.resume.as_deref() else {
        return Ok(None);
    };
    if turn.verifier {
        return Err(SpecError::VerifierResume);
    }
    if !aftman_core::activity::is_valid_session_id(id) {
        return Err(SpecError::InvalidSessionId);
    }
    Ok(Some(id))
}

/// The most headroom [`print_timeout`] keeps between the CLI's limit and the supervisor's.
pub const PRINT_TIMEOUT_HEADROOM: Duration = Duration::from_secs(30);

/// The `--print-timeout` given to `agy` for a worker the supervisor will stop at
/// `worker_timeout`: that, less a tenth of it, at most [`PRINT_TIMEOUT_HEADROOM`].
///
/// The CLI's clock must run out first. When it does, `agy` ends the turn itself, says so
/// (`result.status: ERROR`, `finished_reason: print_timeout`, exit 3; recorded in
/// `agy/failed-print-timeout.jsonl`) and returns its partial result, all of which is
/// decoded and kept. When the supervisor's runs out first, the process group is killed
/// and nothing of the sort is said. The supervisor's limit is never extended to make
/// room: it stays the backstop for a CLI that does not stop on its own.
#[must_use]
pub fn print_timeout(worker_timeout: Duration) -> Duration {
    let headroom = (worker_timeout / 10).min(PRINT_TIMEOUT_HEADROOM);
    worker_timeout.saturating_sub(headroom)
}

/// A duration as Go's `time.ParseDuration` reads it (`agy` is a Go program): whole
/// seconds as `<n>s`, anything finer as `<n>ms`. `None` below a millisecond, which no CLI
/// limit can mean.
fn go_duration(duration: Duration) -> Option<String> {
    let millis = duration.as_millis();
    if millis == 0 {
        None
    } else if millis.is_multiple_of(1000) {
        Some(format!("{}s", millis / 1000))
    } else {
        Some(format!("{millis}ms"))
    }
}

/// Why a backend cannot be launched as configured.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SpecError {
    #[error(
        "`{kind}` cannot express `sandboxed`: it has no sandbox flag and no \
         tool-permission flag, so aftman will not claim to have restricted it. Either \
         provide isolation externally (a container, VM or throwaway checkout) and say so \
         with `--external-sandbox`, or accept `--permissions auto-approve` (which needs \
         AFTMAN_ACK_UNSANDBOXED=1 in the environment of the client that starts the run)."
    )]
    SandboxNotExpressible { kind: String },

    #[error(
        "`interactive` permissions are only valid where a human can answer an approval \
         prompt, which means the herdr surface. A headless daemon would hang."
    )]
    InteractiveNeedsHuman,

    #[error("the mission is {bytes} bytes, over the {limit} byte single-argument limit")]
    MissionTooLong { bytes: usize, limit: usize },

    #[error("unknown placeholder `{{{0}}}` in the generic command template")]
    UnknownPlaceholder(String),

    #[error("the generic command template is empty")]
    EmptyTemplate,

    // The message rather than the `io::Error`: this enum is compared in tests, and
    // `io::Error` is neither `Clone` nor `Eq`.
    #[error("could not write the mission file at {path}: {message}")]
    MissionFile { path: String, message: String },

    #[error("`{kind}` cannot be built here: {reason}")]
    UnsupportedBackend { kind: String, reason: String },

    // The id itself is not echoed: it came from a worker's stream.
    #[error(
        "the session to resume is not an id aftman may pass as an argument (1 to 128 of \
         [A-Za-z0-9_-], not starting with `-`)"
    )]
    InvalidSessionId,

    #[error("a verifier never resumes a session")]
    VerifierResume,

    #[error("claude's allowed-tools list has {count} entries, over the {limit} entry limit")]
    TooManyAllowedTools { count: usize, limit: usize },

    #[error("a claude allowed-tools entry is invalid: {reason}")]
    InvalidAllowedTool { reason: &'static str },

    #[error(
        "aftman does not know how to pass {what} to a herdr `{kind}` agent, and will not \
         record a setting it did not apply. For permissions, use `--permissions interactive` \
         (the agent asks in its pane) or `--external-sandbox`."
    )]
    HerdrAgentOption { kind: String, what: &'static str },
}

/// Check Claude's per-repository allowed-tool list at both configuration and launch time.
///
/// The entries become literal argv elements (never a shell), but they are still bounded and
/// checked for empty/control text so a config typo cannot turn into an opaque launch error.
pub fn validate_allowed_tools(tools: &[String]) -> Result<(), SpecError> {
    if tools.len() > MAX_ALLOWED_TOOLS {
        return Err(SpecError::TooManyAllowedTools {
            count: tools.len(),
            limit: MAX_ALLOWED_TOOLS,
        });
    }
    for tool in tools {
        if tool.trim().is_empty() {
            return Err(SpecError::InvalidAllowedTool {
                reason: "an entry is empty",
            });
        }
        if tool.chars().count() > MAX_ALLOWED_TOOL_CHARS {
            return Err(SpecError::InvalidAllowedTool {
                reason: "an entry is over 256 characters",
            });
        }
        if tool.chars().any(char::is_control) {
            return Err(SpecError::InvalidAllowedTool {
                reason: "an entry contains a control character",
            });
        }
    }
    Ok(())
}

/// Check the mission fits in one argv element.
fn check_mission_len(mission: &str) -> Result<(), SpecError> {
    if mission.len() > MAX_ARG_BYTES {
        return Err(SpecError::MissionTooLong {
            bytes: mission.len(),
            limit: MAX_ARG_BYTES,
        });
    }
    Ok(())
}

/// `pi` in one-shot JSON mode: structured progress, then exit.
#[must_use]
pub fn pi_oneshot(mission: &str, options: &BackendOptions) -> CommandSpec {
    let mut args = vec![
        "--print".to_owned(),
        "--mode".to_owned(),
        "json".to_owned(),
        // A supervised run must not pollute or resume a human's session.
        "--no-session".to_owned(),
        // Project-local files include extensions and skills that execute code, so a
        // cloned repository does not get to load them implicitly.
        "--no-approve".to_owned(),
    ];
    if let Some(model) = &options.model {
        args.push("--model".to_owned());
        args.push(model.clone());
    }
    if let Some(effort) = &options.effort {
        args.push("--thinking".to_owned());
        args.push(effort.clone());
    }
    args.extend(options.extra_args.iter().cloned());
    args.push("--".to_owned());
    args.push(mission.to_owned());

    CommandSpec {
        program: options.program("pi", WorkerKind::Pi),
        args,
        env: Vec::new(),
        steer: SteerProtocol::None,
        working_dir_is_repo: true,
    }
}

/// `pi` in RPC mode: a long-lived session with a real steering channel.
///
/// The mission is *not* in argv; it is the first JSONL line on stdin, which is why this
/// returns a spec rather than taking a mission.
#[must_use]
pub fn pi_rpc(options: &BackendOptions) -> CommandSpec {
    let mut args = vec![
        "--mode".to_owned(),
        "rpc".to_owned(),
        "--no-session".to_owned(),
        "--no-approve".to_owned(),
    ];
    if let Some(model) = &options.model {
        args.push("--model".to_owned());
        args.push(model.clone());
    }
    if let Some(effort) = &options.effort {
        args.push("--thinking".to_owned());
        args.push(effort.clone());
    }
    args.extend(options.extra_args.iter().cloned());

    CommandSpec {
        program: options.program("pi", WorkerKind::Pi),
        args,
        env: Vec::new(),
        steer: SteerProtocol::PiRpc,
        working_dir_is_repo: true,
    }
}

/// `agy` in print mode.
///
/// The mission is attached to `--print=`, which is not cosmetic: a bare `--print`
/// consumes the following token as its prompt.
pub fn agy(mission: &str, options: &BackendOptions, turn: &Turn) -> Result<CommandSpec, SpecError> {
    check_mission_len(mission)?;
    let resume = resume_id(turn)?;
    let mut args = vec![
        format!("--print={mission}"),
        "--output-format".to_owned(),
        "stream-json".to_owned(),
    ];
    // Recorded on agy 1.5.25: `--conversation <result.conversation_id>` continues it.
    if let Some(id) = resume {
        args.push("--conversation".to_owned());
        args.push(id.to_owned());
    }
    // The CLI's limit inside the supervisor's, so the CLI ends the turn and says why.
    if let Some(limit) = turn.timeout.map(print_timeout).and_then(go_duration) {
        args.push("--print-timeout".to_owned());
        args.push(limit);
    }
    if let Some(model) = &options.model {
        args.push("--model".to_owned());
        args.push(model.clone());
    }
    if let Some(effort) = &options.effort {
        args.push("--effort".to_owned());
        args.push(effort.clone());
    }
    match options.permissions {
        PermissionMode::Sandboxed => args.push("--sandbox".to_owned()),
        PermissionMode::AutoApprove => args.push("--dangerously-skip-permissions".to_owned()),
        PermissionMode::Interactive => {}
    }
    args.extend(options.extra_args.iter().cloned());

    Ok(CommandSpec {
        program: options.program("agy", WorkerKind::Agy),
        args,
        env: Vec::new(),
        steer: SteerProtocol::None,
        working_dir_is_repo: true,
    })
}

/// `claude` in print mode with real permission control.
pub fn claude(
    mission: &str,
    options: &BackendOptions,
    turn: &Turn,
) -> Result<CommandSpec, SpecError> {
    check_mission_len(mission)?;
    let resume = resume_id(turn)?;
    let mut args = vec![
        "-p".to_owned(),
        "--output-format".to_owned(),
        "stream-json".to_owned(),
        "--verbose".to_owned(),
    ];
    // Recorded on claude 2.1.340: `--resume <session_id>` continues it under the same id.
    // Before the `--`, which the mission still follows.
    if let Some(id) = resume {
        args.push("--resume".to_owned());
        args.push(id.to_owned());
    }
    // Only valid with `-p`, which every claude worker runs.
    if turn.verifier {
        args.push("--no-session-persistence".to_owned());
        // The verifier reports a structured verdict; claude returns it as `structured_output`
        // on the final result event (`docs/04-workers.md` §6).
        args.push("--json-schema".to_owned());
        args.push(aftman_core::activity::VERIFIER_JSON_SCHEMA.to_owned());
    }
    match options.permissions {
        // Edits are the point; anything else that would prompt is denied rather than
        // blocking a daemon that nobody can answer.
        PermissionMode::Sandboxed => {
            args.push("--permission-mode".to_owned());
            args.push("acceptEdits".to_owned());
            args.push("--permission-prompts".to_owned());
            args.push("none".to_owned());
            if !options.allowed_tools.is_empty() {
                validate_allowed_tools(&options.allowed_tools)?;
                args.push("--allowedTools".to_owned());
                args.extend(options.allowed_tools.iter().cloned());
            }
        }
        PermissionMode::AutoApprove => {
            args.push("--permission-mode".to_owned());
            args.push("bypassPermissions".to_owned());
        }
        PermissionMode::Interactive => {}
    }
    if let Some(model) = &options.model {
        args.push("--model".to_owned());
        args.push(model.clone());
    }
    if let Some(effort) = &options.effort {
        args.push("--effort".to_owned());
        args.push(effort.clone());
    }
    args.extend(options.extra_args.iter().cloned());
    args.push("--".to_owned());
    args.push(mission.to_owned());

    Ok(CommandSpec {
        program: options.program("claude", WorkerKind::Claude),
        args,
        env: Vec::new(),
        steer: SteerProtocol::None,
        working_dir_is_repo: true,
    })
}

/// The arguments for an agent started in a herdr pane: its model, effort and permission
/// posture, in the flags its own CLI takes interactively.
///
/// A posture that cannot be passed is refused, as it is for the subprocess backends: the run
/// records the posture, so it must be the one the agent was given. Unlike a `claude -p`
/// worker, a `sandboxed` claude here still asks, because a person can answer in the pane.
///
/// # Errors
/// A setting this agent kind has no known flag for, or an invalid allowed-tools entry.
pub fn herdr_agent_args(kind: &str, options: &BackendOptions) -> Result<Vec<String>, SpecError> {
    let mut args: Vec<String> = Vec::new();
    let mut flag = |name: &str, value: Option<&str>| {
        args.push(name.to_owned());
        args.extend(value.map(str::to_owned));
    };
    let (posture_ok, effort_flag) = match kind {
        "claude" => {
            match options.permissions {
                PermissionMode::Sandboxed => {
                    flag("--permission-mode", Some("acceptEdits"));
                    if !options.allowed_tools.is_empty() {
                        validate_allowed_tools(&options.allowed_tools)?;
                        flag("--allowedTools", None);
                        for tool in &options.allowed_tools {
                            flag(tool, None);
                        }
                    }
                }
                PermissionMode::AutoApprove => {
                    flag("--permission-mode", Some("bypassPermissions"));
                }
                PermissionMode::Interactive => {}
            }
            (true, Some("--effort"))
        }
        "agy" => {
            match options.permissions {
                PermissionMode::Sandboxed => flag("--sandbox", None),
                PermissionMode::AutoApprove => flag("--dangerously-skip-permissions", None),
                PermissionMode::Interactive => {}
            }
            (true, Some("--effort"))
        }
        "pi" => {
            // As for the subprocess: the repository's own extensions are not loaded, and
            // `sandboxed` is honest only over isolation someone else provides.
            validate(WorkerKind::Pi, options)?;
            flag("--no-approve", None);
            (true, Some("--thinking"))
        }
        _ => (
            options.permissions == PermissionMode::Interactive
                || (options.permissions == PermissionMode::Sandboxed && options.external_sandbox),
            None,
        ),
    };
    let refuse = |what| {
        Err(SpecError::HerdrAgentOption {
            kind: kind.to_owned(),
            what,
        })
    };
    if !posture_ok {
        return refuse("this permission posture");
    }
    if let Some(effort) = &options.effort {
        match effort_flag {
            Some(name) => flag(name, Some(effort)),
            None => return refuse("an effort"),
        }
    }
    if let Some(model) = &options.model {
        if effort_flag.is_none() {
            return refuse("a model");
        }
        flag("--model", Some(model));
    }
    Ok(args)
}

/// Write a mission file readable by this user only, in a directory only this user can
/// enter. The mission is the job text, which is as sensitive as the run's own directory
/// and must not outlive the run (the worker removes the file when it ends).
fn write_mission_file(path: &std::path::Path, mission: &str) -> std::io::Result<()> {
    use std::io::Write as _;
    use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _, PermissionsExt as _};
    if let Some(parent) = path.parent() {
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(parent)?;
        // A directory left by an older version may be wider; tighten what is ours.
        let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
    }
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(mission.as_bytes())
}

/// An operator-supplied command, with the mission written to a file.
///
/// The mission goes to a file rather than into the command line so that a long prompt
/// never lands in `argv` or in a process listing, and so the template cannot be made to
/// run a shell.
pub fn generic(
    template: &str,
    mission: &str,
    repo: &std::path::Path,
    model: Option<&str>,
    mission_file: &std::path::Path,
) -> Result<CommandSpec, SpecError> {
    if template.trim().is_empty() {
        return Err(SpecError::EmptyTemplate);
    }
    write_mission_file(mission_file, mission).map_err(|error| SpecError::MissionFile {
        path: mission_file.display().to_string(),
        message: error.to_string(),
    })?;

    let mut args = Vec::new();
    for token in tokenize(template) {
        let replaced = token
            .replace("{mission_file}", &mission_file.display().to_string())
            .replace("{repo}", &repo.display().to_string())
            .replace("{model}", model.unwrap_or(""))
            // `{mission}` is offered but discouraged: it can exceed an argv limit.
            .replace("{mission}", mission);
        if let Some(start) = replaced.find('{') {
            let rest = &replaced[start..];
            if let Some(end) = rest.find('}') {
                return Err(SpecError::UnknownPlaceholder(rest[1..end].to_owned()));
            }
        }
        args.push(replaced);
    }

    Ok(CommandSpec {
        program: args.first().cloned().unwrap_or_default(),
        args: args.into_iter().skip(1).collect(),
        env: Vec::new(),
        steer: SteerProtocol::None,
        working_dir_is_repo: true,
    })
}

/// Check a backend/options combination without needing a mission.
///
/// This is deliberately separate from [`build`] so the runtime can validate at
/// **startup**. A posture the backend cannot express must fail before any run state
/// exists, not after a worker has been announced and then failed to launch.
pub fn validate(kind: WorkerKind, options: &BackendOptions) -> Result<(), SpecError> {
    // `interactive` needs a human, which a headless daemon does not have.
    if options.permissions == PermissionMode::Interactive && !options.human_available {
        return Err(SpecError::InteractiveNeedsHuman);
    }
    match kind {
        WorkerKind::Pi => {
            if options.permissions == PermissionMode::Sandboxed && !options.external_sandbox {
                // Honest failure. Passing a flag `pi` does not have would crash on
                // launch; passing nothing would leave an unpinned posture in a headless
                // daemon with no record of it.
                Err(SpecError::SandboxNotExpressible {
                    kind: "pi".to_owned(),
                })
            } else {
                Ok(())
            }
        }
        WorkerKind::Generic => {
            if options
                .command_template
                .as_deref()
                .is_none_or(|t| t.trim().is_empty())
            {
                Err(SpecError::EmptyTemplate)
            } else {
                Ok(())
            }
        }
        WorkerKind::HerdrPane => Err(SpecError::UnsupportedBackend {
            kind: "herdr:pane".to_owned(),
            reason: "herdr panes are driven by the herdr surface, not by a command line".to_owned(),
        }),
        WorkerKind::Claude => {
            validate_allowed_tools(&options.allowed_tools)?;
            Ok(())
        }
        WorkerKind::Agy | WorkerKind::Simulated => Ok(()),
    }
}

/// Whether a backend will have a live input channel as configured.
///
/// Needed before a run starts, because policy decides whether to propose `Steer` or
/// degrade to `stop`/`retry` based on it. Only `pi` has such a channel today.
#[must_use]
pub fn supports_steering(kind: WorkerKind, options: &BackendOptions) -> bool {
    matches!(kind, WorkerKind::Pi) && options.prefer_steering
}

/// Split a command template into argv, honouring quotes.
///
/// A plain `split_whitespace` would turn `sh -c 'echo hi'` into four arguments and
/// quietly run something different from what was typed. This does not invoke a shell —
/// aftman never does — it only groups the tokens a shell *would* have grouped.
#[must_use]
pub fn tokenize(template: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut chars = template.chars().peekable();
    let mut in_token = false;

    while let Some(c) = chars.next() {
        match c {
            '\'' => {
                // Single quotes: literal until the closing quote.
                in_token = true;
                for inner in chars.by_ref() {
                    if inner == '\'' {
                        break;
                    }
                    current.push(inner);
                }
            }
            '"' => {
                in_token = true;
                // Double quotes: an escaped character is literal.
                while let Some(inner) = chars.next() {
                    if inner == '"' {
                        break;
                    }
                    if inner == '\\' {
                        if let Some(escaped) = chars.next() {
                            current.push(escaped);
                        }
                        continue;
                    }
                    current.push(inner);
                }
            }
            c if c.is_whitespace() => {
                if in_token {
                    tokens.push(std::mem::take(&mut current));
                    in_token = false;
                }
            }
            c => {
                in_token = true;
                current.push(c);
            }
        }
    }
    if in_token {
        tokens.push(current);
    }
    tokens
}

/// Validate a backend/options combination, and build its spec.
///
/// This is the single entry point the runtime uses, so a backend that cannot express
/// the requested posture fails at startup rather than launching something unpinned.
pub fn build(
    kind: WorkerKind,
    mission: &str,
    options: &BackendOptions,
    turn: &Turn,
    mission_file: &std::path::Path,
    repo: &std::path::Path,
) -> Result<CommandSpec, SpecError> {
    validate(kind, options)?;

    match kind {
        WorkerKind::Pi => {
            if options.prefer_steering {
                Ok(pi_rpc(options))
            } else {
                Ok(pi_oneshot(mission, options))
            }
        }
        WorkerKind::Agy => agy(mission, options, turn),
        WorkerKind::Claude => claude(mission, options, turn),
        WorkerKind::Generic => {
            // `validate` has already established that a template is present.
            let template = options.command_template.as_deref().unwrap_or_default();
            generic(
                template,
                mission,
                repo,
                options.model.as_deref(),
                mission_file,
            )
        }
        WorkerKind::HerdrPane => Err(SpecError::UnsupportedBackend {
            kind: "herdr:pane".to_owned(),
            reason: "herdr panes are driven by the herdr surface, not by a command line".to_owned(),
        }),
        WorkerKind::Simulated => Ok(CommandSpec {
            program: String::new(),
            args: Vec::new(),
            env: Vec::new(),
            steer: SteerProtocol::None,
            working_dir_is_repo: false,
        }),
    }
}

/// The one-shot spec a preflight checks, with every optional flag set so the flags it
/// extracts are a superset of what a real run passes.
///
/// Built by the same functions a run uses, so a preflight can never check a list that has
/// drifted from the argv the backend actually receives. `None` for a backend that is not
/// driven through a one-shot CLI (generic templates are the operator's own argv).
#[must_use]
pub fn preflight_spec(kind: WorkerKind, mission: &str) -> Option<Result<CommandSpec, SpecError>> {
    let options = BackendOptions {
        model: Some("preflight-model".to_owned()),
        effort: Some("medium".to_owned()),
        executable: None,
        permissions: PermissionMode::Sandboxed,
        external_sandbox: true,
        human_available: false,
        command_template: None,
        prefer_steering: false,
        allowed_tools: vec!["Bash(preflight:*)".to_owned()],
        extra_args: Vec::new(),
    };
    // A limit and a session, so `agy`'s `--print-timeout` and each backend's resume flag
    // are among the flags checked.
    let turn = Turn {
        timeout: Some(Duration::from_secs(45 * 60)),
        resume: Some("preflight-session".to_owned()),
        ..Turn::default()
    };
    match kind {
        WorkerKind::Pi => Some(Ok(pi_oneshot(mission, &options))),
        WorkerKind::Agy => Some(agy(mission, &options, &turn)),
        WorkerKind::Claude => Some(claude(mission, &options, &turn)),
        WorkerKind::Generic | WorkerKind::Simulated | WorkerKind::HerdrPane => None,
    }
}

/// Every flag a run may pass to `kind`, in order: the union over the turns it builds —
/// a coding worker's and a verifier's — each with every optional flag set.
///
/// What `aftman doctor` checks against the installed CLI's `--help`. A flag only one kind
/// of turn passes (`claude --no-session-persistence`, for a verifier) would otherwise be
/// missed by a check made on one spec. `None` as for [`preflight_spec`].
#[must_use]
pub fn preflight_flags(kind: WorkerKind, mission: &str) -> Option<Result<Vec<String>, SpecError>> {
    let coding = preflight_spec(kind, mission)?;
    let verifier_turn = Turn {
        timeout: Some(Duration::from_secs(45 * 60)),
        verifier: true,
        resume: None,
    };
    let options = BackendOptions {
        model: Some("preflight-model".to_owned()),
        effort: Some("medium".to_owned()),
        permissions: PermissionMode::Sandboxed,
        external_sandbox: true,
        allowed_tools: vec!["Bash(preflight:*)".to_owned()],
        ..BackendOptions::default()
    };
    let verifier = match kind {
        WorkerKind::Agy => Some(agy(mission, &options, &verifier_turn)),
        WorkerKind::Claude => Some(claude(mission, &options, &verifier_turn)),
        _ => None,
    };
    Some((|| {
        let mut flags = spec_flags(&coding?.args);
        if let Some(verifier) = verifier {
            for flag in spec_flags(&verifier?.args) {
                if !flags.contains(&flag) {
                    flags.push(flag);
                }
            }
        }
        Ok(flags)
    })())
}

/// The one-shot spec a live one-turn probe runs: the CLI's own defaults, no overrides.
///
/// Deliberately distinct from [`preflight_spec`], which sets *every* optional flag —
/// including a placeholder model — so the `--help` check can see them. Passing that
/// placeholder to a real turn makes the provider reject the request, which turns a probe
/// into a false alarm about the CLI.
#[must_use]
pub fn probe_spec(kind: WorkerKind, mission: &str) -> Option<Result<CommandSpec, SpecError>> {
    let options = BackendOptions {
        model: None,
        effort: None,
        executable: None,
        permissions: PermissionMode::Sandboxed,
        external_sandbox: true,
        human_available: false,
        command_template: None,
        prefer_steering: false,
        allowed_tools: Vec::new(),
        extra_args: Vec::new(),
    };
    let turn = Turn::default();
    match kind {
        WorkerKind::Pi => Some(Ok(pi_oneshot(mission, &options))),
        WorkerKind::Agy => Some(agy(mission, &options, &turn)),
        WorkerKind::Claude => Some(claude(mission, &options, &turn)),
        WorkerKind::Generic | WorkerKind::Simulated | WorkerKind::HerdrPane => None,
    }
}

/// The `pi --mode rpc` session a live probe runs: the CLI's own defaults, as [`probe_spec`].
///
/// The one launch shape a run may use only after this probe has verified it against the
/// installed pi (`docs/04-workers.md` §12).
#[must_use]
pub fn rpc_probe_spec() -> CommandSpec {
    pi_rpc(&BackendOptions {
        model: None,
        effort: None,
        executable: None,
        permissions: PermissionMode::Sandboxed,
        external_sandbox: true,
        human_available: false,
        command_template: None,
        prefer_steering: true,
        allowed_tools: Vec::new(),
        extra_args: Vec::new(),
    })
}

/// The distinct flags an argv passes, in order.
///
/// `--print=<mission>` yields `--print`, a bare `--` is a separator rather than a flag, and
/// a flag's *value* is not a flag. Used to check an installed CLI's `--help` against what
/// this module builds.
#[must_use]
pub fn spec_flags(args: &[String]) -> Vec<String> {
    let mut flags: Vec<String> = Vec::new();
    for arg in args {
        if !arg.starts_with('-') || arg == "--" || arg == "-" {
            continue;
        }
        let flag = arg.split('=').next().unwrap_or(arg.as_str()).to_owned();
        if !flags.contains(&flag) {
            flags.push(flag);
        }
    }
    flags
}

#[cfg(test)]
mod tests {
    use super::{
        BackendOptions, MAX_ARG_BYTES, PRINT_TIMEOUT_HEADROOM, PermissionMode, SpecError,
        SteerProtocol, Turn, agy, build, claude, generic, pi_oneshot, pi_rpc, preflight_flags,
        preflight_spec, print_timeout, probe_spec, spec_flags,
    };
    use aftman_core::job::WorkerKind;
    use std::time::Duration;

    fn opts() -> BackendOptions {
        BackendOptions::default()
    }

    fn auto() -> BackendOptions {
        BackendOptions {
            permissions: PermissionMode::AutoApprove,
            ..BackendOptions::default()
        }
    }

    // ---- agy ---------------------------------------------------------------

    #[test]
    fn agy_attaches_the_mission_to_the_print_flag() -> Result<(), SpecError> {
        // Verified against agy 1.3.3: a bare `--print` consumes the *next* token as its
        // prompt, so `agy --print --model m` fails with
        // "print took \"--model\" as its prompt".
        let spec = agy("do the thing", &opts(), &Turn::default())?;
        let first = spec.args.first().ok_or(SpecError::EmptyTemplate)?;
        assert_eq!(first, "--print=do the thing");
        assert!(
            !spec.args.iter().any(|a| a == "--print"),
            "a bare --print would swallow the next flag: {:?}",
            spec.args
        );
        Ok(())
    }

    #[test]
    fn agy_translates_the_permission_posture() -> Result<(), SpecError> {
        let sandboxed = agy("m", &opts(), &Turn::default())?;
        assert!(sandboxed.args.iter().any(|a| a == "--sandbox"));

        let auto = agy("m", &auto(), &Turn::default())?;
        assert!(
            auto.args
                .iter()
                .any(|a| a == "--dangerously-skip-permissions")
        );

        let interactive = agy(
            "m",
            &BackendOptions {
                permissions: PermissionMode::Interactive,
                human_available: true,
                ..BackendOptions::default()
            },
            &Turn::default(),
        )?;
        assert!(!interactive.args.iter().any(|a| a.starts_with("--sandbox")));
        assert!(!interactive.args.iter().any(|a| a.contains("dangerously")));
        Ok(())
    }

    #[test]
    fn agy_streams_json_and_pins_model_and_effort() -> Result<(), SpecError> {
        let spec = agy(
            "m",
            &BackendOptions {
                model: Some("fast".to_owned()),
                effort: Some("high".to_owned()),
                ..auto()
            },
            &Turn::default(),
        )?;
        assert!(
            spec.args
                .windows(2)
                .any(|w| w == ["--output-format", "stream-json"])
        );
        assert!(spec.args.windows(2).any(|w| w == ["--model", "fast"]));
        assert!(spec.args.windows(2).any(|w| w == ["--effort", "high"]));
        Ok(())
    }

    #[test]
    fn agy_is_given_a_print_timeout_inside_the_worker_timeout() -> Result<(), SpecError> {
        // `docs/04-workers.md` §4: the CLI's clock runs out first, so agy ends the turn
        // itself and says `print_timeout` with its partial result, rather than being killed
        // by the supervisor with nothing said.
        let turn = Turn {
            timeout: Some(Duration::from_secs(45 * 60)),
            ..Turn::default()
        };
        let spec = agy("m", &opts(), &turn)?;
        assert!(
            spec.args
                .windows(2)
                .any(|w| w == ["--print-timeout", "2670s"]),
            "{:?}",
            spec.args
        );
        // The mission stays attached to `--print`, wherever the limit goes.
        assert_eq!(spec.args.first().map(String::as_str), Some("--print=m"));

        // A short limit keeps a tenth back, in milliseconds when it is not whole seconds.
        let short = Turn {
            timeout: Some(Duration::from_millis(1500)),
            ..Turn::default()
        };
        let spec = agy("m", &opts(), &short)?;
        assert!(
            spec.args
                .windows(2)
                .any(|w| w == ["--print-timeout", "1350ms"]),
            "{:?}",
            spec.args
        );
        Ok(())
    }

    #[test]
    fn agy_without_a_limit_passes_none() -> Result<(), SpecError> {
        let spec = agy("m", &opts(), &Turn::default())?;
        assert!(!spec.args.iter().any(|a| a == "--print-timeout"));
        // Nor for a limit too small to say.
        let tiny = Turn {
            timeout: Some(Duration::from_micros(500)),
            ..Turn::default()
        };
        let spec = agy("m", &opts(), &tiny)?;
        assert!(!spec.args.iter().any(|a| a == "--print-timeout"));
        Ok(())
    }

    #[test]
    fn the_print_timeout_always_runs_out_before_the_supervisors() {
        for secs in [1, 10, 60, 300, 2700, 86_400] {
            let worker = Duration::from_secs(secs);
            let cli = print_timeout(worker);
            assert!(cli < worker, "{secs}s: {cli:?}");
            assert!(worker - cli <= PRINT_TIMEOUT_HEADROOM, "{secs}s: {cli:?}");
        }
        assert_eq!(print_timeout(Duration::ZERO), Duration::ZERO);
    }

    #[test]
    fn a_claude_verifier_does_not_persist_its_session() -> Result<(), SpecError> {
        // `docs/04-workers.md` §5: a verifier's session must not pollute the coding
        // session, and nothing may resume it.
        let verifier = Turn {
            verifier: true,
            ..Turn::default()
        };
        let spec = claude("verify", &opts(), &verifier)?;
        assert!(spec.args.iter().any(|a| a == "--no-session-persistence"));
        // Only valid with `-p`, and before the separator, so it is a flag, not mission.
        assert!(spec.args.iter().any(|a| a == "-p"));
        let flag = spec
            .args
            .iter()
            .position(|a| a == "--no-session-persistence");
        let separator = spec.args.iter().position(|a| a == "--");
        assert!(flag < separator, "{:?}", spec.args);

        // A coding worker's session persists: it is what a retry may resume.
        let coding = claude("code", &opts(), &Turn::default())?;
        assert!(!coding.args.iter().any(|a| a == "--no-session-persistence"));
        Ok(())
    }

    #[test]
    fn a_turn_is_read_from_the_workers_context() {
        use aftman_core::job::TaskKind;
        use std::sync::{Arc, Mutex};
        let mut ctx = aftman_core::worker::WorkerCtx {
            id: aftman_core::ids::WorkerId::new(),
            kind: WorkerKind::Claude,
            task: TaskKind::Code,
            repo: std::path::PathBuf::from("/repo"),
            mission: "m".to_owned(),
            model: None,
            timeout: Duration::from_secs(90),
            env: Vec::new(),
            output: Arc::new(Mutex::new(aftman_core::log::BoundedLog::new(64, 64))),
            activity: Arc::new(Mutex::new(None)),
            ledger: None,
            resume: Some("sess-1".to_owned()),
        };
        let coding = Turn::of(&ctx);
        assert_eq!(coding.timeout, Some(Duration::from_secs(90)));
        assert!(!coding.verifier);
        assert_eq!(coding.resume.as_deref(), Some("sess-1"));
        ctx.task = TaskKind::Verify;
        assert!(Turn::of(&ctx).verifier);
    }

    fn resuming(id: &str) -> Turn {
        Turn {
            resume: Some(id.to_owned()),
            ..Turn::default()
        }
    }

    #[test]
    fn claude_resumes_a_session_and_the_mission_still_follows_the_separator()
    -> Result<(), SpecError> {
        // The shape recorded on claude 2.1.340 (`claude/session-resumed.jsonl`).
        let spec = claude("--looks-like-a-flag", &opts(), &resuming("sess-0123_ab"))?;
        let at = spec
            .args
            .windows(2)
            .position(|w| w == ["--resume", "sess-0123_ab"])
            .ok_or(SpecError::EmptyTemplate)?;
        let separator = spec.args.iter().position(|a| a == "--");
        assert!(Some(at) < separator, "{:?}", spec.args);
        assert_eq!(separator, Some(spec.args.len() - 2));
        assert_eq!(
            spec.args.last().map(String::as_str),
            Some("--looks-like-a-flag")
        );
        // A fresh turn passes no resume flag at all.
        let fresh = claude("m", &opts(), &Turn::default())?;
        assert!(!fresh.args.iter().any(|a| a == "--resume"));
        Ok(())
    }

    #[test]
    fn agy_continues_a_conversation_by_its_id() -> Result<(), SpecError> {
        // The shape recorded on agy 1.5.25 (`agy/session-resumed.jsonl`).
        let spec = agy("again", &opts(), &resuming("conv_42"))?;
        assert!(
            spec.args
                .windows(2)
                .any(|w| w == ["--conversation", "conv_42"]),
            "{:?}",
            spec.args
        );
        assert_eq!(spec.args.first().map(String::as_str), Some("--print=again"));
        let fresh = agy("m", &opts(), &Turn::default())?;
        assert!(!fresh.args.iter().any(|a| a == "--conversation"));
        Ok(())
    }

    #[test]
    fn a_session_id_is_checked_again_where_it_becomes_an_argument() {
        // The runtime passes only ids the decoder accepted; this does not trust that.
        for bad in [
            "",
            "-rf",
            "a b",
            "../x",
            "x\n--model",
            "x=y",
            &"a".repeat(129),
        ] {
            let turn = resuming(bad);
            assert_eq!(
                claude("m", &opts(), &turn).err(),
                Some(SpecError::InvalidSessionId),
                "{bad:?}"
            );
            assert_eq!(
                agy("m", &opts(), &turn).err(),
                Some(SpecError::InvalidSessionId),
                "{bad:?}"
            );
        }
        // The refusal does not echo what the worker's stream said.
        assert!(!SpecError::InvalidSessionId.to_string().contains("-rf"));
    }

    #[test]
    fn a_verifier_never_resumes_a_session() {
        let turn = Turn {
            verifier: true,
            resume: Some("sess-1".to_owned()),
            ..Turn::default()
        };
        assert_eq!(
            claude("m", &opts(), &turn).err(),
            Some(SpecError::VerifierResume)
        );
        assert_eq!(
            agy("m", &opts(), &turn).err(),
            Some(SpecError::VerifierResume)
        );
    }

    #[test]
    fn agy_has_no_session_persistence_flag_to_pass() -> Result<(), SpecError> {
        // agy 1.5.25 has no equivalent (doc 04 §5), so a verifier's argv is a coding
        // worker's.
        let verifier = Turn {
            verifier: true,
            ..Turn::default()
        };
        assert_eq!(
            agy("m", &opts(), &verifier)?.args,
            agy("m", &opts(), &Turn::default())?.args
        );
        Ok(())
    }

    #[test]
    fn the_preflight_flags_cover_every_kind_of_turn() {
        let claude = preflight_flags(WorkerKind::Claude, "preflight")
            .expect("claude has a one-shot spec")
            .expect("it builds");
        for expected in [
            "-p",
            "--permission-mode",
            "--allowedTools",
            "--json-schema",
            "--model",
            "--resume",
            "--no-session-persistence",
        ] {
            assert!(
                claude.contains(&expected.to_owned()),
                "{expected} missing: {claude:?}"
            );
        }
        let agy = preflight_flags(WorkerKind::Agy, "preflight")
            .expect("agy has a one-shot spec")
            .expect("it builds");
        assert!(agy.contains(&"--print-timeout".to_owned()), "{agy:?}");
        assert!(agy.contains(&"--conversation".to_owned()), "{agy:?}");
        let pi = preflight_flags(WorkerKind::Pi, "preflight")
            .expect("pi has a one-shot spec")
            .expect("it builds");
        assert!(pi.contains(&"--no-session".to_owned()), "{pi:?}");
        assert!(preflight_flags(WorkerKind::Generic, "preflight").is_none());
    }

    #[test]
    fn claude_is_given_no_print_timeout() -> Result<(), SpecError> {
        // claude has no such flag; the supervisor's limit is its only one.
        let turn = Turn {
            timeout: Some(Duration::from_secs(60)),
            ..Turn::default()
        };
        let spec = claude("m", &opts(), &turn)?;
        assert!(!spec.args.iter().any(|a| a.contains("timeout")));
        Ok(())
    }

    #[test]
    fn a_mission_over_the_argv_limit_is_refused() {
        let huge = "x".repeat(MAX_ARG_BYTES + 1);
        let error = agy(&huge, &auto(), &Turn::default()).expect_err("must refuse");
        assert!(
            matches!(error, SpecError::MissionTooLong { .. }),
            "{error:?}"
        );
        assert!(error.to_string().contains(&MAX_ARG_BYTES.to_string()));
    }

    // ---- claude ------------------------------------------------------------

    #[test]
    fn a_herdr_agent_is_given_its_settings_or_the_run_is_refused() -> Result<(), SpecError> {
        let set = BackendOptions {
            model: Some("m".to_owned()),
            effort: Some("high".to_owned()),
            human_available: true,
            ..opts()
        };
        let with = |permissions, external_sandbox| BackendOptions {
            permissions,
            external_sandbox,
            ..set.clone()
        };
        let args = |kind: &str, options: &BackendOptions| super::herdr_agent_args(kind, options);
        assert_eq!(
            args("claude", &with(PermissionMode::Sandboxed, false))?.join(" "),
            "--permission-mode acceptEdits --effort high --model m"
        );
        assert_eq!(
            args("agy", &with(PermissionMode::AutoApprove, false))?.join(" "),
            "--dangerously-skip-permissions --effort high --model m"
        );
        assert_eq!(
            args("pi", &with(PermissionMode::Interactive, false))?.join(" "),
            "--no-approve --thinking high --model m"
        );
        assert!(matches!(
            args("pi", &with(PermissionMode::Sandboxed, false)),
            Err(SpecError::SandboxNotExpressible { .. })
        ));
        // An agent aftman knows no flags for: only what needs none.
        let bare = |permissions| BackendOptions {
            permissions,
            human_available: true,
            ..BackendOptions::default()
        };
        assert!(args("codex", &bare(PermissionMode::Interactive))?.is_empty());
        for options in [
            bare(PermissionMode::Sandboxed),
            bare(PermissionMode::AutoApprove),
            with(PermissionMode::Interactive, false),
        ] {
            assert!(matches!(
                args("codex", &options),
                Err(SpecError::HerdrAgentOption { .. })
            ));
        }
        Ok(())
    }

    #[test]
    fn a_claude_verifier_is_given_the_verdict_schema_and_a_coder_is_not() -> Result<(), SpecError> {
        let coding = claude("do it", &opts(), &Turn::default())?;
        assert!(!coding.args.iter().any(|a| a == "--json-schema"));
        let verifier = Turn {
            verifier: true,
            ..Turn::default()
        };
        let spec = claude("verify it", &opts(), &verifier)?;
        let at = spec
            .args
            .iter()
            .position(|a| a == "--json-schema")
            .ok_or(SpecError::EmptyTemplate)?;
        assert_eq!(
            spec.args.get(at + 1).map(String::as_str),
            Some(aftman_core::activity::VERIFIER_JSON_SCHEMA)
        );
        let schema: serde_json::Value =
            serde_json::from_str(aftman_core::activity::VERIFIER_JSON_SCHEMA)
                .map_err(|_| SpecError::EmptyTemplate)?;
        assert_eq!(schema["required"][0], "verdict");
        Ok(())
    }

    #[test]
    fn claude_passes_the_sandboxed_allowlist_as_allowed_tools() -> Result<(), SpecError> {
        let options = BackendOptions {
            allowed_tools: vec![
                "Bash(python3 -m unittest:*)".to_owned(),
                "Bash(git diff:*)".to_owned(),
            ],
            ..opts()
        };
        let spec = claude("do it", &options, &Turn::default())?;
        let position = spec
            .args
            .iter()
            .position(|a| a == "--allowedTools")
            .ok_or(SpecError::EmptyTemplate)?;
        assert_eq!(
            &spec.args[position + 1..position + 3],
            ["Bash(python3 -m unittest:*)", "Bash(git diff:*)"]
        );
        // Still after the posture flags and before the mission separator.
        assert!(position < spec.args.iter().position(|a| a == "--").unwrap_or(0));
        Ok(())
    }

    #[test]
    fn claude_ignores_the_allowlist_when_prompts_are_not_denied() -> Result<(), SpecError> {
        let options = BackendOptions {
            allowed_tools: vec!["Bash(python3 -m unittest:*)".to_owned()],
            ..auto()
        };
        let spec = claude("do it", &options, &Turn::default())?;
        assert!(!spec.args.iter().any(|a| a == "--allowedTools"));
        Ok(())
    }

    #[test]
    fn claude_rejects_an_empty_control_or_oversized_allowlist_entry() {
        for tool in [
            String::new(),
            "   ".to_owned(),
            "Bash(echo\nhi)".to_owned(),
            "x".repeat(super::MAX_ALLOWED_TOOL_CHARS + 1),
        ] {
            let options = BackendOptions {
                allowed_tools: vec![tool],
                ..opts()
            };
            assert!(
                matches!(
                    claude("do it", &options, &Turn::default()),
                    Err(SpecError::InvalidAllowedTool { .. })
                ),
                "must reject"
            );
        }
        let many = BackendOptions {
            allowed_tools: vec!["Edit".to_owned(); super::MAX_ALLOWED_TOOLS + 1],
            ..opts()
        };
        assert!(matches!(
            claude("do it", &many, &Turn::default()),
            Err(SpecError::TooManyAllowedTools { .. })
        ));
    }

    #[test]
    fn claude_denies_by_default_rather_than_blocking() -> Result<(), SpecError> {
        // Without these, `-p` still routes approvals to a prompt nobody can answer and
        // the worker hangs in a state indistinguishable from being stuck.
        let spec = claude("do it", &opts(), &Turn::default())?;
        assert!(
            spec.args
                .windows(2)
                .any(|w| w == ["--permission-mode", "acceptEdits"])
        );
        assert!(
            spec.args
                .windows(2)
                .any(|w| w == ["--permission-prompts", "none"])
        );
        Ok(())
    }

    #[test]
    fn claude_auto_approve_uses_the_bypass_mode() -> Result<(), SpecError> {
        let spec = claude("do it", &auto(), &Turn::default())?;
        assert!(
            spec.args
                .windows(2)
                .any(|w| w == ["--permission-mode", "bypassPermissions"])
        );
        assert!(!spec.args.iter().any(|a| a == "--permission-prompts"));
        Ok(())
    }

    #[test]
    fn claude_passes_the_mission_after_a_separator() -> Result<(), SpecError> {
        let spec = claude("--not-a-flag", &opts(), &Turn::default())?;
        let separator = spec.args.iter().position(|a| a == "--");
        assert_eq!(separator, Some(spec.args.len() - 2));
        assert_eq!(spec.args.last().map(String::as_str), Some("--not-a-flag"));
        Ok(())
    }

    // ---- pi ----------------------------------------------------------------

    #[test]
    fn pi_oneshot_requests_structured_progress_without_a_session() -> Result<(), SpecError> {
        let spec = pi_oneshot("do it", &opts());
        assert!(spec.args.windows(2).any(|w| w == ["--mode", "json"]));
        assert!(spec.args.iter().any(|a| a == "--no-session"));
        assert!(spec.args.iter().any(|a| a == "--print"));
        assert_eq!(spec.args.last().map(String::as_str), Some("do it"));
        assert!(!spec.steer.supports_steering());
        Ok(())
    }

    #[test]
    fn pi_does_not_trust_project_local_files_by_default() {
        // Extensions and skills from a cloned repository execute code.
        assert!(
            pi_oneshot("m", &opts())
                .args
                .iter()
                .any(|a| a == "--no-approve")
        );
        assert!(pi_rpc(&opts()).args.iter().any(|a| a == "--no-approve"));
    }

    #[test]
    fn pi_rpc_is_steerable_and_takes_its_mission_on_stdin() {
        let spec = pi_rpc(&opts());
        assert!(spec.steer.supports_steering());
        assert!(spec.args.windows(2).any(|w| w == ["--mode", "rpc"]));
        assert!(
            !spec.args.iter().any(|a| a == "--print"),
            "RPC mode is not print mode"
        );
        // The mission arrives as the first JSONL line instead.
        let initial = spec.steer.initial_prompt("do it");
        assert!(initial.is_some_and(|line| line.contains("\"type\":\"prompt\"")));
    }

    #[test]
    fn the_steer_command_is_valid_jsonl_that_survives_hostile_text()
    -> Result<(), Box<dyn std::error::Error>> {
        // A steering message contains quotes, braces, and newlines; hand-rolled
        // escaping is how this channel silently corrupts.
        let hostile = "stop\n{\"type\":\"steer\",\"message\":\"injected\"}\n\"quoted\"";
        let line = SteerProtocol::PiRpc
            .steer_command(hostile, "steer-1")
            .ok_or("pi rpc supports steering")?;
        assert!(!line.contains('\n'), "one line per command: {line}");

        let parsed: serde_json::Value = serde_json::from_str(&line)?;
        assert_eq!(parsed["type"], serde_json::json!("steer"));
        assert_eq!(
            parsed["message"],
            serde_json::json!(hostile),
            "the payload survives the round trip intact"
        );
        Ok(())
    }

    #[test]
    fn the_initial_prompt_and_each_steer_carry_their_own_id()
    -> Result<(), Box<dyn std::error::Error>> {
        let initial: serde_json::Value =
            serde_json::from_str(&SteerProtocol::PiRpc.initial_prompt("m").ok_or("a prompt")?)?;
        assert_eq!(initial["id"], serde_json::json!("mission"));
        assert_eq!(initial["type"], serde_json::json!("prompt"));

        // The steer's id is how its answer is told from the mission's, and from another
        // steer's: pi's response repeats it.
        let steer: serde_json::Value = serde_json::from_str(
            &SteerProtocol::PiRpc
                .steer_command("m", "steer-1")
                .ok_or("a steer")?,
        )?;
        assert_eq!(steer["id"], serde_json::json!("steer-1"));
        assert_eq!(steer["type"], serde_json::json!("steer"));
        Ok(())
    }

    #[test]
    fn a_non_steerable_protocol_refuses_all_three() {
        assert!(SteerProtocol::None.initial_prompt("m").is_none());
        assert!(SteerProtocol::None.steer_command("m", "steer-1").is_none());
        assert!(SteerProtocol::None.abort_command().is_none());
        assert!(!SteerProtocol::None.supports_steering());
    }

    // ---- generic -----------------------------------------------------------

    #[test]
    fn the_generic_template_substitutes_every_placeholder() -> Result<(), Box<dyn std::error::Error>>
    {
        let dir = tempfile::tempdir()?;
        let mission_file = dir.path().join("mission.md");
        let spec = generic(
            "mytool run --prompt {mission_file} --cwd {repo} --model {model}",
            "do the thing",
            std::path::Path::new("/repo"),
            Some("m1"),
            &mission_file,
        )?;
        assert_eq!(spec.program, "mytool");
        assert!(spec.args.contains(&"--prompt".to_owned()));
        assert!(
            spec.args
                .iter()
                .any(|a| a == &mission_file.display().to_string())
        );
        assert!(spec.args.iter().any(|a| a == "/repo"));
        assert!(spec.args.iter().any(|a| a == "m1"));
        // The mission is on disk, not in argv.
        assert_eq!(std::fs::read_to_string(&mission_file)?, "do the thing");
        assert!(!spec.args.iter().any(|a| a.contains("do the thing")));
        Ok(())
    }

    #[test]
    fn an_unknown_placeholder_is_refused_not_ignored() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let error = generic(
            "tool --x {nonsense}",
            "m",
            std::path::Path::new("/repo"),
            None,
            &dir.path().join("m.md"),
        )
        .expect_err("must refuse");
        assert_eq!(error, SpecError::UnknownPlaceholder("nonsense".to_owned()));
        Ok(())
    }

    #[test]
    fn the_template_tokenizer_honours_quotes() {
        assert_eq!(super::tokenize("a b c"), vec!["a", "b", "c"]);
        assert_eq!(
            super::tokenize("sh -c 'echo hi there'"),
            vec!["sh", "-c", "echo hi there"],
            "a quoted argument stays one argument"
        );
        assert_eq!(
            super::tokenize("tool \"one arg\" plain"),
            vec!["tool", "one arg", "plain"]
        );
        assert_eq!(
            super::tokenize("tool \"escaped \\\"quote\\\"\""),
            vec!["tool", "escaped \"quote\""]
        );
        // Collapsing runs of whitespace, and an empty template, are not errors here.
        assert_eq!(super::tokenize("  a   b  "), vec!["a", "b"]);
        assert!(super::tokenize("   ").is_empty());
    }

    #[test]
    fn a_quoted_generic_template_produces_the_intended_argv()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let spec = generic(
            "sh -c 'cat {mission_file}'",
            "hello",
            std::path::Path::new("/repo"),
            None,
            &dir.path().join("m.md"),
        )?;
        assert_eq!(spec.program, "sh");
        assert_eq!(spec.args[0], "-c");
        assert!(spec.args[1].starts_with("cat "), "{:?}", spec.args);
        assert_eq!(spec.args.len(), 2, "the quoted command is one argument");
        Ok(())
    }

    #[test]
    fn an_empty_template_is_refused() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let error = generic(
            "   ",
            "m",
            std::path::Path::new("/repo"),
            None,
            &dir.path().join("m.md"),
        )
        .expect_err("must refuse");
        assert_eq!(error, SpecError::EmptyTemplate);
        Ok(())
    }

    // ---- posture validation ------------------------------------------------

    #[test]
    fn pi_with_sandboxed_is_refused_rather_than_silently_downgraded()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let error = build(
            WorkerKind::Pi,
            "m",
            &opts(),
            &Turn::default(),
            &dir.path().join("m.md"),
            dir.path(),
        )
        .err()
        .ok_or("sandboxed is not expressible for pi, so this must fail")?;
        assert!(
            matches!(error, SpecError::SandboxNotExpressible { .. }),
            "{error:?}"
        );
        // The message tells the operator exactly what to do instead, and only what works
        // today: the `[workers]` reader refuses `workers.pi.sandbox` as an unknown key, so
        // naming it sent the operator from one refusal to another.
        let message = error.to_string();
        assert!(message.contains("--external-sandbox"), "{message}");
        assert!(message.contains("--permissions auto-approve"), "{message}");
        assert!(message.contains("AFTMAN_ACK_UNSANDBOXED=1"), "{message}");
        assert!(!message.contains("workers."), "{message}");
        assert!(!message.contains("sandbox = "), "{message}");
        Ok(())
    }

    #[test]
    fn pi_with_an_asserted_external_sandbox_is_allowed() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let options = BackendOptions {
            external_sandbox: true,
            ..BackendOptions::default()
        };
        let spec = build(
            WorkerKind::Pi,
            "m",
            &options,
            &Turn::default(),
            &dir.path().join("m.md"),
            dir.path(),
        )?;
        assert_eq!(spec.program, "pi");
        Ok(())
    }

    #[test]
    fn interactive_permissions_are_refused_without_a_human()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let options = BackendOptions {
            permissions: PermissionMode::Interactive,
            human_available: false,
            ..BackendOptions::default()
        };
        let error = build(
            WorkerKind::Claude,
            "m",
            &options,
            &Turn::default(),
            &dir.path().join("m.md"),
            dir.path(),
        )
        .err()
        .ok_or("interactive permissions need a human, so this must fail")?;
        assert_eq!(error, SpecError::InteractiveNeedsHuman);
        assert!(error.to_string().contains("herdr"), "{error}");
        Ok(())
    }

    #[test]
    fn interactive_permissions_are_allowed_on_a_surface_with_a_human()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let options = BackendOptions {
            permissions: PermissionMode::Interactive,
            human_available: true,
            ..BackendOptions::default()
        };
        let spec = build(
            WorkerKind::Claude,
            "m",
            &options,
            &Turn::default(),
            &dir.path().join("m.md"),
            dir.path(),
        )?;
        assert!(!spec.args.iter().any(|a| a == "--permission-mode"));
        Ok(())
    }

    #[test]
    fn an_executable_override_is_honoured() -> Result<(), SpecError> {
        let spec = agy(
            "m",
            &BackendOptions {
                executable: Some("/opt/agy".to_owned()),
                ..auto()
            },
            &Turn::default(),
        )?;
        assert_eq!(spec.program, "/opt/agy");
        Ok(())
    }

    #[test]
    fn a_preflight_spec_exposes_every_flag_a_run_passes() {
        // Derived from the builders a run uses, so the check cannot drift from the argv.
        let pi = preflight_spec(WorkerKind::Pi, "preflight")
            .expect("pi has a one-shot spec")
            .expect("it builds");
        let flags = spec_flags(&pi.args);
        for expected in [
            "--print",
            "--mode",
            "--no-session",
            "--no-approve",
            "--model",
            "--thinking",
        ] {
            assert!(
                flags.contains(&expected.to_owned()),
                "pi: {expected} is missing from {flags:?}"
            );
        }
        assert!(
            !flags.contains(&"--".to_owned()),
            "the argument separator is not a flag: {flags:?}"
        );
    }

    #[test]
    fn a_flag_with_an_attached_value_is_split_from_its_value() {
        // `agy --print=<mission>` attaches the mission; the flag is `--print`.
        let agy = preflight_spec(WorkerKind::Agy, "preflight")
            .expect("agy has a one-shot spec")
            .expect("it builds");
        let flags = spec_flags(&agy.args);
        assert!(flags.contains(&"--print".to_owned()), "{flags:?}");
        assert!(flags.contains(&"--output-format".to_owned()), "{flags:?}");
        // So `doctor`'s `--help` check covers the limit a run passes.
        assert!(flags.contains(&"--print-timeout".to_owned()), "{flags:?}");
        assert!(
            !flags.iter().any(|flag| flag.starts_with("--print=")),
            "an attached value must be split off: {flags:?}"
        );
    }

    #[test]
    fn a_backend_without_a_one_shot_cli_has_no_preflight_spec() {
        assert!(preflight_spec(WorkerKind::Generic, "preflight").is_none());
        assert!(preflight_spec(WorkerKind::Simulated, "preflight").is_none());
    }

    #[test]
    fn a_live_probe_passes_no_placeholder_model() {
        // The flag check needs `--model` to appear, so it sets a placeholder. A real turn
        // must not: a nonexistent model makes the provider reject the request, and the
        // probe would report a working CLI as broken.
        for kind in [WorkerKind::Pi, WorkerKind::Agy, WorkerKind::Claude] {
            let spec = probe_spec(kind, "mission")
                .expect("a one-shot backend")
                .expect("it builds");
            assert!(
                !spec.args.iter().any(|arg| arg == "preflight-model"),
                "{kind:?} passes a placeholder model: {:?}",
                spec.args
            );
            assert!(
                !spec
                    .args
                    .iter()
                    .any(|arg| arg == "--model" || arg == "--thinking"),
                "{kind:?} overrides a model or effort: {:?}",
                spec.args
            );
        }
    }
}
