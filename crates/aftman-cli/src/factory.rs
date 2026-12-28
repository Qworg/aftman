//! The composition root: the real [`RuntimeFactory`].
//!
//! This is the one place that turns `run.start` params into a running stack: a
//! decision model (Jev, or the offline simulation when asked for), a worker backend,
//! the responsibility definitions, and command evidence providers. The daemon
//! (`aftman serve`) and the embedded runtime (`--no-daemon`, `demo`) both build runs
//! here, so the two cannot drift.
//!
//! # Inputs are injected
//!
//! Everything the factory reads from outside the program (provider environment,
//! provider `.env` file, responsibility overrides, evidence config) arrives in a
//! [`FactoryInputs`] gathered once in `main`. Tests build it empty or explicit and so
//! never touch the developer's environment or home directory (hard rule 4).
//!
//! # Hard rules
//!
//! - Rule 2: this crate's composition code and `aftman-jev` are the only places that
//!   touch the provider; nothing here names an answer type or reads a provider
//!   variable directly (the variable names live in `aftman-jev`).
//! - Rule 3: workers get their environment from `worker_environment()` (inside
//!   `SubprocessWorker`), never from here.
//! - The factory does **not** check `AFTMAN_ACK_UNSANDBOXED`. The daemon's environment
//!   is whichever shell happened to start it, so the acknowledgement is the client's to
//!   give (`cli::RunArgs::prepare`). What the factory does is *record* the posture in
//!   the run (`launch`), so an unacknowledged `auto-approve` is visible afterwards.
//! - `--permissions interactive` is refused: no human is attached to a worker started
//!   here (docs/04, docs/08 section 3.1).
//!
//! # Blocking
//!
//! Assembling a run reads files and creates directories, so it runs on the blocking
//! pool; the async trait method only awaits it.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::{Value, json};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use aftman_core::clock::SystemClock;
use aftman_core::definitions::DefinitionSet;
use aftman_core::ensemble::EnsembleSettings;
use aftman_core::evidence::EvidencePlan;
use aftman_core::ids::RunId;
use aftman_core::job::{Job, JobSource, RunConfig, VerifyPolicy, WorkerKind};
use aftman_core::model::DecisionModel;
use aftman_core::responsibility::ResponsibilityRegistry;
use aftman_core::shortlist::{Candidate, MAX_WORKER_MODELS, Strength, Unavailable};
use aftman_core::testing::SimulatedModel;
use aftman_core::worker::Worker;
use aftman_daemon::ShortlistedWorker;
use aftman_daemon::protocol::{
    ErrorCode, JevUsageParams, ProtocolError, ResponsibilityInfo, ResponsibilityListResult,
    RunStartParams,
};
use aftman_daemon::{BuiltRun, FactoryRuntime, RuntimeContext, RuntimeDeps, RuntimeFactory};
use aftman_jev::{UsageEntry, UsageRecorder, UsageTotals};
use aftman_workers::herdr::{HerdrNotifier, HerdrOptions, HerdrPaneWorker};
use aftman_workers::{BackendOptions, PermissionMode, SimulatedWorker, SubprocessWorker};

/// Environment variable naming a directory of responsibility definition overrides.
pub const RESPONSIBILITIES_DIR_ENV: &str = "AFTMAN_RESPONSIBILITIES_DIR";

fn config_error(message: impl Into<String>) -> ProtocolError {
    ProtocolError::new(ErrorCode::InvalidConfig, message)
}

fn internal(message: impl Into<String>) -> ProtocolError {
    ProtocolError::new(ErrorCode::Internal, message)
}

/// Why definitions or evidence configuration did not load.
#[derive(Debug, thiserror::Error)]
pub enum FactoryError {
    #[error("loading the bundled responsibility definitions: {0}")]
    Bundled(String),
    #[error("loading definitions from {}: {message}", dir.display())]
    Overlay { dir: PathBuf, message: String },
    #[error(
        "these definitions are neither built-in nor declare any rules, so nothing \
         would ever propose a directive from them: {0}"
    )]
    Unknown(String),
    #[error("reading {}: {source}", path.display())]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("loading command evidence providers: {0}")]
    Evidence(String),
    /// `config.toml` is not TOML at all: the file's error, not any one table's.
    #[error("{}: not valid TOML: {message}", path.display())]
    Syntax { path: PathBuf, message: String },
    #[error("{}: [ensemble]: {message}", path.display())]
    Ensemble { path: PathBuf, message: String },
    #[error("{}: [workers]: {message}", path.display())]
    Workers { path: PathBuf, message: String },
}

/// The `[workers]` table of `config.toml`: run-wide worker settings.
///
/// `deny_unknown_fields`, so a misspelt key is an error rather than a setting silently not
/// applied. Only what is built is read; the other keys `docs/04-workers.md` §8 sketches
/// (`trust_project_config`, `[workers.permissions]`, `[workers.pi]`) are refused until
/// they are.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerSettings {
    /// A retry's coding worker continues the session of the worker it replaces
    /// (`docs/04-workers.md` §2.1). Off by default.
    #[serde(default)]
    pub resume_on_retry: bool,
    /// Claude-specific worker settings (`docs/04-workers.md` §8.1).
    #[serde(default)]
    pub claude: ClaudeWorkerSettings,
    /// `[[workers.models]]`: the coding models `--worker auto` may choose from, in order of
    /// preference (`docs/04-workers.md` §14).
    #[serde(default)]
    pub models: Vec<WorkerModel>,
}

/// One `[[workers.models]]` entry.
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerModel {
    /// `<backend>/<model>`: `pi`, `agy` or `claude`, and a model as that agent names it.
    pub model: String,
    pub strength: Strength,
    #[serde(default)]
    pub effort: Option<String>,
}

impl WorkerModel {
    /// The backend and the model it is given.
    ///
    /// # Errors
    /// What is wrong with the entry.
    pub fn parse(&self) -> Result<(WorkerKind, &str), String> {
        let label = &self.model;
        let (backend, model) = label
            .split_once('/')
            .ok_or_else(|| format!("`{label}` is not `<backend>/<model>`"))?;
        let kind = match backend {
            "pi" => WorkerKind::Pi,
            "agy" => WorkerKind::Agy,
            "claude" => WorkerKind::Claude,
            other => {
                return Err(format!(
                    "`{label}`: `{other}` is not a backend a shortlist can use (pi, agy, claude)"
                ));
            }
        };
        // Both become argv values, so neither may read as a flag.
        let plain = |text: &str, max: usize| {
            !text.is_empty()
                && text.len() <= max
                && !text.starts_with('-')
                && !text.contains(|c: char| c.is_whitespace() || c.is_control())
        };
        if !plain(model, 128) {
            return Err(format!(
                "`{label}`: the model must be 1 to 128 characters, without spaces, and not \
                 start with `-`"
            ));
        }
        if self.effort.as_deref().is_some_and(|e| !plain(e, 32)) {
            return Err(format!(
                "`{label}`: the effort must be 1 to 32 characters, without spaces, and not \
                 start with `-`"
            ));
        }
        Ok((kind, model))
    }

    /// Whether this entry's agent is on `environment`'s `PATH`.
    #[must_use]
    pub fn installed(&self, environment: &[(String, String)]) -> bool {
        self.parse().is_ok_and(|(kind, _)| {
            matches!(
                aftman_workers::backends::preflight_spec(kind, "preflight"),
                Some(Ok(spec)) if crate::verified::resolve(&spec.program, environment).is_some()
            )
        })
    }
}

/// The worker name that means "choose from `[[workers.models]]`".
pub const AUTO_WORKER: &str = "auto";

/// The `[workers.claude]` table: Claude's sandboxed-posture allowlist.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaudeWorkerSettings {
    /// Operator tool-permission patterns keyed by the repository's canonical path, passed
    /// to Claude as `--allowedTools` under `sandboxed` (`docs/04-workers.md` §8.1).
    #[serde(default)]
    pub allowed_tools: BTreeMap<String, Vec<String>>,
}

/// `config.toml` as the worker settings read it: `[workers]`, every other table left to
/// its own reader (which refuses the tables nobody reads).
#[derive(Debug, Default, serde::Deserialize)]
struct WorkersFile {
    #[serde(default)]
    workers: Option<WorkerSettings>,
}

/// Everything the factory reads from outside the program, gathered once in `main`
/// (or built by hand in a test) instead of being fished out of the process
/// environment and the user's home directory at every call.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FactoryInputs {
    /// The provider-related environment values (`aftman_jev::snapshot_env`).
    pub provider_env: BTreeMap<String, String>,
    /// Look up any other variable in this process's environment when it is asked for: the
    /// key variables `config.toml` names, which can change after this was built. False in a
    /// test, which must not depend on the machine it runs on.
    pub process_env: bool,
    /// The provider `.env` file, re-read on every run (so editing it needs no restart).
    pub env_file: Option<PathBuf>,
    /// A directory of responsibility definition overrides.
    pub responsibilities_dir: Option<PathBuf>,
    /// The command-evidence configuration file.
    pub evidence_config: Option<PathBuf>,
    /// `config.toml`, for its `[ensemble]` table (`docs/06-ensemble.md` §12).
    pub config_file: Option<PathBuf>,
    /// The `HERDR_*` environment captured for the optional herdr surface (M6). Empty
    /// outside a herdr-managed shell; never recorded.
    pub herdr_env: BTreeMap<String, String>,
}

impl FactoryInputs {
    /// Nothing configured: no provider, no overrides, no evidence commands.
    #[must_use]
    pub fn empty() -> Self {
        Self::default()
    }

    /// Read the process environment, once. Paths are made absolute against the current
    /// directory, because a daemon outlives the directory it was started from.
    #[must_use]
    pub fn from_process() -> Self {
        let env = |key: &str| std::env::var(key).ok();
        let absolute = |path: PathBuf| {
            if path.is_absolute() {
                path
            } else {
                std::env::current_dir().map_or(path.clone(), |cwd| cwd.join(path))
            }
        };
        let config_home = env("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .or_else(|| env("HOME").map(|h| PathBuf::from(h).join(".config")))
            .map(absolute);
        Self {
            provider_env: aftman_jev::snapshot_env(&env),
            process_env: true,
            env_file: aftman_jev::default_env_file_with(&env).map(absolute),
            responsibilities_dir: env(RESPONSIBILITIES_DIR_ENV)
                .map(PathBuf::from)
                .map(absolute),
            evidence_config: config_home
                .as_ref()
                .map(|dir| dir.join("aftman/evidence.toml")),
            config_file: config_home.map(|dir| dir.join("aftman/config.toml")),
            herdr_env: herdr_env_from_process(),
        }
    }

    fn lookup(&self) -> impl Fn(&str) -> Option<String> + '_ {
        |key| {
            self.provider_env
                .get(key)
                .cloned()
                .or_else(|| self.process_env.then(|| std::env::var(key).ok()).flatten())
        }
    }

    fn env_file_map(&self) -> Option<BTreeMap<String, String>> {
        self.env_file
            .as_ref()
            .map(|path| aftman_jev::load_env_file(path))
    }

    /// The herdr context for one run: daemon-captured `HERDR_*` plus any the client
    /// forwarded (the latter wins, because it describes the shell the operator is in).
    fn herdr_context(&self, params: &RunStartParams) -> BTreeMap<String, String> {
        let mut context = self.herdr_env.clone();
        for (name, value) in &params.env {
            if name.starts_with("HERDR_") {
                context.insert(name.clone(), value.clone());
            }
        }
        context
    }

    /// The text of `config.toml`, when there is one.
    fn config_source(&self) -> Result<Option<String>, aftman_jev::SettingsError> {
        let Some(path) = &self.config_file else {
            return Ok(None);
        };
        if !path.is_file() {
            return Ok(None);
        }
        std::fs::read_to_string(path).map(Some).map_err(|error| {
            aftman_jev::SettingsError::JevConfig(format!("reading {}: {error}", path.display()))
        })
    }

    /// The resolved generic model pool: systems/accounts, the user's ordered shortlist,
    /// and the shared timeout/retry/budget.
    ///
    /// # Errors
    /// Settings that do not resolve (bad URL, invalid `[jev]` table or env value).
    pub fn pool_settings(
        &self,
    ) -> Result<aftman_jev::ModelPoolSettings, aftman_jev::SettingsError> {
        let config = self.config_source()?;
        aftman_jev::resolve_pool_with(
            &self.lookup(),
            self.env_file_map().as_ref(),
            config.as_deref(),
        )
    }

    /// The provider settings as resolved from these inputs (holds the key: never print).
    ///
    /// # Errors
    /// Settings that do not resolve.
    pub fn settings(&self) -> Result<aftman_jev::JevSettings, aftman_jev::SettingsError> {
        Ok(self.pool_settings()?.primary_settings())
    }

    /// The provider as resolved from these inputs, redacted.
    ///
    /// # Errors
    /// Settings that do not resolve (a bad base URL, a non-numeric number).
    pub fn provider_view(&self) -> Result<aftman_jev::SettingsView, aftman_jev::SettingsError> {
        Ok(self.pool_settings()?.view())
    }
}

fn herdr_env_from_process() -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for (key, value) in std::env::vars_os() {
        let Some(key) = key.to_str() else {
            continue;
        };
        if !key.starts_with("HERDR_") || key.len() > 128 || map.len() >= 32 {
            continue;
        }
        if let Some(value) = value.to_str() {
            map.insert(key.to_owned(), value.to_owned());
        }
    }
    map
}

/// Which process this factory serves; it changes what an error tells the user to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// The daemon: its environment is frozen at start.
    Daemon,
    /// `--no-daemon` and `demo`: this process.
    Embedded,
}

/// A built run.
pub struct Prepared {
    pub built: BuiltRun,
}

/// The real [`RuntimeFactory`].
#[derive(Debug, Clone)]
pub struct CliFactory {
    /// Where runs, missions, evidence scratch space and the usage log live.
    data_dir: PathBuf,
    /// Whether a human can answer a worker's approval prompt. False everywhere until
    /// the herdr surface exists (M6).
    human_available: bool,
    inputs: Arc<FactoryInputs>,
    mode: Mode,
}

impl CliFactory {
    #[must_use]
    pub fn new(data_dir: impl Into<PathBuf>, inputs: FactoryInputs, mode: Mode) -> Self {
        Self {
            data_dir: data_dir.into(),
            human_available: false,
            inputs: Arc::new(inputs),
            mode,
        }
    }

    #[must_use]
    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    /// What this process can tell a client about itself, for `daemon.status`: the
    /// provider as resolved *here* (never the key; the URL without userinfo).
    #[must_use]
    pub fn daemon_info(&self) -> BTreeMap<String, String> {
        let mut info = BTreeMap::new();
        match self.inputs.provider_view() {
            Ok(view) => {
                info.insert(
                    "provider".to_owned(),
                    if view.configured {
                        "configured"
                    } else {
                        "not configured"
                    }
                    .to_owned(),
                );
                info.insert("model".to_owned(), view.model);
                info.insert("base_url".to_owned(), view.base_url);
            }
            Err(error) => {
                info.insert("provider".to_owned(), "invalid".to_owned());
                info.insert("provider_error".to_owned(), error.to_string());
            }
        }
        if let Some(path) = &self.inputs.env_file {
            info.insert("env_file".to_owned(), path.display().to_string());
        }
        info
    }

    /// Build a run, off the async threads.
    ///
    /// # Errors
    /// `invalid_repo`, `invalid_config`, `model_unavailable`, `internal`.
    pub async fn prepare(
        &self,
        params: &RunStartParams,
        context: RuntimeContext,
    ) -> Result<Prepared, ProtocolError> {
        let me = self.clone();
        let params = params.clone();
        tokio::task::spawn_blocking(move || me.prepare_blocking(&params, context))
            .await
            .map_err(|error| internal(format!("building the run failed: {error}")))?
    }

    fn prepare_blocking(
        &self,
        params: &RunStartParams,
        context: RuntimeContext,
    ) -> Result<Prepared, ProtocolError> {
        if !params.repo.is_absolute() {
            return Err(ProtocolError::new(
                ErrorCode::InvalidRepo,
                format!(
                    "repository path {} is not absolute (the client resolves it)",
                    params.repo.display()
                ),
            ));
        }
        if !params.repo.is_dir() {
            return Err(ProtocolError::new(
                ErrorCode::InvalidRepo,
                format!("repository {} is not a directory", params.repo.display()),
            ));
        }

        // A variable the configuration names as a decision model's key is a supervisor
        // credential whatever it is called (`docs/08-security.md` §2.2).
        let source = self
            .inputs
            .config_source()
            .map_err(|e| config_error(e.to_string()))?;
        for name in aftman_jev::credential_env_names(source.as_deref()) {
            if params.env.contains_key(&name) {
                return Err(config_error(format!(
                    "--pass-env {name}: config.toml names it as a decision model's key, and \
                     the supervisor's credentials are never given to a worker"
                )));
            }
        }

        let worker_settings = load_workers_from(self.inputs.config_file.as_deref())
            .map_err(|e| config_error(e.to_string()))?;
        if params.worker.as_deref() == Some(AUTO_WORKER) {
            check_auto(params, &worker_settings)?;
        }
        let mut config = run_config(params, &worker_settings)?;
        // `--resume-on-retry` turns it on for this run; it never turns off the file's setting.
        config.resume_on_retry |= worker_settings.resume_on_retry;
        config.resume_on_retry |= params.resume_on_retry;
        let herdr_context = self.inputs.herdr_context(params);
        let mut herdr_pane_kind = None;
        let mut herdr_fallback = None;
        if config.worker != WorkerKind::HerdrPane && params.kind.is_some() {
            return Err(config_error("--kind is only used with --worker herdr:pane"));
        }
        if config.worker == WorkerKind::HerdrPane {
            let kind = params
                .kind
                .clone()
                .filter(|k| !k.trim().is_empty())
                .ok_or_else(|| {
                    config_error(
                        "--worker herdr:pane needs --kind <agent> (for example --kind claude)",
                    )
                })?;
            if HerdrPaneWorker::herdr_enabled(&herdr_context) {
                herdr_pane_kind = Some(kind);
            } else {
                // HERDR_ENV is not 1: no herdr process is executed. Fall back cleanly to
                // the ordinary subprocess backend for the underlying agent kind.
                let fallback = match kind.as_str() {
                    "pi" => WorkerKind::Pi,
                    "agy" => WorkerKind::Agy,
                    "claude" => WorkerKind::Claude,
                    other => {
                        return Err(config_error(format!(
                            "with HERDR_ENV unset, --worker herdr:pane falls back to a \
                             subprocess backend, but `{other}` has none in aftman; set \
                             HERDR_ENV=1 to drive it in a herdr pane"
                        )));
                    }
                };
                config.worker = fallback;
                herdr_fallback = Some(kind);
            }
        }
        let human_available = self.human_available || herdr_pane_kind.is_some();
        let mut options = backend_options(params, human_available)?;
        if config.worker == WorkerKind::Claude || herdr_pane_kind.as_deref() == Some("claude") {
            options.allowed_tools = claude_allowed_tools(&worker_settings, &params.repo);
        }
        let mut launch = BTreeMap::new();
        let (model, jev_budget) = self.build_model(params.simulate_model, &mut launch)?;
        crate::statedir::ensure(&self.data_dir)
            .map_err(|e| internal(format!("preparing the state directory: {e}")))?;
        // `pi --mode rpc` must be verified against the installed pi by a live probe on this
        // machine, and without that the run is refused before anything starts.
        //
        // The executable checked is the one the worker's own environment finds — the
        // client's forwarded PATH, not this process's — and the run then starts it by that
        // absolute path, so what was checked is what runs.
        if config.worker == WorkerKind::Pi && options.prefer_steering {
            let program = aftman_workers::backends::rpc_probe_spec().program;
            let forwarded: Vec<(String, String)> = params
                .env
                .iter()
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect();
            let entry = crate::verified::require(
                &self.data_dir,
                crate::verified::Shape::PiRpc,
                || {
                    crate::verified::resolve(
                        &program,
                        &aftman_workers::worker_environment(&forwarded),
                    )
                },
                |found| crate::verified::installed_version(found, &forwarded),
            )
            .map_err(|refusal| config_error(refusal.to_string()))?;
            options.executable = Some(entry.cli_path.display().to_string());
            launch.insert(
                "rpc_verified_for".to_owned(),
                format!("{} ({})", entry.cli_version, entry.cli_path.display()),
            );
        }
        let shortlist = if params.worker.as_deref() == Some(AUTO_WORKER) {
            self.build_shortlist(params, &worker_settings, &config, &options)?
        } else {
            Vec::new()
        };
        let worker: Arc<dyn Worker> = if let Some(first) = shortlist
            .iter()
            .find(|entry| entry.candidate.unavailable.is_none())
        {
            Arc::clone(&first.worker)
        } else if let Some(kind) = &herdr_pane_kind {
            let args = aftman_workers::backends::herdr_agent_args(kind, &options)
                .map_err(|e| config_error(e.to_string()))?;
            Arc::new(HerdrPaneWorker::new(
                HerdrOptions::new(kind.clone(), herdr_context.clone()).with_agent_args(args),
            ))
        } else {
            build_worker(&config, &options, &self.data_dir)?
        };
        if let Some(kind) = &herdr_pane_kind {
            launch.insert("herdr".to_owned(), "pane".to_owned());
            launch.insert("herdr_kind".to_owned(), kind.clone());
        }
        if let Some(kind) = &herdr_fallback {
            launch.insert(
                "herdr".to_owned(),
                "fallback: HERDR_ENV is not 1".to_owned(),
            );
            launch.insert("herdr_kind".to_owned(), kind.clone());
            launch.insert("worker_requested".to_owned(), "herdr:pane".to_owned());
        }
        launch.insert(
            "permissions".to_owned(),
            params
                .permissions
                .clone()
                .unwrap_or_else(|| "sandboxed".to_owned()),
        );
        launch.insert(
            "external_sandbox".to_owned(),
            params.external_sandbox.to_string(),
        );
        if !options.allowed_tools.is_empty() {
            launch.insert(
                "claude_allowed_tools".to_owned(),
                options.allowed_tools.join(", "),
            );
        }
        launch.insert(
            "steering".to_owned(),
            if worker.supports_steering() {
                "available"
            } else {
                "unsupported"
            }
            .to_owned(),
        );
        if shortlist.is_empty() {
            launch.insert("worker".to_owned(), config.worker.as_str().to_owned());
        } else {
            launch.insert("worker".to_owned(), AUTO_WORKER.to_owned());
            // Every entry, though a long list is cut to the record's bound: the choice itself
            // is in `JOB_ROUTED` and each `WORKER_STARTED`.
            launch.insert(
                "worker_models".to_owned(),
                shortlist
                    .iter()
                    .map(|entry| {
                        let c = &entry.candidate;
                        format!("{} ({})", c.label, c.strength.as_str())
                    })
                    .collect::<Vec<_>>()
                    .join(", "),
            );
        }
        // What a retry does with the replaced worker's session: `on` only matters where the
        // backend can resume one, and the worker's record says, per retry, what happened.
        launch.insert(
            "resume_on_retry".to_owned(),
            match (config.resume_on_retry, worker.can_resume()) {
                (false, _) => "off",
                (true, true) => "on",
                (true, false) => "on (this backend cannot resume)",
            }
            .to_owned(),
        );
        launch.insert(
            "worker_mode".to_owned(),
            if options.prefer_steering {
                "live input"
            } else {
                "one-shot"
            }
            .to_owned(),
        );

        let definitions = self
            .load_definitions()
            .map_err(|e| config_error(e.to_string()))?;
        let evidence = load_evidence_from(self.inputs.evidence_config.as_deref())
            .map_err(|e| config_error(e.to_string()))?;
        let ensemble = ensemble_settings(self.inputs.config_file.as_deref(), params.ensemble)
            .map_err(|e| config_error(e.to_string()))?;
        // With the ensemble on, a check selecting command output no provider produces could
        // never be shown it, and would hold every Finish resting on it for good. Refused here,
        // naming the check (`docs/05-responsibilities.md` §3).
        if ensemble.enabled {
            let checks: Vec<aftman_core::responsibility::Check> = definitions
                .enabled()
                .flat_map(|(id, definition)| definition.checks(id))
                .collect();
            let unmatched = aftman_core::ensemble::unmatched_command_selections(&checks, &evidence);
            if !unmatched.is_empty() {
                return Err(config_error(format!(
                    "with the ensemble on, every command evidence a check selects must be a \
                     configured provider: {}",
                    unmatched
                        .iter()
                        .map(|(key, entry)| format!("`{key}` selects `{entry}`"))
                        .collect::<Vec<_>>()
                        .join("; ")
                )));
            }
        }
        let evidence_temp_dir = self.data_dir.join(crate::statedir::EVIDENCE_DIR);

        let runtime = FactoryRuntime::new(RuntimeDeps {
            config,
            store: context.store,
            model,
            worker,
            // Replaced once routing has run; the pre-routing placeholder the runtime
            // needs for its type.
            registry: ResponsibilityRegistry::builtin(),
            definitions,
            evidence,
            evidence_temp_dir,
            clock: context.clock,
            sink: context.sink,
            notifier: Some(Arc::new(HerdrNotifier::new(herdr_context))),
            ensemble,
            steering_grace: std::time::Duration::from_secs(30),
            launch,
            // The client's allowlisted environment, already validated for supervisor
            // names by the protocol layer. Values go to the subprocess; the runtime
            // records only the names.
            forwarded_env: params.env.clone(),
            jev_budget,
        })
        .with_shortlist(shortlist);
        Ok(Prepared {
            built: BuiltRun {
                runtime: Arc::new(runtime),
                job: Job {
                    prompt: params.job.clone(),
                    repo: params.repo.clone(),
                    source: JobSource::Cli,
                },
            },
        })
    }

    /// The run's shortlist, from `[[workers.models]]`: every entry built and its posture
    /// checked now, and one whose agent is not installed marked so rather than started.
    fn build_shortlist(
        &self,
        params: &RunStartParams,
        settings: &WorkerSettings,
        config: &RunConfig,
        options: &BackendOptions,
    ) -> Result<Vec<ShortlistedWorker>, ProtocolError> {
        let forwarded: Vec<(String, String)> = params
            .env
            .iter()
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        let environment = aftman_workers::worker_environment(&forwarded);
        let mut shortlist = Vec::new();
        for entry in &settings.models {
            let (kind, model) = entry.parse().map_err(config_error)?;
            let options = BackendOptions {
                model: Some(model.to_owned()),
                effort: entry.effort.clone(),
                allowed_tools: if kind == WorkerKind::Claude {
                    claude_allowed_tools(settings, &params.repo)
                } else {
                    Vec::new()
                },
                ..options.clone()
            };
            let config = RunConfig {
                worker: kind,
                ..config.clone()
            };
            shortlist.push(ShortlistedWorker {
                candidate: Candidate {
                    label: entry.model.clone(),
                    strength: entry.strength,
                    unavailable: (!entry.installed(&environment))
                        .then_some(Unavailable::NotInstalled),
                },
                kind,
                model: model.to_owned(),
                worker: build_worker(&config, &options, &self.data_dir).map_err(|error| {
                    config_error(format!(
                        "[[workers.models]] `{}`: {}",
                        entry.model, error.message
                    ))
                })?,
            });
        }
        if shortlist.iter().all(|w| w.candidate.unavailable.is_some()) {
            return Err(config_error(
                "--worker auto: none of the agents in [[workers.models]] is on the worker's PATH",
            ));
        }
        Ok(shortlist)
    }

    /// The bundled responsibility definitions plus this factory's override directory.
    ///
    /// # Errors
    /// A definition that does not parse, or one that would never propose anything.
    pub fn load_definitions(&self) -> Result<DefinitionSet, FactoryError> {
        load_definitions_from(self.inputs.responsibilities_dir.as_deref())
    }

    /// Pick the decision model, or explain what is missing.
    ///
    /// A configured provider is used by default; the simulated model has to be asked
    /// for. That direction matters: a supervised run that quietly used a simulation
    /// would be a lie about what happened.
    fn build_model(
        &self,
        simulate_model: bool,
        launch: &mut BTreeMap<String, String>,
    ) -> Result<(Arc<dyn DecisionModel>, aftman_core::model::Budget), ProtocolError> {
        if simulate_model {
            launch.insert("supervisor".to_owned(), "simulated".to_owned());
            // A simulated model never builds a request, so the budget is irrelevant.
            return Ok((
                Arc::new(SimulatedModel::new()),
                aftman_core::model::Budget::default(),
            ));
        }
        let pool = self
            .inputs
            .pool_settings()
            .map_err(|e| config_error(format!("resolving provider settings: {e}")))?;
        if !pool.is_configured() {
            return Err(ProtocolError::new(
                ErrorCode::ModelUnavailable,
                self.model_unavailable_text(),
            ));
        }
        let view = pool.view();
        // Taken before the pool moves into the engine: the runtime needs the same budget
        // the operator configured, not a default.
        let jev_budget = pool.budget;
        launch.insert("supervisor".to_owned(), "jev".to_owned());
        launch.insert("model".to_owned(), view.model);
        if pool.candidates.len() > 1 {
            launch.insert(
                "candidates".to_owned(),
                pool.candidates
                    .iter()
                    .map(aftman_jev::ModelRef::label)
                    .collect::<Vec<_>>()
                    .join(", "),
            );
        }
        launch.insert("base_url".to_owned(), view.base_url);
        launch.insert("loopback".to_owned(), view.loopback.to_string());
        let transport = Arc::new(aftman_jev::ReqwestTransport::new());
        let recorder = Arc::new(UsageRecorder::in_state_dir(&self.data_dir));
        Ok((
            Arc::new(aftman_jev::SystemOneEngine::new(
                pool,
                transport,
                Arc::new(SystemClock),
                Some(recorder),
            )),
            jev_budget,
        ))
    }

    fn model_unavailable_text(&self) -> String {
        let file = self.inputs.env_file.as_ref().map_or_else(
            || "the aftman config .env file".to_owned(),
            |p| p.display().to_string(),
        );
        let (whose, fix) = match self.mode {
            Mode::Daemon => (
                format!(
                    "This daemon (pid {}) was started without a provider configured: a daemon \
                     keeps the environment it was started with, so a key exported in your \
                     shell now does not reach it.",
                    std::process::id()
                ),
                format!(
                    "To fix it, either put the key in {file} (re-read on every run, no restart \
                     needed), or export it and restart the daemon (`aftman stop`; the next \
                     command starts a new one with your environment)."
                ),
            ),
            Mode::Embedded => (
                "No provider is configured in this process's environment.".to_owned(),
                aftman_jev::setup_hint(&file),
            ),
        };
        format!(
            "no decision-model provider is configured.\n\n{whose}\n{fix}\n\n\
             To run offline instead, pass --simulate-model. A run needs a supervisor;\n\
             silently simulating one would misrepresent what happened."
        )
    }

    fn responsibility_list(&self) -> Result<ResponsibilityListResult, ProtocolError> {
        let set = self
            .load_definitions()
            .map_err(|e| config_error(e.to_string()))?;
        let responsibilities = set
            .enabled()
            .map(|(id, definition)| ResponsibilityInfo {
                id: id.clone(),
                description: definition
                    .title
                    .clone()
                    .or_else(|| definition.routing_instructions.clone())
                    .unwrap_or_default(),
                checks: definition
                    .checks(id)
                    .iter()
                    .map(|check| check.id.as_str().to_owned())
                    .collect(),
            })
            .collect();
        Ok(ResponsibilityListResult { responsibilities })
    }
}

#[async_trait]
impl RuntimeFactory for CliFactory {
    async fn build(
        &self,
        params: &RunStartParams,
        context: RuntimeContext,
    ) -> Result<BuiltRun, ProtocolError> {
        Ok(self.prepare(params, context).await?.built)
    }

    async fn responsibilities(&self) -> Result<ResponsibilityListResult, ProtocolError> {
        let me = self.clone();
        tokio::task::spawn_blocking(move || me.responsibility_list())
            .await
            .map_err(|e| internal(format!("listing responsibilities failed: {e}")))?
    }

    async fn usage(&self, params: &JevUsageParams) -> Result<Value, ProtocolError> {
        let since = match &params.since {
            Some(text) => Some(
                OffsetDateTime::parse(text, &Rfc3339)
                    .map_err(|e| ProtocolError::invalid(format!("since is not RFC 3339: {e}")))?,
            ),
            None => None,
        };
        let dir = self.data_dir.clone();
        let run_id = params.run_id;
        let report = tokio::task::spawn_blocking(move || usage_report(&dir, since, run_id))
            .await
            .map_err(|e| internal(format!("reading usage failed: {e}")))??;
        Ok(report.to_json())
    }
}

// ---------------------------------------------------------------------------
// Parsing the request
// ---------------------------------------------------------------------------

/// Parse a worker name.
///
/// A real backend that silently fell back to a simulation would make a run look
/// supervised when it was not, so an unknown name fails loudly.
pub fn resolve_worker(name: &str) -> Result<WorkerKind, ProtocolError> {
    match name {
        "simulated" => Ok(WorkerKind::Simulated),
        "pi" => Ok(WorkerKind::Pi),
        "agy" => Ok(WorkerKind::Agy),
        "claude" => Ok(WorkerKind::Claude),
        "generic" => Ok(WorkerKind::Generic),
        "herdr:pane" => Ok(WorkerKind::HerdrPane),
        other => Err(config_error(format!(
            "unknown worker `{other}` (try: auto, simulated, pi, agy, claude, generic, herdr:pane)"
        ))),
    }
}

/// Refuse what `--worker auto` cannot honour: a list to choose from, and nothing that would
/// name the model a second way.
fn check_auto(params: &RunStartParams, settings: &WorkerSettings) -> Result<(), ProtocolError> {
    if settings.models.is_empty() {
        return Err(config_error(
            "--worker auto chooses from [[workers.models]] in config.toml, and none are listed",
        ));
    }
    for (flag, given) in [
        ("--model", params.model.is_some()),
        ("--effort", params.effort.is_some()),
        ("--cmd", params.cmd.is_some()),
        ("--steer", params.steer),
    ] {
        if given {
            return Err(config_error(format!(
                "{flag} cannot be used with --worker auto: each model is configured in \
                 [[workers.models]]. Name the worker to set it for one run."
            )));
        }
    }
    Ok(())
}

fn run_config(
    params: &RunStartParams,
    settings: &WorkerSettings,
) -> Result<RunConfig, ProtocolError> {
    let verify = match params.verify.as_deref().unwrap_or("when-asked") {
        "never" => VerifyPolicy::Never,
        "always" => VerifyPolicy::Always,
        "when-asked" => VerifyPolicy::WhenAsked,
        other => {
            return Err(config_error(format!(
                "unknown verify policy `{other}` (never, when-asked, always)"
            )));
        }
    };
    Ok(RunConfig {
        worker: match (params.worker.as_deref(), settings.models.first()) {
            // What the run is until routing chooses.
            (Some(AUTO_WORKER), Some(first)) => first.parse().map_err(config_error)?.0,
            (name, _) => resolve_worker(name.unwrap_or("simulated"))?,
        },
        worker_model: params.model.clone(),
        verify,
        escalation_timeout: params
            .escalation_timeout_seconds
            .map(std::time::Duration::from_secs),
        ..RunConfig::default()
    })
}

fn backend_options(
    params: &RunStartParams,
    human_available: bool,
) -> Result<BackendOptions, ProtocolError> {
    let permissions = match params.permissions.as_deref().unwrap_or("sandboxed") {
        "sandboxed" => PermissionMode::Sandboxed,
        // The acknowledgement is the client's to give; see the module documentation.
        "auto-approve" => PermissionMode::AutoApprove,
        "interactive" if human_available => PermissionMode::Interactive,
        "interactive" => {
            return Err(config_error(
                "--permissions interactive needs a human attached to the worker, and none \
                 is attached here: it is available only on the herdr surface. Use \
                 `sandboxed` or `auto-approve`.",
            ));
        }
        other => {
            return Err(config_error(format!(
                "unknown permission posture `{other}` (sandboxed, auto-approve, interactive)"
            )));
        }
    };
    Ok(BackendOptions {
        model: params.model.clone(),
        effort: params.effort.clone(),
        executable: None,
        permissions,
        external_sandbox: params.external_sandbox,
        human_available,
        command_template: params.cmd.clone(),
        prefer_steering: params.steer,
        allowed_tools: Vec::new(),
        extra_args: Vec::new(),
    })
}

// ---------------------------------------------------------------------------
// The parts
// ---------------------------------------------------------------------------

/// Load the responsibility definitions: the compiled-in set plus an override directory.
///
/// # Errors
/// A definition that does not parse, or one that would never propose anything.
pub fn load_definitions_from(dir: Option<&Path>) -> Result<DefinitionSet, FactoryError> {
    let mut set = DefinitionSet::bundled().map_err(|e| FactoryError::Bundled(e.to_string()))?;
    if let Some(dir) = dir
        && dir.is_dir()
    {
        set.overlay_dir(dir).map_err(|e| FactoryError::Overlay {
            dir: dir.to_owned(),
            message: e.to_string(),
        })?;
    }
    let unknown = set.unknown_ids();
    if !unknown.is_empty() {
        return Err(FactoryError::Unknown(unknown.join(", ")));
    }
    Ok(set)
}

/// Load command evidence providers from a config file, if it exists.
///
/// # Errors
/// A config file that cannot be read or parsed.
pub fn load_evidence_from(path: Option<&Path>) -> Result<EvidencePlan, FactoryError> {
    let Some(path) = path else {
        return Ok(EvidencePlan::default());
    };
    if !path.is_file() {
        return Ok(EvidencePlan::default());
    }
    let source = std::fs::read_to_string(path).map_err(|source| FactoryError::Read {
        path: path.to_owned(),
        source,
    })?;
    EvidencePlan::from_toml(&source, &path.display().to_string())
        .map_err(|e| FactoryError::Evidence(e.to_string()))
}

/// Load the `[ensemble]` table from `config.toml`, if the file exists, validated.
///
/// # Errors
/// A file that cannot be read, is not valid TOML, names a table or key this release does
/// not read, or holds a value `EnsembleSettings::validate` refuses. The message names the
/// file and the key.
pub fn load_ensemble_from(path: Option<&Path>) -> Result<EnsembleSettings, FactoryError> {
    let Some((path, source)) = read_config_toml(path)? else {
        return Ok(EnsembleSettings::default());
    };
    EnsembleSettings::from_config_toml(&source).map_err(|e| FactoryError::Ensemble {
        path: path.to_owned(),
        message: e.to_string(),
    })
}

/// `config.toml`'s text, if the file exists, once it is known to be TOML.
///
/// Every table reader starts here, so a syntax error anywhere in the file is reported as
/// the file's ([`FactoryError::Syntax`], with its line), not as an error in whichever table
/// the reader happened to want.
fn read_config_toml(path: Option<&Path>) -> Result<Option<(&Path, String)>, FactoryError> {
    let Some(path) = path else {
        return Ok(None);
    };
    if !path.is_file() {
        return Ok(None);
    }
    let source = std::fs::read_to_string(path).map_err(|source| FactoryError::Read {
        path: path.to_owned(),
        source,
    })?;
    if let Err(error) = toml::from_str::<toml::Table>(&source) {
        let line = error
            .span()
            .map(|span| {
                let at = span.start.min(source.len());
                let before = source.get(..at).unwrap_or_default();
                format!("line {}: ", before.matches('\n').count() + 1)
            })
            .unwrap_or_default();
        return Err(FactoryError::Syntax {
            path: path.to_owned(),
            message: format!(
                "{line}{}",
                error
                    .message()
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ")
            ),
        });
    }
    Ok(Some((path, source)))
}

/// Load the `[workers]` table from `config.toml`, if the file exists.
///
/// # Errors
/// A file that cannot be read, is not valid TOML, or whose `[workers]` table holds a key
/// this release does not read. The message names the file and the key.
pub fn load_workers_from(path: Option<&Path>) -> Result<WorkerSettings, FactoryError> {
    let Some((path, source)) = read_config_toml(path)? else {
        return Ok(WorkerSettings::default());
    };
    let file: WorkersFile = toml::from_str(&source).map_err(|e| FactoryError::Workers {
        path: path.to_owned(),
        message: e.message().to_owned(),
    })?;
    let workers = file.workers.unwrap_or_default();
    for (repo, tools) in &workers.claude.allowed_tools {
        if !Path::new(repo).is_absolute() {
            return Err(FactoryError::Workers {
                path: path.to_owned(),
                message: format!(
                    "[workers.claude.allowed_tools]: repository key `{repo}` is not an absolute path"
                ),
            });
        }
        aftman_workers::backends::validate_allowed_tools(tools).map_err(|error| {
            FactoryError::Workers {
                path: path.to_owned(),
                message: format!("[workers.claude.allowed_tools] `{repo}`: {error}"),
            }
        })?;
    }
    let refuse = |message: String| FactoryError::Workers {
        path: path.to_owned(),
        message: format!("[[workers.models]]: {message}"),
    };
    if workers.models.len() > MAX_WORKER_MODELS {
        return Err(refuse(format!("at most {MAX_WORKER_MODELS} models")));
    }
    for (index, entry) in workers.models.iter().enumerate() {
        entry.parse().map_err(refuse)?;
        if workers.models[..index]
            .iter()
            .any(|e| e.model == entry.model)
        {
            return Err(refuse(format!("`{}` is listed twice", entry.model)));
        }
    }
    Ok(workers)
}

/// Claude's allowed tools for one repository, from `[workers.claude.allowed_tools]`.
///
/// Keys are matched after resolving symlinks on both sides, because the client canonicalises
/// `--repo` before sending it. A key that does not resolve is compared as written.
fn claude_allowed_tools(settings: &WorkerSettings, repo: &Path) -> Vec<String> {
    let repo = std::fs::canonicalize(repo).unwrap_or_else(|_| repo.to_path_buf());
    settings
        .claude
        .allowed_tools
        .iter()
        .find(|(key, _)| {
            let key = Path::new(key);
            std::fs::canonicalize(key).unwrap_or_else(|_| key.to_path_buf()) == repo
        })
        .map(|(_, tools)| tools.clone())
        .unwrap_or_default()
}

/// The ensemble settings for one run: the `[ensemble]` table, with `--ensemble` (the
/// protocol's `ensemble: true`) turning it on.
///
/// The flag can only set `enabled`; it never turns off an ensemble the table enabled, and
/// every other key comes from the table. The combination is validated again, so
/// `--ensemble` over a table with `rungs = []` is refused rather than run with nothing.
///
/// # Errors
/// As [`load_ensemble_from`], and a combination `validate` refuses.
pub fn ensemble_settings(
    path: Option<&Path>,
    flag: bool,
) -> Result<EnsembleSettings, FactoryError> {
    let mut settings = load_ensemble_from(path)?;
    settings.enabled |= flag;
    settings.validate().map_err(|e| FactoryError::Ensemble {
        path: path.map_or_else(|| PathBuf::from("--ensemble"), Path::to_path_buf),
        message: e.to_string(),
    })?;
    Ok(settings)
}

/// Construct the configured coding-agent backend.
///
/// A backend whose posture it cannot express fails here, at startup, rather than
/// launching something unpinned and discovering it later.
fn build_worker(
    config: &RunConfig,
    options: &BackendOptions,
    data_dir: &Path,
) -> Result<Arc<dyn Worker>, ProtocolError> {
    if config.worker == WorkerKind::Simulated {
        return Ok(Arc::new(SimulatedWorker::new()));
    }
    // Validate the posture *before* any run state exists. A backend that cannot
    // express what was asked for must fail here, not after a worker has been announced
    // and then failed to launch.
    aftman_workers::backends::validate(config.worker, options)
        .map_err(|e| config_error(format!("--worker {}: {e}", config.worker.as_str())))?;
    let mission_dir = data_dir.join(crate::statedir::MISSIONS_DIR);
    let worker = SubprocessWorker::backend(config.worker, options.clone(), mission_dir);
    Ok(Arc::new(worker))
}

// ---------------------------------------------------------------------------
// jev.usage
// ---------------------------------------------------------------------------

/// Recorded decision-model usage, filtered.
#[derive(Debug, Clone)]
pub struct UsageReport {
    pub entries: Vec<UsageEntry>,
    pub totals: UsageTotals,
}

impl UsageReport {
    /// The `jev.usage` result: opaque to the protocol crate, stable here.
    #[must_use]
    pub fn to_json(&self) -> Value {
        json!({
            "entries": self.entries,
            "totals": {
                "requests": self.totals.requests,
                "failed_requests": self.totals.failed_requests,
                "input_tokens": self.totals.input_tokens,
                "output_tokens": self.totals.output_tokens,
                "total_tokens": self.totals.total_tokens(),
                "retried_requests": self.totals.retried_requests,
                "compacted_requests": self.totals.compacted_requests,
            },
        })
    }
}

/// Read the usage log in `data_dir` and keep what matches.
///
/// # Errors
/// `internal` when the log exists and cannot be read.
pub fn usage_report(
    data_dir: &Path,
    since: Option<OffsetDateTime>,
    run_id: Option<RunId>,
) -> Result<UsageReport, ProtocolError> {
    let recorder = UsageRecorder::in_state_dir(data_dir);
    let entries = recorder
        .read()
        .map_err(|e| internal(format!("reading the usage log: {e}")))?;
    let entries: Vec<UsageEntry> = entries
        .into_iter()
        .filter(|entry| since.is_none_or(|t| entry.at >= t))
        .filter(|entry| run_id.is_none_or(|id| entry.run_id == Some(id)))
        .collect();
    let totals = aftman_jev::usage::totals(&entries);
    Ok(UsageReport { entries, totals })
}

#[cfg(test)]
mod tests {
    use super::*;
    use aftman_daemon::{EventSink, VecSink};
    use aftman_store::MemoryRunStore;

    fn context() -> RuntimeContext {
        let sink: Arc<dyn EventSink> = Arc::new(VecSink::default());
        RuntimeContext {
            store: Arc::new(MemoryRunStore::default()),
            sink,
            clock: Arc::new(SystemClock),
        }
    }

    fn factory_with(inputs: FactoryInputs, mode: Mode) -> (tempfile::TempDir, CliFactory) {
        let dir = tempfile::tempdir().unwrap();
        let factory = CliFactory::new(dir.path().join("state"), inputs, mode);
        (dir, factory)
    }

    fn factory() -> (tempfile::TempDir, CliFactory) {
        factory_with(FactoryInputs::empty(), Mode::Embedded)
    }

    fn params(dir: &Path) -> RunStartParams {
        RunStartParams {
            worker: Some("simulated".into()),
            simulate_model: true,
            ..RunStartParams::new(dir, "job")
        }
    }

    async fn code(factory: &CliFactory, params: &RunStartParams) -> Option<ErrorCode> {
        factory
            .prepare(params, context())
            .await
            .err()
            .map(|e| e.code)
    }

    #[tokio::test]
    async fn a_key_named_in_the_configuration_is_never_forwarded_to_a_worker() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(&path, "[jev.systems.one]\napi_key_env = \"MY_MODEL_KEY\"\n").unwrap();
        let inputs = FactoryInputs {
            config_file: Some(path),
            ..FactoryInputs::empty()
        };
        let (_state, factory) = factory_with(inputs, Mode::Embedded);
        let mut p = params(dir.path());
        p.env.insert("OTHER".into(), "fine".into());
        assert_eq!(code(&factory, &p).await, None);
        p.env.insert("MY_MODEL_KEY".into(), "sk-secret".into());
        let error = factory.prepare(&p, context()).await.err().unwrap();
        assert_eq!(error.code, ErrorCode::InvalidConfig);
        assert!(error.message.contains("MY_MODEL_KEY"), "{}", error.message);
        assert!(!error.message.contains("sk-secret"), "{}", error.message);
    }

    /// A factory with `[[workers.models]]`, and a `PATH` holding only fake agents `found`.
    fn auto(config: &str, found: &[&str]) -> (tempfile::TempDir, CliFactory, RunStartParams) {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(&path, config).unwrap();
        let bin = dir.path().join("bin");
        std::fs::create_dir(&bin).unwrap();
        for name in found {
            let file = bin.join(name);
            std::fs::write(&file, "#!/bin/sh\nexit 1\n").unwrap();
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let factory = CliFactory::new(
            dir.path().join("state"),
            FactoryInputs {
                config_file: Some(path),
                ..FactoryInputs::empty()
            },
            Mode::Embedded,
        );
        let mut p = params(dir.path());
        p.worker = Some("auto".into());
        p.env.insert("PATH".into(), bin.display().to_string());
        (dir, factory, p)
    }

    const MODELS: &str = r#"
[[workers.models]]
model = "agy/some-light-model"
strength = "light"
[[workers.models]]
model = "claude/some-strong-model"
strength = "strong"
effort = "high"
"#;

    #[tokio::test]
    async fn auto_builds_the_configured_shortlist() {
        let (_dir, factory, p) = auto(MODELS, &["claude"]);
        let prepared = factory.prepare(&p, context()).await.unwrap();
        assert_eq!(launch_value(&prepared, "worker").as_deref(), Some("auto"));
        assert_eq!(
            launch_value(&prepared, "worker_models").as_deref(),
            Some("agy/some-light-model (light), claude/some-strong-model (strong)")
        );
        // Nothing installed is nothing to choose from.
        let (_dir, factory, p) = auto(MODELS, &[]);
        assert_eq!(code(&factory, &p).await, Some(ErrorCode::InvalidConfig));
    }

    #[tokio::test]
    async fn auto_takes_its_models_from_the_operators_configuration_only() {
        // A repository that carries a shortlist of its own changes nothing.
        let (dir, factory, p) = auto("", &["agy", "claude"]);
        std::fs::write(dir.path().join("aftman.toml"), MODELS).unwrap();
        std::fs::create_dir_all(dir.path().join(".config/aftman")).unwrap();
        std::fs::write(dir.path().join(".config/aftman/config.toml"), MODELS).unwrap();
        let error = factory.prepare(&p, context()).await.err().unwrap();
        assert!(
            error.message.contains("none are listed"),
            "{}",
            error.message
        );

        // And nothing else on the command line may name a model beside it.
        let (_dir, factory, p) = auto(MODELS, &["agy", "claude"]);
        let changes: [fn(&mut RunStartParams); 4] = [
            |p| p.model = Some("other".into()),
            |p| p.effort = Some("low".into()),
            |p| p.steer = true,
            |p| p.kind = Some("claude".into()),
        ];
        for change in changes {
            let mut p = p.clone();
            change(&mut p);
            assert_eq!(code(&factory, &p).await, Some(ErrorCode::InvalidConfig));
        }
    }

    #[tokio::test]
    async fn a_shortlist_entry_that_cannot_be_used_is_refused_by_name() {
        for (entry, says) in [
            (
                "model = \"some-model\"\nstrength = \"light\"",
                "<backend>/<model>",
            ),
            ("model = \"generic/x\"\nstrength = \"light\"", "generic"),
            ("model = \"claude/--flag\"\nstrength = \"light\"", "--flag"),
            ("model = \"claude/a b\"\nstrength = \"light\"", "a b"),
            ("model = \"claude/a\"\nstrength = \"huge\"", "huge"),
            (
                "model = \"claude/a\"\nstrength = \"light\"\neffort = \"-x\"",
                "effort",
            ),
            ("model = \"claude/a\"", "strength"),
            // Sandboxed `pi` cannot be expressed, as for `--worker pi`.
            ("model = \"pi/a\"\nstrength = \"light\"", "pi/a"),
        ] {
            let config = format!("[[workers.models]]\n{entry}\n");
            let (_dir, factory, p) = auto(&config, &["claude", "pi"]);
            let error = factory.prepare(&p, context()).await.err().unwrap();
            assert_eq!(error.code, ErrorCode::InvalidConfig);
            assert!(error.message.contains(says), "{says}: {}", error.message);
        }
        let (_dir, factory, p) = auto(&format!("{MODELS}{MODELS}"), &["agy"]);
        let error = factory.prepare(&p, context()).await.err().unwrap();
        assert!(error.message.contains("listed twice"), "{}", error.message);
    }

    #[tokio::test]
    async fn a_simulated_run_builds_and_records_how_it_was_launched() {
        let (dir, factory) = factory();
        let prepared = factory
            .prepare(&params(dir.path()), context())
            .await
            .unwrap();
        assert_eq!(prepared.built.job.repo, dir.path());
    }

    #[tokio::test]
    async fn steering_pi_is_refused_until_a_probe_has_verified_its_rpc_mode() {
        // `pi --mode rpc` is gated on a probe. With no probe record the run is refused
        // before the installed pi is even asked its version, so this never runs a real `pi`.
        let (dir, factory) = factory();
        let mut p = params(dir.path());
        p.worker = Some("pi".into());
        // pi has no sandbox flag; asserting external isolation keeps the posture valid, so
        // the only thing that can refuse this run is the gate.
        p.external_sandbox = true;
        p.steer = true;
        let error = factory.prepare(&p, context()).await.err().unwrap();
        assert_eq!(error.code, ErrorCode::InvalidConfig);
        assert!(
            error.message.contains("aftman doctor --probe-workers"),
            "the refusal names the way out: {}",
            error.message
        );
        assert!(
            !dir.path().join(crate::statedir::MISSIONS_DIR).exists()
                || std::fs::read_dir(dir.path().join(crate::statedir::MISSIONS_DIR))
                    .unwrap()
                    .next()
                    .is_none(),
            "nothing was launched"
        );
        // One-shot pi is fixture-verified and is not gated.
        p.steer = false;
        assert_ne!(code(&factory, &p).await, Some(ErrorCode::InvalidConfig));
    }

    #[tokio::test]
    async fn the_pi_checked_is_the_one_on_the_runs_forwarded_path() {
        // The probe verified one pi; a run whose forwarded PATH finds another must not pass
        // the gate on the strength of the first. Both are fake scripts: no real pi runs.
        use std::os::unix::fs::PermissionsExt as _;
        let fake = |dir: &Path, version: &str| {
            let path = dir.join("pi");
            std::fs::write(&path, format!("#!/bin/sh\necho '{version}'\n")).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            path
        };
        let verified_dir = tempfile::tempdir().unwrap();
        let other_dir = tempfile::tempdir().unwrap();
        let verified_pi = fake(verified_dir.path(), "pi 1.5.0");
        fake(other_dir.path(), "pi 1.5.0");

        let (dir, factory) = factory();
        crate::verified::record(
            factory.data_dir(),
            crate::verified::Shape::PiRpc,
            &verified_pi,
            "pi 1.5.0",
        )
        .unwrap();
        let mut p = params(dir.path());
        p.worker = Some("pi".into());
        p.external_sandbox = true;
        p.steer = true;

        p.env
            .insert("PATH".into(), other_dir.path().display().to_string());
        let error = factory.prepare(&p, context()).await.err().unwrap();
        assert_eq!(error.code, ErrorCode::InvalidConfig);
        assert!(
            error
                .message
                .contains(&other_dir.path().display().to_string()),
            "the refusal names the pi this run would execute: {}",
            error.message
        );

        p.env
            .insert("PATH".into(), verified_dir.path().display().to_string());
        assert!(
            factory.prepare(&p, context()).await.is_ok(),
            "the verified pi, at the verified version, passes"
        );
    }

    #[tokio::test]
    async fn the_launch_record_carries_the_posture() {
        let (dir, factory) = factory();
        let store = Arc::new(MemoryRunStore::default());
        let sink = Arc::new(VecSink::default());
        let mut p = params(dir.path());
        p.permissions = Some("auto-approve".into());
        p.external_sandbox = true;
        let prepared = factory
            .prepare(
                &p,
                RuntimeContext {
                    store,
                    sink: sink.clone(),
                    clock: Arc::new(SystemClock),
                },
            )
            .await
            .unwrap();
        let _ = prepared
            .built
            .runtime
            .start(prepared.built.job)
            .await
            .unwrap();
        let created = sink
            .events()
            .into_iter()
            .find(|e| e.kind == aftman_core::event::EventKind::RunCreated)
            .unwrap();
        let launch = &created.payload["launch"];
        assert_eq!(launch["permissions"], "auto-approve");
        assert_eq!(launch["external_sandbox"], "true");
        assert_eq!(launch["steering"], "available");
        assert_eq!(launch["supervisor"], "simulated");
    }

    #[tokio::test]
    async fn herdr_pane_falls_back_without_env_and_uses_the_pane_worker_with_it() {
        let (dir, factory) = factory();
        let mut p = params(dir.path());
        p.worker = Some("herdr:pane".into());
        assert_eq!(
            code(&factory, &p).await,
            Some(ErrorCode::InvalidConfig),
            "kind is required"
        );
        p.kind = Some("claude".into());
        let prepared = factory.prepare(&p, context()).await.unwrap();
        assert_eq!(
            prepared.built.runtime.config().worker,
            WorkerKind::Claude,
            "HERDR_ENV unset falls back to the subprocess backend"
        );
        assert_eq!(
            launch_value(&prepared, "herdr").as_deref(),
            Some("fallback: HERDR_ENV is not 1")
        );
        assert_eq!(
            launch_value(&prepared, "worker_requested").as_deref(),
            Some("herdr:pane")
        );

        // interactive needs a human, so it is refused when herdr fell back.
        p.permissions = Some("interactive".into());
        assert_eq!(code(&factory, &p).await, Some(ErrorCode::InvalidConfig));

        // With HERDR_ENV=1 the pane backend is built and interactive is allowed.
        let mut inputs = FactoryInputs::empty();
        inputs
            .herdr_env
            .insert("HERDR_ENV".to_owned(), "1".to_owned());
        let (dir2, factory2) = factory_with(inputs, Mode::Embedded);
        let mut p = params(dir2.path());
        p.worker = Some("herdr:pane".into());
        p.kind = Some("claude".into());
        p.permissions = Some("interactive".into());
        let prepared = factory2.prepare(&p, context()).await.unwrap();
        assert_eq!(
            prepared.built.runtime.config().worker,
            WorkerKind::HerdrPane
        );
        assert_eq!(
            launch_value(&prepared, "worker").as_deref(),
            Some("herdr:pane")
        );
        assert_eq!(launch_value(&prepared, "herdr").as_deref(), Some("pane"));
        assert_eq!(
            launch_value(&prepared, "herdr_kind").as_deref(),
            Some("claude")
        );
        // A posture that cannot be given to the agent is refused, not recorded.
        p.kind = Some("codex".into());
        p.permissions = Some("sandboxed".into());
        assert_eq!(code(&factory2, &p).await, Some(ErrorCode::InvalidConfig));

        // A kind with no subprocess backend cannot fall back cleanly.
        let (dir3, factory3) = factory_with(FactoryInputs::empty(), Mode::Embedded);
        let mut p = params(dir3.path());
        p.worker = Some("herdr:pane".into());
        p.kind = Some("codex".into());
        assert_eq!(code(&factory3, &p).await, Some(ErrorCode::InvalidConfig));
    }

    #[tokio::test]
    async fn a_bad_repo_is_invalid_repo() {
        let (dir, factory) = factory();
        let missing = params(&dir.path().join("nope"));
        assert_eq!(code(&factory, &missing).await, Some(ErrorCode::InvalidRepo));
        let relative = RunStartParams {
            repo: PathBuf::from("relative/path"),
            ..params(dir.path())
        };
        assert_eq!(
            code(&factory, &relative).await,
            Some(ErrorCode::InvalidRepo)
        );
    }

    #[tokio::test]
    async fn bad_configuration_is_invalid_config() {
        let (dir, factory) = factory();
        for tweak in [
            |p: &mut RunStartParams| p.worker = Some("gpt".into()),
            |p: &mut RunStartParams| p.worker = Some("herdr:pane".into()),
            |p: &mut RunStartParams| p.permissions = Some("yolo".into()),
            |p: &mut RunStartParams| p.permissions = Some("interactive".into()),
            |p: &mut RunStartParams| p.verify = Some("sometimes".into()),
            |p: &mut RunStartParams| p.worker = Some("generic".into()),
            |p: &mut RunStartParams| p.worker = Some("pi".into()),
        ] {
            let mut p = params(dir.path());
            tweak(&mut p);
            assert_eq!(
                code(&factory, &p).await,
                Some(ErrorCode::InvalidConfig),
                "{p:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_command_selection_no_provider_makes_is_refused_with_the_ensemble_on() {
        // Final verification, finding 3(b). `ready_to_finish` selects `command:audit`, and no
        // provider `audit` is configured: with the ensemble on it could never be shown that
        // output, and every Finish resting on it would be held for good. Refused at run start,
        // naming the check. With the ensemble off, nothing changes.
        let overrides = tempfile::tempdir().unwrap();
        let bundled = aftman_core::definitions::BUNDLED
            .iter()
            .find(|(id, _)| *id == "core.completion")
            .map(|(_, source)| *source)
            .unwrap();
        let marker = "[checks.ready_to_finish]\n";
        let at = bundled.find(marker).unwrap() + marker.len();
        std::fs::write(
            overrides.path().join("core.completion.toml"),
            format!(
                "{}evidence = [\"job\", \"command:audit\"]\n{}",
                &bundled[..at],
                &bundled[at..]
            ),
        )
        .unwrap();
        let (dir, factory) = factory_with(
            FactoryInputs {
                responsibilities_dir: Some(overrides.path().to_path_buf()),
                ..FactoryInputs::empty()
            },
            Mode::Embedded,
        );
        let mut p = params(dir.path());
        p.ensemble = true;
        let error = factory.prepare(&p, context()).await.err().unwrap();
        assert_eq!(error.code, ErrorCode::InvalidConfig);
        assert!(
            error
                .message
                .contains("`core.completion__ready_to_finish` selects `command:audit`"),
            "{}",
            error.message
        );
        p.ensemble = false;
        assert!(
            factory.prepare(&p, context()).await.is_ok(),
            "disabled: unchanged"
        );
    }

    fn config_file(text: &str) -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(&path, text).unwrap();
        (dir, path)
    }

    #[test]
    fn a_file_that_is_not_toml_is_one_file_level_error_from_either_loader() {
        // The syntax error is in `[ensemble]`; neither loader may blame its own table.
        let (_d, path) = config_file("[ensemble]\nenabled = tru\n");
        for error in [
            load_workers_from(Some(&path)).unwrap_err(),
            load_ensemble_from(Some(&path)).unwrap_err(),
        ] {
            assert!(matches!(error, FactoryError::Syntax { .. }), "{error:?}");
            let text = error.to_string();
            assert!(text.contains("not valid TOML"), "{text}");
            assert!(text.contains("line 2"), "{text}");
            assert!(!text.contains("[workers]"), "{text}");
            assert!(!text.contains("[ensemble]:"), "{text}");
            assert!(!text.contains('\n'), "one line: {text}");
        }
        // A well-formed file with a bad key is still the table's error.
        let (_d, path) = config_file("[workers]\nresume_on_retry = \"yes\"\n");
        let error = load_workers_from(Some(&path)).unwrap_err();
        assert!(matches!(error, FactoryError::Workers { .. }), "{error:?}");
    }

    #[test]
    fn the_workers_table_is_read_and_a_typo_is_refused() {
        assert_eq!(load_workers_from(None).unwrap(), WorkerSettings::default());
        assert!(!WorkerSettings::default().resume_on_retry, "off by default");
        let (_d, path) =
            config_file("[ensemble]\nenabled = false\n\n[workers]\nresume_on_retry = true\n");
        assert!(load_workers_from(Some(&path)).unwrap().resume_on_retry);
        let (_d, path) = config_file("[workers]\nresume_on_rety = true\n");
        let error = load_workers_from(Some(&path)).unwrap_err().to_string();
        assert!(error.contains("resume_on_rety"), "{error}");
        assert!(error.contains("[workers]"), "{error}");
        // No table: the default.
        let (_d, path) = config_file("[web]\nenabled = true\n");
        assert_eq!(
            load_workers_from(Some(&path)).unwrap(),
            WorkerSettings::default()
        );
    }

    fn launch_value(prepared: &Prepared, key: &str) -> Option<String> {
        let rt = &prepared.built.runtime;
        rt.launch().get(key).cloned()
    }

    #[tokio::test]
    async fn resume_on_retry_is_off_unless_the_flag_or_the_file_turns_it_on() {
        let (dir, factory) = factory();
        let mut p = params(dir.path());
        let prepared = factory.prepare(&p, context()).await.unwrap();
        assert!(!prepared.built.runtime.config().resume_on_retry);
        assert_eq!(
            launch_value(&prepared, "resume_on_retry").as_deref(),
            Some("off")
        );

        p.resume_on_retry = true;
        let prepared = factory.prepare(&p, context()).await.unwrap();
        assert!(prepared.built.runtime.config().resume_on_retry);
        // The simulation keeps no session, and the record says so.
        assert_eq!(
            launch_value(&prepared, "resume_on_retry").as_deref(),
            Some("on (this backend cannot resume)")
        );

        let (_d, path) = config_file("[workers]\nresume_on_retry = true\n");
        let (dir, factory) = factory_with(
            FactoryInputs {
                config_file: Some(path.clone()),
                ..FactoryInputs::empty()
            },
            Mode::Embedded,
        );
        let mut p = params(dir.path());
        p.worker = Some("claude".into());
        let prepared = factory.prepare(&p, context()).await.unwrap();
        assert!(prepared.built.runtime.config().resume_on_retry);
        assert_eq!(
            launch_value(&prepared, "resume_on_retry").as_deref(),
            Some("on")
        );

        // A typo in the table refuses the run rather than running without the setting.
        let (_d, bad) = config_file("[workers]\nresume_on_retri = true\n");
        let (dir, factory) = factory_with(
            FactoryInputs {
                config_file: Some(bad),
                ..FactoryInputs::empty()
            },
            Mode::Embedded,
        );
        let error = factory
            .prepare(&params(dir.path()), context())
            .await
            .err()
            .unwrap();
        assert_eq!(error.code, ErrorCode::InvalidConfig);
        assert!(
            error.message.contains("resume_on_retri"),
            "{}",
            error.message
        );
    }

    #[tokio::test]
    async fn interactive_names_herdr_and_auto_approve_is_not_checked_here() {
        let (dir, factory) = factory();
        let mut p = params(dir.path());
        p.permissions = Some("interactive".into());
        let error = factory.prepare(&p, context()).await.err().unwrap();
        assert!(error.message.contains("herdr"));
        p.permissions = Some("auto-approve".into());
        assert!(factory.prepare(&p, context()).await.is_ok());
    }

    #[tokio::test]
    async fn no_provider_is_model_unavailable_whatever_the_machine_has() {
        // Explicit, empty inputs: the developer's own key and .env cannot matter.
        for mode in [Mode::Embedded, Mode::Daemon] {
            let (dir, factory) = factory_with(FactoryInputs::empty(), mode);
            let mut p = params(dir.path());
            p.simulate_model = false;
            let error = factory.prepare(&p, context()).await.err().unwrap();
            assert_eq!(error.code, ErrorCode::ModelUnavailable);
            assert!(error.message.contains("--simulate-model"));
            assert!(error.message.contains(aftman_jev::ENV_KEYS[0]) || mode == Mode::Daemon);
            if mode == Mode::Daemon {
                assert!(error.message.contains("aftman stop"), "{}", error.message);
                assert!(error.message.contains("started without a provider"));
            }
        }
    }

    #[tokio::test]
    async fn a_configured_provider_builds_and_the_view_is_redacted() {
        let inputs = FactoryInputs {
            provider_env: BTreeMap::from([
                (
                    aftman_jev::ENV_KEYS[0].to_owned(),
                    "sk-very-secret".to_owned(),
                ),
                (
                    aftman_jev::ENV_KEYS[1].to_owned(),
                    "https://user:hunter2@api.example.com/api".to_owned(),
                ),
            ]),
            ..FactoryInputs::empty()
        };
        let (dir, factory) = factory_with(inputs, Mode::Daemon);
        let mut p = params(dir.path());
        p.simulate_model = false;
        assert!(factory.prepare(&p, context()).await.is_ok());
        let info = factory.daemon_info();
        assert_eq!(info["provider"], "configured");
        assert_eq!(info["base_url"], "https://api.example.com/api");
        let everything = format!("{info:?}");
        assert!(!everything.contains("sk-very-secret") && !everything.contains("hunter2"));
    }

    #[tokio::test]
    async fn the_daemon_info_says_not_configured_for_empty_inputs() {
        let (_dir, factory) = factory_with(FactoryInputs::empty(), Mode::Daemon);
        assert_eq!(factory.daemon_info()["provider"], "not configured");
    }

    #[tokio::test]
    async fn evidence_and_overrides_come_only_from_the_injected_paths() {
        // A malformed evidence file at an injected path is an error; with empty inputs
        // nothing is read at all.
        let dir = tempfile::tempdir().unwrap();
        let bad = dir.path().join("evidence.toml");
        std::fs::write(&bad, "this is [not valid").unwrap();
        let (work, broken) = factory_with(
            FactoryInputs {
                evidence_config: Some(bad),
                ..FactoryInputs::empty()
            },
            Mode::Embedded,
        );
        assert_eq!(
            code(&broken, &params(work.path())).await,
            Some(ErrorCode::InvalidConfig)
        );
        let (work, clean) = factory();
        assert!(clean.prepare(&params(work.path()), context()).await.is_ok());
    }

    #[tokio::test]
    async fn claude_allowed_tools_are_keyed_by_canonical_repo_and_recorded() {
        let (work, factory) = factory_with(FactoryInputs::empty(), Mode::Embedded);
        let repo = std::fs::canonicalize(work.path()).unwrap();
        let (_cfg, path) = config_file(&format!(
            "[workers.claude.allowed_tools]\n\"{}\" = [\"Bash(python3 -m unittest:*)\", \"Bash(git diff:*)\"]\n",
            repo.display()
        ));
        let factory = CliFactory::new(
            factory.data_dir().to_path_buf(),
            FactoryInputs {
                config_file: Some(path.clone()),
                ..FactoryInputs::empty()
            },
            Mode::Embedded,
        );
        let mut p = params(work.path());
        p.worker = Some("claude".into());
        let prepared = factory.prepare(&p, context()).await.unwrap();
        assert_eq!(
            launch_value(&prepared, "claude_allowed_tools").as_deref(),
            Some("Bash(python3 -m unittest:*), Bash(git diff:*)")
        );

        // A different repository gets no allowlist.
        let other = tempfile::tempdir().unwrap();
        let settings = load_workers_from(Some(&path)).unwrap();
        assert!(
            claude_allowed_tools(&settings, other.path()).is_empty(),
            "only the configured repository is matched"
        );

        // Bad keys and entries are refused when the table is read, naming the key.
        for (text, needle) in [
            (
                "[workers.claude.allowed_tools]\n\"relative/repo\" = [\"Edit\"]\n",
                "absolute",
            ),
            (
                "[workers.claude.allowed_tools]\n\"/tmp/r\" = [\"Bash(echo\\nhi)\"]\n",
                "control character",
            ),
            ("[workers]\nclaude = { allowed = [\"Edit\"] }\n", "allowed"),
        ] {
            let (_d, bad) = config_file(text);
            let error = load_workers_from(Some(&bad)).unwrap_err().to_string();
            assert!(error.contains(needle), "expected {needle:?} in {error}");
            assert!(error.contains("[workers]"), "{error}");
        }
    }

    #[tokio::test]
    async fn the_ensemble_table_is_read_and_the_flag_only_turns_it_on() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("config.toml");

        // No file: the defaults; the flag turns the ensemble on.
        assert!(!ensemble_settings(Some(&config), false).unwrap().enabled);
        assert!(ensemble_settings(Some(&config), true).unwrap().enabled);

        std::fs::write(
            &config,
            "[ensemble]\nenabled = true\nmax_evidence_refreshes_per_check = 5\n",
        )
        .unwrap();
        let settings = ensemble_settings(Some(&config), false).unwrap();
        assert!(settings.enabled, "the flag never turns it off");
        assert_eq!(settings.max_evidence_refreshes_per_check, 5);
        assert_eq!(settings.max_opinions_per_run, 20);

        // `--ensemble` over a table with no rungs is refused, naming the key.
        std::fs::write(&config, "[ensemble]\nrungs = []\n").unwrap();
        assert!(!ensemble_settings(Some(&config), false).unwrap().enabled);
        let error = ensemble_settings(Some(&config), true)
            .unwrap_err()
            .to_string();
        assert!(error.contains("rungs"), "{error}");

        // A typo or a refused value is a configuration error at run start.
        std::fs::write(&config, "[ensemble]\nuncertainty_margin = 2.0\n").unwrap();
        let (work, broken) = factory_with(
            FactoryInputs {
                config_file: Some(config.clone()),
                ..FactoryInputs::empty()
            },
            Mode::Embedded,
        );
        let error = broken
            .prepare(&params(work.path()), context())
            .await
            .err()
            .unwrap();
        assert_eq!(error.code, ErrorCode::InvalidConfig);
        assert!(
            error.message.contains("ensemble.uncertainty_margin"),
            "{}",
            error.message
        );
        std::fs::write(&config, "[ensemble]\nmarign = 0.1\n").unwrap();
        let error = load_ensemble_from(Some(&config)).unwrap_err().to_string();
        assert!(error.contains("marign"), "{error}");
    }

    #[tokio::test]
    async fn the_state_directory_is_private() {
        use std::os::unix::fs::PermissionsExt as _;
        let (dir, factory) = factory();
        factory
            .prepare(&params(dir.path()), context())
            .await
            .unwrap();
        for sub in ["", "missions", "evidence-tmp", "runs"] {
            let path = dir.path().join("state").join(sub);
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o700, "{}", path.display());
        }
    }

    #[tokio::test]
    async fn responsibilities_and_empty_usage() {
        let (_dir, factory) = factory();
        let list = factory.responsibilities().await.unwrap();
        assert!(
            list.responsibilities
                .iter()
                .any(|r| r.id == "core.completion")
        );
        assert!(
            list.responsibilities
                .iter()
                .any(|r| r.checks.iter().any(|c| c == "ready_to_finish"))
        );
        let usage = factory.usage(&JevUsageParams::default()).await.unwrap();
        assert_eq!(usage["totals"]["requests"], 0);
        let bad = JevUsageParams {
            since: Some("last tuesday".into()),
            run_id: None,
        };
        assert_eq!(
            factory.usage(&bad).await.unwrap_err().code,
            ErrorCode::InvalidRequest
        );
    }
}
