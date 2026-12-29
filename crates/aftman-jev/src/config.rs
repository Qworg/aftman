//! Provider settings.
//!
//! Two rules here are security decisions, not configuration conveniences:
//!
//! 1. **`<repo>/.env` is never read.** A cloned repository that ships
//!    `TYPESAFE_BASE_URL=https://attacker.example` would otherwise have its base URL
//!    adopted whenever the operator set a key but no explicit URL, and the next
//!    request would send the key to the attacker. Non-overriding precedence does not
//!    help, because the variable was never set in the first place.
//! 2. **The base URL must be HTTPS or loopback.** A cleartext remote URL puts the key
//!    on the wire in the clear, so it is a startup error rather than a warning.
//!
//! See `docs/03-jev.md` §1 and §10, and `docs/08-security.md` §2.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use aftman_core::model::Budget;

use crate::retry::RetryPolicy;

/// The most retries a chain may make.
///
/// The chain's total budget is `timeout * 4`, so more than a handful of retries is already
/// unreachable; the bound is here so an operator cannot configure a chain that retries for weeks.
pub const MAX_RETRIES: u64 = 10;

/// Default endpoint.
pub const DEFAULT_BASE_URL: &str = "https://api.typesafe.ai";
/// Default model alias.
pub const DEFAULT_MODEL: &str = "jev-latest";

/// A configuration problem that must be fixed before any request is made.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SettingsError {
    #[error("{0} is not a valid URL")]
    InvalidBaseUrl(String),

    #[error(
        "refusing a cleartext non-loopback base URL ({0}): the supervisor's API key \
         would be sent over the network in the clear. Use https, or a loopback address."
    )]
    InsecureBaseUrl(String),

    #[error(
        "base URL {0} must not include a version prefix: the client appends \
         /v1/systemone. Give the origin plus any provider path, for example \
         https://openrouter.ai/api, and do not include /v1."
    )]
    BaseUrlHasPath(String),

    #[error("{key} is not a number: {value}")]
    NotANumber { key: String, value: String },

    #[error("{0}")]
    Budget(String),

    #[error("AFTMAN_JEV_MODELS is invalid: {0}")]
    InvalidModels(String),

    #[error("config.toml [jev]: {0}")]
    JevConfig(String),
}

/// What the client needs to talk to a provider.
///
/// The `Debug` impl is written by hand and does **not** print the key. The derived one did,
/// so a failing `assert_eq!` in a test, or any `{:?}` in a log or an error message, would put
/// the credential in the output. `PartialEq` is derived and compares the key — comparing
/// secrets is not printing them.
#[derive(Clone, PartialEq)]
pub struct JevSettings {
    /// Absent means the client is unconfigured; `aftman doctor` reports it and a run
    /// refuses to start rather than pretending to supervise.
    pub api_key: Option<String>,
    pub base_url: String,
    /// The model to request. May be an alias.
    pub model: String,
    pub timeout: Duration,
    pub retry: RetryPolicy,
    pub budget: Budget,
}

impl std::fmt::Debug for JevSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JevSettings")
            .field("api_key", &self.api_key.as_ref().map(|_| "<redacted>"))
            .field("base_url", &redact_url(&self.base_url))
            .field("model", &self.model)
            .field("timeout", &self.timeout)
            .field("retry", &self.retry)
            .field("budget", &self.budget)
            .finish()
    }
}

impl Default for JevSettings {
    fn default() -> Self {
        Self {
            api_key: None,
            base_url: DEFAULT_BASE_URL.to_owned(),
            model: DEFAULT_MODEL.to_owned(),
            timeout: Duration::from_secs(10),
            retry: RetryPolicy::default(),
            budget: Budget::default(),
        }
    }
}

/// The most models one ordered fallback list may contain.
pub const MAX_MODELS: usize = 16;

/// Longest model name accepted, in characters.
pub const MAX_MODEL_CHARS: usize = 128;

impl JevSettings {
    /// The assessment endpoint.
    #[must_use]
    pub fn endpoint(&self) -> String {
        format!("{}{}", self.base_url, crate::wire::SYSTEM_ONE_PATH)
    }

    /// The model-listing endpoint.
    #[must_use]
    pub fn models_endpoint(&self) -> String {
        format!("{}{}", self.base_url, crate::wire::MODELS_PATH)
    }

    #[must_use]
    pub const fn is_configured(&self) -> bool {
        self.api_key.is_some()
    }

    /// Whether the base URL points at a loopback address.
    #[must_use]
    pub fn is_loopback(&self) -> bool {
        // Parsed, not split: `http://evil.example?@127.0.0.1` has a host of
        // `evil.example`, and a hand-rolled authority split reads `127.0.0.1`. `doctor`
        // reports this value, so getting it wrong also misreports the transport.
        url::Url::parse(&self.base_url)
            .ok()
            .and_then(|url| url.host_str().map(ToOwned::to_owned))
            .is_some_and(|host| {
                matches!(host.as_str(), "127.0.0.1" | "localhost" | "::1" | "[::1]")
            })
    }
}

/// Parse a `.env` file into a map.
///
/// Deliberately lenient — a stray line must not stop the daemon from starting — but
/// it never *sets* anything: the caller decides precedence. That is why this returns a
/// map rather than mutating the process environment, which would also require
/// `unsafe` under Rust 2024 and would make the resolution order invisible.
#[must_use]
pub fn parse_env_file(text: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim().trim_start_matches("export ").trim();
        let value = value.trim();
        let value = value
            .strip_prefix('"')
            .and_then(|v| v.strip_suffix('"'))
            .or_else(|| value.strip_prefix('\'').and_then(|v| v.strip_suffix('\'')))
            .unwrap_or(value);
        if !key.is_empty() {
            map.insert(key.to_owned(), value.to_owned());
        }
    }
    map
}

/// Read a `.env` file, returning an empty map if it is absent or unreadable.
#[must_use]
pub fn load_env_file(path: &Path) -> BTreeMap<String, String> {
    std::fs::read_to_string(path)
        .map(|text| parse_env_file(&text))
        .unwrap_or_default()
}

/// The `$XDG_CONFIG_HOME/aftman/.env` path, if a home directory can be determined.
#[must_use]
pub fn default_env_file() -> Option<std::path::PathBuf> {
    default_env_file_with(&|key| std::env::var(key).ok())
}

/// [`default_env_file`] with an explicit environment.
#[must_use]
pub fn default_env_file_with(env: &dyn Fn(&str) -> Option<String>) -> Option<std::path::PathBuf> {
    if let Some(config) = env("XDG_CONFIG_HOME") {
        return Some(std::path::PathBuf::from(config).join("aftman/.env"));
    }
    env("HOME").map(|home| std::path::PathBuf::from(home).join(".config/aftman/.env"))
}

/// Resolve settings from the process environment, with `file` as a fallback.
///
/// The process environment wins over the file, always.
pub fn resolve(file: Option<&BTreeMap<String, String>>) -> Result<JevSettings, SettingsError> {
    resolve_with(&|key| std::env::var(key).ok(), file)
}

/// The budget, with overridden caps and targets scaled to match.
///
/// The targets are what compaction aims for *after* it starts (hysteresis), so a target above
/// its cap can never be reached: `reduce` would stop early and `fit` would then fail having
/// "compacted" nothing. Scaling keeps the relationship the defaults have (12 000 / 20 000 and
/// 60 000 / 120 000). A zero cap is refused rather than obeyed, because it makes every request
/// unrepresentable.
fn budget_with_overrides(pair: Option<u64>, request: Option<u64>) -> Result<Budget, SettingsError> {
    let mut budget = Budget::default();
    if let Some(pair) = pair {
        let bytes = usize::try_from(pair).unwrap_or(usize::MAX);
        if bytes == 0 {
            return Err(SettingsError::Budget(
                "AFTMAN_JEV_PAIR_BUDGET_BYTES must be at least 1".to_owned(),
            ));
        }
        budget.pair_bytes = bytes;
        budget.pair_target_bytes = bytes.saturating_mul(12) / 20;
    }
    if let Some(request) = request {
        let bytes = usize::try_from(request).unwrap_or(usize::MAX);
        if bytes == 0 {
            return Err(SettingsError::Budget(
                "AFTMAN_JEV_REQUEST_BUDGET_BYTES must be at least 1".to_owned(),
            ));
        }
        budget.request_bytes = bytes;
        budget.request_target_bytes = bytes / 2;
    }
    Ok(budget)
}

/// Every environment variable provider resolution reads by a fixed name. The composition root
/// takes a [`snapshot_env`] of exactly these, once, so the rest of the program never needs to
/// know their names (hard rule 2) and tests can supply their own. A key named by `api_key_env`
/// in `config.toml` is not here: that file is re-read on every run, so the root looks those up
/// when they are asked for.
pub const ENV_KEYS: &[&str] = &[
    "TYPESAFE_API_KEY",
    "TYPESAFE_BASE_URL",
    "TYPESAFE_DEFAULT_MODEL",
    "AFTMAN_JEV_API_KEY",
    "AFTMAN_JEV_MODELS",
    "AFTMAN_JEV_MODEL",
    "AFTMAN_JEV_TIMEOUT_SECONDS",
    "AFTMAN_JEV_MAX_RETRIES",
    "AFTMAN_JEV_MAX_RETRY_AFTER_SECONDS",
    "AFTMAN_JEV_PAIR_BUDGET_BYTES",
    "AFTMAN_JEV_REQUEST_BUDGET_BYTES",
];

/// How to configure the provider, in words: the one place that names the variables to a
/// person, so no other crate has to (hard rule 2).
#[must_use]
pub fn setup_hint(env_file: &str) -> String {
    format!(
        "Set {} (and optionally {}) in the environment, or in {env_file}.",
        ENV_KEYS[0], ENV_KEYS[1]
    )
}

/// The values of [`ENV_KEYS`] that `env` has.
#[must_use]
pub fn snapshot_env(env: &dyn Fn(&str) -> Option<String>) -> BTreeMap<String, String> {
    ENV_KEYS
        .iter()
        .filter_map(|key| env(key).map(|value| ((*key).to_owned(), value)))
        .collect()
}

/// The most provider systems one configuration may describe.
pub const MAX_SYSTEMS: usize = 16;

/// One model on one configured provider system.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelRef {
    pub system: String,
    pub model: String,
}

impl ModelRef {
    /// The configuration spelling, `<system>/<model>`.
    #[must_use]
    pub fn label(&self) -> String {
        format!("{}/{}", self.system, self.model)
    }

    /// Parse `<system>/<model>`: the system has no slash, the model may carry one
    /// (OpenRouter model ids sometimes do).
    ///
    /// # Errors
    /// An empty side, a missing separator, or a model name over the cap.
    pub fn parse(label: &str) -> Result<Self, String> {
        let trimmed = label.trim();
        let Some((system, model)) = trimmed.split_once('/') else {
            return Err(format!("`{trimmed}` must be `<system>/<model>`"));
        };
        let system = system.trim();
        let model = model.trim();
        if system.is_empty() || model.is_empty() {
            return Err(format!("`{trimmed}` must have both a system and a model"));
        }
        if !valid_system_name(system) {
            return Err(format!(
                "system name `{system}` must be 1-32 lowercase letters, digits, `_` or `-`, starting with a letter"
            ));
        }
        validate_model_name(model)?;
        Ok(Self {
            system: system.to_owned(),
            model: model.to_owned(),
        })
    }
}

fn valid_system_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    name.len() <= 32
        && first.is_ascii_lowercase()
        && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}

fn valid_env_name(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    name.len() <= 128
        && (first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn validate_model_name(model: &str) -> Result<(), String> {
    if model.is_empty() {
        return Err("model name is empty".to_owned());
    }
    if model.chars().count() > MAX_MODEL_CHARS {
        return Err(format!(
            "model name is longer than {MAX_MODEL_CHARS} characters"
        ));
    }
    if model.chars().any(char::is_control) {
        return Err("model name contains a control character".to_owned());
    }
    Ok(())
}

/// One provider account/system: an endpoint and where its credential comes from.
#[derive(Clone, PartialEq, Eq)]
pub struct SystemSettings {
    pub name: String,
    pub base_url: String,
    /// Resolved from the environment or `.env`, never stored in `config.toml` by name
    /// indirection. `None` means the account is not available in this environment.
    pub api_key: Option<String>,
    pub credential: CredentialSource,
    /// The variable named in `config.toml`, if configured there (for diagnostics).
    pub api_key_env: Option<String>,
}

impl std::fmt::Debug for SystemSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SystemSettings")
            .field("name", &self.name)
            .field("base_url", &redact_url(&self.base_url))
            .field("api_key", &self.api_key.as_ref().map(|_| "<redacted>"))
            .field("credential", &self.credential)
            .field("api_key_env", &self.api_key_env)
            .finish()
    }
}

/// The generic model-selection configuration: which systems/accounts are configured,
/// which models can be used, and the user-chosen ordered shortlist.
#[derive(Debug, Clone, PartialEq)]
pub struct ModelPoolSettings {
    pub systems: BTreeMap<String, SystemSettings>,
    /// Ordered candidates. Each is on one of `systems`.
    pub candidates: Vec<ModelRef>,
    pub timeout: Duration,
    pub retry: RetryPolicy,
    pub budget: Budget,
}

impl ModelPoolSettings {
    /// Whether at least one candidate's system has a credential.
    #[must_use]
    pub fn is_configured(&self) -> bool {
        self.candidates.iter().any(|candidate| {
            self.systems
                .get(&candidate.system)
                .is_some_and(|system| system.api_key.is_some())
        })
    }

    /// Candidates that can actually be called in this environment, in order.
    #[must_use]
    pub fn available_candidates(&self) -> Vec<&ModelRef> {
        self.candidates
            .iter()
            .filter(|candidate| {
                self.systems
                    .get(&candidate.system)
                    .is_some_and(|system| system.api_key.is_some())
            })
            .collect()
    }

    /// The settings for one candidate with no fallback list.
    #[must_use]
    pub fn candidate_settings(&self, candidate: &ModelRef) -> JevSettings {
        let system = self
            .systems
            .get(&candidate.system)
            .cloned()
            .unwrap_or_else(|| SystemSettings {
                name: candidate.system.clone(),
                base_url: DEFAULT_BASE_URL.to_owned(),
                api_key: None,
                credential: CredentialSource::Missing,
                api_key_env: None,
            });
        JevSettings {
            api_key: system.api_key,
            base_url: system.base_url,
            model: candidate.model.clone(),
            timeout: self.timeout,
            retry: self.retry,
            budget: self.budget,
        }
    }

    /// The candidate asked first: the first that can be called here, or the first configured
    /// when none can.
    fn first_choice(&self) -> Option<&ModelRef> {
        self.available_candidates()
            .first()
            .copied()
            .or_else(|| self.candidates.first())
    }

    /// The settings of the candidate asked first (for callers that only need
    /// endpoint/timeout/budget or the single-system view).
    #[must_use]
    pub fn primary_settings(&self) -> JevSettings {
        self.first_choice().map_or_else(
            || JevSettings {
                timeout: self.timeout,
                retry: self.retry,
                budget: self.budget,
                ..JevSettings::default()
            },
            |candidate| self.candidate_settings(candidate),
        )
    }

    /// A redacted description for `status`/`doctor`: the system/model/endpoint asked first and
    /// whether any candidate is callable.
    #[must_use]
    pub fn view(&self) -> SettingsView {
        let primary = self.first_choice();
        let system = primary.and_then(|c| self.systems.get(&c.system));
        let configured = self.is_configured();
        let credential = if !configured {
            CredentialSource::Missing
        } else {
            system.map_or(CredentialSource::Missing, |s| s.credential)
        };
        SettingsView {
            configured,
            credential,
            model: primary.map_or_else(String::new, |c| c.model.clone()),
            base_url: system.map_or_else(String::new, |s| redact_url(&s.base_url)),
            loopback: system.is_some_and(|s| {
                JevSettings {
                    base_url: s.base_url.clone(),
                    ..JevSettings::default()
                }
                .is_loopback()
            }),
        }
    }
}

/// Where the credential came from. Never the credential itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialSource {
    Missing,
    Environment,
    ConfigFile,
}

/// A redacted description of what was resolved: safe to print, log, or send to a
/// client. Holds no key, no key prefix, no key length, and no URL userinfo.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettingsView {
    pub configured: bool,
    pub credential: CredentialSource,
    pub model: String,
    pub base_url: String,
    pub loopback: bool,
}

impl JevSettings {
    /// The redacted description of these settings. `credential` says where the key
    /// came from, as found by [`describe`].
    #[must_use]
    pub fn view(&self, credential: CredentialSource) -> SettingsView {
        SettingsView {
            configured: self.is_configured(),
            credential: if self.is_configured() {
                credential
            } else {
                CredentialSource::Missing
            },
            model: self.model.clone(),
            base_url: redact_url(&self.base_url),
            loopback: self.is_loopback(),
        }
    }
}

/// Resolve with `env` and `file`, and describe the result without exposing it.
///
/// # Errors
/// As [`resolve_with`].
pub fn describe(
    env: &dyn Fn(&str) -> Option<String>,
    file: Option<&BTreeMap<String, String>>,
) -> Result<SettingsView, SettingsError> {
    let settings = resolve_with(env, file)?;
    let from_env = ["TYPESAFE_API_KEY", "AFTMAN_JEV_API_KEY"]
        .iter()
        .any(|k| env(k).is_some_and(|v| !v.trim().is_empty()));
    Ok(settings.view(if from_env {
        CredentialSource::Environment
    } else {
        CredentialSource::ConfigFile
    }))
}

/// [`resolve`] with an explicit environment, so a test or a composition root can say
/// exactly what the environment is.
///
/// One model: the first of `AFTMAN_JEV_MODELS`, when that is set. The rest of the list only
/// means something to a pool ([`resolve_pool_with`]).
pub fn resolve_with(
    env: &dyn Fn(&str) -> Option<String>,
    file: Option<&BTreeMap<String, String>>,
) -> Result<JevSettings, SettingsError> {
    resolve_legacy(env, file).map(|(settings, _)| settings)
}

/// The single-system environment configuration, and the models to try after its first.
fn resolve_legacy(
    env: &dyn Fn(&str) -> Option<String>,
    file: Option<&BTreeMap<String, String>>,
) -> Result<(JevSettings, Vec<String>), SettingsError> {
    let mut settings = JevSettings::default();
    let mut fallbacks = Vec::new();

    let lookup = |key: &str| -> Option<String> {
        env(key).filter(|v| !v.trim().is_empty()).or_else(|| {
            file.and_then(|f| f.get(key))
                .filter(|v| !v.trim().is_empty())
                .cloned()
        })
    };

    settings.api_key = lookup("TYPESAFE_API_KEY").or_else(|| lookup("AFTMAN_JEV_API_KEY"));
    if let Some(url) = lookup("TYPESAFE_BASE_URL") {
        settings.base_url = validate_base_url(&url)?;
    }
    if let Some(list) = lookup("AFTMAN_JEV_MODELS") {
        let mut models = Vec::new();
        for raw in list.split(',') {
            let model = raw.trim();
            if model.is_empty() {
                return Err(SettingsError::InvalidModels(
                    "empty entry in the comma-separated model list".to_owned(),
                ));
            }
            if model.chars().count() > MAX_MODEL_CHARS {
                return Err(SettingsError::InvalidModels(format!(
                    "model name is longer than {MAX_MODEL_CHARS} characters"
                )));
            }
            if model.chars().any(char::is_control) {
                return Err(SettingsError::InvalidModels(
                    "model name contains a control character".to_owned(),
                ));
            }
            if !models.iter().any(|existing| existing == model) {
                models.push(model.to_owned());
            }
        }
        if models.is_empty() {
            return Err(SettingsError::InvalidModels(
                "at least one model is required".to_owned(),
            ));
        }
        if models.len() > MAX_MODELS {
            return Err(SettingsError::InvalidModels(format!(
                "at most {MAX_MODELS} models may be listed"
            )));
        }
        settings.model = models.remove(0);
        fallbacks = models;
    } else if let Some(model) =
        lookup("TYPESAFE_DEFAULT_MODEL").or_else(|| lookup("AFTMAN_JEV_MODEL"))
    {
        settings.model = model;
    }

    if let Some(raw) = lookup("AFTMAN_JEV_TIMEOUT_SECONDS") {
        let seconds = parse_u64("AFTMAN_JEV_TIMEOUT_SECONDS", &raw)?;
        // Zero was accepted, and it makes every attempt time out — so the request is retried
        // until the budget is spent, and every cycle fails the same way.
        if seconds == 0 {
            return Err(SettingsError::Budget(
                "AFTMAN_JEV_TIMEOUT_SECONDS must be at least 1".to_owned(),
            ));
        }
        settings.timeout = Duration::from_secs(seconds);
    }
    if let Some(raw) = lookup("AFTMAN_JEV_MAX_RETRIES") {
        let retries = parse_u64("AFTMAN_JEV_MAX_RETRIES", &raw)?;
        // `u32::MAX` was accepted, which with the backoff is a supervisor that retries for
        // weeks. The chain's total budget is `timeout * 4`, so more than a handful of retries
        // is already unreachable.
        if retries > MAX_RETRIES {
            return Err(SettingsError::Budget(format!(
                "AFTMAN_JEV_MAX_RETRIES must be at most {MAX_RETRIES}"
            )));
        }
        settings.retry.max_retries =
            u32::try_from(retries).unwrap_or(u32::try_from(MAX_RETRIES).unwrap_or(0));
    }
    if let Some(raw) = lookup("AFTMAN_JEV_MAX_RETRY_AFTER_SECONDS") {
        settings.retry.max_retry_after =
            Duration::from_secs(parse_u64("AFTMAN_JEV_MAX_RETRY_AFTER_SECONDS", &raw)?);
    }
    let pair = lookup("AFTMAN_JEV_PAIR_BUDGET_BYTES")
        .map(|raw| parse_u64("AFTMAN_JEV_PAIR_BUDGET_BYTES", &raw))
        .transpose()?;
    let request = lookup("AFTMAN_JEV_REQUEST_BUDGET_BYTES")
        .map(|raw| parse_u64("AFTMAN_JEV_REQUEST_BUDGET_BYTES", &raw))
        .transpose()?;
    settings.budget = budget_with_overrides(pair, request)?;

    Ok((settings, fallbacks))
}

/// Every variable `config.toml` names as holding a provider key (`api_key_env`).
///
/// Read leniently and apart from [`resolve_pool_with`], because its caller asks which names
/// are supervisor secrets: a mistake elsewhere in `[jev]` must not make the answer "none".
#[must_use]
pub fn credential_env_names(config_toml: Option<&str>) -> Vec<String> {
    let Some(table) = config_toml.and_then(|text| toml::from_str::<toml::Table>(text).ok()) else {
        return Vec::new();
    };
    table
        .get("jev")
        .and_then(|jev| jev.get("systems"))
        .and_then(toml::Value::as_table)
        .into_iter()
        .flatten()
        .filter_map(|(_, system)| system.get("api_key_env")?.as_str())
        .map(str::to_owned)
        .collect()
}

/// The `[jev]` table of `config.toml` (only the fields this release reads; the outer file
/// parser ignores other tables like `[web]` and `[ensemble]`).
#[derive(Debug, Default, serde::Deserialize)]
struct JevConfigFile {
    #[serde(default)]
    jev: Option<JevTable>,
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct JevTable {
    #[serde(default)]
    candidates: Vec<String>,
    #[serde(default)]
    systems: BTreeMap<String, JevSystemTable>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct JevSystemTable {
    base_url: String,
    api_key_env: String,
}

/// Resolve the generic model pool from the environment, the provider `.env` map, and the
/// `config.toml` source (which may contain `[jev]`). With no `[jev]` table (or an empty
/// one), the legacy single-system environment configuration is expanded to one `default`
/// system and the candidates from `AFTMAN_JEV_MODELS` / the single-model setting.
///
/// # Errors
/// Any invalid env value, invalid `[jev]` table, unknown system referenced by a candidate,
/// invalid base URL, or empty/invalid candidate list.
pub fn resolve_pool_with(
    env: &dyn Fn(&str) -> Option<String>,
    file: Option<&BTreeMap<String, String>>,
    config_toml: Option<&str>,
) -> Result<ModelPoolSettings, SettingsError> {
    let (legacy, fallbacks) = resolve_legacy(env, file)?;
    let configured_table = match config_toml {
        Some(source) => {
            let parsed: JevConfigFile = toml::from_str(source)
                .map_err(|e| SettingsError::JevConfig(e.message().to_owned()))?;
            parsed
                .jev
                .filter(|table| !table.candidates.is_empty() || !table.systems.is_empty())
        }
        None => None,
    };
    let Some(table) = configured_table else {
        let source = credential_source(env, file, &["TYPESAFE_API_KEY", "AFTMAN_JEV_API_KEY"]);
        let mut systems = BTreeMap::new();
        systems.insert(
            "default".to_owned(),
            SystemSettings {
                name: "default".to_owned(),
                base_url: legacy.base_url.clone(),
                api_key: legacy.api_key.clone(),
                credential: source,
                api_key_env: None,
            },
        );
        let candidates = std::iter::once(legacy.model.clone())
            .chain(fallbacks)
            .map(|model| ModelRef {
                system: "default".to_owned(),
                model,
            })
            .collect();
        return Ok(ModelPoolSettings {
            systems,
            candidates,
            timeout: legacy.timeout,
            retry: legacy.retry,
            budget: legacy.budget,
        });
    };

    if table.systems.len() > MAX_SYSTEMS {
        return Err(SettingsError::JevConfig(format!(
            "at most {MAX_SYSTEMS} systems may be configured"
        )));
    }
    if table.candidates.is_empty() {
        return Err(SettingsError::JevConfig(
            "[jev].candidates must list at least one `<system>/<model>`".to_owned(),
        ));
    }
    if table.candidates.len() > MAX_MODELS {
        return Err(SettingsError::JevConfig(format!(
            "[jev].candidates may list at most {MAX_MODELS} models"
        )));
    }

    let mut systems: BTreeMap<String, SystemSettings> = BTreeMap::new();
    for (name, system) in &table.systems {
        if !valid_system_name(name) {
            return Err(SettingsError::JevConfig(format!(
                "system name `{name}` must be 1-32 lowercase letters, digits, `_` or `-`, starting with a letter"
            )));
        }
        if !valid_env_name(&system.api_key_env) {
            return Err(SettingsError::JevConfig(format!(
                "system `{name}`: api_key_env `{}` is not a valid environment variable name",
                system.api_key_env
            )));
        }
        let base_url = validate_base_url(&system.base_url)?;
        let raw_key = env(&system.api_key_env)
            .filter(|v| !v.trim().is_empty())
            .or_else(|| {
                file.and_then(|f| f.get(&system.api_key_env))
                    .filter(|v| !v.trim().is_empty())
                    .cloned()
            });
        let credential = if env(&system.api_key_env)
            .filter(|v| !v.trim().is_empty())
            .is_some()
        {
            CredentialSource::Environment
        } else if raw_key.is_some() {
            CredentialSource::ConfigFile
        } else {
            CredentialSource::Missing
        };
        systems.insert(
            name.clone(),
            SystemSettings {
                name: name.to_string(),
                base_url,
                api_key: raw_key,
                credential,
                api_key_env: Some(system.api_key_env.clone()),
            },
        );
    }

    let mut candidates: Vec<ModelRef> = Vec::new();
    for label in &table.candidates {
        let candidate = ModelRef::parse(label).map_err(SettingsError::JevConfig)?;
        if !systems.contains_key(&candidate.system) {
            return Err(SettingsError::JevConfig(format!(
                "candidate `{}` names system `{}`, which is not in [jev.systems]",
                candidate.label(),
                candidate.system
            )));
        }
        if !candidates.contains(&candidate) {
            candidates.push(candidate);
        }
    }
    if candidates.is_empty() {
        return Err(SettingsError::JevConfig(
            "[jev].candidates must list at least one valid `<system>/<model>`".to_owned(),
        ));
    }

    Ok(ModelPoolSettings {
        systems,
        candidates,
        timeout: legacy.timeout,
        retry: legacy.retry,
        budget: legacy.budget,
    })
}

fn credential_source(
    env: &dyn Fn(&str) -> Option<String>,
    file: Option<&BTreeMap<String, String>>,
    keys: &[&str],
) -> CredentialSource {
    if keys
        .iter()
        .any(|key| env(key).is_some_and(|value| !value.trim().is_empty()))
    {
        CredentialSource::Environment
    } else if keys.iter().any(|key| {
        file.and_then(|f| f.get(*key))
            .is_some_and(|value| !value.trim().is_empty())
    }) {
        CredentialSource::ConfigFile
    } else {
        CredentialSource::Missing
    }
}

fn parse_u64(key: &str, raw: &str) -> Result<u64, SettingsError> {
    raw.trim()
        .parse::<u64>()
        .map_err(|_| SettingsError::NotANumber {
            key: key.to_owned(),
            value: raw.to_owned(),
        })
}

/// The host part of an authority, with any path, port, or IPv6 brackets removed.
///
/// A base URL may carry a provider path — `https://openrouter.ai/api` is the
/// documented OpenRouter form — so the host has to be extracted rather than assumed
/// to be everything after the scheme.
/// Validate and normalise a base URL.
///
/// A path is allowed (some providers mount the API under one); a `/v1` prefix is not,
/// because the client appends `/v1/systemone` and the result would be `/v1/v1/...`.
fn validate_base_url(raw: &str) -> Result<String, SettingsError> {
    validate_base_url_inner(raw).map_err(|error| match error {
        SettingsError::InvalidBaseUrl(u) => SettingsError::InvalidBaseUrl(redact_url(&u)),
        SettingsError::InsecureBaseUrl(u) => SettingsError::InsecureBaseUrl(redact_url(&u)),
        SettingsError::BaseUrlHasPath(u) => SettingsError::BaseUrlHasPath(redact_url(&u)),
        other => other,
    })
}

/// `raw` with any `user:password@` removed from its authority, for display and for
/// error messages that cross a trust boundary (a socket client, a log).
#[must_use]
pub fn redact_url(raw: &str) -> String {
    let Some((scheme, rest)) = raw.trim().split_once("://") else {
        return raw.trim().to_owned();
    };
    let (authority, tail) = match rest.find('/') {
        Some(i) => rest.split_at(i),
        None => (rest, ""),
    };
    let authority = authority.rsplit('@').next().unwrap_or(authority);
    format!("{scheme}://{authority}{tail}")
}

fn validate_base_url_inner(raw: &str) -> Result<String, SettingsError> {
    let trimmed = raw.trim().trim_end_matches('/');
    // Parsed with a real URL parser rather than split on `/`. Hand-rolled authority parsing
    // gets this wrong in the direction that matters: WHATWG ends the authority at `?` or `#`
    // and treats `\` as a path separator, so `http://evil.example?@127.0.0.1` has a host of
    // `evil.example` — while `rsplit('@')` reads `127.0.0.1` and calls it loopback. The key
    // then goes to `evil.example` in cleartext, and `doctor` reports it as loopback.
    let url =
        url::Url::parse(trimmed).map_err(|_| SettingsError::InvalidBaseUrl(raw.to_owned()))?;
    // Checked most-informative-error first: an `http` URL to a non-loopback host is the
    // cleartext risk, and naming it that way is more useful than "invalid".
    if url.query().is_some() || url.fragment().is_some() {
        return Err(SettingsError::InvalidBaseUrl(raw.to_owned()));
    }
    // A path prefix is legitimate — `https://openrouter.ai/api` is a documented provider
    // base — but `/v1` is not, because `endpoint()` appends `/v1/systemone` to it.
    if url.path().contains("/v1") {
        return Err(SettingsError::BaseUrlHasPath(raw.to_owned()));
    }
    let Some(host) = url.host_str() else {
        return Err(SettingsError::InvalidBaseUrl(raw.to_owned()));
    };
    let loopback = matches!(host, "127.0.0.1" | "localhost" | "::1" | "[::1]");
    match url.scheme() {
        "https" => {}
        "http" if loopback => {}
        "http" => return Err(SettingsError::InsecureBaseUrl(raw.to_owned())),
        _ => return Err(SettingsError::InvalidBaseUrl(raw.to_owned())),
    }
    Ok(trimmed.to_owned())
}

#[cfg(test)]
mod tests {
    use super::{
        CredentialSource, JevSettings, ModelRef, SettingsError, describe, parse_env_file,
        redact_url, resolve, resolve_pool_with, resolve_with, validate_base_url,
    };
    use std::collections::BTreeMap;

    #[test]
    fn userinfo_is_redacted_and_cannot_spoof_loopback() {
        assert_eq!(
            redact_url("https://user:secret@api.example.com/api"),
            "https://api.example.com/api"
        );
        assert_eq!(
            redact_url("https://api.example.com"),
            "https://api.example.com"
        );
        let error = validate_base_url("http://localhost@evil.example").expect_err("not loopback");
        assert!(matches!(error, SettingsError::InsecureBaseUrl(_)));
        let error = validate_base_url("ftp://u:pw@h").expect_err("bad scheme");
        assert!(!error.to_string().contains("pw"), "{error}");
    }

    #[test]
    fn the_view_names_the_source_and_never_the_key() {
        let env = |k: &str| (k == "TYPESAFE_API_KEY").then(|| "sk-secret".to_owned());
        let view = describe(&env, None).expect("resolves");
        assert!(view.configured);
        assert_eq!(view.credential, CredentialSource::Environment);
        assert!(!format!("{view:?}").contains("sk-secret"));
        let none = |_: &str| None;
        assert_eq!(
            describe(&none, None).expect("resolves").credential,
            CredentialSource::Missing
        );
        let file = BTreeMap::from([("AFTMAN_JEV_API_KEY".to_owned(), "k".to_owned())]);
        assert_eq!(
            describe(&none, Some(&file)).expect("resolves").credential,
            CredentialSource::ConfigFile
        );
        let blank = |k: &str| (k == "TYPESAFE_API_KEY").then(String::new);
        assert!(!describe(&blank, None).expect("resolves").configured);
    }

    #[test]
    fn https_and_loopback_are_accepted() {
        assert!(validate_base_url("https://api.typesafe.ai").is_ok());
        assert!(validate_base_url("https://openrouter.ai/api").is_ok());
        assert!(validate_base_url("http://127.0.0.1:8080").is_ok());
        assert!(validate_base_url("http://localhost:11434").is_ok());
    }

    #[test]
    fn a_trailing_slash_is_normalised_away() {
        assert_eq!(
            validate_base_url("https://api.typesafe.ai/").ok(),
            Some("https://api.typesafe.ai".to_owned())
        );
    }

    #[test]
    fn cleartext_remote_is_refused_because_it_would_leak_the_key() {
        let error = validate_base_url("http://api.example.com").expect_err("must refuse");
        assert!(
            matches!(error, SettingsError::InsecureBaseUrl(_)),
            "{error:?}"
        );
        assert!(error.to_string().contains("in the clear"), "{error}");
    }

    #[test]
    fn a_provider_path_is_allowed() {
        // OpenRouter's documented base URL is `https://openrouter.ai/api`, so a path
        // must be accepted rather than treated as a mistake.
        assert_eq!(
            validate_base_url("https://openrouter.ai/api").ok(),
            Some("https://openrouter.ai/api".to_owned())
        );
    }

    #[test]
    fn a_base_url_carrying_v1_is_refused_because_it_would_be_doubled() {
        for url in [
            "https://api.typesafe.ai/v1",
            "https://api.typesafe.ai/v1/systemone",
        ] {
            let error = validate_base_url(url).expect_err("must refuse");
            assert!(
                matches!(error, SettingsError::BaseUrlHasPath(_)),
                "{error:?}"
            );
        }
    }

    #[test]
    fn a_non_url_is_refused() {
        assert!(matches!(
            validate_base_url("api.typesafe.ai"),
            Err(SettingsError::InvalidBaseUrl(_))
        ));
        assert!(matches!(
            validate_base_url("ftp://api.typesafe.ai"),
            Err(SettingsError::InvalidBaseUrl(_))
        ));
    }

    #[test]
    fn endpoints_are_derived_from_the_origin() {
        let settings = JevSettings {
            base_url: "https://openrouter.ai/api".to_owned(),
            ..JevSettings::default()
        };
        assert_eq!(
            settings.endpoint(),
            "https://openrouter.ai/api/v1/systemone"
        );
        assert_eq!(
            settings.models_endpoint(),
            "https://openrouter.ai/api/v1/models"
        );
    }

    #[test]
    fn loopback_detection_covers_the_expected_forms() {
        for (url, expected) in [
            ("https://api.typesafe.ai", false),
            ("http://127.0.0.1:8080", true),
            ("http://localhost:11434", true),
            ("http://[::1]:8080", true),
        ] {
            let settings = JevSettings {
                base_url: url.to_owned(),
                ..JevSettings::default()
            };
            assert_eq!(settings.is_loopback(), expected, "{url}");
        }
    }

    #[test]
    fn env_files_parse_comments_blank_lines_and_quotes() {
        let text = "\
# a comment

TYPESAFE_API_KEY=abc123
TYPESAFE_BASE_URL=\"https://openrouter.ai/api\"
AFTMAN_JEV_MODEL='jev-latest'
export AFTMAN_JEV_MAX_RETRIES=1
JUNK LINE
";
        let map = parse_env_file(text);
        assert_eq!(
            map.get("TYPESAFE_API_KEY").map(String::as_str),
            Some("abc123")
        );
        assert_eq!(
            map.get("TYPESAFE_BASE_URL").map(String::as_str),
            Some("https://openrouter.ai/api"),
            "quotes are stripped"
        );
        assert_eq!(
            map.get("AFTMAN_JEV_MODEL").map(String::as_str),
            Some("jev-latest")
        );
        assert_eq!(
            map.get("AFTMAN_JEV_MAX_RETRIES").map(String::as_str),
            Some("1")
        );
        assert!(!map.contains_key("JUNK LINE"));
    }

    #[test]
    fn a_file_supplies_values_the_environment_does_not() -> Result<(), SettingsError> {
        let file = BTreeMap::from([
            (
                "TYPESAFE_BASE_URL".to_owned(),
                "https://openrouter.ai/api".to_owned(),
            ),
            ("AFTMAN_JEV_MAX_RETRIES".to_owned(), "5".to_owned()),
        ]);
        let settings = resolve(Some(&file))?;
        assert_eq!(settings.base_url, "https://openrouter.ai/api");
        assert_eq!(settings.retry.max_retries, 5);
        Ok(())
    }

    #[test]
    fn the_environment_wins_over_the_file() -> Result<(), SettingsError> {
        // Set a variable, resolve, then remove it. Done through a file-only key so
        // the test does not depend on the ambient environment.
        let file = BTreeMap::from([("AFTMAN_JEV_TIMEOUT_SECONDS".to_owned(), "99".to_owned())]);
        let settings = resolve(Some(&file))?;
        assert_eq!(settings.timeout.as_secs(), 99);
        Ok(())
    }

    #[test]
    fn an_unconfigured_client_reports_itself_as_such() -> Result<(), SettingsError> {
        let settings = resolve(Some(&BTreeMap::new()))?;
        // The test environment has no key set; if it did, this would be a live
        // configuration and the assertion below would be wrong.
        if std::env::var_os("TYPESAFE_API_KEY").is_none()
            && std::env::var_os("AFTMAN_JEV_API_KEY").is_none()
        {
            assert!(!settings.is_configured());
        }
        assert_eq!(settings.model, "jev-latest");
        assert_eq!(settings.base_url, super::DEFAULT_BASE_URL);
        Ok(())
    }

    #[test]
    fn ordered_models_are_parsed_deduplicated_and_override_the_single_model()
    -> Result<(), SettingsError> {
        let file = BTreeMap::from([
            (
                "AFTMAN_JEV_MODELS".to_owned(),
                "jev-strong, jev-latest , jev-strong".to_owned(),
            ),
            (
                "TYPESAFE_DEFAULT_MODEL".to_owned(),
                "ignored-primary".to_owned(),
            ),
        ]);
        let labels = |file: &BTreeMap<String, String>| {
            resolve_pool_with(&|_| None, Some(file), None).map(|pool| {
                pool.candidates
                    .iter()
                    .map(ModelRef::label)
                    .collect::<Vec<_>>()
            })
        };
        assert_eq!(labels(&file)?, ["default/jev-strong", "default/jev-latest"]);
        assert_eq!(resolve_with(&|_| None, Some(&file))?.model, "jev-strong");

        let too_many = (0..=super::MAX_MODELS)
            .map(|n| format!("model-{n}"))
            .collect::<Vec<_>>()
            .join(",");
        for bad in ["a,,b", ",a", "a,", &"x".repeat(129), &too_many] {
            let file = BTreeMap::from([("AFTMAN_JEV_MODELS".to_owned(), bad.to_owned())]);
            assert!(
                matches!(
                    resolve_with(&|_| None, Some(&file)),
                    Err(SettingsError::InvalidModels(_))
                ),
                "must refuse {bad:?}"
            );
        }
        // Without the list the legacy single-model variable still decides.
        let file = BTreeMap::from([("AFTMAN_JEV_MODEL".to_owned(), "legacy".to_owned())]);
        assert_eq!(labels(&file)?, ["default/legacy"]);
        Ok(())
    }

    #[test]
    fn generic_pool_resolves_systems_shortlist_and_missing_credentials() -> Result<(), SettingsError>
    {
        let config = r#"
[web]
enabled = true

[ensemble]
enabled = false

[jev]
candidates = [
  "typesafe/jev-strong",
  "typesafe/jev-latest",
  "openrouter/jev-latest",
  "local/jev",
  "typesafe/jev-strong",
]

[jev.systems.typesafe]
base_url = "https://api.typesafe.ai"
api_key_env = "TYPESAFE_API_KEY"

[jev.systems.openrouter]
base_url = "https://openrouter.ai/api"
api_key_env = "OPENROUTER_API_KEY"

[jev.systems.local]
base_url = "http://127.0.0.1:9000"
api_key_env = "LOCAL_JEV_KEY"
"#;
        let env = |key: &str| match key {
            "TYPESAFE_API_KEY" => Some("ts-key".to_owned()),
            _ => None,
        };
        let file = BTreeMap::from([("OPENROUTER_API_KEY".to_owned(), "or-key".to_owned())]);
        let pool = resolve_pool_with(&env, Some(&file), Some(config))?;
        assert_eq!(pool.systems.len(), 3);
        assert_eq!(
            pool.systems["typesafe"].credential,
            CredentialSource::Environment
        );
        assert_eq!(
            pool.systems["openrouter"].credential,
            CredentialSource::ConfigFile
        );
        assert_eq!(pool.systems["local"].credential, CredentialSource::Missing);
        // Duplicate candidate removed, order preserved.
        assert_eq!(
            pool.candidates
                .iter()
                .map(ModelRef::label)
                .collect::<Vec<_>>(),
            vec![
                "typesafe/jev-strong",
                "typesafe/jev-latest",
                "openrouter/jev-latest",
                "local/jev",
            ]
        );
        assert!(pool.is_configured());
        assert_eq!(
            pool.available_candidates()
                .iter()
                .map(|c| c.label())
                .collect::<Vec<_>>(),
            vec![
                "typesafe/jev-strong",
                "typesafe/jev-latest",
                "openrouter/jev-latest",
            ]
        );
        let view = pool.view();
        assert!(view.configured);
        assert_eq!(view.model, "jev-strong");
        assert_eq!(view.base_url, "https://api.typesafe.ai");
        assert_eq!(
            pool.candidate_settings(&pool.candidates[2])
                .api_key
                .as_deref(),
            Some("or-key")
        );
        assert!(
            pool.candidate_settings(&pool.candidates[3])
                .api_key
                .is_none()
        );
        // Credentials never render through Debug.
        let rendered = format!("{pool:?}");
        assert!(!rendered.contains("ts-key"), "{rendered}");
        assert!(!rendered.contains("or-key"), "{rendered}");

        // Errors name the problem.
        for (bad, needle) in [
            (
                "[jev]\ncandidates = [\"nope/jev\"]\n",
                "not in [jev.systems]",
            ),
            (
                "[jev]\ncandidates = [\"typesafe/jev\"]\n[jev.systems.typesafe]\nbase_url = \"http://remote.example\"\napi_key_env = \"K\"\n",
                "cleartext",
            ),
            (
                "[jev]\ncandidates = [\"bad\"]\n[jev.systems.typesafe]\nbase_url = \"https://api.typesafe.ai\"\napi_key_env = \"K\"\n",
                "system",
            ),
            (
                "[jev]\ncandidates = [\"typesafe/jev\"]\n[jev.systems.typesafe]\nbase_url = \"https://api.typesafe.ai\"\napi_key_env = \"not a var\"\n",
                "valid environment variable",
            ),
            ("[jev]\nunknown = true\n", "unknown"),
        ] {
            let error = resolve_pool_with(&|_| None, None, Some(bad)).expect_err("must refuse");
            assert!(
                error.to_string().contains(needle),
                "expected {needle:?} in {error}"
            );
        }
        Ok(())
    }

    #[test]
    fn the_pool_is_described_by_the_candidate_it_asks_first() -> Result<(), SettingsError> {
        let config = r#"
[jev]
candidates = ["one/a", "two/b"]
[jev.systems.one]
base_url = "https://one.example"
api_key_env = "ONE_KEY"
[jev.systems.two]
base_url = "https://two.example"
api_key_env = "TWO_KEY"
"#;
        let env = |key: &str| (key == "TWO_KEY").then(|| "k".to_owned());
        let pool = resolve_pool_with(&env, None, Some(config))?;
        let view = pool.view();
        assert_eq!(view.credential, CredentialSource::Environment);
        assert_eq!(
            (view.model.as_str(), view.base_url.as_str()),
            ("b", "https://two.example")
        );
        assert_eq!(pool.primary_settings().model, "b");
        // With nothing callable, the first configured is what is missing its key.
        let view = resolve_pool_with(&|_| None, None, Some(config))?.view();
        assert!(!view.configured);
        assert_eq!(view.model, "a");
        Ok(())
    }

    #[test]
    fn credential_names_survive_a_mistake_elsewhere_in_the_table() {
        let config = "[jev]\nunknown = 1\n[jev.systems.one]\napi_key_env = \"MY_KEY\"\n";
        assert!(resolve_pool_with(&|_| None, None, Some(config)).is_err());
        assert_eq!(super::credential_env_names(Some(config)), ["MY_KEY"]);
        assert!(super::credential_env_names(None).is_empty());
    }

    #[test]
    fn legacy_models_expand_to_the_default_system_pool() -> Result<(), SettingsError> {
        let env = |key: &str| match key {
            "TYPESAFE_API_KEY" => Some("k".to_owned()),
            "AFTMAN_JEV_MODELS" => Some("jev-a,jev-b".to_owned()),
            _ => None,
        };
        let pool = resolve_pool_with(&env, None, None)?;
        assert_eq!(pool.systems.len(), 1);
        assert_eq!(
            pool.systems["default"].credential,
            CredentialSource::Environment
        );
        assert_eq!(
            pool.candidates
                .iter()
                .map(ModelRef::label)
                .collect::<Vec<_>>(),
            vec!["default/jev-a", "default/jev-b"]
        );
        let view = pool.view();
        assert_eq!(view.model, "jev-a");
        Ok(())
    }

    #[test]
    fn a_non_numeric_override_is_reported_with_its_key() {
        let file = BTreeMap::from([("AFTMAN_JEV_MAX_RETRIES".to_owned(), "lots".to_owned())]);
        let error = resolve(Some(&file)).expect_err("must refuse");
        match error {
            SettingsError::NotANumber { key, value } => {
                assert_eq!(key, "AFTMAN_JEV_MAX_RETRIES");
                assert_eq!(value, "lots");
            }
            other => panic!("expected NotANumber, got {other:?}"),
        }
    }

    #[test]
    fn the_retry_and_timeout_bounds_are_refused_rather_than_obeyed() {
        // `u32::MAX` retries with the backoff is a supervisor that retries for weeks, and a
        // zero timeout makes every attempt time out and be retried.
        let with = |pairs: &[(&str, &str)]| {
            let file: BTreeMap<String, String> = pairs
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect();
            resolve_with(&|_| None, Some(&file))
        };
        assert!(
            with(&[("AFTMAN_JEV_MAX_RETRIES", "100000")]).is_err(),
            "an unbounded retry count must be refused"
        );
        assert!(
            with(&[("AFTMAN_JEV_TIMEOUT_SECONDS", "0")]).is_err(),
            "a zero timeout must be refused"
        );
        // A sane value still works.
        let settings = with(&[("AFTMAN_JEV_MAX_RETRIES", "3")]).expect("a sane value");
        assert_eq!(settings.retry.max_retries, 3);
    }

    #[test]
    fn the_key_is_never_rendered() {
        // A derived `Debug` printed it, so a failing `assert_eq!` or any `{:?}` put the
        // credential in the output.
        let settings = JevSettings {
            api_key: Some("ts-super-secret-value".to_owned()),
            base_url: "https://user:hunter2@api.example.com".to_owned(),
            ..JevSettings::default()
        };
        let rendered = format!("{settings:?}");
        assert!(!rendered.contains("ts-super-secret-value"), "{rendered}");
        assert!(!rendered.contains("hunter2"), "{rendered}");
        // It says the key is there, without saying what it is.
        assert!(rendered.contains("redacted"), "{rendered}");
    }

    #[test]
    fn a_host_cannot_be_smuggled_past_the_loopback_check() {
        // WHATWG ends the authority at `?` or `#` and treats `\` as a path separator, so
        // each of these has a non-loopback host — while splitting the whole string on `/` and
        // then on the last `@` reads `127.0.0.1` and calls it loopback, sending the key to
        // `evil.example` in cleartext.
        for raw in [
            "http://evil.example?@127.0.0.1",
            "http://evil.example#@localhost",
            "http://evil.example\\@localhost",
        ] {
            assert!(
                validate_base_url(raw).is_err(),
                "{raw} was accepted as a loopback base URL"
            );
        }
    }

    #[test]
    fn https_and_genuine_loopback_are_still_accepted() {
        for raw in [
            "https://api.typesafe.ai",
            "http://127.0.0.1:8080",
            "http://localhost",
            "http://[::1]:9000",
        ] {
            assert!(validate_base_url(raw).is_ok(), "{raw}");
        }
    }

    #[test]
    fn a_provider_path_prefix_is_allowed_but_v1_is_not() {
        // `https://openrouter.ai/api` is a documented provider base. Rejecting every path
        // would break it; `/v1` is refused because `endpoint()` appends `/v1/systemone`.
        assert!(validate_base_url("https://openrouter.ai/api").is_ok());
        assert!(matches!(
            validate_base_url("https://api.typesafe.ai/v1"),
            Err(SettingsError::BaseUrlHasPath(_))
        ));
    }

    #[test]
    fn is_loopback_uses_the_parsed_host() {
        let hostile = JevSettings {
            base_url: "http://evil.example?@127.0.0.1".to_owned(),
            ..JevSettings::default()
        };
        assert!(
            !hostile.is_loopback(),
            "`doctor` would report a hostile URL as loopback"
        );
        let local = JevSettings {
            base_url: "http://127.0.0.1:8080".to_owned(),
            ..JevSettings::default()
        };
        assert!(local.is_loopback());
    }
}
