//! Operating aftman: `responsibilities`, `usage`, `doctor`.
//!
//! None of these needs a daemon, and none starts one: they read configuration and the
//! state directory, which is the same on disk whoever is looking.

use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::sync::Arc;

use aftman_core::clock::SystemClock;
use aftman_core::ids::RunId;
use aftman_core::job::WorkerKind;
use aftman_daemon::RuntimeFactory as _;

use crate::autostart;
use crate::commands::{Ctx, provider_comparison};
use crate::error::{CliError, exit};
use crate::factory::{CliFactory, Mode, load_definitions_from, usage_report};
use crate::outln;
use crate::render::parse_since;

/// `aftman responsibilities list`.
///
/// # Errors
/// A definition that does not load.
pub async fn responsibilities_list(ctx: &Ctx) -> Result<u8, CliError> {
    let list = CliFactory::new(std::env::temp_dir(), ctx.inputs.clone(), Mode::Embedded)
        .responsibilities()
        .await?;
    outln!("{:<28} CHECKS", "RESPONSIBILITY")?;
    for responsibility in &list.responsibilities {
        outln!(
            "{:<28} {}",
            responsibility.id,
            responsibility.checks.join(", ")
        )?;
        if !responsibility.description.is_empty() {
            outln!("  {}", responsibility.description)?;
        }
    }
    Ok(exit::FINISHED)
}

/// `aftman responsibilities show <id>`.
///
/// # Errors
/// An unknown id, or a definition that does not load.
pub fn responsibilities_show(ctx: &Ctx, id: &str) -> Result<u8, CliError> {
    let set = load_definitions_from(ctx.inputs.responsibilities_dir.as_deref())
        .map_err(|e| CliError::internal(e.to_string()))?;
    let Some(definition) = set.definitions.get(id) else {
        let known: Vec<&str> = set.definitions.keys().map(String::as_str).collect();
        return Err(CliError::usage(format!(
            "no responsibility `{id}` (known: {})",
            known.join(", ")
        )));
    };
    outln!("responsibility {id}")?;
    if let Some(title) = &definition.title {
        outln!("title          {title}")?;
    }
    outln!(
        "source         {}",
        set.sources.get(id).map_or("?", String::as_str)
    )?;
    outln!("enabled        {}", definition.enabled)?;
    outln!(
        "routing        {}",
        if definition.always {
            "always active".to_owned()
        } else {
            format!(
                "when the router judges it relevant (threshold {})",
                definition.routing_threshold.unwrap_or(0.5)
            )
        }
    )?;
    if let Some(instructions) = &definition.routing_instructions {
        outln!("               {}", instructions.trim())?;
    }
    outln!("checks")?;
    for check in definition.checks(id) {
        // `reframable`: the check carries an independently written negation, so the
        // ensemble's same-model reframe (R2) can be asked about it (docs/06-ensemble.md §4).
        outln!(
            "  {:<24} threshold {:<5} {}",
            check.id.as_str(),
            check
                .threshold
                .map_or_else(|| "-".to_owned(), |t| format!("{t:.2}")),
            if check.reframable() {
                "reframable"
            } else {
                "-"
            }
        )?;
    }
    if !definition.rules.is_empty() {
        outln!("rules")?;
        for rule in &definition.rules {
            outln!("  {:<34} when {}  ->  {}", rule.id, rule.when, rule.propose)?;
        }
    }
    Ok(exit::FINISHED)
}

/// `aftman usage [--since 7d] [--run-id ID]`.
///
/// # Errors
/// A bad `--since` or run id, or an unreadable usage log.
pub fn usage(ctx: &Ctx, since: Option<String>, run_id: Option<String>) -> Result<u8, CliError> {
    let data_dir = ctx.data_dir()?;
    let since = match since {
        Some(text) => Some(parse_since(&text, time::OffsetDateTime::now_utc())?),
        None => None,
    };
    let run_id = match run_id {
        Some(raw) => Some(
            raw.parse::<RunId>()
                .map_err(|_| CliError::usage("run id must be a UUID"))?,
        ),
        None => None,
    };
    let report = usage_report(&data_dir, since, run_id)?;
    if report.entries.is_empty() {
        if since.is_some() || run_id.is_some() {
            outln!("no usage recorded for that selection")?;
        } else {
            outln!("no recorded model usage in {}", data_dir.display())?;
        }
        return Ok(exit::FINISHED);
    }

    outln!(
        "{:<38} {:<14} {:>9} {:>9} {:>8}",
        "WHEN",
        "PURPOSE",
        "IN",
        "OUT",
        "MS"
    )?;
    for entry in &report.entries {
        outln!(
            "{:<38} {:<14} {:>9} {:>9} {:>8}",
            entry.at.to_string(),
            format!("{:?}", entry.purpose).to_lowercase(),
            entry.input_tokens.unwrap_or(0),
            entry.output_tokens.unwrap_or(0),
            entry.latency_ms
        )?;
    }
    let totals = &report.totals;
    outln!()?;
    outln!("requests            {}", totals.requests)?;
    outln!("failed              {}", totals.failed_requests)?;
    outln!("input tokens        {}", totals.input_tokens)?;
    outln!("output tokens       {}", totals.output_tokens)?;
    outln!("total tokens        {}", totals.total_tokens())?;
    outln!("retried             {}", totals.retried_requests)?;
    outln!("compacted           {}", totals.compacted_requests)?;
    Ok(exit::FINISHED)
}

/// `aftman doctor [--probe] [--probe-workers] [--models] [--repo <path>]`.
///
/// # Errors
/// Provider settings that do not resolve.
pub async fn doctor(
    ctx: &Ctx,
    probe: bool,
    probe_workers: bool,
    models: bool,
    repo: Option<&Path>,
) -> Result<u8, CliError> {
    let data_dir = ctx.data_dir()?;
    outln!("aftman {}", env!("CARGO_PKG_VERSION"))?;
    outln!("state dir   {}", data_dir.display())?;
    outln!(
        "            {}",
        if data_dir.exists() {
            "present"
        } else {
            "absent (created on first run)"
        }
    )?;
    outln!()?;
    daemon_section(ctx, &data_dir).await?;

    outln!()?;
    outln!("workers")?;
    outln!("  simulated  available (offline; no agent binary needed)")?;
    // Anything found here that will not work is collected rather than returned, so one
    // pass reports every problem instead of the first.
    let mut problems = false;
    for kind in [WorkerKind::Pi, WorkerKind::Agy, WorkerKind::Claude] {
        worker_line(kind, &mut problems)?;
    }
    outln!("  generic    available (needs --cmd)")?;
    outln!(
        "  herdr:pane available with --kind when HERDR_ENV=1 (falls back to the subprocess \
         backend otherwise)"
    )?;
    worker_models(ctx)?;
    outln!()?;
    outln!("decision model")?;

    if let Some(path) = &ctx.inputs.env_file {
        outln!(
            "  config file {} ({})",
            path.display(),
            if aftman_jev::load_env_file(path).is_empty() {
                "absent or empty"
            } else {
                "loaded"
            }
        )?;
    }
    let pool = match ctx.inputs.pool_settings() {
        Ok(pool) => Some(pool),
        Err(error) => {
            let syntax_error = ctx
                .inputs
                .config_file
                .as_deref()
                .and_then(|path| std::fs::read_to_string(path).ok())
                .is_some_and(|text| toml::from_str::<toml::Value>(&text).is_err());
            if syntax_error {
                outln!(
                    "  INVALID     [jev]: configuration could not be parsed (the error is under \
                     ensemble)"
                )?;
            } else {
                outln!("  INVALID     [jev]: {error}")?;
            }
            problems = true;
            None
        }
    };
    if let Some(pool) = &pool {
        let settings = pool.primary_settings();
        let view = pool.view();
        outln!("  base url    {}", view.base_url)?;
        outln!("  model       {}", view.model)?;
        if pool.candidates.len() > 1
            || pool.systems.len() > 1
            || pool.systems.keys().any(|k| k != "default")
        {
            outln!(
                "  systems     {}",
                pool.systems
                    .iter()
                    .map(|(name, system)| format!(
                        "{name} ({}, {})",
                        aftman_jev::redact_url(&system.base_url),
                        match system.credential {
                            aftman_jev::CredentialSource::Environment =>
                                "credential in environment",
                            aftman_jev::CredentialSource::ConfigFile => "credential in config file",
                            aftman_jev::CredentialSource::Missing => "NO CREDENTIAL",
                        }
                    ))
                    .collect::<Vec<_>>()
                    .join("; ")
            )?;
            outln!(
                "  candidates  {}",
                pool.candidates
                    .iter()
                    .map(aftman_jev::ModelRef::label)
                    .collect::<Vec<_>>()
                    .join(", ")
            )?;
        }
        outln!("  timeout     {:?}", settings.timeout)?;
        outln!("  retries     {}", settings.retry.max_retries)?;
        outln!(
            "  budget      pair {} bytes, request {} bytes",
            settings.budget.pair_bytes,
            settings.budget.request_bytes
        )?;
        // Presence and source only. Never a value, a prefix, or a length.
        outln!(
            "  credential  {}",
            match view.credential {
                aftman_jev::CredentialSource::Environment => "set in the environment",
                aftman_jev::CredentialSource::ConfigFile => "present in the config file",
                aftman_jev::CredentialSource::Missing => "NOT CONFIGURED",
            }
        )?;
        outln!(
            "  endpoint    {}",
            aftman_jev::redact_url(&settings.endpoint())
        )?;
        if !view.loopback {
            outln!("  transport   HTTPS")?;
        }
        // A preflight reports everything that is wrong in one pass, so an unconfigured
        // provider is recorded rather than returned: the repository and worker sections still
        // have something useful to say.
        if !view.configured {
            outln!()?;
            outln!("  Configure a provider to supervise with a real model, or pass")?;
            outln!("  --simulate-model to run offline.")?;
            problems = true;
        }

        if probe && !view.configured {
            outln!()?;
            outln!("  probe skipped: no provider is configured")?;
        } else if probe {
            outln!()?;
            outln!("  probing (one billable question, no retries)...")?;
            let engine = aftman_jev::SystemOneEngine::new(
                pool.clone(),
                Arc::new(aftman_jev::ReqwestTransport::new()),
                Arc::new(SystemClock),
                None,
            );
            match engine.probe().await {
                Ok((result, route)) => {
                    outln!("  reachable   yes")?;
                    for over in &route.passed_over {
                        outln!("  passed over {} ({})", over.candidate, over.reason)?;
                    }
                    outln!("  candidate   {}", route.candidate)?;
                    outln!("  answered by {}", result.model)?;
                    outln!("  latency     {:?}", result.latency)?;
                    if let Some(p) = result.probability {
                        outln!(
                            "  sample      p = {p:.2} (value is arbitrary; this is a liveness check)"
                        )?;
                    }
                }
                Err(error) => {
                    outln!("  reachable   no")?;
                    outln!("  error       {} ({})", error, error.code())?;
                    problems = true;
                }
            }
        }
        if models {
            if !pool.is_configured() {
                outln!()?;
                outln!("  model listing skipped: no provider is configured")?;
            } else {
                outln!()?;
                outln!("  model listing (GET /v1/models per configured system; no tokens)")?;
                let engine = aftman_jev::SystemOneEngine::new(
                    pool.clone(),
                    Arc::new(aftman_jev::ReqwestTransport::new()),
                    Arc::new(SystemClock),
                    None,
                );
                for listing in engine.list_models().await {
                    if !listing.configured {
                        outln!(
                            "    {}: NO CREDENTIAL (configured candidate(s): {})",
                            listing.system,
                            pool.candidates
                                .iter()
                                .filter(|c| c.system == listing.system)
                                .map(aftman_jev::ModelRef::label)
                                .collect::<Vec<_>>()
                                .join(", ")
                        )?;
                        problems = true;
                        continue;
                    }
                    match listing.result {
                        Ok(models) => {
                            outln!("    {}: {} model(s)", listing.system, models.len())?;
                            for candidate in pool
                                .candidates
                                .iter()
                                .filter(|c| c.system == listing.system)
                            {
                                let listed =
                                    models.iter().any(|model| model.name == candidate.model);
                                outln!(
                                    "      candidate {}: {}",
                                    candidate.label(),
                                    if listed {
                                        "listed"
                                    } else {
                                        "not in listing (alias?)"
                                    }
                                )?;
                            }
                            for model in models.iter().take(16) {
                                outln!("      {}", model.name)?;
                            }
                            if models.len() > 16 {
                                outln!("      … and {} more", models.len() - 16)?;
                            }
                        }
                        Err(error) => {
                            outln!(
                                "    {}: couldn't list models: {} ({})",
                                listing.system,
                                error,
                                error.code()
                            )?;
                            problems = true;
                        }
                    }
                }
            }
        }
    }
    ensemble_section(ctx, &mut problems)?;
    retries_section(ctx, &mut problems)?;
    outln!()?;
    outln!(
        "git         {} (not needed by aftman; repositories are read in-process)",
        if which("git") { "found" } else { "not found" }
    )?;

    if let Some(repo) = repo {
        repository_section(repo, &mut problems)?;
    }

    if probe_workers {
        outln!()?;
        outln!("worker probe (each installed CLI, one trivial turn; costs the agent's tokens)")?;
        probe_workers_live(&mut problems).await?;
        probe_pi_rpc(&data_dir, &mut problems).await?;
    }

    outln!()?;
    if problems {
        outln!("NOT READY: fix the items marked above before a live run.")?;
        return Ok(exit::CONFIG);
    }
    outln!("ready for a live run")?;
    Ok(exit::FINISHED)
}

/// The `[[workers.models]]` shortlist and whether each entry's agent is installed. The models
/// themselves are not asked for: only starting an agent would tell, and that spends tokens.
fn worker_models(ctx: &Ctx) -> Result<(), CliError> {
    // A `[workers]` table that does not load is reported once, under `retries`.
    let Ok(settings) = crate::factory::load_workers_from(ctx.inputs.config_file.as_deref()) else {
        return Ok(());
    };
    if settings.models.is_empty() {
        outln!("  auto       not configured (list models under [[workers.models]])")?;
        return Ok(());
    }
    outln!("  auto       chooses from, in order:")?;
    let environment = aftman_workers::worker_environment(&[]);
    for entry in &settings.models {
        outln!(
            "    {:<8} {}{}{}",
            entry.strength.as_str(),
            entry.model,
            entry
                .effort
                .as_ref()
                .map(|effort| format!(" (effort {effort})"))
                .unwrap_or_default(),
            if entry.installed(&environment) {
                ""
            } else {
                "  AGENT NOT INSTALLED"
            }
        )?;
    }
    Ok(())
}

/// What a retry does with the session of the worker it replaces, as a run would load it
/// (`docs/04-workers.md` §2.1).
fn retries_section(ctx: &Ctx, problems: &mut bool) -> Result<(), CliError> {
    outln!()?;
    outln!("retries")?;
    match crate::factory::load_workers_from(ctx.inputs.config_file.as_deref()) {
        Ok(settings) => {
            outln!(
                "  resume on retry {} ([workers] resume_on_retry; --resume-on-retry turns it on \
                 for one run)",
                if settings.resume_on_retry {
                    "on"
                } else {
                    "off"
                }
            )?;
            outln!(
                "                  continues claude (--resume) and agy (--conversation); pi and \
                 generic always start fresh"
            )?;
        }
        // Already named, once, under `ensemble` above: the file's error, not this table's.
        Err(crate::factory::FactoryError::Syntax { .. }) => {
            outln!(
                "  not read    the config file could not be parsed (the error is under ensemble)"
            )?;
            *problems = true;
        }
        Err(error) => {
            outln!("  INVALID     {error}")?;
            *problems = true;
        }
    }
    Ok(())
}

/// The `[ensemble]` table as a run would load it (`docs/06-ensemble.md` §12).
fn ensemble_section(ctx: &Ctx, problems: &mut bool) -> Result<(), CliError> {
    outln!()?;
    outln!("ensemble")?;
    if let Some(path) = &ctx.inputs.config_file {
        outln!(
            "  config file {} ({})",
            path.display(),
            if path.is_file() { "present" } else { "absent" }
        )?;
    }
    match crate::factory::load_ensemble_from(ctx.inputs.config_file.as_deref()) {
        Ok(s) => {
            outln!(
                "  enabled     {} (--ensemble turns it on for one run)",
                s.enabled
            )?;
            outln!("  margin      {}", s.uncertainty_margin)?;
            outln!(
                "  rungs       {}",
                s.rungs
                    .iter()
                    .map(|rung| aftman_core::ensemble::settings::rung_name(*rung))
                    .collect::<Vec<_>>()
                    .join(", ")
            )?;
            outln!(
                "  limits      {} refreshes per check, {} opinions per run, {}s per opinion, \
                 cooldown {} cycles, a person after {} cycles",
                s.max_evidence_refreshes_per_check,
                s.max_opinions_per_run,
                s.opinion_timeout_seconds,
                s.per_check_cooldown_cycles,
                s.consecutive_contests_before_human
            )?;
            reframable_line(ctx, &s)?;
            unmatched_lines(ctx, &s, problems)?;
        }
        Err(error) => {
            outln!("  INVALID     {error}")?;
            *problems = true;
        }
    }
    Ok(())
}

/// Which checks the same-model reframe (R2) can be asked about, as a run would see them:
/// every thresholded check with a negation, from the bundled definitions and any overlay,
/// when `reframe_same_model` is a configured rung (`docs/06-ensemble.md` §4 R2). A
/// thresholded check without one is named, because R2 stands aside for it.
fn reframable_line(
    ctx: &Ctx,
    settings: &aftman_core::ensemble::EnsembleSettings,
) -> Result<(), CliError> {
    let set = match load_definitions_from(ctx.inputs.responsibilities_dir.as_deref()) {
        Ok(set) => set,
        Err(error) => {
            outln!("  reframable  unknown: the definitions do not load ({error})")?;
            return Ok(());
        }
    };
    if !settings.has(aftman_core::assessment::Rung::ReframeSameModel) {
        outln!("  reframable  none (reframe_same_model is not a configured rung)")?;
        return Ok(());
    }
    let checks: Vec<aftman_core::responsibility::Check> = set
        .enabled()
        .flat_map(|(id, definition)| definition.checks(id))
        .collect();
    let thresholded = checks.iter().filter(|c| c.threshold.is_some()).count();
    let reframable = aftman_core::ensemble::reframable_checks(settings, &checks);
    outln!(
        "  reframable  {} of {thresholded} thresholded checks (R2)",
        reframable.len()
    )?;
    for check in checks
        .iter()
        .filter(|c| c.threshold.is_some() && !reframable.contains(&c.key))
    {
        outln!("              {} has no negation", check.key)?;
    }
    Ok(())
}

/// Command evidence a check selects that no configured provider produces, and providers no
/// check can be shown
/// (`docs/05-responsibilities.md` §3). With the ensemble on a run is refused for it at
/// start, so it is a problem here; off, a note.
fn unmatched_lines(
    ctx: &Ctx,
    settings: &aftman_core::ensemble::EnsembleSettings,
    problems: &mut bool,
) -> Result<(), CliError> {
    let (Ok(set), Ok(evidence)) = (
        load_definitions_from(ctx.inputs.responsibilities_dir.as_deref()),
        crate::factory::load_evidence_from(ctx.inputs.evidence_config.as_deref()),
    ) else {
        return Ok(());
    };
    let checks: Vec<aftman_core::responsibility::Check> = set
        .enabled()
        .flat_map(|(id, definition)| definition.checks(id))
        .collect();
    for (key, entry) in aftman_core::ensemble::unmatched_command_selections(&checks, &evidence) {
        if settings.enabled {
            *problems = true;
            outln!(
                "  INVALID     {key} selects {entry}, which no provider produces; a run is \
                 refused"
            )?;
        } else {
            outln!(
                "  note        {key} selects {entry}, which no provider produces (refused at \
                 run start with the ensemble on)"
            )?;
        }
    }
    // The other way round: a configured provider no check can ever be shown — none selects
    // it, and it is not a `before_finish` provider, which the `Finish` checks see on their
    // own. It runs for nothing the model reads but its test summary. A note, never a problem.
    for id in aftman_core::responsibility::unseen_providers(checks, &evidence) {
        outln!(
            "  note        provider {id} is selected by no check, so the model is never \
             shown its output"
        )?;
    }
    Ok(())
}

/// What a one-turn probe concluded.
#[derive(Debug, PartialEq, Eq)]
enum ProbeVerdict {
    /// The stream parsed and carried something.
    Working,
    /// The stream parsed and the backend said, in it, that the turn failed
    /// (`StreamActivity::terminal_error`). Installed, and not working, with the backend's own
    /// reason — which an `Empty` verdict used to hide.
    Failed,
    /// The stream parsed but carried no prose, no tool calls and no tokens. Installed, and not
    /// working — the case that let a broken `pi` model read as "stream parsed".
    Empty,
    /// The CLI produced lines this client cannot read.
    Drift,
    /// Nothing on stdout at all: the CLI refused the turn.
    Silent,
}

/// Classify one probe turn.
///
/// Separate from the printing so it can be tested without a real agent binary.
fn probe_verdict(activity: &aftman_core::activity::StreamActivity) -> ProbeVerdict {
    if activity.lines == 0 {
        // Not format drift: the CLI produced nothing to decode, so it probably refused the
        // turn (no login, no quota).
        return ProbeVerdict::Silent;
    }
    if !activity.looks_structured() {
        return ProbeVerdict::Drift;
    }
    // Before `Empty`: a failed turn usually also said nothing, and the reason is the useful
    // part. And before `Working`: a turn that spoke and then failed (agy's print timeout
    // returns a partial response) did not work.
    if activity.terminal_error.is_some() {
        return ProbeVerdict::Failed;
    }
    if activity.produced_nothing() {
        return ProbeVerdict::Empty;
    }
    ProbeVerdict::Working
}

/// How long one probe turn may take. A coding agent starting cold is slow; a probe that
/// hangs is not worth waiting for.
const PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(180);

/// The most of a CLI's own output to keep when running `--version` / `--help`.
const PROBE_CAPTURE_CAP: usize = 64 * 1024;

/// Run a CLI read-only and return what it printed.
///
/// The environment comes from `worker_environment`: this spawns a subprocess like any other
/// (hard rule 3), and diagnostics have no reason to follow a second policy.
fn capture(binary: &str, args: &[&str]) -> Option<String> {
    let output = std::process::Command::new(binary)
        .args(args)
        .env_clear()
        .envs(aftman_workers::worker_environment(&[]))
        .stdin(std::process::Stdio::null())
        .output()
        .ok()?;
    let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
    text.push_str(&String::from_utf8_lossy(&output.stderr));
    text.truncate(PROBE_CAPTURE_CAP);
    Some(text)
}

/// Whether a `--help` text documents a flag.
///
/// A token comparison, not a substring one: `--mode-list` or a sentence containing `--model`
/// must not count as the flag being there. Lenient about punctuation, because every CLI
/// formats its help differently.
fn help_mentions(help: &str, flag: &str) -> bool {
    help.split(|c: char| c.is_whitespace() || matches!(c, ',' | '(' | ')' | '[' | ']' | '|'))
        .any(|token| {
            token == flag
                // `--model` listed as bare, or with a trailing `=`.
                || token.strip_suffix('=') == Some(flag)
                // `--print=<PROMPT>`, which is how most help formats attach a value.
                || token
                    .strip_prefix(flag)
                    .is_some_and(|rest| rest.starts_with('='))
        })
}

/// One agent CLI: present, which version, and whether it still accepts every flag aftman
/// passes.
///
/// The flag list comes from the argv the backend itself builds, for every kind of turn
/// (`aftman_workers::backends::preflight_flags`), so it cannot drift from what a run would pass —
/// which is exactly the failure this is here to catch.
fn worker_line(kind: WorkerKind, problems: &mut bool) -> Result<(), CliError> {
    let name = kind.as_str();
    let Some(spec) = aftman_workers::backends::preflight_spec(kind, "preflight") else {
        return Ok(());
    };
    let spec = match spec {
        Ok(spec) => spec,
        Err(error) => {
            outln!("  {name:<10} not usable: {error}")?;
            *problems = true;
            return Ok(());
        }
    };
    if !which(&spec.program) {
        outln!("  {name:<10} not installed")?;
        return Ok(());
    }
    // The same reading the `--steer` gate compares against (`crate::verified`).
    let version = crate::verified::resolve(&spec.program, &aftman_workers::worker_environment(&[]))
        .and_then(|program| crate::verified::installed_version(&program, &[]))
        .unwrap_or_else(|| "version unknown".to_owned());
    let help = capture(&spec.program, &["--help"]).unwrap_or_default();
    // Every kind of turn's flags, so one only a verifier passes is checked too.
    let flags = match aftman_workers::backends::preflight_flags(kind, "preflight") {
        Some(Ok(flags)) => flags,
        _ => aftman_workers::backends::spec_flags(&spec.args),
    };
    let missing: Vec<&str> = flags
        .iter()
        .filter(|flag| !help_mentions(&help, flag))
        .map(String::as_str)
        .collect();
    outln!("  {name:<10} {version}")?;
    if missing.is_empty() {
        outln!(
            "             all {} flag(s) aftman passes are still in --help",
            flags.len()
        )?;
    } else {
        outln!(
            "             DRIFT: --help does not mention {}. A run will probably fail; \
             re-record the backend's output and update backends.rs.",
            missing.join(", ")
        )?;
        *problems = true;
    }
    Ok(())
}

/// Whether the path is somewhere aftman can observe: a git repository with a working tree.
///
/// Not pedantry. `Invariant::UnobservedRepository` refuses to finish a run whose repository
/// cannot be read, so a job pointed at a plain directory can never complete. Saying so here
/// costs nothing and saves the run.
fn repository_section(repo: &Path, problems: &mut bool) -> Result<(), CliError> {
    outln!()?;
    outln!("repository  {}", repo.display())?;
    if !repo.is_dir() {
        outln!("  NOT a directory")?;
        *problems = true;
        return Ok(());
    }
    let worktree = repo.join(".git").exists();
    let bare = repo.join("HEAD").exists() && repo.join("objects").is_dir();
    if bare && !worktree {
        outln!("  bare repository: there is no working tree to observe")?;
        outln!("  point aftman at a checkout instead")?;
        *problems = true;
        return Ok(());
    }
    if !worktree {
        outln!("  NOT a git repository")?;
        outln!("  aftman reads a working tree through git; with no repository here there is")?;
        outln!("  no diff evidence, and a run will not finish what it cannot observe")?;
        *problems = true;
        return Ok(());
    }
    outln!("  git repository")?;
    Ok(())
}

/// Run each installed agent CLI once on a trivial mission and decode what it printed.
///
/// The check that fixtures cannot make: whether the CLI, as installed right now, produces
/// the stream the decoder expects. Costs the agent's tokens and takes as long as the CLI
/// does, so it is opt-in.
async fn probe_workers_live(problems: &mut bool) -> Result<(), CliError> {
    for kind in [WorkerKind::Pi, WorkerKind::Agy, WorkerKind::Claude] {
        let name = kind.as_str();
        let Some(spec) = aftman_workers::backends::probe_spec(kind, "Reply with exactly: ok")
        else {
            continue;
        };
        let spec = match spec {
            Ok(spec) => spec,
            Err(error) => {
                outln!("  {name:<10} not usable: {error}")?;
                *problems = true;
                continue;
            }
        };
        if !which(&spec.program) {
            outln!("  {name:<10} skipped (not installed)")?;
            continue;
        }
        let dir =
            std::env::temp_dir().join(format!("aftman-probe-{}-{}", name, std::process::id()));
        if let Err(error) = std::fs::create_dir_all(&dir) {
            outln!("             cannot create the probe directory: {error}")?;
            *problems = true;
            continue;
        }
        outln!("  {name:<10} running one turn...")?;
        let started = std::time::Instant::now();
        let run = tokio::time::timeout(
            PROBE_TIMEOUT,
            tokio::process::Command::new(&spec.program)
                .args(&spec.args)
                .current_dir(&dir)
                .env_clear()
                .envs(aftman_workers::worker_environment(&[]))
                .stdin(std::process::Stdio::null())
                .kill_on_drop(true)
                .output(),
        )
        .await;
        let _ = std::fs::remove_dir_all(&dir);
        match run {
            Ok(Ok(output)) => {
                let code = output.status.code().unwrap_or(-1);
                let text = String::from_utf8_lossy(&output.stdout);
                let (_, activity) = aftman_workers::decode_all(kind, &text);
                outln!("             exit {code} in {:?}", started.elapsed())?;
                match probe_verdict(&activity) {
                    ProbeVerdict::Silent => {
                        outln!(
                            "             no stream on stdout; the CLI produced nothing to decode"
                        )?;
                        let why = stderr_excerpt(&String::from_utf8_lossy(&output.stderr));
                        if !why.is_empty() {
                            outln!("             stderr: {why}")?;
                        }
                        *problems = true;
                    }
                    ProbeVerdict::Drift => {
                        outln!(
                            "             DRIFT: {} line(s), {} unparsed — the stream is not the \
                             format aftman decodes",
                            activity.lines,
                            activity.unparsed_lines
                        )?;
                        let why = stderr_excerpt(&String::from_utf8_lossy(&output.stderr));
                        if !why.is_empty() {
                            outln!("             stderr: {why}")?;
                        }
                        *problems = true;
                    }
                    ProbeVerdict::Failed => {
                        outln!("             {}", activity.summary())?;
                        outln!(
                            "             FAILED: the stream parsed, and the CLI reported that the \
                             turn failed: {}. The CLI is installed and not working — check its \
                             model, login and quota.",
                            activity.terminal_error.as_deref().unwrap_or_default()
                        )?;
                        let why = stderr_excerpt(&String::from_utf8_lossy(&output.stderr));
                        if !why.is_empty() {
                            outln!("             stderr: {why}")?;
                        }
                        *problems = true;
                    }
                    ProbeVerdict::Empty => {
                        outln!("             {}", activity.summary())?;
                        outln!(
                            "             EMPTY: the stream parsed, but it carried no prose, no \
                             tool calls and no tokens. The CLI is installed and not working — \
                             check its model and login before blaming the backend."
                        )?;
                        let why = stderr_excerpt(&String::from_utf8_lossy(&output.stderr));
                        if !why.is_empty() {
                            outln!("             stderr: {why}")?;
                        }
                        *problems = true;
                    }
                    ProbeVerdict::Working => {
                        outln!("             {}", activity.summary())?;
                        outln!(
                            "             stream parsed: the installed CLI still speaks the \
                             format aftman decodes"
                        )?;
                    }
                }
            }
            Ok(Err(error)) => {
                outln!("             could not run: {error}")?;
                *problems = true;
            }
            Err(_) => {
                outln!("             timed out after {}s", PROBE_TIMEOUT.as_secs())?;
                *problems = true;
            }
        }
    }
    Ok(())
}

/// How long an RPC session may take to exit once its input has closed: exactly what a run
/// allows it. A longer wait here would verify a pi that every run then kills.
const RPC_CLOSE_GRACE: std::time::Duration = aftman_workers::subprocess::DEFAULT_CLOSE_GRACE;

/// What one `pi --mode rpc` turn did.
#[derive(Debug, Default)]
struct RpcTurn {
    activity: aftman_core::activity::StreamActivity,
    /// Why the stream said the session's work was over, if it did.
    end: Option<aftman_workers::SessionEnd>,
    /// The process exited within the close grace of its input closing.
    exited_on_close: bool,
    code: Option<i32>,
    stderr: String,
}

/// What the RPC probe concluded, separate from the printing so it can be tested.
#[derive(Debug, PartialEq, Eq)]
enum RpcConclusion {
    /// Decoded, settled, and exited 0 when its input closed: `--steer` may use it.
    Verified,
    Refused(String),
    NotWorking(ProbeVerdict),
    /// Worked, but never said `agent_settled`: a run could not tell when it was done.
    NeverSettled,
    /// Settled with `aborted: true`: the turn did not complete.
    Aborted,
    /// Settled, but kept running after its input closed: its orderly shutdown is broken, and a
    /// run would end only by killing it after the close grace.
    DidNotExit,
    /// Settled and exited, but not with 0: every run would be recorded `Failed`.
    ExitedWith(Option<i32>),
}

fn rpc_conclusion(turn: &RpcTurn) -> RpcConclusion {
    if let Some(aftman_workers::SessionEnd::Refused(why)) = &turn.end {
        return RpcConclusion::Refused(why.clone());
    }
    match probe_verdict(&turn.activity) {
        ProbeVerdict::Working => {}
        other => return RpcConclusion::NotWorking(other),
    }
    if turn.end != Some(aftman_workers::SessionEnd::Settled) {
        return RpcConclusion::NeverSettled;
    }
    if turn.activity.aborted == Some(true) {
        return RpcConclusion::Aborted;
    }
    if !turn.exited_on_close {
        return RpcConclusion::DidNotExit;
    }
    if turn.code != Some(0) {
        return RpcConclusion::ExitedWith(turn.code);
    }
    RpcConclusion::Verified
}

/// Read a pipe to its end, keeping at most `cap` bytes. The rest is read and dropped, so a
/// chatty child never blocks on a full pipe.
async fn read_capped(mut pipe: impl tokio::io::AsyncRead + Unpin, cap: usize) -> String {
    use tokio::io::AsyncReadExt as _;
    let mut kept = Vec::new();
    let mut chunk = vec![0u8; 8192];
    while let Ok(read) = pipe.read(&mut chunk).await {
        if read == 0 {
            break;
        }
        let room = cap.saturating_sub(kept.len());
        kept.extend_from_slice(&chunk[..read.min(room)]);
    }
    String::from_utf8_lossy(&kept).into_owned()
}

/// Drive one RPC turn: send the prompt, read until the session's work is over (the agent
/// settles, or pi refuses the prompt) or the stream ends, close the input, and see whether
/// and how the session exits.
///
/// The end of the work is read by the same [`aftman_workers::StreamDecoder`] a supervised run
/// uses, so the probe verifies the rule a run relies on, not a copy of it.
async fn rpc_turn(
    program: &Path,
    args: &[String],
    dir: &Path,
    mission: &str,
    close_grace: std::time::Duration,
) -> std::io::Result<RpcTurn> {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let mut child = tokio::process::Command::new(program)
        .args(args)
        .current_dir(dir)
        .env_clear()
        .envs(aftman_workers::worker_environment(&[]))
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let missing = || std::io::Error::other("the child's pipes were not set up");
    let mut stdin = child.stdin.take().ok_or_else(missing)?;
    let mut stdout = child.stdout.take().ok_or_else(missing)?;
    let stderr = child.stderr.take().ok_or_else(missing)?;
    let stderr = tokio::spawn(read_capped(stderr, PROBE_CAPTURE_CAP));

    let prompt = aftman_workers::SteerProtocol::PiRpc
        .initial_prompt(mission)
        .ok_or_else(|| std::io::Error::other("pi rpc takes its prompt on stdin"))?;
    stdin.write_all(format!("{prompt}\n").as_bytes()).await?;
    stdin.flush().await?;

    let mut turn = RpcTurn::default();
    let mut decoder = aftman_workers::StreamDecoder::new(WorkerKind::Pi);
    let mut chunk = vec![0u8; 8192];
    loop {
        let read = stdout.read(&mut chunk).await?;
        if read == 0 {
            break;
        }
        decoder.push(&String::from_utf8_lossy(&chunk[..read]), &mut |_| {});
        if decoder.session_end().is_some() {
            break;
        }
    }
    turn.end = decoder.session_end().cloned();
    turn.activity = decoder.finish(&mut |_| {});
    // Keep reading what the session says while it shuts down, so it cannot block on a
    // full pipe while we wait for it.
    let drain = tokio::spawn(async move {
        let _ = tokio::io::copy(&mut stdout, &mut tokio::io::sink()).await;
    });
    // pi's documented orderly shutdown: close the input.
    drop(stdin);
    match tokio::time::timeout(close_grace, child.wait()).await {
        Ok(Ok(status)) => {
            turn.exited_on_close = true;
            turn.code = status.code();
        }
        _ => {
            let _ = child.kill().await;
        }
    }
    drain.abort();
    turn.stderr = stderr.await.unwrap_or_default();
    Ok(turn)
}

/// Run one `pi --mode rpc` turn; if it decodes, settles and exits cleanly when its input
/// closes, record that `--steer` may use this pi (`crate::verified`).
///
/// The `pi` probed is the one this shell's worker environment finds, which is the one a run
/// started from this shell would execute; its absolute path is what is recorded.
/// `pi --mode rpc` is the one launch shape a recording cannot vouch for on its own — a session
/// depends on the installed pi settling and exiting when its input closes — so this probe is
/// what unlocks it, and it says so whichever way it goes.
async fn probe_pi_rpc(data_dir: &Path, problems: &mut bool) -> Result<(), CliError> {
    let spec = aftman_workers::backends::rpc_probe_spec();
    let name = "pi rpc";
    let Some(program) =
        crate::verified::resolve(&spec.program, &aftman_workers::worker_environment(&[]))
    else {
        outln!("  {name:<10} skipped (not installed)")?;
        return Ok(());
    };
    let Some(version) = crate::verified::installed_version(&program, &[]) else {
        outln!(
            "  {name:<10} skipped: `pi --version` could not be read, so nothing can be recorded"
        )?;
        *problems = true;
        return Ok(());
    };
    let dir = std::env::temp_dir().join(format!("aftman-probe-pi-rpc-{}", std::process::id()));
    if let Err(error) = std::fs::create_dir_all(&dir) {
        outln!("             cannot create the probe directory: {error}")?;
        *problems = true;
        return Ok(());
    }
    outln!("  {name:<10} running one turn (this is what unlocks --steer)...")?;
    outln!("             {} ({version})", program.display())?;
    let started = std::time::Instant::now();
    let session = tokio::time::timeout(
        PROBE_TIMEOUT,
        rpc_turn(
            &program,
            &spec.args,
            &dir,
            "Reply with exactly: ok",
            RPC_CLOSE_GRACE,
        ),
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    let locked = "--steer stays locked for this pi";
    let turn = match session {
        Ok(Ok(turn)) => turn,
        Ok(Err(error)) => {
            outln!("             could not run: {error}; {locked}")?;
            *problems = true;
            return Ok(());
        }
        Err(_) => {
            outln!(
                "             timed out after {}s without agent_settled; {locked}",
                PROBE_TIMEOUT.as_secs()
            )?;
            *problems = true;
            return Ok(());
        }
    };
    match turn.code {
        Some(code) => outln!("             exit {code} in {:?}", started.elapsed())?,
        None => outln!("             no exit in {:?}", started.elapsed())?,
    }
    let conclusion = rpc_conclusion(&turn);
    let verified = conclusion == RpcConclusion::Verified;
    if !verified {
        *problems = true;
    }
    match conclusion {
        RpcConclusion::Verified => {
            outln!("             {}", turn.activity.summary())?;
            match crate::verified::record(
                data_dir,
                crate::verified::Shape::PiRpc,
                &program,
                &version,
            ) {
                Ok(()) => outln!(
                    "             verified: the session decoded, settled, and exited 0 when its \
                     input closed. --steer is unlocked for this pi"
                )?,
                Err(error) => {
                    outln!("             verified, but the record could not be written: {error}")?;
                    *problems = true;
                }
            }
        }
        RpcConclusion::Refused(why) => {
            outln!("             pi did not start a run: {why}; {locked}")?;
        }
        RpcConclusion::NotWorking(verdict) => {
            outln!(
                "             {}: {} line(s), {} unparsed, {}; {locked}",
                match verdict {
                    ProbeVerdict::Silent => "no stream on stdout",
                    ProbeVerdict::Drift => "DRIFT",
                    ProbeVerdict::Failed => "FAILED",
                    ProbeVerdict::Empty => "EMPTY",
                    ProbeVerdict::Working => "working",
                },
                turn.activity.lines,
                turn.activity.unparsed_lines,
                turn.activity.summary()
            )?;
            if let Some(reason) = &turn.activity.terminal_error {
                outln!("             pi's own reason: {reason}")?;
            }
        }
        RpcConclusion::NeverSettled => {
            outln!(
                "             the stream ended without agent_settled, so a run could not tell \
                 when the session's work was done; {locked}"
            )?;
        }
        RpcConclusion::Aborted => {
            outln!("             the turn settled as aborted; {locked}")?;
        }
        RpcConclusion::DidNotExit => {
            outln!("             {}", did_not_exit_reason(locked))?;
        }
        RpcConclusion::ExitedWith(code) => {
            outln!(
                "             settled, but exited {} when its input closed, so every run would \
                 be recorded as failed; {locked}",
                code.map_or_else(|| "on a signal".to_owned(), |code| code.to_string())
            )?;
        }
    }
    if !verified {
        let why = stderr_excerpt(&turn.stderr);
        if !why.is_empty() {
            outln!("             stderr: {why}")?;
        }
    }
    Ok(())
}

/// Why a session that settled but did not exit when its input closed is not verified.
///
/// A run does end such a session — it kills the group after the close grace and records the
/// worker completed (`docs/04-workers.md` §3.2) — so the reason is not that a run would hang;
/// it is that this pi's orderly shutdown is broken, and every `--steer` run would end by a kill.
fn did_not_exit_reason(locked: &str) -> String {
    format!(
        "settled, but still running {}s after its input closed: pi's orderly shutdown did not \
         work, and every run would have its process group ended at that point instead of \
         exiting; {locked}",
        RPC_CLOSE_GRACE.as_secs()
    )
}

/// Up to three non-empty lines of a CLI's stderr, bounded, for a one-line explanation.
///
/// Three rather than one because the useful line is often not the first — a banner or a
/// warning usually comes before the actual error — and the whole of a stack trace never is.
fn stderr_excerpt(text: &str) -> String {
    let lines: Vec<String> = text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .take(3)
        .map(|line| line.chars().take(160).collect())
        .collect();
    lines.join(" | ")
}

/// Is the daemon reachable, and where does it live? Never starts one. Prints the
/// daemon's own view (its state directory, its provider) next to this shell's, and
/// flags any disagreement.
async fn daemon_section(ctx: &Ctx, data_dir: &Path) -> Result<(), CliError> {
    outln!("daemon")?;
    let paths = match ctx.paths() {
        Ok(paths) => paths,
        Err(error) => {
            outln!("  location    cannot be determined: {error}")?;
            return Ok(());
        }
    };
    outln!("  socket      {}", paths.socket.display())?;
    outln!("  socket mode {}", describe_mode(&paths.socket))?;
    outln!(
        "  directory   {} ({})",
        paths.dir().display(),
        describe_mode(paths.dir())
    )?;
    outln!("  pid file    {}", paths.pid_file.display())?;
    match autostart::connect_existing(&paths, ctx.client).await {
        Ok(mut client) => match client.status().await {
            Ok(status) => {
                outln!(
                    "  reachable   yes (pid {}, version {}, up {}s, {} run(s) live of {})",
                    status.pid,
                    status.version,
                    status.uptime_secs,
                    status.runs_active,
                    status.runs_total
                )?;
                if let Some(theirs) = &status.state_dir {
                    outln!("  its state   {}", theirs.display())?;
                    if ctx.check_daemon(&paths, &status).is_err() {
                        outln!(
                            "  NOTE: that is not this command's state directory ({}); \
                             commands that use the daemon will refuse to run",
                            data_dir.display()
                        )?;
                    }
                }
                if status.version != env!("CARGO_PKG_VERSION") {
                    outln!(
                        "  NOTE: the daemon is aftman {}, this is {}; `aftman stop` restarts it",
                        status.version,
                        env!("CARGO_PKG_VERSION")
                    )?;
                }
                for line in provider_comparison(ctx, &status) {
                    outln!("{line}")?;
                }
            }
            Err(error) => outln!("  reachable   connected, but status failed: {error}")?,
        },
        Err(error) if error.is_not_running() => match aftman_daemon::probe(&paths).await {
            aftman_daemon::DaemonPresence::Busy { pid } => outln!(
                "  reachable   no (pid {pid} holds the lock but does not answer: it is \
                     starting up or shutting down)"
            )?,
            _ => outln!("  reachable   no (not running; it starts on demand)")?,
        },
        Err(error) => outln!("  reachable   no ({error})")?,
    }
    if let Some(pid) = aftman_daemon::probe_state_dir(data_dir).await {
        outln!("  state lock  held by pid {pid}")?;
    }
    web_section();
    Ok(())
}

/// The `web` section of `doctor`.
///
/// It reports the posture this shell *would* serve, not the daemon's: a bind or a token that
/// only exists in the daemon's environment is exactly the disagreement `doctor` is for, and
/// the daemon's own view is already in `daemon.status` (`web.bind`, `web.auth`).
fn web_section() {
    let env = |key: &str| std::env::var(key).ok();
    let config_home = std::env::var_os("XDG_CONFIG_HOME")
        .map(std::path::PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME").map(|home| std::path::PathBuf::from(home).join(".config"))
        });
    outln!().ok();
    outln!("web").ok();
    let config = match aftman_web::WebConfig::load(config_home.as_deref(), &env) {
        Ok(config) => config,
        // Already named, once, under `ensemble`: the file's error, not this table's.
        Err(aftman_web::WebConfigError::Syntax { .. }) => {
            outln!(
                "  not read    the config file could not be parsed (the error is under ensemble)"
            )
            .ok();
            return;
        }
        Err(error) => {
            outln!("  configuration refused: {error}").ok();
            return;
        }
    };
    if !config.enabled() {
        outln!("  enabled     no (set [web] enabled = true, or serve --bind)").ok();
        return;
    }
    outln!("  enabled     yes").ok();
    outln!(
        "  bind        {}{}",
        config.bind(),
        if aftman_web::config::is_loopback(config.bind()) {
            " (loopback)"
        } else {
            " (not loopback: a token is required)"
        }
    )
    .ok();
    outln!("  auth        {}", config.auth().as_str()).ok();
    let roots: Vec<String> = config
        .allowed_repo_roots()
        .iter()
        .map(|root| root.display().to_string())
        .collect();
    outln!(
        "  repo roots  {}",
        if roots.is_empty() {
            "(none: POST /v1/runs will refuse every path)".to_owned()
        } else {
            roots.join(", ")
        }
    )
    .ok();
    outln!(
        "  token       {}",
        match (config.auth(), config.configured_token()) {
            (aftman_web::AuthMode::Token, Some(_)) => "configured",
            (aftman_web::AuthMode::Token, None) => "generated at startup, printed once",
            _ => "not used",
        }
    )
    .ok();
    let hosts = config.allowed_hosts();
    if !hosts.is_empty() {
        outln!("  hosts       {}", hosts.join(", ")).ok();
    }
}

fn describe_mode(path: &Path) -> String {
    match std::fs::metadata(path) {
        Ok(meta) => format!("{:04o}", meta.permissions().mode() & 0o7777),
        Err(_) => "absent".to_owned(),
    }
}

fn which(binary: &str) -> bool {
    std::env::var_os("PATH").is_some_and(|paths| {
        std::env::split_paths(&paths).any(|dir| {
            let candidate = dir.join(binary);
            candidate.is_file()
        })
    })
}

#[cfg(test)]
mod tests {
    use super::{
        ProbeVerdict, RpcConclusion, help_mentions, probe_verdict, rpc_conclusion, rpc_turn,
        stderr_excerpt,
    };
    use aftman_core::job::WorkerKind;
    use std::time::Duration;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    /// A stand-in for `pi --mode rpc`: `/bin/sh` running `body` after reading the prompt,
    /// which it echoes to stderr so a test can see it arrived. No real `pi` is involved.
    async fn fake_session(body: &str) -> Result<super::RpcTurn, Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let script = format!("read -r prompt; printf '%s\\n' \"$prompt\" >&2; {body}");
        let turn = tokio::time::timeout(
            Duration::from_secs(20),
            rpc_turn(
                std::path::Path::new("/bin/sh"),
                &["-c".to_owned(), script],
                dir.path(),
                "Reply with exactly: ok",
                Duration::from_secs(1),
            ),
        )
        .await??;
        Ok(turn)
    }

    const SETTLED_TURN: &str = r#"printf '%s\n' '{"type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}' '{"type":"agent_start"}' '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"ok"}}' '{"type":"agent_end"}' '{"type":"agent_settled","aborted":false}'; "#;

    #[tokio::test]
    async fn an_rpc_session_that_settles_and_exits_on_close_is_verified() -> TestResult {
        let turn = fake_session(&format!("{SETTLED_TURN} cat >/dev/null")).await?;
        assert_eq!(rpc_conclusion(&turn), RpcConclusion::Verified, "{turn:?}");
        assert!(turn.stderr.contains("\"type\":\"prompt\""), "{turn:?}");
        assert_eq!(turn.activity.assistant_text.trim(), "ok");
        Ok(())
    }

    #[tokio::test]
    async fn an_rpc_session_that_ignores_its_closed_input_is_not_verified() -> TestResult {
        // A run would close stdin at agent_settled and get no exit: it would have to kill it.
        let turn = fake_session(&format!("{SETTLED_TURN} exec sleep 30")).await?;
        assert_eq!(rpc_conclusion(&turn), RpcConclusion::DidNotExit, "{turn:?}");
        Ok(())
    }

    #[test]
    fn a_session_that_does_not_exit_is_explained_as_a_run_now_sees_it() {
        // Review finding F4. A run no longer waits forever for such a session: it ends the
        // group after the close grace and records the worker completed. The gate stays shut,
        // but its reason must say what a run would actually do.
        let reason = super::did_not_exit_reason("--steer stays locked");
        assert!(!reason.contains("would not end"), "{reason}");
        assert!(reason.contains("ended"), "{reason}");
        assert!(
            reason.contains(&format!(
                "{}s",
                aftman_workers::subprocess::DEFAULT_CLOSE_GRACE.as_secs()
            )),
            "{reason}"
        );
        assert!(reason.ends_with("--steer stays locked"), "{reason}");
    }

    #[test]
    fn the_probe_allows_a_session_no_longer_to_exit_than_a_run_does() {
        // Final review F3. The probe waited 15 s for the exit after the input closed, a run
        // 10 s, so a pi that exited 12 s after the close was verified by the probe and then
        // killed by every run. One value, the run's.
        let run = aftman_workers::subprocess::DEFAULT_CLOSE_GRACE;
        assert_eq!(super::RPC_CLOSE_GRACE, run);
        let reason = super::did_not_exit_reason("--steer stays locked");
        assert!(
            reason.contains(&format!("still running {}s after", run.as_secs())),
            "{reason}"
        );
    }

    #[tokio::test]
    async fn an_rpc_session_that_never_settles_is_not_verified() -> TestResult {
        let turn = fake_session(
            r#"printf '%s\n' '{"type":"agent_start"}' '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"ok"}}' '{"type":"agent_end"}'"#,
        )
        .await?;
        assert_eq!(
            rpc_conclusion(&turn),
            RpcConclusion::NeverSettled,
            "{turn:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_refused_prompt_ends_the_probe_at_once() -> TestResult {
        // No run follows a refused prompt, so waiting for agent_settled would wait out the
        // whole probe timeout.
        let turn = fake_session(
            r#"printf '%s\n' '{"type":"response","command":"prompt","success":false,"error":"Model not found: x"}'; cat >/dev/null"#,
        )
        .await?;
        assert_eq!(
            rpc_conclusion(&turn),
            RpcConclusion::Refused("Model not found: x".to_owned())
        );
        Ok(())
    }

    #[tokio::test]
    async fn an_rpc_session_that_exits_non_zero_on_close_is_not_verified() -> TestResult {
        // A run would record every worker on this pi as failed.
        let turn = fake_session(&format!("{SETTLED_TURN} cat >/dev/null; exit 3")).await?;
        assert_eq!(
            rpc_conclusion(&turn),
            RpcConclusion::ExitedWith(Some(3)),
            "{turn:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn an_rpc_turn_that_settles_aborted_is_not_verified() -> TestResult {
        let turn = fake_session(&format!(
            "{} cat >/dev/null",
            SETTLED_TURN.replace(r#""aborted":false"#, r#""aborted":true"#)
        ))
        .await?;
        assert_eq!(rpc_conclusion(&turn), RpcConclusion::Aborted, "{turn:?}");
        Ok(())
    }

    #[test]
    fn a_flag_is_matched_as_a_token_not_a_substring() {
        let help = "  -m, --model <MODEL>  the model\n  --mode-list  unrelated\n";
        assert!(help_mentions(help, "--model"), "listed with a value");
        assert!(help_mentions(help, "-m"), "short form");
        // `--mode` is a prefix of `--mode-list`; being a prefix is not being documented.
        assert!(
            !help_mentions(help, "--mode"),
            "a longer flag must not satisfy a shorter one"
        );
        assert!(!help_mentions(help, "--thinking"), "absent");
    }

    #[test]
    fn an_attached_value_still_matches_its_flag() {
        assert!(help_mentions("  --print=<PROMPT>  run once\n", "--print"));
        assert!(help_mentions("  --print=TEXT\n", "--print"));
        assert!(!help_mentions("  --printout\n", "--print"));
    }

    #[test]
    fn a_probe_that_parsed_but_said_nothing_is_not_a_pass() {
        // The case that hid a broken `pi` model: a well-formed stream with no prose, no tool
        // calls and no tokens read as "stream parsed" and passed.
        use aftman_core::activity::{StreamActivity, StreamUsage};
        let parsed_but_empty = StreamActivity {
            lines: 9,
            usage: Some(StreamUsage {
                input_tokens: Some(0),
                output_tokens: Some(0),
                cost_usd: None,
            }),
            ..StreamActivity::default()
        };
        assert_eq!(probe_verdict(&parsed_but_empty), ProbeVerdict::Empty);

        let working = StreamActivity {
            assistant_text: "ok".into(),
            lines: 9,
            ..StreamActivity::default()
        };
        assert_eq!(probe_verdict(&working), ProbeVerdict::Working);

        let silent = StreamActivity::default();
        assert_eq!(probe_verdict(&silent), ProbeVerdict::Silent);

        let drift = StreamActivity {
            lines: 10,
            unparsed_lines: 9,
            ..StreamActivity::default()
        };
        assert_eq!(probe_verdict(&drift), ProbeVerdict::Drift);
    }

    /// Recorded failures (`crates/aftman-workers/tests/fixtures/README.md`).
    const CLAUDE_FAILED: &str =
        include_str!("../../../aftman-workers/tests/fixtures/claude/failed-bad-model.jsonl");
    const AGY_FAILED: &str =
        include_str!("../../../aftman-workers/tests/fixtures/agy/failed-bad-model.jsonl");
    const AGY_TIMEOUT: &str =
        include_str!("../../../aftman-workers/tests/fixtures/agy/failed-print-timeout.jsonl");
    const PI_NO_KEY: &str =
        include_str!("../../../aftman-workers/tests/fixtures/pi/failed-no-api-key.jsonl");
    const PI_NO_KEY_STDERR: &str =
        include_str!("../../../aftman-workers/tests/fixtures/pi/failed-no-api-key.stderr");
    const PI_BAD_MODEL_STDERR: &str =
        include_str!("../../../aftman-workers/tests/fixtures/pi/failed-bad-model.stderr");

    #[test]
    fn a_probe_whose_backend_reported_a_failure_says_failed_with_its_reason() {
        // The t016 finding: the EMPTY verdict hid the backend's own reason. A recorded failed
        // run is now FAILED, and the reason is on the activity the verdict prints.
        for (kind, text, reason) in [
            (
                WorkerKind::Claude,
                CLAUDE_FAILED,
                "There's an issue with the selected model (no-such-model).",
            ),
            (WorkerKind::Agy, AGY_FAILED, "invalid model selection"),
            (WorkerKind::Agy, AGY_TIMEOUT, "print_timeout: print timeout"),
        ] {
            let (_, activity) = aftman_workers::decode_all(kind, text);
            assert_eq!(probe_verdict(&activity), ProbeVerdict::Failed, "{kind:?}");
            assert!(
                activity
                    .terminal_error
                    .as_deref()
                    .is_some_and(|e| e.starts_with(reason)),
                "{kind:?}: {activity:?}"
            );
        }
        // A turn that spoke and then failed did not work either.
        let spoke_then_failed = aftman_core::activity::StreamActivity {
            assistant_text: "partial".into(),
            terminal_error: Some("print_timeout: partial".into()),
            lines: 3,
            ..Default::default()
        };
        assert_eq!(probe_verdict(&spoke_then_failed), ProbeVerdict::Failed);
    }

    #[test]
    fn pi_s_recorded_failures_put_the_reason_on_stderr() {
        // pi 1.8.0 fails before its stream starts: no key leaves a lone session header (EMPTY),
        // a bad model leaves stdout empty (no stream). Either way the reason is on stderr,
        // after a warning line, so the excerpt must reach past the first line.
        let (_, activity) = aftman_workers::decode_all(WorkerKind::Pi, PI_NO_KEY);
        assert_eq!(probe_verdict(&activity), ProbeVerdict::Empty);
        assert!(stderr_excerpt(PI_NO_KEY_STDERR).contains("No API key found for openai."));

        let (_, activity) = aftman_workers::decode_all(WorkerKind::Pi, "");
        assert_eq!(probe_verdict(&activity), ProbeVerdict::Silent);
        assert!(
            stderr_excerpt(PI_BAD_MODEL_STDERR)
                .contains("Error: Model \"nonexistent/nomodel\" not found.")
        );
    }

    #[test]
    fn the_stderr_excerpt_skips_blanks_and_takes_a_few_lines() {
        assert_eq!(
            stderr_excerpt("\n\n   boom: something went wrong   \nmore\nand more\n"),
            "boom: something went wrong | more | and more"
        );
        // Bounded per line, and it stops at three.
        let noisy: String = (0..10)
            .map(|i| format!("{}{}\n", i, "x".repeat(400)))
            .collect();
        let excerpt = stderr_excerpt(&noisy);
        assert_eq!(excerpt.split(" | ").count(), 3);
        assert!(excerpt.split(" | ").all(|line| line.chars().count() <= 160));
        assert_eq!(stderr_excerpt("   \n\n"), "");
    }
}
