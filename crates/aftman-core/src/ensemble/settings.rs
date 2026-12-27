//! The `[ensemble]` settings and the per-run counters the resolver keeps.
//!
//! Loading these from a file or flags is the daemon's job; the type, its defaults and
//! its validation live here so that every loader refuses the same things.
//! See `docs/06-ensemble.md` §7 and §12.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::assessment::{DEFAULT_UNCERTAINTY_MARGIN, HumanDecision, Rung, Side};
use crate::ids::{AssessmentSeq, CheckKey};

/// Default for [`EnsembleSettings::confidence_floor`].
pub const DEFAULT_CONFIDENCE_FLOOR: f32 = 0.60;
/// Default for [`EnsembleSettings::framing_tolerance`].
pub const DEFAULT_FRAMING_TOLERANCE: f32 = 0.15;
/// Default for [`EnsembleSettings::max_opinions_per_run`].
pub const DEFAULT_MAX_OPINIONS_PER_RUN: u32 = 20;
/// Default for [`EnsembleSettings::max_evidence_refreshes_per_check`].
pub const DEFAULT_MAX_EVIDENCE_REFRESHES_PER_CHECK: u32 = 3;
/// Default for [`EnsembleSettings::opinion_timeout_seconds`].
pub const DEFAULT_OPINION_TIMEOUT_SECONDS: u64 = 120;
/// Default for [`EnsembleSettings::per_check_cooldown_cycles`].
pub const DEFAULT_PER_CHECK_COOLDOWN_CYCLES: u64 = 10;
/// Default for [`EnsembleSettings::consecutive_contests_before_human`].
pub const DEFAULT_CONSECUTIVE_CONTESTS_BEFORE_HUMAN: u32 = 2;

/// The `[ensemble]` table.
///
/// Off by default. With `enabled = false` a rule fires at exactly `p >= t`, as upstream
/// does, and nothing else in this module has any effect.
///
/// There is deliberately no key that lets an opinion enable a directive
/// (`docs/06-ensemble.md` §2.2): the correct value would be `false`, and a knob invites
/// someone to set it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct EnsembleSettings {
    pub enabled: bool,
    /// `|p - t| < margin` is in band, and held.
    pub uncertainty_margin: f32,
    /// A `Choice`/`Score` answer whose reported confidence is below this triggers
    /// `LowConfidence`.
    pub confidence_floor: f32,
    /// R2: `|p(X) - (1 - p(not X))| <= framing_tolerance` confirms; otherwise contests.
    pub framing_tolerance: f32,
    /// Opinion calls (R1/R2) per run. Evidence refreshes are not opinions and do not
    /// count against it.
    pub max_opinions_per_run: u32,
    /// R0 refreshes per check per run.
    pub max_evidence_refreshes_per_check: u32,
    /// How long one opinion may take. Enforced by the source that makes the call.
    pub opinion_timeout_seconds: u64,
    /// At most one opinion per check in this many assessment cycles.
    pub per_check_cooldown_cycles: u64,
    /// A check held or contested in this many consecutive prior cycles escalates
    /// instead of being asked about again.
    pub consecutive_contests_before_human: u32,
    /// The rungs this run may use, in ladder order.
    pub rungs: Vec<Rung>,
}

impl Default for EnsembleSettings {
    fn default() -> Self {
        Self {
            enabled: false,
            uncertainty_margin: DEFAULT_UNCERTAINTY_MARGIN,
            confidence_floor: DEFAULT_CONFIDENCE_FLOOR,
            framing_tolerance: DEFAULT_FRAMING_TOLERANCE,
            max_opinions_per_run: DEFAULT_MAX_OPINIONS_PER_RUN,
            max_evidence_refreshes_per_check: DEFAULT_MAX_EVIDENCE_REFRESHES_PER_CHECK,
            opinion_timeout_seconds: DEFAULT_OPINION_TIMEOUT_SECONDS,
            per_check_cooldown_cycles: DEFAULT_PER_CHECK_COOLDOWN_CYCLES,
            consecutive_contests_before_human: DEFAULT_CONSECUTIVE_CONTESTS_BEFORE_HUMAN,
            rungs: Self::available_rungs().to_vec(),
        }
    }
}

/// A configuration the resolver must not run with.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum EnsembleSettingsError {
    #[error(
        "ensemble.enabled = true with an empty `rungs` list is a configuration error, not a no-op"
    )]
    NoRungs,
    #[error("ensemble.rungs lists `{0}` more than once")]
    DuplicateRung(&'static str),
    #[error(
        "ensemble.rungs lists `{0}`, which is not available in this release \
         (the independent judge is ensemble stage S3)"
    )]
    UnavailableRung(&'static str),
    #[error("ensemble.{key} = {value} is outside {range}")]
    OutOfRange {
        key: &'static str,
        value: String,
        range: &'static str,
    },
}

impl EnsembleSettings {
    /// The rungs this release implements, in ladder order.
    ///
    /// `independent_judge` (R1) is absent on purpose: it is stage S3, and there is no
    /// code path for it. Listing it is refused by [`EnsembleSettings::validate`] rather
    /// than silently ignored, so a configuration never claims a protection it lacks.
    #[must_use]
    pub const fn available_rungs() -> &'static [Rung] {
        &[Rung::RefreshEvidence, Rung::ReframeSameModel, Rung::Human]
    }

    /// Whether a rung is enabled for this run.
    #[must_use]
    pub fn has(&self, rung: Rung) -> bool {
        self.rungs.contains(&rung)
    }

    /// Refuse a configuration the resolver cannot honour.
    ///
    /// Numeric bounds are checked whether or not the ensemble is enabled, so that turning
    /// it on later cannot reveal a typo that was accepted while it was off.
    pub fn validate(&self) -> Result<(), EnsembleSettingsError> {
        let unit = |key: &'static str, value: f32| {
            if value.is_finite() && (0.0..=1.0).contains(&value) {
                Ok(())
            } else {
                Err(EnsembleSettingsError::OutOfRange {
                    key,
                    value: value.to_string(),
                    range: "0..=1",
                })
            }
        };
        unit("uncertainty_margin", self.uncertainty_margin)?;
        unit("confidence_floor", self.confidence_floor)?;
        unit("framing_tolerance", self.framing_tolerance)?;
        if self.consecutive_contests_before_human == 0 {
            return Err(EnsembleSettingsError::OutOfRange {
                key: "consecutive_contests_before_human",
                value: "0".to_owned(),
                range: "1..",
            });
        }
        if self.opinion_timeout_seconds == 0 {
            return Err(EnsembleSettingsError::OutOfRange {
                key: "opinion_timeout_seconds",
                value: "0".to_owned(),
                range: "1..",
            });
        }
        for (index, rung) in self.rungs.iter().enumerate() {
            if !Self::available_rungs().contains(rung) {
                return Err(EnsembleSettingsError::UnavailableRung(rung_name(*rung)));
            }
            if self.rungs[..index].contains(rung) {
                return Err(EnsembleSettingsError::DuplicateRung(rung_name(*rung)));
            }
        }
        if self.enabled && self.rungs.is_empty() {
            return Err(EnsembleSettingsError::NoRungs);
        }
        Ok(())
    }
}

/// The shape of `config.toml` as the ensemble reads it.
///
/// `deny_unknown_fields`, so a misspelt table is an error rather than a silently ignored
/// line. `[web]` belongs to the web surface (`aftman_web::config`), which reads and
/// validates it; it is accepted here unread, as `[ensemble]` is accepted unread there.
/// `[workers]` belongs to the run factory's worker settings (`aftman_cli::factory`), and is
/// accepted here unread for the same reason.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigFile {
    #[serde(default)]
    ensemble: Option<EnsembleSettings>,
    #[serde(default)]
    #[allow(dead_code)]
    web: Option<toml::Value>,
    #[serde(default)]
    #[allow(dead_code)]
    workers: Option<toml::Value>,
    /// `[jev]` belongs to `aftman-jev`, which reads and validates it; accepted unread here.
    #[serde(default)]
    #[allow(dead_code)]
    jev: Option<toml::Value>,
}

/// Why the `[ensemble]` table could not be used.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum EnsembleConfigError {
    /// Not TOML, an unknown table or key, or a value of the wrong type. The message names
    /// the key.
    #[error("{0}")]
    Parse(String),
    /// Parsed, but refused by [`EnsembleSettings::validate`].
    #[error(transparent)]
    Invalid(#[from] EnsembleSettingsError),
}

impl EnsembleSettings {
    /// The `[ensemble]` table of a `config.toml`, validated. A file without the table
    /// yields the defaults (the ensemble off).
    ///
    /// # Errors
    ///
    /// [`EnsembleConfigError::Parse`] for a file that is not valid TOML, a table or key
    /// this release does not know (`[ensemble.judge]` included, until S3), or a value of
    /// the wrong type; [`EnsembleConfigError::Invalid`] for one [`EnsembleSettings::validate`]
    /// refuses.
    pub fn from_config_toml(source: &str) -> Result<Self, EnsembleConfigError> {
        let file: ConfigFile = toml::from_str(source)
            .map_err(|e| EnsembleConfigError::Parse(e.message().to_owned()))?;
        let settings = file.ensemble.unwrap_or_default();
        settings.validate()?;
        Ok(settings)
    }
}

/// The configuration spelling of a rung.
#[must_use]
pub const fn rung_name(rung: Rung) -> &'static str {
    match rung {
        Rung::RefreshEvidence => "refresh_evidence",
        Rung::ReframeSameModel => "reframe_same_model",
        Rung::IndependentJudge => "independent_judge",
        Rung::Human => "human",
    }
}

/// Per-run counters the resolver reads and returns updated.
///
/// Lives in [`crate::run::RunState`], not in [`crate::observation::Counters`]: the latter
/// is serialized into the model-facing observation, and how often the supervisor has
/// second-guessed the model is not something the model should be shown.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct EnsembleCounters {
    /// Opinion calls made so far this run, against `max_opinions_per_run` plus
    /// `opinion_topup`.
    pub opinions_used: u32,
    /// Keyed by check. A check appears once the ensemble has looked at it.
    pub checks: BTreeMap<CheckKey, CheckCounters>,
    /// How many cycles the ensemble has resolved this run (with it enabled), advanced once
    /// at the start of each resolution: the clock the cooldown is measured on. Cycle ids
    /// are assessment numbers, which a refresh's or a reframe's call advances too, so they
    /// are no measure of cycles.
    pub resolutions: u64,
    /// Opinions a person has authorised beyond `max_opinions_per_run`, by answering a
    /// spent-budget escalation with `Recheck` or `ClaimComplete`
    /// ([`EnsembleCounters::record_budget_answer`]). Cost, never an outcome: every opinion it
    /// pays for is still asked, and may still contest.
    pub opinion_topup: u32,
    /// Held `Stop` questions a person has answered `Accept` or `Guidance`, each by its key
    /// (`EnsembleOutcome::held_stop`: the refused `Stop`'s rule and the checks holding it).
    /// Only that answer silences that question: acceptance of a check's uncertainty, given
    /// to another question, does not leave a stuck worker running unasked.
    pub held_stops_accepted: std::collections::BTreeSet<String>,
}

impl EnsembleCounters {
    /// Remember a person's answer to a held-`Stop` question (`docs/06-ensemble.md` §6):
    /// `Accept` or `Guidance` lets the worker run on, and the same question — the same
    /// `Stop`'s rule, held by the same checks — is not asked again. Any other answer
    /// remembers nothing.
    pub fn record_held_stop_answer(&mut self, key: &str, decision: &HumanDecision) {
        if matches!(
            decision,
            HumanDecision::Accept | HumanDecision::Guidance { .. }
        ) {
            self.held_stops_accepted.insert(key.to_owned());
        }
    }

    /// The opinion budget for this run: `max_opinions_per_run`, plus what a person has
    /// authorised since.
    #[must_use]
    pub fn opinion_budget(&self, settings: &EnsembleSettings) -> u32 {
        settings
            .max_opinions_per_run
            .saturating_add(self.opinion_topup)
    }

    /// Apply a person's answer to a spent-budget escalation that would take `topup`
    /// opinions to check what it held (`EnsembleOutcome::opinion_topup`), and return how
    /// many were granted (`docs/06-ensemble.md` §4 R3, §6).
    ///
    /// A person may authorise **cost**, never an **outcome**: `Recheck` and
    /// `ClaimComplete` add `topup` to the budget, once for that escalation, so the next
    /// cycle can ask every check the held directive rests on afresh — and the directive
    /// still goes ahead only if each of those opinions confirms. `Accept`, `Guidance` and
    /// `Stop` grant nothing: the checks stay held, and a later cycle asks again.
    pub fn record_budget_answer(&mut self, topup: u32, decision: &HumanDecision) -> u32 {
        match decision {
            HumanDecision::Recheck | HumanDecision::ClaimComplete => {
                self.opinion_topup = self.opinion_topup.saturating_add(topup);
                topup
            }
            HumanDecision::Accept | HumanDecision::Guidance { .. } | HumanDecision::Stop => 0,
        }
    }

    /// Apply a person's answer to an escalation about checks whose command evidence the
    /// model was never shown and R0 could not re-measure (`EnsembleOutcome::refresh_topup`),
    /// and return the checks granted a refresh (`docs/06-ensemble.md` §6).
    ///
    /// `Recheck` and `ClaimComplete` authorise one more refresh of each, once for that
    /// escalation — cost, not an outcome: the refreshed value must clear the band on its own
    /// before anything acts on it. `Accept`, `Guidance` and `Stop` grant nothing; the checks
    /// stay held.
    pub fn record_refresh_answer(
        &mut self,
        checks: &[CheckKey],
        decision: &HumanDecision,
    ) -> Vec<CheckKey> {
        match decision {
            HumanDecision::Recheck | HumanDecision::ClaimComplete => {
                for key in checks {
                    let entry = self.checks.entry(key.clone()).or_default();
                    entry.refresh_topup = entry.refresh_topup.saturating_add(1);
                }
                checks.to_vec()
            }
            HumanDecision::Accept | HumanDecision::Guidance { .. } | HumanDecision::Stop => {
                Vec::new()
            }
        }
    }

    /// The counters for one check, or zeros.
    #[must_use]
    pub fn check(&self, key: &CheckKey) -> CheckCounters {
        self.checks.get(key).copied().unwrap_or_default()
    }

    /// Remember a person's answer to an ensemble escalation about `checks`
    /// (`docs/06-ensemble.md` §4 R3). Bookkeeping only: what each answer *means* is
    /// applied by the resolver on later cycles, and nothing here can permit a check.
    ///
    /// - `Accept` and `Guidance`: the check is held as `HumanDecided` whenever it is not
    ///   decisively measured, for the rest of the run, and is not escalated again for
    ///   that. A decisive value is untouched: a spent opinion budget or repeated contests
    ///   on it still escalate.
    /// - `Recheck` and `ClaimComplete`: the next resolved cycle runs R0 for the check,
    ///   within the refresh cap, and forgets any earlier acceptance. `ClaimComplete` is
    ///   recorded exactly like `Recheck`: it buys a measurement, never a conjunct.
    /// - `Stop`: nothing to remember; the run ends.
    pub fn record_human_decision(&mut self, checks: &[CheckKey], decision: &HumanDecision) {
        for key in checks {
            let entry = self.checks.entry(key.clone()).or_default();
            match decision {
                HumanDecision::Accept => {
                    entry.human = Some(HumanAcceptance::Accept);
                    entry.recheck = false;
                }
                HumanDecision::Guidance { .. } => {
                    entry.human = Some(HumanAcceptance::Guidance);
                    entry.recheck = false;
                }
                HumanDecision::Recheck | HumanDecision::ClaimComplete => {
                    entry.human = None;
                    entry.recheck = true;
                }
                HumanDecision::Stop => {}
            }
        }
    }
}

/// A person accepted a check's uncertainty (`Accept`, or `Guidance`, which is `Accept`
/// plus a steer). Kept for the rest of the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HumanAcceptance {
    Accept,
    Guidance,
}

impl HumanAcceptance {
    /// The decision recorded on the check's resolution. The guidance text itself is not
    /// repeated there: it went to the worker, and `ESCALATION_ANSWERED` records it once.
    #[must_use]
    pub fn decision(self) -> HumanDecision {
        match self {
            Self::Accept => HumanDecision::Accept,
            Self::Guidance => HumanDecision::Guidance {
                text: String::new(),
            },
        }
    }
}

/// Per-check counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct CheckCounters {
    /// R0 refreshes attempted for this check this run, successful or not.
    pub refreshes: u32,
    /// The most recent cycle an opinion was requested for this check.
    pub last_opinion: Option<OpinionMark>,
    /// Consecutive cycles, up to and including the last resolved one, in which this
    /// check's measurement was in band. What `RepeatContest` reads for an in-band value.
    /// Counts the measurement, not the hold, so an escalation does not feed it.
    pub consecutive_in_band: u32,
    /// Consecutive cycles in which an opinion contested this check's decisive value. What
    /// `RepeatContest` reads for a decisive value. Only a contest increments it; a cycle
    /// in which the check ends permitted, or in band, resets it; a cycle held for any
    /// other reason (a cooldown, the budget, an escalation) leaves it unchanged, so an
    /// escalation does not feed it either.
    pub consecutive_contests: u32,
    /// A person accepted this check's uncertainty. While its measurement is not decisive
    /// it is held as `HumanDecided` and not escalated again; it is never made permitted.
    /// It does nothing for a decisive value. Absent from older snapshots, which decode as
    /// no answer.
    #[serde(default)]
    pub human: Option<HumanAcceptance>,
    /// A person answered `Recheck` or `ClaimComplete`: the next resolved cycle runs R0
    /// for this check (the `HumanRecheck` trigger), within the refresh cap. Cleared by
    /// that cycle.
    #[serde(default)]
    pub recheck: bool,
    /// Refreshes a person has authorised beyond `max_evidence_refreshes_per_check`, by
    /// answering an escalation about command evidence the model was never shown with
    /// `Recheck` or `ClaimComplete` (`EnsembleCounters::record_refresh_answer`). It raises
    /// the cap, so it is spent by the next refresh attempt for the check, whichever path
    /// makes it. Cost, never an outcome — the refresh must still produce a decisive value on
    /// its own.
    #[serde(default)]
    pub refresh_topup: u32,
}

/// When an opinion was last bought for a check, and what it established.
///
/// The cooldown uses this to decide whether the earlier opinion **covers** one it would
/// otherwise buy: only a confirm does, only about the side Jev is on now, and nothing
/// covers an opinion an `Irreversible` trigger needs. An abstention covers nothing. A mark from a snapshot written before these fields existed decodes as
/// an abstention, which covers nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpinionMark {
    /// The cycle (assessment id) it was bought in, for the log.
    pub cycle: AssessmentSeq,
    /// The resolution it was bought in (`EnsembleCounters::resolutions` then): what the
    /// cooldown counts from. Zero in a snapshot written before it existed.
    #[serde(default)]
    pub resolution: u64,
    /// The cycle's combined verdict: `Contest` if any opinion contested, else `Abstain`
    /// if any abstained, else `Confirm`.
    #[serde(default)]
    pub verdict: MarkVerdict,
    /// Jev's side when the opinion was asked.
    #[serde(default)]
    pub side: Option<Side>,
    /// Whether it was asked under an `Irreversible` trigger.
    #[serde(default)]
    pub irreversible: bool,
}

impl OpinionMark {
    /// Whether this earlier opinion stands in for one about a value on `side`.
    ///
    /// **Never for an `Irreversible` trigger**: an irreversible action is guarded by an
    /// opinion about the value it acts on, bought in the cycle that acts. A confirm from an
    /// earlier cycle was about an earlier measurement — after a `before_finish` refresh,
    /// a different one. Otherwise only a confirm covers, and only about the same side.
    #[must_use]
    pub fn covers(&self, side: Option<Side>, irreversible: bool) -> bool {
        !irreversible
            && self.verdict == MarkVerdict::Confirm
            && self.side.is_some()
            && self.side == side
    }
}

/// The verdict kind a mark remembers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarkVerdict {
    Confirm,
    Contest,
    #[default]
    Abstain,
}

#[cfg(test)]
mod tests {
    use super::{EnsembleCounters, EnsembleSettings, EnsembleSettingsError};
    use crate::assessment::Rung;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    #[test]
    fn defaults_match_the_documented_table() {
        let s = EnsembleSettings::default();
        assert!(!s.enabled, "off by default");
        assert!((s.uncertainty_margin - 0.15).abs() < f32::EPSILON);
        assert!((s.confidence_floor - 0.60).abs() < f32::EPSILON);
        assert!((s.framing_tolerance - 0.15).abs() < f32::EPSILON);
        assert_eq!(s.max_opinions_per_run, 20);
        assert_eq!(s.max_evidence_refreshes_per_check, 3);
        assert_eq!(s.opinion_timeout_seconds, 120);
        assert_eq!(s.per_check_cooldown_cycles, 10);
        assert_eq!(s.consecutive_contests_before_human, 2);
        assert_eq!(
            s.rungs,
            vec![Rung::RefreshEvidence, Rung::ReframeSameModel, Rung::Human]
        );
        assert_eq!(s.validate(), Ok(()));
    }

    #[test]
    fn enabled_with_no_rungs_is_an_error_not_a_no_op() {
        let s = EnsembleSettings {
            enabled: true,
            rungs: Vec::new(),
            ..EnsembleSettings::default()
        };
        assert_eq!(s.validate(), Err(EnsembleSettingsError::NoRungs));
        // Disabled with no rungs is fine: nothing will run.
        let off = EnsembleSettings {
            enabled: false,
            rungs: Vec::new(),
            ..EnsembleSettings::default()
        };
        assert_eq!(off.validate(), Ok(()));
    }

    #[test]
    fn the_independent_judge_is_refused_until_it_exists() {
        let s = EnsembleSettings {
            enabled: true,
            rungs: vec![Rung::RefreshEvidence, Rung::IndependentJudge],
            ..EnsembleSettings::default()
        };
        assert_eq!(
            s.validate(),
            Err(EnsembleSettingsError::UnavailableRung("independent_judge"))
        );
    }

    #[test]
    fn a_duplicated_rung_is_refused() {
        let s = EnsembleSettings {
            rungs: vec![Rung::Human, Rung::Human],
            ..EnsembleSettings::default()
        };
        assert_eq!(
            s.validate(),
            Err(EnsembleSettingsError::DuplicateRung("human"))
        );
    }

    #[test]
    fn out_of_range_numbers_are_refused_even_while_disabled() {
        for bad in [
            EnsembleSettings {
                uncertainty_margin: -0.1,
                ..EnsembleSettings::default()
            },
            EnsembleSettings {
                framing_tolerance: f32::NAN,
                ..EnsembleSettings::default()
            },
            EnsembleSettings {
                confidence_floor: 1.5,
                ..EnsembleSettings::default()
            },
            EnsembleSettings {
                consecutive_contests_before_human: 0,
                ..EnsembleSettings::default()
            },
            EnsembleSettings {
                opinion_timeout_seconds: 0,
                ..EnsembleSettings::default()
            },
        ] {
            assert!(
                matches!(
                    bad.validate(),
                    Err(EnsembleSettingsError::OutOfRange { .. })
                ),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn the_table_parses_from_toml_and_refuses_unknown_keys() -> TestResult {
        let s: EnsembleSettings = toml::from_str(
            r#"
enabled = true
uncertainty_margin = 0.1
rungs = ["refresh_evidence", "human"]
"#,
        )?;
        assert!(s.enabled);
        assert!((s.uncertainty_margin - 0.1).abs() < f32::EPSILON);
        assert_eq!(s.max_opinions_per_run, 20, "unset keys keep their default");
        assert_eq!(s.rungs, vec![Rung::RefreshEvidence, Rung::Human]);
        assert!(toml::from_str::<EnsembleSettings>("allow_finish_from_opinion = true").is_err());
        Ok(())
    }

    #[test]
    fn the_config_file_table_is_read_validated_and_named_in_errors() -> TestResult {
        use super::EnsembleConfigError;
        // No table: the defaults, off.
        assert_eq!(
            EnsembleSettings::from_config_toml("")?,
            EnsembleSettings::default()
        );
        // The web surface's table and the workers' are someone else's, and are left alone.
        let s = EnsembleSettings::from_config_toml(
            "[web]\nbind = \"127.0.0.1:1\"\n\n[workers]\nresume_on_retry = true\n\n[ensemble]\nenabled = true\nmax_evidence_refreshes_per_check = 5\n",
        )?;
        assert!(s.enabled);
        assert_eq!(s.max_evidence_refreshes_per_check, 5);
        assert_eq!(s.max_opinions_per_run, 20);
        // A typo names the key; a refused value names the key.
        let typo = EnsembleSettings::from_config_toml("[ensemble]\nuncertainty_marign = 0.1\n");
        assert!(
            matches!(&typo, Err(EnsembleConfigError::Parse(m)) if m.contains("uncertainty_marign")),
            "{typo:?}"
        );
        let bad = EnsembleSettings::from_config_toml("[ensemble]\nuncertainty_margin = 1.5\n");
        assert!(
            matches!(&bad, Err(e) if e.to_string().contains("ensemble.uncertainty_margin")),
            "{bad:?}"
        );
        // A table nobody reads is refused, not ignored; so is the judge, until S3.
        assert!(EnsembleSettings::from_config_toml("[ensembel]\nenabled = true\n").is_err());
        assert!(
            EnsembleSettings::from_config_toml("[ensemble.judge]\nbackend = \"agy\"\n").is_err()
        );
        Ok(())
    }

    #[test]
    fn counters_from_an_older_snapshot_decode_as_zero() -> TestResult {
        let counters: EnsembleCounters = serde_json::from_str("{}")?;
        assert_eq!(counters, EnsembleCounters::default());
        let counters: EnsembleCounters =
            serde_json::from_str(r#"{"checks":{"a__b":{"refreshes":2}}}"#)?;
        let check = counters.check(&"a__b".into());
        assert_eq!(check.refreshes, 2);
        assert_eq!(check.consecutive_in_band, 0);
        assert_eq!(check.consecutive_contests, 0);
        assert_eq!(check.last_opinion, None);
        Ok(())
    }
}
