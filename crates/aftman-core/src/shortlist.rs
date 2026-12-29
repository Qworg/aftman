//! Which of the operator's coding models a run uses (`--worker auto`).
//!
//! The operator lists the models they allow, in order of preference, each with a strength.
//! The decision model is asked one thing — how demanding the job is — and everything after
//! that is here and deterministic: the probability becomes a strength, and the strength picks
//! from the list. No model output names a model, nothing in the repository is consulted, and
//! nothing outside the list can be chosen (`docs/04-workers.md` §14).

use serde::{Deserialize, Serialize};

use crate::ids::CheckKey;
use crate::job::WorkerStatus;
use crate::model::{PassedOver, Question};
use crate::worker::WorkerRecord;

/// The most models a shortlist may hold.
pub const MAX_WORKER_MODELS: usize = 16;

/// At and above this probability that the job is demanding, a `standard` model is wanted.
pub const STANDARD_FROM: f32 = 0.35;

/// At and above this one, a `strong` model is.
pub const STRONG_FROM: f32 = 0.70;

/// How capable a coding model is, in the operator's judgment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Strength {
    Light,
    Standard,
    Strong,
}

impl Strength {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Light => "light",
            Self::Standard => "standard",
            Self::Strong => "strong",
        }
    }

    /// The strength a job wants, given how probable it is that the job is demanding.
    ///
    /// With no answer, `Strong`: a job given too much model costs more, and one given too
    /// little costs a worker and an attempt.
    #[must_use]
    pub fn needed(demanding: Option<f32>) -> Self {
        match demanding {
            Some(p) if p < STANDARD_FROM => Self::Light,
            Some(p) if p < STRONG_FROM => Self::Standard,
            _ => Self::Strong,
        }
    }
}

/// The key of the one question asked.
#[must_use]
pub fn demanding_key() -> CheckKey {
    CheckKey::from("core.worker-model__demanding_job")
}

/// The one question asked, in the routing request, over the job text alone.
#[must_use]
pub fn demanding_question() -> Question {
    Question::noul(
        "Does this job need one of the most capable coding models? Yes for work that spans \
         several parts of a system, needs careful design, or turns on concurrency, security or \
         a hard-to-find cause. No for a small, well-specified or mechanical change.",
    )
}

/// Why a shortlisted model cannot be used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Unavailable {
    /// Its agent is not on the worker's `PATH`.
    NotInstalled,
    /// Its account is out of credit or over a usage limit.
    UsageLimit,
    /// Its agent does not know the model, or the account has no access to it.
    ModelUnavailable,
}

impl Unavailable {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NotInstalled => "not_installed",
            Self::UsageLimit => "usage_limit",
            Self::ModelUnavailable => "model_unavailable",
        }
    }

    /// Whether a worker failed because its model could not be used, by the reason its agent
    /// gave for failing.
    ///
    /// Only a failed worker's own terminal error is read, never what the agent said. It is
    /// still a claim, so it buys little: the next worker runs on another model the operator
    /// listed.
    #[must_use]
    pub fn from_failed_worker(worker: &WorkerRecord) -> Option<Self> {
        if worker.status != WorkerStatus::Failed {
            return None;
        }
        Self::from_error(worker.activity.as_ref()?.terminal_error.as_deref()?)
    }

    fn from_error(text: &str) -> Option<Self> {
        const LIMIT: &[&str] = &[
            "usage limit",
            "hit your limit",
            "rate limit",
            "rate_limit",
            "quota",
            "resource_exhausted",
            "resource exhausted",
            "credit balance",
            "insufficient credit",
            "out of credit",
            "payment required",
            "too many requests",
        ];
        const MODEL: &[&str] = &[
            "issue with the selected model",
            "model not found",
            "model_not_found",
            "unknown model",
            "no such model",
            "invalid model",
        ];
        let text = text.to_lowercase();
        let status = |code: &str| {
            text.split(|c: char| !c.is_ascii_alphanumeric())
                .any(|word| word == code)
        };
        if LIMIT.iter().any(|phrase| text.contains(phrase)) || status("429") || status("402") {
            Some(Self::UsageLimit)
        } else if MODEL.iter().any(|phrase| text.contains(phrase)) {
            Some(Self::ModelUnavailable)
        } else {
            None
        }
    }
}

/// One shortlisted model, as a choice sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    /// `<backend>/<model>`, as the operator wrote it.
    pub label: String,
    pub strength: Strength,
    pub unavailable: Option<Unavailable>,
}

/// Which shortlisted model a worker runs on, and why.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkerChoice {
    pub candidate: String,
    pub strength: Strength,
    /// The strength the job was judged to want.
    pub needed: Strength,
    /// The probability behind `needed`. Absent when it was not asked (every model has one
    /// strength) or not answered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub demanding: Option<f32>,
    /// The models that would have been chosen first, each with why it could not be used.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub passed_over: Vec<PassedOver>,
}

impl WorkerChoice {
    /// One line for a person.
    #[must_use]
    pub fn describe(&self) -> String {
        let why = match self.demanding {
            Some(p) => format!("job wants {} ({p:.2} demanding)", self.needed.as_str()),
            None => format!("job wants {}", self.needed.as_str()),
        };
        let mut line = format!("{} ({}): {why}", self.candidate, self.strength.as_str());
        if !self.passed_over.is_empty() {
            let over: Vec<String> = self
                .passed_over
                .iter()
                .map(|over| format!("{} ({})", over.candidate, over.reason))
                .collect();
            line.push_str(&format!("; passed over {}", over.join(", ")));
        }
        line
    }
}

/// Choose from the shortlist: the wanted strength first, then the nearest stronger, then the
/// nearest weaker, and in the operator's order within one strength. `None` when no model can
/// be used.
#[must_use]
pub fn choose(
    candidates: &[Candidate],
    needed: Strength,
    demanding: Option<f32>,
) -> Option<(usize, WorkerChoice)> {
    let mut order: Vec<usize> = (0..candidates.len()).collect();
    // Stable, so equal ranks keep the operator's order.
    order.sort_by_key(|&index| {
        let strength = candidates[index].strength;
        let distance = (strength as i8) - (needed as i8);
        (distance < 0, distance.abs())
    });
    let mut passed_over = Vec::new();
    for index in order {
        let candidate = &candidates[index];
        let Some(reason) = candidate.unavailable else {
            return Some((
                index,
                WorkerChoice {
                    candidate: candidate.label.clone(),
                    strength: candidate.strength,
                    needed,
                    demanding,
                    passed_over,
                },
            ));
        };
        passed_over.push(PassedOver {
            candidate: candidate.label.clone(),
            reason: reason.as_str().to_owned(),
            resting: false,
        });
    }
    None
}

#[cfg(test)]
mod tests {
    use super::{Candidate, Strength, Unavailable, choose};

    fn list(entries: &[(&str, Strength, Option<Unavailable>)]) -> Vec<Candidate> {
        entries
            .iter()
            .map(|(label, strength, unavailable)| Candidate {
                label: (*label).to_owned(),
                strength: *strength,
                unavailable: *unavailable,
            })
            .collect()
    }

    fn chosen(candidates: &[Candidate], needed: Strength) -> Option<String> {
        choose(candidates, needed, None).map(|(index, choice)| {
            assert_eq!(candidates[index].label, choice.candidate);
            choice.candidate
        })
    }

    #[test]
    fn a_probability_becomes_a_strength_and_no_answer_means_strong() {
        for (p, strength) in [
            (Some(0.0), Strength::Light),
            (Some(0.34), Strength::Light),
            (Some(0.35), Strength::Standard),
            (Some(0.69), Strength::Standard),
            (Some(0.70), Strength::Strong),
            (Some(f32::NAN), Strength::Strong),
            (None, Strength::Strong),
        ] {
            assert_eq!(Strength::needed(p), strength, "{p:?}");
        }
    }

    #[test]
    fn the_wanted_strength_comes_first_then_stronger_then_weaker_in_the_operators_order() {
        use Strength::{Light, Standard, Strong};
        let all = list(&[
            ("strong", Strong, None),
            ("light-1", Light, None),
            ("light-2", Light, None),
        ]);
        assert_eq!(chosen(&all, Light).as_deref(), Some("light-1"));
        assert_eq!(chosen(&all, Standard).as_deref(), Some("strong"));
        assert_eq!(chosen(&all, Strong).as_deref(), Some("strong"));
        let weaker = list(&[("light", Light, None), ("standard", Standard, None)]);
        assert_eq!(chosen(&weaker, Strong).as_deref(), Some("standard"));
    }

    #[test]
    fn an_unavailable_model_is_passed_over_with_its_reason() {
        use Strength::{Light, Strong};
        let candidates = list(&[
            ("light-1", Light, Some(Unavailable::UsageLimit)),
            ("strong", Strong, Some(Unavailable::NotInstalled)),
            ("light-2", Light, None),
        ]);
        let choice = choose(&candidates, Light, Some(0.1)).map(|(_, choice)| choice);
        let line = choice.map(|choice| choice.describe()).unwrap_or_default();
        assert_eq!(
            line,
            "light-2 (light): job wants light (0.10 demanding); passed over light-1 (usage_limit)",
            "the strong one was never next in line, so it explains nothing"
        );
        let none = list(&[("a", Light, Some(Unavailable::UsageLimit))]);
        assert_eq!(choose(&none, Light, None), None);
    }

    #[test]
    fn a_backends_reason_is_read_as_unavailable_only_when_it_says_so() {
        for (text, want) in [
            (
                "429 You have reached your usage limit. Try again in 5h.",
                Some(Unavailable::UsageLimit),
            ),
            ("Credit balance is too low", Some(Unavailable::UsageLimit)),
            ("402: no", Some(Unavailable::UsageLimit)),
            (
                "There's an issue with the selected model (no-such-model). It may not exist or \
                 you may not have access to it.",
                Some(Unavailable::ModelUnavailable),
            ),
            ("tool failed at line 4290", None),
            ("connection reset", None),
        ] {
            assert_eq!(Unavailable::from_error(text), want, "{text}");
        }
    }
}
