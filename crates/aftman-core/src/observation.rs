//! Bounded evidence: what a model is allowed to see.
//!
//! Aftman never dumps a repository into a model. This module assembles a compact,
//! capped summary and is the **only** place where evidence becomes model input,
//! which is what makes both the request budget and the injection surface auditable
//! in one place.
//!
//! Two derived artifacts come out of an observation, and they are deliberately
//! different:
//!
//! - [`Observation::state_for`] — the JSON `state` handed to a model. Keeps
//!   everything, including elapsed times, because it is the evidence.
//! - [`Observation::content_digest`] — a fingerprint used to decide whether a cycle
//!   is worth running at all. **Removes** volatile scalars, because a digest that
//!   changes every tick is a digest that skips nothing, and the idle ticker would
//!   then burn the whole assessment budget on silence.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::activity::StreamActivity;
use crate::ids::{CheckKey, EventSeq, RunId, WorkerId};
use crate::job::{FactoryStatus, Job, JobSummary, RunConfig, TaskKind, WorkerKind, WorkerStatus};
use crate::log::BoundedLog;

/// The default evidence provider set, used when a check names none.
pub static DEFAULT_EVIDENCE: &[&str] = &[
    "job",
    "factory_status",
    "active_worker",
    "worker_output",
    "worker_activity",
    "observation_note",
    "worker_history",
    "steering_history",
    "git_status",
    "git_diff",
    "changed_files",
    "untracked_evidence",
    "repo_instructions",
    "test_summary",
    "recent_events",
    "prior_decision",
];

/// Running totals. These are *facts about the run*, not judgements, and they gate
/// several hard invariants.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Counters {
    pub workers_run: u32,
    pub attempts: u32,
    pub failures: u32,
    pub verifiers_run: u32,
    /// A verify worker ran to its end and reported something, and no code worker has started
    /// since: its report is evidence the `Finish` conjuncts are scored over. Not "it passed"
    /// (`docs/05-responsibilities.md` §6.2). Defaulted, so a snapshot without it decodes.
    #[serde(default)]
    pub verifier_completed: bool,
    /// A verify worker has started since the last code worker did. A verifier runs at most
    /// once per state of the code: once a later code worker has started, `Verify` may be
    /// proposed again (`docs/04-workers.md` §6). Defaulted, so a snapshot without it decodes.
    #[serde(default)]
    pub verified_since_code: bool,
    /// Verify workers started since the last code worker did. Bounds the retry of a verifier
    /// that did not complete under `verify = "always"` (`docs/05-responsibilities.md` §6.1).
    /// Defaulted, so a snapshot without it decodes; read it through
    /// [`Counters::verifiers_on_this_code`], which counts such a snapshot's verifier.
    #[serde(default)]
    pub verifiers_since_code: u32,
    /// The last verifier wrote to the working tree it was asked to judge
    /// (`verifier_mutated_repo`, `docs/04-workers.md` §6), and no person has answered for it
    /// yet. Policy puts the run to a person rather than retrying the verifier: a retry would
    /// judge the edit as though a code worker had made it (`Invariant::VerifierModifiedRepository`).
    /// Defaulted, so a snapshot without it decodes.
    #[serde(default)]
    pub verifier_modified_repo: bool,
    /// A person took a verifier's changes to the repository as the work
    /// (`policy::accept_verifier_edit`), so this state of the code is verified as under
    /// `verify = "always"` whatever the policy: no `Finish` until a verifier completes. The
    /// question promised it. Cleared when a code worker starts. Defaulted, so a snapshot
    /// without it decodes.
    #[serde(default)]
    pub verification_owed: bool,
    pub steers_sent: u32,
    pub assessments: u32,
    /// Cycles skipped because the observation content was unchanged.
    pub assessments_skipped: u32,
    pub consecutive_model_failures: u32,
    /// Cycles whose request was refused by the budget.
    ///
    /// Kept apart from `consecutive_model_failures` on purpose: a request that cannot be
    /// compacted is a *repository that is too big to describe*, not a model that has gone
    /// away. Counting them together made the supervisor escalate with "model_unavailable:
    /// supervision is blind" — the opposite of the truth, and with no usage line to show why.
    pub consecutive_budget_failures: u32,
    /// This cycle's assessment made no request: what is left of `max_assessments` does not
    /// cover every request the cycle would make (`docs/03-jev.md` §5). Policy treats it as
    /// the budget spent (`Invariant::AssessmentBudget`). Set by the runtime every cycle.
    #[serde(default)]
    pub assessment_budget_short: bool,
    /// Elapsed wall time. Volatile: excluded from the content digest.
    pub elapsed_secs: u64,
}

impl Counters {
    /// Code workers started: every worker that was not a verifier. A verifier checks work;
    /// it is not work, so it never counts as an attempt at the job
    /// (`Invariant::NoWorkAttempted`, `docs/05-responsibilities.md` §6.1).
    #[must_use]
    pub const fn code_workers_run(&self) -> u32 {
        self.workers_run.saturating_sub(self.verifiers_run)
    }

    /// Verify workers started on the current code: [`Counters::verifiers_since_code`], and at
    /// least one whenever [`Counters::verified_since_code`] says a verifier has started — a
    /// snapshot from before the count existed decodes it as zero, which would allow it a
    /// retry too many.
    #[must_use]
    pub fn verifiers_on_this_code(&self) -> u32 {
        self.verifiers_since_code
            .max(u32::from(self.verified_since_code))
    }

    /// Record that a worker started. A code worker is an attempt and moves the code on, so
    /// what a verifier checked is no longer the tree; a verifier counts toward this code's.
    /// The one place these counters move, so the runtime and the tests cannot disagree.
    pub fn record_worker_started(&mut self, task: TaskKind) {
        self.workers_run += 1;
        if task == TaskKind::Code {
            self.attempts += 1;
            self.verifier_completed = false;
            self.verified_since_code = false;
            self.verifiers_since_code = 0;
            self.verifier_modified_repo = false;
            self.verification_owed = false;
        } else {
            self.verifiers_run += 1;
            self.verifiers_since_code = self.verifiers_on_this_code() + 1;
            self.verified_since_code = true;
        }
    }
}

/// A capped view of one worker, for the observation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerSummary {
    pub id: WorkerId,
    pub kind: WorkerKind,
    pub task: TaskKind,
    pub status: WorkerStatus,
    pub mission_excerpt: String,
    pub elapsed_secs: u64,
    pub exit_code: Option<i32>,
    pub steer_count: u32,
    /// Whether the backend can accept mid-turn input.
    pub supports_steering: bool,
}

/// Git state at observation time.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitEvidence {
    /// `git status --short --untracked-files=all`-shaped text, computed in-process.
    pub status_short: String,
    /// A capped worktree-vs-index unified diff.
    pub diff_excerpt: String,
    /// `git diff --stat`-shaped text, which survives truncation better than the full diff.
    pub diff_stat: String,
    pub changed_files: Vec<String>,
    pub head_sha: Option<String>,
    pub branch: Option<String>,
    pub truncated: bool,
}

/// A bounded excerpt of one untracked text file.
///
/// `git diff` never shows untracked files, so new tests and new sources written by
/// a worker are invisible without this.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UntrackedExcerpt {
    pub path: String,
    pub bytes: usize,
    pub content: String,
    pub truncated: bool,
}

/// Repository-root instructions.
///
/// Read fresh for every observation and **never persisted**: repository prose must
/// not land in the run log. Only the drift judgement about it is stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepoInstructions {
    pub file: String,
    pub excerpt: String,
    pub truncated: bool,
}

/// Where a test result came from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum TestSource {
    /// Parsed from the worker's own output. A **claim**.
    WorkerOutput,
    /// Produced by a command aftman ran itself. A **fact**.
    Command { provider: String },
}

/// The overall verdict of one parsed test summary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TestStatus {
    Passed,
    Failed,
    Errored,
    Mixed,
    Unknown,
}

/// One parsed test summary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TestResult {
    pub source: TestSource,
    pub passed: u32,
    pub failed: u32,
    pub errored: u32,
    pub skipped: u32,
    pub status: TestStatus,
    /// The line this was parsed from, so a reader can check the parse.
    pub raw: String,
}

/// A compact summary of one persisted event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventSummary {
    pub seq: EventSeq,
    pub kind: String,
    pub summary: String,
}

/// A bounded excerpt of the active worker's output.
///
/// The model is asked whether a worker is stuck, drifting, or looping, and it cannot
/// answer that without seeing what the agent printed. The excerpts are the *decoded* log:
/// terminal control sequences are stripped, because they cost tokens and mean nothing to
/// a model ([`crate::ansi::strip_control`]).
///
/// The head shows what the agent was asked to do and how it started; the tail shows where
/// it ended up. Both are capped, and `dropped_bytes` says how much of the middle is
/// missing, so a model is never shown a clipped log as though it were the whole thing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerOutputExcerpt {
    pub worker_id: WorkerId,
    pub head: String,
    pub head_truncated: bool,
    pub tail: String,
    pub tail_truncated: bool,
    /// Every byte the worker produced.
    pub total_bytes: u64,
    /// Bytes the log no longer retains.
    pub dropped_bytes: u64,
}

impl WorkerOutputExcerpt {
    /// Whether anything was actually printed.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.total_bytes == 0
    }
}

/// The previous cycle's decision, so a model can see what it already said.
///
/// Deliberately does **not** carry the assessment sequence number. That number
/// increments on every cycle by construction, so putting it in the observation would
/// make the content digest change even when nothing else had — silently defeating
/// the unchanged-observation skip. What a model needs is the previous directive and
/// its reason; which numbered cycle produced it is available in the event log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PriorDecision {
    pub directive: String,
    pub reason: String,
}

/// One cycle's bounded evidence.
/// The most distinct tool names carried into an observation.
///
/// The count is what shows a loop; the names are what say *which* loop. A model does not
/// need more than a handful to recognise one, and every name costs tokens.
pub const MAX_ACTIVITY_TOOL_NAMES: usize = 32;

/// What the most recent worker's stream said it was doing, bounded for a model.
///
/// This is the decoded view of a structured agent stream, and it exists because a run of
/// forty identical tool calls is a loop: that is visible in these counts in a way the
/// output tail cannot show, since the tail holds the *words* rather than the actions.
///
/// Evidence, not a verdict — it says what happened, and policy is still the only thing
/// that may turn it into a directive.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct WorkerActivityExcerpt {
    /// Every tool call the stream contained, including ones whose record was dropped.
    pub tool_calls: usize,
    /// Failures across every call seen, including ones not retained.
    pub failed_tools: usize,
    /// Distinct tool names in first-use order, capped at [`MAX_ACTIVITY_TOOL_NAMES`].
    pub tool_names: Vec<String>,
    pub tool_names_truncated: bool,
    /// Whether the retained call list held fewer calls than the stream made.
    pub calls_truncated: bool,
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub cost_usd: Option<f64>,
    /// The backend's own terminal status, where it reports one.
    pub terminal_status: Option<String>,
    /// The backend's own reason for failing, where it gave one: its claim, bounded to one line
    /// of [`crate::activity::TERMINAL_ERROR_CHARS`]. Defaulted, so an older excerpt decodes.
    #[serde(default)]
    pub terminal_error: Option<String>,
    /// The structured verdict a verifier returned under `--json-schema`, bounded for a model
    /// (at most 16 items of 500 chars per list, confidence clipped to 0..=1). Evidence only;
    /// never converted to a check probability. Defaulted, so an older excerpt decodes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence_result: Option<crate::activity::EvidenceResult>,
    pub aborted: Option<bool>,
    /// Lines that did not parse, and the total. A stream that is mostly unparsed means the
    /// backend's format moved, which is worth saying rather than showing an empty activity
    /// as a quiet worker.
    pub unparsed_lines: usize,
    pub lines: usize,
}

impl WorkerActivityExcerpt {
    /// Bound a decoded summary for a model.
    #[must_use]
    pub fn from_activity(activity: &StreamActivity) -> Self {
        let names = activity.tool_names();
        Self {
            tool_calls: activity.tool_calls(),
            failed_tools: activity.failed_tools(),
            tool_names_truncated: names.len() > MAX_ACTIVITY_TOOL_NAMES,
            tool_names: names
                .iter()
                .take(MAX_ACTIVITY_TOOL_NAMES)
                // Bounded again: the names in a record are not trusted to be.
                .map(|name| crate::activity::bound_tool_name(name))
                .collect(),
            calls_truncated: activity.calls_truncated(),
            input_tokens: activity.usage.and_then(|usage| usage.input_tokens),
            output_tokens: activity.usage.and_then(|usage| usage.output_tokens),
            cost_usd: activity.usage.and_then(|usage| usage.cost_usd),
            // Bounded here too: a status is a short word or a placeholder, whatever the
            // record says.
            terminal_status: activity
                .terminal_status
                .as_deref()
                .map(crate::activity::bound_terminal_status),
            // Bounded again here, not trusted from the record: this is the line that hands it
            // to a model, and a record can come from anywhere a snapshot can.
            terminal_error: activity
                .terminal_error
                .as_deref()
                .and_then(crate::activity::bound_terminal_error),
            evidence_result: activity
                .evidence_result
                .as_ref()
                .map(crate::activity::EvidenceResult::bounded),
            aborted: activity.aborted,
            unparsed_lines: activity.unparsed_lines,
            lines: activity.lines,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Observation {
    pub run_id: RunId,
    pub status: FactoryStatus,
    pub job: JobSummary,
    pub active: Option<WorkerSummary>,
    pub history: Vec<WorkerSummary>,
    pub git: GitEvidence,
    pub untracked: Vec<UntrackedExcerpt>,
    pub instructions: Option<RepoInstructions>,
    pub tests: Vec<TestResult>,
    pub events: Vec<EventSummary>,
    pub prior: Option<PriorDecision>,
    pub counters: Counters,
    /// Results of command evidence providers, keyed by provider id.
    pub evidence: BTreeMap<String, String>,
    /// The command evidence providers whose latest run failed or could not start.
    ///
    /// For policy only: a model is shown the command's output, in `evidence`. Not part of the
    /// model's state or of the content digest.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failed_evidence: Vec<String>,
    /// Bounded head and tail of the most recent worker's output.
    ///
    /// `None` when no worker has run yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<WorkerOutputExcerpt>,
    /// Bounded view of what the most recent worker's stream said it was doing.
    ///
    /// `None` for a backend with no structured stream, and for one that has not produced
    /// anything to decode yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity: Option<WorkerActivityExcerpt>,
    /// Why the repository could not be read this cycle, when it could not.
    ///
    /// A field rather than an entry in `evidence`, because `evidence` is only emitted for a
    /// selected provider id: the note used to live there and was silently dropped from every
    /// state the model saw, which made a failed observation byte-identical to a clean tree.
    ///
    /// Set only when there *is* a repository and reading it failed — a job pointed at a plain
    /// directory has no git evidence by definition, which is a setup fact rather than a
    /// failure, and this must not read as one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observation_note: Option<String>,
}

impl Observation {
    /// Assemble the JSON `state` object handed to a model.
    ///
    /// Deterministic: the same observation and the same provider selection produce
    /// byte-identical output, which is what the snapshot tests assert and what makes
    /// replay meaningful.
    #[must_use]
    pub fn state_for(&self, providers: &[String]) -> Value {
        let has = |id: &str| providers.iter().any(|p| p == id);

        let mut state = serde_json::Map::new();
        let mut put = |key: &str, value: Value| {
            state.insert(key.to_owned(), value);
        };

        if has("job") {
            put(
                "job",
                json!({
                    "prompt": self.job.prompt_excerpt,
                    "prompt_truncated": self.job.prompt_truncated,
                    "repo": self.job.repo.display().to_string(),
                }),
            );
        }
        if has("factory_status") {
            put(
                "factory_status",
                json!({
                    "status": self.status.as_str(),
                    "workers_run": self.counters.workers_run,
                    "attempts": self.counters.attempts,
                    "failures": self.counters.failures,
                    "verifiers_run": self.counters.verifiers_run,
                    "verifier_completed": self.counters.verifier_completed,
                    "steers_sent": self.counters.steers_sent,
                    "assessments": self.counters.assessments,
                    "elapsed_secs": self.counters.elapsed_secs,
                }),
            );
        }
        if has("active_worker") {
            put(
                "active_worker",
                self.active
                    .as_ref()
                    .map_or(Value::Null, worker_summary_json),
            );
        }
        if has("worker_output") {
            let excerpt = self.output.as_ref();
            put(
                "worker_output",
                self.active.as_ref().map_or(Value::Null, |w| {
                    json!({
                        "worker_id": w.id.to_string(),
                        "output_head": excerpt.map_or("", |e| e.head.as_str()),
                        "output_tail": excerpt.map_or("", |e| e.tail.as_str()),
                        "head_truncated": excerpt.is_some_and(|e| e.head_truncated),
                        "tail_truncated": excerpt.is_some_and(|e| e.tail_truncated),
                        "total_bytes": excerpt.map_or(0, |e| e.total_bytes),
                        "dropped_bytes": excerpt.map_or(0, |e| e.dropped_bytes),
                    })
                }),
            );
        }
        if has("worker_activity") {
            put(
                "worker_activity",
                self.active.as_ref().map_or(Value::Null, |w| {
                    self.activity.as_ref().map_or(Value::Null, |a| {
                        json!({
                            "worker_id": w.id.to_string(),
                            "tool_calls": a.tool_calls,
                            "failed_tools": a.failed_tools,
                            "tool_names": a.tool_names,
                            "tool_names_truncated": a.tool_names_truncated,
                            "calls_truncated": a.calls_truncated,
                            "input_tokens": a.input_tokens,
                            "output_tokens": a.output_tokens,
                            "cost_usd": a.cost_usd,
                            "terminal_status": a.terminal_status,
                            "terminal_error": a.terminal_error,
                            "evidence_result": a.evidence_result,
                            "aborted": a.aborted,
                            "unparsed_lines": a.unparsed_lines,
                            "lines": a.lines,
                        })
                    })
                }),
            );
        }
        if has("observation_note") {
            put(
                "observation_note",
                self.observation_note
                    .as_ref()
                    .map_or(Value::Null, |note| json!(note)),
            );
        }
        if has("worker_history") {
            put(
                "worker_history",
                Value::Array(self.history.iter().map(worker_summary_json).collect()),
            );
        }
        if has("steering_history") {
            put(
                "steering_history",
                json!(
                    self.history
                        .iter()
                        .map(|w| json!({ "worker_id": w.id.to_string(), "steers": w.steer_count }))
                        .collect::<Vec<_>>()
                ),
            );
        }
        if has("git_status") {
            put(
                "git_status",
                json!({ "status_short": self.git.status_short, "branch": self.git.branch, "head": self.git.head_sha }),
            );
        }
        if has("git_diff") {
            put(
                "git_diff",
                json!({ "diff": self.git.diff_excerpt, "stat": self.git.diff_stat, "truncated": self.git.truncated }),
            );
        }
        if has("changed_files") {
            put("changed_files", json!(self.git.changed_files));
        }
        if has("untracked_evidence") {
            put("untracked_evidence", json!(self.untracked));
        }
        if has("repo_instructions") {
            put(
                "agents_md_instructions",
                self.instructions.as_ref().map_or(
                    Value::Null,
                    |i| json!({ "file": i.file, "content": i.excerpt }),
                ),
            );
        }
        if has("test_summary") {
            put("test_results", json!(self.tests));
        }
        if has("recent_events") {
            put("recent_events", json!(self.events));
        }
        if has("prior_decision") {
            put(
                "prior",
                self.prior.as_ref().map_or(Value::Null, |p| json!(p)),
            );
        }
        // Command evidence, selected by its own provider id.
        let mut commands = serde_json::Map::new();
        for (id, output) in &self.evidence {
            let provider = format!("command:{id}");
            if has(&provider) || has("command_evidence") {
                commands.insert(id.clone(), Value::from(output.clone()));
            }
        }
        if !commands.is_empty() {
            put("command_evidence", Value::Object(commands));
        }

        Value::Object(state)
    }

    /// A fingerprint of the **semantic** content of this observation.
    ///
    /// Volatile scalars are removed deliberately:
    ///
    /// - elapsed durations (they change every tick by definition),
    /// - absolute timestamps,
    /// - event sequence numbers and the event window.
    ///
    /// What remains is what a decision could actually depend on. Time-driven
    /// decisions are handled separately by the runtime's `time_driven_check_due`,
    /// because a digest cannot see a timeout approaching — only the clock can.
    #[must_use]
    pub fn content_digest(&self) -> String {
        let view = self.content_digest_view();
        // `serde_json::to_vec` on a `Map`-backed `Value` is key-ordered and stable.
        let bytes = serde_json::to_vec(&view).unwrap_or_default();
        blake3::hash(&bytes).to_hex().to_string()
    }

    /// The exact document the content digest hashes.
    ///
    /// Exposed so a test — or a confused maintainer — can diff two cycles and see
    /// precisely which field failed to be stable. A digest that changes for a reason
    /// nobody can name is how the unchanged-observation skip silently stops
    /// working.
    #[must_use]
    pub fn content_digest_view(&self) -> Value {
        json!({
            "status": self.status.as_str(),
            "prompt": self.job.prompt_excerpt,
            "repo": self.job.repo.display().to_string(),
            "active": self.active.as_ref().map(stable_worker_summary),
            // Output is part of the digest on purpose: when the agent *says* something new,
            // that is a change worth assessing. A silent worker adds nothing here, so the
            // property that a silent worker cannot burn the assessment budget still holds;
            // the debounce interval is what bounds a chatty one.
            "output_head": self.output.as_ref().map(|e| &e.head),
            "output_tail": self.output.as_ref().map(|e| &e.tail),
            // The byte count, not just the text: a worker looping on one line produces a
            // shift-invariant head and tail, so the excerpts stay identical forever and the
            // loop would be skipped as "unchanged".
            "output_total_bytes": self.output.as_ref().map(|e| e.total_bytes),
            // A cycle that starts being observable again, or stops, is a change worth
            // assessing: it is the difference between "nothing changed" and "nothing could
            // be seen".
            "observation_note": self.observation_note,
            // The tool counts are here for the case the output tail cannot see: a worker
            // repeating one tool with identical results changes the count and nothing
            // else. Like the output, this costs nothing for a silent worker.
            "tool_calls": self.activity.as_ref().map(|a| a.tool_calls),
            "failed_tools": self.activity.as_ref().map(|a| a.failed_tools),
            "evidence_result": self
                .activity
                .as_ref()
                .and_then(|a| a.evidence_result.as_ref()),
            "history": self.history.iter().map(stable_worker_summary).collect::<Vec<_>>(),
            "git_status": self.git.status_short,
            "diff": self.git.diff_excerpt,
            "diff_stat": self.git.diff_stat,
            "changed_files": self.git.changed_files,
            "head": self.git.head_sha,
            "branch": self.git.branch,
            "untracked": self.untracked,
            "instructions": self.instructions,
            "tests": self.tests,
            "prior": self.prior,
            "evidence": self.evidence,
            "counters": {
                "workers_run": self.counters.workers_run,
                "attempts": self.counters.attempts,
                "failures": self.counters.failures,
                "verifiers_run": self.counters.verifiers_run,
                "verifier_completed": self.counters.verifier_completed,
                "steers_sent": self.counters.steers_sent,
                // `assessments` is deliberately absent. It increments on every
                // cycle by construction, so including it would make the digest
                // change even when nothing else had — which would silently defeat
                // the whole unchanged-observation skip.
            },
        })
    }
}

/// A worker summary with elapsed time removed, for digesting.
fn stable_worker_summary(w: &WorkerSummary) -> Value {
    json!({
        "id": w.id.to_string(),
        "kind": w.kind.as_str(),
        "task": w.task.as_str(),
        "status": w.status.as_str(),
        "mission": w.mission_excerpt,
        "exit_code": w.exit_code,
        "steers": w.steer_count,
    })
}

fn worker_summary_json(w: &WorkerSummary) -> Value {
    json!({
        "worker_id": w.id.to_string(),
        "kind": w.kind.as_str(),
        "task": w.task.as_str(),
        "status": w.status.as_str(),
        "mission": w.mission_excerpt,
        "elapsed_secs": w.elapsed_secs,
        "exit_code": w.exit_code,
        "steers": w.steer_count,
        "supports_steering": w.supports_steering,
    })
}

/// Build the observation's job summary, capping the prompt.
#[must_use]
pub fn summarize_job(job: &Job, elapsed_secs: u64, cap_chars: usize) -> JobSummary {
    let (prompt_excerpt, truncated) = cap_text(&job.prompt, cap_chars);
    JobSummary {
        prompt_excerpt,
        prompt_truncated: truncated,
        repo: job.repo.clone(),
        elapsed_secs,
    }
}

/// Cap text at `cap_chars` characters, reporting whether anything was removed.
#[must_use]
pub fn cap_text(text: &str, cap_chars: usize) -> (String, bool) {
    if text.chars().count() <= cap_chars {
        return (text.to_owned(), false);
    }
    let head: String = text.chars().take(cap_chars).collect();
    (head, true)
}

/// Build a worker summary from a record.
#[must_use]
pub fn summarize_worker(
    record: &crate::worker::WorkerRecord,
    now: time::OffsetDateTime,
) -> WorkerSummary {
    let (mission_excerpt, _) = cap_text(&record.mission, 400);
    WorkerSummary {
        id: record.id,
        kind: record.kind,
        task: record.task,
        status: record.status,
        mission_excerpt,
        elapsed_secs: record.elapsed(now).as_secs(),
        exit_code: record.exit.and_then(|e| e.code),
        steer_count: record.steer_count(),
        supports_steering: record.supports_steering,
    }
}

/// Render a bounded log into the two fields the observation reports.
#[must_use]
pub fn render_log(log: &BoundedLog, tail_chars: usize) -> (String, String) {
    (
        log.head(tail_chars).to_owned(),
        log.tail(tail_chars).to_owned(),
    )
}

/// BLAKE3 over the canonical serialization of a `state` document exactly as it is handed to
/// the decision model, **volatile fields included** (`docs/06-ensemble.md` §8).
///
/// Provenance, not change detection: it proves that two calls were shown the same state —
/// that an R2 reframe was asked over exactly what Jev saw when it measured the value — so a
/// timestamp that differs must make it differ. [`Observation::content_digest`] is the
/// opposite tool, and deliberately removes those fields. Canonical because a `Map`-backed
/// `Value` serializes in key order.
#[must_use]
pub fn state_digest(state: &Value) -> String {
    let bytes = serde_json::to_vec(state).unwrap_or_default();
    blake3::hash(&bytes).to_hex().to_string()
}

/// The default evidence selection, as owned ids.
#[must_use]
pub fn default_evidence() -> Vec<String> {
    DEFAULT_EVIDENCE.iter().map(|s| (*s).to_owned()).collect()
}

/// Convenience for a check that names its own providers.
#[must_use]
pub fn evidence_selection(check: &crate::responsibility::Check) -> Vec<String> {
    if check.evidence.is_empty() {
        default_evidence()
    } else {
        check.evidence.iter().map(ToString::to_string).collect()
    }
}

/// A check's evidence selection as a set: sorted and without repeats, so that two checks
/// naming the same providers in a different order are one group. The `state` a selection
/// produces does not depend on the order it is named in.
fn selection_key(check: &crate::responsibility::Check) -> Vec<String> {
    let mut selection = evidence_selection(check);
    selection.sort();
    selection.dedup();
    selection
}

/// Group checks by the evidence they select (`docs/03-jev.md` §5): one group per distinct
/// selection, in the order each selection first appears, each check in its own selection's
/// group. A check's selection is its explicit `evidence` list, or the default set when it
/// names none (`docs/05-responsibilities.md` §3). The bundled definitions all select the
/// default, so they are one group.
#[must_use]
pub fn group_by_evidence(
    checks: &[crate::responsibility::Check],
) -> Vec<(Vec<String>, Vec<crate::responsibility::Check>)> {
    let mut groups: Vec<(Vec<String>, Vec<crate::responsibility::Check>)> = Vec::new();
    for check in checks {
        let selection = selection_key(check);
        match groups.iter_mut().find(|(other, _)| *other == selection) {
            Some((_, members)) => members.push(check.clone()),
            None => groups.push((selection, vec![check.clone()])),
        }
    }
    groups
}

/// One model request of a cycle's assessment: the checks it asks, and the `state` it asks
/// them over, exactly as sent.
#[derive(Debug, Clone, PartialEq)]
pub struct AssessmentRequest {
    /// The evidence selection the state was built from (for a merged request, the first
    /// group's: every merged selection renders this same state).
    pub selection: Vec<String>,
    /// The checks asked over `state`.
    pub checks: Vec<CheckKey>,
    pub state: Value,
}

/// What a cycle's assessment asks, grouped by evidence selection (`docs/03-jev.md` §5):
/// one request per distinct selection, so every check is asked over the state its own
/// selection describes. Which state a check was asked over is what the ensemble reads
/// (`ClaimOnlyEvidence`, and R2, which is asked over exactly that state:
/// `docs/06-ensemble.md` §3, §4 R2).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct AssessedStates {
    requests: Vec<AssessmentRequest>,
}

impl AssessedStates {
    /// The requests a cycle asks `checks` in, each with its state built from `observation`.
    #[must_use]
    ///
    /// Groups whose states render byte-identically are one request: two selections that
    /// differ only in a provider that has not run (`command:audit` before the audit ran)
    /// describe the same state, and asking it twice would pay twice for one answer. The
    /// merged request keeps the first group's selection.
    pub fn group(observation: &Observation, checks: &[crate::responsibility::Check]) -> Self {
        let mut requests: Vec<AssessmentRequest> = Vec::new();
        for (selection, members) in group_by_evidence(checks) {
            let state = observation.state_for(&selection);
            let keys = members.into_iter().map(|c| c.key);
            match requests.iter_mut().find(|request| request.state == state) {
                Some(request) => request.checks.extend(keys),
                None => requests.push(AssessmentRequest {
                    selection,
                    checks: keys.collect(),
                    state,
                }),
            }
        }
        Self { requests }
    }

    /// The requests, in the order they are asked.
    #[must_use]
    pub fn requests(&self) -> &[AssessmentRequest] {
        &self.requests
    }

    /// The state `key` was asked over, if it was asked.
    #[must_use]
    pub fn state_for_check(&self, key: &CheckKey) -> Option<&Value> {
        self.requests
            .iter()
            .find(|request| request.checks.contains(key))
            .map(|request| &request.state)
    }
}

/// A check's wire key set, for building a request.
#[must_use]
pub fn check_keys(checks: &[crate::responsibility::Check]) -> Vec<CheckKey> {
    checks.iter().map(|c| c.key.clone()).collect()
}

/// Whether a config's caps are internally consistent.
#[must_use]
pub fn caps_are_sane(config: &RunConfig) -> bool {
    config.obs_tail_chars > 0
        && config.obs_diff_chars > 0
        && config.idle_poll_interval >= config.min_assessment_interval
}

#[cfg(test)]
mod tests {
    use super::{
        Counters, EventSummary, GitEvidence, Observation, TestResult, TestSource, TestStatus,
        WorkerSummary, cap_text, default_evidence,
    };
    use crate::ids::{RunId, WorkerId};
    use crate::job::{
        FactoryStatus, Job, JobSource, JobSummary, TaskKind, WorkerKind, WorkerStatus,
    };
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    fn observation() -> Observation {
        let worker = WorkerSummary {
            id: WorkerId::new(),
            kind: WorkerKind::Simulated,
            task: TaskKind::Code,
            status: WorkerStatus::Completed,
            mission_excerpt: "add retries".into(),
            elapsed_secs: 12,
            exit_code: Some(0),
            steer_count: 1,
            supports_steering: true,
        };
        Observation {
            run_id: RunId::new(),
            status: FactoryStatus::Assessing,
            job: JobSummary {
                prompt_excerpt: "Add retries with backoff".into(),
                prompt_truncated: false,
                repo: PathBuf::from("/repo"),
                elapsed_secs: 40,
            },
            active: Some(worker.clone()),
            history: vec![worker],
            git: GitEvidence {
                status_short: " M src/lib.rs".into(),
                diff_excerpt: "+ retry loop".into(),
                diff_stat: " 1 file changed".into(),
                changed_files: vec!["src/lib.rs".into()],
                head_sha: Some("deadbeef".into()),
                branch: Some("main".into()),
                truncated: false,
            },
            untracked: Vec::new(),
            instructions: None,
            tests: vec![TestResult {
                source: TestSource::WorkerOutput,
                passed: 3,
                failed: 0,
                errored: 0,
                skipped: 0,
                status: TestStatus::Passed,
                raw: "3 passed".into(),
            }],
            events: vec![EventSummary {
                seq: crate::ids::EventSeq(4),
                kind: "WORKER_COMPLETED".into(),
                summary: "WORKER_COMPLETED".into(),
            }],
            prior: None,
            counters: Counters {
                workers_run: 1,
                attempts: 1,
                assessments: 3,
                elapsed_secs: 40,
                ..Counters::default()
            },
            failed_evidence: Vec::new(),
            evidence: BTreeMap::new(),
            output: None,
            activity: None,
            observation_note: None,
        }
    }

    #[test]
    fn state_for_is_byte_stable_for_the_same_input() -> Result<(), Box<dyn std::error::Error>> {
        let o = observation();
        let providers = default_evidence();
        let a = serde_json::to_vec(&o.state_for(&providers))?;
        let b = serde_json::to_vec(&o.state_for(&providers))?;
        assert_eq!(a, b, "state_for must be deterministic");
        Ok(())
    }

    #[test]
    fn state_for_honours_the_provider_selection() -> Result<(), Box<dyn std::error::Error>> {
        let o = observation();
        let only_job = o.state_for(&["job".to_owned()]);
        let map = only_job.as_object().ok_or("state must be a JSON object")?;
        assert_eq!(map.len(), 1);
        assert!(map.contains_key("job"));

        let with_commands = o.state_for(&["job".to_owned(), "command:tests".to_owned()]);
        assert!(
            with_commands.get("command_evidence").is_none(),
            "no evidence recorded, so nothing to include"
        );
        Ok(())
    }

    #[test]
    fn counters_without_verifier_completed_decode_as_not_completed()
    -> Result<(), Box<dyn std::error::Error>> {
        // A run snapshot written before the field was ever set: it decodes, as false.
        let mut json = serde_json::to_value(Counters {
            verifier_completed: true,
            ..Counters::default()
        })?;
        json.as_object_mut()
            .ok_or("an object")?
            .remove("verifier_completed");
        let counters: Counters = serde_json::from_value(json)?;
        assert!(!counters.verifier_completed);
        Ok(())
    }

    #[test]
    fn state_for_keeps_elapsed_time_because_it_is_evidence() {
        let mut o = observation();
        let providers = default_evidence();
        let before = o.state_for(&providers);
        o.counters.elapsed_secs += 5;
        let after = o.state_for(&providers);
        assert_ne!(
            before["factory_status"]["elapsed_secs"],
            after["factory_status"]["elapsed_secs"]
        );
    }

    #[test]
    fn content_digest_ignores_elapsed_time() {
        // The whole point: an idle tick must produce an identical digest, or the
        // skip is dead code and a silent worker burns the assessment budget.
        let mut o = observation();
        let before = o.content_digest();
        o.counters.elapsed_secs += 30;
        o.job.elapsed_secs += 30;
        for w in &mut o.history {
            w.elapsed_secs += 30;
        }
        if let Some(w) = &mut o.active {
            w.elapsed_secs += 30;
        }
        assert_eq!(
            before,
            o.content_digest(),
            "elapsed time must not affect the digest"
        );
    }

    #[test]
    fn content_digest_ignores_the_event_window() {
        let mut o = observation();
        let before = o.content_digest();
        o.events.push(EventSummary {
            seq: crate::ids::EventSeq(99),
            kind: "NOTIFICATION".into(),
            summary: "NOTIFICATION".into(),
        });
        assert_eq!(before, o.content_digest());
    }

    #[test]
    fn content_digest_changes_when_something_real_changes() {
        let mut o = observation();
        let before = o.content_digest();
        o.git.diff_excerpt.push_str("\n+ another change");
        assert_ne!(before, o.content_digest());
    }

    #[test]
    fn content_digest_changes_when_a_counter_moves() {
        let mut o = observation();
        let before = o.content_digest();
        o.counters.attempts += 1;
        assert_ne!(
            before,
            o.content_digest(),
            "attempts gate a hard invariant, so they must be visible to the digest"
        );
    }

    #[test]
    fn content_digest_ignores_the_assessment_counter() {
        // The counter increments every cycle by construction. If it were part of the
        // digest, two consecutive identical observations would always differ and the
        // unchanged-observation skip would never fire — the exact bug this asserts
        // against.
        let mut o = observation();
        let before = o.content_digest();
        o.counters.assessments += 1;
        o.counters.assessments_skipped += 1;
        assert_eq!(before, o.content_digest());
    }

    #[test]
    fn prior_decision_carries_no_cycle_counter() -> Result<(), Box<dyn std::error::Error>> {
        // The second half of the same bug: an assessment sequence number inside the
        // prior decision also changes every cycle. It is deliberately not a field.
        let prior = super::PriorDecision {
            directive: "Continue".to_owned(),
            reason: String::new(),
        };
        let json = serde_json::to_string(&prior)?;
        assert!(!json.contains("assessment_seq"), "{json}");

        let mut o = observation();
        o.prior = Some(prior.clone());
        let before = o.content_digest();
        o.prior = Some(prior);
        assert_eq!(before, o.content_digest());
        Ok(())
    }

    #[test]
    fn cap_text_reports_truncation_and_respects_char_boundaries() {
        let (text, truncated) = cap_text("hello", 10);
        assert_eq!(text, "hello");
        assert!(!truncated);

        let (text, truncated) = cap_text("hello", 3);
        assert_eq!(text, "hel");
        assert!(truncated);

        let (text, truncated) = cap_text("ééééé", 2);
        assert_eq!(text, "éé");
        assert!(truncated);
    }

    #[test]
    fn job_and_worker_caps_are_applied() {
        let job = Job {
            prompt: "x".repeat(500),
            repo: PathBuf::from("/repo"),
            source: JobSource::Cli,
        };
        let summary = super::summarize_job(&job, 0, 100);
        assert_eq!(summary.prompt_excerpt.chars().count(), 100);
        assert!(summary.prompt_truncated);
    }
}

/// The worker's output as the model sees it, and what it does to the change detector.
#[cfg(test)]
mod worker_evidence_tests {
    use super::{
        Counters, GitEvidence, JobSummary, MAX_ACTIVITY_TOOL_NAMES, Observation,
        WorkerActivityExcerpt, WorkerOutputExcerpt,
    };
    use crate::activity::{StreamActivity, ToolCall};
    use crate::ids::{RunId, WorkerId};
    use crate::job::{FactoryStatus, WorkerKind};
    use std::path::PathBuf;

    fn excerpt(head: &str, tail: &str) -> WorkerOutputExcerpt {
        WorkerOutputExcerpt {
            worker_id: WorkerId::new(),
            head: head.to_owned(),
            head_truncated: false,
            tail: tail.to_owned(),
            tail_truncated: false,
            total_bytes: (head.len() + tail.len()) as u64,
            dropped_bytes: 0,
        }
    }

    fn observation(output: Option<WorkerOutputExcerpt>) -> Observation {
        Observation {
            run_id: RunId::new(),
            status: FactoryStatus::Assessing,
            job: JobSummary {
                prompt_excerpt: "add retries".into(),
                prompt_truncated: false,
                repo: PathBuf::from("/repo"),
                elapsed_secs: 0,
            },
            active: Some(super::WorkerSummary {
                id: WorkerId::new(),
                kind: WorkerKind::Pi,
                task: crate::job::TaskKind::Code,
                status: crate::job::WorkerStatus::Running,
                mission_excerpt: "mission".into(),
                elapsed_secs: 1,
                exit_code: None,
                steer_count: 0,
                supports_steering: true,
            }),
            history: Vec::new(),
            git: GitEvidence::default(),
            untracked: Vec::new(),
            instructions: None,
            tests: Vec::new(),
            events: Vec::new(),
            prior: None,
            counters: Counters::default(),
            failed_evidence: Vec::new(),
            evidence: Default::default(),
            activity: None,
            observation_note: None,
            output,
        }
    }

    fn providers() -> Vec<String> {
        crate::observation::default_evidence()
    }

    #[test]
    fn state_for_carries_the_worker_s_output() {
        // The whole point: the model is asked whether a worker is stuck or drifting, and it
        // cannot answer that without seeing what the agent printed.
        let o = observation(Some(excerpt("started\n", "3 passed\n")));
        let state = o.state_for(&providers());
        let output = &state["worker_output"];
        assert_eq!(output["output_head"], serde_json::json!("started\n"));
        assert_eq!(output["output_tail"], serde_json::json!("3 passed\n"));
        assert_eq!(output["head_truncated"], serde_json::json!(false));
        assert_eq!(
            output["total_bytes"],
            serde_json::json!(17),
            "8 bytes of head plus 9 of tail"
        );
    }

    #[test]
    fn state_for_reports_truncation_and_what_was_dropped() {
        let mut e = excerpt("h", "t");
        e.head_truncated = true;
        e.tail_truncated = true;
        e.dropped_bytes = 5_000;
        let state = observation(Some(e)).state_for(&providers());
        let output = &state["worker_output"];
        assert_eq!(output["head_truncated"], serde_json::json!(true));
        assert_eq!(output["tail_truncated"], serde_json::json!(true));
        assert_eq!(output["dropped_bytes"], serde_json::json!(5_000));
    }

    #[test]
    fn no_worker_output_is_an_empty_string_not_a_missing_field() {
        // A run with no worker yet, and a run whose worker printed nothing, both read as
        // empty rather than as a schema difference.
        let state = observation(None).state_for(&providers());
        assert_eq!(state["worker_output"]["output_head"], serde_json::json!(""));
        assert_eq!(state["worker_output"]["output_tail"], serde_json::json!(""));
        assert_eq!(state["worker_output"]["total_bytes"], serde_json::json!(0));
    }

    #[test]
    fn output_is_part_of_the_change_detector() {
        // When the agent *says* something new, that is a change worth assessing: the
        // digest must not treat a worker that is talking as an unchanged observation.
        let before = observation(Some(excerpt("a", "b"))).content_digest();
        let after = observation(Some(excerpt("a", "c"))).content_digest();
        assert_ne!(before, after, "new output must change the digest");

        let head_changed = observation(Some(excerpt("z", "b"))).content_digest();
        assert_ne!(before, head_changed);
    }

    #[test]
    fn a_silent_worker_leaves_the_digest_alone() {
        // The M0 property the digest skip exists for: a worker that prints nothing must not
        // be able to burn the assessment budget, so two cycles differing only in a
        // per-cycle counter must hash the same.
        //
        // This used to hash one observation twice, which every deterministic hash passes —
        // it could not have failed however the digest changed.
        let mut quiet = observation(Some(WorkerOutputExcerpt {
            worker_id: WorkerId::new(),
            head: String::new(),
            head_truncated: false,
            tail: String::new(),
            tail_truncated: false,
            total_bytes: 0,
            dropped_bytes: 0,
        }));
        let first = quiet.content_digest();
        quiet.counters.assessments += 1;
        assert_eq!(
            first,
            quiet.content_digest(),
            "a counter the digest excludes must not change it"
        );

        // And the property only means something if a change *is* visible.
        quiet.output = Some(excerpt("a", "b"));
        assert_ne!(first, quiet.content_digest());
    }

    #[test]
    fn repeating_identical_output_changes_the_digest_by_its_size() {
        // A worker looping on one line keeps the head and tail byte-identical — the tail is
        // shift-invariant by the line's period — so only the byte count moves. Without it in
        // the digest, a loop printing the same thing was skipped as unchanged until the
        // worker timeout.
        let mut small = observation(Some(excerpt("Retrying...\n", "Retrying...\n")));
        if let Some(output) = small.output.as_mut() {
            output.total_bytes = 100;
        }
        let mut big = observation(Some(excerpt("Retrying...\n", "Retrying...\n")));
        if let Some(output) = big.output.as_mut() {
            output.total_bytes = 200;
        }
        assert_ne!(small.content_digest(), big.content_digest());
    }

    #[test]
    fn the_excerpt_is_bounded_by_whatever_the_builder_capped_it_to() {
        // `state_for` does not re-truncate: the cap belongs to the builder, so that the
        // byte budget sees the real size rather than a second, silent one.
        let big = "x".repeat(100_000);
        let state = observation(Some(excerpt(&big, &big))).state_for(&providers());
        assert_eq!(
            state["worker_output"]["output_tail"].as_str().map(str::len),
            Some(100_000)
        );
    }

    #[test]
    fn state_for_carries_what_the_worker_did() {
        // The point of the projection: the model can see that the agent made twelve tool
        // calls and two of them failed, which a log tail cannot tell it.
        let mut o = observation(None);
        o.activity = Some(WorkerActivityExcerpt {
            tool_calls: 12,
            failed_tools: 2,
            tool_names: vec!["read".into(), "bash".into()],
            ..WorkerActivityExcerpt::default()
        });
        let state = o.state_for(&providers());
        let activity = &state["worker_activity"];
        assert_eq!(activity["tool_calls"], serde_json::json!(12));
        assert_eq!(activity["failed_tools"], serde_json::json!(2));
        assert_eq!(activity["tool_names"], serde_json::json!(["read", "bash"]));
    }

    #[test]
    fn no_activity_is_null_rather_than_zero_calls() {
        // "no structured stream" and "a worker that did nothing" are different claims;
        // reporting zero calls for the first would be a claim the model cannot check.
        let state = observation(None).state_for(&providers());
        assert_eq!(state["worker_activity"], serde_json::Value::Null);
    }

    #[test]
    fn the_tool_counts_are_part_of_the_change_detector() {
        // A worker repeating one tool with identical results changes the count and nothing
        // else, so the digest has to see it or the loop stays invisible.
        let mut before = observation(None);
        before.activity = Some(WorkerActivityExcerpt {
            tool_calls: 3,
            ..WorkerActivityExcerpt::default()
        });
        let mut after = observation(None);
        after.activity = Some(WorkerActivityExcerpt {
            tool_calls: 40,
            ..WorkerActivityExcerpt::default()
        });
        assert_ne!(before.content_digest(), after.content_digest());
    }

    #[test]
    fn the_projection_bounds_the_tool_names_but_not_the_count() {
        let total = MAX_ACTIVITY_TOOL_NAMES + 5;
        let activity = StreamActivity {
            tool_calls: (0..total)
                .map(|i| ToolCall {
                    name: format!("t{i}"),
                    failed: false,
                })
                .collect(),
            tool_call_count: total,
            ..StreamActivity::default()
        };
        let excerpt = WorkerActivityExcerpt::from_activity(&activity);
        assert_eq!(excerpt.tool_names.len(), MAX_ACTIVITY_TOOL_NAMES);
        assert!(excerpt.tool_names_truncated);
        assert_eq!(excerpt.tool_calls, total, "the count is not bounded");
    }

    #[test]
    fn state_for_carries_the_backend_s_own_failure_reason_bounded() {
        // What the backend said went wrong is evidence a model can use: "the model does not
        // exist" and "the turn timed out" call for different directives.
        let activity = StreamActivity {
            terminal_status: Some("ERROR".into()),
            terminal_error: Some(format!(
                "print_timeout: partial\n\u{1b}[31m{}",
                "x".repeat(crate::activity::TERMINAL_ERROR_CHARS * 2)
            )),
            ..StreamActivity::default()
        };
        let mut o = observation(None);
        o.activity = Some(WorkerActivityExcerpt::from_activity(&activity));
        let state = o.state_for(&providers());
        let reason = state["worker_activity"]["terminal_error"]
            .as_str()
            .unwrap_or_default();
        assert!(reason.starts_with("print_timeout: partial x"), "{reason:?}");
        assert!(!reason.contains('\n') && !reason.contains('\u{1b}'));
        assert_eq!(
            reason.chars().count(),
            crate::activity::TERMINAL_ERROR_CHARS,
            "a record is re-bounded on its way to a model"
        );

        // No reason is a null, not a missing key.
        let mut quiet = observation(None);
        quiet.activity = Some(WorkerActivityExcerpt::default());
        let state = quiet.state_for(&providers());
        assert_eq!(
            state["worker_activity"]["terminal_error"],
            serde_json::Value::Null
        );
        assert!(
            state["worker_activity"]
                .as_object()
                .is_some_and(|a| a.contains_key("terminal_error"))
        );
    }

    #[test]
    fn tool_names_are_bounded_on_their_way_to_a_model() {
        let activity = StreamActivity {
            tool_calls: vec![ToolCall {
                name: format!("read\n\u{1b}[2J{}", "z".repeat(500)),
                failed: false,
            }],
            ..StreamActivity::default()
        };
        let excerpt = WorkerActivityExcerpt::from_activity(&activity);
        let name = &excerpt.tool_names[0];
        assert!(name.starts_with("read z"), "{name:?}");
        assert_eq!(name.chars().count(), crate::activity::TOOL_NAME_CHARS);
    }

    #[test]
    fn a_verifier_evidence_result_reaches_the_model_bounded() {
        use crate::activity::{EvidenceResult, VERIFIER_EVIDENCE_MAX_ITEMS, VerifierVerdict};
        let long = "e".repeat(crate::activity::VERIFIER_EVIDENCE_ITEM_CHARS * 2);
        let activity = StreamActivity {
            evidence_result: Some(EvidenceResult {
                verdict: VerifierVerdict::Fail,
                evidence: vec![long.clone(); VERIFIER_EVIDENCE_MAX_ITEMS + 4],
                unevaluated: vec!["could not run".into()],
                confidence: 1.5,
            }),
            lines: 1,
            ..StreamActivity::default()
        };
        let mut o = observation(None);
        o.activity = Some(WorkerActivityExcerpt::from_activity(&activity));
        let state = o.state_for(&super::default_evidence());
        let result = &state["worker_activity"]["evidence_result"];
        assert_eq!(result["verdict"], "fail");
        assert_eq!(
            result["evidence"].as_array().map(Vec::len),
            Some(VERIFIER_EVIDENCE_MAX_ITEMS)
        );
        assert!(
            result["evidence"][0]
                .as_str()
                .is_some_and(|s| s.chars().count()
                    <= crate::activity::VERIFIER_EVIDENCE_ITEM_CHARS)
        );
        assert_eq!(result["unevaluated"][0], "could not run");
        assert_eq!(result["confidence"], 1.0, "clipped to the documented range");
        // Not a probability fed to Jev: no check's value or assessment changes.
        assert!(!state.as_object().is_some_and(|m| m.contains_key("checks")));
    }

    #[test]
    fn a_structured_verdict_counts_as_a_worker_having_produced_something() {
        use crate::activity::{EvidenceResult, VerifierVerdict};
        let activity = StreamActivity {
            evidence_result: Some(EvidenceResult {
                verdict: VerifierVerdict::Pass,
                evidence: Vec::new(),
                unevaluated: Vec::new(),
                confidence: 1.0,
            }),
            lines: 1,
            ..StreamActivity::default()
        };
        assert!(!activity.produced_nothing());
    }

    #[test]
    fn the_terminal_status_is_bounded_on_its_way_to_a_model() {
        // A record can come from anywhere a snapshot can: the projection does not trust it.
        let activity = StreamActivity {
            terminal_status: Some("y".repeat(200_000)),
            ..StreamActivity::default()
        };
        let excerpt = WorkerActivityExcerpt::from_activity(&activity);
        assert_eq!(
            excerpt.terminal_status.as_deref(),
            Some(crate::activity::UNRECOGNIZED_STATUS)
        );
        let activity = StreamActivity {
            terminal_status: Some("error_max_turns".into()),
            ..StreamActivity::default()
        };
        let excerpt = WorkerActivityExcerpt::from_activity(&activity);
        assert_eq!(excerpt.terminal_status.as_deref(), Some("error_max_turns"));
    }

    #[test]
    fn the_backend_session_id_never_reaches_a_model() {
        // It is what a later resume hands back to the CLI: supervisor bookkeeping, not
        // evidence, and nothing a check needs to judge a worker.
        let id = "sess-0123456789abcdef";
        let activity = StreamActivity {
            backend_session_id: Some(id.into()),
            terminal_status: Some("success".into()),
            lines: 4,
            ..StreamActivity::default()
        };
        let mut o = observation(None);
        o.activity = Some(WorkerActivityExcerpt::from_activity(&activity));
        let state = o.state_for(&providers()).to_string();
        assert!(state.contains("\"terminal_status\":\"success\""), "{state}");
        assert!(!state.contains(id), "{state}");
        assert!(!o.content_digest_view().to_string().contains(id));
    }

    #[test]
    fn state_for_carries_the_observation_note() {
        // The point of #9: a failed observation must be visible to the model, not only in a
        // log. Empty git evidence and a clean tree are otherwise the same state.
        let mut o = observation(None);
        o.observation_note = Some("repository observation exceeded 8s".to_owned());
        let state = o.state_for(&providers());
        assert_eq!(
            state["observation_note"],
            serde_json::json!("repository observation exceeded 8s")
        );
    }

    #[test]
    fn a_readable_repository_reports_no_note() {
        let state = observation(None).state_for(&providers());
        assert_eq!(state["observation_note"], serde_json::Value::Null);
    }

    #[test]
    fn gaines_and_losses_of_sight_are_part_of_the_change_detector() {
        // Gaining or losing sight of the repository is a change worth assessing: it is the
        // difference between "nothing changed" and "nothing could be seen".
        let silent = observation(None).content_digest();
        let mut blind = observation(None);
        blind.observation_note = Some("timed out".to_owned());
        assert_ne!(silent, blind.content_digest());
    }

    #[test]
    fn the_excerpt_carries_usage_and_status() {
        let activity = StreamActivity {
            usage: Some(crate::activity::StreamUsage {
                input_tokens: Some(137),
                output_tokens: Some(2),
                cost_usd: Some(0.000_074_358),
            }),
            terminal_status: Some("success".into()),
            aborted: Some(false),
            lines: 36,
            ..StreamActivity::default()
        };
        let excerpt = WorkerActivityExcerpt::from_activity(&activity);
        assert_eq!(excerpt.terminal_error, None);
        assert_eq!(excerpt.input_tokens, Some(137));
        assert_eq!(excerpt.output_tokens, Some(2));
        assert_eq!(excerpt.terminal_status.as_deref(), Some("success"));
        assert_eq!(excerpt.aborted, Some(false));
        assert_eq!(excerpt.lines, 36);
    }
}
