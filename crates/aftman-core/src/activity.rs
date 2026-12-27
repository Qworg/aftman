//! What a structured agent stream told us.
//!
//! All three real backends emit structured progress by default — `pi --mode json`, `agy
//! --output-format stream-json`, `claude --output-format stream-json` — and the shapes
//! differ enough that guessing is not viable. `pi` and `claude` envelope events under a
//! `type` key; **`agy` uses `event`**. That difference was found by recording real
//! output rather than by reading `--help`, which is why `docs/04-workers.md` §12 insists
//! on it.
//!
//! This type is the summary of such a stream: enough for the observation to judge
//! progress, and for a surface to show what the agent actually did without rendering a
//! wall of JSON.

use serde::{Deserialize, Serialize};

/// One tool invocation the agent made.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCall {
    pub name: String,
    /// Whether the agent's own harness reported the call as failed.
    pub failed: bool,
}

/// Token usage the agent's harness reported.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct StreamUsage {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    /// Reported cost in US dollars, when the backend says so.
    pub cost_usd: Option<f64>,
}

impl StreamUsage {
    #[must_use]
    pub const fn total_tokens(&self) -> Option<u64> {
        match (self.input_tokens, self.output_tokens) {
            (Some(i), Some(o)) => Some(i + o),
            (Some(i), None) => Some(i),
            (None, Some(o)) => Some(o),
            (None, None) => None,
        }
    }
}

/// The most tool calls retained in [`StreamActivity::tool_calls`].
///
/// The counts are what show a loop, and the list is what names the tools; neither needs
/// every call from a long run. Keeping them all would let a chatty agent grow a persisted
/// record without bound, which is the same reason the assistant prose is capped.
pub const MAX_TOOL_CALLS: usize = 256;

/// The most characters of a backend's own failure reason kept in
/// [`StreamActivity::terminal_error`].
///
/// Enough for a provider's error sentence and a status code; not enough for the list of every
/// model a CLI knows, which is what `agy` appends to an unknown-model error.
pub const TERMINAL_ERROR_CHARS: usize = 500;

/// The longest backend session id kept in [`StreamActivity::backend_session_id`].
pub const MAX_SESSION_ID_CHARS: usize = 128;

/// Whether a backend's session id may be kept, and later handed back to its CLI as an
/// argument: 1 to [`MAX_SESSION_ID_CHARS`] characters of ASCII letters, digits, `_` and `-`.
///
/// Strict on purpose. The id comes from the worker's own stream, and anything that could be
/// read as a flag, a path or a second argument is refused rather than escaped: a leading `-`
/// is refused for that reason, though no recorded id has one.
#[must_use]
pub fn is_valid_session_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_SESSION_ID_CHARS
        && !id.starts_with('-')
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// The most characters of a tool name kept, in [`ToolCall::name`] and in the log line.
pub const TOOL_NAME_CHARS: usize = 64;

/// Bound a tool name a backend reported: [`bound_line`] at [`TOOL_NAME_CHARS`], and `tool`
/// when nothing is left.
///
/// The name is the agent's text, written to the readable log as a line of its own and shown
/// to a model in the tool-name list.
#[must_use]
pub fn bound_tool_name(name: &str) -> String {
    bound_line(name, TOOL_NAME_CHARS).unwrap_or_else(|| "tool".to_owned())
}

/// The longest terminal status kept in [`StreamActivity::terminal_status`].
pub const TERMINAL_STATUS_CHARS: usize = 64;

/// What [`StreamActivity::terminal_status`] holds when the backend's status was not a short,
/// plain word.
pub const UNRECOGNIZED_STATUS: &str = "unrecognized";

/// Bound a backend's terminal status: kept as it is when it is 1 to [`TERMINAL_STATUS_CHARS`]
/// characters of ASCII letters, digits and `_` (every status recorded is: `success`,
/// `error_max_turns`, `SUCCESS`, `ERROR`), and [`UNRECOGNIZED_STATUS`] otherwise.
///
/// A status is a word, and it reaches a model. Replacing anything else, rather than cutting
/// it, keeps a sentence — or 200 000 characters — out of a field a model reads as the
/// backend's verdict.
#[must_use]
pub fn bound_terminal_status(status: &str) -> String {
    let plain = !status.is_empty()
        && status.len() <= TERMINAL_STATUS_CHARS
        && status
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_');
    if plain {
        status.to_owned()
    } else {
        UNRECOGNIZED_STATUS.to_owned()
    }
}

/// Bound a backend's own failure reason for [`StreamActivity::terminal_error`]: [`bound_line`]
/// at [`TERMINAL_ERROR_CHARS`].
#[must_use]
pub fn bound_terminal_error(text: &str) -> Option<String> {
    bound_line(text, TERMINAL_ERROR_CHARS)
}

/// Bound text a backend wrote to one line of at most `cap_chars` characters.
///
/// Terminal control sequences are removed, every remaining run of whitespace (newlines and
/// tabs included) becomes one space, and the result is capped at `cap_chars` characters, the
/// last of which is `…` when it was cut. `None` when nothing is left (or `cap_chars` is 0).
///
/// One line, because such text is also written to the readable log as a line of its own, and
/// a newline in it would let the backend forge the next one. The cap is a parameter, rather
/// than a second cut by the caller, so the mark that says the text was cut is never itself
/// cut off.
#[must_use]
pub fn bound_line(text: &str, cap_chars: usize) -> Option<String> {
    let stripped = crate::ansi::strip_control(text);
    let flat = stripped.split_whitespace().collect::<Vec<_>>().join(" ");
    if flat.is_empty() || cap_chars == 0 {
        return None;
    }
    if flat.chars().count() <= cap_chars {
        return Some(flat);
    }
    let mut capped: String = flat.chars().take(cap_chars - 1).collect();
    capped.push('…');
    Some(capped)
}

/// The longest single evidence or unevaluated item kept from a verifier's structured verdict.
pub const VERIFIER_EVIDENCE_ITEM_CHARS: usize = 500;

/// The most evidence or unevaluated items kept from a verifier's structured verdict.
pub const VERIFIER_EVIDENCE_MAX_ITEMS: usize = 16;

/// The JSON schema aftman sends with `--json-schema` to a verifier that supports structured
/// output (`docs/04-workers.md` §6). Kept here beside [`EvidenceResult`] so the schema and the
/// type cannot drift apart silently.
pub const VERIFIER_JSON_SCHEMA: &str = r#"{"type":"object","properties":{"verdict":{"type":"string","enum":["pass","fail"]},"evidence":{"type":"array","maxItems":16,"items":{"type":"string","maxLength":500}},"unevaluated":{"type":"array","maxItems":16,"items":{"type":"string","maxLength":500}},"confidence":{"type":"number","minimum":0,"maximum":1}},"required":["verdict","evidence","unevaluated","confidence"],"additionalProperties":false}"#;

/// A verifier's structured verdict: `pass` or `fail`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerifierVerdict {
    Pass,
    Fail,
}

impl VerifierVerdict {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::Fail => "fail",
        }
    }
}

/// The structured answer a verifier returns when constrained by [`VERIFIER_JSON_SCHEMA`].
///
/// This is **evidence**, never a probability fed to Jev: it reaches the model in
/// `worker_activity` and is scored by the `Finish` conjuncts like any other report
/// (`docs/04-workers.md` §6). Its fields are untrusted backend output, so parsing and every
/// projection bound and sanitise them again.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EvidenceResult {
    pub verdict: VerifierVerdict,
    pub evidence: Vec<String>,
    pub unevaluated: Vec<String>,
    pub confidence: f32,
}

impl EvidenceResult {
    /// Parse a backend's structured output, rejecting a shape the schema did not ask for.
    ///
    /// Unknown fields are ignored (additive), but the four requested fields must have the
    /// asked-for types and values: a verdict other than `pass`/`fail`, a confidence outside
    /// `0..=1` (or NaN/infinity), or a non-array/non-string item is refused rather than
    /// guessed at. Items are flattened to one bounded line and the list is capped.
    #[must_use]
    pub fn parse(value: &serde_json::Value) -> Option<Self> {
        let object = value.as_object()?;
        let verdict = match object.get("verdict")?.as_str()? {
            "pass" => VerifierVerdict::Pass,
            "fail" => VerifierVerdict::Fail,
            _ => return None,
        };
        let evidence = bounded_items(object.get("evidence")?)?;
        let unevaluated = bounded_items(object.get("unevaluated")?)?;
        let confidence = object.get("confidence")?.as_f64()?;
        if !confidence.is_finite() || !(0.0..=1.0).contains(&confidence) {
            return None;
        }
        #[allow(clippy::cast_possible_truncation)]
        let confidence = confidence as f32;
        Some(Self {
            verdict,
            evidence,
            unevaluated,
            confidence,
        })
    }

    /// One line for a log: the verdict, confidence and list sizes only.
    #[must_use]
    pub fn summary(&self) -> String {
        format!(
            "{} verdict (confidence {:.2}; {} evidence, {} unevaluated)",
            self.verdict.as_str(),
            self.confidence,
            self.evidence.len(),
            self.unevaluated.len()
        )
    }

    /// A bounded copy for a record or projection: the schema asks for bounded fields, but
    /// recorded data and snapshots are not trusted to obey it.
    #[must_use]
    pub fn bounded(&self) -> Self {
        Self {
            verdict: self.verdict,
            evidence: bound_items(&self.evidence),
            unevaluated: bound_items(&self.unevaluated),
            confidence: if self.confidence.is_finite() {
                self.confidence.clamp(0.0, 1.0)
            } else {
                0.0
            },
        }
    }
}

fn bounded_items(value: &serde_json::Value) -> Option<Vec<String>> {
    let items = value.as_array()?;
    let mut out = Vec::new();
    for item in items.iter().take(VERIFIER_EVIDENCE_MAX_ITEMS) {
        let text = item.as_str()?;
        if let Some(line) = bound_line(text, VERIFIER_EVIDENCE_ITEM_CHARS) {
            out.push(line);
        }
    }
    Some(out)
}

fn bound_items(items: &[String]) -> Vec<String> {
    items
        .iter()
        .take(VERIFIER_EVIDENCE_MAX_ITEMS)
        .filter_map(|item| bound_line(item, VERIFIER_EVIDENCE_ITEM_CHARS))
        .collect()
}

/// The summary of one agent stream.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct StreamActivity {
    /// Assistant prose, concatenated across deltas and capped.
    pub assistant_text: String,
    pub assistant_text_truncated: bool,
    /// The tool calls kept, in order, at most [`MAX_TOOL_CALLS`] of them. The counts below
    /// are authoritative for how many there were; this is the sample that names them.
    pub tool_calls: Vec<ToolCall>,
    /// Every tool call the stream contained, including ones not retained.
    pub tool_call_count: usize,
    /// Failures across every call seen, including ones not retained.
    pub failed_tool_count: usize,
    pub usage: Option<StreamUsage>,
    /// `pi` reports whether the run was aborted rather than completing.
    pub aborted: Option<bool>,
    /// The backend's own terminal status, where it reports one: a short plain word, or
    /// [`UNRECOGNIZED_STATUS`] (see [`bound_terminal_status`]).
    pub terminal_status: Option<String>,
    /// The backend's own reason for failing, where it gave one: `claude`'s `result.result`
    /// when `is_error`, `agy`'s `result.error` (behind its `finished_reason`) when the status
    /// is `ERROR`, `pi`'s `errorMessage` on an assistant message that stopped with `error`.
    ///
    /// The backend's claim, not a verdict. One line, no control characters, at most
    /// [`TERMINAL_ERROR_CHARS`] characters: it reaches a model. Defaulted, so a record written
    /// before the field existed decodes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_error: Option<String>,
    /// The backend's own id for the session, which resuming it needs: `claude`'s
    /// `session_id`, `agy`'s `conversation_id`. `pi` runs `--no-session`, so has none.
    ///
    /// Kept only when [`is_valid_session_id`] accepts it, because it is meant to be passed
    /// back to the CLI as an argument; the decoder keeps the first one the stream names and
    /// none at all if a later one disagrees (`docs/04-workers.md` §5). Supervisor bookkeeping, not evidence: it is **not**
    /// projected into anything a model sees. Defaulted, so a record written before the field
    /// existed decodes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend_session_id: Option<String>,
    /// The structured verdict a verifier returned under `--json-schema`, when the backend
    /// supplied one and it matched [`EvidenceResult`]. Evidence for the model, never a
    /// probability fed to Jev; defaulted so older records decode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence_result: Option<EvidenceResult>,
    /// Lines that did not parse. A stream that is *mostly* unparsed means the backend's
    /// format moved, which is worth surfacing rather than silently showing raw JSON.
    pub unparsed_lines: usize,
    /// Total lines consumed.
    pub lines: usize,
}

impl StreamActivity {
    /// Record a tool call, retaining it only while there is room.
    ///
    /// The counters keep counting past the cap: a run with more calls than are worth
    /// keeping is precisely the run whose call count matters.
    pub fn note_tool_call(&mut self, call: ToolCall) {
        self.tool_call_count += 1;
        if call.failed {
            self.failed_tool_count += 1;
        }
        if self.tool_calls.len() < MAX_TOOL_CALLS {
            self.tool_calls.push(call);
        }
    }

    /// Record that the most recent call with this name failed.
    ///
    /// Counted as a failure *report*, which is what a backend actually emits. A call whose
    /// record fell outside the retained list is still counted: a long, failing run is
    /// exactly the one whose failure count matters, and dropping it would hide it.
    pub fn note_tool_failure(&mut self, name: &str) {
        self.failed_tool_count += 1;
        if let Some(call) = self
            .tool_calls
            .iter_mut()
            .rev()
            .find(|call| call.name == name && !call.failed)
        {
            call.failed = true;
        }
    }

    /// Record a failure for the most recent call, for backends whose result event does not
    /// name the tool that produced it.
    pub fn note_last_tool_failure(&mut self) {
        self.failed_tool_count += 1;
        if let Some(call) = self.tool_calls.iter_mut().rev().find(|call| !call.failed) {
            call.failed = true;
        }
    }

    /// How many tool calls the stream contained, including ones not retained.
    ///
    /// The stored count wins when the decoder filled it; otherwise the retained list is
    /// the answer, so a summary assembled by hand — in a test, or from a fixture — can set
    /// only the list and still count correctly.
    #[must_use]
    pub fn tool_calls(&self) -> usize {
        self.tool_call_count.max(self.tool_calls.len())
    }

    /// How many calls the agent's own harness reported as failed.
    #[must_use]
    pub fn failed_tools(&self) -> usize {
        self.failed_tool_count
            .max(self.tool_calls.iter().filter(|call| call.failed).count())
    }

    /// Whether the retained list holds fewer calls than the stream made.
    #[must_use]
    pub fn calls_truncated(&self) -> bool {
        self.tool_calls() > self.tool_calls.len()
    }

    /// The distinct tool names used, in first-use order.
    #[must_use]
    pub fn tool_names(&self) -> Vec<&str> {
        let mut names: Vec<&str> = Vec::new();
        for call in &self.tool_calls {
            if !names.contains(&call.name.as_str()) {
                names.push(&call.name);
            }
        }
        names
    }

    /// Whether the stream said nothing at all: no prose, no tool calls, and no tokens.
    ///
    /// Distinct from "a quiet worker inside a working stream". A `pi` run that picked a model
    /// returning empty content produced a well-formed stream with `content: []` and
    /// `"totalTokens": 0` — the worker ran, exited 0, and did nothing, and every other signal
    /// said success. This is the shape that hid it.
    #[must_use]
    pub fn produced_nothing(&self) -> bool {
        self.assistant_text.trim().is_empty()
            && self.tool_calls() == 0
            && self.evidence_result.is_none()
            && self
                .usage
                .and_then(|usage| usage.total_tokens())
                .unwrap_or(0)
                == 0
    }

    /// Whether the stream looked like the format it was expected to be.
    ///
    /// A backend whose shape changed produces a stream that parses as nothing; a caller
    /// can use this to say so rather than presenting an empty observation as a quiet
    /// worker.
    #[must_use]
    pub fn looks_structured(&self) -> bool {
        self.lines > 0 && self.unparsed_lines * 2 < self.lines
    }

    /// One line for a log or a dashboard.
    #[must_use]
    pub fn summary(&self) -> String {
        let tokens = self
            .usage
            .and_then(|usage| usage.total_tokens())
            .map_or_else(|| "tokens n/a".to_owned(), |t| format!("{t} tokens"));
        format!(
            "{} tool call(s){} · {tokens}",
            self.tool_calls(),
            if self.failed_tools() > 0 {
                format!(", {} failed", self.failed_tools())
            } else {
                String::new()
            }
        )
    }
}

#[cfg(test)]
mod tests {
    use super::{
        MAX_SESSION_ID_CHARS, MAX_TOOL_CALLS, StreamActivity, StreamUsage, TERMINAL_ERROR_CHARS,
        ToolCall, bound_terminal_error, is_valid_session_id,
    };

    #[test]
    fn only_a_plain_session_id_is_accepted() {
        assert!(is_valid_session_id("00000000-0000-7000-8000-000000000000"));
        assert!(is_valid_session_id("abc_DEF-123"));
        assert!(is_valid_session_id(&"a".repeat(MAX_SESSION_ID_CHARS)));
        for bad in [
            "",
            "-rf",
            "--resume",
            "a b",
            "a/b",
            "../x",
            "a\nb",
            "a;b",
            "é",
            &"a".repeat(MAX_SESSION_ID_CHARS + 1),
        ] {
            assert!(!is_valid_session_id(bad), "{bad:?}");
        }
    }

    #[test]
    fn a_terminal_error_is_one_bounded_line_without_controls() {
        assert_eq!(
            bound_terminal_error("\u{1b}[31mmodel x\u{1b}[0m not found\nAvailable:\n\t a\r\n b"),
            Some("model x not found Available: a b".to_owned())
        );
        assert_eq!(bound_terminal_error(" \n\t "), None);
        let long = bound_terminal_error(&"x".repeat(TERMINAL_ERROR_CHARS * 3)).unwrap_or_default();
        assert_eq!(long.chars().count(), TERMINAL_ERROR_CHARS);
        assert!(long.ends_with('…'), "a cut reason says it was cut");
        let exact = "y".repeat(TERMINAL_ERROR_CHARS);
        assert_eq!(bound_terminal_error(&exact), Some(exact));
    }

    #[test]
    fn a_record_from_before_the_terminal_error_still_decodes() -> Result<(), serde_json::Error> {
        // A persisted `WorkerRecord::activity` written by an earlier aftman has no such key.
        let old = r#"{"assistant_text":"done","assistant_text_truncated":false,
            "tool_calls":[],"tool_call_count":0,"failed_tool_count":0,"usage":null,
            "aborted":null,"terminal_status":"success","unparsed_lines":0,"lines":3}"#;
        let activity: StreamActivity = serde_json::from_str(old)?;
        assert_eq!(activity.terminal_error, None);
        assert_eq!(activity.backend_session_id, None);
        assert_eq!(activity.terminal_status.as_deref(), Some("success"));
        // And one without a reason writes no key, so the record reads as it did before.
        let written = serde_json::to_string(&activity)?;
        assert!(!written.contains("terminal_error"), "{written}");
        assert!(!written.contains("backend_session_id"), "{written}");
        Ok(())
    }

    #[test]
    fn tool_calls_are_counted_and_deduplicated_by_name() {
        let activity = StreamActivity {
            tool_calls: vec![
                ToolCall {
                    name: "read".into(),
                    failed: false,
                },
                ToolCall {
                    name: "bash".into(),
                    failed: true,
                },
                ToolCall {
                    name: "read".into(),
                    failed: false,
                },
            ],
            ..StreamActivity::default()
        };
        assert_eq!(activity.tool_calls(), 3);
        assert_eq!(activity.failed_tools(), 1);
        assert_eq!(activity.tool_names(), vec!["read", "bash"]);
        assert!(activity.summary().contains("3 tool call(s)"));
        assert!(activity.summary().contains("1 failed"));
    }

    #[test]
    fn a_stream_with_no_tools_says_so_plainly() {
        let activity = StreamActivity {
            usage: Some(StreamUsage {
                input_tokens: Some(100),
                output_tokens: Some(5),
                cost_usd: None,
            }),
            ..StreamActivity::default()
        };
        assert_eq!(activity.summary(), "0 tool call(s) · 105 tokens");
    }

    #[test]
    fn usage_totals_only_what_was_reported() {
        assert_eq!(StreamUsage::default().total_tokens(), None);
        assert_eq!(
            StreamUsage {
                input_tokens: Some(10),
                output_tokens: None,
                cost_usd: None
            }
            .total_tokens(),
            Some(10)
        );
        assert_eq!(
            StreamUsage {
                input_tokens: Some(10),
                output_tokens: Some(4),
                cost_usd: Some(0.002)
            }
            .total_tokens(),
            Some(14)
        );
    }

    #[test]
    fn structure_is_judged_by_how_much_parsed() {
        let mostly_parsed = StreamActivity {
            lines: 10,
            unparsed_lines: 1,
            ..StreamActivity::default()
        };
        assert!(mostly_parsed.looks_structured());

        // Half of it unrecognized means the format moved, not that the agent was quiet.
        let half_parsed = StreamActivity {
            lines: 10,
            unparsed_lines: 6,
            ..StreamActivity::default()
        };
        assert!(!half_parsed.looks_structured());

        assert!(
            !StreamActivity::default().looks_structured(),
            "nothing at all"
        );
    }

    #[test]
    fn the_retained_list_is_capped_but_the_count_is_not() {
        let mut activity = StreamActivity::default();
        for i in 0..(MAX_TOOL_CALLS + 10) {
            activity.note_tool_call(ToolCall {
                name: if i % 2 == 0 { "read" } else { "bash" }.to_owned(),
                failed: false,
            });
        }
        assert_eq!(
            activity.tool_calls.len(),
            MAX_TOOL_CALLS,
            "the list is bounded"
        );
        assert_eq!(
            activity.tool_calls(),
            MAX_TOOL_CALLS + 10,
            "the count is not"
        );
        assert!(activity.calls_truncated());
        // The sample still names what the agent used, which is the list's whole purpose.
        assert_eq!(activity.tool_names(), vec!["read", "bash"]);
    }

    #[test]
    fn a_failure_on_a_dropped_call_still_counts() {
        // The case a naive cap would hide: a long run that looks fine until it fails. The
        // retained list cannot show it, so the count has to.
        let mut activity = StreamActivity::default();
        for _ in 0..(MAX_TOOL_CALLS + 5) {
            activity.note_tool_call(ToolCall {
                name: "read".into(),
                failed: false,
            });
        }
        activity.note_tool_failure("read");
        assert_eq!(activity.failed_tools(), 1, "the failure is still counted");
        assert_eq!(activity.tool_calls(), MAX_TOOL_CALLS + 5);
    }

    #[test]
    fn a_failure_marks_the_most_recent_call_of_that_name() {
        let mut activity = StreamActivity::default();
        activity.note_tool_call(ToolCall {
            name: "read".into(),
            failed: false,
        });
        activity.note_tool_call(ToolCall {
            name: "bash".into(),
            failed: false,
        });
        activity.note_tool_failure("bash");
        assert_eq!(activity.failed_tools(), 1);
        assert!(activity.tool_calls[1].failed, "bash is the one that failed");
        assert!(!activity.tool_calls[0].failed);

        // A later report for another name marks that name's most recent call, not the
        // same call twice. There is no call id in these streams, so the most recent match
        // is the best the decoder can do; the earlier `read` is left alone.
        activity.note_tool_call(ToolCall {
            name: "read".into(),
            failed: false,
        });
        activity.note_tool_failure("read");
        assert_eq!(activity.failed_tools(), 2);
        assert!(activity.tool_calls[1].failed, "bash");
        assert!(activity.tool_calls[2].failed, "the most recent read");
        assert!(
            !activity.tool_calls[0].failed,
            "the earlier read is untouched"
        );
    }

    #[test]
    fn a_run_that_said_nothing_is_recognised() {
        // A well-formed stream carrying no prose, no tools and no tokens: the worker ran and
        // did nothing, which every other signal reports as success.
        assert!(StreamActivity::default().produced_nothing());
        let silent = StreamActivity {
            lines: 9,
            usage: Some(StreamUsage {
                input_tokens: Some(0),
                output_tokens: Some(0),
                cost_usd: None,
            }),
            ..StreamActivity::default()
        };
        assert!(silent.produced_nothing());

        // Any one of the three means it did something.
        let spoke = StreamActivity {
            assistant_text: "ok".into(),
            ..StreamActivity::default()
        };
        assert!(!spoke.produced_nothing());
        let worked = StreamActivity {
            tool_calls: vec![ToolCall {
                name: "read".into(),
                failed: false,
            }],
            ..StreamActivity::default()
        };
        assert!(!worked.produced_nothing());
        let spent = StreamActivity {
            usage: Some(StreamUsage {
                input_tokens: Some(12),
                output_tokens: Some(1),
                cost_usd: None,
            }),
            ..StreamActivity::default()
        };
        assert!(!spent.produced_nothing());
    }

    #[test]
    fn a_summary_assembled_by_hand_counts_from_its_list() {
        // Fixtures and tests set the list without the counters. Reporting zero for those
        // would be wrong, and silently so.
        let activity = StreamActivity {
            tool_calls: vec![
                ToolCall {
                    name: "read".into(),
                    failed: false,
                },
                ToolCall {
                    name: "bash".into(),
                    failed: true,
                },
            ],
            ..StreamActivity::default()
        };
        assert_eq!(activity.tool_calls(), 2);
        assert_eq!(activity.failed_tools(), 1);
        assert!(!activity.calls_truncated());
    }

    #[test]
    fn evidence_result_parses_the_documented_schema_and_refuses_other_shapes() {
        use super::{EvidenceResult, VerifierVerdict};
        let good = serde_json::json!({
            "verdict": "pass",
            "evidence": ["python3 -m unittest: 4 passed", "  extra\n  spaces  "],
            "unevaluated": [],
            "confidence": 0.92,
            "not_asked_for": "ignored"
        });
        let result = EvidenceResult::parse(&good).expect("valid result");
        assert_eq!(result.verdict, VerifierVerdict::Pass);
        assert_eq!(
            result.evidence,
            ["python3 -m unittest: 4 passed", "extra spaces"]
        );
        assert!(result.unevaluated.is_empty());
        assert!((result.confidence - 0.92).abs() < 1e-6);
        assert!(result.summary().contains("pass verdict"));
        // Fail parses too.
        let fail = serde_json::json!({"verdict":"fail","evidence":["x"],"unevaluated":["y"],"confidence":0});
        assert_eq!(
            EvidenceResult::parse(&fail).map(|r| r.verdict),
            Some(VerifierVerdict::Fail)
        );
        for bad in [
            serde_json::json!({"verdict":"maybe","evidence":[],"unevaluated":[],"confidence":0.5}),
            serde_json::json!({"verdict":"pass","evidence":[],"unevaluated":[],"confidence":1.5}),
            serde_json::json!({"verdict":"pass","evidence":[1],"unevaluated":[],"confidence":0.5}),
            serde_json::json!({"verdict":"pass","evidence":[],"unevaluated":[],"confidence":"high"}),
            serde_json::json!({"verdict":"pass","evidence":[],"confidence":0.5}),
            serde_json::json!([]),
        ] {
            assert!(EvidenceResult::parse(&bad).is_none(), "{bad}");
        }
        // Lists and items are bounded on the way in and again on projection.
        let long = "z".repeat(super::VERIFIER_EVIDENCE_ITEM_CHARS * 2);
        let many: Vec<&str> = (0..40).map(|_| long.as_str()).collect();
        let oversized = serde_json::json!({
            "verdict":"fail",
            "evidence": many,
            "unevaluated": many,
            "confidence": 0.7
        });
        let result = EvidenceResult::parse(&oversized).expect("bounded, not refused");
        assert_eq!(result.evidence.len(), super::VERIFIER_EVIDENCE_MAX_ITEMS);
        assert!(result.evidence[0].chars().count() <= super::VERIFIER_EVIDENCE_ITEM_CHARS);
        assert!(result.unevaluated[0].ends_with('…'));
    }
}
