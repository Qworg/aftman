//! The parts of `pi --mode rpc` the supervisor has to answer, not just read.
//!
//! The stream decoder ([`crate::output::StreamDecoder`]) turns pi's stdout into readable lines
//! and an activity summary. A few RPC records also ask something of the client, and an
//! unanswered one stalls the session. They are tracked here, kept out of the decoder proper,
//! and acted on by [`crate::subprocess::SubprocessWorker`], which owns the input channel.
//!
//! **Extension dialogs.** pi's RPC extension-UI protocol (`docs/rpc-extension-ui.md` in pi
//! 1.8.0) has two kinds of `extension_ui_request`: *dialog* methods — `select`, `confirm`,
//! `input`, `editor` — which "block until the client sends back an `extension_ui_response`
//! on stdin with the matching `id`", and *fire-and-forget* methods (`notify`, `setStatus`,
//! `setWidget`, `setTitle`, `set_editor_text`), which expect no answer. No person is attached
//! to a subprocess worker, so a dialog would wait for an answer that never comes and hold the
//! run until `worker_timeout`. Each dialog is therefore answered with pi's documented
//! cancellation, `{"type":"extension_ui_response","id":"<id>","cancelled":true}` ("Dismiss any
//! dialog method. The extension receives `undefined` (for select/input/editor) or `false` (for
//! confirm)"), and the worker's output says it happened. Fire-and-forget methods are left
//! alone. See `docs/04-workers.md` §3.2.
//!
//! **Steers at the settle.** A steer is written with an id, and pi's `response` repeats it.
//! pi queues a steer whenever it arrives, also after the agent has settled, when nothing will
//! ever take it from the queue — and the session is closed at the settle. So the answer is read
//! against the stream's order: a steer pi acknowledged *after* `agent_settled` was not
//! delivered and will not be. One acknowledged just before, that pi nevertheless settled
//! without taking (its `agent_settled` handlers run after its last look at the queue), shows as
//! a non-empty steering queue in the last `queue_update` before the settle; that is logged as
//! undelivered.

use serde_json::Value;

/// How pi answered one steer, read in stream order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SteerVerdict {
    /// Queued while the agent was still running: accepted, delivery not confirmed.
    Queued,
    /// Queued after `agent_settled`: nothing will take it from the queue.
    QueuedAfterSettle,
    /// An input handler consumed it; it never reached the agent's queue.
    Handled,
    /// `success: false`, with pi's reason (bounded).
    Refused(String),
}

/// The most steer answers held before the pump collects them. Only answers to steers being
/// waited on are held at all ([`RpcTracker::await_steers`]), and steers are written one at a
/// time and bounded by policy; this only caps what a misbehaving stream can make us hold.
const MAX_STEER_ANSWERS: usize = 16;

/// The most of a pi error or a queued message that is kept.
const REASON_CHARS: usize = 200;

/// The `extension_ui_request` methods that block the session until they are answered.
pub const DIALOG_METHODS: [&str; 4] = ["select", "confirm", "input", "editor"];

/// The most dialogs one session gets answered. A session asking for more is not going to be
/// rescued by more answers, and each one is a write and a line of output: past this, dialogs
/// are recorded once and left unanswered (pi resolves one that carries a `timeout` itself;
/// one that does not waits for `worker_timeout`, as any stalled worker does).
pub const MAX_DIALOG_ANSWERS: usize = 32;

/// The longest dialog id that is echoed back. pi's ids are UUIDs; anything much longer is not
/// one, and a truncated id would not match.
const MAX_ID_CHARS: usize = 128;

/// The most of a dialog's title that reaches the log.
const TITLE_CHARS: usize = 120;

/// An extension dialog to cancel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Dialog {
    /// pi's id for it, to echo back.
    pub id: String,
    /// `select`, `confirm`, `input` or `editor`.
    pub method: String,
    /// Its title, as one bounded line.
    pub title: String,
}

impl Dialog {
    /// The log line once the cancellation has been written. Not before: the worker's output
    /// is evidence a model reads, and it must not state an action that did not happen.
    #[must_use]
    pub fn cancelled_line(&self) -> String {
        format!(
            "⚠ an extension asked to {} \"{}\"; no one is attached to answer, so aftman \
             cancelled it",
            self.method, self.title
        )
    }

    /// The log line when the cancellation could not be written.
    #[must_use]
    pub fn unanswered_line(&self, why: &str) -> String {
        format!(
            "⚠ an extension asked to {} \"{}\"; it could not be answered: {why}",
            self.method, self.title
        )
    }
}

/// What the decoder has seen of the RPC protocol that needs acting on.
#[derive(Debug, Default)]
pub struct RpcTracker {
    /// Dialogs waiting to be cancelled, drained by the pump. Never more than
    /// [`MAX_DIALOG_ANSWERS`] over a session.
    dialogs: Vec<Dialog>,
    /// Dialog requests seen, answered or not.
    dialogs_seen: usize,
    /// Answers to steers, by id, drained by the pump. Only to ids in `awaited_steers`.
    steer_answers: Vec<(String, SteerVerdict)>,
    /// The ids of the steers written and still waiting for pi's answer, as the pump last
    /// gave them. An answer to any other id is not to anything aftman is waiting on.
    awaited_steers: std::collections::HashSet<String>,
    /// pi's steering queue as its last `queue_update` gave it: its length, and the first
    /// message (bounded) for the log.
    steering_queue: (usize, String),
}

impl RpcTracker {
    /// The steers now waiting for pi's answer. Set before each chunk is decoded: a steer is
    /// registered before it is written, and pi answers only after reading it, so its answer
    /// is never in a chunk read before the steer was registered.
    pub fn await_steers(&mut self, ids: std::collections::HashSet<String>) {
        self.awaited_steers = ids;
    }

    /// A `response` to a `steer`. `settled` is whether `agent_settled` came before it.
    pub fn steer_response(&mut self, event: &Value, settled: bool) {
        // An answer without an id is not to anything aftman sent: every steer carries one.
        let Some(id) = event.get("id").and_then(Value::as_str) else {
            return;
        };
        // Filtered before the cap, not after: the agent can write into pi's stdout, and
        // answers to ids nobody is waiting for must not fill the cap ahead of pi's real one.
        if !self.awaited_steers.contains(id) {
            return;
        }
        let verdict = if event.get("success").and_then(Value::as_bool) == Some(true) {
            match event
                .get("data")
                .and_then(|data| data.get("disposition"))
                .and_then(Value::as_str)
            {
                Some("handled") => SteerVerdict::Handled,
                _ if settled => SteerVerdict::QueuedAfterSettle,
                _ => SteerVerdict::Queued,
            }
        } else {
            SteerVerdict::Refused(
                event
                    .get("error")
                    .and_then(Value::as_str)
                    .map_or_else(|| "no reason given".to_owned(), one_line_reason),
            )
        };
        if self.steer_answers.len() < MAX_STEER_ANSWERS {
            self.steer_answers.push((id.to_owned(), verdict));
        }
    }

    /// A `queue_update`: pi's whole current queues.
    pub fn queue_update(&mut self, event: &Value) {
        let steering = event.get("steering").and_then(Value::as_array);
        let length = steering.map_or(0, Vec::len);
        let first = steering
            .and_then(|queue| queue.first())
            .and_then(Value::as_str)
            .map(one_line_reason)
            .unwrap_or_default();
        self.steering_queue = (length, first);
    }

    /// `agent_settled`. Returns the line to log if guidance was left in pi's queue.
    pub fn settled(&mut self) -> Option<String> {
        let (length, first) = &self.steering_queue;
        (*length > 0).then(|| {
            format!(
                "✗ the agent settled with {length} steering message(s) it had not taken; pi \
                 will not deliver them (first: \"{first}\")"
            )
        })
    }

    /// The steer answers read since the last call.
    pub fn take_steer_answers(&mut self) -> Vec<(String, SteerVerdict)> {
        std::mem::take(&mut self.steer_answers)
    }

    /// An `extension_ui_request`. A dialog that can be answered is queued, and its line is
    /// logged by whoever answers it ([`Dialog::cancelled_line`]); this returns a line only
    /// for a dialog that will not be answered at all.
    pub fn extension_ui_request(&mut self, event: &Value) -> Option<String> {
        let method = event.get("method").and_then(Value::as_str)?;
        if !DIALOG_METHODS.contains(&method) {
            // Fire-and-forget: no answer is expected, and none is sent.
            return None;
        }
        self.dialogs_seen += 1;
        let title = event
            .get("title")
            .and_then(Value::as_str)
            .map(one_line)
            .unwrap_or_default();
        if self.dialogs_seen > MAX_DIALOG_ANSWERS {
            // Said once, then silent: a flood must not become a flood of log lines.
            return (self.dialogs_seen == MAX_DIALOG_ANSWERS + 1).then(|| {
                format!(
                    "⚠ an extension asked for more than {MAX_DIALOG_ANSWERS} dialogs; aftman \
                     no longer answers them, and one that waits for an answer stalls the session"
                )
            });
        }
        let id = event
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty() && id.chars().count() <= MAX_ID_CHARS);
        let Some(id) = id else {
            return Some(format!(
                "⚠ an extension asked to {method} \"{title}\" with no usable id; it cannot be \
                 answered"
            ));
        };
        self.dialogs.push(Dialog {
            id: id.to_owned(),
            method: method.to_owned(),
            title,
        });
        None
    }

    /// The dialogs to cancel, oldest first.
    pub fn take_dialogs(&mut self) -> Vec<Dialog> {
        std::mem::take(&mut self.dialogs)
    }
}

/// pi's documented answer that dismisses a dialog.
#[must_use]
pub fn cancel_dialog(id: &str) -> String {
    serde_json::json!({"type": "extension_ui_response", "id": id, "cancelled": true}).to_string()
}

/// A title as one bounded line, with control characters removed.
fn one_line(text: &str) -> String {
    bounded_line(text, TITLE_CHARS)
}

/// A reason or a queued message as one bounded line.
fn one_line_reason(text: &str) -> String {
    bounded_line(text, REASON_CHARS)
}

fn bounded_line(text: &str, chars: usize) -> String {
    text.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .take(chars)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{Dialog, MAX_DIALOG_ANSWERS, MAX_STEER_ANSWERS, SteerVerdict, cancel_dialog};
    use crate::output::StreamDecoder;
    use aftman_core::job::WorkerKind;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    fn request(id: &str, method: &str) -> String {
        format!(
            r#"{{"type":"extension_ui_request","id":"{id}","method":"{method}","title":"Allow?"}}"#
        )
    }

    fn decode(stream: &str) -> (Vec<String>, Vec<Dialog>) {
        let mut decoder = StreamDecoder::new(WorkerKind::Pi);
        let mut lines = Vec::new();
        decoder.push(stream, &mut |line| lines.push(line.to_owned()));
        (lines, decoder.take_dialogs())
    }

    #[test]
    fn dialogs_are_queued_for_cancelling_and_fire_and_forget_is_not() {
        let stream: String = [
            request("a", "select"),
            request("b", "confirm"),
            request("c", "input"),
            request("d", "editor"),
            request("e", "notify"),
            request("f", "setStatus"),
            request("g", "setWidget"),
            request("h", "setTitle"),
            request("i", "set_editor_text"),
        ]
        .map(|line| line + "\n")
        .concat();
        let (lines, dialogs) = decode(&stream);
        let ids: Vec<&str> = dialogs.iter().map(|dialog| dialog.id.as_str()).collect();
        assert_eq!(ids, vec!["a", "b", "c", "d"]);
        // The line is written by whoever answers, once it has: nothing at decode.
        assert!(lines.is_empty(), "{lines:?}");
        let line = dialogs[1].cancelled_line();
        assert!(line.contains("confirm \"Allow?\""), "{line}");
        assert!(line.contains("cancelled"), "{line}");
        let line = dialogs[1].unanswered_line("the session's input is closed");
        assert!(!line.contains("cancelled"), "{line}");
    }

    #[test]
    fn the_recorded_session_asks_nothing_that_needs_an_answer() {
        // pi 1.8.0 with its usual extensions: `setStatus` and `setWidget` only.
        let recorded = include_str!("../tests/fixtures/pi/rpc-steer.jsonl");
        let (_, dialogs) = decode(recorded);
        assert!(dialogs.is_empty(), "{dialogs:?}");
    }

    #[test]
    fn the_recorded_steer_was_taken_before_the_settle() {
        // pi 1.8.0: `queue_update` with the steer, the `queued` answer, the steer taken at the
        // next turn (`queue_update` empty), and only then `agent_settled`. Nothing undelivered.
        // The recorded steer carried no id, so its answer correlates with nothing aftman sent.
        let recorded = include_str!("../tests/fixtures/pi/rpc-steer.jsonl");
        let mut decoder = StreamDecoder::new(WorkerKind::Pi);
        let mut lines = Vec::new();
        decoder.push(recorded, &mut |line| lines.push(line.to_owned()));
        assert!(decoder.session_end().is_some());
        assert!(decoder.take_steer_answers().is_empty());
        assert!(
            !lines.iter().any(|line| line.contains("had not taken")),
            "{lines:?}"
        );
    }

    #[test]
    fn a_steer_answer_is_read_against_the_settle() {
        let answer = |id: &str| {
            format!(
                r#"{{"id":"{id}","type":"response","command":"steer","success":true,"data":{{"disposition":"queued"}}}}"#
            )
        };
        let stream = format!(
            "{}\n{}\n{}\n",
            answer("steer-1"),
            r#"{"type":"agent_settled","aborted":false}"#,
            answer("steer-2"),
        );
        let mut decoder = StreamDecoder::new(WorkerKind::Pi);
        decoder.await_steers(["steer-1", "steer-2"].map(str::to_owned).into());
        decoder.push(&stream, &mut |_| {});
        assert_eq!(
            decoder.take_steer_answers(),
            vec![
                ("steer-1".to_owned(), SteerVerdict::Queued),
                ("steer-2".to_owned(), SteerVerdict::QueuedAfterSettle),
            ]
        );
    }

    #[test]
    fn only_answers_to_awaited_steers_are_held_so_junk_cannot_fill_the_cap() {
        let answer = |id: &str, success: bool| {
            format!(
                r#"{{"id":"{id}","type":"response","command":"steer","success":{success},"error":"no"}}"#
            )
        };
        let mut stream: String = (0..MAX_STEER_ANSWERS * 4)
            .map(|n| answer(&format!("junk-{n}"), true) + "\n")
            .collect();
        stream.push_str(&(answer("steer-real", false) + "\n"));
        let mut decoder = StreamDecoder::new(WorkerKind::Pi);
        decoder.await_steers(["steer-real".to_owned()].into());
        decoder.push(&stream, &mut |_| {});
        assert_eq!(
            decoder.take_steer_answers(),
            vec![(
                "steer-real".to_owned(),
                SteerVerdict::Refused("no".to_owned())
            )]
        );
        // Nothing is waiting: nothing is held.
        decoder.await_steers(std::collections::HashSet::new());
        decoder.push(&stream, &mut |_| {});
        assert!(decoder.take_steer_answers().is_empty());
    }

    #[test]
    fn a_flood_of_dialogs_is_bounded_in_answers_and_in_log_lines() {
        let stream: String = (0..10_000)
            .map(|n| request(&format!("id-{n}"), "confirm") + "\n")
            .collect();
        let (lines, dialogs) = decode(&stream);
        assert_eq!(dialogs.len(), MAX_DIALOG_ANSWERS);
        assert_eq!(lines.len(), 1, "one line to say so: {lines:?}");
        assert!(lines[0].contains("no longer answers"));
    }

    #[test]
    fn a_dialog_without_a_usable_id_is_not_answered() {
        let long = "x".repeat(500);
        let stream = format!(
            "{}\n{}\n{}\n",
            r#"{"type":"extension_ui_request","method":"confirm","title":"t"}"#,
            r#"{"type":"extension_ui_request","id":7,"method":"confirm","title":"t"}"#,
            request(&long, "confirm"),
        );
        let (lines, dialogs) = decode(&stream);
        assert!(dialogs.is_empty(), "{dialogs:?}");
        assert_eq!(lines.len(), 3, "{lines:?}");
        assert!(lines.iter().all(|line| line.contains("cannot be answered")));
    }

    #[test]
    fn a_title_reaches_the_log_as_one_bounded_line() {
        let title = format!("line one\nline two\u{1b}[31m{}", "y".repeat(1000));
        let event = serde_json::json!({
            "type": "extension_ui_request", "id": "a", "method": "select", "title": title
        });
        let (_, dialogs) = decode(&format!("{event}\n"));
        let line = dialogs
            .first()
            .map(Dialog::cancelled_line)
            .unwrap_or_default();
        assert!(!line.is_empty());
        assert!(!line.contains('\n') && !line.contains('\u{1b}'), "{line:?}");
        assert!(line.chars().count() < 400, "{line:?}");
    }

    #[test]
    fn the_cancellation_is_pis_documented_shape() -> TestResult {
        let answer: serde_json::Value = serde_json::from_str(&cancel_dialog("uuid-3"))?;
        assert_eq!(
            answer,
            serde_json::json!({"type": "extension_ui_response", "id": "uuid-3", "cancelled": true})
        );
        assert!(
            !cancel_dialog("a\"\nb").contains('\n'),
            "one line per record"
        );
        Ok(())
    }
}
