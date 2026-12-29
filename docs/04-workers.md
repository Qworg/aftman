# 04 — Workers

A worker is a coding agent that aftman supervises. Aftman never edits code; it starts an agent,
watches it, and intervenes.

All backends implement one small trait. There is no inheritance, no adapter hierarchy, and no
per-agent types leaking into the runtime.

```rust
#[async_trait]
pub trait Worker: Send + Sync {
    fn kind(&self) -> WorkerKind;
    fn supports_steering(&self) -> bool;
    fn artifact_ref(&self) -> Option<String> { None }

    async fn run(&self, ctx: WorkerCtx, emit: WorkerEventSink) -> Result<WorkerOutcome>;
    async fn steer(&self, message: &str) -> Result<SteerOutcome>;
    async fn terminate(&self, reason: TerminateReason) -> Result<()>;
}
```

## 1. Backends at a glance

| Backend | Selection | Transport | Live steering | Non-interactive permissions | Verified against |
| --- | --- | --- | --- | --- | --- |
| `pi` | `--worker pi` | `pi --print --mode json` (one-shot) or `pi --mode rpc` (steerable) | **Yes** (RPC), gated behind `doctor --probe-workers` — see §12 | no sandbox flag — see §8.1 | pi 1.3.0 and 1.8.0 (one-shot); pi 1.8.0 (RPC, with a steer) |
| `agy` | `--worker agy` | `agy --print="…" --output-format stream-json` | No | `--sandbox` | agy 1.4.2; agy 1.5.25 (failed runs, `--conversation` resume) |
| `claude` | `--worker claude` | `claude -p --output-format stream-json` | No (resume only) | `--permission-mode` / `--permission-prompts` | claude 2.1.299; claude 2.1.340 (a failed run, `--resume`) |
| `generic` | `--worker generic --cmd …` | operator-supplied argv template | No | operator's responsibility | — |
| `herdr-pane` | `--worker herdr:pane --kind <agent>` | drives a herdr pane + recognized agent | **Yes** (`agent prompt`) | passed to `claude`/`agy`/`pi`, otherwise `interactive` only (§10) | herdr 0.9.5 |
| one of the above | `--worker auto` | `pi`, `agy` or `claude`, chosen from the operator's list — see §14 | No | as the backend chosen | — |
| `simulated` | tests / `aftman demo` | in-process | Yes (synthetic) | n/a | — |

`aftman doctor` reports each backend's availability and version. A backend whose binary is missing
is a startup error with the exact binary name and an install hint, not a mid-run surprise.

Versions verified on 2026-10-20 by `aftman doctor --probe-workers` and a supervised live run
(`docs/live/2026-10-20/`), one-shot modes only. The later versions are those of the recordings made
on 2026-12-08 (`crates/aftman-workers/tests/fixtures/README.md`): a failed run per backend, a
resumed session for `agy` and `claude`, and a `pi --mode rpc` session with a steer. `pi --mode rpc`
is still verified per machine by the probe before `--steer` may use it (§12).
A third live validation on 2026-12-08 (`docs/live/2026-12-08/`) parsed pi 1.8.0, agy 1.5.27 and
claude 2.1.340, verified `pi --mode rpc`, and finished supervised runs of `pi --steer` and `agy`;
`claude` under `sandboxed` cannot run shell commands, so it cannot run a job's tests (§8.1).
`aftman doctor` re-checks every flag these backends pass against the installed CLI's `--help`,
deriving the list from the argv the backend builds — for a coding worker and for a verifier, so
a flag only one of them passes is checked too (`backends::preflight_flags`) — so drift shows up
before a run does.

**`pi`'s model matters as much as its version.** One model answered with `content: []` and
`"totalTokens": 0`: a well-formed stream containing no prose and no tool calls, so the worker "ran"
and did nothing while exiting 0. If a `pi` run produces no output, check the model before the
backend — `--model deepseek/deepseek-flash` was verified working against pi 1.3.0, and the
default model worked too on 2026-10-20, so it is the *model* rather than the version that
decides.

**The agent's own tooling can write to the tree.** The live validations found a
`.pi-lens-probe-home/` directory left in the repository after `pi` runs, so a job that said "change
nothing else" could not complete — the tree really did change, and the agent usually said so
itself. The root cause is the `pi-lens` extension: it redirects its log directory to
`<cwd>/.pi-lens-probe-home` only when the working directory is under `os.tmpdir()`, or in a
`.claude/worktrees/` worktree, or when `PILENS_PROBE=1` is set. It bit the live validations
because they used throwaway repositories under `/tmp`; a repository elsewhere, with that variable
unset, is not affected. Where it does apply it is a fact about the job and the agent's
environment, not a supervisor defect.

## 2. One-shot vs. steerable

The distinction that matters is whether the agent can accept mid-turn input.

- **Steerable** backends keep a live input channel. Policy may choose `Steer`, and the runtime
  delivers a message into the running turn.
- **Non-steerable** backends declare `supports_steering = false`. Policy *never attempts delivery*
  and degrades to `stop`/`retry`. This is not a limitation to be papered over: an honest `False`
  is better than a `Steer` that silently does nothing.

  Concretely, as built: the built-in rules that would steer (`core.worker-health:stuck` /
  `:off-track`, `repository.instructions:drift`) propose `Stop` with the same reason instead
  (`docs/05-responsibilities.md` §6.5); the run parks in `Stopped`; the next cycle
  `core.completion:retry-stopped` proposes `Retry` ("retrying the stopped worker"). With
  `--resume-on-retry` and a backend that can resume (`claude`, `agy`), that retry continues the
  stopped worker's session and its new turn carries the `Stop`'s reason as guidance (§2.1) —
  the "stop, then resume with guidance" of §5. Without it, the retry is a fresh worker with the
  code mission. **No policy change was needed for this**: the decision (stop, then retry) is
  policy's as before, and the runtime only carries out the `Retry` it selected. The one policy
  edit is the wording of `retry-stopped`'s reason, which said "with a fresh agent" and is no
  longer always true. A *declarative* rule with `propose = "steer"` is different: on a
  non-steerable backend it is suppressed (`CapabilityUnavailable`, recorded in
  `DIRECTIVE_SELECTED`), not turned into a `Stop` — policy will not stop a worker a rule author
  only asked to steer.

`aftman doctor` prints the matrix above for the configured backend so the operator knows what
supervision they actually have.

### 2.1 Resuming on a retry (`--resume-on-retry`)

`claude` and `agy` keep a session that a later run of the CLI can continue (§4, §5). With
`--resume-on-retry` (or `[workers] resume_on_retry = true` in `config.toml`; **off by default**,
because a retry with the whole earlier context tends to repeat the same mistake;
[07-surfaces.md §4](07-surfaces.md)), the coding worker a `Retry` starts continues the session of
the worker it replaces.

**Policy is unchanged.** Whether there is a retry is policy's decision, as before; the setting is
read only by the runtime, when it executes the `Retry` policy selected, and it changes *how* the
new worker starts, never whether one does (`runtime::retry_session`, a pure function).

**Which session.** The one of the worker the retry replaces — the run's most recent worker, after
a superseded one has been stopped and reaped — and only if all of these hold, checked in this
order, each failure recorded as the reason (`FreshStart`):

| Reason a retry starts fresh | When |
| --- | --- |
| `disabled` | `--resume-on-retry` is off |
| `backend_cannot_resume` | the backend keeps no session aftman can continue (`Worker::can_resume` is false: `pi`, which runs `--no-session`; `generic`; the simulation) |
| `no_previous_worker` | nothing ran before the retry |
| `previous_was_verifier` | the worker it replaces was a verifier. A verifier's session is never continued — it is not the coding session — and the coding session before it is not reached for either: that turn ended before the tree was judged |
| `different_backend` | the worker it replaces ran on another backend |
| `no_session_id` | that worker reported no session id `activity::is_valid_session_id` accepts (§5) |

Sessions are never continued across runs: the candidates are one run's workers.

**What the resumed worker is sent.** Not the code mission again: the session already holds the
job and everything the previous turn did, and restating the task as if new invites the agent to
start over as it did before. The mission is a new turn (`runtime::resume_mission`), stored
verbatim like every mission:

```text
Your previous turn in this session has ended, and the supervisor is continuing the session
with this one.

Why: <the Retry's reason, one line, at most 500 characters>
Guidance: the supervisor stopped your previous turn because: <the Stop's reason>. Take that
into account in this one.

The job has not changed; it is repeated below. Before you continue, look at the repository at
<path> as it is now: do not assume that what your previous turn changed or ran is still in
place, and do not repeat an approach that has not worked.

## Job
<the job, verbatim>

## Worker contract
You are being supervised. Report progress through normal tool use and output.
Do not claim a test passed unless you ran it in this turn.
```

The opening line says the previous turn *has ended*, not that the supervisor ended it: a
retry also follows a worker that finished or failed on its own. The `Guidance` line is there
only when the directive applied just before the retry was a `Stop` **that ended the worker while
it was running** (`runtime::resume_mission`'s `stopped_because`, from the loop's
`stopped_running`): the worker's record went from running to `Stopped` in applying it. A `Stop`
that found the worker already finished — policy decided from a view in which it was running —
or found no worker at all ended no turn, and the line is left out rather than say it did. For a
non-steerable backend that `Stop` is what a `Steer` became (§2), and its reason is the message
the steer would have delivered. Both reasons are policy's own text (a rule's), never worker
output, and each is flattened to one line and held to 500 characters. The contract says *turn*, not
*session*: in a resumed session, an earlier turn's test run is in the agent's history and is not
evidence about the tree now. A retry that starts fresh is sent the code mission (§3.3), as before.

**How it is recorded.** `WorkerRecord::resume` and the `WorkerStarted` event's `resume` field carry
a `RetryContinuity` for every coding worker a `Retry` starts — `resumed` with the worker it
continued (`from`), or `fresh` with the reason — and are absent for every other worker. The
backend's **session id is not recorded with it**: it is an argument for the CLI, not evidence. It
lives only on the earlier worker's `activity` (never projected into anything a model sees, §5),
reaches the new worker as `WorkerCtx::resume`, and is checked again by the argv builder before it
becomes an argument (`backends::resume_id`), which also refuses one for a verifier.

**Not verified live:** the recordings resume a session that ended normally. A worker policy
stopped was interrupted mid-turn (`SIGINT`, then the group killed after the grace); whether each
CLI resumes such a session cleanly is not recorded. If it does not, the resumed worker fails like
any other, and a later retry of it starts fresh unless that failed worker reported a session id
of its own.

## 3. `pi`

Two modes, chosen automatically by whether steering is enabled for the run.

### 3.1 One-shot

```bash
pi --print --mode json --no-session -- <mission>
```

- `--mode json` writes **JSONL session events** on stdout (session header, `agent_start`,
  `message_update`, `tool_execution_*`, `turn_end`, `agent_end`, `agent_settled`).
- This is structured *progress*, not a constrained model output. Aftman parses it for tool
  activity, token usage, and the final assistant text
  (`aftman_workers::output::StreamDecoder`), and the log gets the agent's words and tool names
  rather than the envelopes; it does **not** treat any field as trusted evidence. See §7.
- `pi` reports usage on each assistant `message_end`, **per model request**, not as a running
  total (the recorded 1.8.0 run's two requests: 18 538 then 196 input tokens), so the run's
  tokens and cost are the sum over its messages. `claude` and `agy` put a total on their
  `result`, but **not always the run's**: after a resume it is the session's. Recorded on
  agy 1.5.25, `result.usage` is the conversation's total (a resumed run's result said 14 847
  input tokens: the first run's 12 514 plus its own 2 333), so agy's run usage is the sum of its
  finished steps' `usage`, which equals `result.usage` on a first turn; `result.usage` is used
  only when no step reported any and `num_turns` is at most 1. Recorded on claude 2.1.340,
  `result.usage` tokens are the run's but `total_cost_usd` is the session's, so the cost is the
  sum of `model_usage_since_last_result[*].costUSD` (the first run's cost plus the resumed run's
  is the total exactly); a claude without that field (2.1.293) gives only `total_cost_usd`,
  which is the run's on a first run and the session's after a resume. The field present with
  no `costUSD` in it — `{}` on a failed run (`claude/failed-bad-model.jsonl`) — is treated as
  absent, so the total is used, never a sum of nothing (which as a float is `-0.0`).
- The three structured backends agree on almost nothing. `pi` and `claude` envelope events under
  `type`; **`agy` uses `event`**. A decoder that assumed one key produces an empty activity
  summary for the other and reports a busy worker as quiet — a failure that looks like good news,
  which is why it is checked against recorded output rather than `--help` (§12 item 6).
- The decoded summary is recorded on the worker (`WorkerRecord::activity`) and reaches the model as
  `worker_activity`: tool-call and failure counts, the distinct tool names, tokens, cost, the
  backend's own terminal status, its own reason for failing (`terminal_error`, below), and a
  verifier's structured `evidence_result` when the backend returned one. The
  status is a word, and is kept only as one: 1–64 characters of `[A-Za-z0-9_]` (every recorded
  status is), otherwise `unrecognized` (`activity::bound_terminal_status`, applied by the decoder
  and again by the projection). A tool name is the agent's text too: it is flattened to one line
  with no control characters and at most 64 characters (`activity::bound_tool_name`) before it is
  logged as `▸ <name>`, kept, or projected. The
  **counts** are what make a loop visible — a worker repeating one tool with identical results
  changes the count and nothing else — and they keep counting past the retention cap, because a
  long failing run is exactly the one whose count matters. The summary is published while the
  worker is still running, so a loop can be judged before the worker exits.
- **The backend's own failure reason** is kept as `StreamActivity::terminal_error`, from every
  structured backend: `claude`'s `result.result` when `is_error` (and the text of the synthetic
  assistant message carrying an API error, which is the harness speaking and is *not* taken as
  prose); `agy`'s `result.error` when `result.status` is `ERROR`, behind its `finished_reason`
  (`print_timeout: …`) unless that says only `error` — and, when agy gave neither, the fixed
  reason `agy reported status ERROR without a reason`, so a reasonless failure is not read as
  none; and `pi`'s `errorMessage` on an assistant
  message that stopped with `stopReason: "error"` (seen live as a provider's 429; no recording, so
  its test derives the line from a recorded `message_end`), or its reason for refusing the
  mission's `prompt` in RPC mode (§3.2). A later `pi` assistant message that stopped otherwise,
  or a later `claude` `result` that is not `is_error`, clears it: the backend retried, and the
  error was not the last word (its log line stays). It is the
  backend's claim, bounded like any model-reachable text — control sequences removed, flattened to
  one line, at most 500 characters (`activity::TERMINAL_ERROR_CHARS`), and bounded again where
  the observation projects it — and is logged once as `✗ <backend> failed: <reason>`.
- `--mode json` reserves stdout for protocol records, so anything not JSON on stdout is a
  diagnostic and is logged, not parsed.

### 3.2 Steerable (RPC)

```bash
pi --mode rpc --no-session
```

**Gated** until `aftman doctor --probe-workers` has verified it on the machine (§12). The shape is
recorded (`pi/rpc-steer.jsonl`, pi 1.8.0: the mission's `prompt`, a `steer` sent during the first
tool call and answered `queued`, the steer delivered as a user message on the next turn, and
`agent_settled`), and the decoder is tested on it; the probe is what checks the `pi` actually
installed. The session also carries `extension_ui_request` (an extension's `setStatus` /
`setWidget`, whose status text holds terminal colour codes) and `queue_update`; neither is agent
activity, and neither is rendered or counted as unparsed.

Long-lived; stdin is a JSONL command channel, stdout is JSONL responses and events. Verified
commands relevant to supervision:

| Command | Purpose |
| --- | --- |
| `{"id":"1","type":"prompt","message":"<mission>"}` | Start the work |
| `{"id":"steer-<uuid>","type":"steer","message":"<msg>"}` | Queue guidance into the running agent; the id, random and unguessable, is repeated in pi's answer |
| `{"type":"follow_up","message":"<msg>"}` | Queue work for after the current run |
| `{"type":"abort"}` | Stop the current turn |
| `{"type":"get_state"}` | Session id, model, working directory |
| `{"type":"get_messages"}` | Transcript for evidence |

Steering semantics, quoted from the RPC reference: a steer is *"delivered after the current
assistant turn finishes executing its tool calls, before the next LLM call."* The response is
`{"success":true,"data":{"disposition":"queued"}}`.

**Honesty rule:** `disposition: queued` means *accepted*, not *delivered*, and the reference
explicitly does not guarantee the message stays queued. Therefore:

```rust
SteerOutcome::Queued          // pi accepted it; delivery is not confirmed
SteerOutcome::Delivered       // only for backends that acknowledge delivery
SteerOutcome::Rejected(reason)
SteerOutcome::Unsupported
```

**A steer at the settle.** pi queues a steer whenever it reads one — also after the agent has
settled, when nothing will take it from the queue (pi 1.8.0 `AgentSession._queueSteer`), and the
session is closed at the settle. So `steer()` does not report `Queued` when the write succeeds:
it waits (at most 5 s, `STEER_ACK_TIMEOUT`) for pi's `response` carrying the steer's id, and
reads it in stream order:

| pi's answer | Outcome |
| --- | --- |
| `success: true`, `queued`, before `agent_settled` | `Queued` |
| `success: true`, `queued`, after `agent_settled` | `Rejected` ("the agent had already settled …") |
| `success: true`, `handled` (an input handler consumed it) | `Rejected` |
| `success: false` | `Rejected` with pi's error |
| none, and the session settled, its leader exited, or its stream ended | `Rejected` (not delivered) — the leader exiting counts even while a `setsid` descendant still holds stdout open |
| none within 5 s, session still running | `Queued` (written, unacknowledged; logged) |

A steer requested once the stream has said `agent_settled` is refused without being written.
One race is left that no answer can show: pi answers `queued` while the agent is still running,
then settles without taking the steer (its `agent_settled` extension handlers run after its last
look at the queue). `Queued` was true when it was said and is not revised; instead the last
`queue_update` before `agent_settled` (pi's whole steering queue) is checked, and a non-empty
queue puts a line in the worker's output — *"the agent settled with N steering message(s) it
had not taken; pi will not deliver them"* — so a person and a model judging the worker both see
the guidance was lost. Queued still never means delivered.

**These verdicts are advisory.** They are read from pi's stdout, which the agent's own tools can
write to (a `bash` call can reach `/proc/$PPID/fd/1`). The steer id is a random v7 uuid, so the
agent cannot address an answer to a steer it has not seen, and only the first answer to an id
counts. Answers to ids no steer is waiting on are dropped as they are read, before the cap on
held answers (16) applies: an earlier revision capped first, so a flood of answers with junk ids
in the same read as pi's real `success: false` pushed the real one out, and the steer waited out
its 5 s to be reported `Queued` (or, with the session ending, `Rejected` without pi's reason)
(`junk_steer_answers_cannot_push_out_the_real_one`). A worker that forges `agent_settled` or a `queue_update` can still make its steer
read as `Rejected` or its queue as undelivered. A verdict therefore only does accounting — the
steer budget, the record, a line in the log — and decides nothing on its own; like everything a
worker emits, it is not evidence (§7).

`SteerRecord` stores the outcome, the raw response, and the queue depth at send time. Policy may
steer the same worker at most `max_steers_per_worker` times (default 1), because a queue that
never drains is indistinguishable from a stuck worker.

**Ending a session.** An RPC session does not exit when its work is done; it waits for stdin to
close, which is pi's documented orderly shutdown. The stdout decoder watches for `agent_settled`
("Pi will not continue automatically") and the run then closes stdin, so the worker exits and is
reaped like a one-shot one. `agent_end` is deliberately not the signal: pi documents that a retry,
compaction, a steer or follow-up work can follow it. The session also ends when pi's `response`
to the mission's `prompt` is `success: false` or `disposition: "handled"`: pi documents that no
run follows either, so no `agent_settled` will come. That worker ends as a `StreamError` carrying
pi's reason (a bad `--model` is enough to cause it), never as `Completed`. The reason is flattened
to one line with no control characters and held to 200 characters (the last a `…` when cut) before it is logged or kept —
it is written as a log line of its own, and a newline in it would forge the next one — and it is
the activity's `terminal_error` (§3.1) too. A steer sent after the
session settled is `Rejected` ("the agent has settled"), not `Unsupported` — the backend is still
steerable. Before
this, nothing closed stdin and an RPC run could end only at `worker_timeout` or by a policy stop.

The wait for the exit after the close is bounded too, by a close grace of 10 s
(`DEFAULT_CLOSE_GRACE`; the recorded session exited 0.03 s after its close). A session still
alive then has its process group killed, and a line in its output says so. Such a worker is
classified **as if it had exited 0**: `Completed` after `agent_settled`, the `StreamError` above
after a refusal. The agent had said it would not continue; only its shutdown hung, and what the
work amounts to is for the checks to judge, not for an exit status the supervisor caused.

**Extension dialogs.** pi forwards an extension's `ctx.ui` calls as `extension_ui_request`
records (pi's `docs/rpc-extension-ui.md`). The *dialog* methods — `select`, `confirm`, `input`,
`editor` — block the session until the client writes an `extension_ui_response` with the
request's `id`; the fire-and-forget ones (`notify`, `setStatus`, `setWidget`, `setTitle`,
`set_editor_text`) expect nothing. No person is attached to a subprocess worker (a herdr pane
is a different backend, where pi runs in its own TUI), so an unanswered dialog would hold the
run until `worker_timeout`. Each dialog is answered with pi's documented cancellation,

```json
{"type":"extension_ui_response","id":"<id>","cancelled":true}
```

which the extension receives as `undefined` (`select`/`input`/`editor`) or `false`
(`confirm`). The worker's output gets a line naming the method and the title (one line,
bounded) and saying aftman cancelled it, so a person reading the log and a model judging the
worker both see that the agent was refused something it asked for. The line is written only
once the cancellation has been: a dialog that arrives after the input was closed (after the
settle, or an abort) or after the session ended gets *"it could not be answered: …"* instead,
because the output is evidence and must not state an action that did not happen. Fire-and-forget requests
get no answer and no line. Bounded: at most 32 dialogs per session are answered
(`rpc::MAX_DIALOG_ANSWERS`); past that one line says so and the rest are left — a dialog with
a `timeout` resolves itself, one without stalls until `worker_timeout`. An id that is not a
short string cannot be echoed back and is logged, not answered. The recorded pi 1.8.0
session (`pi/rpc-steer.jsonl`) has only `setStatus` and `setWidget`.

`abort` is used for `TerminateReason::Timeout | Cancelled` (a `terminate` for either, and the
worker's own `worker_timeout`): the worker writes `{"type":"abort"}`, then closes stdin, waits
`terminate_grace`, then kills the process group. pi reads its input in order, so the turn is
stopped first and the shutdown the close requests does not wait for it; nothing is signalled
before the kill. If the abort cannot be written — the input is already closed, the session is
shutting down — the interrupt is `SIGINT`, as for every other backend. `Stopped` and
`Superseded` keep `SIGINT`. A session that then exits cleanly is recorded `Terminated` with the
reason, not `Completed`: it ended because it was aborted.

### 3.3 Mission construction

The mission is assembled deterministically and stored verbatim:

```text
<repo preamble>
  You are working in the repository at <abs path>. All commands run there.
  Do not ask for confirmation; complete the work and run the tests.

<job>
  <the free-form job, verbatim>

<worker contract>
  You are being supervised. Report progress through normal tool use and output.
  Do not claim a test passed unless you ran it in this session.
```

The third block exists because the checks read worker output as evidence. Making the contract
explicit does not make output trustworthy (§7) but it makes an honest worker's output more useful.

## 4. `agy`

```bash
agy --print="<mission>" \
    --output-format stream-json \
    --print-timeout <worker_timeout less headroom> \
    --model <model> \
    --effort <low|medium|high|xhigh|max> \
    [--sandbox] [--add-dir <dir>]
```

**The prompt must be attached to the flag.** Verified against `agy 1.3.3`: a bare `--print`
consumes the *next* token as its prompt, so the natural-looking
`agy --print --model x -- "<mission>"` fails immediately with

```text
Error: --print took "--model" as its prompt, so the intended prompt was left as an argument
```

The `--print="<mission>"` form may appear anywhere on the command line; flags may precede or follow
it. This exact failure was caught in design review, and a test asserts that the constructed argv
attaches the mission to `--print`.

Because the mission is a single argv element, it is bounded by the platform's per-argument limit
(128 KiB `MAX_ARG_STRLEN` on Linux). Aftman rejects a mission over 64 KiB rather than letting the
kernel truncate it or the launch fail opaquely.

- `stream-json` emits one JSON object per event; `json` emits a single final object. Aftman uses
  `stream-json` so the output tail exists while the worker is still running.
- `--print` runs a single non-interactive turn. `--print-timeout` bounds it, and aftman passes
  it on every `agy` worker so the CLI and the supervisor agree on the clock rather than fighting.
  **The CLI's limit runs out first:** it is the worker's `worker_timeout` (`WorkerCtx::timeout`)
  less a tenth of it, at most 30 s (`backends::print_timeout`; 2670s for the default 45 min),
  written as Go reads a duration (`2670s`, or `1350ms` below whole seconds). When it expires
  `agy` ends the turn itself: it terminates the background tasks it started, returns the partial
  result, and says why — `result.status: ERROR`, `finished_reason: print_timeout`, exit 3
  (`agy/failed-print-timeout.jsonl`). That is decoded like any failed run: the worker ends
  `Failed` (exit 3), its activity keeps what the turn did, and its `terminal_error` reads
  `print_timeout: print timeout after …`. Had the supervisor's clock run out first, the process
  group would have been killed with nothing said. The supervisor's own limit is unchanged and
  never extended: it stays the backstop for a CLI that does not stop. Without `--print-timeout`,
  agy 1.5.25 waits for its background tasks with no limit of its own (its changelog), so the
  flag also bounds those. `aftman doctor` checks the flag against `--help` with the rest.
- `--json-schema <schema|file>` constrains the **final** result only. `agy` accepts the flag,
  but aftman does not send it to `agy` verifiers yet; the structured verifier mission is built
  for `claude` (§5, §6) and `pi` has no equivalent flag.
- `--conversation <id>` / `--continue` support resume, which is how a `Retry` reuses context when
  the operator enables it (`--resume-on-retry`). Default off: a retry with full context tends to
  repeat the same mistake. Recorded on agy 1.5.25 (`agy/session-first.jsonl`,
  `session-resumed.jsonl`): the id is `conversation_id`, on the `init` event and on `result`, and
  the resumed run reports the same one with `num_turns` 2. The decoder keeps it as
  `StreamActivity::backend_session_id` (an empty `conversation_id`, which an unknown-model failure
  reports, is no id). A resumed worker runs `--conversation <id>` (§2.1).
- `--input-format stream-json` accepts NDJSON turns on stdin. It allows *follow-up* turns but does
  not deliver input mid-turn, so `supports_steering = false`.

## 5. `claude`

```bash
claude -p \
    --output-format stream-json --verbose \
    --permission-mode <acceptEdits|auto|bypassPermissions|manual|dontAsk|plan> \
    --permission-prompts <host|none> \
    --model <model> --effort <level> \
    [--append-system-prompt <text>] [--add-dir <dir>] \
    -- "<mission>"
```

`--permission-mode` and `--permission-prompts` are what make `claude` safe to run headless. Without
them, `-p` mode still routes tool approvals to a prompt that nobody can answer in a daemon, and
the worker hangs in a state indistinguishable from being stuck. Aftman sets
`--permission-mode acceptEdits --permission-prompts none` under the default `sandboxed` posture:
edits are accepted (the work is the point), and anything else that would prompt is **denied**
rather than blocking. See §8.1 for the full posture mapping.

- `-p/--print` is non-interactive; `--output-format stream-json` emits NDJSON.
- `--json-schema <schema>` is available **only with `--print`**. Aftman passes it on verifier
  turns (not coding turns) with the schema in `aftman_core::activity::VERIFIER_JSON_SCHEMA`; the
  final `result` event's `structured_output` is parsed into an `EvidenceResult` and becomes
  evidence in `worker_activity.evidence_result`, never a probability fed to Jev (§6). A malformed
  structured answer is not recorded as a verdict (the log says so) and the verifier's prose still
  stands as its report.
- `--resume <session-id>`, `--continue`, `--fork-session`, and `--session-id` provide session
  continuity. `--bg/--background` starts a detached session and returns an id that can be resumed
  later. Recorded on claude 2.1.340 (`claude/session-first.jsonl`, `session-resumed.jsonl`): the
  id is `session_id` on `system/init` and on `result`, and `--resume` with it continued the
  session under the same id. The decoder keeps it as `StreamActivity::backend_session_id`. A
  resumed worker runs `--resume <id>` before the `--` that the mission still follows (§2.1).
- `--no-session-persistence` is passed to every **verifier** worker (`backends::Turn::verifier`,
  set from `WorkerCtx::task`), so a verifier's session is never written to disk: it is not the
  coding session, nothing may resume it, and it must not pollute the operator's session list. The
  flag is valid only with `-p`, which every `claude` worker runs. A coding worker's session
  persists, because a retry may resume it (§2.1). `agy` has no equivalent: no session-persistence
  switch appears among the flags of the agy 1.5.25 binary (read from the binary, not run), so an
  `agy` verifier's conversation is kept by agy like any other. Aftman never resumes it (§2.1),
  which is the part that matters to supervision; the conversation itself stays in agy's history.
- No mid-turn input channel: `supports_steering = false`. A `Steer` degrades to
  stop-then-resume-with-guidance only if `--resume-on-retry` is enabled; otherwise stop/retry.
  As built for `claude` and `agy` alike: policy's `Stop`, then its `Retry`, and the resumed turn
  carries the `Stop`'s reason (§2, §2.1).

**The backend session id** (`agy`'s `conversation_id`, `claude`'s `session_id`; `pi` runs
`--no-session` and has none) is kept for a later `--resume-on-retry`, which hands it back to the
CLI as an argument (§2.1), and it fails closed: not resuming is safe, resuming the wrong session is not.
The id kept is the **first** the stream names — `claude`'s `system/init`, `agy`'s `init`, which
the CLI writes before the agent has run anything — and only if it is 1–128 characters of
`[A-Za-z0-9_-]` not starting with `-` (`activity::is_valid_session_id`). Every later id must
agree with it (the `result` repeats it). The worker controls stdout once it runs, and a tool can
write a `result` line of its own, so an id that is not plain, or a later id that differs, keeps
**no** id for the rest of the stream, with one log line saying so
(`✗ <backend> reported more than one session id …`); a planted id never replaces the real one.
An empty id (agy's `"conversation_id": ""`, no conversation) is no id. It is persisted on `WorkerRecord::activity` but is supervisor bookkeeping, not evidence: it is
**not** projected into `worker_activity` or the content digest, so no model sees it.

The stdout schema of `stream-json` is verified against a recording
(`crates/aftman-workers/tests/fixtures/claude/print.jsonl`, claude 2.1.293): `system`,
`assistant`, `user`, `result`, with content blocks. `system` and `rate_limit_event` are harness
bookkeeping rather than agent activity and are deliberately not rendered, so a log does not read as
though the agent did something when the CLI was merely signing in. Claude reports
cumulative-input usage per turn rather than a run total, so the last turn's counts are kept and not
summed.

A *failed* claude run is recorded too (`claude/failed-bad-model.jsonl`, claude 2.1.340, `--model`
naming a model that does not exist, exit 1), and it showed that `result.subtype` cannot be trusted
on its own: the run ended `"subtype":"success"` **and** `"is_error":true`, with
`terminal_reason: "api_error"` and `api_error_status: 404`. `is_error: true` wins: the terminal
status is then the subtype only when it is an `error_*` one, and `error` otherwise.

## 6. The verifier is a worker

Verification is not a special code path. It is the same `Worker` implementations running a
different, deterministic mission:

```text
You are an independent verifier. You did not write this code and must not trust
the previous agent's reports.

Repository: <path>
Original job: <job>

1. Inspect the working tree and the change (git status, git diff).
2. Determine what the job actually required.
3. Run the repository's own checks. Record the exact commands and their results.
4. Try to falsify the claim that the job is complete. Prefer a small failing case
   over a broad re-read.
5. Report: PASS or FAIL, the exact evidence, and any requirement you could not evaluate.

Do not modify the repository. Do not fix anything. Report only.
```

Rules:

- the verifier **must not** be the same backend as the coding worker; the runtime enforces this
  (configurable, and the config records the override);
- no verifier runs before a code worker has: there is no work to verify, and a verifier is not
  an attempt at the job (`Invariant::NoWorkAttempted` counts code workers only), so it cannot
  lift that guard on a job no code worker touched (`a_run_never_finishes_on_a_verifier_alone`);
- the verifier runs at most once per state of the code: once a verifier has started, `Verify` is
  not proposed again (`Invariant::VerificationAlreadyRun`) until a later code worker has started
  (`counters.verified_since_code`). Then the verification rule may propose it again under its
  normal conditions, bounded by `max_workers`, so a FAIL, a fix and a PASS can finish. An
  earlier revision allowed one verifier per run: after a FAIL and a fix nothing proposed `Verify`
  again, and the run spent its workers and escalated
  (`after_a_failing_verdict_and_a_fix_the_verifier_runs_again_and_may_finish`). The one
  exception is `verify = "always"`, which refuses every `Finish` until a verifier *completes*:
  a verifier that did not complete may be retried once on the same code
  (`counters.verifiers_since_code`), and a retry that does not complete either is put to a
  person, with the question saying so
  (`a_verifier_that_never_completes_is_retried_once_and_the_run_says_why`), whose `Recheck`
  or `ClaimComplete` to that question authorises one more verifier and whose `Accept` does not
  (an answer to any other question authorises nothing)
  (`recheck_authorises_one_more_verifier_after_its_retry`);
- a verifier that modifies the repository is a policy violation: the runtime fingerprints the
  working tree before the verifier starts and again when it ends
  (`repo_observe::tree_fingerprint`), and a difference is recorded as a `Notification` with
  `code: "verifier_mutated_repo"` naming what changed. The verification is then inconclusive
  rather than a pass: the verifier has **not completed**, whatever it reported
  (`a_verifier_that_modifies_the_repository_is_inconclusive_not_a_pass`). And it is **not
  retried**: the run is put to a person at once (`Invariant::VerifierModifiedRepository`, whatever
  the `verify` policy), with a question naming what the verifier changed. A retry would start
  on the tree as the first verifier left it, so a clean retry would verify, and the run could
  finish over, an edit no code worker made and nobody approved
  (`a_verifiers_edit_is_never_finished_over_by_a_clean_retry`). `Stop` ends the run. Any other
  answer takes the tree as it now is, the verifier's changes included, as the work: a new state
  of the code, so the verifier counters reset as when a code worker starts, and it is verified
  again from the start before the run can finish (`policy::accept_verifier_edit`, `Notification`
  `verifier_edit_accepted`). To reject the changes, revert them before answering. Only an answer
  to that question does this (`Escalation::verifier_edit`). A tree that could not be
  fingerprinted, before or after, also leaves the verifier not completed, recorded as
  `verifier_tree_unverified` with the reason — "nothing changed" is not concluded from "nothing
  could be seen", as for `Invariant::UnobservedRepository` — but it is not known to have been
  written, so it is retried like any verifier that did not complete. Under simulation the repository is
  never read and no fingerprint is taken.

  The fingerprint covers what the observation does — `HEAD` and its branch, the index's entries
  (path, object id, mode, stage and the `assume-unchanged` / `skip-worktree` / `intent-to-add`
  flags; not their stat data, which a verifier's `git status` refreshes, and which a verifier
  could forge), every tracked path, every untracked path that is not ignored, and each path
  inside an untracked directory the walk reports whole (a nested repository) that the
  repository's ignore rules do not exclude, leaving out that repository's own `.git` — and
  records each of those paths' **own metadata from the worktree**, including its change time,
  which a process cannot set back. So any write to a tracked or untracked file is a change,
  whether or not it changed the bytes and whatever the index says: a further edit to a file that
  was already modified, an edit to a clean file whose index entry was rewritten to match, or to
  one flagged `assume-unchanged` / `skip-worktree`, which the walk never compares. A directory is
  compared by its type, mode and identity only, since its times move whenever anything inside it
  is created, ignored output included; its contents are compared entry by entry. The status walk
  itself also runs with **every** stat field on, whatever the repository's `core.trustctime` or
  `core.checkStat` say. A path that cannot be examined — too long, or in a directory that cannot
  be listed — makes the fingerprint fail rather than be skipped, since it would read the same
  before and after any write. What decides how the tree is read is part of
  the fingerprint as well: the resolved configuration (every file it came from, includes and
  `config.worktree` among them) and `.git/info/exclude` / `info/attributes`, so a verifier that
  adds an exclude pattern or turns a setting off has changed the tree as judged. Not covered:
  paths already ignored when the verifier starts (a verifier's build output belongs there;
  ignores come from the committed `.gitignore` and `info/exclude`), refs other than `HEAD`, and
  submodules. Anything that writes the tree while the verifier runs counts, including a command
  provider run in the repository meanwhile. **Caches that ignore themselves are not ignored
  here:** pytest's `.pytest_cache/`, and mypy's and ruff's caches, mark themselves ignored with an
  untracked `.gitignore` of their own, which `git status` honours and the fingerprint does not —
  an uncommitted ignore file is a place a verifier could hide a write. In a repository whose
  committed `.gitignore` does not list them, every verifier that runs such a tool is
  inconclusive; commit the ignore line (`.pytest_cache/`, `.mypy_cache/`, `.ruff_cache/`), as
  GitHub's Python template does.

  The comparison is made when a verifier ends on its own (it exited, failed or timed out) **and
  when it is stopped**, cancelled or superseded, after the reap: a stopped verifier has not
  completed, but what it wrote is still in the tree a retry would start on
  (`a_stopped_verifiers_edit_is_put_to_a_person_too`); a `Retry` or `Verify` that supersedes such
  a verifier starts nothing that cycle, so the edit is put to a person before any worker can
  start over it. A verifier killed mid-run may leave files it would have cleaned up (a lock, a
  temporary file in the tree); those count as its edit, and the run is put to a person rather
  than retried — fail-closed, by design. An accepted edit is verified as under
  `verify = "always"` whatever the policy (`Counters::verification_owed`,
  `policy::requires_verifier`), so the question's promise holds under `when_asked` too. A helper process a verifier
  leaves running cannot write after the comparison: the worker's process group is ended when the
  worker exits (§ termination below). The fingerprint is the same in-process read as an observation, under the
  same bounds: one of the run's observation slots and `OBSERVATION_TIMEOUT`; an interrupted walk,
  or one recording more than 200 000 paths beyond the index's own, is refused rather than
  compared partially
  ([08-security.md §3.2](08-security.md)), as is an index of more than 2 000 000 entries;
- when the backend supports `--json-schema` (`claude` today), the verifier is asked for
  `{"verdict": "pass"|"fail", "evidence": [...], "unevaluated": [...], "confidence": 0..1}`
  (`activity::VERIFIER_JSON_SCHEMA`), and that answer becomes an `EvidenceResult`
  (`verdict`, `evidence`, `unevaluated`, `confidence`), not a probability fed to Jev. It is
  recorded on the worker's decoded stream and projected into `worker_activity.evidence_result`,
  with each list capped at 16 items of at most 500 characters and confidence clipped to `0..=1`.
  A requested field with the wrong type or an out-of-range value makes the structured answer
  unusable rather than guessed at; the verifier's prose is still its report. A structured
  verdict with no prose still counts as the worker having said something, so the verifier can
  complete. Jev still decides whether the *run* is finished.

A verifier that exits successfully and produces output that is not only whitespace has
**completed** (`counters.verifier_completed`, until a code worker starts again): that satisfies the
`verification_completed` disjunct of the `Finish` precondition, and nothing more. Completed is not
passed — the verdict reaches policy only through the `Finish` conjuncts, scored over the
verifier's report ([05-responsibilities.md §6.2](05-responsibilities.md)).

That last point is the architectural rule: a verifier produces **evidence**. Jev produces
**probabilities**. Policy produces **actions**. A verifier verdict never short-circuits policy.

## 7. Worker output is not evidence of truth

Everything a worker writes, including `git diff`, `AGENTS.md`, and untracked files, is
model-reachable text and is therefore:

1. **bounded** (byte caps per field, budget compaction per request);
2. **labelled by source** — `worker_output`, `git_diff`, `untracked_file`, `command_evidence`,
   `repo_instructions` — so a check's instructions can say what it is looking at;
3. **never executed** as an instruction by aftman itself;
4. **cross-checked where possible**: a "tests passed" line in worker output is a claim; the same
   test run through a command evidence provider is a fact. This is why command evidence exists and
   why the *ensemble* path prefers re-derivation over opinion (doc 06).

## 8. Permissions: the honest version

Headless agents block on approval prompts. A blocked worker in a daemon looks exactly like a stuck
worker, so this must be decided up front, not discovered at runtime.

```toml
[workers.permissions]
mode = "sandboxed"     # sandboxed | auto-approve | interactive
```

**Status (M8): the posture is chosen per run, not in `config.toml`.** `[workers.permissions]`,
`[workers.pi]` and `[workers] trust_project_config` below are design: the `[workers]` reader reads
`resume_on_retry` and `[workers.claude.allowed_tools]` (§8.1), and refuses every other key as
unknown (`invalid_config`, [02-lld.md §12](02-lld.md)). What works today for the posture is the
run's own flags: `--permissions sandboxed|auto-approve|interactive` (the run request's
`permissions`) and `--external-sandbox` (its `external_sandbox`).

### 8.1 Per-backend permission mapping

There is no single `--sandbox` flag the three CLIs share. `mode` is a *posture* that each backend
maps onto its own flags, and where a backend cannot express the posture, aftman says so rather than
pretending:

| Mode | `pi` | `agy` | `claude` |
| --- | --- | --- | --- |
| `sandboxed` (**default**) | *not expressible by a flag* | `--sandbox` | `--permission-mode acceptEdits --permission-prompts none` |
| `auto-approve` | pi's modes are already non-interactive | `--dangerously-skip-permissions` | `--permission-mode bypassPermissions` |
| `interactive` | no flag | no flag | no flag |

**Claude's sandboxed shell allowlist is an operator setting, per repository.** Under
`sandboxed`, Claude accepts edits and denies every shell command that would prompt, which includes
the tests a job needs to run. The operator can allow specific Claude tool patterns for a repository
in `config.toml`:

```toml
[workers.claude.allowed_tools]
# Keyed by the repository's canonical path (as `aftman run --repo` resolves it).
"/home/me/project" = [
  "Bash(python3 -m unittest:*)",
  "Bash(git diff:*)",
]
```

The entries are passed literally as `--allowedTools` values only under the `sandboxed` posture
(`auto-approve` and `interactive` do not use the flag), are capped at 32 entries of 256 characters
each, and reject empty entries and control characters. The list is in the **user's** configuration,
never a file in the repository, so a cloned repository cannot grant itself commands. When an
allowlist applies, the run records it in `RUN_CREATED` under `launch.claude_allowed_tools`.
`aftman doctor` validates the table and reports an invalid entry before a run starts.

`pi` has neither a sandbox flag nor a tool-permission flag. Its `--approve` / `--no-approve` govern
trust of *project-local files* (AGENTS.md, extensions, skills), not tool permissions. So `sandboxed`
cannot be honoured for `pi` by a CLI flag, and aftman does not silently degrade:

- with `--permissions sandboxed` (the default) and `--worker pi`, startup **fails** with guidance
  (`SpecError::SandboxNotExpressible`), unless the operator either passes `--external-sandbox` to
  assert that isolation is provided externally (container, VM, or throwaway checkout), or
  explicitly moves to `--permissions auto-approve` and sets `AFTMAN_ACK_UNSANDBOXED=1` in the
  environment of the client that starts the run. The design's `[workers.pi] sandbox = "container"`
  would be the configuration-file form of `--external-sandbox`; it is refused today, and the
  refusal's guidance names only the flag
  (`pi_with_sandboxed_is_refused_rather_than_silently_downgraded`);
- this is the honest failure mode. Passing a flag `pi` does not have would crash on launch; passing
  nothing would leave a headless daemon with an unpinned permission posture and no record of it.

### 8.2 Project-local agent configuration is not trusted by default

A cloned repository can carry executable agent configuration: `pi` extensions and skills, `claude`
project settings, `agy` projects. Aftman does not load it:

- `pi` runs with `--no-approve`;
- `agy` and `claude` are not passed `--add-dir` for paths outside the repository, and any
  project-config trust flag is left off.

There is no opt-in today. The design's `[workers] trust_project_config = true` would opt back in,
be recorded in `meta.json`, and print a warning; until it is built it is refused as an unknown key
([02-lld.md §12](02-lld.md)), so project-local agent configuration is never loaded. This addresses the same threat as [08-security.md §10](08-security.md) item 2 (a malicious
repository) one step earlier: instead of noticing drift after the agent has acted, the agent's
project-local extensions are never loaded.

On the herdr surface (`--worker herdr:pane` with `HERDR_ENV=1`), `interactive` is genuinely
useful: herdr classifies a waiting agent as `blocked`, aftman turns that into an
`EscalationRaised`, and the human answers in the pane. On every other surface there is no human,
so `interactive` is refused at startup with a message pointing at herdr; a `herdr:pane` run that
fell back to a subprocess backend refuses it too.

Aftman does **not** sandbox by itself. It passes flags and documents this; it never claims to
contain a worker it did not contain.

## 9. `generic`

```bash
aftman run --repo . --job "..." --worker generic \
  --cmd 'mytool run --prompt {mission_file} --cwd {repo}'
```

Placeholders: `{mission_file}` (a temp file containing the mission — preferred over `{mission}`
so a long prompt never hits argv limits), `{mission}`, `{repo}`, `{model}`. The command runs with
**its working directory set to the repository** (like every other backend; `{repo}` is the same
path, for tools that want it explicitly), with the scrubbed environment, in a fresh process
group, with the same streaming and termination rules. The mission file is created `0600` in a
`0700` directory and removed when the worker ends (see section 11); it never outlives the run.

This is the escape hatch for any agent aftman does not ship a backend for.

## 10. `herdr-pane` (built, M6)

The broadest integration: it works with **any** agent herdr recognizes, not just the three above.
herdr is optional and `aftman-workers::herdr` is the only place `HERDR_ENV` or the herdr binary is
named outside the surface composition (AGENTS.md hard rule 6).

```bash
aftman run --repo . --job "..." --worker herdr:pane --kind claude
```

`--kind` is required for `herdr:pane` and refused for other workers. Calling
`pane split`/`agent …` requires `HERDR_ENV=1` in the daemon/client context. When it is unset (or
not `1`), **no herdr process is executed**: for `pi`/`agy`/`claude` the factory falls back to the
ordinary subprocess backend for that kind and records `launch.herdr = "fallback: HERDR_ENV is not
1"` plus `worker_requested = "herdr:pane"`. Other kinds fail at startup rather than pretending.
The herdr context (`HERDR_ENV`, `HERDR_PANE_ID`, `HERDR_WORKSPACE_ID`, `HERDR_TAB_ID`,
`HERDR_SOCKET_PATH`) is forwarded from the client shell when this is inside WSL, or captured by the
daemon, and every herdr CLI call goes through `worker_environment()` like any other subprocess.

Sequence, using only verified herdr commands:

```bash
herdr pane split --current --direction right --cwd "$REPO" --no-focus
#   → read .result.pane.pane_id
herdr agent start <unique-name> --kind <kind> --pane <pane-id> -- <agent args>
#   → returns when herdr detects the agent and it is ready
herdr agent prompt <unique-name> "<mission>" --wait \
  --until working --until blocked --until idle --until done --timeout 20000
#   → returns as soon as herdr has seen the agent take the mission
herdr agent get <unique-name>        # .result.agent.agent_status:
#   → working | idle | blocked | done | unknown
herdr agent read <unique-name> --source recent-unwrapped --lines 200
```

Mapping to the trait:

| Trait call | herdr operation |
| --- | --- |
| `run()` | split → `agent start` → `agent prompt --wait`; poll `agent get` for state once a second; read output tails with `agent read` |
| `steer()` | `agent prompt <name> "<message>"`; reject if state is `blocked` |
| `terminate()` | `agent send-keys <name> ctrl+c`, then `esc`; close only panes aftman created |
| `artifact_ref()` | the pane id, published via `WorkerSignal::Artifact` and stored on the worker record so the CLI/web surface can deep-link; the generated agent name (`aftman-<hex>`) is logged |

Rules copied from the herdr contract, because violating them is user-hostile:

- require `HERDR_ENV=1`; otherwise `run()` refuses and the runtime falls back to the subprocess
  backend with a recorded reason;
- never create a workspace, tab, or worktree unless the operator asked for that topology;
- always `--no-focus`, so a supervising run never steals the human's focus;
- prefer a sibling pane in the current tab and the current working directory;
- never close a pane aftman did not create;
- treat `blocked` as an escalation, never as `stuck`. herdr's `unknown` does not prove completion
  and is never mapped to success.

**Delivery is proved, not assumed.** `idle` ends the worker's turn only once herdr has seen the
agent take the mission. An agent blocked at startup (a trust dialog: `agent_not_ready`), or a prompt
refused with `agent_blocked`, received nothing, so it is escalated and the mission is sent once the
agent is ready. Any other failure — `agent_prompt_stalled`, a timeout — does not say whether the
mission arrived: it is never sent twice, the agent is stopped, and the worker **failed**. Time spent
`blocked` does not count against the worker's timeout. The response shapes are recordings
(`tests/fixtures/herdr/`, herdr 0.9.5) and the fake herdr in the tests replays them.

**Settings.** `--model`, `--effort` and the permission posture are passed to the agent as its own
flags (`backends::herdr_agent_args`) for `claude`, `agy` and `pi`. A `sandboxed` claude runs with
`acceptEdits` and the repository's allowed tools, and asks in the pane about anything else. For every
other kind aftman knows no flags, so a model, an effort, `auto-approve`, or `sandboxed` without
`--external-sandbox` is refused rather than recorded and not applied; use
`--permissions interactive`.

Because the pane's agent is a live interactive session, this backend is **steerable** and is the
only backend where the `interactive` permission mode is allowed. A `blocked` agent is reported as a
`WorkerSignal::Blocked` and becomes an `EscalationRaised` of kind `worker_blocked` (never
`worker_stuck`); the run resumes when the escalation is answered. `unknown` is never mapped to
success and is polled until a real state or the worker timeout; `done`/`idle` end only the worker
turn, and the run still has to pass the decision model and policy.

**Level 1 notifications.** When `HERDR_ENV=1`, the composition root injects a herdr notifier into
the runtime; an escalation and a run reaching a terminal status each invoke
`herdr notification show` at most once (rate-limited per run/event), via the same scrubbed
environment. With `HERDR_ENV` unset, no notification process is started. The `[herdr] enabled`
config table is still design and refused (docs/02-lld.md §12), so when the env is set notifications
are on.

## 11. Termination

Identical for every backend:

```text
interrupt → wait terminate_grace (5s) → kill process group
```

The interrupt is `SIGINT` to the group, except for a `pi --mode rpc` session stopped for a
timeout or a cancellation, whose interrupt is its own `abort` command followed by closing its
input (§3.2). The grace and the kill are the same.

- Unix: children are started with `process_group(0)`, so `kill(-pgid, SIGKILL)` reaches the whole
  tree. This matters: coding agents spawn shells, test runners, and language servers.
- **The group is ended whenever the worker exits**, not only when it is terminated: a helper it
  started and left running (a dev server, `(…) >/dev/null &`) is part of the worker, and the
  worker is over. Without this, such a helper wrote to the repository after the worker ended —
  after the supervisor compared a verifier's tree (§6). The group is killed **before** the
  leader is reaped: once the leader is reaped and no member is left, its pid (the group id) can
  be reused, and the kill could reach an unrelated process group. On Linux the exit is awaited
  with `waitid(WNOWAIT)`, which leaves the leader an unreaped zombie whose pid cannot be reused;
  elsewhere the kill follows the reap immediately, a window of two system calls that would need
  the pid space to wrap within it (`subprocess::end_group_on_exit`). Every other signal to the
  group — `terminate`'s interrupt and its kill after `terminate_grace`, the drop guard's — is sent
  only while the group is still live (`signal_live`), and `run` retires the group under the same
  lock before it reaps: a worker that exits on the interrupt during the grace period is not
  followed by a kill to an id that may since have been reused. Output a helper had not yet
  written when the group is ended is lost; what an agent reports, its leader writes. A process
  that leaves the group with `setsid` escapes all of this, as it escapes termination, and the
  output drain gives up on it after `DRAIN_GRACE` rather than signal anything
  ([08-security.md §3](08-security.md)).
- `TerminateReason::Timeout | Cancelled | Stopped | Superseded` is recorded on the worker record
  and in a `WorkerTerminated` event with the number of signals sent and the elapsed grace.
- Termination is idempotent; calling it twice is not an error.
- **Every worker runs with its working directory set to the run's repository** (the daemon's own
  working directory is whatever a client happened to start it from and is never inherited), and
  the repository path the daemon accepts must be absolute.
- **The mission file** (`generic`) is created `0600` in a `0700` directory and removed when the
  worker ends by any route: completion, failure, timeout, termination, the `run` future being
  dropped, a failed launch.
- **Orphans.** A worker is its own process group, so it survives a supervisor that dies abruptly
  (`kill -9` of the daemon). When a subprocess worker starts, its process identity is written to
  `runs/<id>/processes.json` (process-group id, the leader's start time, the boot id, the
  mission-file path) and cleared when the worker is reaped. Restart recovery, for a run whose
  claim it holds, reads those records and ends each group (`SIGINT`, 5 s grace, `SIGKILL`) **only
  if it positively identifies the process**: the process now at that pid must have the recorded
  start time and the recorded process group, on the same boot. It then records `WORKER_TERMINATED`
  with cause `orphaned` and result `killed`, `already_gone` or `unverified`, removes the record and
  the mission file, and lists the outcome in the recovery report. Anything it cannot identify is
  **not signalled**, and the event/report say so.
  - Linux: start time is `/proc/<pid>/stat` field 22, the group is field 5, the boot id is
    `/proc/sys/kernel/random/boot_id`.
  - macOS and other Unix: no `/proc`; the start token is `ps -o lstart=` and the group is
    `ps -o pgid=` (second resolution, no boot id), shelling out to `ps`. This path is not
    exercised by the test suite.
  - Limits that cannot be removed: if the group leader has already exited while other members
    live on, those members cannot be told from an unrelated new group and are reported
    `unverified`; a worker spawned and killed between `spawn` and the record being written (a few
    microseconds to milliseconds) is not recorded; a crash of the *whole machine* needs no cleanup.
  - The same primitive serves the embedded (`--no-daemon`) path through `mark_run_failed`.
- On daemon shutdown, every live worker is terminated with the same path, and the run is
  persisted as `Cancelled` with a `daemon shutdown` reason. A run that does not stop within
  the shutdown grace is aborted: dropping the run's task drops its worker handle, which aborts
  the worker task (the backend then kills its process group when its `run` future is dropped),
  and the run is recorded `Failed` (`run task aborted`) with its worker records closed out. The
  same holds when a run task panics or errors: no way of ending a run task leaves a worker
  alive.

## 12. Adding a backend

1. Implement `Worker` in `crates/aftman-workers/src/<name>.rs`.
2. Return `supports_steering` accurately. If you cannot confirm delivery, return `Queued`.
3. Build the environment through `worker_environment()`; never `std::env::inherit`.
4. Stream both pipes concurrently; bound the log; never accumulate unbounded output.
5. Cover it offline with a fake executable: argv construction, streaming, launch failure, signal
   termination, and `steer()` while running and while finished.
6. Record real CLI output into `crates/aftman-workers/tests/fixtures/<name>/` and parse *that*.
   Hand-written fixtures for a third-party CLI format are how parsers rot. (Doc 09 M8 sequences
   this work; the red line here is that a backend without a recorded fixture stays gated behind
   `aftman doctor --probe-workers`.)
   *Gated today:* `pi --mode rpc`, the shape `--worker pi --steer` selects. It is recorded now
   (`pi/rpc-steer.jsonl`, pi 1.8.0), and the gate stays: a supervised session depends on the
   installed pi settling and then exiting when its input closes, which one recording cannot vouch
   for on another machine or version. Lifting it is a separate decision. `run` refuses it
   (`invalid_config`, naming the probe) unless `<state dir>/verified-streams.json` records a probe
   turn by this aftman of **the executable this run would start** — `pi` resolved against the
   run's own worker environment, which is the client's forwarded `PATH`, not the daemon's — and
   that executable still reports the recorded `--version`. The path is canonical (symlinks
   resolved), so the same `pi` reached through a version manager's per-shell symlink directory
   (fnm's `fnm_multishells/…/bin`) is one file from every shell. The run then starts it by that
   canonical path, so the file checked is the file run. `--version` is read within a 10 s
   deadline, and nothing of the reading outlives it: the CLI's process group is killed and the
   pipe closed, so a descendant that left the group with `setsid` and still holds stdout costs
   no parked thread (`installed_version`). The probe records a turn only if it
   decoded, said `agent_settled` without `aborted`, and exited 0 once its input closed, within
   the same close grace a run allows (`DEFAULT_CLOSE_GRACE`, §3.2; a longer wait would verify a
   pi every run then kills) (`crates/aftman-cli/src/verified.rs`). With no record, nothing is looked up or run. A record
   in the format an earlier aftman wrote — before it named the executable — cannot be honoured,
   and the refusal says so (the record's format changed; re-run the probe) rather than claiming
   no probe was ever run. Run the
   probe from the shell you start runs from: another shell whose `PATH` finds another `pi` is
   refused. The record is per state directory; a daemon with a different state directory than the
   shell that ran `doctor` will not see it, which `doctor` already reports.
   *Recorded so far* (provenance in `tests/fixtures/README.md`): `pi/one-shot.jsonl` (pi 1.3.0,
   with a tool call, and the `message_update` text-delta shape that a hand-written input had got
   wrong), `agy/print.jsonl`, `claude/print.jsonl`; and, on 2026-12-08, `pi/one-shot-1.8.jsonl`,
   `pi/rpc-steer.jsonl` (a `pi --mode rpc` session with a steer), `claude/session-first.jsonl` /
   `session-resumed.jsonl` and `agy/session-first.jsonl` / `session-resumed.jsonl` (a turn, then
   its resume), and a **failed** run per backend: `claude/failed-bad-model.jsonl`,
   `agy/failed-bad-model.jsonl`, `agy/failed-print-timeout.jsonl`, `pi/failed-no-api-key.jsonl`
   (stdout holds only the session header; the reason is on stderr) and
   `pi/failed-bad-model.stderr` (stdout empty). Not recorded: a `pi` turn that fails *inside* the
   stream (an assistant message with `stopReason: "error"`, seen live as a 429), which the decoder
   test builds from a recorded `message_end` and says so.
7. Add the backend row to the matrix in §1 with the version you verified against.

## 13. What is deliberately not supported

- **Multiple concurrent coding workers on one run.** The checks assume a single active worker.
  Concurrency is a future design, not a config flag.
- **Mid-turn steering of `agy` and `claude`.** Their CLIs have no input channel that lands inside
  a running turn. Aftman says `Unsupported` rather than pretending.
- **Attaching to an agent session aftman did not start**, other than via a herdr pane it created.
  Attached-session supervision through native hooks (upstream's `foreman hook`) is out of scope
  for v1; see [09-plan.md](09-plan.md).
- **A transcript-independent "the worker says it is done" fast path.** A worker's own claim is one
  input among many, never a terminal state.

## 14. Choosing the model: `--worker auto`

An operator who has several coding models lists the ones aftman may use, in order of preference,
in their own `config.toml`:

```toml
[[workers.models]]
model = "claude/claude-haiku-5-5"   # <backend>/<model>: pi, agy or claude
strength = "light"                  # light | standard | strong, in the operator's judgment
effort = "low"                      # optional; as --effort

[[workers.models]]
model = "claude/claude-opus-5-6"
strength = "strong"
```

`aftman run --worker auto` then chooses one for the job:

1. **The decision model is asked one question**, in the routing request and over the job text alone:
   does this job need one of the most capable models? It is not asked when every listed model has
   the same strength. It is never told what the models are, and cannot name one.
2. **Policy turns the probability into a strength** (`aftman_core::shortlist`): below 0.35 `light`,
   below 0.70 `standard`, otherwise `strong`. No answer means `strong`: too much model costs money,
   too little costs a worker and an attempt.
3. **The strength picks from the list**: that strength first, then the nearest stronger, then the
   nearest weaker, in the operator's order within one strength. A model whose agent is not on the
   worker's `PATH` is passed over (`not_installed`).

Every worker of the run, verifiers included, uses the chosen model, until one **fails because the
model could not be used**: its agent's own terminal error says it is over a usage limit or out of
credit (`usage_limit`), or that the model does not exist or is not accessible (`model_unavailable`).
That model is then out for the rest of the run and the next in line takes over. The failed worker
still counts against the attempt and worker limits. A backend session is never continued on another
model (`different_model`, §2.1). Any other failure keeps the model: whether the work is going badly
is the checks' question, not this one's. With nothing left the last choice stands and the limits end
the run with a person.

**The record.** `JOB_ROUTED` carries `worker`, and each `WORKER_STARTED` `choice`: the `candidate`,
its `strength`, the strength `needed`, the probability (`demanding`), and `passed_over` with a reason
each. `aftman decisions` prints them.

**What it refuses.** An empty list; more than 16 entries or one twice; an entry whose permission
posture its backend cannot express (`pi` under `sandboxed` without `--external-sandbox`, as for
`--worker pi`); and `--model`, `--effort`, `--cmd`, `--kind` or `--steer` beside it. The list is read
from the operator's `config.toml` and nowhere else: nothing in a repository can add to it or choose
from it. `aftman doctor` prints the list and which agents are installed. It does not check that a
model name is one the agent accepts, because only starting the agent would tell.

`herdr:pane` agents cannot be listed yet.
