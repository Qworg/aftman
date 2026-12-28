# Recorded agent CLI output

Real stdout (and, where it carries the reason, stderr) of the agent CLIs aftman supervises,
recorded live and replayed offline by the decoder tests in `src/output.rs`. Why they exist:
`docs/04-workers.md` §12 item 6. **Do not hand-edit a recording**: a test that needs a shape
no recording has builds it in the test and says so.

## First recordings

- `pi/one-shot.jsonl` — `pi --print --mode json`, pi 1.3.0, one `read` call, then "done".
- `agy/print.jsonl` — `agy --print=… --output-format stream-json`, one `view_file` call.
- `claude/print.jsonl` — `claude -p --output-format stream-json --verbose`, claude 2.1.293, one
  `Read` call.

## Recorded 2026-12-08

The notes made at recording time, unchanged:

```text
Recorded 2026-12-08 against pi 1.8.0, agy 1.5.25, claude 2.1.340 (Claude Code), in a throwaway
git repository under /tmp, with the exact argv aftman builds (plus the flag noted).
Sanitized: UUIDs -> 00000000-0000-7000-8000-000000000000, the repo path -> /repo, the home
directory -> /home/user, request ids -> req_000. Nothing else was edited.

- claude/failed-bad-model.jsonl  --model no-such-model; exit 1. NOTE: result has
  "subtype":"success" AND "is_error":true, terminal_reason "api_error".
- claude/session-first.jsonl / session-resumed.jsonl  second run used --resume <session_id>
  of the first; exit 0 both; same session_id in both; the resumed turn remembered the word.
- agy/failed-bad-model.jsonl  --model no-such-model; exit 1; result.status ERROR, error text.
- agy/session-first.jsonl / session-resumed.jsonl  second run used --conversation
  <result.conversation_id>; num_turns 1 then 2.
- agy/failed-print-timeout.jsonl  --print-timeout 5s on a slow job; exit 3;
  result.status ERROR, finished_reason print_timeout.
- pi/one-shot-1.8.jsonl  success with a tool call on pi 1.8.0 (one-shot.jsonl is pi 1.3.0).
- pi/rpc-steer.jsonl  pi --mode rpc --no-session --no-approve; prompt (id "mission"), a steer
  sent after the first tool_execution_start, stdin closed at agent_settled; exit 0 0.03s after
  the close. Includes extension_ui_request (setStatus/setWidget only) and queue_update.
- pi/failed-bad-model.stderr  --model nonexistent/nomodel: stdout EMPTY, exit 1.
- pi/failed-no-api-key.jsonl  --provider openai --model gpt-9-nonexistent with no openai key:
  one "session" line on stdout, then exit 1 with the .stderr reason.
```

Not recorded: a `pi` turn that fails *inside* the stream (an assistant message with
`stopReason: "error"` and an `errorMessage`, seen live as a 429 usage-limit error), and a
`claude --json-schema` verifier turn. The decoder test for a structured verdict derives its
`structured_output` from the recorded `claude/print.jsonl` result event and says so.

## herdr CLI responses

`herdr/*.json`, recorded 2026-12-28 against herdr 0.9.5 in a separate headless session, driving
`pi` and an untrusted-folder `claude`; stdout for the successes and stderr for the `error-*` files,
replayed by the fake herdr in `src/herdr.rs`. Directory -> /home/user/project. Nothing else was
edited. `agent read` prints plain text, not JSON, so it has no recording here.
