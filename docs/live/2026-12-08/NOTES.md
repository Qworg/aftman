# 2026-12-08 — third live validation: all three backends, and the first finished runs

Collected following [10-live-validation.md](../../10-live-validation.md) on branch
`m8-backend-unlock`. The test repository was a throwaway checkout under the project's ignored
`target/` directory — deliberately **not** under `/tmp`, see the pi-lens note below.
`events.jsonl` files are not kept: they carry the machine's absolute paths. Home paths in the
text files are rewritten to `~`.

## What was proved

- **Jev**: reachable, answered by `jev-1.14.0` for `jev-latest`, in **218 ms** (206–284 ms on the
  earlier probes; the debounce assumption still holds).
- **Every worker CLI parsed** (`doctor.txt`): pi 1.8.0, agy 1.5.27, claude 2.1.340. The
  `pi rpc` turn verified (decoded, settled, exited 0 when its input closed), so **`--steer` is
  unlocked** on this machine.
- **Two supervised runs finished** — the first `Finish` in any live validation:
  - **pi** with `--steer` (`show-pi.txt`, `decisions-pi.txt`): one worker, two assessments;
    `ready_to_finish` 0.78, `requirements_satisfied` 0.89, `tests_sufficient` 0.83 → `Finish`.
  - **agy** (`show-agy.txt`, `decisions-agy.txt`): the model watched the worker mid-flight
    (`Continue` while it read, edited and ran the tests), saw `ready_to_finish` at 0.73 — just under
    0.75 — after the first worker, ran a second that confirmed the result, and finished at 0.83
    with `tests_sufficient` 0.89.
- **No `.pi-lens-probe-home/`** appeared in a repository outside the system temp directory, which
  confirms the root cause recorded in [04-workers.md](../../04-workers.md) §1.

The job, for both: add `multiply(a, b)` to `calc.py` with a docstring, a unit test covering a
positive, a zero and a negative case, run `python3 -m unittest -v`, do not commit.

## What did not finish, and why — two findings about policy and posture, not backends

1. **claude under `sandboxed` cannot run the tests** (`show-claude.txt`, `decisions-claude.txt`).
   The posture maps to `--permission-mode acceptEdits --permission-prompts none`: edits are
   accepted and *every* shell command is denied, so `python3 -m unittest` was refused. The worker
   said so plainly ("I couldn't run the tests, so I can't tell you they pass"), the model scored the
   work as unverified (`requirements_satisfied` 0.11–0.17), and policy started two more workers that
   hit the same wall before escalating at the worker limit. The code it wrote was correct (4 tests
   pass). This is a posture decision, not a decoder bug: claude offers `--permission-mode auto` (a
   classifier approves safe actions, the rest are still denied) and `--allowedTools` (an operator
   allowlist), and either would let a headless run execute tests without blocking.
2. **A job in a repository with no tests cannot finish** (`show-pi-hello.txt`,
   `decisions-pi-hello.txt`): "create HELLO.txt" in an empty repository. pi did it correctly three
   times; `implementation_complete` was 0.91 and `requirements_satisfied` 0.81, but the bundled
   `core.completion:thresholds-satisfied` rule also requires `tests_sufficient` ≥ 0.75 (0.28 here),
   and `needs_verification` (0.59) stayed under the 0.65 that would propose a verifier. So
   `core.completion:work-remains` started fresh workers until the limit, and the run escalated. That
   is fail-safe — a person is asked — but it means trivial or untested jobs always end in an
   escalation under the ported thresholds.
