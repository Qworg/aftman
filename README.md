# aftman

A software-factory foreman. `aftman` puts a fast, **calibrated decision model** (TypeSafe's Jev)
above slower coding agents (**pi**, **agy**, **claude**, a generic command, or an agent in a herdr
pane) and supervises their work against the original job.

Give it a ticket, a specification, a bug report, or any free-form software job. A coding agent does
the engineering. Jev independently assesses completion, requirement satisfaction, test sufficiency,
worker health, and drift — and asks for a human when it should. Deterministic Rust code, not the
model, decides what happens next.

```mermaid
flowchart TD
    W["pi / agy / claude / herdr:pane / generic<br/>coding worker"] -->|"worker activity and bounded evidence"| J
    T["tests / command evidence"] -->|"bounded facts"| J
    subgraph AF["AFTMAN"]
        J["Jev (System One)<br/>typed probabilities,<br/>one parallel request per selection"]
        R["Responsibilities"]
        C["completion<br/>implementation_complete · requirements_satisfied · ready_to_finish"]
        V["verification<br/>tests_sufficient · needs_verification"]
        K["worker health<br/>worker_stuck · work_off_track · meaningful_progress"]
        E["human escalation<br/>needs_human"]
        P["Deterministic Rust policy"]
        J --> R
        R --> C
        R --> V
        R --> K
        R --> E
        C --> P
        V --> P
        K --> P
        E --> P
    end
    P -->|"continue / steer / stop / retry / verify / finish / escalate"| W
```

**Generative models work. Aftman watches the work.**

## What is built

The repository is a Rust workspace at version `0.1.0` (Rust **1.95** minimum):

- **Supervisor runtime** (`aftman-daemon`, `aftman-core`): one active coding worker supervised
  against a free-form job; bounded observations; deterministic policy over Jev's probabilities;
  append-only, replayable event logs; restart recovery; cancellation and worker termination.
- **Decision model client** (`aftman-jev`): the only crate that knows Jev's wire contract,
  request budgeting, retries, redaction, and usage accounting. It also runs the generic model
  pool: configured provider systems/accounts, an operator-chosen ordered model shortlist,
  cross-system fallback on availability errors, per-system model listing, and `aftman doctor
  --models`.
- **Workers** (`aftman-workers`): `pi`, `agy`, `claude`, `generic`, `simulated`, and **`herdr:pane`**
  (drive an agent in a sibling herdr pane, with real steering, `blocked` escalation, and clean
  fallback to a subprocess when `HERDR_ENV` is unset). Structured stream decoding, live steering
  where supported, `--resume-on-retry`, and termination of the whole worker process group.
- **Verifier missions**: an independent verifier worker checks the result; the repository tree is
  fingerprinted before/after to detect verifier edits; claude verifiers receive
  `--json-schema` and return a bounded structured `EvidenceResult` in
  `worker_activity.evidence_result` (evidence for Jev, never a probability).
- **Policy and ensemble** (`aftman-core`): bundled responsibilities for completion, verification,
  worker health, repository instructions, and human escalation. The ensemble adds R0 evidence
  refresh, R2 same-model reframing, and R3 human answers; `--ensemble` enables the uncertainty
  band. R1 cross-model independent judge (M7 S3) is still pending.
- **Daemon and surfaces**: a Unix-socket NDJSON protocol, an HTTP/SSE browser UI, a terminal TUI,
  and herdr integration (pane backend and Level 1 notifications).
- **Store** (`aftman-store`): crash-safe per-run state snapshots and append-only `events.jsonl`.

Known boundaries: `[jev]` is read for its `candidates`/`systems` tables, while `[jev.budget]`,
`[obs]`, `[runtime]`, `[herdr]`, and most `[workers]` keys drawn in the full design are **refused
as unknown** rather than silently ignored (see [Configuration](#configuration)); M7 S3 (`[ensemble.judge]` / R1 cross-model judge) is not built;
`agy` and `pi` do not yet parse structured verifier output the way `claude` does; v1 supervises one
worker at a time; Linux/macOS only.

## Quick start

Build the binary (the workspace floor is Rust 1.95, set by a security fix in `gix`):

```bash
cargo build --release
./target/release/aftman --help
```

Run the fully offline demo — simulated worker and simulated decision model, no network, no
credentials, no agent binary, and it does not modify the repository:

```bash
aftman demo
```

Run a real supervised job. The default is through a daemon, started automatically on first use:

```bash
# Jev credentials: environment or ~/.config/aftman/.env (repository .env files are never loaded)
export TYPESAFE_API_KEY="..."
# export TYPESAFE_BASE_URL="https://api.typesafe.ai"    # or a loopback URL
# Multiple systems/accounts live in [jev] in ~/.config/aftman/config.toml (see Configuration).
aftman doctor --repo ./some-repo --models           # preflight + configured systems' model listings (no tokens)
aftman doctor --repo ./some-repo --probe             # preflight + one billable Jev question
aftman run --repo ./some-repo --job "Add retries with backoff and tests" --worker pi
```

`--simulate-model` keeps the real worker but uses the offline simulated decision model (useful for
trying a backend without spending Jev tokens). `--no-daemon` embeds the runtime in the CLI process
instead of talking to a daemon (for CI and scripts).

Exit codes:

| Code | Meaning |
| --- | --- |
| `0` | finished |
| `1` | failed, stopped, cancelled, or the operation did not take effect |
| `2` | configuration, credential, or usage error |
| `3` | needs a human — an escalation is open |

The daemon keeps the environment of the shell that started it; each run forwards a small default
allowlist (`PATH`, virtualenv, `SSH_AUTH_SOCK`, locale, `HERDR_*` when present) plus any
`--pass-env KEY`, and never forwards the supervisor's credentials. See
[docs/07-surfaces.md](docs/07-surfaces.md) and [docs/08-security.md](docs/08-security.md).

## Running jobs

```bash
aftman run [OPTIONS] --repo <REPO> (--job <TEXT> | --job-file <PATH>)
```

| Option | Meaning |
| --- | --- |
| `--worker <name>` | `simulated` (default), `pi`, `agy`, `claude`, `generic`, `herdr:pane`, or `auto` (choose from `[[workers.models]]` by how demanding the job is) |
| `--kind <agent>` | required with `--worker herdr:pane`; the herdr agent kind, e.g. `claude` |
| `--cmd <template>` | argv template for `--worker generic`; placeholders `{mission_file}`, `{repo}`, `{model}`, `{mission}` |
| `--permissions <mode>` | `sandboxed` (default), `auto-approve`, `interactive` (only on `herdr:pane`) |
| `--external-sandbox` | assert isolation comes from a container/VM/throwaway checkout; required to make `sandboxed` honest for `pi` |
| `--model <name>` | model the worker is started with |
| `--effort <level>` | reasoning effort where the backend accepts one |
| `--steer` | prefer a live-input mode where one exists (`pi --mode rpc`); gated by `doctor --probe-workers` |
| `--verify <policy>` | `when-asked` (default), `always`, or `never` independent verification |
| `--ensemble` | enable the uncertainty band and second-opinion path for this run over the `[ensemble]` config table |
| `--resume-on-retry` | on a retry, resume the replaced backend session (`claude --resume`, `agy --conversation`) |
| `--escalation-timeout <SECONDS>` | stop waiting in `needs_human` after N seconds, leaving the question recorded (exit `3`) |
| `--simulate-model` | use the offline simulated decision model instead of Jev |
| `--pass-env <KEY>` | forward one variable from the client shell to workers/evidence commands (repeatable) |
| `--no-daemon` | run embedded in this process (no daemon/socket/web) |
| `--quiet` | suppress per-event output |
| `--socket <PATH>` / `--data-dir <PATH>` | daemon endpoint / state directory overrides |

Workers and permissions:

- **`pi` / `agy` / `claude`** — the installed CLI must be on the forwarded `PATH` and logged in.
  `doctor --probe-workers` verifies the stream format per machine. Under `sandboxed`, `pi` has no
  sandbox flag and is refused at startup unless `--external-sandbox` is asserted; `auto-approve`
  requires `AFTMAN_ACK_UNSANDBOXED=1` in the client environment.
- **`claude`** under `sandboxed` accepts edits and denies shell prompts. A per-repository operator
  allowlist in `~/.config/aftman/config.toml` lets specific tool patterns run:

  ```toml
  [workers.claude.allowed_tools]
  "/home/me/project" = ["Bash(python3 -m unittest:*)", "Bash(git diff:*)"]
  ```

  Keys are matched by the repository's canonical path; entries are passed as literal
  `--allowedTools` values only under `sandboxed`, and recorded on the run.
- **`herdr:pane`** — run the worker as a live agent in a herdr pane instead of a hidden subprocess:

  ```bash
  aftman run --repo . --job "..." --worker herdr:pane --kind claude
  ```

  Requires `HERDR_ENV=1` (and a herdr session); `interactive` permissions are allowed here, and
  are what a kind other than `claude`, `agy` or `pi` needs. With
  `HERDR_ENV` unset, **no herdr process is executed**: for `pi`/`agy`/`claude` aftman falls back to
  the ordinary subprocess backend and records why (`launch.herdr`); other kinds are refused.
  `blocked` becomes a `worker_blocked` escalation and resumes on answer. The pane id is recorded as
  the worker's `artifact_ref`.
- **`generic`** — an operator-supplied argv template run in the repository with the scrubbed
  environment (never through a shell).
- **`simulated`** — in-process worker used by `demo` and the offline suite.

## Driving a run

A daemon owns runs and keeps state in `--data-dir` (default `$XDG_STATE_HOME/aftman`, or
`~/.local/state/aftman`). The socket defaults to `$XDG_RUNTIME_DIR/aftman/aftman.sock`, else
`~/.aftman/aftman.sock`. The first command that needs a daemon auto-starts one detached.

```bash
aftman serve [--socket PATH] [--data-dir PATH] [--bind ADDR] [--print-url]   # foreground
aftman status                    # exit 1 when not running
aftman stop                      # graceful shutdown (cancels live runs)

aftman ls [--status ...] [--limit N]
aftman show <run-id|prefix|--last>
aftman watch <run-id|prefix|--last>       # TUI; plain event log when not a TTY
aftman logs <run-id> [-f]
aftman decisions <run-id>                 # every proposal, suppression, invariant, ensemble resolution
aftman steer <run-id> "guidance"
aftman cancel <run-id>
aftman answer <run-id> <escalation-id> [--accept | --recheck | --stop | --claim-complete] [TEXT]
aftman purge <run-id> | --all
aftman responsibilities list | show <id>
aftman usage [--since 7d] [--run-id ID]
aftman doctor [--repo PATH] [--probe] [--probe-workers] [--models]
```

Escalations are first-class. `aftman run` prints the escalation id, the question, and the exact
`aftman answer ...` command, then exits `3`. Possible answers:

- `--accept` — accept the uncertainty and continue (never enables a directive);
- `--recheck` / `--claim-complete` — ask for fresh evidence and re-assessment (claim-complete
  satisfies no conjunct by itself);
- `--stop` — stop the run (`Cancelled`);
- free text (or guidance with a decision) — deliver guidance to the worker as a steer where the
  backend supports it, or record that it was not delivered.

A parked run waits indefinitely by default; pass `--escalation-timeout <SECONDS>` to end it with
the question recorded after that long. `show`, `decisions`, and the web/TUI expose the event log
and open escalations so "why did it do that?" is answerable without rerunning anything.

## Configuration

`config.toml` is read from `$XDG_CONFIG_HOME/aftman/config.toml`, else
`~/.config/aftman/config.toml`. Tables are parsed with `deny_unknown_fields`, so a typo is an error
rather than a silent default.

```toml
[jev]
# Ordered model shortlist across systems/accounts; each "<system>/<model>". With no [jev]
# table, TYPESAFE_API_KEY/BASE_URL/DEFAULT_MODEL and AFTMAN_JEV_MODELS define one "default" system.
candidates = ["typesafe/jev-latest"]

[jev.systems.typesafe]
base_url = "https://api.typesafe.ai"
api_key_env = "TYPESAFE_API_KEY"   # variable in env or ~/.config/aftman/.env

# [jev.systems.openrouter]
# base_url = "https://openrouter.ai/api"
# api_key_env = "OPENROUTER_API_KEY"

[workers]
resume_on_retry = false            # read; --resume-on-retry turns it on for one run

[workers.claude.allowed_tools]      # read; operator allowlist per canonical repo path
# "/home/me/project" = ["Bash(python3 -m unittest:*)"]

# The coding models `--worker auto` may choose from, in order of preference.
# [[workers.models]]
# model = "claude/claude-haiku-5-5"   # <backend>/<model>: pi, agy or claude
# strength = "light"                  # light | standard | strong
# effort = "low"                      # optional
# [[workers.models]]
# model = "claude/claude-opus-5-6"
# strength = "strong"

[ensemble]
enabled = false                     # read; --ensemble turns it on for one run
uncertainty_margin = 0.15
confidence_floor = 0.60
framing_tolerance = 0.15
max_opinions_per_run = 20
max_evidence_refreshes_per_check = 3
opinion_timeout_seconds = 120
per_check_cooldown_cycles = 10
consecutive_contests_before_human = 2
rungs = ["refresh_evidence", "reframe_same_model", "human"]

[web]
enabled = false                     # read by aftman serve; enabled by --bind too
bind = "127.0.0.1:8787"
auth = "loopback"                   # loopback | token | none
allowed_repo_roots = ["/home/me/Development"]   # defaults to $HOME under loopback
allowed_hosts = []                  # extra Host values, e.g. a tailnet hostname
```

`[jev]` is read by `aftman-jev`: `[jev].candidates` is the user-chosen ordered shortlist and
`[jev.systems.<name>]` describes each provider system/account (`base_url` and the environment
variable named by `api_key_env`). Other sections in the design (`[jev.budget]`, `[obs]`,
`[runtime]`, `[herdr]`, `[workers.permissions]`, `[workers.pi]`, `[workers] trust_project_config`,
`[ensemble.judge]`) are not read yet and are refused if present. The legacy single-system provider
settings live in the environment or `~/.config/aftman/.env` (environment wins):

| Variable | Purpose |
| --- | --- |
| `TYPESAFE_API_KEY` / `AFTMAN_JEV_API_KEY` | Jev credential (never forwarded to workers) |
| `TYPESAFE_BASE_URL` | provider base URL; must be HTTPS or loopback |
| `TYPESAFE_DEFAULT_MODEL` / `AFTMAN_JEV_MODEL` | decision model name (e.g. `jev-latest`) |
| `AFTMAN_JEV_MODELS` | ordered model fallback list for the legacy single-system configuration, comma-separated (e.g. `jev-strong,jev-latest`); tried on credit/quota, auth, rate-limit, transport, timeout, or server failures, never on malformed answers; ignored when `[jev]` configures systems/candidates |
| `AFTMAN_JEV_TIMEOUT_SECONDS`, `_MAX_RETRIES`, `_MAX_RETRY_AFTER_SECONDS` | request bounds |
| `AFTMAN_JEV_PAIR_BUDGET_BYTES`, `_REQUEST_BUDGET_BYTES` | request budget caps |
| `AFTMAN_DATA_DIR`, `AFTMAN_SOCKET` | daemon state directory / socket |
| `AFTMAN_WEB_TOKEN` | bearer token for the web surface |
| `AFTMAN_ACK_UNSANDBOXED=1` | client-side acknowledgement for `--permissions auto-approve` |
| `HERDR_ENV`, `HERDR_PANE_ID`, `HERDR_WORKSPACE_ID`, `HERDR_TAB_ID`, `HERDR_SOCKET_PATH` | herdr session context, forwarded when present |

If Jev's primary model runs out of credits or is unavailable, use `[jev].candidates` to give an
ordered shortlist across configured systems (or `AFTMAN_JEV_MODELS=primary,backup,...` for one
legacy system). Each candidate is `<system>/<model>`; up to 16 systems and 16 candidates are
accepted, duplicate candidates are dropped, and order is the fallback order. A system whose
credential (`api_key_env`) is missing is not callable and is skipped in the call chain; fallback
happens on credit/quota (402), auth, rate-limit, transport, timeout, or server errors, never on
malformed/missing/invalid answers. A failed candidate rests (a minute for an outage or rate limit,
ten for no credit or a refused key) while the next one answers, then your order applies again.

`aftman doctor` prints the systems, candidates, and credential sources without printing secret
values; `aftman doctor --models` queries each configured system's `GET /v1/models` listing,
prints up to 16 models per system, and checks the shortlist against it without spending tokens.
Each assessment/usage entry records the model that actually answered, and `aftman decisions` shows
which candidates were passed over and why. The shortlist is explicit
operator configuration: aftman does not auto-discover credentials or rank models by strength.

`--worker auto` does the same for the coding model: you list the models and say how strong each is,
aftman matches the job to a strength, and it moves to the next model when one is out of credit or
unavailable. See [docs/04-workers.md §14](docs/04-workers.md).

Command evidence providers live in `$XDG_CONFIG_HOME/aftman/evidence.toml` (or
`~/.config/aftman/evidence.toml`); they run with the same scrubbed environment and bounds as
workers, and their output is evidence a check can select or a test summary can parse. Responsibility
definitions can be overridden with `AFTMAN_RESPONSIBILITIES_DIR`; see
[docs/05-responsibilities.md](docs/05-responsibilities.md).

## Preflight and live validation

```bash
aftman doctor --repo /path/to/repo     # provider resolved, CLI versions/--help flags, repo observable, config valid
aftman doctor --models                 # list each configured system's models; check candidate shortlist (no tokens)
aftman doctor --probe                  # one billable Jev question: reachability + latency
aftman doctor --probe-workers          # one trivial turn per installed CLI, decoded with the real stream decoder
```

`doctor` re-derives the flag list from the argv each backend actually builds, so CLI drift is
reported before a run; `--probe-workers` also verifies `pi --mode rpc` before `--steer` is unlocked
on that machine; `--models` queries each configured provider system's model listing and checks the
chosen shortlist without spending tokens. A bad `[jev]` table is reported without hiding the rest
of the preflight. The full protocol, evidence recording steps, and pass criteria are in
[docs/10-live-validation.md](docs/10-live-validation.md).

## Web UI and remote access

The web surface binds loopback by default and needs no token there. `aftman serve --bind <addr>`
enables it; a non-loopback bind is **refused to start** unless `auth = "token"` and a token is
configured (or generated and printed once by `serve`). `POST /v1/runs` is restricted to
`allowed_repo_roots`.

To reach it from a laptop or phone, prefer Tailscale rather than exposing a port — `tailscale serve`
proxies to the loopback bind and terminates HTTPS with a tailnet certificate:

```bash
aftman serve --bind 127.0.0.1:8787
tailscale serve --bg 8787                 # https://<machine>.<tailnet>.ts.net
```

Because the proxy forwards the tailnet hostname, add it to the allow-list — the web surface only
answers to loopback `Host` values otherwise, which is what stops a DNS-rebinding page from reading
your runs:

```toml
# ~/.config/aftman/config.toml
[web]
enabled = true
bind = "127.0.0.1:8787"
auth = "loopback"
allowed_hosts = ["<machine>.<tailnet>.ts.net"]
```

For a bind on a real interface (`0.0.0.0`) set `auth = "token"` and export
`AFTMAN_WEB_TOKEN=$(openssl rand -hex 32)`. `tailscale funnel` (the public internet) is
discouraged for the same reason. Cookie, `?token=` login, and Host/Origin rules are documented in
[docs/08-security.md](docs/08-security.md) §4.

## Development and tests

The design is written down before the code, and `docs/` is the contract. Common commands:

```bash
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
env -i PATH="$PATH" HOME="$HOME" cargo test --workspace
```

The suite is offline: no network, no credentials, and no real agent or herdr binary is invoked.
`SimulatedWorker`, `SimulatedModel`, recorded stream fixtures, and fake executables cover the
runtime, daemon, CLI, web, and herdr backend. `AGENTS.md` records the repository's hard rules and
working notes.

## Design commitments

1. **Jev supervises; it never decides.** The model returns probabilities. Rust returns directives.
   Every action depends on non-semantic invariants (attempts left, has a verifier run, are finish
   thresholds jointly satisfied) that belong in deterministic policy.
2. **One protocol, three surfaces.** A daemon owns runs and emits one event stream. The CLI, TUI,
   web UI, and herdr are clients of the same protocol. herdr is never required, and the browser is
   never required.
3. **The supervisor key never reaches a worker.** `TYPESAFE_*` and `AFTMAN_*` credentials are
   stripped from every worker and evidence subprocess environment; the one exception is the
   daemon's own auto-start re-exec.
4. **Bounded observation.** Aftman never dumps a repository into a model. Every field has a byte
   cap, untrusted text is sanitized, and a request budget shrinks the request before it is sent.
5. **Append-only, replayable runs.** `events.jsonl` is the source of truth. A run can be replayed
   offline, including model calls, refreshes, and second opinions. Every writer appends to the
   store before emitting to subscribers, in `seq` order.
6. **Offline tests.** The test suite never touches the network and never invokes a real agent
   binary.

## Documentation

- **New here?** Read the [visual explainer](explainer/index.html) first — one self-contained HTML
  page, no build step, no network. Open the file directly, or serve it over a tailnet. It is a
  narrative rendering of the docs below; where the two disagree, the docs win.
- **Working on the code?** Start with [docs/README.md](docs/README.md).

| Doc | What it covers |
| --- | --- |
| [docs/01-hld.md](docs/01-hld.md) | Goals, non-goals, components, the two loops, surfaces |
| [docs/02-lld.md](docs/02-lld.md) | Crates, traits, types, state machine, events, protocol, config |
| [docs/03-jev.md](docs/03-jev.md) | The System One wire contract, budgeting, errors, usage |
| [docs/04-workers.md](docs/04-workers.md) | `Worker` trait, pi/agy/claude/generic/herdr backends, verifier missions, steering |
| [docs/05-responsibilities.md](docs/05-responsibilities.md) | Checks, TOML definitions, routing, policy |
| [docs/06-ensemble.md](docs/06-ensemble.md) | The ensemble, second opinions, escalation semantics |
| [docs/07-surfaces.md](docs/07-surfaces.md) | Standalone CLI, TUI, herdr, web UI + Tailscale |
| [docs/08-security.md](docs/08-security.md) | Credentials, subprocess hygiene, web auth, observation security |
| [docs/09-plan.md](docs/09-plan.md) | Milestones, status, and work breakdown |
| [docs/10-live-validation.md](docs/10-live-validation.md) | Runbook and pass criteria for a live validation |

## Credits

Aftman is an independent Rust implementation inspired by
[thruwire/foreman](https://github.com/thruwire/foreman) (MIT). The responsibility decomposition,
the observation boundaries, and the control-plane discipline are derived from that project. The
worker backends, the surfaces, and the ensemble path are aftman's own.

License: MIT.
