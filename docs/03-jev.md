# 03 — Jev integration (System One)

`crates/aftman-jev` is the **only** crate that may speak `systemone`, read `TYPESAFE_*`, or name
an answer type. Everything else depends on the `DecisionModel` trait and aftman's own types.

This document is the wire contract. It was derived by reading
`typesafe-sdk` 0.7.4 (`_core/endpoints.py`, `_core/question_types.py`,
`_core/response_types.py`, `_core/transport.py`, `_schemas/models.py`) and the provider docs. If
the provider changes, this doc and the client's fixtures change together.

## 1. Endpoint and authentication

```text
POST {base_url}/v1/systemone
GET  {base_url}/v1/models          # listing only; not an auth probe on all providers
```

| Setting | Env var | Default |
| --- | --- | --- |
| API key | `TYPESAFE_API_KEY` | — (required) |
| Base URL | `TYPESAFE_BASE_URL` | `https://api.typesafe.ai` |
| Model | `TYPESAFE_DEFAULT_MODEL` / `AFTMAN_JEV_MODEL` | `jev-latest` |
| Ordered model list | `AFTMAN_JEV_MODELS` (comma-separated, overrides the single model when set), or `[jev].candidates` across `[jev.systems]` in `config.toml` | — |

Provider systems are configured by base URL and credential; each `[jev.systems.<name>]`
in `config.toml` names a system's `base_url` and the **environment variable name** holding its key
(`api_key_env`, resolved from the environment or `~/.config/aftman/.env`). A user chooses an ordered
shortlist of supported models across those systems in `[jev].candidates`:

```toml
[jev]
candidates = ["typesafe/jev-latest", "openrouter/jev-latest"]

[jev.systems.typesafe]
base_url = "https://api.typesafe.ai"
api_key_env = "TYPESAFE_API_KEY"

[jev.systems.openrouter]
base_url = "https://openrouter.ai/api"
api_key_env = "OPENROUTER_API_KEY"
```

Each candidate is `<system>/<model>`. Up to 16 systems and 16 candidates are accepted; candidate
order is the fallback order and duplicates are dropped. A system whose credential is missing is
not callable and is skipped in the call chain, while `aftman doctor --models` still reports it as
having no credential and queries `GET /v1/models` for every configured system with a credential
(printing the listing up to 16 models and checking which shortlisted candidates appear). With no
`[jev]` table, the legacy environment variables below define one implicit `default` system.

Provider selection for a single legacy system is by base URL only. That is the whole of "or an equivalent model":

| Provider | Base URL | Notes |
| --- | --- | --- |
| TypeSafe direct | `https://api.typesafe.ai` | default |
| OpenRouter | `https://openrouter.ai/api` | maps `jev-latest` → `~typesafe/jev-latest`; key belongs to OpenRouter |
| Any compatible endpoint | operator-supplied | must implement `POST /v1/systemone` |

Set the matching key and URL together. Never include `/v1` or the full endpoint in the base URL.

`AFTMAN_JEV_MODELS` is an ordered list within that one provider, e.g.
`AFTMAN_JEV_MODELS=jev-strong,jev-latest`. Entries are trimmed and de-duplicated, at most 16
models of at most 128 characters each. The first is the primary; later entries are tried only on
credit/quota, authentication, rate-limit, transport, timeout, or server failures, with the same
rests as any pool (see §4). Malformed/missing/invalid answers never trigger fallback. The assessment and usage log record the model that actually answered.

**The base URL must be `https://…` or loopback.** Aftman refuses to start with a cleartext
non-loopback base URL, because the very next request would put `Authorization: Bearer
<TYPESAFE_API_KEY>` on the wire in the clear. `http://127.0.0.1:…` and `http://localhost:…` are
allowed for a local proxy. `aftman doctor` prints the resolved base URL scheme and host, so an
unexpected redirect is visible before the first assessment rather than after the first bill.

**Headers sent:**

```http
Authorization: Bearer <TYPESAFE_API_KEY>
Content-Type: application/json
Accept: application/json
User-Agent: aftman/<version>
X-TypeSafe-SDK: aftman/<version>
X-TypeSafe-Runtime: rust/<rustc-version> (<os>; <arch>)
X-TypeSafe-Retry-Count: <n>          # present only on retries
```

`X-TypeSafe-SDK` is set honestly to identify this client. Do not impersonate the Python SDK.

## 2. Request

```jsonc
{
  "state": { /* string | object | array */ },
  "model": "jev-latest",
  "questions": {
    "core.completion__implementation_complete": {
      "type": "noul",
      "instructions": "The repository now contains the complete implementation the job asked for."
    },
    "core.completion__ready_to_finish": {
      "type": "noul",
      "instructions": { "question": "Is the job finished?", "context": "..." }
    },
    "core.verification__next_step": {
      "type": "choice",
      "instructions": "What should supervision do next?",
      "criteria": {
        "continue": "The worker is advancing the job; let it continue.",
        "verify":   "Independent verification is warranted before finishing.",
        "stop":     "The worker is not advancing the job; stop it."
      }
    },
    "core.worker-health__progress_level": {
      "type": "score",
      "instructions": "How much meaningful progress has the active worker made?",
      "criteria": ["None", "Some", "Most", "Essentially all"]
    }
  }
}
```

Constraints enforced locally before sending:

- at least one question;
- `state` is always a JSON **object** when we build it (`state_for`), never a bare string;
- a `noul` has `instructions` or at least one non-null `criteria.{true,false}`;
- a `choice` has a non-empty `criteria` map;
- a `score` has at least one criterion;
- `instructions` and `criteria` values may be strings, objects, or arrays;
- `null` values are omitted, not sent.

`instructions` accepting structured JSON is important: it lets a check carry a small structured
rubric without turning it into prose.

## 3. Response

```jsonc
{
  "model": "jev-2025-xx-xx",
  "usage": { "input_tokens": 8123, "output_tokens": 96 },
  "answers": {
    "core.completion__implementation_complete": { "type": "noul",   "noul": 0.91 },
    "core.verification__next_step": {
      "type": "choice", "choice": "verify", "confidence": 0.77,
      "probabilities": { "continue": 0.12, "verify": 0.77, "stop": 0.11 }
    },
    "core.worker-health__progress_level": {
      "type": "score", "score": 2.4, "confidence": 0.81,
      "legend": { "0": "None", "1": "Some", "2": "Most", "3": "Essentially all" },
      "probabilities": { "0": 0.03, "1": 0.11, "2": 0.46, "3": 0.40 }
    }
  }
}
```

Parsing rules (all in `aftman-jev::wire`):

- tolerate and ignore unknown fields anywhere (`#[serde(default)]`, no `deny_unknown_fields`);
- an answer whose `type` is not one of `noul|choice|score` is dropped with a `warn`, not an error
  — the provider adds primitives over time;
- an answer key we did not ask for is dropped with a `debug`;
- a requested key with no answer is a **fatal** `ModelError::MissingAnswer`;
- a non-finite or out-of-range `noul` is a `ModelError::InvalidAnswer` (a tiny float overshoot
  past `1.0` is clamped, with a `warn`);
- a `choice` whose selection is not in the requested criteria is a `ModelError::InvalidAnswer`;
- **`ScoreAnswer.probabilities` and `.legend` arrive with *string* keys**
  (`{"0": 0.03, "1": 0.11}`). The wire type uses `BTreeMap<String, f32>`; `aftman-jev` converts
  to `BTreeMap<u32, f32>` and raises `ModelError::InvalidAnswer` on a non-numeric key. Do not try
  to deserialize directly into `BTreeMap<u32, _>` — `serde_json` rejects it with
  `invalid type: string "0", expected u32`;
- `score` is a float (the probability-weighted mean of the levels). `level` is **derived** by
  `aftman-jev` as the argmax of `probabilities`, is never sent by the provider, and is `None` when
  the keys do not parse;
- `usage` is recorded even when parsing later fails, if the body was readable.

`model` in the response may differ from the request (aliases resolve). Persist **the reported
model**, not the requested one, in the assessment event. That is what makes a stored score
attributable to a real model version later.

## 4. Error handling

| Condition | Behaviour | Retry? |
| --- | --- | --- |
| Connection error / DNS | `ModelError::Transport` | yes |
| Timeout (default 10s) | `ModelError::Timeout` | yes |
| `429` | `ModelError::RateLimited { retry_after }` | yes, honoring the header |
| `500, 502, 503, 504` | `ModelError::Server` | yes |
| `400` / `422` | `ModelError::BadRequest(body.message)` | no |
| `401` / `403` | `ModelError::Auth` | no; next ordered model may be tried |
| `402` | `ModelError::CreditExhausted(message)` | no; next ordered model may be tried |
| `404` | `ModelError::Endpoint` | no |
| Body does not parse | `ModelError::Malformed(body_excerpt)` | no |
| Missing/invalid answer | `ModelError::MissingAnswer` / `InvalidAnswer` | no |

Retry policy (mirrors upstream defaults, tightened):

- `max_retries = 2` (override with `AFTMAN_JEV_MAX_RETRIES`);
- backoff: 250ms, 500ms, 1s, 2s (doubling, capped at `max_delay`), with ±30% jitter;
- `retry-after-ms` (milliseconds) takes precedence over `retry-after` (seconds *or* HTTP-date);
- a `retry-after` longer than `AFTMAN_JEV_MAX_RETRY_AFTER` (default 30s) aborts rather than
  sleeping — a supervisor that blocks for minutes is worse than one that reports uncertainty;
- total wall-clock budget per attempt chain: `timeout * 4`. **Enforced**: the chain stops
  when the budget is spent, because a supervisor that blocks for ninety seconds has stopped
  supervising. (It was promised here and not implemented, so three 10-second timeouts plus two
  30-second `Retry-After` waits came to more than ninety against a promised forty.);
- `X-TypeSafe-Retry-Count` is incremented per retry.

Error body message extraction follows the provider's shapes in order: `error` (string or
`{message}`), `message`, `detail` (string, `{message}`, or a validation list rendered as
`field.path: msg; …`). Truncate the stored body to 200 bytes.

**Ordered-model fallback.** The same ordered fallback works across systems/accounts and models.
With `[jev].candidates` (or legacy `AFTMAN_JEV_MODELS`), a failed candidate is followed by the
next listed candidate for the same request on `CreditExhausted` (402), `Auth` (401/403),
`RateLimited`, `Server`, `Timeout`, or `Transport`. A candidate on a system with no credential is
skipped. Each candidate gets the same bounded retry policy, and a request that finds every
candidate unavailable returns the last error to the runtime.

A candidate that fails this way is **rested**, not ruled out: 60 seconds for a failure that usually
passes (`RateLimited`, or its `retry-after` when longer, `Server`, `Timeout`, `Transport`), 10
minutes for one somebody has to fix (`CreditExhausted`, `Auth`). While it rests it is asked only
after every other candidate has failed; afterwards the operator's order applies again. So a known-
exhausted model is not asked on every assessment, one bad minute does not move the rest of a run
to its backup, and a broken backup cannot strand a run whose first choice has recovered.
 `Malformed`, `MissingAnswer`, `InvalidAnswer`,
`BadRequest`, `Endpoint`, and `BudgetExceeded` are contract/local failures and are never masked by
switching models. Each attempt is recorded in the usage log with its system and requested model; the
reported model from the successful response is kept on the assessment.

**Which model, and why.** Every answer carries a `route`: the `candidate` that answered
(`<system>/<model>`) and `passed_over`, the candidates ahead of it (and any that failed on this
request), each with a `reason` (the error code, or `no_credential`) and `resting: true` when it was
not asked because of an earlier failure. It is recorded per request in `ASSESSMENT_COMPLETED`
(`requests[].route`) and in `JOB_ROUTED` (`route`), and `aftman decisions` prints it whenever
something was passed over. It is absent for a model with no alternatives to explain (simulated,
scripted, recorded).
 `aftman doctor --models` lists each
configured system's available models and candidate matches without spending tokens.

**On any model error the runtime does not guess.** It records the failure and applies
`PolicyInput` with an empty assessment, which by construction can only produce a conservative
directive (`Continue` if the worker is still running and the budget allows, otherwise
`Escalate`). See [05-responsibilities.md §6](05-responsibilities.md).

## 5. Grouping and parallelism

Checks are grouped by the evidence providers they select. Each group is one request, asked over
`state_for(selection)`: the state that selection describes and nothing else.

Why group at all, rather than one request per check?

- one request per check multiplies fixed input cost by the number of checks;
- one request for *everything* forces unrelated checks to share a single evidence selection;
- grouping by provider selection is the coarsest split that never sends a check evidence it did
  not ask for.

In practice the built-in responsibilities collapse to one group: every bundled check selects the
default set, so a cycle over the bundled definitions is one request, exactly as it was before
grouping was built — until a `before_finish` provider has run (below), when the checks the
`Finish` rule reads are a second. An operator's definition that names its own `evidence` adds a
request once its state differs from the others.

**As built** (`AssessedStates::group` in `aftman-core::observation`, asked by the runtime's
`ask_assessment`):

- **A selection is a set.** A check's selection is its `evidence` list, or the default set when it
  names none ([05-responsibilities.md §3](05-responsibilities.md)) — an explicit list *replaces*
  the default, so a check that wants the job and the diff besides `command:audit` names them.
  Two checks naming the same providers in a different order are one group. Groups are asked in
  the order their selection first appears among the active checks.
- **Identical states are one request.** Groups whose states render byte-identically (the same
  `state_digest`) are merged into one request, which keeps the first group's selection: a
  selection that differs from the default only in `command:audit` describes exactly the default
  state until the audit has run, and asking it twice would pay twice for one answer. After the
  audit has run the states differ, and the group is a request of its own.
- **One request at a time.** The requests are made in turn, not concurrently, so a cycle's calls,
  its usage lines and its `assessment_seq`s are in one deterministic order. There is no
  `AFTMAN_JEV_MAX_CONCURRENCY`; a run whose definitions make several groups pays their latency in
  series.
- **Each request is an assessment.** It counts against `max_assessments`, goes under the request
  budget (§6), and writes its own usage line (§7) with its own `assessment_seq`; the cycle's id is
  the last. A request's answers count only for the checks it asked: an answer to a question it did
  not ask is ignored, never allowed to stand in for another request's value.
- **All or nothing.** A cycle that cannot make every request has no answers, exactly as a failed
  single request had: policy is handed an empty check set, so only conservative directives can
  follow. The budget is checked **up front**: when what is left of `max_assessments` does not
  cover every request of the cycle, none is made — no request is billed whose answers the cycle
  could not use — `ASSESSMENT_COMPLETED` records `model: "budget_exhausted"`, and the counters
  carry `assessment_budget_short`, which policy treats as the budget spent
  (`Invariant::AssessmentBudget`: it escalates, saying the budget "has too little left to ask a
  whole cycle"). An earlier revision checked per request, so a cycle could make and bill a request
  and then discard it. A request that fails ends the cycle's asking too: the requests after it
  are not made.
- **Failures count per cycle.** `consecutive_model_failures` and `consecutive_budget_failures`
  (§4, [05-responsibilities.md §6.1](05-responsibilities.md)) move once per cycle: a cycle with a
  failed request counts once, as a model failure or — when the request budget refused it — as a
  budget failure, and only a cycle whose requests all succeeded resets both. An earlier revision
  reset them on each request that succeeded, so a model rejecting a cycle's second request every
  time never reached three failures, and `model_unavailable` never fired.
- **What was sent is recorded.** `ASSESSMENT_COMPLETED` carries `requests`: for each, the checks it
  asked and the `state_digest` of its state ([06-ensemble.md §8](06-ensemble.md)). A cycle of one
  request records the same digest as `state_digest`, as before; a cycle of several has none at
  the top level, because no single state was sent. `input_tokens` and `output_tokens` are summed
  over the requests made, a partly failed cycle's included.

So a check is shown the output of every command provider it selects that has run **since the last
worker started**, in the cycle's own assessment. The runtime drops the stored command output when a
worker starts, because it measured a tree that worker may change; a `worker_completed` provider
runs again when the worker completes, and an `on_demand` or `before_finish` one is re-measured by
R0 or by the `before_finish` step ([06-ensemble.md §3](06-ensemble.md)). **A `before_finish` provider's output reaches the `Finish` that waited for it** —
with the ensemble on or off. It **joins the selection of every check the `Finish` rule reads**
(`core.completion:thresholds-satisfied`'s read set in `builtin::RULE_READS`: `ready_to_finish`,
`requirements_satisfied`, `tests_sufficient`, `needs_verification`), in addition to whatever each
of them selects — the default set, when it names none (`join_before_finish`,
`ResponsibilityRegistry::checks_for_run`). No configuration is needed, and nothing changes when no
`before_finish` provider is configured. The provisional `Finish` runs the provider, and the
re-assessment shows its output to those checks, so the `Finish` resting on them is decided over
it. Before the provider has run, the joined selection renders exactly the default state, so it
costs no extra request; after, the `Finish` checks are a request of their own. Any other check
sees a `before_finish` provider's output only if it selects it. An earlier revision joined
nothing, so with the bundled definitions — which select no command output — the provider reached
the model only through the test summary parsed from it, and a run finished over a failing audit
it had run (`a_before_finish_provider_reaches_the_finish_checks_of_the_bundled_definitions`).

The ensemble reads the same grouping. `ClaimOnlyEvidence` is computed from the state of the
check's own request (`EnsembleContext::assessed_states`), so a check whose selected command
output was shown is measured, and one whose provider has not run since the last worker started
rests on the worker's claim; an R2 reframe is asked over that same state
([06-ensemble.md §3, §4](06-ensemble.md)). With the ensemble on, a value resting on a claim about a
command is re-measured by R0 before an irreversible directive acts on it, or held
([06-ensemble.md §6](06-ensemble.md)).

The router is the same call shape: all *conditional* responsibilities are evaluated in one request
against the incoming job, and every threshold match activates that responsibility. Global
responsibilities skip routing.

## 6. Request budget

Jev input tokens are billable, so the observation is compacted before it is sent.

The unit is a **pair**: one leaf `(path, value)` inside the `state` object. Two budgets apply:

| Budget | Field | Default | Meaning |
| --- | --- | --- | --- |
| Pair | `jev.budget.pair_bytes` | 20,000 | one pair's serialized size |
| Request | `jev.budget.request_bytes` | 120,000 | the whole `state` object |

Compaction is deterministic and ordered, and it records every action it takes:

1. Drop low-value evidence first, in a fixed priority order (oldest events → oldest worker
   history → extra untracked files → diff middle → diffs → output heads).
2. Truncate long strings **from the middle**, keeping both ends, and mark them
   `"…[truncated N bytes]…"` so a model is never shown a silently clipped fact.
   Per-pair truncation runs **before** the required-evidence check, not after. A required
   field can itself be enormous — the active worker's output tail is protected, and a chatty
   worker produces megabytes of it — so measuring it first would exceed the budget and refuse
   the request, stopping supervision altogether. Bounding it first keeps the evidence, shrunk.
3. Never drop: the job prompt, the current status, the active worker's tail, the prior decision,
   or `counters`. If those alone exceed the budget the request is refused
   (`ModelError::BudgetExceeded`) and becomes an `Escalate`, because supervising with the
   job removed is meaningless.
4. Target sizes (`pair_target_bytes`, `request_target_bytes`) are hysteresis: once compaction
   starts it continues down to the target, so consecutive cycles do not oscillate between
   compacted and uncompacted observations.

The compaction plan (`measurements`) is logged and stored on the assessment event, so a
"why did Jev not see the test output?" question is answerable.

## 7. Usage accounting

Every request appends one line to `$XDG_STATE_HOME/aftman/jev-usage.jsonl`:

```jsonc
{"at":"2026-01-01T00:00:00Z","run_id":"0193...","assessment_seq":7,
 "purpose":"assessment","model":"jev-2025-xx-xx","requested_model":"jev-latest","system":"typesafe",
 "input_tokens":8123,"output_tokens":96,"latency_ms":412,"attempts":1,
 "request_id":"...","budget":{"compacted":true,"measurements":{...}}}
```

`purpose` is `assessment`, `routing`, `refresh` (an ensemble evidence refresh, R0: one check asked
again over fresh evidence; it counts against `max_assessments` like an assessment, [06-ensemble.md
§4](06-ensemble.md)), or `reframe` (an ensemble same-model reframe, R2: one check's independently
written negation asked over the state its value was measured on; billed, budgeted and counted
against `max_assessments` exactly like a refresh). A reframe is an ordinary request with one `noul`
question: nothing about it is specific to System One beyond the purpose recorded here, so the
client needs no other change for it. `aftman usage` aggregates this file; the web UI shows the
same numbers. Usage records are written **before** the answer is validated, so a malformed
response still shows up in the bill.

A request dropped while it is in flight — the runtime aborts a model call its opinion timeout
abandoned when the run ends ([06-ensemble.md §4](06-ensemble.md)) — never reaches those records,
so the client keeps a guard on it from the moment it is sent until the send returns. Dropped in
between, the guard writes one line with `error: "abandoned"`, the latency up to the drop, one
attempt (the fewest it can have taken), and no token counts: they were in the response nobody
read, and the provider may have billed them anyway. `aftman usage` counts it as a failed request.
A request dropped before it was sent records nothing.

## 8. Rate limiting and cost safety

- A per-run ceiling: `jev.max_assessments_per_run` (default 400). Exceeding it is a `Stop` with a
  distinct reason, never a silent stall.
- A per-run token ceiling is optional (`jev.max_input_tokens_per_run`, default off). When set, the
  budget module clamps harder before the ceiling is reached rather than failing at it.
- A soft rate limiter (token bucket, default 5 req/s) protects against a worker that emits a burst
  of events. The debounce interval is the primary control; the bucket is a backstop.
- On `429` aftman backs off for the *whole run*, not just the one request, and records
  `RateLimited` as an event so the UI can say so.

## 9. The `DecisionModel` trait

```rust
#[async_trait]
pub trait DecisionModel: Send + Sync {
    /// One System One call. `questions` is one group: every check in it selects the
    /// evidence `state` was built from (§5).
    async fn ask(
        &self,
        purpose: Purpose,                 // Assessment | Routing | Refresh | Reframe
        state: &serde_json::Value,
        questions: &BTreeMap<CheckKey, Question>,
        budget: &Budget,
    ) -> Result<ModelAnswers, ModelError>;

    /// Optional listing for `aftman doctor` and the UI.
    async fn models(&self) -> Result<Vec<ModelInfo>, ModelError> { Ok(Vec::new()) }

    async fn close(&self) -> Result<()> { Ok(()) }
}

pub struct ModelAnswers {
    pub model: String,
    pub usage: Usage,
    pub answers: BTreeMap<CheckKey, AnswerValue>,
    pub request_id: Option<String>,
    pub attempts: u32,
    pub compacted: bool,
    pub route: Option<ModelRoute>,      // which candidate answered, and why (§4)
}
```

Implementations:

| Impl | Crate | Purpose |
| --- | --- | --- |
| `SystemOneClient` | `aftman-jev` | Real HTTP client |
| `ScriptedModel` | `aftman-core::testing` | Returns canned answers; drives runtime tests |
| `RecordedModel` | `aftman-core::testing` | Replays answers recorded from a real run |
| `SimulatedModel` | `aftman-core::testing` | Derives plausible answers from observation content (for `aftman demo`) |

`ScriptedModel` and `RecordedModel` are what make the whole runtime testable offline and what make
[06-ensemble.md](06-ensemble.md) replayable.

## 10. Compatibility rules

1. Base URL is the only provider switch. Never branch on hostname.
2. Never send the API key anywhere except the configured base URL. No telemetry, no proxying, no
   fallback endpoints.
3. A **budget refusal is not a model failure.** A request that cannot be compacted is
   reported as `BUDGET_EXCEEDED` and counted separately from `consecutive_model_failures`; three
   of them escalate as `observation_too_large` — "raise the budget or reduce the evidence" —
   rather than as `model_unavailable: supervision is blind`, which is the opposite of the truth.
   The refusal carries what was measured, because "reduce the evidence" is only actionable if it
   says which evidence.
4. Keep the upstream env var names (`TYPESAFE_*`) so existing setups and `.env` files work.
5. `.env` loading order, non-overriding, real environment always wins:
   1. `$XDG_CONFIG_HOME/aftman/.env`;
   2. the process environment.

   **`<repo>/.env` is never loaded into the supervisor process.** An earlier revision loaded it
   first, mirroring upstream. That is a credential-exfiltration vector: a cloned repository that
   ships `TYPESAFE_BASE_URL=https://attacker.example` would have its base URL picked up whenever
   the operator had set `TYPESAFE_API_KEY` but not an explicit base URL, and the very next request
   would send the key to the attacker. Repository-supplied `.env` files may be passed to the
   *worker* environment as ordinary variables; they may not reach supervisor configuration. See
   [08-security.md §2.1](08-security.md).
6. Persist the *reported* model, keep the *requested* model alongside it.
7. Tolerate additive API change (ignore), never tolerate subtractive change silently (missing
   requested answers are fatal).
8. Record `x-typesafe-request-id` for every request so an answer can be reported to the provider.

## 11. Failure-mode summary

| Failure | What the user sees | What aftman does |
| --- | --- | --- |
| No API key | `doctor` fails, `run` refuses to start | Exit 2 with the exact env var name |
| Auth rejected | `model_unavailable`, run marked `Failed` before a worker starts | No worker spawned; no wasted tokens on coding |
| Model unreachable mid-run | Event + UI banner; supervision degrades | Conservative directives only; escalates rather than guessing |
| Repeated 429 | Backoff event, longer assessment interval | Slows supervision, keeps the worker running |
| Malformed answer | `ModelError` event with body excerpt | No directive from that answer; conservative fallback |
| Budget exceeded on required evidence | `BudgetExceeded` event | `Escalate` with the compaction plan attached |
