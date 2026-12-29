//! The generic model pool: several provider systems/accounts and an ordered shortlist of
//! models.
//!
//! `SystemOneClient` is one endpoint + one credential + one model. `SystemOneEngine`
//! composes the candidates a user chose from the systems they have configured, and asks them
//! in that order. A candidate that is unavailable — out of credit, refused, unreachable — is
//! followed by the next one and **rested**: later requests ask it again only once its rest is
//! over, or when nothing else answers. It is never ruled out, so a run returns to the model
//! the operator prefers once that recovers, and a fallback that is itself broken cannot strand
//! a run whose first choice is healthy again. Contract and answer errors never fall back.
//!
//! The engine also exposes the provider listing per system for `aftman doctor --models`.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;
use tokio::time::Instant;

use aftman_core::clock::Clock;
use aftman_core::error::ModelError;
use aftman_core::ids::CheckKey;
use aftman_core::model::{
    AskContext, Budget, DecisionModel, ModelAnswers, ModelInfo, ModelRoute, PassedOver, Question,
};

use crate::client::{ProbeResult, SystemOneClient};
use crate::config::{JevSettings, ModelPoolSettings, ModelRef};
use crate::transport::SharedTransport;
use crate::usage::UsageRecorder;

/// How long a candidate rests after a failure that usually passes: a timeout, a dropped
/// connection, a server error, a rate limit (which may ask for longer).
pub const TRANSIENT_REST: Duration = Duration::from_secs(60);

/// How long a candidate rests after a failure someone has to fix: no credit, a refused key.
/// Finite, because a topped-up account should be used again within the run.
pub const ACCOUNT_REST: Duration = Duration::from_secs(600);

/// The reason recorded for a candidate whose system has no key here.
const NO_CREDENTIAL: &str = "no_credential";

/// Whether a failed model call should move to the next candidate, and for how long the one
/// that failed is then rested.
///
/// Contract/answer problems (`Malformed`, `MissingAnswer`, `InvalidAnswer`, `BadRequest`),
/// a wrong endpoint and local budget refusals do not fall back: another model would read the
/// same broken request or answer the same wrong shape, and silently switching would hide
/// a client/provider contract drift.
fn rest_after(error: &ModelError) -> Option<Duration> {
    match error {
        ModelError::Auth | ModelError::CreditExhausted(_) => Some(ACCOUNT_REST),
        ModelError::RateLimited { retry_after } => {
            Some(retry_after.unwrap_or_default().max(TRANSIENT_REST))
        }
        ModelError::Server { .. } | ModelError::Timeout(_) | ModelError::Transport(_) => {
            Some(TRANSIENT_REST)
        }
        _ => None,
    }
}

/// A provider's available-model listing, for `doctor --models`.
#[derive(Debug)]
pub struct SystemModelListing {
    pub system: String,
    pub configured: bool,
    pub result: Result<Vec<ModelInfo>, ModelError>,
}

struct EngineCandidate {
    reference: ModelRef,
    /// `None` when its system has no credential here: never asked, but still named in a
    /// route, so "why not that one?" has an answer.
    client: Option<SystemOneClient>,
}

#[derive(Clone, Copy)]
struct Rest {
    until: Instant,
    reason: &'static str,
}

/// The generic decision-model engine over configured systems and an ordered candidate list.
pub struct SystemOneEngine {
    pool: ModelPoolSettings,
    candidates: Vec<EngineCandidate>,
    /// One client per configured system, for model listings.
    systems: BTreeMap<String, SystemOneClient>,
    /// By candidate index. Held only to read or write an entry, never across an `await`.
    rests: Mutex<Vec<Option<Rest>>>,
    clock: Arc<dyn Clock>,
}

impl std::fmt::Debug for SystemOneEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SystemOneEngine")
            .field("systems", &self.pool.systems.keys().collect::<Vec<_>>())
            .field("candidates", &self.candidate_labels())
            .field("configured", &self.pool.is_configured())
            .finish()
    }
}

type Call<'a, T> = Pin<Box<dyn Future<Output = Result<T, ModelError>> + Send + 'a>>;

impl SystemOneEngine {
    /// Build the engine from a resolved pool. Only candidates whose system has a credential
    /// are ever asked; the others stay visible for routes and `list_models()`.
    #[must_use]
    pub fn new(
        pool: ModelPoolSettings,
        transport: SharedTransport,
        clock: Arc<dyn Clock>,
        usage: Option<Arc<UsageRecorder>>,
    ) -> Self {
        let client = |system: &str, settings: JevSettings| {
            let client = SystemOneClient::new(settings, Arc::clone(&transport), Arc::clone(&clock))
                .with_system(system);
            match &usage {
                Some(recorder) => client.with_usage(Arc::clone(recorder)),
                None => client,
            }
        };
        let systems = pool
            .systems
            .keys()
            .map(|name| {
                // A listing names no model; the settings need one only as a type.
                let listing = ModelRef {
                    system: name.clone(),
                    model: String::new(),
                };
                (
                    name.clone(),
                    client(name, pool.candidate_settings(&listing)),
                )
            })
            .collect();
        let candidates: Vec<EngineCandidate> = pool
            .candidates
            .iter()
            .map(|reference| {
                let settings = pool.candidate_settings(reference);
                EngineCandidate {
                    reference: reference.clone(),
                    client: settings
                        .is_configured()
                        .then(|| client(&reference.system, settings)),
                }
            })
            .collect();
        Self {
            rests: Mutex::new(vec![None; candidates.len()]),
            pool,
            candidates,
            systems,
            clock,
        }
    }

    #[must_use]
    pub fn pool(&self) -> &ModelPoolSettings {
        &self.pool
    }

    /// The callable candidates' labels, in order.
    #[must_use]
    pub fn candidate_labels(&self) -> Vec<String> {
        self.candidates
            .iter()
            .filter(|candidate| candidate.client.is_some())
            .map(|candidate| candidate.reference.label())
            .collect()
    }

    fn rests(&self) -> std::sync::MutexGuard<'_, Vec<Option<Rest>>> {
        self.rests.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Make one call on the first candidate that can answer it, and say which that was.
    ///
    /// Rested candidates are asked last rather than not at all: with every candidate resting,
    /// refusing without asking would blind a run whose model may have recovered.
    async fn first_answer<'a, T>(
        &'a self,
        call: impl Fn(&'a SystemOneClient) -> Call<'a, T> + Send + Sync,
    ) -> Result<(T, ModelRoute), ModelError> {
        let now = self.clock.instant();
        // Why each candidate has not answered this request, by index.
        let mut passed: Vec<Option<PassedOver>> = Vec::with_capacity(self.candidates.len());
        let (mut order, mut rested) = (Vec::new(), Vec::new());
        {
            let rests = self.rests();
            for (index, candidate) in self.candidates.iter().enumerate() {
                let over = |reason: &str, resting| {
                    Some(PassedOver {
                        candidate: candidate.reference.label(),
                        reason: reason.to_owned(),
                        resting,
                    })
                };
                let Some(client) = &candidate.client else {
                    passed.push(over(NO_CREDENTIAL, false));
                    continue;
                };
                match rests[index].filter(|rest| rest.until > now) {
                    Some(rest) => {
                        passed.push(over(rest.reason, true));
                        rested.push((index, client));
                    }
                    None => {
                        passed.push(None);
                        order.push((index, client));
                    }
                }
            }
        }
        order.append(&mut rested);

        let mut last = ModelError::Auth;
        let mut failed_now = Vec::new();
        for (index, client) in order {
            let label = self.candidates[index].reference.label();
            match call(client).await {
                Ok(answer) => {
                    self.rests()[index] = None;
                    // Only what explains the choice: those ahead of it in the operator's
                    // order, and any this request asked first.
                    let passed_over = passed
                        .into_iter()
                        .enumerate()
                        .filter(|(i, _)| *i < index || failed_now.contains(i))
                        .filter_map(|(_, over)| over)
                        .collect();
                    return Ok((
                        answer,
                        ModelRoute {
                            candidate: label,
                            passed_over,
                        },
                    ));
                }
                Err(error) => {
                    let Some(rest) = rest_after(&error) else {
                        return Err(error);
                    };
                    tracing::warn!(
                        candidate = %label,
                        error = %error,
                        code = error.code(),
                        rest_secs = rest.as_secs(),
                        "decision model unavailable; trying the next candidate"
                    );
                    self.rests()[index] =
                        self.clock.instant().checked_add(rest).map(|until| Rest {
                            until,
                            reason: error.code(),
                        });
                    passed[index] = Some(PassedOver {
                        candidate: label,
                        reason: error.code().to_owned(),
                        resting: false,
                    });
                    failed_now.push(index);
                    last = error;
                }
            }
        }
        Err(last)
    }

    /// List each configured system's available models (`GET /v1/models`), including systems
    /// with no credential as `Auth` so `doctor` can say why they are unavailable.
    pub async fn list_models(&self) -> Vec<SystemModelListing> {
        let mut listings = Vec::new();
        for (name, system) in &self.pool.systems {
            let configured = system.api_key.is_some();
            let result = if configured {
                match self.systems.get(name) {
                    Some(client) => SystemOneClient::models(client).await,
                    None => Err(ModelError::Auth),
                }
            } else {
                Err(ModelError::Auth)
            };
            listings.push(SystemModelListing {
                system: name.clone(),
                configured,
                result,
            });
        }
        listings
    }

    /// Probe the first candidate that answers, falling back exactly like `ask` (with no
    /// retries and a short timeout), and say which it was.
    ///
    /// # Errors
    /// The last candidate's error when none answered.
    pub async fn probe(&self) -> Result<(ProbeResult, ModelRoute), ModelError> {
        self.first_answer(|client| Box::pin(client.probe())).await
    }
}

#[async_trait]
impl DecisionModel for SystemOneEngine {
    async fn ask(
        &self,
        context: &AskContext,
        state: &Value,
        questions: &BTreeMap<CheckKey, Question>,
        budget: &Budget,
    ) -> Result<ModelAnswers, ModelError> {
        // Owned: the call closure outlives no borrow of this frame that `first_answer` can
        // name, and a request is far larger than these copies.
        let (context, budget) = (*context, *budget);
        let (state, questions) = (Arc::new(state.clone()), Arc::new(questions.clone()));
        let (mut answers, route) = self
            .first_answer(|client| {
                let state = Arc::clone(&state);
                let questions = Arc::clone(&questions);
                Box::pin(async move { client.ask(&context, &state, &questions, &budget).await })
            })
            .await?;
        answers.route = Some(route);
        Ok(answers)
    }

    async fn models(&self) -> Result<Vec<ModelInfo>, ModelError> {
        let system = self
            .candidates
            .iter()
            .find(|candidate| candidate.client.is_some())
            .and_then(|candidate| self.systems.get(&candidate.reference.system))
            .ok_or(ModelError::Auth)?;
        SystemOneClient::models(system).await
    }
}

#[cfg(test)]
mod tests {
    use super::{ACCOUNT_REST, SystemOneEngine, TRANSIENT_REST};
    use crate::config::{ModelPoolSettings, ModelRef, SystemSettings};
    use crate::transport::{FixtureResponse, FixtureTransport, HttpResponse, Transport};
    use crate::usage::UsageRecorder;
    use aftman_core::clock::{FixedClock, SystemClock};
    use aftman_core::error::ModelError;
    use aftman_core::ids::{AssessmentSeq, CheckKey, RunId};
    use aftman_core::model::{
        AskContext, Budget, DecisionModel, ModelAnswers, ModelRoute, PassedOver, Purpose, Question,
    };
    use serde_json::json;
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::time::Duration;

    fn pool() -> ModelPoolSettings {
        let mut systems = BTreeMap::new();
        for (name, base_url, key) in [
            ("alpha", "https://alpha.example.test", Some("alpha-key")),
            ("beta", "https://beta.example.test", Some("beta-key")),
            ("gamma", "http://127.0.0.1:9999", None),
        ] {
            systems.insert(
                name.to_owned(),
                SystemSettings {
                    name: name.to_owned(),
                    base_url: base_url.to_owned(),
                    api_key: key.map(str::to_owned),
                    credential: if key.is_some() {
                        crate::CredentialSource::Environment
                    } else {
                        crate::CredentialSource::Missing
                    },
                    api_key_env: key.map(|_| format!("{}_KEY", name.to_uppercase())),
                },
            );
        }
        let candidates = [
            ("alpha", "model-1"),
            ("beta", "model-2"),
            ("gamma", "model-3"),
            ("alpha", "model-4"),
        ]
        .into_iter()
        .map(|(system, model)| ModelRef {
            system: system.to_owned(),
            model: model.to_owned(),
        })
        .collect();
        ModelPoolSettings {
            systems,
            candidates,
            timeout: Duration::from_secs(5),
            retry: crate::RetryPolicy::default(),
            budget: Budget::default(),
        }
    }

    fn questions() -> BTreeMap<CheckKey, Question> {
        BTreeMap::from([(
            CheckKey::from("core.completion__ready_to_finish"),
            Question::noul("is it ready?"),
        )])
    }

    fn state() -> serde_json::Value {
        json!({
            "job": { "prompt": "add retries" },
            "factory_status": { "status": "running" }
        })
    }

    fn ok_body() -> serde_json::Value {
        json!({
            "model": "served-model",
            "usage": { "input_tokens": 10, "output_tokens": 2 },
            "answers": {
                "core.completion__ready_to_finish": { "type": "noul", "noul": 0.9 }
            }
        })
    }

    #[tokio::test(start_paused = true)]
    async fn fallback_crosses_systems_and_remembers_the_working_candidate()
    -> Result<(), Box<dyn std::error::Error>> {
        let transport = Arc::new(FixtureTransport::new(vec![
            FixtureResponse::Reply(HttpResponse::json(
                402,
                json!({"message": "alpha out of credits"}),
            )),
            FixtureResponse::Reply(HttpResponse::json(200, ok_body())),
            FixtureResponse::Reply(HttpResponse::json(200, ok_body())),
        ]));
        let engine = SystemOneEngine::new(
            pool(),
            Arc::clone(&transport) as Arc<dyn Transport>,
            Arc::new(FixedClock::epoch()),
            None,
        );
        let context = AskContext::for_run(Purpose::Assessment, RunId::new(), AssessmentSeq(1));
        // Gamma has no credential and is skipped entirely.
        assert_eq!(
            engine.candidate_labels(),
            vec!["alpha/model-1", "beta/model-2", "alpha/model-4"]
        );
        let answers = engine
            .ask(&context, &state(), &questions(), &Budget::default())
            .await?;
        assert_eq!(answers.model, "served-model");
        assert_eq!(
            answers.route,
            route(
                "beta/model-2",
                &[("alpha/model-1", "credit_exhausted", false)]
            )
        );

        let sent = transport.requests();
        assert_eq!(sent[0].url, "https://alpha.example.test/v1/systemone");
        assert_eq!(sent[0].header("Authorization"), Some("Bearer alpha-key"));
        assert_eq!(sent[1].url, "https://beta.example.test/v1/systemone");
        assert_eq!(sent[1].header("Authorization"), Some("Bearer beta-key"));
        assert_eq!(
            transport.body(0).map(|b| b["model"].clone()),
            Some(json!("model-1"))
        );
        assert_eq!(
            transport.body(1).map(|b| b["model"].clone()),
            Some(json!("model-2"))
        );

        // The next call starts at beta/model-2 rather than hitting alpha again, and says why.
        let answers = engine
            .ask(&context, &state(), &questions(), &Budget::default())
            .await?;
        assert_eq!(
            answers.route,
            route(
                "beta/model-2",
                &[("alpha/model-1", "credit_exhausted", true)]
            )
        );
        assert_eq!(transport.call_count(), 3);
        assert_eq!(
            transport.body(2).map(|b| b["model"].clone()),
            Some(json!("model-2"))
        );
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn contract_errors_do_not_fall_back_across_systems()
    -> Result<(), Box<dyn std::error::Error>> {
        let transport = Arc::new(FixtureTransport::new(vec![
            FixtureResponse::Reply(HttpResponse {
                status: 200,
                headers: Vec::new(),
                body: b"not json".to_vec(),
            }),
            FixtureResponse::Reply(HttpResponse::json(200, ok_body())),
        ]));
        let engine = SystemOneEngine::new(
            pool(),
            Arc::clone(&transport) as Arc<dyn Transport>,
            Arc::new(FixedClock::epoch()),
            None,
        );
        let context = AskContext::new(Purpose::Assessment);
        let error = engine
            .ask(&context, &state(), &questions(), &Budget::default())
            .await
            .expect_err("malformed must not fall back");
        assert!(matches!(error, ModelError::Malformed(_)), "{error:?}");
        assert_eq!(transport.call_count(), 1);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn each_configured_system_can_be_queried_for_available_models()
    -> Result<(), Box<dyn std::error::Error>> {
        let listing = |names: &[&str]| {
            HttpResponse::json(
                200,
                json!({ "models": names.iter().map(|n| json!({"name": n})).collect::<Vec<_>>() }),
            )
        };
        let transport = Arc::new(FixtureTransport::new(vec![
            FixtureResponse::Reply(listing(&["model-1", "model-4"])),
            FixtureResponse::Reply(listing(&["model-2"])),
        ]));
        let engine = SystemOneEngine::new(
            pool(),
            Arc::clone(&transport) as Arc<dyn Transport>,
            Arc::new(FixedClock::epoch()),
            None,
        );
        let listings = engine.list_models().await;
        assert_eq!(listings.len(), 3);
        assert_eq!(listings[0].system, "alpha");
        assert_eq!(
            listings[0]
                .result
                .as_ref()
                .map(|m| m.iter().map(|m| m.name.as_str()).collect::<Vec<_>>()),
            Ok(vec!["model-1", "model-4"])
        );
        assert_eq!(listings[1].system, "beta");
        assert_eq!(listings[2].system, "gamma");
        assert!(!listings[2].configured);
        assert_eq!(listings[2].result, Err(ModelError::Auth));
        let sent = transport.requests();
        assert_eq!(
            sent.len(),
            2,
            "gamma has no credential, so no request was made"
        );
        assert_eq!(sent[0].url, "https://alpha.example.test/v1/models");
        assert_eq!(sent[1].url, "https://beta.example.test/v1/models");
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn probe_falls_back_across_systems_too() -> Result<(), Box<dyn std::error::Error>> {
        let probe_body = json!({
            "model": "served-model",
            "usage": { "input_tokens": 10, "output_tokens": 2 },
            "answers": { "doctor__reachable": { "type": "noul", "noul": 0.9 } }
        });
        let transport = Arc::new(FixtureTransport::new(vec![
            FixtureResponse::Reply(HttpResponse::json(401, json!({"error": "bad key"}))),
            FixtureResponse::Reply(HttpResponse::json(200, probe_body)),
        ]));
        let engine = SystemOneEngine::new(
            pool(),
            Arc::clone(&transport) as Arc<dyn Transport>,
            Arc::new(FixedClock::epoch()),
            None,
        );
        let (result, chosen) = engine.probe().await?;
        assert_eq!(result.model, "served-model");
        assert_eq!(
            Some(chosen),
            route("beta/model-2", &[("alpha/model-1", "auth", false)])
        );
        assert_eq!(transport.call_count(), 2);
        Ok(())
    }

    fn route(candidate: &str, passed_over: &[(&str, &str, bool)]) -> Option<ModelRoute> {
        Some(ModelRoute {
            candidate: candidate.to_owned(),
            passed_over: passed_over
                .iter()
                .map(|(candidate, reason, resting)| PassedOver {
                    candidate: (*candidate).to_owned(),
                    reason: (*reason).to_owned(),
                    resting: *resting,
                })
                .collect(),
        })
    }

    fn fails(status: u16) -> FixtureResponse {
        FixtureResponse::Reply(HttpResponse::json(status, json!({ "message": "no" })))
    }

    fn answers() -> FixtureResponse {
        FixtureResponse::Reply(HttpResponse::json(200, ok_body()))
    }

    /// alpha then beta, no retries, on the paused clock the test advances.
    fn engine(script: Vec<FixtureResponse>) -> (SystemOneEngine, Arc<FixtureTransport>) {
        let mut pool = pool();
        pool.candidates.truncate(2);
        pool.retry = crate::RetryPolicy::none();
        let transport = Arc::new(FixtureTransport::new(script));
        let engine = SystemOneEngine::new(
            pool,
            Arc::clone(&transport) as Arc<dyn Transport>,
            Arc::new(SystemClock),
            None,
        );
        (engine, transport)
    }

    async fn ask(engine: &SystemOneEngine) -> Result<ModelAnswers, ModelError> {
        engine
            .ask(
                &AskContext::new(Purpose::Assessment),
                &state(),
                &questions(),
                &Budget::default(),
            )
            .await
    }

    #[tokio::test(start_paused = true)]
    async fn a_run_returns_to_its_first_choice_when_that_has_rested()
    -> Result<(), Box<dyn std::error::Error>> {
        for (status, rest) in [(503, TRANSIENT_REST), (402, ACCOUNT_REST)] {
            let (engine, _) = engine(vec![fails(status), answers(), answers(), answers()]);
            let chosen = |answers: ModelAnswers| {
                answers
                    .route
                    .map(|route| route.candidate)
                    .unwrap_or_default()
            };
            assert_eq!(chosen(ask(&engine).await?), "beta/model-2");
            tokio::time::advance(rest - Duration::from_secs(1)).await;
            assert_eq!(chosen(ask(&engine).await?), "beta/model-2");
            tokio::time::advance(Duration::from_secs(1)).await;
            let recovered = ask(&engine).await?;
            assert_eq!(recovered.route, route("alpha/model-1", &[]), "{status}");
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_broken_fallback_does_not_strand_a_first_choice_that_recovered()
    -> Result<(), Box<dyn std::error::Error>> {
        // One outage of alpha, and a beta with no credit: every candidate is resting, and the
        // next request must still reach alpha.
        let (engine, transport) = engine(vec![fails(503), fails(402), answers()]);
        let error = ask(&engine).await.err();
        assert!(
            matches!(error, Some(ModelError::CreditExhausted(_))),
            "{error:?}"
        );
        assert_eq!(ask(&engine).await?.route, route("alpha/model-1", &[]));
        assert_eq!(transport.call_count(), 3);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_resting_candidate_is_the_last_resort_not_ruled_out()
    -> Result<(), Box<dyn std::error::Error>> {
        let (engine, _) = engine(vec![fails(503), answers(), fails(503), answers()]);
        ask(&engine).await?;
        // beta, which is not resting, is asked first and fails; alpha answers.
        assert_eq!(
            ask(&engine).await?.route,
            route("alpha/model-1", &[("beta/model-2", "server", false)])
        );
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_candidate_without_a_key_is_named_in_the_route()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut pool = pool();
        pool.candidates.swap(0, 2);
        pool.candidates.truncate(2);
        let engine = SystemOneEngine::new(
            pool,
            Arc::new(FixtureTransport::new(vec![answers()])),
            Arc::new(SystemClock),
            None,
        );
        assert_eq!(
            ask(&engine).await?.route,
            route("beta/model-2", &[("gamma/model-3", "no_credential", false)])
        );
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_missing_answer_does_not_fall_back() -> Result<(), Box<dyn std::error::Error>> {
        let (engine, transport) = engine(vec![
            FixtureResponse::Reply(HttpResponse::json(
                200,
                json!({ "model": "m", "usage": {}, "answers": {} }),
            )),
            answers(),
        ]);
        let error = ask(&engine).await.err();
        assert!(
            matches!(error, Some(ModelError::MissingAnswer(_))),
            "{error:?}"
        );
        assert_eq!(transport.call_count(), 1);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn every_attempt_is_in_the_usage_log_with_its_system()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let recorder = Arc::new(UsageRecorder::in_state_dir(dir.path()));
        let mut pool = pool();
        // One model name on two systems: only the system tells the lines apart.
        pool.candidates = vec![
            ModelRef::parse("alpha/jev-latest")?,
            ModelRef::parse("beta/jev-latest")?,
        ];
        let engine = SystemOneEngine::new(
            pool,
            Arc::new(FixtureTransport::new(vec![fails(402), answers()])),
            Arc::new(SystemClock),
            Some(Arc::clone(&recorder)),
        );
        ask(&engine).await?;
        let lines: Vec<_> = recorder
            .read()?
            .into_iter()
            .map(|e| (e.system, e.requested_model, e.error))
            .collect();
        let model = "jev-latest".to_owned();
        assert_eq!(
            lines,
            [
                (
                    Some("alpha".to_owned()),
                    model.clone(),
                    Some("credit_exhausted".to_owned())
                ),
                (Some("beta".to_owned()), model, None),
            ]
        );
        Ok(())
    }
}
