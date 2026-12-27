//! The generic model pool: several provider systems/accounts and an ordered shortlist of
//! models, with the same ordered fallback semantics as a single system's model list.
//!
//! `SystemOneClient` is one endpoint + one credential + one model. `SystemOneEngine`
//! composes the candidates a user chose from the systems they have configured: each
//! candidate is a client for its own system and model, and a failed model is followed by
//! the next candidate on credit/quota, auth, transport, rate-limit, timeout, or server
//! errors. Contract/answer errors never fall back. The engine also exposes the provider
//! listing per system for `aftman doctor --models`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;

use aftman_core::clock::Clock;
use aftman_core::error::ModelError;
use aftman_core::ids::CheckKey;
use aftman_core::model::{AskContext, Budget, DecisionModel, ModelAnswers, ModelInfo, Question};

use crate::client::{ProbeResult, SystemOneClient, fallback_eligible};
use crate::config::{ModelPoolSettings, ModelRef};
use crate::transport::SharedTransport;
use crate::usage::UsageRecorder;

/// A provider's available-model listing, for `doctor --models`.
#[derive(Debug)]
pub struct SystemModelListing {
    pub system: String,
    pub configured: bool,
    pub result: Result<Vec<ModelInfo>, ModelError>,
}

struct EngineCandidate {
    reference: ModelRef,
    client: SystemOneClient,
}

/// The generic decision-model engine over configured systems and an ordered candidate list.
pub struct SystemOneEngine {
    pool: ModelPoolSettings,
    candidates: Vec<EngineCandidate>,
    /// One client per configured system, for model listings.
    systems: BTreeMap<String, SystemOneClient>,
    active: AtomicUsize,
}

impl std::fmt::Debug for SystemOneEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SystemOneEngine")
            .field("systems", &self.pool.systems.keys().collect::<Vec<_>>())
            .field(
                "candidates",
                &self
                    .candidates
                    .iter()
                    .map(|c| c.reference.label())
                    .collect::<Vec<_>>(),
            )
            .field("configured", &self.pool.is_configured())
            .finish()
    }
}

impl SystemOneEngine {
    /// Build the engine from a resolved pool. Only candidates whose system has a credential
    /// enter the callable chain; systems without credentials stay visible for `models()`/
    /// diagnostics.
    #[must_use]
    pub fn new(
        pool: ModelPoolSettings,
        transport: SharedTransport,
        clock: Arc<dyn Clock>,
        usage: Option<Arc<UsageRecorder>>,
    ) -> Self {
        let mut systems = BTreeMap::new();
        for (name, system) in &pool.systems {
            let model = pool
                .candidates
                .iter()
                .find(|candidate| candidate.system == *name)
                .map_or_else(String::new, |candidate| candidate.model.clone());
            let settings = crate::config::JevSettings {
                api_key: system.api_key.clone(),
                base_url: system.base_url.clone(),
                model,
                fallback_models: Vec::new(),
                timeout: pool.timeout,
                retry: pool.retry,
                budget: pool.budget,
            };
            let mut client =
                SystemOneClient::new(settings, Arc::clone(&transport), Arc::clone(&clock));
            if let Some(recorder) = &usage {
                client = client.with_usage(Arc::clone(recorder));
            }
            systems.insert(name.clone(), client);
        }

        let mut candidates = Vec::new();
        for reference in pool.available_candidates() {
            let settings = pool.candidate_settings(reference);
            let mut client =
                SystemOneClient::new(settings, Arc::clone(&transport), Arc::clone(&clock));
            if let Some(recorder) = &usage {
                client = client.with_usage(Arc::clone(recorder));
            }
            candidates.push(EngineCandidate {
                reference: reference.clone(),
                client,
            });
        }

        Self {
            pool,
            candidates,
            systems,
            active: AtomicUsize::new(0),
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
            .map(|candidate| candidate.reference.label())
            .collect()
    }

    /// The candidate currently selected (the primary, or the fallback that last answered).
    #[must_use]
    pub fn active_label(&self) -> String {
        if self.candidates.is_empty() {
            return String::new();
        }
        let index = self
            .active
            .load(Ordering::SeqCst)
            .min(self.candidates.len().saturating_sub(1));
        self.candidates[index].reference.label()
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

    /// Probe the currently selected candidate, falling back on availability errors exactly
    /// like `ask` (with no retries and a short timeout).
    pub async fn probe(&self) -> Result<ProbeResult, ModelError> {
        if self.candidates.is_empty() {
            return Err(ModelError::Auth);
        }
        let start = self
            .active
            .load(Ordering::SeqCst)
            .min(self.candidates.len().saturating_sub(1));
        let mut last = None;
        for index in start..self.candidates.len() {
            let candidate = &self.candidates[index];
            match candidate.client.probe().await {
                Ok(result) => {
                    let _ = self.active.fetch_max(index, Ordering::SeqCst);
                    return Ok(result);
                }
                Err(error) => {
                    if index + 1 < self.candidates.len() && fallback_eligible(&error) {
                        let _ = self.active.fetch_max(index + 1, Ordering::SeqCst);
                        tracing::warn!(
                            from = %candidate.reference.label(),
                            to = %self.candidates[index + 1].reference.label(),
                            error = %error,
                            code = error.code(),
                            "decision model probe failed; trying next ordered model"
                        );
                        last = Some(error);
                        continue;
                    }
                    return Err(error);
                }
            }
        }
        Err(last.unwrap_or(ModelError::Auth))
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
        if !self.pool.is_configured() {
            return Err(ModelError::Auth);
        }
        if self.candidates.is_empty() {
            return Err(ModelError::Auth);
        }
        let start = self
            .active
            .load(Ordering::SeqCst)
            .min(self.candidates.len().saturating_sub(1));
        let mut last = None;
        for index in start..self.candidates.len() {
            let candidate = &self.candidates[index];
            match candidate
                .client
                .ask(context, state, questions, budget)
                .await
            {
                Ok(answers) => {
                    let _ = self.active.fetch_max(index, Ordering::SeqCst);
                    return Ok(answers);
                }
                Err(error) => {
                    if index + 1 < self.candidates.len() && fallback_eligible(&error) {
                        let _ = self.active.fetch_max(index + 1, Ordering::SeqCst);
                        tracing::warn!(
                            from = %candidate.reference.label(),
                            to = %self.candidates[index + 1].reference.label(),
                            error = %error,
                            code = error.code(),
                            "decision model unavailable; falling back"
                        );
                        last = Some(error);
                        continue;
                    }
                    return Err(error);
                }
            }
        }
        Err(last.unwrap_or(ModelError::Auth))
    }

    async fn models(&self) -> Result<Vec<ModelInfo>, ModelError> {
        if self.candidates.is_empty() {
            let name = self.pool.systems.keys().next().cloned();
            if let Some(name) = name
                && let Some(client) = self.systems.get(&name)
            {
                return SystemOneClient::models(client).await;
            }
            return Err(ModelError::Auth);
        }
        let index = self
            .active
            .load(Ordering::SeqCst)
            .min(self.candidates.len().saturating_sub(1));
        let system = &self.candidates[index].reference.system;
        match self.systems.get(system) {
            Some(client) => SystemOneClient::models(client).await,
            None => Err(ModelError::Auth),
        }
    }

    async fn close(&self) -> Result<(), ModelError> {
        for candidate in &self.candidates {
            candidate.client.close().await?;
        }
        Ok(())
    }
}

/// The short description used in logs/diagnostics.
impl SystemOneEngine {
    /// The timeout used by every candidate.
    #[must_use]
    pub const fn timeout(&self) -> Duration {
        self.pool.timeout
    }
}

#[cfg(test)]
mod tests {
    use super::SystemOneEngine;
    use crate::config::{JevSettings, ModelPoolSettings, ModelRef, SystemSettings};
    use crate::transport::{FixtureResponse, FixtureTransport, HttpResponse, Transport};
    use aftman_core::clock::FixedClock;
    use aftman_core::error::ModelError;
    use aftman_core::ids::{AssessmentSeq, CheckKey, RunId};
    use aftman_core::model::{AskContext, Budget, DecisionModel, Purpose, Question};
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
        assert_eq!(engine.active_label(), "alpha/model-1");
        // Gamma has no credential and is skipped entirely.
        assert_eq!(
            engine.candidate_labels(),
            vec!["alpha/model-1", "beta/model-2", "alpha/model-4"]
        );
        let answers = engine
            .ask(&context, &state(), &questions(), &Budget::default())
            .await?;
        assert_eq!(answers.model, "served-model");
        assert_eq!(engine.active_label(), "beta/model-2");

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

        // The next call starts at beta/model-2 rather than hitting alpha again.
        engine
            .ask(&context, &state(), &questions(), &Budget::default())
            .await?;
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
        let result = engine.probe().await?;
        assert_eq!(result.model, "served-model");
        assert_eq!(engine.active_label(), "beta/model-2");
        assert_eq!(transport.call_count(), 2);

        // A client's own fallback list is empty: candidate settings are single-model.
        let settings: JevSettings = pool().candidate_settings(&pool().candidates[0]);
        assert!(settings.fallback_models.is_empty());
        Ok(())
    }
}
