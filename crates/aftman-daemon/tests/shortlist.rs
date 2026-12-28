//! `--worker auto`: how the runtime carries out a choice from the operator's shortlist
//! (`docs/04-workers.md` §14).
//!
//! Offline and in virtual time: scripted workers, and a model that answers only what is asked.

mod common;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;

use aftman_core::activity::StreamActivity;
use aftman_core::clock::SystemClock;
use aftman_core::definitions::DefinitionSet;
use aftman_core::error::ModelError;
use aftman_core::event::EventKind;
use aftman_core::evidence::EvidencePlan;
use aftman_core::ids::CheckKey;
use aftman_core::job::{Job, JobSource, RunConfig, WorkerKind};
use aftman_core::model::{
    AskContext, Budget, DecisionModel, ModelAnswers, ModelRoute, PassedOver, Question,
};
use aftman_core::responsibility::ResponsibilityRegistry;
use aftman_core::run::RunState;
use aftman_core::shortlist::{Candidate, Strength, Unavailable, demanding_key};
use aftman_core::testing::SimulatedModel;
use aftman_core::worker::{
    SteerOutcome, TerminateReason, Worker, WorkerCtx, WorkerError, WorkerEventSink, WorkerOutcome,
};
use aftman_daemon::{FactoryRuntime, RuntimeDeps, ShortlistedWorker, VecSink};
use aftman_store::{FileRunStore, RunStore};

type TestResult = Result<(), Box<dyn std::error::Error>>;
type Log = Arc<Mutex<Vec<String>>>;

/// Ends at once: with `error` as its agent's reason for failing, or successfully.
struct Scripted {
    label: String,
    error: Option<&'static str>,
    log: Log,
}

#[async_trait]
impl Worker for Scripted {
    fn kind(&self) -> WorkerKind {
        WorkerKind::Claude
    }

    fn supports_steering(&self) -> bool {
        false
    }

    fn can_resume(&self) -> bool {
        true
    }

    async fn run(
        &self,
        ctx: WorkerCtx,
        _sink: WorkerEventSink,
    ) -> Result<WorkerOutcome, WorkerError> {
        let resumed = if ctx.resume.is_some() { " resumed" } else { "" };
        self.log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(format!(
                "{} as {}{resumed}",
                self.label,
                ctx.model.unwrap_or_default()
            ));
        *ctx.activity.lock().unwrap_or_else(|e| e.into_inner()) = Some(StreamActivity {
            assistant_text: "working".into(),
            backend_session_id: Some("session-1".into()),
            terminal_error: self.error.map(str::to_owned),
            lines: 3,
            ..StreamActivity::default()
        });
        Ok(match self.error {
            Some(_) => WorkerOutcome::Failed { code: Some(1) },
            None => WorkerOutcome::Completed,
        })
    }

    async fn steer(&self, _message: &str) -> Result<SteerOutcome, WorkerError> {
        Ok(SteerOutcome::Unsupported)
    }

    async fn terminate(&self, _reason: TerminateReason) -> Result<(), WorkerError> {
        Ok(())
    }
}

/// The simulated model, answering as the second of two configured candidates.
struct Backup(SimulatedModel);

fn backup_route() -> ModelRoute {
    ModelRoute {
        candidate: "two/model".into(),
        passed_over: vec![PassedOver {
            candidate: "one/model".into(),
            reason: "credit_exhausted".into(),
            resting: false,
        }],
    }
}

#[async_trait]
impl DecisionModel for Backup {
    async fn ask(
        &self,
        context: &AskContext,
        state: &Value,
        questions: &BTreeMap<CheckKey, Question>,
        budget: &Budget,
    ) -> Result<ModelAnswers, ModelError> {
        let mut answers = self.0.ask(context, state, questions, budget).await?;
        answers.route = Some(backup_route());
        Ok(answers)
    }
}

struct Ran {
    /// The payload of the first `ASSESSMENT_COMPLETED`, and of `JOB_ROUTED`.
    assessed: Value,
    routing: Value,
    started: Vec<String>,
    routed: Value,
    /// The `choice` of each `WORKER_STARTED`.
    choices: Vec<Value>,
    state: RunState,
}

type Entry = (
    &'static str,
    Strength,
    Option<Unavailable>,
    Option<&'static str>,
);

/// Run to the end over `entries`, with the job this probably demanding.
async fn run(entries: &[Entry], demanding: f32) -> Result<Ran, Box<dyn std::error::Error>> {
    let dir = common::short_tempdir()?;
    let repo = dir.path().join("repo");
    std::fs::create_dir_all(&repo)?;
    let store: Arc<dyn RunStore> = Arc::new(FileRunStore::new(dir.path().join("state")));
    let sink = Arc::new(VecSink::new());
    let log = Log::default();
    let shortlist: Vec<ShortlistedWorker> = entries
        .iter()
        .map(|(label, strength, unavailable, error)| ShortlistedWorker {
            candidate: Candidate {
                label: format!("claude/{label}"),
                strength: *strength,
                unavailable: *unavailable,
            },
            kind: WorkerKind::Claude,
            model: (*label).to_owned(),
            worker: Arc::new(Scripted {
                label: (*label).to_owned(),
                error: *error,
                log: Arc::clone(&log),
            }),
        })
        .collect();
    let model: Arc<dyn DecisionModel> = Arc::new(Backup(
        SimulatedModel::new().with(demanding_key().as_str(), demanding),
    ));
    let runtime = FactoryRuntime::new(RuntimeDeps {
        config: RunConfig {
            worker: WorkerKind::Claude,
            resume_on_retry: true,
            min_assessment_interval: Duration::from_millis(10),
            skip_unchanged_assessments: false,
            ..RunConfig::default()
        },
        store: Arc::clone(&store),
        model,
        worker: Arc::clone(&shortlist[0].worker),
        registry: ResponsibilityRegistry::builtin(),
        definitions: DefinitionSet::bundled()?,
        evidence: EvidencePlan::default(),
        evidence_temp_dir: dir.path().join("tmp"),
        clock: Arc::new(SystemClock),
        sink: Arc::clone(&sink) as Arc<dyn aftman_daemon::EventSink>,
        notifier: None,
        ensemble: Default::default(),
        steering_grace: Duration::from_secs(30),
        launch: Default::default(),
        forwarded_env: Default::default(),
        jev_budget: Default::default(),
    })
    .with_shortlist(shortlist);
    let outcome = tokio::time::timeout(
        Duration::from_secs(600),
        runtime.run(Job {
            prompt: "Add retries.".into(),
            repo,
            source: JobSource::Cli,
        }),
    )
    .await??;
    let events = sink.events();
    let payloads = |kind: EventKind| -> Vec<Value> {
        events
            .iter()
            .filter(|event| event.kind == kind)
            .map(|event| event.payload.clone())
            .collect()
    };
    let started = log.lock().unwrap_or_else(|e| e.into_inner()).clone();
    Ok(Ran {
        assessed: payloads(EventKind::AssessmentCompleted)[0].clone(),
        routing: payloads(EventKind::JobRouted)[0].clone(),
        started,
        routed: payloads(EventKind::JobRouted)[0]["worker"].clone(),
        choices: payloads(EventKind::WorkerStarted)
            .iter()
            .map(|payload| payload["choice"].clone())
            .collect(),
        state: store.load(outcome.run_id).await?,
    })
}

#[tokio::test(start_paused = true)]
async fn the_jobs_difficulty_picks_the_model_and_the_run_says_why() -> TestResult {
    let entries: &[Entry] = &[
        ("big", Strength::Strong, None, None),
        ("small", Strength::Light, None, None),
    ];
    let ran = run(entries, 0.1).await?;
    assert_eq!(ran.started[0], "small as small");
    assert_eq!(ran.routed["candidate"], "claude/small");
    assert_eq!(ran.routed["needed"], "light");
    assert_eq!(ran.routed["demanding"], 0.1);
    assert_eq!(ran.choices[0], ran.routed);
    assert_eq!(
        ran.state.workers[0].candidate.as_deref(),
        Some("claude/small")
    );

    let ran = run(entries, 0.9).await?;
    assert_eq!(ran.started[0], "big as big");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_model_over_its_usage_limit_is_replaced_by_the_next_and_not_resumed() -> TestResult {
    let ran = run(
        &[
            (
                "absent",
                Strength::Light,
                Some(Unavailable::NotInstalled),
                None,
            ),
            (
                "spent",
                Strength::Light,
                None,
                Some("429 You have reached your usage limit."),
            ),
            ("next", Strength::Light, None, None),
        ],
        0.1,
    )
    .await?;
    assert_eq!(ran.started[0], "spent as spent");
    assert!(ran.started.len() > 1, "{:?}", ran.started);
    // Never the spent one again, and not its session on another model.
    assert_eq!(ran.started[1], "next as next");
    assert!(
        ran.started[1..].iter().all(|s| s.starts_with("next")),
        "{:?}",
        ran.started
    );
    assert_eq!(
        ran.choices[1]["passed_over"],
        serde_json::json!([
            { "candidate": "claude/absent", "reason": "not_installed" },
            { "candidate": "claude/spent", "reason": "usage_limit" },
        ])
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn an_ordinary_failure_keeps_the_model_and_a_spent_list_ends_with_a_person() -> TestResult {
    let ran = run(
        &[
            ("first", Strength::Light, None, Some("the tool crashed")),
            ("second", Strength::Light, None, None),
        ],
        0.1,
    )
    .await?;
    assert!(
        ran.started.iter().all(|s| s.starts_with("first")),
        "{:?}",
        ran.started
    );

    let ran = run(
        &[("only", Strength::Light, None, Some("quota exceeded"))],
        0.1,
    )
    .await?;
    assert!(ran.started.len() <= 3, "bounded: {:?}", ran.started);
    assert_eq!(ran.state.status.as_str(), "needs_human");
    // One strength: how demanding the job is would change nothing, so it is not asked.
    assert!(ran.routed.get("demanding").is_none(), "{}", ran.routed);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn the_run_records_which_decision_model_answered_and_why() -> TestResult {
    let ran = run(&[("only", Strength::Light, None, None)], 0.1).await?;
    let route = serde_json::to_value(backup_route())?;
    assert_eq!(ran.routing["route"], route);
    assert_eq!(ran.assessed["requests"][0]["route"], route);
    Ok(())
}
