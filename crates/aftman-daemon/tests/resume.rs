//! `--resume-on-retry`: how the runtime carries out a `Retry` that policy chose
//! (`docs/04-workers.md` §2.1).
//!
//! Offline and deterministic: a scripted worker that reports a backend session id, and a
//! model that calls the first worker stuck, so policy stops it (the backend cannot be
//! steered) and then retries. Virtual time throughout (`start_paused`).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;
use time::OffsetDateTime;
use tokio::sync::Notify;

use aftman_core::activity::StreamActivity;
use aftman_core::assessment::AnswerValue;
use aftman_core::clock::Clock;
use aftman_core::error::ModelError;
use aftman_core::event::EventKind;
use aftman_core::evidence::EvidencePlan;
use aftman_core::ids::CheckKey;
use aftman_core::job::{Job, JobSource, RunConfig, TaskKind, WorkerKind};
use aftman_core::log::Stream;
use aftman_core::model::{AskContext, Budget, DecisionModel, ModelAnswers, Question, Usage};
use aftman_core::responsibility::ResponsibilityRegistry;
use aftman_core::run::RunState;
use aftman_core::worker::{
    FreshStart, RetryContinuity, SteerOutcome, TerminateReason, Worker, WorkerCtx, WorkerError,
    WorkerEventSink, WorkerOutcome,
};
use aftman_daemon::{FactoryRuntime, RunControl, RuntimeDeps, VecSink};
use aftman_store::{FileRunStore, RunStore};

type TestResult = Result<(), Box<dyn std::error::Error>>;

/// What the first worker reports as its session: distinctive, so a leak is findable.
const SESSION: &str = "sess-resume-canary-0123456789";

const JOB: &str = "Add request retries with backoff, and cover them with tests.";

// ---- doubles ----------------------------------------------------------------

struct TokioClock {
    base: OffsetDateTime,
    start: tokio::time::Instant,
}

impl Clock for TokioClock {
    fn now(&self) -> OffsetDateTime {
        self.base + (tokio::time::Instant::now() - self.start)
    }

    fn instant(&self) -> tokio::time::Instant {
        tokio::time::Instant::now()
    }
}

/// Calls the worker stuck while the first worker is the only one, and is otherwise content
/// that work goes on. Records every state it is shown.
struct StuckFirst {
    starts: Arc<AtomicUsize>,
    states: Mutex<Vec<Value>>,
    /// When set, the first worker finishes on its own while the model is being asked about
    /// it: policy decides from the view it was shown (a running worker), and the `Stop` it
    /// selects finds the worker already done.
    finish_first: Option<Arc<Notify>>,
}

#[async_trait]
impl DecisionModel for StuckFirst {
    async fn ask(
        &self,
        _context: &AskContext,
        state: &Value,
        questions: &BTreeMap<CheckKey, Question>,
        _budget: &Budget,
    ) -> Result<ModelAnswers, ModelError> {
        self.states
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(state.clone());
        let stuck = if self.starts.load(Ordering::SeqCst) == 1 {
            if let Some(finish) = &self.finish_first {
                finish.notify_one();
                // Long enough, in virtual time, for the worker task to report its outcome.
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            0.99
        } else {
            0.02
        };
        let table: [(&str, f32); 10] = [
            ("core.completion__ready_to_finish", 0.10),
            ("core.completion__implementation_complete", 0.10),
            ("core.completion__requirements_satisfied", 0.10),
            ("core.verification__tests_sufficient", 0.10),
            ("core.verification__needs_verification", 0.10),
            ("core.worker-health__worker_stuck", stuck),
            ("core.worker-health__work_off_track", 0.02),
            ("core.human-escalation__needs_human", 0.01),
            ("repository.instructions__agents_md_drift", 0.01),
            ("core.worker-health__meaningful_progress", 0.90),
        ];
        let mut answers = BTreeMap::new();
        for key in questions.keys() {
            if let Some((_, p)) = table.iter().find(|(name, _)| CheckKey::from(*name) == *key) {
                answers.insert(key.clone(), AnswerValue::Noul(*p));
            }
        }
        Ok(ModelAnswers {
            model: "stuck-first".into(),
            answers,
            usage: Usage::default(),
            request_id: None,
            attempts: 1,
            route: None,
        })
    }
}

/// What a worker was started with.
#[derive(Debug, Clone)]
struct Started {
    task: TaskKind,
    resume: Option<String>,
    mission: String,
}

/// A non-steerable worker that reports a session id and runs until it is terminated.
struct SessionWorker {
    kind: WorkerKind,
    resumable: bool,
    /// The session id the first worker reports; later ones report none.
    first_session: Option<String>,
    starts: Arc<AtomicUsize>,
    started: Mutex<Vec<Started>>,
    kill: Notify,
    /// Ends a worker as `Completed`, as one that finished on its own.
    finish: Arc<Notify>,
}

impl SessionWorker {
    fn started(&self) -> Vec<Started> {
        self.started
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

#[async_trait]
impl Worker for SessionWorker {
    fn kind(&self) -> WorkerKind {
        self.kind
    }

    fn supports_steering(&self) -> bool {
        false
    }

    fn can_resume(&self) -> bool {
        self.resumable
    }

    async fn run(
        &self,
        ctx: WorkerCtx,
        sink: WorkerEventSink,
    ) -> Result<WorkerOutcome, WorkerError> {
        let first = self.starts.load(Ordering::SeqCst) == 0;
        self.started
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(Started {
                task: ctx.task,
                resume: ctx.resume.clone(),
                mission: ctx.mission.clone(),
            });
        *ctx.activity.lock().unwrap_or_else(|e| e.into_inner()) = Some(StreamActivity {
            assistant_text: "working on it".into(),
            backend_session_id: if first {
                self.first_session.clone()
            } else {
                None
            },
            lines: 3,
            ..StreamActivity::default()
        });
        ctx.output
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(Stream::Stdout, "working on it\n");
        // Counted only once the session is visible, so the model's view and the record agree.
        self.starts.fetch_add(1, Ordering::SeqCst);
        sink.activity();
        tokio::select! {
            () = self.kill.notified() => Ok(WorkerOutcome::Terminated {
                reason: TerminateReason::Stopped,
            }),
            () = self.finish.notified() => Ok(WorkerOutcome::Completed),
        }
    }

    async fn steer(&self, _message: &str) -> Result<SteerOutcome, WorkerError> {
        Ok(SteerOutcome::Unsupported)
    }

    async fn terminate(&self, _reason: TerminateReason) -> Result<(), WorkerError> {
        self.kill.notify_one();
        Ok(())
    }
}

// ---- fixture ----------------------------------------------------------------

struct Retried {
    _dir: tempfile::TempDir,
    state: RunState,
    sink: Arc<VecSink>,
    model: Arc<StuckFirst>,
    worker: Arc<SessionWorker>,
}

/// Run until policy has stopped the first worker and a `Retry` has started the second,
/// then cancel.
async fn retried(
    kind: WorkerKind,
    resumable: bool,
    resume_on_retry: bool,
    first_session: Option<&str>,
) -> Result<Retried, Box<dyn std::error::Error>> {
    retried_with(kind, resumable, resume_on_retry, first_session, false).await
}

/// [`retried`], optionally with the first worker finishing on its own just before the
/// `Stop` that was meant for it is applied.
async fn retried_with(
    kind: WorkerKind,
    resumable: bool,
    resume_on_retry: bool,
    first_session: Option<&str>,
    finish_first: bool,
) -> Result<Retried, Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let repo: PathBuf = dir.path().join("repo");
    std::fs::create_dir_all(&repo)?;
    let store: Arc<dyn RunStore> = Arc::new(FileRunStore::new(dir.path().join("state")));
    let sink = Arc::new(VecSink::new());
    let starts = Arc::new(AtomicUsize::new(0));
    let finish = Arc::new(Notify::new());
    let model = Arc::new(StuckFirst {
        starts: Arc::clone(&starts),
        states: Mutex::new(Vec::new()),
        finish_first: finish_first.then(|| Arc::clone(&finish)),
    });
    let worker = Arc::new(SessionWorker {
        kind,
        resumable,
        first_session: first_session.map(str::to_owned),
        starts: Arc::clone(&starts),
        started: Mutex::new(Vec::new()),
        kill: Notify::new(),
        finish,
    });
    let config = RunConfig {
        worker: kind,
        resume_on_retry,
        min_assessment_interval: Duration::from_secs(1),
        idle_poll_interval: Duration::from_secs(30),
        overall_timeout: Duration::from_secs(100 * 3600),
        worker_timeout: Duration::from_secs(100 * 3600),
        skip_unchanged_assessments: false,
        max_assessments: 10_000,
        ..RunConfig::default()
    };
    let temp = dir.path().join("evidence-tmp");
    std::fs::create_dir_all(&temp)?;
    let rt = Arc::new(FactoryRuntime::new(RuntimeDeps {
        config,
        store: Arc::clone(&store),
        model: Arc::clone(&model) as Arc<dyn DecisionModel>,
        worker: Arc::clone(&worker) as Arc<dyn Worker>,
        registry: ResponsibilityRegistry::builtin(),
        definitions: aftman_core::definitions::DefinitionSet::bundled().unwrap_or_default(),
        evidence: EvidencePlan::default(),
        evidence_temp_dir: temp,
        clock: Arc::new(TokioClock {
            base: OffsetDateTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000),
            start: tokio::time::Instant::now(),
        }),
        sink: Arc::clone(&sink) as Arc<dyn aftman_daemon::EventSink>,
        notifier: None,
        ensemble: Default::default(),
        steering_grace: Duration::from_secs(30),
        launch: Default::default(),
        forwarded_env: Default::default(),
        jev_budget: Default::default(),
    }));
    let started = rt
        .start(Job {
            prompt: JOB.into(),
            repo,
            source: JobSource::Cli,
        })
        .await?;
    let run_id = started.run_id();
    let (control, receiver) = RunControl::channel();
    let task = tokio::spawn({
        let rt = Arc::clone(&rt);
        async move { rt.drive(started, Some(receiver)).await }
    });
    let mut waited = 0;
    while starts.load(Ordering::SeqCst) < 2 {
        assert!(waited < 200_000, "gave up waiting for the retry's worker");
        waited += 1;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    control.cancel("test done").await?;
    task.await??;
    let state = store.load(run_id).await?;
    Ok(Retried {
        _dir: dir,
        state,
        sink,
        model,
        worker,
    })
}

impl Retried {
    fn started_events(&self) -> Vec<Value> {
        self.sink
            .of_kind(EventKind::WorkerStarted)
            .into_iter()
            .map(|event| event.payload)
            .collect()
    }

    /// The selected directives, in order.
    fn selected(&self) -> Vec<String> {
        self.sink
            .of_kind(EventKind::DirectiveSelected)
            .iter()
            .filter_map(|event| event.payload["directive"].as_str().map(str::to_owned))
            .collect()
    }
}

// ---- tests ------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn a_retry_resumes_the_stopped_workers_session_when_enabled() -> TestResult {
    for kind in [WorkerKind::Claude, WorkerKind::Agy] {
        let run = retried(kind, true, true, Some(SESSION)).await?;
        // Policy is unchanged: the worker was stopped, then retried.
        let selected = run.selected();
        let stop = selected.iter().position(|d| d == "Stop");
        let retry = selected.iter().position(|d| d == "Retry");
        assert!(stop.is_some() && stop < retry, "{kind:?}: {selected:?}");

        let started = run.worker.started();
        assert_eq!(started.len(), 2, "{kind:?}");
        assert_eq!(started[0].resume, None, "the first worker starts fresh");
        assert_eq!(
            started[1].resume.as_deref(),
            Some(SESSION),
            "{kind:?}: the retry continues the session"
        );
        assert_eq!(started[1].task, TaskKind::Code);

        // The record and the event say so, by worker, not by session.
        let first = &run.state.workers[0];
        let second = &run.state.workers[1];
        assert_eq!(first.resume, None);
        assert_eq!(
            second.resume,
            Some(RetryContinuity::Resumed { from: first.id })
        );
        let events = run.started_events();
        assert!(events[0].get("resume").is_none(), "{:?}", events[0]);
        assert_eq!(events[1]["resume"]["outcome"], "resumed");
        assert_eq!(events[1]["resume"]["from"], first.id.to_string());
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_resumed_worker_is_sent_a_new_turn_not_the_mission_again() -> TestResult {
    let run = retried(WorkerKind::Claude, true, true, Some(SESSION)).await?;
    let started = run.worker.started();
    let resumed = &started[1].mission;
    assert!(
        resumed.contains("Your previous turn in this session has ended"),
        "{resumed}"
    );
    assert!(resumed.contains(JOB), "re-anchored on the job: {resumed}");
    assert!(
        !resumed.contains("You are working in the repository"),
        "not the code mission again: {resumed}"
    );
    // Stored verbatim, like every mission.
    assert_eq!(&run.state.workers[1].mission, resumed);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_steer_the_backend_could_not_take_reaches_the_resumed_worker_as_guidance() -> TestResult {
    // `docs/04-workers.md` §5: for a backend with no live input channel, a `Steer` degrades
    // to stop-then-resume-with-guidance when `--resume-on-retry` is on. Policy turned the
    // worker-health warning into a `Stop` (the backend cannot be steered); the resumed turn
    // carries that `Stop`'s reason, which is what the steer would have said.
    let run = retried(WorkerKind::Claude, true, true, Some(SESSION)).await?;
    let stop_reason = run
        .sink
        .of_kind(EventKind::DirectiveSelected)
        .iter()
        .find(|event| event.payload["directive"] == "Stop")
        .and_then(|event| event.payload["reason"].as_str().map(str::to_owned))
        .ok_or("policy stopped the worker")?;
    assert_eq!(stop_reason, "active worker appears stuck");
    let resumed = &run.worker.started()[1].mission;
    assert!(
        resumed.contains(&format!(
            "Guidance: the supervisor stopped your previous turn because: {stop_reason}."
        )),
        "{resumed}"
    );
    assert!(
        resumed.contains("Why: retrying the stopped worker"),
        "{resumed}"
    );
    // No policy decision was made about delivery: no steer was attempted.
    assert!(run.sink.of_kind(EventKind::WorkerSteered).is_empty());

    // Off: stop, then a fresh retry with the code mission, as before.
    let run = retried(WorkerKind::Claude, true, false, Some(SESSION)).await?;
    let fresh = &run.worker.started()[1].mission;
    assert!(!fresh.contains("Guidance"), "{fresh}");
    assert!(
        fresh.contains("You are working in the repository"),
        "{fresh}"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_stop_that_ended_no_turn_is_not_reported_as_having_ended_one() -> TestResult {
    // Policy selected `Stop` for a worker it was shown running, but the worker had finished
    // on its own by the time the `Stop` was applied: the `Stop` ended nothing, so the
    // resumed turn must not say "the supervisor stopped your previous turn because …".
    let run = retried_with(WorkerKind::Claude, true, true, Some(SESSION), true).await?;
    let selected = run.selected();
    let stop = selected.iter().position(|d| d == "Stop");
    let retry = selected.iter().position(|d| d == "Retry");
    assert!(stop.is_some() && stop < retry, "{selected:?}");
    assert_eq!(
        run.state.workers[0].status,
        aftman_core::job::WorkerStatus::Completed,
        "the first worker finished on its own"
    );
    let resumed = &run.worker.started()[1].mission;
    assert_eq!(run.worker.started()[1].resume.as_deref(), Some(SESSION));
    assert!(!resumed.contains("Guidance"), "{resumed}");
    assert!(!resumed.contains("stopped your previous turn"), "{resumed}");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn the_session_id_never_reaches_a_model_or_the_event_log() -> TestResult {
    let run = retried(WorkerKind::Claude, true, true, Some(SESSION)).await?;
    // It did travel where it belongs: to the second worker's argv.
    assert_eq!(run.worker.started()[1].resume.as_deref(), Some(SESSION));
    let states = run.model.states.lock().unwrap_or_else(|e| e.into_inner());
    assert!(!states.is_empty());
    for state in states.iter() {
        assert!(
            !state.to_string().contains(SESSION),
            "a model was shown the session id: {state}"
        );
    }
    for event in run.sink.events() {
        assert!(
            !event.payload.to_string().contains(SESSION),
            "{:?} carries the session id",
            event.kind
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_retry_starts_fresh_when_resume_is_off_and_says_so() -> TestResult {
    let run = retried(WorkerKind::Claude, true, false, Some(SESSION)).await?;
    let started = run.worker.started();
    assert_eq!(started[1].resume, None);
    assert!(
        started[1]
            .mission
            .contains("You are working in the repository"),
        "a fresh worker gets the code mission"
    );
    assert_eq!(
        run.state.workers[1].resume,
        Some(RetryContinuity::Fresh {
            reason: FreshStart::Disabled
        })
    );
    let events = run.started_events();
    assert_eq!(events[1]["resume"]["outcome"], "fresh");
    assert_eq!(events[1]["resume"]["reason"], "disabled");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_retry_starts_fresh_when_there_is_no_session_to_continue() -> TestResult {
    // The worker reported no id.
    let run = retried(WorkerKind::Claude, true, true, None).await?;
    assert_eq!(run.worker.started()[1].resume, None);
    assert_eq!(
        run.state.workers[1].resume,
        Some(RetryContinuity::Fresh {
            reason: FreshStart::NoSessionId
        })
    );

    // The backend keeps none (`pi` runs `--no-session`), whatever its stream said.
    let run = retried(WorkerKind::Pi, false, true, Some(SESSION)).await?;
    assert_eq!(run.worker.started()[1].resume, None);
    assert_eq!(
        run.state.workers[1].resume,
        Some(RetryContinuity::Fresh {
            reason: FreshStart::BackendCannotResume
        })
    );
    Ok(())
}
