#[path = "Support/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryCore::{
    Control, Fault, JobExecutor, JobExecutorSpec, JobOutput, Journal, Result, SessionContext,
};
use ArmillaryHost::{JobConfig, JobManager};
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use async_trait::async_trait;
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::Semaphore;
#[path = "Jobs/Interactions.rs"]
mod Interactions;
#[path = "Jobs/ResourceRecovery.rs"]
mod ResourceRecovery;

struct Fixture {
    release: Semaphore,
    started: Semaphore,
}
#[async_trait]
impl JobExecutor for Fixture {
    fn specification(&self) -> JobExecutorSpec {
        JobExecutorSpec {
            kind: "fixture".into(),
            inputSchema: json!({"type":"object","additionalProperties":false}),
            implementationDigest: "fixture-v1".into(),
        }
    }
    async fn prepare(&self, _: &SessionContext, input: &Value) -> Result<JobPlan> {
        Ok(JobPlan {
            kind: "fixture".into(),
            executorDigest: "fixture-v1".into(),
            input: input.clone(),
            prepared: json!({"fixture":true}),
            sideEffect: SideEffect::None,
            timeoutSeconds: 10,
            outputLimitBytes: 1024,
        })
    }
    async fn execute(
        &self,
        context: &ArmillaryCore::JobContext,
        _: &JobPlan,
        output: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        output.append("stdout", "星月 fixture\n", false).await?;
        self.started.add_permits(1);
        tokio::select! {permit=self.release.acquire()=>permit.unwrap().forget(),_=context.control.cancel.cancelled()=>return Err(Fault::cancelled())};
        Ok(JobOutcome {
            content: json!({"finished":true}),
            isError: false,
            artifacts: vec![],
            receipt: None,
        })
    }
}
fn config() -> JobConfig {
    JobConfig {
        maxConcurrent: 1,
        capabilityDescription: None,
        workflowDescription: None,
        terminal: None,
        maxActivePerSession: 4,
        maxRunningPerSession: None,
        maxRunningPerPrincipal: None,
        descriptions: ["StartJob", "GetJob", "CancelJob"]
            .map(|name| (name.into(), format!("Configured {name}")))
            .into(),
    }
}
async fn context(store: &Store) -> SessionContext {
    for (kind, body) in [
        (
            "instances",
            json!({"id":"i","revision":1,"driver":"vLLM","endpoint":"http://127.0.0.1:1","resourceGroup":"g","maxConcurrency":1,"parameters":{"contextMeter":"utf8Estimate"}}),
        ),
        (
            "bindings",
            json!({"id":"b","revision":1,"instance":{"id":"i","revision":1},"providerModel":"fixture","contextTokens":8192,"maxOutputTokens":1024,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}}),
        ),
        (
            "recipes",
            json!({"id":"r","revision":1,"modelRoute":{"id":"b","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":["StartJob"],"requireApproval":["StartJob"]},"budget":{"maxTurns":4,"maxOutputTokens":4096,"timeoutSeconds":20}}),
        ),
    ] {
        if kind == "recipes" {
            crate::ModelRoutes::single(store, "b", 1).await;
        }
        store.publishConfig(kind, 0, body).await.unwrap();
    }
    let snapshot = store
        .resolve(
            &VersionRef {
                id: "r".into(),
                revision: 1,
            },
            &BTreeMap::new(),
        )
        .await
        .unwrap();
    store
        .createSession(
            "session",
            "work",
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let (run, _) = store
        .acceptRun(
            "session",
            "once",
            &RunRequest {
                compactionWindow: None,
                controls: None,
                compaction: None,
                skill: None,
                workflow: None,
                input: "start".into(),
                attemptOf: None,
                attachments: None,
            },
        )
        .await
        .unwrap();
    store
        .journal("session", &run.id)
        .transition(RunState::Running, None)
        .await
        .unwrap();
    SessionContext {
        worktreeId: None,
        modelTools: Default::default(),
        gatewaySelection: None,
        modelControls: None,
        sessionId: "session".into(),
        runId: run.id,
        workspaceId: "work".into(),
        snapshot,
        control: Arc::new(Control::default()),
    }
}
async fn submit(
    manager: &Arc<JobManager>,
    store: &Store,
    context: &SessionContext,
    callId: &str,
    kind: &str,
    input: Value,
) -> ToolResult {
    let request = JobSubmitRequest {
        kind: kind.into(),
        input,
    };
    let preview = manager.prepare(context, &request).await.unwrap();
    let call = ToolCall {
        id: callId.into(),
        name: "StartJob".into(),
        arguments: json!(request),
    };
    let journal = store.journal(&context.sessionId, &context.runId);
    journal
        .appendMessage(&Message {
            native: None,
            skill: None,
            source: None,
            id: format!("message-{callId}"),
            role: "assistant".into(),
            blocks: vec![ContentBlock {
                kind: "toolCall".into(),
                toolCall: Some(call.clone()),
                text: None,
                toolResult: None,
                artifact: None,
                nativeTool: None,
            }],
        })
        .await
        .unwrap();
    journal
        .beginPreparedCall(
            &call,
            &SideEffect::Idempotent,
            Some(&preview),
            &ArmillaryCore::ToolAttributePolicy::plain(&call.name),
        )
        .await
        .unwrap();
    let result = manager.submit(context, &call, &preview).await.unwrap();
    // Runtime's later write is idempotent, including the submission receipt.
    journal.recordCallResult(&result).await.unwrap();
    assert_eq!(
        manager.submit(context, &call, &preview).await.unwrap(),
        result
    );
    result
}
async fn waitJob(store: &Store, id: &str, state: JobState) -> JobView {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let job = store.job("session", id).await.unwrap();
            if job.summary.state == state {
                return job;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn queuedInputWaitsForCancelledParentJobsToSettle() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let context = context(&store).await;
    let executor = Arc::new(Fixture {
        release: Semaphore::new(0),
        started: Semaphore::new(0),
    });
    let manager = JobManager::new(store.clone(), config(), vec![executor.clone()]).unwrap();
    submit(&manager, &store, &context, "job", "fixture", json!({})).await;
    executor.started.acquire().await.unwrap().forget();
    store
        .journal("session", &context.runId)
        .transition(RunState::Cancelled, None)
        .await
        .unwrap();
    let input = store
        .enqueueInput(
            "session",
            "queued",
            &SessionInputRequest {
                compactionWindow: None,
                skill: None,
                input: "replacement".into(),
                whenOnline: None,
                priority: InputPriority::Now,
                attachments: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .acceptInputBatch("session", std::slice::from_ref(&input))
            .await
            .unwrap_err()
            .code,
        "input.settling"
    );
    assert_eq!(
        store.input("session", &input.id).await.unwrap().state,
        InputState::Pending
    );
    let job = store.jobs("session", None).await.unwrap().items.remove(0);
    manager.cancel("session", &job.id).await.unwrap();
    waitJob(&store, &job.id, JobState::Cancelled).await;
    let (run, accepted) = store
        .acceptInputBatch("session", std::slice::from_ref(&input))
        .await
        .unwrap();
    assert!(accepted);
    assert_eq!(
        store
            .input("session", &input.id)
            .await
            .unwrap()
            .runId
            .as_deref(),
        Some(run.id.as_str())
    );
    manager.stop().await;
}
#[tokio::test]
async fn genericJobSurvivesParentCompletionAndKeepsAcceptanceSeparate() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let context = context(&store).await;
    let executor = Arc::new(Fixture {
        release: Semaphore::new(0),
        started: Semaphore::new(0),
    });
    let manager = JobManager::new(store.clone(), config(), vec![executor.clone()]).unwrap();
    assert!(
        manager
            .prepare(
                &context,
                &JobSubmitRequest {
                    kind: "unknown".into(),
                    input: json!({})
                }
            )
            .await
            .is_err()
    );
    let result = submit(&manager, &store, &context, "first", "fixture", json!({})).await;
    let id = result.content["jobId"].as_str().unwrap();
    executor.started.acquire().await.unwrap().forget();
    let running = store.job("session", id).await.unwrap();
    assert!(running.outcome.is_none());
    assert_eq!(running.summary.state, JobState::Running);
    ValidateDocument("JobView", &json!(running)).unwrap();
    assert!(store.job("another-session", id).await.is_err());
    store
        .journal("session", &context.runId)
        .finishCall(&result)
        .await
        .unwrap();
    store
        .journal("session", &context.runId)
        .transition(RunState::Completed, None)
        .await
        .unwrap();
    assert_eq!(
        store.job("session", id).await.unwrap().summary.state,
        JobState::Running
    );
    let output = store.jobOutput("session", id, 0).await.unwrap();
    assert_eq!(output.entries[0].text, "星月 fixture\n");
    assert!(!output.complete);
    executor.release.add_permits(1);
    let complete = waitJob(&store, id, JobState::Completed).await;
    assert!(complete.outcome.is_some());
    assert!(store.jobOutput("session", id, 1).await.unwrap().complete);
    let snapshot = store.snapshot("session").await.unwrap();
    assert_eq!(snapshot["jobs"][0]["id"], id);
    let events = store.events("session", 0, 256).await.unwrap();
    for event in events {
        ValidateDocument("Event", &json!(event)).unwrap();
    }
    manager.stop().await;
}
#[tokio::test]
async fn queuedCancellationPauseCapacityAndShutdownAreOwned() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let context = context(&store).await;
    let executor = Arc::new(Fixture {
        release: Semaphore::new(0),
        started: Semaphore::new(0),
    });
    let manager = JobManager::new(store.clone(), config(), vec![executor.clone()]).unwrap();
    let firstResult = submit(&manager, &store, &context, "a", "fixture", json!({})).await;
    let firstJob = firstResult.content["jobId"].as_str().unwrap();
    executor.started.acquire().await.unwrap().forget();
    let secondResult = submit(&manager, &store, &context, "b", "fixture", json!({})).await;
    let secondJob = secondResult.content["jobId"].as_str().unwrap();
    assert_eq!(
        store.job("session", secondJob).await.unwrap().summary.state,
        JobState::Queued
    );
    assert_eq!(
        manager
            .cancel("session", secondJob)
            .await
            .unwrap()
            .summary
            .state,
        JobState::Cancelled
    );
    let thirdResult = submit(&manager, &store, &context, "c", "fixture", json!({})).await;
    let thirdJob = thirdResult.content["jobId"].as_str().unwrap();
    store
        .setSessionState("session", SessionState::Paused)
        .await
        .unwrap();
    executor.release.add_permits(1);
    waitJob(&store, firstJob, JobState::Completed).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        store.job("session", thirdJob).await.unwrap().summary.state,
        JobState::Queued
    );
    store
        .setSessionState("session", SessionState::Active)
        .await
        .unwrap();
    executor.started.acquire().await.unwrap().forget();
    manager.cancel("session", thirdJob).await.unwrap();
    waitJob(&store, thirdJob, JobState::Cancelled).await;
    let fourthResult = submit(&manager, &store, &context, "d", "fixture", json!({})).await;
    let fourthJob = fourthResult.content["jobId"].as_str().unwrap();
    executor.started.acquire().await.unwrap().forget();
    manager.stop().await;
    waitJob(&store, fourthJob, JobState::Cancelled).await;
    assert!(store.activeJobs(None, None).await.unwrap().is_empty());
}

#[tokio::test]
async fn boundedOutputRecoveryReconciliationAndNoReplay() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let context = context(&store).await;
    let plan = JobPlan {
        kind: "fixture".into(),
        executorDigest: "fixture-v1".into(),
        input: json!({}),
        prepared: json!({}),
        sideEffect: SideEffect::Reconcile,
        timeoutSeconds: 10,
        outputLimitBytes: 65536,
    };
    let preview = ArmillaryCore::jobPreview(plan);
    let ToolPreview::Job(jobPreview) = &preview else {
        unreachable!()
    };
    let call = ToolCall {
        id: "unknown".into(),
        name: "StartJob".into(),
        arguments: json!({"kind":"fixture","input":{}}),
    };
    let journal = store.journal("session", &context.runId);
    journal
        .beginPreparedCall(
            &call,
            &SideEffect::Idempotent,
            Some(&preview),
            &ArmillaryCore::ToolAttributePolicy::plain(&call.name),
        )
        .await
        .unwrap();
    let (job, receipt, _) = store
        .acceptJob(&context, &call, jobPreview, 2)
        .await
        .unwrap();
    let id = &job.summary.id;
    store.startJob("session", id).await.unwrap();
    for _ in 0..300 {
        store
            .appendJobOutput(
                "session",
                id,
                "stdout",
                "星\u{0000}".repeat(1024).as_str(),
                false,
            )
            .await
            .unwrap();
    }
    let mut cursor = 0;
    let mut length = 0;
    loop {
        let page = store.jobOutput("session", id, cursor).await.unwrap();
        ValidateDocument("JobOutputPage", &json!(page)).unwrap();
        assert!(page.truncated);
        assert!(ArmillaryCore::StableJson::toVec(&page).unwrap().len() < 66000);
        length += page
            .entries
            .iter()
            .map(|entry| entry.text.len())
            .sum::<usize>();
        cursor = page.nextCursor.parse().unwrap();
        if !page.hasMore {
            break;
        }
    }
    assert!(length <= 393216);
    assert!(cursor <= 256);
    journal.finishCall(&receipt).await.unwrap();
    journal.transition(RunState::Completed, None).await.unwrap();
    store.close().await;
    let recovered = Store::open(dir.path()).await.unwrap();
    recovered.recover().await.unwrap();
    let job = recovered.job("session", id).await.unwrap();
    assert_eq!(job.summary.state, JobState::ReconcileRequired);
    ValidateDocument("JobView", &json!(job)).unwrap();
    assert_eq!(
        recovered
            .acceptRun(
                "session",
                "new",
                &RunRequest {
                    compactionWindow: None,
                    controls: None,
                    compaction: None,
                    skill: None,
                    workflow: None,
                    input: "next".into(),
                    attemptOf: None,
                    attachments: None,
                }
            )
            .await
            .unwrap_err()
            .code,
        "job.reconcileRequired"
    );
    assert!(!recovered.startJob("session", id).await.unwrap());
    recovered
        .reconcileJob(
            "session",
            id,
            &JobReconcileRequest {
                outcome: JobOutcome {
                    content: json!({"observed":"fixture effect checked"}),
                    isError: false,
                    artifacts: vec![],
                    receipt: None,
                },
                note: "Verified existing state; did not execute again".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        recovered.run(&context.runId).await.unwrap().state,
        RunState::Completed
    );
    recovered
        .acceptRun(
            "session",
            "new",
            &RunRequest {
                compactionWindow: None,
                controls: None,
                compaction: None,
                skill: None,
                workflow: None,
                input: "next".into(),
                attemptOf: None,
                attachments: None,
            },
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn actualCommandJobSurvivesHostProcessExitWithoutReexecution() {
    const ENV: &str = "ARMILLARY_JOB_CRASH_TEST";
    if let Some(path) = std::env::var_os(ENV) {
        let root = std::path::PathBuf::from(path);
        let store = Store::open(&root.join("data")).await.unwrap();
        let context = context(&store).await;
        let executable = |path: &str| ArmillaryTools::Executable {
            path: path.into(),
            sha256: ArmillaryCore::digest(&std::fs::read(path).unwrap()),
        };
        let tools = Arc::new(
            ArmillaryTools::Tools::new(
                BTreeMap::from([(
                    "work".into(),
                    ArmillaryTools::Workspace::open(&root).unwrap(),
                )]),
                ArmillaryTools::Workers::default(),
                String::new(),
            )
            .unwrap()
            .withExecution(Some(ArmillaryTools::ExecutionConfig {
                driver: "bubblewrap".into(),
                launcher: executable("/usr/bin/bwrap"),
                programs: BTreeMap::from([("bash".into(), executable("/usr/bin/bash"))]),
                description: "Approved command fixture".into(),
                timeoutSeconds: 10,
                outputLimitBytes: 1024,
            }))
            .unwrap(),
        );
        let executor = ArmillaryTools::CommandJobExecutor::new(tools).unwrap();
        let manager = JobManager::new(store.clone(), config(), vec![Arc::new(executor)]).unwrap();
        let result=submit(&manager,&store,&context,"command","command",json!({"program":"bash","arguments":["-c","printf 'effect once' >> proof.txt; printf 'started'; sleep 8"]})).await;
        let id = result.content["jobId"].as_str().unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if root.join("proof.txt").exists()
                    && !store
                        .jobOutput("session", id, 0)
                        .await
                        .unwrap()
                        .entries
                        .is_empty()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        })
        .await
        .unwrap();
        store
            .journal("session", &context.runId)
            .finishCall(&result)
            .await
            .unwrap();
        store
            .journal("session", &context.runId)
            .transition(RunState::Completed, None)
            .await
            .unwrap();
        std::process::exit(73);
    }
    let dir = tempfile::tempdir().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "actualCommandJobSurvivesHostProcessExitWithoutReexecution",
            "--nocapture",
        ])
        .env(ENV, dir.path())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(73));
    let store = Store::open(&dir.path().join("data")).await.unwrap();
    store.recover().await.unwrap();
    let job = store.jobs("session", None).await.unwrap().items.remove(0);
    assert_eq!(job.state, JobState::ReconcileRequired);
    assert_eq!(
        std::fs::read_to_string(dir.path().join("proof.txt")).unwrap(),
        "effect once"
    );
    assert_eq!(
        store.run(&job.runId).await.unwrap().state,
        RunState::Completed
    );
    let page = store.jobOutput("session", &job.id, 0).await.unwrap();
    assert!(!page.complete);
    assert!(page.truncated);
    let backup = dir.path().join("backup");
    store.backup(&backup).await.unwrap();
    let restored = dir.path().join("restored");
    Store::restore(&backup, &restored).await.unwrap();
    let restored = Store::open(&restored).await.unwrap();
    assert_eq!(
        restored.job("session", &job.id).await.unwrap(),
        store.job("session", &job.id).await.unwrap()
    );
}

#[tokio::test]
async fn concurrentSubmissionIsSingleAndCapacityRejectionCreatesNoJob() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let context = context(&store).await;
    let executor = Arc::new(Fixture {
        release: Semaphore::new(0),
        started: Semaphore::new(0),
    });
    let mut jobConfig = config();
    jobConfig.maxActivePerSession = 1;
    let manager = JobManager::new(store.clone(), jobConfig, vec![executor.clone()]).unwrap();
    let request = JobSubmitRequest {
        kind: "fixture".into(),
        input: json!({}),
    };
    let preview = manager.prepare(&context, &request).await.unwrap();
    let call = ToolCall {
        id: "one".into(),
        name: "StartJob".into(),
        arguments: json!(request),
    };
    store
        .journal("session", &context.runId)
        .beginPreparedCall(
            &call,
            &SideEffect::Idempotent,
            Some(&preview),
            &ArmillaryCore::ToolAttributePolicy::plain(&call.name),
        )
        .await
        .unwrap();
    let (first, second) = tokio::join!(
        manager.submit(&context, &call, &preview),
        manager.submit(&context, &call, &preview)
    );
    assert_eq!(first.unwrap(), second.unwrap());
    executor.started.acquire().await.unwrap().forget();
    assert_eq!(store.jobs("session", None).await.unwrap().items.len(), 1);
    let second = ToolCall {
        id: "two".into(),
        ..call
    };
    store
        .journal("session", &context.runId)
        .beginPreparedCall(
            &second,
            &SideEffect::Idempotent,
            Some(&preview),
            &ArmillaryCore::ToolAttributePolicy::plain(&second.name),
        )
        .await
        .unwrap();
    assert_eq!(
        manager
            .submit(&context, &second, &preview)
            .await
            .unwrap_err()
            .code,
        "job.capacity"
    );
    assert_eq!(store.jobs("session", None).await.unwrap().items.len(), 1);
    manager.stop().await;
    assert!(store.activeJobs(None, None).await.unwrap().is_empty());
}

struct Panicking;
#[async_trait]
impl JobExecutor for Panicking {
    fn specification(&self) -> JobExecutorSpec {
        JobExecutorSpec {
            kind: "panicking".into(),
            inputSchema: json!({"type":"object","additionalProperties":false}),
            implementationDigest: "panicking-v1".into(),
        }
    }
    async fn prepare(&self, _: &SessionContext, input: &Value) -> Result<JobPlan> {
        Ok(JobPlan {
            kind: "panicking".into(),
            executorDigest: "panicking-v1".into(),
            input: input.clone(),
            prepared: json!({"fixture":true}),
            sideEffect: SideEffect::None,
            timeoutSeconds: 10,
            outputLimitBytes: 1024,
        })
    }
    async fn execute(
        &self,
        _: &ArmillaryCore::JobContext,
        plan: &JobPlan,
        _: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        assert_ne!(plan.kind, "panicking", "Fixture executor panic");
        Err(Fault::new("fixture.unreachable", "Executor must panic"))
    }
}
#[tokio::test]
async fn aPanickingExecutorSettlesItsJobAndFreesTheScheduler() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let context = context(&store).await;
    let executor = Arc::new(Fixture {
        release: Semaphore::new(1),
        started: Semaphore::new(0),
    });
    let manager = JobManager::new(
        store.clone(),
        config(),
        vec![Arc::new(Panicking), executor.clone()],
    )
    .unwrap();
    submit(&manager, &store, &context, "boom", "panicking", json!({})).await;
    let panicked = store.jobs("session", None).await.unwrap().items.remove(0);
    let settled = waitJob(&store, &panicked.id, JobState::Interrupted).await;
    assert_eq!(settled.error.unwrap().code, "task.panic");
    // The single execution slot and the Job's control were released.
    submit(&manager, &store, &context, "next", "fixture", json!({})).await;
    let next = store
        .jobs("session", None)
        .await
        .unwrap()
        .items
        .into_iter()
        .find(|job| job.id != panicked.id)
        .unwrap();
    waitJob(&store, &next.id, JobState::Completed).await;
    manager.stop().await;
}

/// Changes the Session's workspace: the scheduler holds it for the Job.
struct Claiming {
    inner: Fixture,
}
struct OneWorkspace(String);
impl ArmillaryCore::WorkspaceGate for OneWorkspace {
    fn key(&self) -> String {
        self.0.clone()
    }
    fn tryHold(
        &self,
        _: bool,
    ) -> Result<std::result::Result<ArmillaryCore::WorkspaceHold, ArmillaryCore::WorkspaceBusy>>
    {
        Ok(Ok(Box::new(())))
    }
}
#[async_trait]
impl JobExecutor for Claiming {
    fn specification(&self) -> JobExecutorSpec {
        JobExecutorSpec {
            kind: "claim".into(),
            ..self.inner.specification()
        }
    }
    fn workspaceGate(
        &self,
        context: &SessionContext,
    ) -> Result<Option<Arc<dyn ArmillaryCore::WorkspaceGate>>> {
        Ok(Some(Arc::new(OneWorkspace(context.workspaceId.clone()))))
    }
    async fn prepare(&self, context: &SessionContext, input: &Value) -> Result<JobPlan> {
        Ok(JobPlan {
            kind: "claim".into(),
            ..self.inner.prepare(context, input).await?
        })
    }
    async fn execute(
        &self,
        context: &ArmillaryCore::JobContext,
        plan: &JobPlan,
        output: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        self.inner.execute(context, plan, output).await
    }
}

#[tokio::test]
async fn aJobWaitingForItsWorkspaceHoldsNoSlotAndShowsWhy() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let context = context(&store).await;
    let fixture = || Fixture {
        release: Semaphore::new(0),
        started: Semaphore::new(0),
    };
    let claiming = Arc::new(Claiming { inner: fixture() });
    let plain = Arc::new(fixture());
    let manager = JobManager::new(
        store.clone(),
        JobConfig {
            maxConcurrent: 2,
            ..config()
        },
        vec![claiming.clone(), plain.clone()],
    )
    .unwrap();
    let id = |result: ToolResult| result.content["jobId"].as_str().unwrap().to_string();
    let first = id(submit(&manager, &store, &context, "first", "claim", json!({})).await);
    claiming.inner.started.acquire().await.unwrap().forget();
    let second = id(submit(&manager, &store, &context, "second", "claim", json!({})).await);
    let waiting = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let job = store.job("session", &second).await.unwrap();
            if let Some(admission) = job.summary.admission {
                return admission;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(waiting.waitingFor, JobAdmissionWait::Workspace);
    assert_eq!(waiting.holder, Some(JobAdmissionHolder::Job));
    assert_eq!(waiting.holderJobId.as_deref(), Some(first.as_str()));
    let listed = store.jobs("session", None).await.unwrap().items;
    assert!(
        listed
            .iter()
            .any(|job| job.id == second && job.admission.is_some())
    );
    // The waiting Job holds no slot: a Job that changes no workspace starts.
    let third = id(submit(&manager, &store, &context, "third", "fixture", json!({})).await);
    plain.started.acquire().await.unwrap().forget();
    assert_eq!(
        store.job("session", &second).await.unwrap().summary.state,
        JobState::Queued
    );
    claiming.inner.release.add_permits(1);
    waitJob(&store, &first, JobState::Completed).await;
    claiming.inner.started.acquire().await.unwrap().forget();
    let started = store.job("session", &second).await.unwrap().summary;
    assert_eq!(started.state, JobState::Running);
    assert_eq!(started.admission, None);
    claiming.inner.release.add_permits(1);
    plain.release.add_permits(1);
    waitJob(&store, &second, JobState::Completed).await;
    waitJob(&store, &third, JobState::Completed).await;
    manager.stop().await;
}

struct AlternateWorkflow;

#[async_trait]
impl JobExecutor for AlternateWorkflow {
    fn RegisteredClass(&self) -> ArmillaryCore::ExecutionClass {
        ArmillaryCore::ExecutionClass::Workflow
    }
    fn specification(&self) -> JobExecutorSpec {
        JobExecutorSpec {
            kind: "alternateFlow".into(),
            inputSchema: json!({"type":"object"}),
            implementationDigest: "alternate-v1".into(),
        }
    }
    async fn prepare(&self, _: &SessionContext, Input: &Value) -> Result<JobPlan> {
        Ok(JobPlan {
            kind: self.specification().kind,
            executorDigest: self.specification().implementationDigest,
            input: Input.clone(),
            prepared: json!({"workflowBudget":{"maxTurns":2,"maxOutputTokens":20}}),
            sideEffect: SideEffect::None,
            timeoutSeconds: 10,
            outputLimitBytes: 1024,
        })
    }
    async fn execute(&self, _: &ArmillaryCore::JobContext, _: &JobPlan, _: Arc<dyn JobOutput>) -> Result<JobOutcome> {
        Ok(JobOutcome {content: json!({"finished":true}), isError: false, artifacts: vec![], receipt: None})
    }
}

#[tokio::test]
async fn RegisteredWorkflowKeepsItsBudgetAndClassAfterReopen() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::open(Dir.path()).await.unwrap();
    let Context = context(&Store).await;
    let Manager = JobManager::new(Store.clone(), config(), vec![Arc::new(AlternateWorkflow)]).unwrap();
    let Receipt = submit(&Manager, &Store, &Context, "alternate-start", "alternateFlow", json!({})).await;
    let Id = Receipt.content["jobId"].as_str().unwrap();
    let Job = waitJob(&Store, Id, JobState::Completed).await;
    assert!(Job.workflowBudget.is_some());
    Manager.stop().await;
    drop(Manager);
    drop(Store);
    let Reopened = ArmillaryStore::Store::open(Dir.path()).await.unwrap();
    assert_eq!(Reopened.JobClass("session", Id).await.unwrap(), ArmillaryCore::ExecutionClass::Workflow);
    assert!(Reopened.job("session", Id).await.unwrap().workflowSteps.is_some());
}
