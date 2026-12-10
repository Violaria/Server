use super::*;
use ArmillaryCore::{JobContext, JobResource, ResourceScheduler};

struct RemoteFixture {
    scheduler: Arc<ResourceScheduler>,
    resumed: Semaphore,
    started: Semaphore,
    finish: Semaphore,
}

#[async_trait]
impl JobExecutor for RemoteFixture {
    fn specification(&self) -> JobExecutorSpec {
        JobExecutorSpec {
            kind: "remoteFixture".into(),
            inputSchema: json!({"type":"object"}),
            implementationDigest: "remote-v1".into(),
        }
    }
    fn resource(&self, _: &JobPlan) -> Result<Option<JobResource>> {
        Ok(Some(JobResource {
            scheduler: self.scheduler.clone(),
            group: "renderer".into(),
            capacity: 1,
        }))
    }
    fn recoverable(&self) -> bool {
        true
    }
    async fn prepare(&self, _: &SessionContext, input: &Value) -> Result<JobPlan> {
        Ok(JobPlan {
            kind: "remoteFixture".into(),
            executorDigest: "remote-v1".into(),
            input: input.clone(),
            prepared: json!({}),
            sideEffect: SideEffect::Reconcile,
            timeoutSeconds: 30,
            outputLimitBytes: 1024,
        })
    }
    async fn observe(&self, _: &JobContext, _: &str) -> Result<JobObservation> {
        Ok(JobObservation {
            value: json!({"running":true}),
            text: "running".into(),
            truncated: false,
        })
    }
    async fn execute(
        &self,
        ctx: &JobContext,
        _: &JobPlan,
        _: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        let _permit = self
            .scheduler
            .acquireForJob(
                Some(&ctx.jobId),
                "renderer",
                1,
                1,
                1000,
                &ctx.control.cancel,
            )
            .await?;
        if ctx.recovering {
            self.resumed.add_permits(1)
        } else {
            self.started.add_permits(1)
        }
        self.finish.acquire().await.unwrap().forget();
        Ok(JobOutcome {
            content: json!({}),
            isError: false,
            artifacts: vec![],
            receipt: None,
        })
    }
}

#[tokio::test]
async fn restartRestoresSharedResourceBeforeAcceptingAnotherJob() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let mut session = context(&store).await;
    let executor = Arc::new(RemoteFixture {
        scheduler: Arc::default(),
        resumed: Semaphore::new(0),
        started: Semaphore::new(0),
        finish: Semaphore::new(0),
    });
    let call = ToolCall {
        id: "remote".into(),
        name: "StartJob".into(),
        arguments: json!({"kind":"remoteFixture","input":{}}),
    };
    let preview = ArmillaryCore::jobPreview(executor.prepare(&session, &json!({})).await.unwrap());
    let ToolPreview::Job(plan) = &preview else {
        unreachable!()
    };
    store
        .journal(&session.sessionId, &session.runId)
        .beginPreparedCall(
            &call,
            &SideEffect::Idempotent,
            Some(&preview),
            &ArmillaryCore::ToolAttributePolicy::plain(&call.name),
        )
        .await
        .unwrap();
    let (job, _, _) = store.acceptJob(&session, &call, plan, 4).await.unwrap();
    let id = &job.summary.id;
    assert!(
        store
            .startJobWithPermit("session", id, Some(("renderer", 1)))
            .await
            .unwrap()
    );
    store
        .bindJob(
            "session",
            id,
            &JobBinding {
                executorDigest: "remote-v1".into(),
                expiresAt: chrono::Utc::now().timestamp_millis() as u64 + 25000,
                value: json!({"id":"upstream"}),
            },
        )
        .await
        .unwrap();
    drop(store);

    let store = Store::open(dir.path()).await.unwrap();
    store.recover().await.unwrap();
    let manager = JobManager::new(
        store.clone(),
        JobConfig {
            maxConcurrent: 3,
            ..config()
        },
        vec![executor.clone()],
    )
    .unwrap();
    manager.recoverBindings().await.unwrap();
    assert_eq!(executor.scheduler.observe().await[0].available, 0);
    tokio::time::timeout(Duration::from_secs(5), executor.resumed.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    store
        .createSession(
            "other",
            "work",
            &session.snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let (run, _) = store
        .acceptRun(
            "other",
            "new",
            &serde_json::from_value(json!({"input":"new"})).unwrap(),
        )
        .await
        .unwrap();
    store
        .journal("other", &run.id)
        .transition(RunState::Running, None)
        .await
        .unwrap();
    session.sessionId = "other".into();
    session.runId = run.id;
    let second = submit(
        &manager,
        &store,
        &session,
        "other-job",
        "remoteFixture",
        json!({}),
    )
    .await;
    let second = second.content["jobId"].as_str().unwrap();
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let job = store.job("other", second).await.unwrap();
            if job.summary.admission.is_some() {
                assert_eq!(job.summary.state, JobState::Queued);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(executor.started.available_permits(), 0);
    executor.finish.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), executor.started.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    assert!(!store.holdsJobPermit(id).await.unwrap());
    assert!(store.holdsJobPermit(second).await.unwrap());
    executor.finish.add_permits(1);
    tokio::time::timeout(Duration::from_secs(3), async {
        while store.holdsJobPermit(second).await.unwrap() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    manager.stop().await;
}

#[tokio::test]
async fn dispatchInsideAnAdmittedJobObeysQueueLimits() {
    let scheduler = Arc::new(ArmillaryCore::ResourceScheduler::default());
    let resource = ArmillaryCore::JobResource {
        scheduler: scheduler.clone(),
        group: "renderer".into(),
        capacity: 1,
    };
    let hold = resource.tryHold("first").await.unwrap().unwrap();
    let cancel = tokio_util::sync::CancellationToken::new();
    let dispatch = || scheduler.acquireForJob(Some("first"), "renderer", 1, 0, 1000, &cancel);
    let permit = dispatch().await.unwrap();
    assert_eq!(dispatch().await.err().unwrap().code, "gateway.queueFull");
    drop(hold);
    assert!(resource.tryHold("next").await.unwrap().is_none());
    drop(permit);
    assert!(resource.tryHold("next").await.unwrap().is_some());
}
