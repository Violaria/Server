use super::*;
use ArmillaryServerPorts::{JobContext, JobResource, ResourceScheduler};

struct RemoteFixture {
    Scheduler: Arc<ResourceScheduler>,
    Resumed: Semaphore,
    Started: Semaphore,
    Finish: Semaphore,
}

#[async_trait]
impl JobExecutor for RemoteFixture {
    fn Specification(&self) -> JobExecutorSpec {
        JobExecutorSpec {
            Kind: "remoteFixture".into(),
            InputSchema: json!({"type":"object"}),
            ImplementationDigest: "remote-v1".into(),
        }
    }
    fn Resource(&self, _: &JobPlan) -> Result<Option<JobResource>> {
        Ok(Some(JobResource {
            Scheduler: self.Scheduler.clone(),
            Group: "renderer".into(),
            Capacity: 1,
        }))
    }
    fn Recoverable(&self) -> bool {
        true
    }
    async fn Prepare(&self, _: &SessionContext, Input: &Value) -> Result<JobPlan> {
        Ok(JobPlan {
            Kind: "remoteFixture".into(),
            ExecutorDigest: "remote-v1".into(),
            Input: Input.clone(),
            Prepared: json!({}),
            SideEffect: SideEffect::Reconcile,
            TimeoutSeconds: 30,
            OutputLimitBytes: 1024,
        })
    }
    async fn Observe(&self, _: &JobContext, _: &str) -> Result<JobObservation> {
        Ok(JobObservation {
            Value: json!({"running":true}),
            Text: "Running".into(),
            Truncated: false,
        })
    }
    async fn Execute(
        &self,
        Ctx: &JobContext,
        _: &JobPlan,
        _: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        let _Permit = self
            .Scheduler
            .AcquireForJob(
                Some(&Ctx.JobId),
                "renderer",
                1,
                1,
                1000,
                &Ctx.Control.Cancel,
            )
            .await?;
        if Ctx.Recovering {
            self.Resumed.add_permits(1)
        } else {
            self.Started.add_permits(1)
        }
        self.Finish.acquire().await.unwrap().forget();
        Ok(JobOutcome {
            Content: json!({}),
            IsError: false,
            Artifacts: vec![],
            Receipt: None,
        })
    }
}

#[tokio::test]
async fn RestartRestoresSharedResourceBeforeAcceptingAnotherJob() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let mut Session = Context(&Store).await;
    let Executor = Arc::new(RemoteFixture {
        Scheduler: Arc::default(),
        Resumed: Semaphore::new(0),
        Started: Semaphore::new(0),
        Finish: Semaphore::new(0),
    });
    let Call = ToolCall {
        Id: "remote".into(),
        Name: "StartJob".into(),
        Arguments: json!({"Kind":"remoteFixture","Input":{}}),
    };
    let Preview =
        ArmillaryServerPorts::JobPreview(Executor.Prepare(&Session, &json!({})).await.unwrap());
    let ToolPreview::Job(Plan) = &Preview else {
        unreachable!()
    };
    Store
        .Journal(&Session.SessionId, &Session.RunId)
        .BeginPreparedCall(
            &Call,
            &SideEffect::Idempotent,
            Some(&Preview),
            &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Call.Name),
        )
        .await
        .unwrap();
    let (Job, _, _) = Store
        .AcceptRegisteredJob(
            &Session,
            &Call,
            Plan,
            4,
            ArmillaryServerPorts::ExecutionClass::Task,
        )
        .await
        .unwrap();
    let Id = &Job.Summary.Id;
    assert!(
        Store
            .StartJobWithPermit("Session", Id, Some(("renderer", 1)))
            .await
            .unwrap()
    );
    Store
        .BindJob(
            "Session",
            Id,
            &JobBinding {
                ExecutorDigest: "remote-v1".into(),
                ExpiresAt: chrono::Utc::now().timestamp_millis() as u64 + 25000,
                Value: json!({"Id":"Upstream"}),
            },
        )
        .await
        .unwrap();
    drop(Store);

    let Store = Store::Open(Dir.path()).await.unwrap();
    Store.Recover().await.unwrap();
    let Manager = JobManager::New(
        Store.clone(),
        JobConfig {
            MaxConcurrent: 3,
            ..Config()
        },
        vec![Executor.clone()],
    )
    .unwrap();
    Manager.RecoverBindings().await.unwrap();
    assert_eq!(Executor.Scheduler.Observe().await[0].Available, 0);
    tokio::time::timeout(Duration::from_secs(5), Executor.Resumed.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    Store
        .CreateSession(
            "other",
            "work",
            &Session.Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let (Run, _) = Store
        .AcceptRun(
            "other",
            "new",
            &serde_json::from_value(json!({"Input":"new"})).unwrap(),
        )
        .await
        .unwrap();
    Store
        .Journal("other", &Run.Id)
        .Transition(RunState::Running, None)
        .await
        .unwrap();
    Session.SessionId = "other".into();
    Session.RunId = Run.Id;
    let Second = Submit(
        &Manager,
        &Store,
        &Session,
        "other-job",
        "remoteFixture",
        json!({}),
    )
    .await;
    let Second = Second.Content["JobId"].as_str().unwrap();
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let Job = Store.Job("other", Second).await.unwrap();
            if Job.Summary.Admission.is_some() {
                assert_eq!(Job.Summary.State, JobState::Queued);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(Executor.Started.available_permits(), 0);
    Executor.Finish.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), Executor.Started.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    assert!(!Store.HoldsJobPermit(Id).await.unwrap());
    assert!(Store.HoldsJobPermit(Second).await.unwrap());
    Executor.Finish.add_permits(1);
    tokio::time::timeout(Duration::from_secs(3), async {
        while Store.HoldsJobPermit(Second).await.unwrap() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    Manager.Stop().await;
}

#[tokio::test]
async fn DispatchInsideAnAdmittedJobObeysQueueLimits() {
    let Scheduler = Arc::new(ArmillaryServerPorts::ResourceScheduler::default());
    let Resource = ArmillaryServerPorts::JobResource {
        Scheduler: Scheduler.clone(),
        Group: "renderer".into(),
        Capacity: 1,
    };
    let Hold = Resource.TryHold("First").await.unwrap().unwrap();
    let Cancel = tokio_util::sync::CancellationToken::new();
    let Dispatch = || Scheduler.AcquireForJob(Some("First"), "renderer", 1, 0, 1000, &Cancel);
    let Permit = Dispatch().await.unwrap();
    assert_eq!(Dispatch().await.err().unwrap().Code, "Gateway.QueueFull");
    drop(Hold);
    assert!(Resource.TryHold("Next").await.unwrap().is_none());
    drop(Permit);
    assert!(Resource.TryHold("Next").await.unwrap().is_some());
}
