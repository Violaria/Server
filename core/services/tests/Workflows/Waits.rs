use super::*;
fn Wait(Id: &str, Config: Value) -> Value {
    json!({"Id":Id,"Kind":"Wait","Config":Config,"Input":{"$Input":""},"DependsOn":[],"TimeoutSeconds":60,"MaxAttempts":1})
}
fn Signal(Path: &str, Value: Value) -> WorkflowSignalRequest {
    WorkflowSignalRequest {
        StepPath: Path.into(),
        Signal: "Continue".into(),
        IdempotencyKey: "event-1".into(),
        Payload: Value,
    }
}
#[tokio::test]
async fn NestedWaitPreservesAttemptAndCompletedParallelBranch() {
    let Leaf = ChildFlow(
        "leaf",
        vec![
            Wait("gate", json!({"Signal":"Continue"})),
            Node("after", json!({"$Step":"gate","Pointer":""}), json!({})),
        ],
        json!({"$Step":"after","Pointer":""}),
    );
    let mut Fixture = Fixture::WithChildren(
        Definition(
            vec![
                Composed("Child", "Subflow", "leaf", json!({"$Input":""}), 1),
                Node("sibling", json!(42), json!({"delayMs":100})),
            ],
            json!({"$Step":"Child","Pointer":""}),
        ),
        vec![Leaf],
    )
    .await;
    let (SessionId, JobId) = Fixture.Launch().await;
    let Before = Fixture.Wait(&SessionId, &JobId, JobState::Waiting).await;
    assert_eq!(Fixture.Probe.Calls.lock().await["sibling"], 1);
    assert_eq!(Before.WorkflowWaits.as_ref().unwrap()[0].State, "Waiting");
    // Clean shutdown retains the parked Job, and a restart does not dispatch it early.
    let Config = Fixture.Host.Config.clone();
    Fixture.Host.Stop().await;
    drop(Fixture.Host);
    Fixture.Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions {
            WorkflowNodes: vec![Fixture.Probe.clone()],
            ..ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors())
        },
    )
    .await
    .unwrap();
    assert_eq!(
        Fixture
            .Host
            .Job(&ArmillaryServerCore::Caller::LocalOwner, &SessionId, &JobId)
            .await
            .unwrap(),
        Before
    );
    Fixture
        .Host
        .SignalWorkflow(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SessionId,
            &JobId,
            &Signal("Child/gate", json!({"Answer":42})),
        )
        .await
        .unwrap();
    let Done = Fixture.Wait(&SessionId, &JobId, JobState::Completed).await;
    assert_eq!(
        FlowOutput(&Fixture, &SessionId, &Done).await,
        json!({"Answer":42})
    );
    assert!(
        Done.WorkflowSteps
            .as_ref()
            .unwrap()
            .iter()
            .all(|Step| Step.Attempt == 1)
    );
    assert_eq!(Fixture.Probe.Calls.lock().await["sibling"], 1);
    assert_eq!(Done.WorkflowWaits.unwrap()[0].State, "Completed");
    Fixture.Finish().await;
}
#[tokio::test]
async fn WaitsReleaseGlobalCapacityAndSignalDeliveryIsOwnedAndIdempotent() {
    let mut Fixture = Fixture::New(Definition(
        vec![Wait("gate", json!({"Signal":"Continue"}))],
        json!({"$Step":"gate","Pointer":""}),
    ))
    .await;
    let mut Config = Fixture.Host.Config.clone();
    Config.Jobs.as_mut().unwrap().MaxConcurrent = 1;
    Fixture.Host.Stop().await;
    drop(Fixture.Host);
    Fixture.Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions {
            WorkflowNodes: vec![Fixture.Probe.clone()],
            ..ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors())
        },
    )
    .await
    .unwrap();
    let (SessionId, JobId) = Fixture.Launch().await;
    Fixture.Wait(&SessionId, &JobId, JobState::Waiting).await;
    let (Other, Second) = Fixture.Launch().await;
    Fixture.Wait(&Other, &Second, JobState::Waiting).await;
    Fixture
        .Host
        .Lifecycle(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SessionId,
            "pause",
        )
        .await
        .unwrap();
    let Request = Signal("gate", json!({"Ready":true}));
    assert_eq!(
        Fixture
            .Host
            .SignalWorkflow(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Other,
                &JobId,
                &Request
            )
            .await
            .unwrap_err()
            .Code,
        "Workflow.WaitNotFound"
    );
    let First = Fixture
        .Host
        .SignalWorkflow(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SessionId,
            &JobId,
            &Request,
        )
        .await
        .unwrap();
    assert_eq!(
        Fixture
            .Host
            .SignalWorkflow(
                &ArmillaryServerCore::Caller::LocalOwner,
                &SessionId,
                &JobId,
                &Request
            )
            .await
            .unwrap(),
        First
    );
    let mut Conflict = Request.clone();
    Conflict.Payload = json!("different");
    assert_eq!(
        Fixture
            .Host
            .SignalWorkflow(
                &ArmillaryServerCore::Caller::LocalOwner,
                &SessionId,
                &JobId,
                &Conflict
            )
            .await
            .unwrap_err()
            .Code,
        "Workflow.SignalConflict"
    );
    Conflict = Request.clone();
    Conflict.IdempotencyKey = "other".into();
    assert_eq!(
        Fixture
            .Host
            .SignalWorkflow(
                &ArmillaryServerCore::Caller::LocalOwner,
                &SessionId,
                &JobId,
                &Conflict
            )
            .await
            .unwrap_err()
            .Code,
        "Workflow.SignalConflict"
    );
    Conflict = Request.clone();
    Conflict.Signal = "other".into();
    assert_eq!(
        Fixture
            .Host
            .SignalWorkflow(
                &ArmillaryServerCore::Caller::LocalOwner,
                &SessionId,
                &JobId,
                &Conflict
            )
            .await
            .unwrap_err()
            .Code,
        "Workflow.SignalName"
    );
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        Fixture
            .Host
            .Job(&ArmillaryServerCore::Caller::LocalOwner, &SessionId, &JobId)
            .await
            .unwrap()
            .Summary
            .State,
        JobState::Waiting
    );
    Fixture
        .Host
        .Lifecycle(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SessionId,
            "resume",
        )
        .await
        .unwrap();
    Fixture.Wait(&SessionId, &JobId, JobState::Completed).await;
    assert_eq!(
        Fixture
            .Host
            .SignalWorkflow(
                &ArmillaryServerCore::Caller::LocalOwner,
                &SessionId,
                &JobId,
                &Request
            )
            .await
            .unwrap()
            .State,
        "Completed"
    );
    Fixture
        .Host
        .Lifecycle(&ArmillaryServerCore::Caller::LocalOwner, &Other, "close")
        .await
        .unwrap();
    let Cancelled = Fixture.Wait(&Other, &Second, JobState::Cancelled).await;
    assert_eq!(Cancelled.WorkflowWaits.unwrap()[0].State, "Cancelled");
    assert_eq!(
        Fixture
            .Host
            .SignalWorkflow(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Other,
                &Second,
                &Request
            )
            .await
            .unwrap_err()
            .Code,
        "Workflow.SignalState"
    );
    assert_eq!(
        Fixture.Host.Store.Session(&Other).await.unwrap().State,
        SessionState::Closed
    );
    Fixture.Finish().await;
}
#[tokio::test]
async fn TimersWakeAutomaticallyButStepDeadlinesDoNotRefresh() {
    let Fixture = Fixture::New(Definition(
        vec![
            Wait("Timer", json!({"Seconds":1})),
            Node(
                "after",
                json!({"$Step":"Timer","Pointer":"/Text"}),
                json!({}),
            ),
        ],
        json!({"$Step":"after","Pointer":""}),
    ))
    .await;
    let (SessionId, JobId) = Fixture.Launch().await;
    Fixture.Wait(&SessionId, &JobId, JobState::Waiting).await;
    let Done = Fixture.Wait(&SessionId, &JobId, JobState::Completed).await;
    assert_eq!(
        FlowOutput(&Fixture, &SessionId, &Done).await,
        json!("hello 星")
    );
    Fixture.Finish().await;
    let mut Timer = Wait("Timer", json!({"Seconds":30}));
    Timer["TimeoutSeconds"] = json!(1);
    let Fixture = Fixture::New(Definition(
        vec![
            Timer,
            Node("after", json!({"$Step":"Timer","Pointer":""}), json!({})),
        ],
        json!({"$Step":"after","Pointer":""}),
    ))
    .await;
    let (SessionId, JobId) = Fixture.Launch().await;
    Fixture.Wait(&SessionId, &JobId, JobState::Waiting).await;
    let Failed = Fixture.Wait(&SessionId, &JobId, JobState::Failed).await;
    assert_eq!(Failed.WorkflowWaits.unwrap()[0].State, "Expired");
    assert!(!Fixture.Probe.Calls.lock().await.contains_key("after"));
    Fixture.Finish().await;
}
#[tokio::test]
async fn ForeachWaitsKeepFinishedItemsAndSeparateSignalIdentity() {
    let Child = ChildFlow(
        "leaf",
        vec![
            Wait("gate", json!({"Signal":"Continue"})),
            Node("after", json!({"$Step":"gate","Pointer":""}), json!({})),
        ],
        json!({"$Step":"after","Pointer":""}),
    );
    let Fixture = Fixture::WithChildren(
        Definition(
            vec![Composed("batch", "Foreach", "leaf", json!([{}, {}]), 2)],
            json!({"$Step":"batch","Pointer":""}),
        ),
        vec![Child],
    )
    .await;
    let (SessionId, JobId) = Fixture.Launch().await;
    Fixture.Wait(&SessionId, &JobId, JobState::Waiting).await;
    Fixture
        .Host
        .SignalWorkflow(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SessionId,
            &JobId,
            &Signal("batch/0/gate", json!("First")),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let Job = Fixture
                .Host
                .Job(&ArmillaryServerCore::Caller::LocalOwner, &SessionId, &JobId)
                .await
                .unwrap();
            if Job.Summary.State == JobState::Waiting && Job.WorkflowWaits.unwrap().len() == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    Fixture
        .Host
        .SignalWorkflow(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SessionId,
            &JobId,
            &Signal("batch/1/gate", json!("Second")),
        )
        .await
        .unwrap();
    let Done = Fixture.Wait(&SessionId, &JobId, JobState::Completed).await;
    assert_eq!(
        FlowOutput(&Fixture, &SessionId, &Done).await,
        json!(["First", "Second"])
    );
    assert!(
        Done.WorkflowSteps
            .unwrap()
            .iter()
            .all(|Step| Step.Attempt == 1)
    );
    assert_eq!(Fixture.Probe.Calls.lock().await["batch/0/after"], 1);
    Fixture.Finish().await;
}
#[tokio::test]
async fn ActualProcessRestartWakesOnlyParkedTimer() {
    const Env: &str = "ARMILLARY_WAIT_CRASH_TEST";
    if let Ok(Path) = std::env::var(Env) {
        let Fixture = Fixture::New(Definition(
            vec![
                Wait("Timer", json!({"Seconds":2})),
                Node("after", json!({"$Step":"Timer","Pointer":""}), json!({})),
            ],
            json!({"$Step":"after","Pointer":""}),
        ))
        .await;
        let (SessionId, JobId) = Fixture.Launch().await;
        Fixture.Wait(&SessionId, &JobId, JobState::Waiting).await;
        std::fs::write(
            Path,
            json!({"Config":Fixture.Host.Config,"Session":SessionId,"Job":JobId}).to_string(),
        )
        .unwrap();
        std::process::exit(77);
    }
    let Temp = tempfile::tempdir().unwrap();
    let Path = Temp.path().join("state.json");
    let Status = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "DurableWaitTests::ActualProcessRestartWakesOnlyParkedTimer",
            "--nocapture",
        ])
        .env(Env, &Path)
        .status()
        .await
        .unwrap();
    assert_eq!(Status.code(), Some(77));
    let Saved: Value = serde_json::from_slice(&std::fs::read(Path).unwrap()).unwrap();
    let Config: HostConfig = serde_json::from_value(Saved["Config"].clone()).unwrap();
    let Data = Config.DataDir.parent().unwrap().to_path_buf();
    let Probe = Probe::New("v1");
    let Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions {
            WorkflowNodes: vec![Probe.clone()],
            ..ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors())
        },
    )
    .await
    .unwrap();
    let Session = Saved["Session"].as_str().unwrap();
    let JobId = Saved["Job"].as_str().unwrap();
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            if Host
                .Job(&ArmillaryServerCore::Caller::LocalOwner, Session, JobId)
                .await
                .unwrap()
                .Summary
                .State
                == JobState::Completed
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(Probe.Calls.lock().await["after"], 1);
    assert!(
        Host.Job(&ArmillaryServerCore::Caller::LocalOwner, Session, JobId)
            .await
            .unwrap()
            .WorkflowSteps
            .unwrap()
            .iter()
            .all(|Step| Step.Attempt == 1)
    );
    Host.Stop().await;
    drop(Host);
    std::fs::remove_dir_all(Data).unwrap();
}
#[test]
fn LongWaitsDoNotExtendExecutionLeafLimits() {
    let mut Flow = Definition(
        vec![Wait("gate", json!({"Seconds":3600}))],
        json!({"$Step":"gate","Pointer":""}),
    );
    Flow["TimeoutSeconds"] = json!(7200);
    Flow["Nodes"][0]["TimeoutSeconds"] = json!(7000);
    assert!(ArmillaryProtocol::ValidateDocument("WorkflowDefinition", &Flow).is_ok());
    Flow["Nodes"][0]["Kind"] = json!("testNode");
    assert!(ArmillaryProtocol::ValidateDocument("WorkflowDefinition", &Flow).is_err());
}

#[tokio::test]
async fn RestartFinishesClosingOwnershipBeforeAnyWaitCanWake() {
    for State in ["Closing", "Closed"] {
        let mut Fixture = Fixture::New(Definition(
            vec![
                Wait("gate", json!({"Signal":"Continue"})),
                Node("after", json!({"$Step":"gate","Pointer":""}), json!({})),
            ],
            json!({"$Step":"after","Pointer":""}),
        ))
        .await;
        let (SessionId, JobId) = Fixture.Launch().await;
        Fixture.Wait(&SessionId, &JobId, JobState::Waiting).await;
        let Config = Fixture.Host.Config.clone();
        Fixture.Host.Stop().await;
        drop(Fixture.Host);
        // Exact transaction boundary: owner closing was committed, cancellation not yet drained.
        let Pool = sqlx::SqlitePool::connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(Config.DataDir.join("armillarium.sqlite3")),
        )
        .await
        .unwrap();
        sqlx::query("UPDATE Sessions SET State=? WHERE Id=?")
            .bind(State)
            .bind(&SessionId)
            .execute(&Pool)
            .await
            .unwrap();
        Pool.close().await;
        Fixture.Host =
            Host::Open(
                Config,
                ArmillaryServerCore::HostExtensions {
                    WorkflowNodes: vec![Fixture.Probe.clone()],
                    ..ArmillaryServerCore::HostExtensions::New(
                        ArmillaryServerOrchestration::Executors(),
                    )
                },
            )
            .await
            .unwrap();
        let Cancelled = Fixture
            .Host
            .Job(&ArmillaryServerCore::Caller::LocalOwner, &SessionId, &JobId)
            .await
            .unwrap();
        assert_eq!(Cancelled.Summary.State, JobState::Cancelled);
        assert_eq!(Cancelled.WorkflowWaits.unwrap()[0].State, "Cancelled");
        assert_eq!(
            Fixture.Host.Store.Session(&SessionId).await.unwrap().State,
            SessionState::Closed
        );
        assert!(
            Fixture
                .Host
                .SignalWorkflow(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    &SessionId,
                    &JobId,
                    &Signal("gate", json!({}))
                )
                .await
                .is_err()
        );
        assert!(Fixture.Probe.Calls.lock().await.is_empty());
        Fixture.Finish().await;
    }
}

#[tokio::test]
async fn ClaimedWakeupCrashRequiresExplicitResumeWithoutRepeatingWaitAttempt() {
    let mut Fixture = Fixture::New(Definition(
        vec![
            Wait("gate", json!({"Signal":"Continue"})),
            Node("after", json!({"$Step":"gate","Pointer":""}), json!({})),
        ],
        json!({"$Step":"after","Pointer":""}),
    ))
    .await;
    let (SessionId, JobId) = Fixture.Launch().await;
    Fixture.Wait(&SessionId, &JobId, JobState::Waiting).await;
    Fixture
        .Host
        .Lifecycle(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SessionId,
            "pause",
        )
        .await
        .unwrap();
    Fixture
        .Host
        .SignalWorkflow(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SessionId,
            &JobId,
            &Signal("gate", Value::Null),
        )
        .await
        .unwrap();
    let Config = Fixture.Host.Config.clone();
    Fixture.Host.Stop().await;
    drop(Fixture.Host);
    // Seed only the isolated database at the committed claim/before-dispatch boundary.
    let Pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(Config.DataDir.join("armillarium.sqlite3")),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE Jobs SET State='Queued' WHERE Id=?")
        .bind(&JobId)
        .execute(&Pool)
        .await
        .unwrap();
    sqlx::query("UPDATE Sessions SET State='Active' WHERE Id=?")
        .bind(&SessionId)
        .execute(&Pool)
        .await
        .unwrap();
    Pool.close().await;
    Fixture.Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions {
            WorkflowNodes: vec![Fixture.Probe.clone()],
            ..ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors())
        },
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        Fixture
            .Host
            .Job(&ArmillaryServerCore::Caller::LocalOwner, &SessionId, &JobId)
            .await
            .unwrap()
            .Summary
            .State,
        JobState::Interrupted
    );
    assert!(Fixture.Probe.Calls.lock().await.is_empty());
    Fixture
        .Host
        .ResumeWorkflow(&ArmillaryServerCore::Caller::LocalOwner, &SessionId, &JobId)
        .await
        .unwrap();
    let Done = Fixture.Wait(&SessionId, &JobId, JobState::Completed).await;
    assert_eq!(FlowOutput(&Fixture, &SessionId, &Done).await, Value::Null);
    assert!(
        Done.WorkflowSteps
            .unwrap()
            .iter()
            .all(|Step| Step.Attempt == 1)
    );
    Fixture.Finish().await;
}
