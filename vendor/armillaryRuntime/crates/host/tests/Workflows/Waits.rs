use super::*;
fn wait(id: &str, config: Value) -> Value {
    json!({"id":id,"kind":"wait","config":config,"input":{"$input":""},"dependsOn":[],"timeoutSeconds":60,"maxAttempts":1})
}
fn signal(path: &str, value: Value) -> WorkflowSignalRequest {
    WorkflowSignalRequest {
        stepPath: path.into(),
        signal: "continue".into(),
        idempotencyKey: "event-1".into(),
        payload: value,
    }
}
#[tokio::test]
async fn nestedWaitPreservesAttemptAndCompletedParallelBranch() {
    let leaf = childFlow(
        "leaf",
        vec![
            wait("gate", json!({"signal":"continue"})),
            node("after", json!({"$step":"gate","pointer":""}), json!({})),
        ],
        json!({"$step":"after","pointer":""}),
    );
    let mut fixture = Fixture::withChildren(
        definition(
            vec![
                composed("child", "subflow", "leaf", json!({"$input":""}), 1),
                node("sibling", json!(42), json!({"delayMs":100})),
            ],
            json!({"$step":"child","pointer":""}),
        ),
        vec![leaf],
    )
    .await;
    let (sessionId, jobId) = fixture.launch().await;
    let before = fixture.wait(&sessionId, &jobId, JobState::Waiting).await;
    assert_eq!(fixture.probe.calls.lock().await["sibling"], 1);
    assert_eq!(before.workflowWaits.as_ref().unwrap()[0].state, "waiting");
    // Clean shutdown retains the parked Job, and a restart does not dispatch it early.
    let config = fixture.host.config.clone();
    fixture.host.stop().await;
    drop(fixture.host);
    fixture.host = Host::open(
        config,
        ArmillaryHost::HostExtensions {
            workflowNodes: vec![fixture.probe.clone()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        fixture
            .host
            .job(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId)
            .await
            .unwrap(),
        before
    );
    fixture
        .host
        .signalWorkflow(
            &ArmillaryHost::Caller::LocalOwner,
            &sessionId,
            &jobId,
            &signal("child/gate", json!({"answer":42})),
        )
        .await
        .unwrap();
    let done = fixture.wait(&sessionId, &jobId, JobState::Completed).await;
    assert_eq!(
        flowOutput(&fixture, &sessionId, &done).await,
        json!({"answer":42})
    );
    assert!(
        done.workflowSteps
            .as_ref()
            .unwrap()
            .iter()
            .all(|step| step.attempt == 1)
    );
    assert_eq!(fixture.probe.calls.lock().await["sibling"], 1);
    assert_eq!(done.workflowWaits.unwrap()[0].state, "completed");
    fixture.finish().await;
}
#[tokio::test]
async fn waitsReleaseGlobalCapacityAndSignalDeliveryIsOwnedAndIdempotent() {
    let mut fixture = Fixture::new(definition(
        vec![wait("gate", json!({"signal":"continue"}))],
        json!({"$step":"gate","pointer":""}),
    ))
    .await;
    let mut config = fixture.host.config.clone();
    config.jobs.as_mut().unwrap().maxConcurrent = 1;
    fixture.host.stop().await;
    drop(fixture.host);
    fixture.host = Host::open(
        config,
        ArmillaryHost::HostExtensions {
            workflowNodes: vec![fixture.probe.clone()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let (sessionId, jobId) = fixture.launch().await;
    fixture.wait(&sessionId, &jobId, JobState::Waiting).await;
    let (other, second) = fixture.launch().await;
    fixture.wait(&other, &second, JobState::Waiting).await;
    fixture
        .host
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &sessionId, "pause")
        .await
        .unwrap();
    let request = signal("gate", json!({"ready":true}));
    assert_eq!(
        fixture
            .host
            .signalWorkflow(&ArmillaryHost::Caller::LocalOwner, &other, &jobId, &request)
            .await
            .unwrap_err()
            .code,
        "workflow.waitNotFound"
    );
    let first = fixture
        .host
        .signalWorkflow(
            &ArmillaryHost::Caller::LocalOwner,
            &sessionId,
            &jobId,
            &request,
        )
        .await
        .unwrap();
    assert_eq!(
        fixture
            .host
            .signalWorkflow(
                &ArmillaryHost::Caller::LocalOwner,
                &sessionId,
                &jobId,
                &request
            )
            .await
            .unwrap(),
        first
    );
    let mut conflict = request.clone();
    conflict.payload = json!("different");
    assert_eq!(
        fixture
            .host
            .signalWorkflow(
                &ArmillaryHost::Caller::LocalOwner,
                &sessionId,
                &jobId,
                &conflict
            )
            .await
            .unwrap_err()
            .code,
        "workflow.signalConflict"
    );
    conflict = request.clone();
    conflict.idempotencyKey = "other".into();
    assert_eq!(
        fixture
            .host
            .signalWorkflow(
                &ArmillaryHost::Caller::LocalOwner,
                &sessionId,
                &jobId,
                &conflict
            )
            .await
            .unwrap_err()
            .code,
        "workflow.signalConflict"
    );
    conflict = request.clone();
    conflict.signal = "other".into();
    assert_eq!(
        fixture
            .host
            .signalWorkflow(
                &ArmillaryHost::Caller::LocalOwner,
                &sessionId,
                &jobId,
                &conflict
            )
            .await
            .unwrap_err()
            .code,
        "workflow.signalName"
    );
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        fixture
            .host
            .job(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId)
            .await
            .unwrap()
            .summary
            .state,
        JobState::Waiting
    );
    fixture
        .host
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &sessionId, "resume")
        .await
        .unwrap();
    fixture.wait(&sessionId, &jobId, JobState::Completed).await;
    assert_eq!(
        fixture
            .host
            .signalWorkflow(
                &ArmillaryHost::Caller::LocalOwner,
                &sessionId,
                &jobId,
                &request
            )
            .await
            .unwrap()
            .state,
        "completed"
    );
    fixture
        .host
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &other, "close")
        .await
        .unwrap();
    let cancelled = fixture.wait(&other, &second, JobState::Cancelled).await;
    assert_eq!(cancelled.workflowWaits.unwrap()[0].state, "cancelled");
    assert_eq!(
        fixture
            .host
            .signalWorkflow(
                &ArmillaryHost::Caller::LocalOwner,
                &other,
                &second,
                &request
            )
            .await
            .unwrap_err()
            .code,
        "workflow.signalState"
    );
    assert_eq!(
        fixture.host.store.session(&other).await.unwrap().state,
        SessionState::Closed
    );
    fixture.finish().await;
}
#[tokio::test]
async fn timersWakeAutomaticallyButStepDeadlinesDoNotRefresh() {
    let fixture = Fixture::new(definition(
        vec![
            wait("timer", json!({"seconds":1})),
            node(
                "after",
                json!({"$step":"timer","pointer":"/text"}),
                json!({}),
            ),
        ],
        json!({"$step":"after","pointer":""}),
    ))
    .await;
    let (sessionId, jobId) = fixture.launch().await;
    fixture.wait(&sessionId, &jobId, JobState::Waiting).await;
    let done = fixture.wait(&sessionId, &jobId, JobState::Completed).await;
    assert_eq!(
        flowOutput(&fixture, &sessionId, &done).await,
        json!("hello 星")
    );
    fixture.finish().await;
    let mut timer = wait("timer", json!({"seconds":30}));
    timer["timeoutSeconds"] = json!(1);
    let fixture = Fixture::new(definition(
        vec![
            timer,
            node("after", json!({"$step":"timer","pointer":""}), json!({})),
        ],
        json!({"$step":"after","pointer":""}),
    ))
    .await;
    let (sessionId, jobId) = fixture.launch().await;
    fixture.wait(&sessionId, &jobId, JobState::Waiting).await;
    let failed = fixture.wait(&sessionId, &jobId, JobState::Failed).await;
    assert_eq!(failed.workflowWaits.unwrap()[0].state, "expired");
    assert!(!fixture.probe.calls.lock().await.contains_key("after"));
    fixture.finish().await;
}
#[tokio::test]
async fn foreachWaitsKeepFinishedItemsAndSeparateSignalIdentity() {
    let child = childFlow(
        "leaf",
        vec![
            wait("gate", json!({"signal":"continue"})),
            node("after", json!({"$step":"gate","pointer":""}), json!({})),
        ],
        json!({"$step":"after","pointer":""}),
    );
    let fixture = Fixture::withChildren(
        definition(
            vec![composed("batch", "foreach", "leaf", json!([{}, {}]), 2)],
            json!({"$step":"batch","pointer":""}),
        ),
        vec![child],
    )
    .await;
    let (sessionId, jobId) = fixture.launch().await;
    fixture.wait(&sessionId, &jobId, JobState::Waiting).await;
    fixture
        .host
        .signalWorkflow(
            &ArmillaryHost::Caller::LocalOwner,
            &sessionId,
            &jobId,
            &signal("batch/0/gate", json!("first")),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let job = fixture
                .host
                .job(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId)
                .await
                .unwrap();
            if job.summary.state == JobState::Waiting && job.workflowWaits.unwrap().len() == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    fixture
        .host
        .signalWorkflow(
            &ArmillaryHost::Caller::LocalOwner,
            &sessionId,
            &jobId,
            &signal("batch/1/gate", json!("second")),
        )
        .await
        .unwrap();
    let done = fixture.wait(&sessionId, &jobId, JobState::Completed).await;
    assert_eq!(
        flowOutput(&fixture, &sessionId, &done).await,
        json!(["first", "second"])
    );
    assert!(
        done.workflowSteps
            .unwrap()
            .iter()
            .all(|step| step.attempt == 1)
    );
    assert_eq!(fixture.probe.calls.lock().await["batch/0/after"], 1);
    fixture.finish().await;
}
#[tokio::test]
async fn actualProcessRestartWakesOnlyParkedTimer() {
    const ENV: &str = "ARMILLARY_WAIT_CRASH_TEST";
    if let Ok(path) = std::env::var(ENV) {
        let fixture = Fixture::new(definition(
            vec![
                wait("timer", json!({"seconds":2})),
                node("after", json!({"$step":"timer","pointer":""}), json!({})),
            ],
            json!({"$step":"after","pointer":""}),
        ))
        .await;
        let (sessionId, jobId) = fixture.launch().await;
        fixture.wait(&sessionId, &jobId, JobState::Waiting).await;
        std::fs::write(
            path,
            json!({"config":fixture.host.config,"session":sessionId,"job":jobId}).to_string(),
        )
        .unwrap();
        std::process::exit(77);
    }
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("state.json");
    let status = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "DurableWaitTests::actualProcessRestartWakesOnlyParkedTimer",
            "--nocapture",
        ])
        .env(ENV, &path)
        .status()
        .await
        .unwrap();
    assert_eq!(status.code(), Some(77));
    let saved: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let config: HostConfig = serde_json::from_value(saved["config"].clone()).unwrap();
    let data = config.dataDir.parent().unwrap().to_path_buf();
    let probe = Probe::new("v1");
    let host = Host::open(
        config,
        ArmillaryHost::HostExtensions {
            workflowNodes: vec![probe.clone()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let session = saved["session"].as_str().unwrap();
    let jobId = saved["job"].as_str().unwrap();
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            if host
                .job(&ArmillaryHost::Caller::LocalOwner, session, jobId)
                .await
                .unwrap()
                .summary
                .state
                == JobState::Completed
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(probe.calls.lock().await["after"], 1);
    assert!(
        host.job(&ArmillaryHost::Caller::LocalOwner, session, jobId)
            .await
            .unwrap()
            .workflowSteps
            .unwrap()
            .iter()
            .all(|step| step.attempt == 1)
    );
    host.stop().await;
    drop(host);
    std::fs::remove_dir_all(data).unwrap();
}
#[test]
fn longWaitsDoNotExtendExecutionLeafLimits() {
    let mut flow = definition(
        vec![wait("gate", json!({"seconds":3600}))],
        json!({"$step":"gate","pointer":""}),
    );
    flow["timeoutSeconds"] = json!(7200);
    flow["nodes"][0]["timeoutSeconds"] = json!(7000);
    assert!(ArmillaryProtocol::ValidateDocument("WorkflowDefinition", &flow).is_ok());
    flow["nodes"][0]["kind"] = json!("testNode");
    assert!(ArmillaryProtocol::ValidateDocument("WorkflowDefinition", &flow).is_err());
}

#[tokio::test]
async fn restartFinishesClosingOwnershipBeforeAnyWaitCanWake() {
    for state in ["closing", "closed"] {
        let mut fixture = Fixture::new(definition(
            vec![
                wait("gate", json!({"signal":"continue"})),
                node("after", json!({"$step":"gate","pointer":""}), json!({})),
            ],
            json!({"$step":"after","pointer":""}),
        ))
        .await;
        let (sessionId, jobId) = fixture.launch().await;
        fixture.wait(&sessionId, &jobId, JobState::Waiting).await;
        let config = fixture.host.config.clone();
        fixture.host.stop().await;
        drop(fixture.host);
        // Exact transaction boundary: owner closing was committed, cancellation not yet drained.
        let pool = sqlx::SqlitePool::connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(config.dataDir.join("armillarium.sqlite3")),
        )
        .await
        .unwrap();
        sqlx::query("UPDATE Sessions SET State=? WHERE Id=?")
            .bind(state)
            .bind(&sessionId)
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
        fixture.host = Host::open(
            config,
            ArmillaryHost::HostExtensions {
                workflowNodes: vec![fixture.probe.clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let cancelled = fixture
            .host
            .job(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId)
            .await
            .unwrap();
        assert_eq!(cancelled.summary.state, JobState::Cancelled);
        assert_eq!(cancelled.workflowWaits.unwrap()[0].state, "cancelled");
        assert_eq!(
            fixture.host.store.session(&sessionId).await.unwrap().state,
            SessionState::Closed
        );
        assert!(
            fixture
                .host
                .signalWorkflow(
                    &ArmillaryHost::Caller::LocalOwner,
                    &sessionId,
                    &jobId,
                    &signal("gate", json!({}))
                )
                .await
                .is_err()
        );
        assert!(fixture.probe.calls.lock().await.is_empty());
        fixture.finish().await;
    }
}

#[tokio::test]
async fn claimedWakeupCrashRequiresExplicitResumeWithoutRepeatingWaitAttempt() {
    let mut fixture = Fixture::new(definition(
        vec![
            wait("gate", json!({"signal":"continue"})),
            node("after", json!({"$step":"gate","pointer":""}), json!({})),
        ],
        json!({"$step":"after","pointer":""}),
    ))
    .await;
    let (sessionId, jobId) = fixture.launch().await;
    fixture.wait(&sessionId, &jobId, JobState::Waiting).await;
    fixture
        .host
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &sessionId, "pause")
        .await
        .unwrap();
    fixture
        .host
        .signalWorkflow(
            &ArmillaryHost::Caller::LocalOwner,
            &sessionId,
            &jobId,
            &signal("gate", Value::Null),
        )
        .await
        .unwrap();
    let config = fixture.host.config.clone();
    fixture.host.stop().await;
    drop(fixture.host);
    // Seed only the isolated database at the committed claim/before-dispatch boundary.
    let pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(config.dataDir.join("armillarium.sqlite3")),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE Jobs SET State='queued' WHERE Id=?")
        .bind(&jobId)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE Sessions SET State='active' WHERE Id=?")
        .bind(&sessionId)
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    fixture.host = Host::open(
        config,
        ArmillaryHost::HostExtensions {
            workflowNodes: vec![fixture.probe.clone()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        fixture
            .host
            .job(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId)
            .await
            .unwrap()
            .summary
            .state,
        JobState::Interrupted
    );
    assert!(fixture.probe.calls.lock().await.is_empty());
    fixture
        .host
        .resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId)
        .await
        .unwrap();
    let done = fixture.wait(&sessionId, &jobId, JobState::Completed).await;
    assert_eq!(flowOutput(&fixture, &sessionId, &done).await, Value::Null);
    assert!(
        done.workflowSteps
            .unwrap()
            .iter()
            .all(|step| step.attempt == 1)
    );
    fixture.finish().await;
}
