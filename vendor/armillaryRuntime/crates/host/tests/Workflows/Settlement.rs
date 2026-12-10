use super::*;

/// An effect executor that breaks the settlement contract: it ignores cancellation.
struct Stubborn;
#[async_trait]
impl NodeExecutor for Stubborn {
    fn journalsEffects(&self) -> bool {
        true
    }
    fn specification(&self) -> NodeSpec {
        NodeSpec {
            kind: "stubborn".into(),
            implementationDigest: digest(b"stubborn"),
            configSchema: json!({"type":"object","additionalProperties":false}),
            inputSchema: json!({}),
            outputSchema: json!({}),
            sideEffect: SideEffect::Reconcile,
        }
    }
    async fn execute(&self, _: &NodeContext, _: &Value, input: &Value) -> Result<Value> {
        tokio::time::sleep(Duration::from_secs(12)).await;
        Ok(input.clone())
    }
}

#[tokio::test]
async fn aJobDeadlineThatDropsTheExecutionLeavesNoStepRunning() {
    let mut flow = definition(
        vec![
            json!({"id":"held","kind":"stubborn","config":{},"input":1,"dependsOn":[],"timeoutSeconds":1,"maxAttempts":2}),
        ],
        json!({"$step":"held","pointer":""}),
    );
    // Whole seconds are compared: the smallest deadline a fresh workflow can keep.
    flow["timeoutSeconds"] = json!(3);
    let fixture = Fixture::withNodes(flow, vec![], vec![Arc::new(Stubborn)]).await;
    let (sessionId, jobId) = fixture.launch().await;
    let job = fixture
        .wait(&sessionId, &jobId, JobState::Interrupted)
        .await;
    assert_eq!(job.error.as_ref().unwrap().code, "job.timeout");
    // Without a Host restart, no reservation remains that would refuse a resume.
    let steps = job.workflowSteps.unwrap();
    assert_eq!(steps.len(), 1);
    assert_eq!(steps[0].state, WorkflowStepState::Interrupted);
    fixture.finish().await;
}

#[tokio::test]
async fn anUnreadableWaitingWorkflowDoesNotKeepOthersAsleep() {
    let fixture = Fixture::new(definition(
        vec![
            json!({"id":"gate","kind":"wait","config":{"seconds":4},"input":{"$input":""},"dependsOn":[],"timeoutSeconds":60,"maxAttempts":1}),
        ],
        json!({"$step":"gate","pointer":""}),
    ))
    .await;
    // The timers outlast both launches, so both workflows are parked before either is due.
    let (firstSession, first) = fixture.launch().await;
    let (secondSession, second) = fixture.launch().await;
    fixture.wait(&firstSession, &first, JobState::Waiting).await;
    fixture
        .wait(&secondSession, &second, JobState::Waiting)
        .await;
    // The earlier workflow is scanned first and cannot be read.
    let database = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(fixture.host.config.dataDir.join("armillarium.sqlite3")),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE Jobs SET Preview='{' WHERE Id=?")
        .bind(&first)
        .execute(&database)
        .await
        .unwrap();
    database.close().await;
    fixture
        .wait(&secondSession, &second, JobState::Completed)
        .await;
    fixture.finish().await;
}
