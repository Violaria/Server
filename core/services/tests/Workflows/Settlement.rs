use super::*;

/// An effect executor that breaks the settlement contract: it ignores cancellation.
struct Stubborn;
#[async_trait]
impl NodeExecutor for Stubborn {
    fn JournalsEffects(&self) -> bool {
        true
    }
    fn Specification(&self) -> NodeSpec {
        NodeSpec {
            Kind: "stubborn".into(),
            ImplementationDigest: Digest(b"stubborn"),
            ConfigSchema: json!({"type":"object","additionalProperties":false}),
            InputSchema: json!({}),
            OutputSchema: json!({}),
            SideEffect: SideEffect::Reconcile,
        }
    }
    async fn Execute(&self, _: &NodeContext, _: &Value, Input: &Value) -> Result<Value> {
        tokio::time::sleep(Duration::from_secs(12)).await;
        Ok(Input.clone())
    }
}

#[tokio::test]
async fn AJobDeadlineThatDropsTheExecutionLeavesNoStepRunning() {
    let mut Flow = Definition(
        vec![
            json!({"Id":"Held","Kind":"stubborn","Config":{},"Input":1,"DependsOn":[],"TimeoutSeconds":1,"MaxAttempts":2}),
        ],
        json!({"$Step":"Held","Pointer":""}),
    );
    // Whole seconds are compared: the smallest deadline a fresh workflow can keep.
    Flow["TimeoutSeconds"] = json!(3);
    let Fixture = Fixture::WithNodes(Flow, vec![], vec![Arc::new(Stubborn)]).await;
    let (SessionId, JobId) = Fixture.Launch().await;
    let Job = Fixture
        .Wait(&SessionId, &JobId, JobState::Interrupted)
        .await;
    assert_eq!(Job.Error.as_ref().unwrap().Code, "Job.Timeout");
    // Without a Host restart, no reservation remains that would refuse a resume.
    let Steps = Job.WorkflowSteps.unwrap();
    assert_eq!(Steps.len(), 1);
    assert_eq!(Steps[0].State, WorkflowStepState::Interrupted);
    Fixture.Finish().await;
}

#[tokio::test]
async fn AnUnreadableWaitingWorkflowDoesNotKeepOthersAsleep() {
    let Fixture = Fixture::New(Definition(
        vec![
            json!({"Id":"gate","Kind":"Wait","Config":{"Seconds":4},"Input":{"$Input":""},"DependsOn":[],"TimeoutSeconds":60,"MaxAttempts":1}),
        ],
        json!({"$Step":"gate","Pointer":""}),
    ))
    .await;
    // The timers outlast both launches, so both workflows are parked before either is due.
    let (FirstSession, First) = Fixture.Launch().await;
    let (SecondSession, Second) = Fixture.Launch().await;
    Fixture.Wait(&FirstSession, &First, JobState::Waiting).await;
    Fixture
        .Wait(&SecondSession, &Second, JobState::Waiting)
        .await;
    // The earlier workflow is scanned first and cannot be read.
    let Database = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(Fixture.Host.Config.DataDir.join("armillarium.sqlite3")),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE Jobs SET Preview='{' WHERE Id=?")
        .bind(&First)
        .execute(&Database)
        .await
        .unwrap();
    Database.close().await;
    Fixture
        .Wait(&SecondSession, &Second, JobState::Completed)
        .await;
    Fixture.Finish().await;
}
