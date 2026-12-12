use super::*;
use ArmillaryServerPorts::Gateway::Operations::RemoteStreamFrame;
fn Frame(
    Operation: &ModelOperationResult,
    Cursor: &str,
    Previous: Option<&str>,
    Text: &str,
) -> RemoteStreamFrame {
    let mut Operation = Operation.clone();
    Operation.Cursor = Some(Cursor.into());
    RemoteStreamFrame {
        Operation,
        PreviousCursor: Previous.map(str::to_owned),
        Event: serde_json::from_value(
            json!({"Event":"response.function_call_arguments.delta","Data":Text}),
        )
        .unwrap(),
    }
}
#[tokio::test]
async fn NativeFramesAndCursorCommitAtomicallyAndSurviveRestart() {
    let (Dir, Store, Attempt, Operation) = Fixture().await;
    let Id = &Attempt.AttemptId;
    let First = Frame(&Operation, "0", None, "{\"Delta\":\"{\\\"path\\\":\"}");
    assert!(
        Store
            .CheckpointGatewayFrame(Id, &First, 1051)
            .await
            .is_err()
    );
    Store.DispatchGatewayAttempt(Id, 1050).await.unwrap();
    let Pool = Database(Dir.path()).await;
    sqlx::query("CREATE TRIGGER frameFailure BEFORE INSERT ON GatewayOperationFrames BEGIN SELECT RAISE(ABORT,'injected frame persistence failure'); END").execute(&Pool).await.unwrap();
    assert!(
        Store
            .CheckpointGatewayFrame(Id, &First, 1051)
            .await
            .is_err()
    );
    assert!(Store.GatewayOperation(Id).await.unwrap().is_none());
    sqlx::query("DROP TRIGGER frameFailure")
        .execute(&Pool)
        .await
        .unwrap();
    Pool.close().await;
    Store
        .CheckpointGatewayFrame(Id, &First, 1051)
        .await
        .unwrap();
    Store
        .CheckpointGatewayFrame(Id, &First, 1052)
        .await
        .unwrap();
    let mut Changed = First.clone();
    Changed.Event.Data = "altered".into();
    assert!(
        Store
            .CheckpointGatewayFrame(Id, &Changed, 1053)
            .await
            .is_err()
    );
    let mut CursorOnly = Operation.clone();
    CursorOnly.Cursor = Some("1".into());
    assert!(
        Store
            .CheckpointGatewayOperation(Id, &CursorOnly, 1053)
            .await
            .is_err()
    );
    let Next = Frame(
        &Operation,
        "1",
        Some("0"),
        "{\"Delta\":\"\\\"evidence.txt\\\"}\"}",
    );
    Store.CheckpointGatewayFrame(Id, &Next, 1053).await.unwrap();
    assert!(
        Store
            .GatewayOperationFrames(Id, &First.Operation)
            .await
            .is_err()
    );
    Store
        .CheckpointGatewayFrame(Id, &First, 1054)
        .await
        .unwrap();
    Store.Close().await;
    let Store = Store::Open(Dir.path()).await.unwrap();
    assert_eq!(
        Store
            .GatewayOperationFrames(Id, &Next.Operation)
            .await
            .unwrap(),
        vec![First.Event, Next.Event]
    );
    assert!(Store.GatewayResponse(Id).await.unwrap().is_none());
    assert_eq!(
        Store.GatewayAttempt(Id).await.unwrap().ExecutionBudget,
        Attempt.ExecutionBudget
    );
}
#[tokio::test]
async fn NativeFramesRejectForksLimitsAndForeignIdentityButRetainLateCancelledEvidence() {
    let (_Dir, Store, Attempt, Operation) = Fixture().await;
    let Id = &Attempt.AttemptId;
    Store.DispatchGatewayAttempt(Id, 1050).await.unwrap();
    let First = Frame(&Operation, "0", None, "First");
    Store
        .CheckpointGatewayFrame(Id, &First, 1051)
        .await
        .unwrap();
    let Fork = Frame(&Operation, "2", None, "Fork");
    assert!(Store.CheckpointGatewayFrame(Id, &Fork, 1052).await.is_err());
    let mut Foreign = Frame(&Operation, "1", Some("0"), "foreign");
    Foreign.Operation.RemoteId = "other".into();
    assert!(
        Store
            .CheckpointGatewayFrame(Id, &Foreign, 1052)
            .await
            .is_err()
    );
    let Huge = Frame(&Operation, "1", Some("0"), &"x".repeat(8 * 1024 * 1024));
    assert!(Store.CheckpointGatewayFrame(Id, &Huge, 1052).await.is_err());
    Store
        .CancelGatewayOperation(Id, "OwnerCancelled", 1052)
        .await
        .unwrap();
    let Late = Frame(&Operation, "1", Some("0"), "late");
    Store.CheckpointGatewayFrame(Id, &Late, 1053).await.unwrap();
    assert_eq!(
        Store
            .GatewayOperation(Id)
            .await
            .unwrap()
            .unwrap()
            .CancelReason
            .as_deref(),
        Some("OwnerCancelled")
    );
    Store
        .TerminateGatewayOperation(Id, &Termination(&Operation, Some(7)), 1054)
        .await
        .unwrap();
    let After = Frame(&Operation, "2", Some("1"), "after terminal");
    assert!(
        Store
            .CheckpointGatewayFrame(Id, &After, 1055)
            .await
            .is_err()
    );
    assert_eq!(
        Store
            .GatewayOperationFrames(Id, &Late.Operation)
            .await
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn InitialReplyAndIdentityAreAtomicImmutableAndReplayableAfterRestart() {
    use ArmillaryServerPorts::Gateway::Operations::RemoteInitialResponse;
    let (Dir, Store, Attempt, Operation) = Fixture().await;
    let Id = &Attempt.AttemptId;
    Store.DispatchGatewayAttempt(Id, 1050).await.unwrap();
    let Initial = RemoteInitialResponse { Operation: Operation.clone(), Response: json!({"object":"response","Id":"resp_original","Status":"Completed","Usage":{"OutputTokens":7},"future":false}).to_string() };
    let Pool = Database(Dir.path()).await;
    sqlx::query("CREATE TRIGGER initialFailure BEFORE INSERT ON GatewayOperationInitial BEGIN SELECT RAISE(ABORT,'injected initial response failure'); END").execute(&Pool).await.unwrap();
    assert!(
        Store
            .CheckpointGatewayInitial(Id, &Initial, 1051)
            .await
            .is_err()
    );
    assert!(Store.GatewayOperation(Id).await.unwrap().is_none());
    sqlx::query("DROP TRIGGER initialFailure")
        .execute(&Pool)
        .await
        .unwrap();
    Pool.close().await;
    Store
        .CheckpointGatewayInitial(Id, &Initial, 1051)
        .await
        .unwrap();
    Store
        .CheckpointGatewayInitial(Id, &Initial, 1052)
        .await
        .unwrap();
    let mut Changed = Initial.clone();
    Changed.Response.push(' ');
    assert!(
        Store
            .CheckpointGatewayInitial(Id, &Changed, 1052)
            .await
            .is_err()
    );
    Store.Close().await;
    let Store = Store::Open(Dir.path()).await.unwrap();
    assert_eq!(
        Store.GatewayInitialResponse(Id, &Operation).await.unwrap(),
        Some(Initial.Response)
    );
    let mut Foreign = Operation.clone();
    Foreign.RemoteId = "other".into();
    assert!(Store.GatewayInitialResponse(Id, &Foreign).await.is_err());
    assert!(Store.GatewayResponse(Id).await.unwrap().is_none());
}
