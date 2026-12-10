use super::*;
use ArmillaryCore::Gateway::Operations::RemoteStreamFrame;
fn frame(
    operation: &ModelOperationResult,
    cursor: &str,
    previous: Option<&str>,
    text: &str,
) -> RemoteStreamFrame {
    let mut operation = operation.clone();
    operation.cursor = Some(cursor.into());
    RemoteStreamFrame {
        operation,
        previousCursor: previous.map(str::to_owned),
        event: serde_json::from_value(
            json!({"event":"response.function_call_arguments.delta","data":text}),
        )
        .unwrap(),
    }
}
#[tokio::test]
async fn nativeFramesAndCursorCommitAtomicallyAndSurviveRestart() {
    let (dir, store, attempt, operation) = fixture().await;
    let id = &attempt.attemptId;
    let first = frame(&operation, "0", None, "{\"delta\":\"{\\\"path\\\":\"}");
    assert!(
        store
            .checkpointGatewayFrame(id, &first, 1051)
            .await
            .is_err()
    );
    store.dispatchGatewayAttempt(id, 1050).await.unwrap();
    let pool = database(dir.path()).await;
    sqlx::query("CREATE TRIGGER frameFailure BEFORE INSERT ON GatewayOperationFrames BEGIN SELECT RAISE(ABORT,'injected frame persistence failure'); END").execute(&pool).await.unwrap();
    assert!(
        store
            .checkpointGatewayFrame(id, &first, 1051)
            .await
            .is_err()
    );
    assert!(store.gatewayOperation(id).await.unwrap().is_none());
    sqlx::query("DROP TRIGGER frameFailure")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    store
        .checkpointGatewayFrame(id, &first, 1051)
        .await
        .unwrap();
    store
        .checkpointGatewayFrame(id, &first, 1052)
        .await
        .unwrap();
    let mut changed = first.clone();
    changed.event.data = "altered".into();
    assert!(
        store
            .checkpointGatewayFrame(id, &changed, 1053)
            .await
            .is_err()
    );
    let mut cursorOnly = operation.clone();
    cursorOnly.cursor = Some("1".into());
    assert!(
        store
            .checkpointGatewayOperation(id, &cursorOnly, 1053)
            .await
            .is_err()
    );
    let next = frame(
        &operation,
        "1",
        Some("0"),
        "{\"delta\":\"\\\"evidence.txt\\\"}\"}",
    );
    store.checkpointGatewayFrame(id, &next, 1053).await.unwrap();
    assert!(
        store
            .gatewayOperationFrames(id, &first.operation)
            .await
            .is_err()
    );
    store
        .checkpointGatewayFrame(id, &first, 1054)
        .await
        .unwrap();
    store.close().await;
    let store = Store::open(dir.path()).await.unwrap();
    assert_eq!(
        store
            .gatewayOperationFrames(id, &next.operation)
            .await
            .unwrap(),
        vec![first.event, next.event]
    );
    assert!(store.gatewayResponse(id).await.unwrap().is_none());
    assert_eq!(
        store.gatewayAttempt(id).await.unwrap().executionBudget,
        attempt.executionBudget
    );
}
#[tokio::test]
async fn nativeFramesRejectForksLimitsAndForeignIdentityButRetainLateCancelledEvidence() {
    let (_dir, store, attempt, operation) = fixture().await;
    let id = &attempt.attemptId;
    store.dispatchGatewayAttempt(id, 1050).await.unwrap();
    let first = frame(&operation, "0", None, "first");
    store
        .checkpointGatewayFrame(id, &first, 1051)
        .await
        .unwrap();
    let fork = frame(&operation, "2", None, "fork");
    assert!(store.checkpointGatewayFrame(id, &fork, 1052).await.is_err());
    let mut foreign = frame(&operation, "1", Some("0"), "foreign");
    foreign.operation.remoteId = "other".into();
    assert!(
        store
            .checkpointGatewayFrame(id, &foreign, 1052)
            .await
            .is_err()
    );
    let huge = frame(&operation, "1", Some("0"), &"x".repeat(8 * 1024 * 1024));
    assert!(store.checkpointGatewayFrame(id, &huge, 1052).await.is_err());
    store
        .cancelGatewayOperation(id, "ownerCancelled", 1052)
        .await
        .unwrap();
    let late = frame(&operation, "1", Some("0"), "late");
    store.checkpointGatewayFrame(id, &late, 1053).await.unwrap();
    assert_eq!(
        store
            .gatewayOperation(id)
            .await
            .unwrap()
            .unwrap()
            .cancelReason
            .as_deref(),
        Some("ownerCancelled")
    );
    store
        .terminateGatewayOperation(id, &termination(&operation, Some(7)), 1054)
        .await
        .unwrap();
    let after = frame(&operation, "2", Some("1"), "after terminal");
    assert!(
        store
            .checkpointGatewayFrame(id, &after, 1055)
            .await
            .is_err()
    );
    assert_eq!(
        store
            .gatewayOperationFrames(id, &late.operation)
            .await
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn initialReplyAndIdentityAreAtomicImmutableAndReplayableAfterRestart() {
    use ArmillaryCore::Gateway::Operations::RemoteInitialResponse;
    let (dir, store, attempt, operation) = fixture().await;
    let id = &attempt.attemptId;
    store.dispatchGatewayAttempt(id, 1050).await.unwrap();
    let initial = RemoteInitialResponse { operation: operation.clone(), response: json!({"object":"response","id":"resp_original","status":"completed","usage":{"outputTokens":7},"future":false}).to_string() };
    let pool = database(dir.path()).await;
    sqlx::query("CREATE TRIGGER initialFailure BEFORE INSERT ON GatewayOperationInitial BEGIN SELECT RAISE(ABORT,'injected initial response failure'); END").execute(&pool).await.unwrap();
    assert!(
        store
            .checkpointGatewayInitial(id, &initial, 1051)
            .await
            .is_err()
    );
    assert!(store.gatewayOperation(id).await.unwrap().is_none());
    sqlx::query("DROP TRIGGER initialFailure")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    store
        .checkpointGatewayInitial(id, &initial, 1051)
        .await
        .unwrap();
    store
        .checkpointGatewayInitial(id, &initial, 1052)
        .await
        .unwrap();
    let mut changed = initial.clone();
    changed.response.push(' ');
    assert!(
        store
            .checkpointGatewayInitial(id, &changed, 1052)
            .await
            .is_err()
    );
    store.close().await;
    let store = Store::open(dir.path()).await.unwrap();
    assert_eq!(
        store.gatewayInitialResponse(id, &operation).await.unwrap(),
        Some(initial.response)
    );
    let mut foreign = operation.clone();
    foreign.remoteId = "other".into();
    assert!(store.gatewayInitialResponse(id, &foreign).await.is_err());
    assert!(store.gatewayResponse(id).await.unwrap().is_none());
}
