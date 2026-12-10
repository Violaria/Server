use ArmillaryCore::{
    Control, Journal, SessionContext, Gateway::Ledger::DispatchAuthority, Research::Ledger::*,
};
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use serde_json::json;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

fn snapshot(requests: u64, bytes: u64) -> SessionSnapshot {
    let mut value: serde_json::Value =
        serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
    let scope = json!({"id":"web","revision":1,"publicWeb":true,"allowedOrigins":[],"allowedPorts":[443],"egressRef":"proxy","maxRedirects":3,"timeoutMs":1000,"maxWireBytes":2048,"maxDecodedBytes":4096,"maxTextBytes":1024});
    value["recipe"]["research"] = json!({"search":{},"fetchScope":{"id":"web","revision":1},"budget":{"maxRequests":requests,"maxTotalBytes":bytes}});
    value["research"] =
        json!({"search":{},"fetchScope":scope,"egressDigests":{"proxy":"a".repeat(64)}});
    serde_json::from_value(value).unwrap()
}
async fn seed(requests: u64, bytes: u64) -> (tempfile::TempDir, Store, RunView, DispatchAuthority) {
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(root.path()).await.unwrap();
    store
        .createSession(
            "s",
            "w",
            &snapshot(requests, bytes),
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let (run, _) = store
        .acceptRun(
            "s",
            "root",
            &serde_json::from_value(json!({"input":"research"})).unwrap(),
        )
        .await
        .unwrap();
    let journal = store.journal("s", &run.id);
    journal.transition(RunState::Running, None).await.unwrap();
    let owner = journal.inferenceAuthority().unwrap();
    (root, store, run, owner)
}
fn request(call: &str) -> Request {
    Request {
        callId: call.into(),
        inputDigest: ArmillaryCore::digest(call.as_bytes()),
        operation: Operation::Fetch,
    }
}
fn reserved(value: Admission) -> Reservation {
    match value {
        Admission::Reserved(reservation) => reservation,
        Admission::Saved(_) => panic!("expected new reservation"),
    }
}

#[tokio::test]
async fn boundedReservationsSettleOncePreserveReceiptsAndChargeDecodedBytes() {
    let (root, store, _, owner) = seed(4, 6144).await;
    let first = reserved(
        store
            .reserveResearch(&owner, &request("first"))
            .await
            .unwrap(),
    );
    assert_eq!((first.maxWireBytes, first.maxDecodedBytes), (2048, 4096));
    let second = reserved(
        store
            .reserveResearch(&owner, &request("second"))
            .await
            .unwrap(),
    );
    assert_eq!(second.maxDecodedBytes, 2048);
    assert_eq!(
        store
            .reserveResearch(&owner, &request("third"))
            .await
            .unwrap_err()
            .code,
        "research.budgetExhausted"
    );
    store.dispatchResearch(&owner, &first).await.unwrap();
    assert_eq!(
        store
            .dispatchResearch(&owner, &first)
            .await
            .unwrap_err()
            .code,
        "research.uncertain"
    );
    assert_eq!(
        store
            .releaseResearch(&owner, &first)
            .await
            .unwrap_err()
            .code,
        "research.uncertain"
    );
    assert_eq!(
        store
            .settleResearch(&owner, &first, 100, 4097, &json!({}))
            .await
            .unwrap_err()
            .code,
        "research.byteLimit"
    );
    let result = json!({"evidence":"session-artifact"});
    store
        .settleResearch(&owner, &first, 100, 3000, &result)
        .await
        .unwrap();
    store
        .settleResearch(&owner, &first, 100, 3000, &result)
        .await
        .unwrap();
    assert_eq!(
        store
            .settleResearch(&owner, &first, 100, 3000, &json!({"changed":true}))
            .await
            .unwrap_err()
            .code,
        "research.resultConflict"
    );
    let third = reserved(
        store
            .reserveResearch(&owner, &request("third"))
            .await
            .unwrap(),
    );
    assert_eq!(third.maxDecodedBytes, 1096);
    store.close().await;
    let reopened = Store::open(root.path()).await.unwrap();
    match reopened
        .reserveResearch(&owner, &request("first"))
        .await
        .unwrap()
    {
        Admission::Saved(value) => assert_eq!(value, result),
        _ => panic!("durable receipt missing"),
    }
    let mut changed = request("first");
    changed.inputDigest = "b".repeat(64);
    assert_eq!(
        reopened
            .reserveResearch(&owner, &changed)
            .await
            .unwrap_err()
            .code,
        "research.requestConflict"
    );
    let mut forged = second.clone();
    forged.maxDecodedBytes += 1;
    assert_eq!(
        reopened
            .dispatchResearch(&owner, &forged)
            .await
            .unwrap_err()
            .code,
        "research.reservation"
    );
}

#[tokio::test]
async fn parentAndChildCannotReserveTheSameRequestAllowance() {
    let (_root, store, run, parent) = seed(1, 8192).await;
    let child = store.acceptAgent("s", "child", &serde_json::from_value(json!({"agent":"research","input":"work","origin":{"kind":"run","runId":run.id},"budget":{"maxTurns":8,"maxOutputTokens":100,"maxTokensPerTurn":100,"timeoutSeconds":300},"contextMode":"empty","mode":"background"})).unwrap()).await.unwrap();
    assert_eq!(
        store
            .claimAgentExecution("s", &child.agentId, &child.executionId)
            .await
            .unwrap()
            .state,
        AgentExecutionState::Running
    );
    let journal = store
        .agentJournal(
            "s",
            &child.agentId,
            &child.executionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let owner = journal.inferenceAuthority().unwrap();
    let parentRequest = request("parent");
    let childRequest = request("child");
    let (first, second) = tokio::join!(
        store.reserveResearch(&parent, &parentRequest),
        store.reserveResearch(&owner, &childRequest)
    );
    assert_eq!(usize::from(first.is_ok()) + usize::from(second.is_ok()), 1);
    let (winner, loser, reservation) = match (first, second) {
        (Ok(admission), Err(error)) => {
            assert_eq!(error.code, "research.budgetExhausted");
            (&parent, &owner, reserved(admission))
        }
        (Err(error), Ok(admission)) => {
            assert_eq!(error.code, "research.budgetExhausted");
            (&owner, &parent, reserved(admission))
        }
        _ => panic!("shared limit was bypassed"),
    };
    store.releaseResearch(winner, &reservation).await.unwrap();
    store.releaseResearch(winner, &reservation).await.unwrap();
    let next = reserved(
        store
            .reserveResearch(loser, &request("after-release"))
            .await
            .unwrap(),
    );
    assert_eq!(next.accountId, reservation.accountId);
    let mut stale = owner.clone();
    stale.fence.as_mut().unwrap().epoch += 1;
    assert!(
        store
            .reserveResearch(&stale, &request("stale"))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn recoveryRefundsOnlyUnsentRequestsAndExplicitRetryKeepsUnknownCost() {
    let (root, store, run, owner) = seed(5, 8192).await;
    let sent = reserved(
        store
            .reserveResearch(&owner, &request("sent"))
            .await
            .unwrap(),
    );
    store.dispatchResearch(&owner, &sent).await.unwrap();
    let unsent = reserved(
        store
            .reserveResearch(&owner, &request("unsent"))
            .await
            .unwrap(),
    );
    store.close().await;
    let store = Store::open(root.path()).await.unwrap();
    store.recover().await.unwrap();
    let (retry, _) = store
        .acceptRun(
            "s",
            "retry",
            &serde_json::from_value(json!({"input":"retry","attemptOf":run.id})).unwrap(),
        )
        .await
        .unwrap();
    let journal = store.journal("s", &retry.id);
    journal.transition(RunState::Running, None).await.unwrap();
    let retryOwner = journal.inferenceAuthority().unwrap();
    let next = reserved(
        store
            .reserveResearch(&retryOwner, &request("retry"))
            .await
            .unwrap(),
    );
    assert_eq!(next.accountId, sent.accountId);
    assert_eq!(next.maxDecodedBytes, 4096);
    assert_eq!(
        store
            .reserveResearch(&retryOwner, &request("over"))
            .await
            .unwrap_err()
            .code,
        "research.budgetExhausted"
    );
    // The old dispatched request retains its hold; a lost response cannot refund it.
    assert_eq!(
        store.releaseResearch(&owner, &sent).await.unwrap_err().code,
        "research.uncertain"
    );
    store.releaseResearch(&owner, &unsent).await.unwrap();
    // A delayed accepted response may still be stored under its original identity.
    store
        .settleResearch(&owner, &sent, 100, 1000, &json!({"late":true}))
        .await
        .unwrap();
    let more = reserved(
        store
            .reserveResearch(&retryOwner, &request("after-confirmation"))
            .await
            .unwrap(),
    );
    assert_eq!(more.maxDecodedBytes, 3096);
}

#[tokio::test]
async fn workflowAndOriginatingRunShareResearchBudgetWithAttemptFencing() {
    let (_root, store, run, parent) = seed(1, 8192).await;
    let context = SessionContext {
        worktreeId: None,
        sessionId: "s".into(),
        runId: run.id.clone(),
        workspaceId: "w".into(),
        snapshot: store.sessionSnapshot("s").await.unwrap(),
        control: Arc::new(Control::default()),
        modelTools: Default::default(),
        gatewaySelection: None,
        modelControls: None,
    };
    let call: ToolCall =
        serde_json::from_value(json!({"id":"job","name":"StartJob","arguments":{}})).unwrap();
    let preview = ArmillaryCore::jobPreview(serde_json::from_value(json!({"kind":"escapement","executorDigest":"fixture","sideEffect":"none","input":{},"prepared":{"workflowBudget":{"maxTurns":4,"maxOutputTokens":4096}},"timeoutSeconds":300,"outputLimitBytes":4096})).unwrap());
    let journal = store.journal("s", &run.id);
    journal
        .beginPreparedCall(
            &call,
            &SideEffect::Idempotent,
            Some(&preview),
            &ArmillaryCore::ToolAttributePolicy::plain(&call.name),
        )
        .await
        .unwrap();
    let ToolPreview::Job(plan) = preview else {
        panic!("job preview")
    };
    let mut jobs = store.subscribe(ArmillaryStore::Topic::Jobs).await.unwrap();
    let (job, _, _) = store.acceptJob(&context, &call, &plan, 4).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), jobs.changed())
        .await
        .unwrap();
    assert!(store.startJob("s", &job.summary.id).await.unwrap());
    tokio::time::timeout(std::time::Duration::from_secs(3), jobs.changed())
        .await
        .unwrap();
    let node: WorkflowNode = serde_json::from_value(json!({"id":"research","kind":"toolWithEffects","dependsOn":[],"config":{},"input":{},"maxAttempts":2,"timeoutSeconds":20})).unwrap();
    store
        .beginWorkflowStep("s", &job.summary.id, "research", &node, &json!({}), false)
        .await
        .unwrap();
    let owner = DispatchAuthority {
        owner: GatewayCallOwner::Workflow(GatewayWorkflowOwner {
            kind: "workflow".into(),
            sessionId: "s".into(),
            jobId: job.summary.id,
            stepId: "research".into(),
        }),
        fence: Some(GatewayExecutionFence {
            kind: "workflow".into(),
            epoch: 1,
        }),
    };
    let reservation = reserved(
        store
            .reserveResearch(&owner, &request("workflow"))
            .await
            .unwrap(),
    );
    assert_eq!(
        store
            .reserveResearch(&parent, &request("parent"))
            .await
            .unwrap_err()
            .code,
        "research.budgetExhausted"
    );
    let mut stale = owner.clone();
    stale.fence.as_mut().unwrap().epoch = 2;
    assert_eq!(
        store
            .dispatchResearch(&stale, &reservation)
            .await
            .unwrap_err()
            .code,
        "gateway.executionFence"
    );
    store.dispatchResearch(&owner, &reservation).await.unwrap();
}
