use ArmillaryProtocol::*;
use ArmillaryServerPorts::{
    Control, Gateway::Ledger::DispatchAuthority, InferenceJournal, Research::Ledger::*, RunJournal,
    SessionContext, ToolJournal,
};
use ArmillaryStore::Store;
use serde_json::json;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

fn Snapshot(Requests: u64, Bytes: u64) -> SessionSnapshot {
    let mut Value: serde_json::Value =
        serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
    let Scope = json!({"Id":"web","Revision":1,"PublicWeb":true,"AllowedOrigins":[],"AllowedPorts":[443],"EgressRef":"proxy","MaxRedirects":3,"TimeoutMs":1000,"MaxWireBytes":2048,"MaxDecodedBytes":4096,"MaxTextBytes":1024});
    Value["Recipe"]["Research"] = json!({"Search":{},"FetchScope":{"Id":"web"},"Budget":{"MaxRequests":Requests,"MaxTotalBytes":Bytes}});
    Value["Research"] =
        json!({"Search":{},"FetchScope":Scope,"EgressDigests":{"proxy":"a".repeat(64)}});
    serde_json::from_value(Value).unwrap()
}
async fn Seed(Requests: u64, Bytes: u64) -> (tempfile::TempDir, Store, RunView, DispatchAuthority) {
    let Root = tempfile::tempdir().unwrap();
    let Store = Store::Open(Root.path()).await.unwrap();
    Store
        .CreateSession(
            "s",
            "w",
            &Snapshot(Requests, Bytes),
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let (Run, _) = Store
        .AcceptRun(
            "s",
            "root",
            &serde_json::from_value(json!({"Input":"Research"})).unwrap(),
        )
        .await
        .unwrap();
    let Journal = Store.Journal("s", &Run.Id);
    Journal.Transition(RunState::Running, None).await.unwrap();
    let Owner = Journal.InferenceAuthority().unwrap();
    (Root, Store, Run, Owner)
}
fn Request(Call: &str) -> Request {
    Request {
        CallId: Call.into(),
        InputDigest: ArmillaryServerPorts::Digest(Call.as_bytes()),
        Operation: Operation::Fetch,
    }
}
fn Reserved(Value: Admission) -> Reservation {
    match Value {
        Admission::Reserved(Reservation) => Reservation,
        Admission::Saved(_) => panic!("expected new reservation"),
    }
}

#[tokio::test]
async fn BoundedReservationsSettleOncePreserveReceiptsAndChargeDecodedBytes() {
    let (Root, Store, _, Owner) = Seed(4, 6144).await;
    let First = Reserved(
        Store
            .ReserveResearch(&Owner, &Request("First"))
            .await
            .unwrap(),
    );
    assert_eq!((First.MaxWireBytes, First.MaxDecodedBytes), (2048, 4096));
    let Second = Reserved(
        Store
            .ReserveResearch(&Owner, &Request("Second"))
            .await
            .unwrap(),
    );
    assert_eq!(Second.MaxDecodedBytes, 2048);
    assert_eq!(
        Store
            .ReserveResearch(&Owner, &Request("third"))
            .await
            .unwrap_err()
            .Code,
        "Research.BudgetExhausted"
    );
    Store.DispatchResearch(&Owner, &First).await.unwrap();
    assert_eq!(
        Store
            .DispatchResearch(&Owner, &First)
            .await
            .unwrap_err()
            .Code,
        "Research.Uncertain"
    );
    assert_eq!(
        Store
            .ReleaseResearch(&Owner, &First)
            .await
            .unwrap_err()
            .Code,
        "Research.Uncertain"
    );
    assert_eq!(
        Store
            .SettleResearch(&Owner, &First, 100, 4097, &json!({}))
            .await
            .unwrap_err()
            .Code,
        "Research.ByteLimit"
    );
    let Result = json!({"Evidence":"session-artifact"});
    Store
        .SettleResearch(&Owner, &First, 100, 3000, &Result)
        .await
        .unwrap();
    Store
        .SettleResearch(&Owner, &First, 100, 3000, &Result)
        .await
        .unwrap();
    assert_eq!(
        Store
            .SettleResearch(&Owner, &First, 100, 3000, &json!({"changed":true}))
            .await
            .unwrap_err()
            .Code,
        "Research.ResultConflict"
    );
    let Third = Reserved(
        Store
            .ReserveResearch(&Owner, &Request("third"))
            .await
            .unwrap(),
    );
    assert_eq!(Third.MaxDecodedBytes, 1096);
    Store.Close().await;
    let Reopened = Store::Open(Root.path()).await.unwrap();
    match Reopened
        .ReserveResearch(&Owner, &Request("First"))
        .await
        .unwrap()
    {
        Admission::Saved(Value) => assert_eq!(Value, Result),
        _ => panic!("durable receipt missing"),
    }
    let mut Changed = Request("First");
    Changed.InputDigest = "b".repeat(64);
    assert_eq!(
        Reopened
            .ReserveResearch(&Owner, &Changed)
            .await
            .unwrap_err()
            .Code,
        "Research.RequestConflict"
    );
    let mut Forged = Second.clone();
    Forged.MaxDecodedBytes += 1;
    assert_eq!(
        Reopened
            .DispatchResearch(&Owner, &Forged)
            .await
            .unwrap_err()
            .Code,
        "Research.Reservation"
    );
}

#[tokio::test]
async fn ParentAndChildCannotReserveTheSameRequestAllowance() {
    let (_Root, Store, Run, Parent) = Seed(1, 8192).await;
    let Child = Store.AcceptAgent("s", "Child", &serde_json::from_value(json!({"Agent":"research","Input":"work","Origin":{"Kind":"Run","RunId":Run.Id},"Budget":{"MaxTurns":8,"MaxOutputTokens":100,"MaxTokensPerTurn":100,"TimeoutSeconds":300},"ContextMode":"Empty","Mode":"Background"})).unwrap()).await.unwrap();
    assert_eq!(
        Store
            .ClaimAgentExecution("s", &Child.AgentId, &Child.ExecutionId)
            .await
            .unwrap()
            .State,
        AgentExecutionState::Running
    );
    let Journal = Store
        .AgentJournal(
            "s",
            &Child.AgentId,
            &Child.ExecutionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let Owner = Journal.InferenceAuthority().unwrap();
    let ParentRequest = Request("Parent");
    let ChildRequest = Request("Child");
    let (First, Second) = tokio::join!(
        Store.ReserveResearch(&Parent, &ParentRequest),
        Store.ReserveResearch(&Owner, &ChildRequest)
    );
    assert_eq!(usize::from(First.is_ok()) + usize::from(Second.is_ok()), 1);
    let (Winner, Loser, Reservation) = match (First, Second) {
        (Ok(Admission), Err(Error)) => {
            assert_eq!(Error.Code, "Research.BudgetExhausted");
            (&Parent, &Owner, Reserved(Admission))
        }
        (Err(Error), Ok(Admission)) => {
            assert_eq!(Error.Code, "Research.BudgetExhausted");
            (&Owner, &Parent, Reserved(Admission))
        }
        _ => panic!("shared limit was bypassed"),
    };
    Store.ReleaseResearch(Winner, &Reservation).await.unwrap();
    Store.ReleaseResearch(Winner, &Reservation).await.unwrap();
    let Next = Reserved(
        Store
            .ReserveResearch(Loser, &Request("after-release"))
            .await
            .unwrap(),
    );
    assert_eq!(Next.AccountId, Reservation.AccountId);
    let mut Stale = Owner.clone();
    Stale.Fence.as_mut().unwrap().Epoch += 1;
    assert!(
        Store
            .ReserveResearch(&Stale, &Request("stale"))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn RecoveryRefundsOnlyUnsentRequestsAndExplicitRetryKeepsUnknownCost() {
    let (Root, Store, Run, Owner) = Seed(5, 8192).await;
    let Sent = Reserved(
        Store
            .ReserveResearch(&Owner, &Request("sent"))
            .await
            .unwrap(),
    );
    Store.DispatchResearch(&Owner, &Sent).await.unwrap();
    let Unsent = Reserved(
        Store
            .ReserveResearch(&Owner, &Request("unsent"))
            .await
            .unwrap(),
    );
    Store.Close().await;
    let Store = Store::Open(Root.path()).await.unwrap();
    Store.Recover().await.unwrap();
    let (Retry, _) = Store
        .AcceptRun(
            "s",
            "Retry",
            &serde_json::from_value(json!({"Input":"Retry","AttemptOf":Run.Id})).unwrap(),
        )
        .await
        .unwrap();
    let Journal = Store.Journal("s", &Retry.Id);
    Journal.Transition(RunState::Running, None).await.unwrap();
    let RetryOwner = Journal.InferenceAuthority().unwrap();
    let Next = Reserved(
        Store
            .ReserveResearch(&RetryOwner, &Request("Retry"))
            .await
            .unwrap(),
    );
    assert_eq!(Next.AccountId, Sent.AccountId);
    assert_eq!(Next.MaxDecodedBytes, 4096);
    assert_eq!(
        Store
            .ReserveResearch(&RetryOwner, &Request("over"))
            .await
            .unwrap_err()
            .Code,
        "Research.BudgetExhausted"
    );
    // The old dispatched request retains its hold; a lost response cannot refund it.
    assert_eq!(
        Store.ReleaseResearch(&Owner, &Sent).await.unwrap_err().Code,
        "Research.Uncertain"
    );
    Store.ReleaseResearch(&Owner, &Unsent).await.unwrap();
    // A delayed accepted response may still be stored under its original identity.
    Store
        .SettleResearch(&Owner, &Sent, 100, 1000, &json!({"late":true}))
        .await
        .unwrap();
    let More = Reserved(
        Store
            .ReserveResearch(&RetryOwner, &Request("after-confirmation"))
            .await
            .unwrap(),
    );
    assert_eq!(More.MaxDecodedBytes, 3096);
}

#[tokio::test]
async fn WorkflowAndOriginatingRunShareResearchBudgetWithAttemptFencing() {
    let (_Root, Store, Run, Parent) = Seed(1, 8192).await;
    let Context = SessionContext {
        WorktreeId: None,
        SessionId: "s".into(),
        RunId: Run.Id.clone(),
        WorkspaceId: "w".into(),
        Snapshot: Store.SessionSnapshot("s").await.unwrap(),
        Control: Arc::new(Control::default()),
        ModelTools: Default::default(),
        GatewaySelection: None,
        ModelControls: None,
    };
    let Call: ToolCall =
        serde_json::from_value(json!({"Id":"Job","Name":"StartJob","Arguments":{}})).unwrap();
    let Preview = ArmillaryServerPorts::JobPreview(serde_json::from_value(json!({"Kind":"Escapement","ExecutorDigest":"Fixture","SideEffect":"None","Input":{},"Prepared":{"WorkflowBudget":{"MaxTurns":4,"MaxOutputTokens":4096}},"TimeoutSeconds":300,"OutputLimitBytes":4096})).unwrap());
    let Journal = Store.Journal("s", &Run.Id);
    Journal
        .BeginPreparedCall(
            &Call,
            &SideEffect::Idempotent,
            Some(&Preview),
            &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Call.Name),
        )
        .await
        .unwrap();
    let ToolPreview::Job(Plan) = Preview else {
        panic!("job preview")
    };
    let mut Jobs = Store.Subscribe(ArmillaryStore::Topic::Jobs).await.unwrap();
    let (Job, _, _) = Store
        .AcceptRegisteredJob(
            &Context,
            &Call,
            &Plan,
            4,
            ArmillaryServerPorts::ExecutionClass::Workflow,
        )
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), Jobs.Changed())
        .await
        .unwrap();
    assert!(Store.StartJob("s", &Job.Summary.Id).await.unwrap());
    tokio::time::timeout(std::time::Duration::from_secs(3), Jobs.Changed())
        .await
        .unwrap();
    let Node: WorkflowNode = serde_json::from_value(json!({"Id":"Research","Kind":"ToolWithEffects","DependsOn":[],"Config":{},"Input":{},"MaxAttempts":2,"TimeoutSeconds":20})).unwrap();
    Store
        .BeginWorkflowStep("s", &Job.Summary.Id, "Research", &Node, &json!({}), false)
        .await
        .unwrap();
    let Owner = DispatchAuthority {
        Owner: GatewayCallOwner::Workflow(GatewayWorkflowOwner {
            Kind: "Workflow".into(),
            SessionId: "s".into(),
            JobId: Job.Summary.Id,
            StepId: "Research".into(),
        }),
        Fence: Some(GatewayExecutionFence {
            Kind: "Workflow".into(),
            Epoch: 1,
        }),
    };
    let Reservation = Reserved(
        Store
            .ReserveResearch(&Owner, &Request("Workflow"))
            .await
            .unwrap(),
    );
    assert_eq!(
        Store
            .ReserveResearch(&Parent, &Request("Parent"))
            .await
            .unwrap_err()
            .Code,
        "Research.BudgetExhausted"
    );
    let mut Stale = Owner.clone();
    Stale.Fence.as_mut().unwrap().Epoch = 2;
    assert_eq!(
        Store
            .DispatchResearch(&Stale, &Reservation)
            .await
            .unwrap_err()
            .Code,
        "Gateway.ExecutionFence"
    );
    Store.DispatchResearch(&Owner, &Reservation).await.unwrap();
}
