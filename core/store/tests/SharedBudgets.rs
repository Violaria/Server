use ArmillaryProtocol::*;
use ArmillaryServerPorts::{
    AgentJournal, ModelOutput, RunJournal, SamplingJournal, SamplingKind, TextMessage,
    TranscriptJournal,
};
use ArmillaryStore::Store;
use serde_json::json;
use tokio_util::sync::CancellationToken;

fn Snapshot(Tokens: u64) -> SessionSnapshot {
    let mut Snapshot: SessionSnapshot =
        serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
    Snapshot.Recipe.Budget.MaxOutputTokens = Tokens;
    let Policy = Snapshot.Recipe.Agents.as_mut().unwrap();
    Policy.MaxAgents = 8;
    Policy.MaxActiveExecutions = 4;
    Snapshot
        .AgentDefinitions
        .as_mut()
        .unwrap()
        .get_mut("research")
        .unwrap()
        .Definition
        .Delegates = vec!["research".into()];
    Snapshot
}
fn Start(Origin: serde_json::Value, Tokens: u64) -> AgentStartRequest {
    serde_json::from_value(json!({"Agent":"research","Input":"work","Origin":Origin,
        "Budget":{"MaxTurns":8,"MaxOutputTokens":Tokens,"MaxTokensPerTurn":Tokens.min(100),"TimeoutSeconds":300},
        "ContextMode":"Empty","Mode":"Background"})).unwrap()
}
fn Output(Tokens: u64) -> ModelOutput {
    ModelOutput {
        Message: TextMessage("Assistant", "confirmed answer"),
        OutputTokens: Tokens,
    }
}
async fn Seed(Snapshot: &SessionSnapshot) -> (tempfile::TempDir, Store, RunView) {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    Store
        .CreateSession(
            "s",
            "w",
            Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let (Run, _) = Store
        .AcceptRun(
            "s",
            "root",
            &serde_json::from_value(json!({"Input":"root"})).unwrap(),
        )
        .await
        .unwrap();
    Store
        .Journal("s", &Run.Id)
        .Transition(RunState::Running, None)
        .await
        .unwrap();
    (Dir, Store, Run)
}

#[tokio::test]
async fn ConcurrentParentSamplingAndDelegationCannotSpendTheSameBalance() {
    let (_Dir, Store, Run) = Seed(&Snapshot(100)).await;
    let Journal = Store.Journal("s", &Run.Id);
    let Request = Start(json!({"Kind":"Run","RunId":Run.Id}), 60);
    let (Sampling, Child) = tokio::join!(
        Journal.ReserveSampling(SamplingKind::Main, 80),
        Store.AcceptAgent("s", "Child", &Request)
    );
    assert_eq!(
        usize::from(Sampling.is_ok()) + usize::from(Child.is_ok()),
        1
    );
    if let Ok(Reservation) = Sampling {
        assert_eq!(Journal.BudgetState().await.unwrap().RemainingTokens(), 20);
        Journal
            .CommitSampling(&Reservation, &Output(10))
            .await
            .unwrap();
        assert!(Store.Agents("s").await.unwrap().Items.is_empty());
    } else {
        let Acceptance = Child.unwrap();
        assert_eq!(Journal.BudgetState().await.unwrap().RemainingTokens(), 40);
        Store
            .ClaimAgentExecution("s", &Acceptance.AgentId, &Acceptance.ExecutionId)
            .await
            .unwrap();
        let Journal = Store
            .AgentJournal(
                "s",
                &Acceptance.AgentId,
                &Acceptance.ExecutionId,
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let Reservation = Journal.ReserveModel(50).await.unwrap();
        Journal
            .CommitModel(&Reservation, &Output(10))
            .await
            .unwrap();
        Journal
            .FinishExecution(AgentExecutionState::Completed, None)
            .await
            .unwrap();
    }
    assert_eq!(Journal.BudgetState().await.unwrap().ChargedTokens(), 10);
    assert_eq!(Journal.BudgetState().await.unwrap().RemainingTokens(), 90);
}

#[tokio::test]
async fn NestedRefundsWaitForBackgroundChildrenAndKeepUnknownCostsOnce() {
    let (_Dir, Store, Run) = Seed(&Snapshot(500)).await;
    let Root = Store.Journal("s", &Run.Id);
    let Acceptance = Store
        .AcceptAgent(
            "s",
            "Parent",
            &Start(json!({"Kind":"Run","RunId":Run.Id}), 300),
        )
        .await
        .unwrap();
    Store
        .ClaimAgentExecution("s", &Acceptance.AgentId, &Acceptance.ExecutionId)
        .await
        .unwrap();
    let Parent = Store
        .AgentJournal(
            "s",
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let GrandchildAcceptance = Store
        .AcceptAgent(
            "s",
            "grandchild",
            &Start(
                json!({"Kind":"Execution","ExecutionId":Acceptance.ExecutionId}),
                100,
            ),
        )
        .await
        .unwrap();
    Store
        .ClaimAgentExecution(
            "s",
            &GrandchildAcceptance.AgentId,
            &GrandchildAcceptance.ExecutionId,
        )
        .await
        .unwrap();
    let Child = Store
        .AgentJournal(
            "s",
            &GrandchildAcceptance.AgentId,
            &GrandchildAcceptance.ExecutionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let Unknown = Child.ReserveModel(50).await.unwrap();
    let Reservation = Parent.ReserveModel(60).await.unwrap();
    Parent.CommitModel(&Reservation, &Output(20)).await.unwrap();
    Parent
        .FinishExecution(AgentExecutionState::Completed, None)
        .await
        .unwrap();
    // Normal completion does not steal a live child's allowance.
    assert_eq!(Root.BudgetState().await.unwrap().DelegatedTokens, 300);
    assert_eq!(
        Parent
            .FinishExecution(AgentExecutionState::Completed, None)
            .await
            .unwrap()
            .Usage
            .DelegatedTokens,
        100
    );
    let Reservation = Root.ReserveSampling(SamplingKind::Main, 150).await.unwrap();
    Root.CommitSampling(&Reservation, &Output(30))
        .await
        .unwrap();
    let Sibling = Store
        .AcceptAgent(
            "s",
            "sibling",
            &Start(json!({"Kind":"Run","RunId":Run.Id}), 60),
        )
        .await
        .unwrap();
    Store
        .ClaimAgentExecution("s", &Sibling.AgentId, &Sibling.ExecutionId)
        .await
        .unwrap();
    let SessionJournal = Store
        .AgentJournal(
            "s",
            &Sibling.AgentId,
            &Sibling.ExecutionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let Reservation = SessionJournal.ReserveModel(20).await.unwrap();
    SessionJournal
        .CommitModel(&Reservation, &Output(5))
        .await
        .unwrap();
    SessionJournal
        .FinishExecution(AgentExecutionState::Completed, None)
        .await
        .unwrap();
    assert_eq!(Root.BudgetState().await.unwrap().RemainingTokens(), 165);
    let Done = Child
        .FinishExecution(AgentExecutionState::Cancelled, None)
        .await
        .unwrap();
    assert_eq!(Done.Usage.ReservedTokens, 50);
    Child
        .FinishExecution(AgentExecutionState::Cancelled, None)
        .await
        .unwrap();
    assert_eq!(
        Child
            .CommitModel(&Unknown, &Output(1))
            .await
            .unwrap_err()
            .Code,
        "Agent.StaleExecution"
    );
    let Budget = Root.BudgetState().await.unwrap();
    assert_eq!(
        (
            Budget.OwnTokens,
            Budget.DelegatedTokens,
            Budget.RemainingTokens()
        ),
        (30, 75, 395)
    );
    let Parent = Store
        .AgentExecution("s", &Acceptance.AgentId, &Acceptance.ExecutionId)
        .await
        .unwrap();
    assert_eq!(
        (Parent.Usage.OwnTokens, Parent.Usage.DelegatedTokens),
        (20, 50)
    );
    assert!(Done.DeadlineAt <= Parent.DeadlineAt);
    // Original main task completion permits a background child to finish later.
    Root.Transition(RunState::Completed, None).await.unwrap();
    assert_eq!(Root.BudgetState().await.unwrap().RemainingTokens(), 395);
}

#[tokio::test]
async fn RetryAndReopenKeepUnknownSamplesTurnsAndTheOriginalDeadline() {
    let mut Snapshot = Snapshot(100);
    Snapshot.Recipe.Budget.MaxTurns = 2;
    Snapshot.Recipe.Budget.TimeoutSeconds = 2;
    let (Dir, Store, Run) = Seed(&Snapshot).await;
    let Journal = Store.Journal("s", &Run.Id);
    Journal
        .ReserveSampling(SamplingKind::Main, 60)
        .await
        .unwrap();
    let Deadline = Journal.BudgetState().await.unwrap().DeadlineAt;
    Journal
        .Transition(RunState::Interrupted, None)
        .await
        .unwrap();
    Store.Close().await;
    let Store = Store::Open(Dir.path()).await.unwrap();
    Store.Recover().await.unwrap();
    let Request = serde_json::from_value(json!({"Input":"Retry","AttemptOf":Run.Id})).unwrap();
    let (Retry, _) = Store.AcceptRun("s", "Retry", &Request).await.unwrap();
    let Journal = Store.Journal("s", &Retry.Id);
    Journal.Transition(RunState::Running, None).await.unwrap();
    let Budget = Journal.BudgetState().await.unwrap();
    assert_eq!(Budget.DeadlineAt, Deadline);
    assert_eq!(
        (
            Budget.Turns,
            Budget.ReservedTokens,
            Budget.RemainingTokens()
        ),
        (1, 60, 40)
    );
    let Reservation = Journal
        .ReserveSampling(SamplingKind::Main, 40)
        .await
        .unwrap();
    let Receipt = Output(10);
    Journal
        .CommitSampling(&Reservation, &Receipt)
        .await
        .unwrap();
    Journal
        .CommitSampling(&Reservation, &Receipt)
        .await
        .unwrap();
    assert_eq!(
        Journal
            .CommitSampling(&Reservation, &Output(11))
            .await
            .unwrap_err()
            .Code,
        "Budget.ReceiptConflict"
    );
    assert_eq!(Journal.BudgetState().await.unwrap().RemainingTokens(), 30);
    assert_eq!(
        Journal
            .ReserveSampling(SamplingKind::Main, 1)
            .await
            .unwrap_err()
            .Code,
        "Budget.Turns"
    );
    assert_eq!(
        Journal
            .Messages()
            .await
            .unwrap()
            .iter()
            .filter(|Message| Message.Role == "Assistant")
            .count(),
        1
    );
    tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
    assert_eq!(
        Journal
            .ReserveSampling(SamplingKind::Summary, 1)
            .await
            .unwrap_err()
            .Code,
        "Compaction.Disabled"
    );
    assert_eq!(
        Journal
            .ReserveSampling(SamplingKind::Main, 1)
            .await
            .unwrap_err()
            .Code,
        "Budget.Timeout"
    );
    Journal.Transition(RunState::Failed, None).await.unwrap();
    let Request =
        serde_json::from_value(json!({"Input":"expired retry","AttemptOf":Retry.Id})).unwrap();
    assert_eq!(
        Store
            .AcceptRun("s", "Expired", &Request)
            .await
            .unwrap_err()
            .Code,
        "Budget.Timeout"
    );
    assert!(
        Store
            .LookupRun("s", "Expired", &Request)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn PartialSummaryUsageAndUnknownChunkShareTheMainAccountAcrossRetry() {
    let mut Snapshot = Snapshot(100);
    Snapshot.Recipe.Compaction =
        Some(serde_json::from_value(json!({"KeepRecentRounds":1,"MaxSummaryTokens":100})).unwrap());
    let (_Dir, Store, Run) = Seed(&Snapshot).await;
    let Journal = Store.Journal("s", &Run.Id);
    let Reservation = Journal
        .ReserveSampling(SamplingKind::Summary, 50)
        .await
        .unwrap();
    Journal
        .CommitSampling(&Reservation, &Output(12))
        .await
        .unwrap();
    Journal
        .ReserveSampling(SamplingKind::Summary, 60)
        .await
        .unwrap();
    assert!(
        Journal
            .Messages()
            .await
            .unwrap()
            .iter()
            .all(|Message| Message.Role != "Assistant")
    );
    Journal
        .Transition(RunState::Interrupted, None)
        .await
        .unwrap();
    let (Retry, _) = Store
        .AcceptRun(
            "s",
            "Retry",
            &serde_json::from_value(json!({"Input":"Continue","AttemptOf":Run.Id})).unwrap(),
        )
        .await
        .unwrap();
    let Journal = Store.Journal("s", &Retry.Id);
    Journal.Transition(RunState::Running, None).await.unwrap();
    assert_eq!(
        Journal
            .ReserveSampling(SamplingKind::Main, 29)
            .await
            .unwrap_err()
            .Code,
        "Budget.Output"
    );
    let Reservation = Journal
        .ReserveSampling(SamplingKind::Main, 20)
        .await
        .unwrap();
    Journal
        .CommitSampling(&Reservation, &Output(8))
        .await
        .unwrap();
    let Budget = Journal.BudgetState().await.unwrap();
    assert_eq!(
        (
            Budget.OwnTokens,
            Budget.ReservedTokens,
            Budget.Turns,
            Budget.RemainingTokens()
        ),
        (20, 60, 1, 20)
    );
    // Samples cannot be attached to another Run, even in the same Session.
    assert_eq!(
        Store
            .Journal("s", &Run.Id)
            .CommitSampling(&Reservation, &Output(8))
            .await
            .unwrap_err()
            .Code,
        "Budget.Owner"
    );
}

struct HangingModel;
#[async_trait::async_trait]
impl ArmillaryServerPorts::LanguageModel for HangingModel {
    async fn Generate(
        &self,
        _: &ArmillaryServerPorts::SessionContext,
        _: &[Message],
        _: &[ArmillaryServerPorts::ToolSpec],
        _: u64,
        _: &dyn ArmillaryServerPorts::EventSink,
    ) -> ArmillaryServerPorts::Result<ModelOutput> {
        std::future::pending().await
    }
}
struct NoTools;
#[async_trait::async_trait]
impl ArmillaryServerPorts::ToolHost for NoTools {
    fn Describe(&self) -> Vec<ArmillaryServerPorts::ToolSpec> {
        vec![]
    }
    fn Validate(
        &self,
        _: &ToolCall,
    ) -> ArmillaryServerPorts::Result<ArmillaryServerPorts::ToolSpec> {
        unreachable!()
    }
    async fn Invoke(
        &self,
        _: &ArmillaryServerPorts::SessionContext,
        _: &ToolCall,
        _: &dyn ArmillaryServerPorts::EventSink,
    ) -> ArmillaryServerPorts::Result<ToolResult> {
        unreachable!()
    }
}
#[tokio::test]
async fn AgentInferenceObeysItsPersistedDeadlineInsideTheSharedLoop() {
    let (_Dir, Store, Run) = Seed(&Snapshot(100)).await;
    let mut Request = Start(json!({"Kind":"Run","RunId":Run.Id}), 80);
    Request.Budget.TimeoutSeconds = 1;
    let Acceptance = Store.AcceptAgent("s", "Child", &Request).await.unwrap();
    Store
        .ClaimAgentExecution("s", &Acceptance.AgentId, &Acceptance.ExecutionId)
        .await
        .unwrap();
    let Journal = Store
        .AgentJournal(
            "s",
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    // A caller's much longer context budget must not extend the persisted deadline.
    let Context = ArmillaryServerPorts::SessionContext {
        WorktreeId: None,
        ModelTools: Default::default(),
        GatewaySelection: None,
        ModelControls: None,
        SessionId: "s".into(),
        RunId: Acceptance.ExecutionId.clone(),
        WorkspaceId: "w".into(),
        Snapshot: Snapshot(80),
        Control: std::sync::Arc::new(ArmillaryServerPorts::Control::default()),
    };
    let Runtime = ArmillaryServerPorts::Runtime {
        Model: std::sync::Arc::new(HangingModel),
        Tools: std::sync::Arc::new(NoTools),
        Hooks: std::sync::Arc::new(ArmillaryServerPorts::Hooks::NoHooks),
    };
    let Result = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        ArmillaryServerOrchestration::Execution(&Runtime).RunAgent(&Context, Journal.as_ref(), 20),
    )
    .await
    .unwrap();
    assert_eq!(Result.unwrap_err().Code, "Budget.Timeout");
    Journal
        .FinishExecution(AgentExecutionState::Failed, None)
        .await
        .unwrap();
    let Budget = Store.Journal("s", &Run.Id).BudgetState().await.unwrap();
    assert_eq!((Budget.DelegatedTokens, Budget.RemainingTokens()), (20, 80));
}

#[tokio::test]
async fn BudgetCrashChild() {
    let Ok(Path) = std::env::var("ARMILLARY_BUDGET_CRASH_PATH") else {
        return;
    };
    let Store = Store::Open(std::path::Path::new(&Path)).await.unwrap();
    Store
        .CreateSession(
            "s",
            "w",
            &Snapshot(100),
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let (Run, _) = Store
        .AcceptRun(
            "s",
            "root",
            &serde_json::from_value(json!({"Input":"root"})).unwrap(),
        )
        .await
        .unwrap();
    let Journal = Store.Journal("s", &Run.Id);
    Journal.Transition(RunState::Running, None).await.unwrap();
    let Reservation = Journal
        .ReserveSampling(SamplingKind::Main, 80)
        .await
        .unwrap();
    if std::env::var("ARMILLARY_BUDGET_CRASH_MODE").unwrap() == "Confirmed" {
        Journal
            .CommitSampling(&Reservation, &Output(12))
            .await
            .unwrap();
        std::process::exit(86);
    }
    std::process::exit(85);
}
#[tokio::test]
async fn ActualExitAfterReservationOrConfirmationPreservesTheRetryAccount() {
    for (Mode, Code, Spent) in [("Unknown", 85, 80), ("Confirmed", 86, 12)] {
        let Dir = tempfile::tempdir().unwrap();
        let Status = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("BudgetCrashChild")
            .arg("--nocapture")
            .env("ARMILLARY_BUDGET_CRASH_PATH", Dir.path())
            .env("ARMILLARY_BUDGET_CRASH_MODE", Mode)
            .status()
            .unwrap();
        assert_eq!(Status.code(), Some(Code));
        let Store = Store::Open(Dir.path()).await.unwrap();
        let Runs = Store.Recover().await.unwrap();
        let Prior = &Runs[0];
        let Original = Store.Journal("s", &Prior.Id).BudgetState().await.unwrap();
        let Request =
            serde_json::from_value(json!({"Input":"Retry","AttemptOf":Prior.Id})).unwrap();
        let (Next, _) = Store.AcceptRun("s", "Retry", &Request).await.unwrap();
        let Journal = Store.Journal("s", &Next.Id);
        let Current = Journal.BudgetState().await.unwrap();
        assert_eq!(Current.DeadlineAt, Original.DeadlineAt);
        assert_eq!(Current.ChargedTokens(), Spent);
        assert_eq!(Current.RemainingTokens(), 100 - Spent);
        assert_eq!(Current.Turns, 1);
        assert_eq!(
            Journal
                .Messages()
                .await
                .unwrap()
                .iter()
                .filter(|Message| Message.Role == "Assistant")
                .count(),
            usize::from(Mode == "Confirmed")
        );
    }
}
