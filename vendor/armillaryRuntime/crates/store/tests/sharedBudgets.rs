use armillaryCore::{AgentJournal, Journal, ModelOutput, SamplingKind, textMessage};
use armillaryProtocol::*;
use armillaryStore::Store;
use serde_json::json;
use tokio_util::sync::CancellationToken;

fn snapshot(tokens: u64) -> SessionSnapshot {
    let mut snapshot: SessionSnapshot =
        serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
    snapshot.recipe.budget.maxOutputTokens = tokens;
    let policy = snapshot.recipe.agents.as_mut().unwrap();
    policy.maxAgents = 8;
    policy.maxActiveExecutions = 4;
    snapshot
        .agentDefinitions
        .as_mut()
        .unwrap()
        .get_mut("research")
        .unwrap()
        .definition
        .delegates = vec!["research".into()];
    snapshot
}
fn start(origin: serde_json::Value, tokens: u64) -> AgentStartRequest {
    serde_json::from_value(json!({"agent":"research","input":"work","origin":origin,
        "budget":{"maxTurns":8,"maxOutputTokens":tokens,"maxTokensPerTurn":tokens.min(100),"timeoutSeconds":300},
        "contextMode":"empty","mode":"background"})).unwrap()
}
fn output(tokens: u64) -> ModelOutput {
    ModelOutput {
        message: textMessage("assistant", "confirmed answer"),
        outputTokens: tokens,
    }
}
async fn seed(snapshot: &SessionSnapshot) -> (tempfile::TempDir, Store, RunView) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    store
        .createSession(
            "s",
            "w",
            snapshot,
            &armillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let (run, _) = store
        .acceptRun(
            "s",
            "root",
            &serde_json::from_value(json!({"input":"root"})).unwrap(),
        )
        .await
        .unwrap();
    store
        .journal("s", &run.id)
        .transition(RunState::Running, None)
        .await
        .unwrap();
    (dir, store, run)
}

#[tokio::test]
async fn concurrentParentSamplingAndDelegationCannotSpendTheSameBalance() {
    let (_dir, store, run) = seed(&snapshot(100)).await;
    let journal = store.journal("s", &run.id);
    let request = start(json!({"kind":"run","runId":run.id}), 60);
    let (sampling, child) = tokio::join!(
        journal.reserveSampling(SamplingKind::Main, 80),
        store.acceptAgent("s", "child", &request)
    );
    assert_eq!(
        usize::from(sampling.is_ok()) + usize::from(child.is_ok()),
        1
    );
    if let Ok(reservation) = sampling {
        assert_eq!(journal.budgetState().await.unwrap().remainingTokens(), 20);
        journal
            .commitSampling(&reservation, &output(10))
            .await
            .unwrap();
        assert!(store.agents("s").await.unwrap().items.is_empty());
    } else {
        let acceptance = child.unwrap();
        assert_eq!(journal.budgetState().await.unwrap().remainingTokens(), 40);
        store
            .claimAgentExecution("s", &acceptance.agentId, &acceptance.executionId)
            .await
            .unwrap();
        let journal = store
            .agentJournal(
                "s",
                &acceptance.agentId,
                &acceptance.executionId,
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let reservation = journal.reserveModel(50).await.unwrap();
        journal
            .commitModel(&reservation, &output(10))
            .await
            .unwrap();
        journal
            .finishExecution(AgentExecutionState::Completed, None)
            .await
            .unwrap();
    }
    assert_eq!(journal.budgetState().await.unwrap().chargedTokens(), 10);
    assert_eq!(journal.budgetState().await.unwrap().remainingTokens(), 90);
}

#[tokio::test]
async fn nestedRefundsWaitForBackgroundChildrenAndKeepUnknownCostsOnce() {
    let (_dir, store, run) = seed(&snapshot(500)).await;
    let root = store.journal("s", &run.id);
    let acceptance = store
        .acceptAgent(
            "s",
            "parent",
            &start(json!({"kind":"run","runId":run.id}), 300),
        )
        .await
        .unwrap();
    store
        .claimAgentExecution("s", &acceptance.agentId, &acceptance.executionId)
        .await
        .unwrap();
    let parent = store
        .agentJournal(
            "s",
            &acceptance.agentId,
            &acceptance.executionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let grandchildAcceptance = store
        .acceptAgent(
            "s",
            "grandchild",
            &start(
                json!({"kind":"execution","executionId":acceptance.executionId}),
                100,
            ),
        )
        .await
        .unwrap();
    store
        .claimAgentExecution(
            "s",
            &grandchildAcceptance.agentId,
            &grandchildAcceptance.executionId,
        )
        .await
        .unwrap();
    let child = store
        .agentJournal(
            "s",
            &grandchildAcceptance.agentId,
            &grandchildAcceptance.executionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let unknown = child.reserveModel(50).await.unwrap();
    let reservation = parent.reserveModel(60).await.unwrap();
    parent.commitModel(&reservation, &output(20)).await.unwrap();
    parent
        .finishExecution(AgentExecutionState::Completed, None)
        .await
        .unwrap();
    // Normal completion does not steal a live child's allowance.
    assert_eq!(root.budgetState().await.unwrap().delegatedTokens, 300);
    assert_eq!(
        parent
            .finishExecution(AgentExecutionState::Completed, None)
            .await
            .unwrap()
            .usage
            .delegatedTokens,
        100
    );
    let reservation = root.reserveSampling(SamplingKind::Main, 150).await.unwrap();
    root.commitSampling(&reservation, &output(30))
        .await
        .unwrap();
    let sibling = store
        .acceptAgent(
            "s",
            "sibling",
            &start(json!({"kind":"run","runId":run.id}), 60),
        )
        .await
        .unwrap();
    store
        .claimAgentExecution("s", &sibling.agentId, &sibling.executionId)
        .await
        .unwrap();
    let sessionJournal = store
        .agentJournal(
            "s",
            &sibling.agentId,
            &sibling.executionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let reservation = sessionJournal.reserveModel(20).await.unwrap();
    sessionJournal
        .commitModel(&reservation, &output(5))
        .await
        .unwrap();
    sessionJournal
        .finishExecution(AgentExecutionState::Completed, None)
        .await
        .unwrap();
    assert_eq!(root.budgetState().await.unwrap().remainingTokens(), 165);
    let done = child
        .finishExecution(AgentExecutionState::Cancelled, None)
        .await
        .unwrap();
    assert_eq!(done.usage.reservedTokens, 50);
    child
        .finishExecution(AgentExecutionState::Cancelled, None)
        .await
        .unwrap();
    assert_eq!(
        child
            .commitModel(&unknown, &output(1))
            .await
            .unwrap_err()
            .code,
        "agent.staleExecution"
    );
    let budget = root.budgetState().await.unwrap();
    assert_eq!(
        (
            budget.ownTokens,
            budget.delegatedTokens,
            budget.remainingTokens()
        ),
        (30, 75, 395)
    );
    let parent = store
        .agentExecution("s", &acceptance.agentId, &acceptance.executionId)
        .await
        .unwrap();
    assert_eq!(
        (parent.usage.ownTokens, parent.usage.delegatedTokens),
        (20, 50)
    );
    assert!(done.deadlineAt <= parent.deadlineAt);
    // Original main task completion permits a background child to finish later.
    root.transition(RunState::Completed, None).await.unwrap();
    assert_eq!(root.budgetState().await.unwrap().remainingTokens(), 395);
}

#[tokio::test]
async fn retryAndReopenKeepUnknownSamplesTurnsAndTheOriginalDeadline() {
    let mut snapshot = snapshot(100);
    snapshot.recipe.budget.maxTurns = 2;
    snapshot.recipe.budget.timeoutSeconds = 2;
    let (dir, store, run) = seed(&snapshot).await;
    let journal = store.journal("s", &run.id);
    journal
        .reserveSampling(SamplingKind::Main, 60)
        .await
        .unwrap();
    let deadline = journal.budgetState().await.unwrap().deadlineAt;
    journal
        .transition(RunState::Interrupted, None)
        .await
        .unwrap();
    store.close().await;
    let store = Store::open(dir.path()).await.unwrap();
    store.recover().await.unwrap();
    let request = serde_json::from_value(json!({"input":"retry","attemptOf":run.id})).unwrap();
    let (retry, _) = store.acceptRun("s", "retry", &request).await.unwrap();
    let journal = store.journal("s", &retry.id);
    journal.transition(RunState::Running, None).await.unwrap();
    let budget = journal.budgetState().await.unwrap();
    assert_eq!(budget.deadlineAt, deadline);
    assert_eq!(
        (
            budget.turns,
            budget.reservedTokens,
            budget.remainingTokens()
        ),
        (1, 60, 40)
    );
    let reservation = journal
        .reserveSampling(SamplingKind::Main, 40)
        .await
        .unwrap();
    let receipt = output(10);
    journal
        .commitSampling(&reservation, &receipt)
        .await
        .unwrap();
    journal
        .commitSampling(&reservation, &receipt)
        .await
        .unwrap();
    assert_eq!(
        journal
            .commitSampling(&reservation, &output(11))
            .await
            .unwrap_err()
            .code,
        "budget.receiptConflict"
    );
    assert_eq!(journal.budgetState().await.unwrap().remainingTokens(), 30);
    assert_eq!(
        journal
            .reserveSampling(SamplingKind::Main, 1)
            .await
            .unwrap_err()
            .code,
        "budget.turns"
    );
    assert_eq!(
        journal
            .messages()
            .await
            .unwrap()
            .iter()
            .filter(|message| message.role == "assistant")
            .count(),
        1
    );
    tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
    assert_eq!(
        journal
            .reserveSampling(SamplingKind::Summary, 1)
            .await
            .unwrap_err()
            .code,
        "compaction.disabled"
    );
    assert_eq!(
        journal
            .reserveSampling(SamplingKind::Main, 1)
            .await
            .unwrap_err()
            .code,
        "budget.timeout"
    );
    journal.transition(RunState::Failed, None).await.unwrap();
    let request =
        serde_json::from_value(json!({"input":"expired retry","attemptOf":retry.id})).unwrap();
    assert_eq!(
        store
            .acceptRun("s", "expired", &request)
            .await
            .unwrap_err()
            .code,
        "budget.timeout"
    );
    assert!(
        store
            .lookupRun("s", "expired", &request)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn partialSummaryUsageAndUnknownChunkShareTheMainAccountAcrossRetry() {
    let mut snapshot = snapshot(100);
    snapshot.recipe.compaction =
        Some(serde_json::from_value(json!({"keepRecentRounds":1,"maxSummaryTokens":100})).unwrap());
    let (_dir, store, run) = seed(&snapshot).await;
    let journal = store.journal("s", &run.id);
    let reservation = journal
        .reserveSampling(SamplingKind::Summary, 50)
        .await
        .unwrap();
    journal
        .commitSampling(&reservation, &output(12))
        .await
        .unwrap();
    journal
        .reserveSampling(SamplingKind::Summary, 60)
        .await
        .unwrap();
    assert!(
        journal
            .messages()
            .await
            .unwrap()
            .iter()
            .all(|message| message.role != "assistant")
    );
    journal
        .transition(RunState::Interrupted, None)
        .await
        .unwrap();
    let (retry, _) = store
        .acceptRun(
            "s",
            "retry",
            &serde_json::from_value(json!({"input":"continue","attemptOf":run.id})).unwrap(),
        )
        .await
        .unwrap();
    let journal = store.journal("s", &retry.id);
    journal.transition(RunState::Running, None).await.unwrap();
    assert_eq!(
        journal
            .reserveSampling(SamplingKind::Main, 29)
            .await
            .unwrap_err()
            .code,
        "budget.output"
    );
    let reservation = journal
        .reserveSampling(SamplingKind::Main, 20)
        .await
        .unwrap();
    journal
        .commitSampling(&reservation, &output(8))
        .await
        .unwrap();
    let budget = journal.budgetState().await.unwrap();
    assert_eq!(
        (
            budget.ownTokens,
            budget.reservedTokens,
            budget.turns,
            budget.remainingTokens()
        ),
        (20, 60, 1, 20)
    );
    // Samples cannot be attached to another Run, even in the same Session.
    assert_eq!(
        store
            .journal("s", &run.id)
            .commitSampling(&reservation, &output(8))
            .await
            .unwrap_err()
            .code,
        "budget.owner"
    );
}

struct HangingModel;
#[async_trait::async_trait]
impl armillaryCore::LanguageModel for HangingModel {
    async fn generate(
        &self,
        _: &armillaryCore::SessionContext,
        _: &[Message],
        _: &[armillaryCore::ToolSpec],
        _: u64,
        _: &dyn armillaryCore::EventSink,
    ) -> armillaryCore::Result<ModelOutput> {
        std::future::pending().await
    }
}
struct NoTools;
#[async_trait::async_trait]
impl armillaryCore::ToolHost for NoTools {
    fn describe(&self) -> Vec<armillaryCore::ToolSpec> {
        vec![]
    }
    fn validate(&self, _: &ToolCall) -> armillaryCore::Result<armillaryCore::ToolSpec> {
        unreachable!()
    }
    async fn invoke(
        &self,
        _: &armillaryCore::SessionContext,
        _: &ToolCall,
        _: &dyn armillaryCore::EventSink,
    ) -> armillaryCore::Result<ToolResult> {
        unreachable!()
    }
}
#[tokio::test]
async fn agentInferenceObeysItsPersistedDeadlineInsideTheSharedLoop() {
    let (_dir, store, run) = seed(&snapshot(100)).await;
    let mut request = start(json!({"kind":"run","runId":run.id}), 80);
    request.budget.timeoutSeconds = 1;
    let acceptance = store.acceptAgent("s", "child", &request).await.unwrap();
    store
        .claimAgentExecution("s", &acceptance.agentId, &acceptance.executionId)
        .await
        .unwrap();
    let journal = store
        .agentJournal(
            "s",
            &acceptance.agentId,
            &acceptance.executionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    // A caller's much longer context budget must not extend the persisted deadline.
    let context = armillaryCore::SessionContext {
        worktreeId: None,
        modelTools: Default::default(),
        gatewaySelection: None,
        modelControls: None,
        sessionId: "s".into(),
        runId: acceptance.executionId.clone(),
        workspaceId: "w".into(),
        snapshot: snapshot(80),
        control: std::sync::Arc::new(armillaryCore::Control::default()),
    };
    let runtime = armillaryCore::Runtime {
        model: std::sync::Arc::new(HangingModel),
        tools: std::sync::Arc::new(NoTools),
        hooks: std::sync::Arc::new(armillaryCore::hooks::NoHooks),
    };
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        runtime.runAgent(&context, journal.as_ref(), 20),
    )
    .await
    .unwrap();
    assert_eq!(result.unwrap_err().code, "budget.timeout");
    journal
        .finishExecution(AgentExecutionState::Failed, None)
        .await
        .unwrap();
    let budget = store.journal("s", &run.id).budgetState().await.unwrap();
    assert_eq!((budget.delegatedTokens, budget.remainingTokens()), (20, 80));
}

#[tokio::test]
async fn budgetCrashChild() {
    let Ok(path) = std::env::var("ARMILLARY_BUDGET_CRASH_PATH") else {
        return;
    };
    let store = Store::open(std::path::Path::new(&path)).await.unwrap();
    store
        .createSession(
            "s",
            "w",
            &snapshot(100),
            &armillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let (run, _) = store
        .acceptRun(
            "s",
            "root",
            &serde_json::from_value(json!({"input":"root"})).unwrap(),
        )
        .await
        .unwrap();
    let journal = store.journal("s", &run.id);
    journal.transition(RunState::Running, None).await.unwrap();
    let reservation = journal
        .reserveSampling(SamplingKind::Main, 80)
        .await
        .unwrap();
    if std::env::var("ARMILLARY_BUDGET_CRASH_MODE").unwrap() == "confirmed" {
        journal
            .commitSampling(&reservation, &output(12))
            .await
            .unwrap();
        std::process::exit(86);
    }
    std::process::exit(85);
}
#[tokio::test]
async fn actualExitAfterReservationOrConfirmationPreservesTheRetryAccount() {
    for (mode, code, spent) in [("unknown", 85, 80), ("confirmed", 86, 12)] {
        let dir = tempfile::tempdir().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("budgetCrashChild")
            .arg("--nocapture")
            .env("ARMILLARY_BUDGET_CRASH_PATH", dir.path())
            .env("ARMILLARY_BUDGET_CRASH_MODE", mode)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(code));
        let store = Store::open(dir.path()).await.unwrap();
        let runs = store.recover().await.unwrap();
        let prior = &runs[0];
        let original = store.journal("s", &prior.id).budgetState().await.unwrap();
        let request =
            serde_json::from_value(json!({"input":"retry","attemptOf":prior.id})).unwrap();
        let (next, _) = store.acceptRun("s", "retry", &request).await.unwrap();
        let journal = store.journal("s", &next.id);
        let current = journal.budgetState().await.unwrap();
        assert_eq!(current.deadlineAt, original.deadlineAt);
        assert_eq!(current.chargedTokens(), spent);
        assert_eq!(current.remainingTokens(), 100 - spent);
        assert_eq!(current.turns, 1);
        assert_eq!(
            journal
                .messages()
                .await
                .unwrap()
                .iter()
                .filter(|message| message.role == "assistant")
                .count(),
            usize::from(mode == "confirmed")
        );
    }
}
