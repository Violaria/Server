use armillaryProtocol::*;
use armillaryStore::Store;
use serde_json::json;

fn snapshot() -> SessionSnapshot {
    serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap()
}
fn origin() -> AgentOrigin {
    serde_json::from_value(json!({"kind":"host"})).unwrap()
}
fn request(name: &str) -> AgentStartRequest {
    serde_json::from_value(json!({"agent":"research","input":"Read the fixture","origin":{"kind":"host"},"budget":{"maxTurns":8,"maxOutputTokens":8192,"timeoutSeconds":300,"maxTokensPerTurn":2048},"contextMode":"empty","mode":"background","name":name})).unwrap()
}
async fn seeded() -> (tempfile::TempDir, Store) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    store
        .createSession(
            "s",
            "w",
            &snapshot(),
            &armillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    store
        .createSession(
            "other",
            "w",
            &snapshot(),
            &armillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    (dir, store)
}

#[tokio::test]
async fn concurrentAcceptanceKeysNamesAndForeignReads() {
    let (_dir, store) = seeded().await;
    let request = request("reader");
    let (first, second) = tokio::join!(
        store.acceptAgent("s", "start", &request),
        store.acceptAgent("s", "start", &request)
    );
    let accepted = first.unwrap();
    assert_eq!(accepted, second.unwrap());
    assert_eq!(store.agents("s").await.unwrap().items.len(), 1);
    let mut different = request.clone();
    different.input = "another request".into();
    assert_eq!(
        store
            .acceptAgent("s", "start", &different)
            .await
            .unwrap_err()
            .code,
        "agent.idempotencyConflict"
    );
    assert_eq!(
        store
            .acceptAgent("s", "other-key", &request)
            .await
            .unwrap_err()
            .code,
        "agent.nameConflict"
    );
    assert!(store.agent("other", &accepted.agentId).await.is_err());
    assert!(
        store
            .agentExecution("other", &accepted.agentId, &accepted.executionId)
            .await
            .is_err()
    );
    assert!(
        store
            .agentTranscript("other", &accepted.agentId, &accepted.executionId, 0)
            .await
            .is_err()
    );
    assert!(
        store
            .agentExecutions("s", &accepted.agentId, u64::MAX)
            .await
            .is_err()
    );
    store
        .setSessionState("s", SessionState::Closing)
        .await
        .unwrap();
    store
        .setSessionState("s", SessionState::Closed)
        .await
        .unwrap();
    assert_eq!(
        store.acceptAgent("s", "start", &request).await.unwrap(),
        accepted
    );
    assert!(store.acceptAgent("s", "new", &different).await.is_err());
    assert_eq!(
        store.acceptedAgent("s", "start").await.unwrap(),
        Some(accepted)
    );
}

#[tokio::test]
async fn inboxIsIdempotentAndConsumptionIsADurableAtomicProjection() {
    let (dir, store) = seeded().await;
    let accepted = store
        .acceptAgent("s", "start", &request("reader"))
        .await
        .unwrap();
    let message = AgentMessageRequest {
        input: "Remember this next step".into(),
    };
    let firstReceipt = store
        .sendAgentMessage("s", &accepted.agentId, "message", &origin(), &message)
        .await
        .unwrap();
    let secondReceipt = store
        .sendAgentMessage("s", &accepted.agentId, "message", &origin(), &message)
        .await
        .unwrap();
    assert_eq!(firstReceipt, secondReceipt);
    assert!(
        store
            .sendAgentMessage("other", &accepted.agentId, "message", &origin(), &message)
            .await
            .is_err()
    );
    assert_eq!(
        store
            .consumeAgentMessages("s", &accepted.agentId, &accepted.executionId)
            .await
            .unwrap_err()
            .code,
        "agent.state"
    );
    store
        .claimAgentExecution("s", &accepted.agentId, &accepted.executionId)
        .await
        .unwrap();
    assert_eq!(
        store
            .consumeAgentMessages("s", &accepted.agentId, &accepted.executionId)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .consumeAgentMessages("s", &accepted.agentId, &accepted.executionId)
            .await
            .unwrap(),
        0
    );
    let consumed = store
        .acceptedAgentMessage("s", &accepted.agentId, "message")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(consumed.state, AgentInboxState::Consumed);
    let transcript = store
        .agentTranscript("s", &accepted.agentId, &accepted.executionId, 0)
        .await
        .unwrap();
    assert_eq!(transcript.items.len(), 2);
    assert_eq!(transcript.items[1].id, consumed.messageId.unwrap());
    assert_eq!(
        transcript.items[1].blocks[0].text.as_deref(),
        Some(message.input.as_str())
    );
    drop(store);
    let store = Store::open(dir.path()).await.unwrap();
    store.recover().await.unwrap();
    let view = store
        .agentExecution("s", &accepted.agentId, &accepted.executionId)
        .await
        .unwrap();
    assert_eq!(view.state, AgentExecutionState::Interrupted);
    assert_eq!(
        store
            .agentTranscript("s", &accepted.agentId, &accepted.executionId, 0)
            .await
            .unwrap(),
        transcript
    );
    let next = AgentMessageRequest {
        input: "queued while stopped".into(),
    };
    store
        .sendAgentMessage("s", &accepted.agentId, "next", &origin(), &next)
        .await
        .unwrap();
    assert_eq!(
        store
            .agentExecution("s", &accepted.agentId, &accepted.executionId)
            .await
            .unwrap()
            .state,
        AgentExecutionState::Interrupted
    );
    assert_eq!(
        store
            .acceptAgent("s", "start", &request("reader"))
            .await
            .unwrap(),
        accepted
    );
}

#[tokio::test]
async fn inboxAndTranscriptLimitsFailWithoutPartialReceipts() {
    let (_dir, store) = seeded().await;
    let mut small = snapshot();
    small.recipe.agents.as_mut().unwrap().maxTranscriptBytes = 1024;
    store
        .createSession(
            "small",
            "w",
            &small,
            &armillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let accepted = store
        .acceptAgent("small", "start", &request("reader"))
        .await
        .unwrap();
    store
        .claimAgentExecution("small", &accepted.agentId, &accepted.executionId)
        .await
        .unwrap();
    let message = AgentMessageRequest {
        input: "汉".repeat(300),
    };
    store
        .sendAgentMessage("small", &accepted.agentId, "long", &origin(), &message)
        .await
        .unwrap();
    assert_eq!(
        store
            .consumeAgentMessages("small", &accepted.agentId, &accepted.executionId)
            .await
            .unwrap_err()
            .code,
        "agent.transcriptLimit"
    );
    assert_eq!(
        store
            .acceptedAgentMessage("small", &accepted.agentId, "long")
            .await
            .unwrap()
            .unwrap()
            .state,
        AgentInboxState::Queued
    );
    assert_eq!(
        store
            .agentTranscript("small", &accepted.agentId, &accepted.executionId, 0)
            .await
            .unwrap()
            .items
            .len(),
        1
    );
    for index in 0..3 {
        store
            .sendAgentMessage(
                "small",
                &accepted.agentId,
                &format!("m{index}"),
                &origin(),
                &AgentMessageRequest {
                    input: "next".into(),
                },
            )
            .await
            .unwrap();
    }
    assert_eq!(
        store
            .sendAgentMessage("small", &accepted.agentId, "overflow", &origin(), &message)
            .await
            .unwrap_err()
            .code,
        "agent.inboxFull"
    );
    let unicode = AgentMessageRequest {
        input: "汉".repeat(30000),
    };
    assert_eq!(
        store
            .sendAgentMessage("small", &accepted.agentId, "bytes", &origin(), &unicode)
            .await
            .unwrap_err()
            .code,
        "agent.invalid"
    );
}

#[tokio::test]
async fn delegationRequiresActualParentScopeAndAtomicallyReservesCapacity() {
    let (_dir, store) = seeded().await;
    let mut snapshot = snapshot();
    snapshot
        .agentDefinitions
        .as_mut()
        .unwrap()
        .get_mut("research")
        .unwrap()
        .definition
        .delegates = vec!["research".into()];
    store
        .createSession(
            "nested",
            "w",
            &snapshot,
            &armillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let parent = store
        .acceptAgent("nested", "parent", &request("parent"))
        .await
        .unwrap();
    store
        .claimAgentExecution("nested", &parent.agentId, &parent.executionId)
        .await
        .unwrap();
    let mut child = request("child");
    child.origin =
        serde_json::from_value(json!({"kind":"execution","executionId":parent.executionId}))
            .unwrap();
    child.budget.maxOutputTokens = 4096;
    let acceptance = store.acceptAgent("nested", "child", &child).await.unwrap();
    assert_eq!(
        store
            .agentExecution("nested", &parent.agentId, &parent.executionId)
            .await
            .unwrap()
            .usage
            .delegatedTokens,
        4096
    );
    let view = store.agent("nested", &acceptance.agentId).await.unwrap();
    assert_eq!(view.identity.depth, 2);
    assert_eq!(view.identity.parentAgentId, Some(parent.agentId.clone()));
    let mut denied = child.clone();
    denied.name = Some("other".into());
    assert_eq!(
        store
            .acceptAgent("nested", "full", &denied)
            .await
            .unwrap_err()
            .code,
        "agent.capacity"
    );
    store
        .claimAgentExecution("nested", &acceptance.agentId, &acceptance.executionId)
        .await
        .unwrap();
    denied.origin =
        serde_json::from_value(json!({"kind":"execution","executionId":acceptance.executionId}))
            .unwrap();
    assert_eq!(
        store
            .acceptAgent("nested", "depth", &denied)
            .await
            .unwrap_err()
            .code,
        "agent.depth"
    );
    let mut foreign = request("foreign");
    foreign.origin = child.origin;
    assert!(store.acceptAgent("s", "foreign", &foreign).await.is_err());
    let undelegating = store
        .acceptAgent("s", "reader", &request("reader"))
        .await
        .unwrap();
    store
        .claimAgentExecution("s", &undelegating.agentId, &undelegating.executionId)
        .await
        .unwrap();
    let mut forbidden = request("forbidden");
    forbidden.origin =
        serde_json::from_value(json!({"kind":"execution","executionId":undelegating.executionId}))
            .unwrap();
    assert_eq!(
        store
            .acceptAgent("s", "forbidden", &forbidden)
            .await
            .unwrap_err()
            .code,
        "agent.permission"
    );
}

#[tokio::test]
async fn restartAndBackupPreserveAllAgentRecordsAndOldSessions() {
    let (dir, store) = seeded().await;
    let original = store.snapshot("other").await.unwrap();
    let acceptance = store
        .acceptAgent("s", "start", &request("reader"))
        .await
        .unwrap();
    let message = store
        .sendAgentMessage(
            "s",
            &acceptance.agentId,
            "message",
            &origin(),
            &AgentMessageRequest {
                input: "persist".into(),
            },
        )
        .await
        .unwrap();
    let backup = dir.path().join("backup");
    store.backup(&backup).await.unwrap();
    let restored = dir.path().join("restored");
    Store::restore(&backup, &restored).await.unwrap();
    let restore = Store::open(&restored).await.unwrap();
    assert_eq!(
        restore.acceptedAgent("s", "start").await.unwrap(),
        Some(acceptance.clone())
    );
    assert_eq!(
        restore
            .agentInbox("s", &acceptance.agentId, 0)
            .await
            .unwrap()
            .items,
        vec![message]
    );
    assert_eq!(restore.snapshot("other").await.unwrap(), original);
    restore.recover().await.unwrap();
    assert_eq!(
        restore
            .agentExecution("s", &acceptance.agentId, &acceptance.executionId)
            .await
            .unwrap()
            .state,
        AgentExecutionState::Interrupted
    );
    assert!(
        restore
            .claimAgentExecution("s", &acceptance.agentId, &acceptance.executionId)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn sessionWithoutAgentPolicyKeepsItsSnapshotAndCannotStartAgents() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let mut old = snapshot();
    old.recipe.agents = None;
    old.agentDefinitions = None;
    let original = armillaryCore::stableJson::toString(&old).unwrap();
    store
        .createSession(
            "old",
            "w",
            &old,
            &armillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    assert_eq!(
        armillaryCore::stableJson::toString(&store.sessionSnapshot("old").await.unwrap()).unwrap(),
        original
    );
    assert!(store.agents("old").await.unwrap().items.is_empty());
    assert_eq!(
        store
            .acceptAgent("old", "start", &request("reader"))
            .await
            .unwrap_err()
            .code,
        "agent.disabled"
    );
    let backup = dir.path().join("backup16");
    store.backup(&backup).await.unwrap();
    let manifest: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(backup.join("backup.json")).unwrap())
            .unwrap();
    assert_eq!(manifest["schemaVersion"], armillaryStore::SCHEMA_VERSION);
}

#[tokio::test]
async fn mainRunOriginReservesADurableBudgetBeforeCreatingAgent() {
    use armillaryCore::Journal;
    let (_dir, store) = seeded().await;
    let (run, _) = store
        .acceptRun(
            "s",
            "run",
            &serde_json::from_value(json!({"input":"parent"})).unwrap(),
        )
        .await
        .unwrap();
    store
        .journal("s", &run.id)
        .transition(RunState::Running, None)
        .await
        .unwrap();
    let mut start = request("child");
    start.origin = serde_json::from_value(json!({"kind":"run","runId":run.id})).unwrap();
    let accepted = store.acceptAgent("s", "start", &start).await.unwrap();
    let journal = store.journal("s", &run.id);
    let budget = journal.budgetState().await.unwrap();
    assert_eq!(budget.delegatedTokens, start.budget.maxOutputTokens);
    assert_eq!(budget.remainingTokens(), 8192);
    assert_eq!(
        store.acceptedAgent("s", "start").await.unwrap(),
        Some(accepted)
    );
}

#[tokio::test]
async fn queuedScanReportsAnUnreadableExecutionBesideTheReadableOnes() {
    use armillaryStore::Topic;
    let (dir, store) = seeded().await;
    let mut queue = store.subscribe(Topic::AgentExecutions).await.unwrap();
    let first = store.acceptAgent("s", "a", &request("a")).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), queue.changed())
        .await
        .unwrap();
    let second = store.acceptAgent("s", "b", &request("b")).await.unwrap();
    let pool = sqlx::SqlitePool::connect(&format!(
        "sqlite:{}",
        dir.path().join("armillarium.sqlite3").display()
    ))
    .await
    .unwrap();
    sqlx::query("UPDATE agentExecutions SET body='{' WHERE id=?")
        .bind(&first.executionId)
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    let queued = store.queuedAgents().await.unwrap();
    assert_eq!(
        queued
            .iter()
            .map(|row| row.key.as_str())
            .collect::<Vec<_>>(),
        [first.executionId.as_str(), second.executionId.as_str()]
    );
    assert_eq!(
        queued[0].record.as_ref().err().unwrap().code,
        "storage.failure"
    );
    assert_eq!(queued[1].record.as_ref().unwrap().id, second.executionId);
}

#[tokio::test]
async fn anAgentForkCanOnlyExpandExplicitlyDelegatedSkills() {
    let directory = tempfile::tempdir().unwrap();
    let store = Store::open(directory.path()).await.unwrap();
    let mut frozen = snapshot();
    let skill = |id: &str| -> SkillDefinition {
        serde_json::from_value(json!({"id":id,"revision":1,"description":"Review instructions","content":"Read carefully."})).unwrap()
    };
    frozen.recipe.skillBindings = Some(
        ["review", "root-only"]
            .into_iter()
            .map(|id| {
                (
                    id.into(),
                    VersionRef {
                        id: id.into(),
                        revision: 1,
                    },
                )
            })
            .collect(),
    );
    frozen.skillDefinitions = Some(
        ["review", "root-only"]
            .into_iter()
            .map(|id| (id.into(), skill(id)))
            .collect(),
    );
    frozen
        .agentDefinitions
        .as_mut()
        .unwrap()
        .get_mut("research")
        .unwrap()
        .definition
        .skillAliases = Some(vec!["review".into()]);
    store
        .createSession(
            "skills",
            "w",
            &frozen,
            &armillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let (run, _) = store
        .acceptRun(
            "skills",
            "root-run",
            &serde_json::from_value::<RunRequest>(json!({"input":"root fixture"})).unwrap(),
        )
        .await
        .unwrap();
    let mut historical = armillaryCore::textMessage("user", "existing input");
    historical.skill = Some(
        armillaryCore::skills::expand("root-only", &skill("root-only"), "", "skills").unwrap(),
    );
    armillaryCore::Journal::appendMessage(store.journal("skills", &run.id).as_ref(), &historical)
        .await
        .unwrap();

    let mut request = request("reviewer");
    request.contextMode = AgentContextMode::Fork;
    request.input = "/root-only".into();
    request.skill = Some(serde_json::from_value(json!({"skill":"root-only"})).unwrap());
    assert_eq!(
        store
            .acceptAgent("skills", "refused", &request)
            .await
            .unwrap_err()
            .code,
        "skill.notFound"
    );
    assert!(store.agents("skills").await.unwrap().items.is_empty());

    request.input = "/review".into();
    request.skill = Some(serde_json::from_value(json!({"skill":"review"})).unwrap());
    let receipt = store
        .acceptAgent("skills", "allowed", &request)
        .await
        .unwrap();
    assert_eq!(
        receipt,
        store
            .acceptAgent("skills", "allowed", &request)
            .await
            .unwrap()
    );
    let page = store
        .agentTranscript("skills", &receipt.agentId, &receipt.executionId, 0)
        .await
        .unwrap();
    let inherited = page
        .items
        .iter()
        .find(|item| {
            item.blocks
                .iter()
                .any(|block| block.text.as_deref() == Some("existing input"))
        })
        .unwrap();
    assert!(inherited.skill.is_none());
    let expansion = page.items.last().unwrap().skill.as_ref().unwrap();
    assert_eq!(expansion.reference.id, "review");
    assert_eq!(expansion.content, "Read carefully.");
}
