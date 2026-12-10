use ArmillaryCore::{AgentJournal, Journal, ModelOutput, textMessage};
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use serde_json::json;
use tokio_util::sync::CancellationToken;
fn snapshot() -> SessionSnapshot {
    let mut snapshot: SessionSnapshot =
        serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
    snapshot.recipe.permissions.requireApproval.clear();
    snapshot
}
fn request() -> AgentStartRequest {
    serde_json::from_value(json!({"agent":"research","input":"task","origin":{"kind":"host"},"budget":{"maxTurns":8,"maxOutputTokens":4096,"maxTokensPerTurn":512,"timeoutSeconds":300},"contextMode":"empty","mode":"background"})).unwrap()
}
async fn seed() -> (tempfile::TempDir, Store, AgentAcceptance) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    store
        .createSession(
            "s",
            "w",
            &snapshot(),
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let acceptance = store.acceptAgent("s", "start", &request()).await.unwrap();
    store
        .claimAgentExecution("s", &acceptance.agentId, &acceptance.executionId)
        .await
        .unwrap();
    (dir, store, acceptance)
}
async fn send(store: &Store, agentAcceptance: &AgentAcceptance, key: &str) -> AgentInboxMessage {
    store
        .sendAgentMessage(
            "s",
            &agentAcceptance.agentId,
            key,
            &request().origin,
            &AgentMessageRequest { input: key.into() },
        )
        .await
        .unwrap()
}
#[tokio::test]
async fn consumerCannotSplitAToolBatchOrLeavePartialReceipts() {
    let (dir, store, acceptance) = seed().await;
    let journal = store
        .agentJournal(
            "s",
            &acceptance.agentId,
            &acceptance.executionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let call = ToolCall {
        id: "read".into(),
        name: "Read".into(),
        arguments: json!({"path":"x"}),
    };
    let mut message = textMessage("assistant", "");
    message.blocks[0].kind = "toolCall".into();
    message.blocks[0].text = None;
    message.blocks[0].toolCall = Some(call.clone());
    let sample = journal.reserveModel(32).await.unwrap();
    journal
        .commitModel(
            &sample,
            &ModelOutput {
                message,
                outputTokens: 4,
            },
        )
        .await
        .unwrap();
    let first = send(&store, &acceptance, "one").await;
    let second = send(&store, &acceptance, "two").await;
    assert_eq!(
        journal.consumeInputs(false).await.unwrap_err().code,
        "agent.roundPending"
    );
    let result = ToolResult {
        skill: None,
        callId: call.id.clone(),
        name: call.name.clone(),
        content: json!("result"),
        isError: false,
        artifacts: vec![],
        receipt: None,
    };
    journal
        .beginCall(
            &call,
            &SideEffect::None,
            &ArmillaryCore::ToolAttributePolicy::plain(&call.name),
        )
        .await
        .unwrap();
    journal.finishCall(&result).await.unwrap();
    let pool = sqlx::SqlitePool::connect(&format!(
        "sqlite:{}",
        dir.path().join("armillarium.sqlite3").display()
    ))
    .await
    .unwrap();
    let sql = format!(
        "CREATE TRIGGER rejectSecond BEFORE UPDATE OF State ON AgentInbox WHEN NEW.Sequence={} BEGIN SELECT RAISE(ABORT,'injected receipt failure'); END",
        second.sequence
    );
    sqlx::raw_sql(&sql).execute(&pool).await.unwrap();
    assert!(journal.consumeInputs(false).await.is_err());
    for key in ["one", "two"] {
        assert_eq!(
            store
                .acceptedAgentMessage("s", &acceptance.agentId, key)
                .await
                .unwrap()
                .unwrap()
                .state,
            AgentInboxState::Queued
        );
    }
    assert!(
        !journal
            .messages()
            .await
            .unwrap()
            .iter()
            .any(|message| message.id == format!("inbox:{}", first.id))
    );
    sqlx::raw_sql("DROP TRIGGER rejectSecond")
        .execute(&pool)
        .await
        .unwrap();
    journal.consumeInputs(false).await.unwrap();
    journal.consumeInputs(false).await.unwrap();
    assert_eq!(
        journal
            .messages()
            .await
            .unwrap()
            .iter()
            .filter(|message| message.id.starts_with("inbox:"))
            .count(),
        2
    );
    pool.close().await;
}
#[tokio::test]
async fn inboxExitChild() {
    let Ok(path) = std::env::var("ARMILLARY_INBOX_EXIT_DIR") else {
        return;
    };
    let phase = std::env::var("ARMILLARY_INBOX_EXIT_PHASE").unwrap();
    let store = Store::open(std::path::Path::new(&path)).await.unwrap();
    store
        .createSession(
            "s",
            "w",
            &snapshot(),
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let acceptance = store.acceptAgent("s", "start", &request()).await.unwrap();
    std::fs::write(
        std::path::Path::new(&path).join("receipt.json"),
        ArmillaryCore::StableJson::toVec(&acceptance).unwrap(),
    )
    .unwrap();
    if phase == "accepted" {
        std::process::exit(73);
    }
    store
        .claimAgentExecution("s", &acceptance.agentId, &acceptance.executionId)
        .await
        .unwrap();
    send(&store, &acceptance, "message").await;
    let journal = store
        .agentJournal(
            "s",
            &acceptance.agentId,
            &acceptance.executionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    if phase == "queued" {
        std::process::exit(73);
    }
    journal.consumeInputs(false).await.unwrap();
    if phase == "consumed" {
        std::process::exit(73);
    }
    let reservation = journal.reserveModel(32).await.unwrap();
    journal
        .commitModel(
            &reservation,
            &ModelOutput {
                message: textMessage("assistant", "done"),
                outputTokens: 8,
            },
        )
        .await
        .unwrap();
    journal
        .finishExecution(AgentExecutionState::Completed, None)
        .await
        .unwrap();
    std::process::exit(73);
}
#[tokio::test]
async fn realProcessExitRetainsAcceptanceInputProjectionAndOneNotification() {
    for phase in ["accepted", "queued", "consumed", "notified"] {
        let dir = tempfile::tempdir().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "inboxExitChild", "--nocapture"])
            .env("ARMILLARY_INBOX_EXIT_DIR", dir.path())
            .env("ARMILLARY_INBOX_EXIT_PHASE", phase)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(73));
        let agentAcceptance: AgentAcceptance =
            serde_json::from_slice(&std::fs::read(dir.path().join("receipt.json")).unwrap())
                .unwrap();
        let store = Store::open(dir.path()).await.unwrap();
        store.recover().await.unwrap();
        assert_eq!(
            store.acceptAgent("s", "start", &request()).await.unwrap(),
            agentAcceptance
        );
        if phase != "notified" {
            store
                .recoverAgentExecution(
                    "s",
                    &agentAcceptance.agentId,
                    &agentAcceptance.executionId,
                    "recover",
                )
                .await
                .unwrap();
            store
                .claimAgentExecution("s", &agentAcceptance.agentId, &agentAcceptance.executionId)
                .await
                .unwrap();
            let journal = store
                .agentJournal(
                    "s",
                    &agentAcceptance.agentId,
                    &agentAcceptance.executionId,
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            if phase != "accepted" {
                send(&store, &agentAcceptance, "message").await;
                journal.consumeInputs(false).await.unwrap();
            }
            let reservation = journal.reserveModel(32).await.unwrap();
            journal
                .commitModel(
                    &reservation,
                    &ModelOutput {
                        message: textMessage("assistant", "done"),
                        outputTokens: 8,
                    },
                )
                .await
                .unwrap();
            journal
                .finishExecution(AgentExecutionState::Completed, None)
                .await
                .unwrap();
            journal
                .finishExecution(AgentExecutionState::Completed, None)
                .await
                .unwrap();
        }
        let messages = store
            .agentTranscript(
                "s",
                &agentAcceptance.agentId,
                &agentAcceptance.executionId,
                0,
            )
            .await
            .unwrap();
        assert_eq!(
            messages
                .items
                .iter()
                .filter(|message| message.id.starts_with("inbox:"))
                .count(),
            usize::from(phase != "accepted")
        );
        let events = store.events("s", 0, 256).await.unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|event| event.r#type == "extension.agent.result")
                .count(),
            1
        );
    }
}
