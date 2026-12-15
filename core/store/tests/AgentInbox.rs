use ArmillaryProtocol::*;
use ArmillaryServerPorts::{
    AgentJournal, ModelOutput, TextMessage, ToolJournal, TranscriptJournal,
};
use ArmillaryStore::Store;
use serde_json::json;
use tokio_util::sync::CancellationToken;
fn Snapshot() -> SessionSnapshot {
    let mut Snapshot: SessionSnapshot =
        serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
    Snapshot.Recipe.Permissions.RequireApproval.clear();
    Snapshot
}
fn Request() -> AgentStartRequest {
    serde_json::from_value(json!({"Agent":"research","Input":"task","Origin":{"Kind":"Host"},"Budget":{"MaxTurns":8,"MaxOutputTokens":4096,"MaxTokensPerTurn":512,"TimeoutSeconds":300},"ContextMode":"Empty","Mode":"Background"})).unwrap()
}
async fn Seed() -> (tempfile::TempDir, Store, AgentAcceptance) {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    Store
        .CreateSession(
            "s",
            "w",
            &Snapshot(),
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let Acceptance = Store.AcceptAgent("s", "start", &Request()).await.unwrap();
    Store
        .ClaimAgentExecution("s", &Acceptance.AgentId, &Acceptance.ExecutionId)
        .await
        .unwrap();
    (Dir, Store, Acceptance)
}
async fn Send(Store: &Store, AgentAcceptance: &AgentAcceptance, Key: &str) -> AgentInboxMessage {
    Store
        .SendAgentMessage(
            "s",
            &AgentAcceptance.AgentId,
            Key,
            &Request().Origin,
            &AgentMessageRequest { Input: Key.into() },
        )
        .await
        .unwrap()
}
#[tokio::test]
async fn ConsumerCannotSplitAToolBatchOrLeavePartialReceipts() {
    let (Dir, Store, Acceptance) = Seed().await;
    let Journal = Store
        .AgentJournal(
            "s",
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let Call = ToolCall {
        Id: "Read".into(),
        Name: "Read".into(),
        Arguments: json!({"Path":"x"}),
    };
    let mut Message = TextMessage("Assistant", "");
    Message.Blocks[0].Kind = "ToolCall".into();
    Message.Blocks[0].Text = None;
    Message.Blocks[0].ToolCall = Some(Call.clone());
    let Sample = Journal.ReserveModel(32).await.unwrap();
    Journal
        .CommitModel(
            &Sample,
            &ModelOutput {
                Message,
                OutputTokens: 4,
            },
        )
        .await
        .unwrap();
    let First = Send(&Store, &Acceptance, "one").await;
    let Second = Send(&Store, &Acceptance, "two").await;
    assert_eq!(
        Journal.ConsumeInputs(false).await.unwrap_err().Code,
        "Agent.RoundPending"
    );
    let Result = ToolResult {
        Skill: None,
        CallId: Call.Id.clone(),
        Name: Call.Name.clone(),
        Content: json!("result"),
        IsError: false,
        Artifacts: vec![],
        Receipt: None,
    };
    Journal
        .BeginCall(
            &Call,
            &SideEffect::None,
            &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Call.Name),
        )
        .await
        .unwrap();
    Journal.FinishCall(&Result).await.unwrap();
    let Pool = sqlx::SqlitePool::connect(&format!(
        "sqlite:{}",
        Dir.path().join("armillarium.sqlite3").display()
    ))
    .await
    .unwrap();
    let Sql = format!(
        "CREATE TRIGGER rejectSecond BEFORE UPDATE OF State ON AgentInbox WHEN NEW.Sequence={} BEGIN SELECT RAISE(ABORT,'injected receipt failure'); END",
        Second.Sequence
    );
    sqlx::raw_sql(&Sql).execute(&Pool).await.unwrap();
    assert!(Journal.ConsumeInputs(false).await.is_err());
    for Key in ["one", "two"] {
        assert_eq!(
            Store
                .AcceptedAgentMessage("s", &Acceptance.AgentId, Key)
                .await
                .unwrap()
                .unwrap()
                .State,
            AgentInboxState::Queued
        );
    }
    assert!(
        !Journal
            .Messages()
            .await
            .unwrap()
            .iter()
            .any(|Message| Message.Id == format!("inbox:{}", First.Id))
    );
    sqlx::raw_sql("DROP TRIGGER rejectSecond")
        .execute(&Pool)
        .await
        .unwrap();
    Journal.ConsumeInputs(false).await.unwrap();
    Journal.ConsumeInputs(false).await.unwrap();
    assert_eq!(
        Journal
            .Messages()
            .await
            .unwrap()
            .iter()
            .filter(|Message| Message.Id.starts_with("inbox:"))
            .count(),
        2
    );
    Pool.close().await;
}
#[tokio::test]
async fn InboxExitChild() {
    let Ok(Path) = std::env::var("ARMILLARY_INBOX_EXIT_DIR") else {
        return;
    };
    let Phase = std::env::var("ARMILLARY_INBOX_EXIT_PHASE").unwrap();
    let Store = Store::Open(std::path::Path::new(&Path)).await.unwrap();
    Store
        .CreateSession(
            "s",
            "w",
            &Snapshot(),
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let Acceptance = Store.AcceptAgent("s", "start", &Request()).await.unwrap();
    std::fs::write(
        std::path::Path::new(&Path).join("receipt.json"),
        ArmillaryServerPorts::StableJson::ToVec(&Acceptance).unwrap(),
    )
    .unwrap();
    if Phase == "Accepted" {
        std::process::exit(73);
    }
    Store
        .ClaimAgentExecution("s", &Acceptance.AgentId, &Acceptance.ExecutionId)
        .await
        .unwrap();
    Send(&Store, &Acceptance, "Message").await;
    let Journal = Store
        .AgentJournal(
            "s",
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    if Phase == "Queued" {
        std::process::exit(73);
    }
    Journal.ConsumeInputs(false).await.unwrap();
    if Phase == "Consumed" {
        std::process::exit(73);
    }
    let Reservation = Journal.ReserveModel(32).await.unwrap();
    Journal
        .CommitModel(
            &Reservation,
            &ModelOutput {
                Message: TextMessage("Assistant", "Done"),
                OutputTokens: 8,
            },
        )
        .await
        .unwrap();
    Journal
        .FinishExecution(AgentExecutionState::Completed, None)
        .await
        .unwrap();
    std::process::exit(73);
}
#[tokio::test]
async fn RealProcessExitRetainsAcceptanceInputProjectionAndOneNotification() {
    for Phase in ["Accepted", "Queued", "Consumed", "notified"] {
        let Dir = tempfile::tempdir().unwrap();
        let Status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "InboxExitChild", "--nocapture"])
            .env("ARMILLARY_INBOX_EXIT_DIR", Dir.path())
            .env("ARMILLARY_INBOX_EXIT_PHASE", Phase)
            .status()
            .unwrap();
        assert_eq!(Status.code(), Some(73));
        let AgentAcceptance: AgentAcceptance =
            serde_json::from_slice(&std::fs::read(Dir.path().join("receipt.json")).unwrap())
                .unwrap();
        let Store = Store::Open(Dir.path()).await.unwrap();
        Store.Recover().await.unwrap();
        assert_eq!(
            Store.AcceptAgent("s", "start", &Request()).await.unwrap(),
            AgentAcceptance
        );
        if Phase != "notified" {
            Store
                .RecoverAgentExecution(
                    "s",
                    &AgentAcceptance.AgentId,
                    &AgentAcceptance.ExecutionId,
                    "recover",
                )
                .await
                .unwrap();
            Store
                .ClaimAgentExecution("s", &AgentAcceptance.AgentId, &AgentAcceptance.ExecutionId)
                .await
                .unwrap();
            let Journal = Store
                .AgentJournal(
                    "s",
                    &AgentAcceptance.AgentId,
                    &AgentAcceptance.ExecutionId,
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            if Phase != "Accepted" {
                Send(&Store, &AgentAcceptance, "Message").await;
                Journal.ConsumeInputs(false).await.unwrap();
            }
            let Reservation = Journal.ReserveModel(32).await.unwrap();
            Journal
                .CommitModel(
                    &Reservation,
                    &ModelOutput {
                        Message: TextMessage("Assistant", "Done"),
                        OutputTokens: 8,
                    },
                )
                .await
                .unwrap();
            Journal
                .FinishExecution(AgentExecutionState::Completed, None)
                .await
                .unwrap();
            Journal
                .FinishExecution(AgentExecutionState::Completed, None)
                .await
                .unwrap();
        }
        let Messages = Store
            .AgentTranscript(
                "s",
                &AgentAcceptance.AgentId,
                &AgentAcceptance.ExecutionId,
                0,
            )
            .await
            .unwrap();
        assert_eq!(
            Messages
                .Items
                .iter()
                .filter(|Message| Message.Id.starts_with("inbox:"))
                .count(),
            usize::from(Phase != "Accepted")
        );
        let Events = Store.Events("s", 0, 256).await.unwrap();
        assert_eq!(
            Events
                .iter()
                .filter(|Event| Event.Type == "Extension.Agent.Result")
                .count(),
            1
        );
    }
}
#[tokio::test]
async fn AnAgentExecutionReceivesTheNoticeOfItsJobOnce() {
    let (Dir, Store, Acceptance) = Seed().await;
    let Pool = sqlx::SqlitePool::connect(&format!(
        "sqlite:{}",
        Dir.path().join("armillarium.sqlite3").display()
    ))
    .await
    .unwrap();
    let Body = json!({"NotificationId":"jobResult:job","JobId":"job","Kind":"Fixture","State":"Completed","Summary":"Done"});
    sqlx::raw_sql("INSERT INTO Runs(Id,SessionId,State,Request,Snapshot,IdemKey,RequestHash) VALUES('owner','s','Completed','{}','{}','owner','Hash');
        INSERT INTO Calls(RunId,CallId,Intent,Effect,Capture) VALUES('owner','call','{}','\"none\"',0);
        INSERT INTO Jobs(Id,SessionId,RunId,CallId,Kind,State,Preview) VALUES('job','s','owner','call','Fixture','Completed','{}');")
        .execute(&Pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO JobNotifications(JobId,SessionId,OwnerKind,OwnerId,Body) VALUES('job','s','Agent',?,?)")
        .bind(&Acceptance.ExecutionId)
        .bind(Body.to_string())
        .execute(&Pool)
        .await
        .unwrap();
    Pool.close().await;
    let Journal = Store
        .AgentJournal(
            "s",
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    // A running execution's own notice is not the Session's next Run's.
    assert!(
        Store
            .PendingJobNotices("s", "owner")
            .await
            .unwrap()
            .is_empty()
    );
    Journal.ConsumeInputs(false).await.unwrap();
    Journal.ConsumeInputs(false).await.unwrap();
    let Notices: Vec<_> = Journal
        .Messages()
        .await
        .unwrap()
        .into_iter()
        .filter(|Message| Message.Id == "jobResult:job")
        .collect();
    assert_eq!(Notices.len(), 1);
    assert_eq!(Notices[0].Role, "User");
    assert_eq!(
        Notices[0].Blocks[0].Text.as_deref(),
        Some(Body.to_string().as_str())
    );
}
