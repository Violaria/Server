use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use serde_json::json;

fn Snapshot() -> SessionSnapshot {
    serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap()
}
fn Origin() -> AgentOrigin {
    serde_json::from_value(json!({"Kind":"Host"})).unwrap()
}
fn Request(Name: &str) -> AgentStartRequest {
    serde_json::from_value(json!({"Agent":"Research","Input":"Read the fixture","Origin":{"Kind":"Host"},"Budget":{"MaxTurns":8,"MaxOutputTokens":8192,"TimeoutSeconds":300,"MaxTokensPerTurn":2048},"ContextMode":"Empty","Mode":"Background","Name":Name})).unwrap()
}
async fn Seeded() -> (tempfile::TempDir, Store) {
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
    Store
        .CreateSession(
            "other",
            "w",
            &Snapshot(),
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    (Dir, Store)
}

#[tokio::test]
async fn ConcurrentAcceptanceKeysNamesAndForeignReads() {
    let (_Dir, Store) = Seeded().await;
    let Request = Request("reader");
    let (First, Second) = tokio::join!(
        Store.AcceptAgent("s", "start", &Request),
        Store.AcceptAgent("s", "start", &Request)
    );
    let Accepted = First.unwrap();
    assert_eq!(Accepted, Second.unwrap());
    assert_eq!(Store.Agents("s").await.unwrap().Items.len(), 1);
    let mut Different = Request.clone();
    Different.Input = "another request".into();
    assert_eq!(
        Store
            .AcceptAgent("s", "start", &Different)
            .await
            .unwrap_err()
            .Code,
        "Agent.IdempotencyConflict"
    );
    assert_eq!(
        Store
            .AcceptAgent("s", "other-key", &Request)
            .await
            .unwrap_err()
            .Code,
        "Agent.NameConflict"
    );
    assert!(Store.Agent("other", &Accepted.AgentId).await.is_err());
    assert!(
        Store
            .AgentExecution("other", &Accepted.AgentId, &Accepted.ExecutionId)
            .await
            .is_err()
    );
    assert!(
        Store
            .AgentTranscript("other", &Accepted.AgentId, &Accepted.ExecutionId, 0)
            .await
            .is_err()
    );
    assert!(
        Store
            .AgentExecutions("s", &Accepted.AgentId, u64::MAX)
            .await
            .is_err()
    );
    Store
        .SetSessionState("s", SessionState::Closing)
        .await
        .unwrap();
    Store
        .SetSessionState("s", SessionState::Closed)
        .await
        .unwrap();
    assert_eq!(
        Store.AcceptAgent("s", "start", &Request).await.unwrap(),
        Accepted
    );
    assert!(Store.AcceptAgent("s", "new", &Different).await.is_err());
    assert_eq!(
        Store.AcceptedAgent("s", "start").await.unwrap(),
        Some(Accepted)
    );
}

#[tokio::test]
async fn InboxIsIdempotentAndConsumptionIsADurableAtomicProjection() {
    let (Dir, Store) = Seeded().await;
    let Accepted = Store
        .AcceptAgent("s", "start", &Request("reader"))
        .await
        .unwrap();
    let Message = AgentMessageRequest {
        Input: "Remember this next step".into(),
    };
    let FirstReceipt = Store
        .SendAgentMessage("s", &Accepted.AgentId, "Message", &Origin(), &Message)
        .await
        .unwrap();
    let SecondReceipt = Store
        .SendAgentMessage("s", &Accepted.AgentId, "Message", &Origin(), &Message)
        .await
        .unwrap();
    assert_eq!(FirstReceipt, SecondReceipt);
    assert!(
        Store
            .SendAgentMessage("other", &Accepted.AgentId, "Message", &Origin(), &Message)
            .await
            .is_err()
    );
    assert_eq!(
        Store
            .ConsumeAgentMessages("s", &Accepted.AgentId, &Accepted.ExecutionId)
            .await
            .unwrap_err()
            .Code,
        "Agent.State"
    );
    Store
        .ClaimAgentExecution("s", &Accepted.AgentId, &Accepted.ExecutionId)
        .await
        .unwrap();
    assert_eq!(
        Store
            .ConsumeAgentMessages("s", &Accepted.AgentId, &Accepted.ExecutionId)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        Store
            .ConsumeAgentMessages("s", &Accepted.AgentId, &Accepted.ExecutionId)
            .await
            .unwrap(),
        0
    );
    let Consumed = Store
        .AcceptedAgentMessage("s", &Accepted.AgentId, "Message")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Consumed.State, AgentInboxState::Consumed);
    let Transcript = Store
        .AgentTranscript("s", &Accepted.AgentId, &Accepted.ExecutionId, 0)
        .await
        .unwrap();
    assert_eq!(Transcript.Items.len(), 2);
    assert_eq!(Transcript.Items[1].Id, Consumed.MessageId.unwrap());
    assert_eq!(
        Transcript.Items[1].Blocks[0].Text.as_deref(),
        Some(Message.Input.as_str())
    );
    drop(Store);
    let Store = Store::Open(Dir.path()).await.unwrap();
    Store.Recover().await.unwrap();
    let View = Store
        .AgentExecution("s", &Accepted.AgentId, &Accepted.ExecutionId)
        .await
        .unwrap();
    assert_eq!(View.State, AgentExecutionState::Interrupted);
    assert_eq!(
        Store
            .AgentTranscript("s", &Accepted.AgentId, &Accepted.ExecutionId, 0)
            .await
            .unwrap(),
        Transcript
    );
    let Next = AgentMessageRequest {
        Input: "queued while stopped".into(),
    };
    Store
        .SendAgentMessage("s", &Accepted.AgentId, "Next", &Origin(), &Next)
        .await
        .unwrap();
    assert_eq!(
        Store
            .AgentExecution("s", &Accepted.AgentId, &Accepted.ExecutionId)
            .await
            .unwrap()
            .State,
        AgentExecutionState::Interrupted
    );
    assert_eq!(
        Store
            .AcceptAgent("s", "start", &Request("reader"))
            .await
            .unwrap(),
        Accepted
    );
}

#[tokio::test]
async fn InboxAndTranscriptLimitsFailWithoutPartialReceipts() {
    let (_Dir, Store) = Seeded().await;
    let mut Small = Snapshot();
    Small.Recipe.Agents.as_mut().unwrap().MaxTranscriptBytes = 1024;
    Store
        .CreateSession(
            "small",
            "w",
            &Small,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let Accepted = Store
        .AcceptAgent("small", "start", &Request("reader"))
        .await
        .unwrap();
    Store
        .ClaimAgentExecution("small", &Accepted.AgentId, &Accepted.ExecutionId)
        .await
        .unwrap();
    let Message = AgentMessageRequest {
        Input: "汉".repeat(300),
    };
    Store
        .SendAgentMessage("small", &Accepted.AgentId, "long", &Origin(), &Message)
        .await
        .unwrap();
    assert_eq!(
        Store
            .ConsumeAgentMessages("small", &Accepted.AgentId, &Accepted.ExecutionId)
            .await
            .unwrap_err()
            .Code,
        "Agent.TranscriptLimit"
    );
    assert_eq!(
        Store
            .AcceptedAgentMessage("small", &Accepted.AgentId, "long")
            .await
            .unwrap()
            .unwrap()
            .State,
        AgentInboxState::Queued
    );
    assert_eq!(
        Store
            .AgentTranscript("small", &Accepted.AgentId, &Accepted.ExecutionId, 0)
            .await
            .unwrap()
            .Items
            .len(),
        1
    );
    for Index in 0..3 {
        Store
            .SendAgentMessage(
                "small",
                &Accepted.AgentId,
                &format!("m{Index}"),
                &Origin(),
                &AgentMessageRequest {
                    Input: "Next".into(),
                },
            )
            .await
            .unwrap();
    }
    assert_eq!(
        Store
            .SendAgentMessage("small", &Accepted.AgentId, "overflow", &Origin(), &Message)
            .await
            .unwrap_err()
            .Code,
        "Agent.InboxFull"
    );
    let Unicode = AgentMessageRequest {
        Input: "汉".repeat(30000),
    };
    assert_eq!(
        Store
            .SendAgentMessage("small", &Accepted.AgentId, "bytes", &Origin(), &Unicode)
            .await
            .unwrap_err()
            .Code,
        "Agent.Invalid"
    );
}

#[tokio::test]
async fn DelegationRequiresActualParentScopeAndAtomicallyReservesCapacity() {
    let (_Dir, Store) = Seeded().await;
    let mut Snapshot = Snapshot();
    Snapshot
        .AgentDefinitions
        .as_mut()
        .unwrap()
        .get_mut("Research")
        .unwrap()
        .Definition
        .Delegates = vec!["Research".into()];
    Store
        .CreateSession(
            "nested",
            "w",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let Parent = Store
        .AcceptAgent("nested", "Parent", &Request("Parent"))
        .await
        .unwrap();
    Store
        .ClaimAgentExecution("nested", &Parent.AgentId, &Parent.ExecutionId)
        .await
        .unwrap();
    let mut Child = Request("Child");
    Child.Origin =
        serde_json::from_value(json!({"Kind":"Execution","ExecutionId":Parent.ExecutionId}))
            .unwrap();
    Child.Budget.MaxOutputTokens = 4096;
    let Acceptance = Store.AcceptAgent("nested", "Child", &Child).await.unwrap();
    assert_eq!(
        Store
            .AgentExecution("nested", &Parent.AgentId, &Parent.ExecutionId)
            .await
            .unwrap()
            .Usage
            .DelegatedTokens,
        4096
    );
    let View = Store.Agent("nested", &Acceptance.AgentId).await.unwrap();
    assert_eq!(View.Identity.Depth, 2);
    assert_eq!(View.Identity.ParentAgentId, Some(Parent.AgentId.clone()));
    let mut Denied = Child.clone();
    Denied.Name = Some("other".into());
    assert_eq!(
        Store
            .AcceptAgent("nested", "Full", &Denied)
            .await
            .unwrap_err()
            .Code,
        "Agent.Capacity"
    );
    Store
        .ClaimAgentExecution("nested", &Acceptance.AgentId, &Acceptance.ExecutionId)
        .await
        .unwrap();
    Denied.Origin =
        serde_json::from_value(json!({"Kind":"Execution","ExecutionId":Acceptance.ExecutionId}))
            .unwrap();
    assert_eq!(
        Store
            .AcceptAgent("nested", "depth", &Denied)
            .await
            .unwrap_err()
            .Code,
        "Agent.Depth"
    );
    let mut Foreign = Request("foreign");
    Foreign.Origin = Child.Origin;
    assert!(Store.AcceptAgent("s", "foreign", &Foreign).await.is_err());
    let Undelegating = Store
        .AcceptAgent("s", "reader", &Request("reader"))
        .await
        .unwrap();
    Store
        .ClaimAgentExecution("s", &Undelegating.AgentId, &Undelegating.ExecutionId)
        .await
        .unwrap();
    let mut Forbidden = Request("Forbidden");
    Forbidden.Origin =
        serde_json::from_value(json!({"Kind":"Execution","ExecutionId":Undelegating.ExecutionId}))
            .unwrap();
    assert_eq!(
        Store
            .AcceptAgent("s", "Forbidden", &Forbidden)
            .await
            .unwrap_err()
            .Code,
        "Agent.Permission"
    );
}

#[tokio::test]
async fn RestartAndBackupPreserveAllAgentRecordsAndOldSessions() {
    let (Dir, Store) = Seeded().await;
    let Original = Store.Snapshot("other").await.unwrap();
    let Acceptance = Store
        .AcceptAgent("s", "start", &Request("reader"))
        .await
        .unwrap();
    let Message = Store
        .SendAgentMessage(
            "s",
            &Acceptance.AgentId,
            "Message",
            &Origin(),
            &AgentMessageRequest {
                Input: "persist".into(),
            },
        )
        .await
        .unwrap();
    let Backup = Dir.path().join("backup");
    Store.Backup(&Backup).await.unwrap();
    let Restored = Dir.path().join("restored");
    Store::Restore(&Backup, &Restored).await.unwrap();
    let Restore = Store::Open(&Restored).await.unwrap();
    assert_eq!(
        Restore.AcceptedAgent("s", "start").await.unwrap(),
        Some(Acceptance.clone())
    );
    assert_eq!(
        Restore
            .AgentInbox("s", &Acceptance.AgentId, 0)
            .await
            .unwrap()
            .Items,
        vec![Message]
    );
    assert_eq!(Restore.Snapshot("other").await.unwrap(), Original);
    Restore.Recover().await.unwrap();
    assert_eq!(
        Restore
            .AgentExecution("s", &Acceptance.AgentId, &Acceptance.ExecutionId)
            .await
            .unwrap()
            .State,
        AgentExecutionState::Interrupted
    );
    assert!(
        Restore
            .ClaimAgentExecution("s", &Acceptance.AgentId, &Acceptance.ExecutionId)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn SessionWithoutAgentPolicyKeepsItsSnapshotAndCannotStartAgents() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let mut Old = Snapshot();
    Old.Recipe.Agents = None;
    Old.AgentDefinitions = None;
    let Original = ArmillaryCore::StableJson::ToString(&Old).unwrap();
    Store
        .CreateSession(
            "old",
            "w",
            &Old,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    assert_eq!(
        ArmillaryCore::StableJson::ToString(&Store.SessionSnapshot("old").await.unwrap()).unwrap(),
        Original
    );
    assert!(Store.Agents("old").await.unwrap().Items.is_empty());
    assert_eq!(
        Store
            .AcceptAgent("old", "start", &Request("reader"))
            .await
            .unwrap_err()
            .Code,
        "Agent.Disabled"
    );
    let Backup = Dir.path().join("backup16");
    Store.Backup(&Backup).await.unwrap();
    let Manifest: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(Backup.join("backup.json")).unwrap())
            .unwrap();
    assert_eq!(Manifest["SchemaVersion"], ArmillaryStore::SchemaVersion);
}

#[tokio::test]
async fn MainRunOriginReservesADurableBudgetBeforeCreatingAgent() {
    use ArmillaryCore::Journal;
    let (_Dir, Store) = Seeded().await;
    let (Run, _) = Store
        .AcceptRun(
            "s",
            "Run",
            &serde_json::from_value(json!({"Input":"Parent"})).unwrap(),
        )
        .await
        .unwrap();
    Store
        .Journal("s", &Run.Id)
        .Transition(RunState::Running, None)
        .await
        .unwrap();
    let mut Start = Request("Child");
    Start.Origin = serde_json::from_value(json!({"Kind":"Run","RunId":Run.Id})).unwrap();
    let Accepted = Store.AcceptAgent("s", "start", &Start).await.unwrap();
    let Journal = Store.Journal("s", &Run.Id);
    let Budget = Journal.BudgetState().await.unwrap();
    assert_eq!(Budget.DelegatedTokens, Start.Budget.MaxOutputTokens);
    assert_eq!(Budget.RemainingTokens(), 8192);
    assert_eq!(
        Store.AcceptedAgent("s", "start").await.unwrap(),
        Some(Accepted)
    );
}

#[tokio::test]
async fn QueuedScanReportsAnUnreadableExecutionBesideTheReadableOnes() {
    use ArmillaryStore::Topic;
    let (Dir, Store) = Seeded().await;
    let mut Queue = Store.Subscribe(Topic::AgentExecutions).await.unwrap();
    let First = Store.AcceptAgent("s", "a", &Request("a")).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), Queue.Changed())
        .await
        .unwrap();
    let Second = Store.AcceptAgent("s", "b", &Request("b")).await.unwrap();
    let Pool = sqlx::SqlitePool::connect(&format!(
        "sqlite:{}",
        Dir.path().join("armillarium.sqlite3").display()
    ))
    .await
    .unwrap();
    sqlx::query("UPDATE AgentExecutions SET Body='{' WHERE Id=?")
        .bind(&First.ExecutionId)
        .execute(&Pool)
        .await
        .unwrap();
    Pool.close().await;
    let Queued = Store.QueuedAgents().await.unwrap();
    assert_eq!(
        Queued
            .iter()
            .map(|Row| Row.Key.as_str())
            .collect::<Vec<_>>(),
        [First.ExecutionId.as_str(), Second.ExecutionId.as_str()]
    );
    assert_eq!(
        Queued[0].Record.as_ref().err().unwrap().Code,
        "Storage.Failure"
    );
    assert_eq!(Queued[1].Record.as_ref().unwrap().Id, Second.ExecutionId);
}

#[tokio::test]
async fn AnAgentForkCanOnlyExpandExplicitlyDelegatedSkills() {
    let Directory = tempfile::tempdir().unwrap();
    let Store = Store::Open(Directory.path()).await.unwrap();
    let mut Frozen = Snapshot();
    let Skill = |Id: &str| -> SkillDefinition {
        serde_json::from_value(json!({"Id":Id,"Revision":1,"Description":"Review instructions","Content":"Read carefully."})).unwrap()
    };
    Frozen.Recipe.SkillBindings = Some(
        ["Review", "root-only"]
            .into_iter()
            .map(|Id| {
                (
                    Id.into(),
                    VersionRef {
                        Id: Id.into(),
                        Revision: 1,
                    },
                )
            })
            .collect(),
    );
    Frozen.SkillDefinitions = Some(
        ["Review", "root-only"]
            .into_iter()
            .map(|Id| (Id.into(), Skill(Id)))
            .collect(),
    );
    Frozen
        .AgentDefinitions
        .as_mut()
        .unwrap()
        .get_mut("Research")
        .unwrap()
        .Definition
        .SkillAliases = Some(vec!["Review".into()]);
    Store
        .CreateSession(
            "Skills",
            "w",
            &Frozen,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let (Run, _) = Store
        .AcceptRun(
            "Skills",
            "root-run",
            &serde_json::from_value::<RunRequest>(json!({"Input":"root fixture"})).unwrap(),
        )
        .await
        .unwrap();
    let mut Historical = ArmillaryCore::TextMessage("User", "existing input");
    Historical.Skill = Some(
        ArmillaryCore::Skills::Expand("root-only", &Skill("root-only"), "", "Skills").unwrap(),
    );
    ArmillaryCore::Journal::AppendMessage(Store.Journal("Skills", &Run.Id).as_ref(), &Historical)
        .await
        .unwrap();

    let mut Request = Request("reviewer");
    Request.ContextMode = AgentContextMode::Fork;
    Request.Input = "/root-only".into();
    Request.Skill = Some(serde_json::from_value(json!({"Skill":"root-only"})).unwrap());
    assert_eq!(
        Store
            .AcceptAgent("Skills", "refused", &Request)
            .await
            .unwrap_err()
            .Code,
        "Skill.NotFound"
    );
    assert!(Store.Agents("Skills").await.unwrap().Items.is_empty());

    Request.Input = "/review".into();
    Request.Skill = Some(serde_json::from_value(json!({"Skill":"Review"})).unwrap());
    let Receipt = Store
        .AcceptAgent("Skills", "allowed", &Request)
        .await
        .unwrap();
    assert_eq!(
        Receipt,
        Store
            .AcceptAgent("Skills", "allowed", &Request)
            .await
            .unwrap()
    );
    let Page = Store
        .AgentTranscript("Skills", &Receipt.AgentId, &Receipt.ExecutionId, 0)
        .await
        .unwrap();
    let Inherited = Page
        .Items
        .iter()
        .find(|Item| {
            Item.Blocks
                .iter()
                .any(|Block| Block.Text.as_deref() == Some("existing input"))
        })
        .unwrap();
    assert!(Inherited.Skill.is_none());
    let Expansion = Page.Items.last().unwrap().Skill.as_ref().unwrap();
    assert_eq!(Expansion.Reference.Id, "Review");
    assert_eq!(Expansion.Content, "Read carefully.");
}
