use ArmillaryProtocol::*;
use ArmillaryServerPorts::{
    MemoryArchiveAccess::MemoryArchive, RunJournal, TextMessage, ToolAttributeRules, ToolJournal,
    TranscriptJournal,
};
use ArmillaryStore::Store;
use serde_json::json;

fn Archive() -> MemoryArchiveDefinition {
    serde_json::from_value(json!({"Id":"a","Revision":1,"Identity":{"Authority":"Host","SpaceId":"Project"},"Scope":{"Kind":"Project","Key":"Project"},"WorkspaceIds":["w"],"MaxSourceBytes":65536,"MaxTotalBytes":1048576,"MaxVersions":100})).unwrap()
}

fn Snapshot(Archive: &MemoryArchiveDefinition, Enabled: bool) -> SessionSnapshot {
    let mut Value = json!({
        "Recipe":{"Id":"r","Revision":1,"ModelRoute":{"Id":"b"},"Prompts":{},"Permissions":{"AllowedTools":[],"RequireApproval":[]},"Budget":{"MaxTurns":4,"MaxOutputTokens":2048,"TimeoutSeconds":10}},
        "Binding":{"Id":"b","Revision":1,"Instance":{"Id":"i"},"ProviderModel":"m","ContextTokens":8192,"MaxOutputTokens":512,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}},
        "Instance":{"Id":"i","Revision":1,"Driver":"vLLM","Endpoint":"http://127.0.0.1:1","ResourceGroup":"g","MaxConcurrency":1,"Parameters":{"ContextMeter":"Utf8Estimate"}},
        "Prompts":{},"ToolDefinitions":[]
    });
    if Enabled {
        Value["Recipe"]["SourceMemory"] = json!({"Bindings":{"Project":{"Archive":{"Id":Archive.Id},"Policy":{"Revision":1,"MaxRecordBytes":65536}}}});
        Value["MemoryArchives"] = json!({"Project":Archive});
    }
    serde_json::from_value(Value).unwrap()
}

async fn Seed(Store: &Store, Archive: &MemoryArchiveDefinition, Enabled: bool) -> String {
    Store
        .CreateSession(
            "s",
            "w",
            &Snapshot(Archive, Enabled),
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let (Run, _) = Store
        .AcceptRun(
            "s",
            "First",
            &serde_json::from_value(json!({"Input":"原始用户内容 8642"})).unwrap(),
        )
        .await
        .unwrap();
    Store
        .Journal("s", &Run.Id)
        .Transition(RunState::Running, None)
        .await
        .unwrap();
    if Enabled {
        // Committing collects nothing; an operator's backfill collects the message.
        let Request: MemoryBackfillRequest = serde_json::from_value(json!({"OperationId":"seed","SessionId":"s","Policy":{"Revision":1,"MaxRecordBytes":65536},"Include":{"UserMessages":true,"AgentReplies":false,"ToolResults":false},"Limit":20})).unwrap();
        Store.BackfillMemory(Archive, "w", &Request).await.unwrap();
    }
    Run.Id
}

async fn BackfillReplies(Store: &Store, Archive: &MemoryArchiveDefinition) {
    let Replies: MemoryBackfillRequest = serde_json::from_value(json!({"OperationId":"replies","SessionId":"s","Policy":{"Revision":1,"MaxRecordBytes":65536},"Include":{"UserMessages":false,"AgentReplies":true,"ToolResults":false},"Limit":20})).unwrap();
    Store.BackfillMemory(Archive, "w", &Replies).await.unwrap();
}

async fn Database(Dir: &std::path::Path) -> sqlx::SqlitePool {
    sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(Dir.join("armillarium.sqlite3"))
            .foreign_keys(true),
    )
    .await
    .unwrap()
}

async fn Drain(Store: &Store, Now: u64) {
    for _ in 0..100 {
        let Some(Lease) = Store.ClaimMemoryCapture(Now, 1000).await.unwrap() else {
            return;
        };
        assert_eq!(
            Store
                .CompleteMemoryCapture(&Lease, Now)
                .await
                .unwrap()
                .State,
            MemoryCaptureState::Captured
        );
    }
    panic!("Capture queue did not drain");
}

#[tokio::test]
async fn CommittingCollectsNothingAndBackfillPreservesVisibleBlocks() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Archive = Archive();
    let Run = Seed(&Store, &Archive, true).await;
    assert_eq!(
        Store
            .MemoryCaptures(&Archive, "w")
            .await
            .unwrap()
            .Items
            .len(),
        1
    );
    let Message: Message=serde_json::from_value(json!({"Id":"reply","Role":"Assistant","Blocks":[{"Kind":"Text","Text":"exact first\n"},{"Kind":"Text","Text":"星月 second"},{"Kind":"Artifact","Artifact":{"Id":"opaque","Owner":{"Kind":"Session","Id":"s"},"Metadata":{},"MediaType":"application/octet-stream","Size":"5","Sha256":"opaque"}}]})).unwrap();
    // No artifact content is dereferenced or indexed by capture.
    Store
        .Journal("s", &Run)
        .AppendMessage(&Message)
        .await
        .unwrap();
    assert_eq!(
        Store
            .MemoryCaptures(&Archive, "w")
            .await
            .unwrap()
            .Items
            .len(),
        1
    );
    BackfillReplies(&Store, &Archive).await;
    Drain(&Store, 0).await;
    let Jobs = Store.MemoryCaptures(&Archive, "w").await.unwrap().Items;
    assert_eq!(Jobs.len(), 3);
    let mut Texts = Vec::new();
    for Job in Jobs {
        Texts.push(
            Store
                .ReadSource(&Archive, "w", Job.Source.as_ref().unwrap())
                .await
                .unwrap()
                .unwrap()
                .Content,
        );
    }
    assert!(Texts.contains(&"原始用户内容 8642".to_string()));
    assert!(Texts.contains(&"exact first\n".to_string()));
    assert!(Texts.contains(&"星月 second".to_string()));
    let Legacy = tempfile::tempdir().unwrap();
    let Old = Store::Open(Legacy.path()).await.unwrap();
    Seed(&Old, &Archive, false).await;
    assert!(Old.ClaimMemoryCapture(0, 1000).await.unwrap().is_none());
}

#[tokio::test]
async fn CommittedToolResultSurvivesRestartAndClosedSessionWithoutReexecution() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Archive = Archive();
    let Run = Seed(&Store, &Archive, true).await;
    let Journal = Store.Journal("s", &Run);
    let Call = ToolCall {
        Id: "c".into(),
        Name: "Probe".into(),
        Arguments: json!({"Query":"original"}),
    };
    let Attributes = ArmillaryServerPorts::ToolAttributePolicy::Plain(&Call.Name).Captured();
    let Result:ToolResult=serde_json::from_value(json!({"CallId":"c","Name":"Probe","Content":{"observed":"tool original 7341"},"IsError":false,"Artifacts":[]})).unwrap();
    assert!(
        Journal
            .BeginCall(&Call, &SideEffect::None, &Attributes)
            .await
            .unwrap()
            .is_none()
    );
    Journal.RecordCallResult(&Result).await.unwrap();
    assert_eq!(
        Store
            .MemoryCaptures(&Archive, "w")
            .await
            .unwrap()
            .Items
            .len(),
        2
    );
    Journal.Transition(RunState::Completed, None).await.unwrap();
    Store
        .SetSessionState("s", SessionState::Closing)
        .await
        .unwrap();
    Store
        .SetSessionState("s", SessionState::Closed)
        .await
        .unwrap();
    drop(Journal);
    Store.Close().await;
    drop(Store);
    let Reopened = Store::Open(Dir.path()).await.unwrap();
    Drain(&Reopened, 10).await;
    let Jobs = Reopened.MemoryCaptures(&Archive, "w").await.unwrap().Items;
    let Job = Jobs
        .iter()
        .find(|Job| Job.Provenance.Kind == MemorySourceKind::ToolResult)
        .unwrap();
    let Source = Reopened
        .ReadSource(&Archive, "w", Job.Source.as_ref().unwrap())
        .await
        .unwrap()
        .unwrap();
    let Group: serde_json::Value = serde_json::from_str(&Source.Content).unwrap();
    assert_eq!(Group["Call"]["Arguments"]["Query"], "original");
    assert_eq!(Group["Result"]["Content"]["observed"], "tool original 7341");
    // Recovery reuses a committed result instead of returning a dispatch permit.
    assert_eq!(
        Reopened
            .Journal("s", &Run)
            .BeginCall(&Call, &SideEffect::None, &Attributes)
            .await
            .unwrap(),
        Some(Result)
    );
}

#[tokio::test]
async fn OnlyResultsOfToolsDeclaringCaptureAreCollected() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Archive = Archive();
    let Run = Seed(&Store, &Archive, true).await;
    let Journal = Store.Journal("s", &Run);
    let Result = |Name: &str, IsError| ToolResult {
        CallId: Name.into(),
        Name: Name.into(),
        Content: json!({"Source":"a payload its tool may keep out of memory"}),
        IsError,
        Artifacts: vec![],
        Receipt: None,
        Skill: None,
    };
    // The declaration decides in both directions; the tool name decides nothing.
    for (Name, Attributes) in [
        (
            "Read",
            ArmillaryServerPorts::ToolAttributePolicy::Plain("Read"),
        ),
        (
            "WebSearch",
            ArmillaryServerPorts::ToolAttributePolicy::Plain("WebSearch").Captured(),
        ),
    ] {
        let Call = ToolCall {
            Id: Name.into(),
            Name: Name.into(),
            Arguments: json!({}),
        };
        let Result = Result(Name, false);
        Journal
            .BeginCall(&Call, &SideEffect::None, &Attributes)
            .await
            .unwrap();
        Journal.RecordCallResult(&Result).await.unwrap();
        assert_eq!(Journal.SavedCall(&Call).await.unwrap(), Some(Result));
    }
    // A rejection is recorded under the same declaration as a dispatched call.
    for (Name, Attributes) in [
        (
            "Edit",
            ArmillaryServerPorts::ToolAttributePolicy::Plain("Edit"),
        ),
        (
            "WebFetch",
            ArmillaryServerPorts::ToolAttributePolicy::Plain("WebFetch").Captured(),
        ),
    ] {
        let Call = ToolCall {
            Id: Name.into(),
            Name: Name.into(),
            Arguments: json!({}),
        };
        Journal
            .RecordRejection(&Call, &Result(Name, true), &Attributes)
            .await
            .unwrap();
    }
    let Captured = |Items: Vec<MemoryCaptureView>| {
        let mut Calls: Vec<_> = Items
            .into_iter()
            .filter_map(|Item| Item.Provenance.CallId)
            .collect();
        Calls.sort();
        Calls
    };
    let Captures = Store.MemoryCaptures(&Archive, "w").await.unwrap().Items;
    assert_eq!(Captures.len(), 3); // The initial user message and the two captured results.
    assert_eq!(Captured(Captures), ["WebFetch", "WebSearch"]);
    // An operator can explicitly backfill all tool results, including rejections.
    let Later: MemoryArchiveDefinition = serde_json::from_value(json!({"Id":"Later","Revision":1,"Identity":{"Authority":"Host","SpaceId":"Later"},"Scope":{"Kind":"Project","Key":"Later"},"WorkspaceIds":["w"],"MaxSourceBytes":65536,"MaxTotalBytes":1048576,"MaxVersions":100})).unwrap();
    let Request:MemoryBackfillRequest=serde_json::from_value(json!({"OperationId":"declared","SessionId":"s","Policy":{"Revision":1,"MaxRecordBytes":65536},"Include":{"UserMessages":false,"AgentReplies":false,"ToolResults":true},"Limit":20})).unwrap();
    let Backfill = Store.BackfillMemory(&Later, "w", &Request).await.unwrap();
    assert_eq!(Backfill.CaptureIds.len(), 4);
    assert!(!Backfill.Remaining);
    assert_eq!(
        Captured(Store.MemoryCaptures(&Later, "w").await.unwrap().Items),
        ["Edit", "Read", "WebFetch", "WebSearch"]
    );
}

#[tokio::test]
async fn ExpiredLeaseCannotPublishAndPendingSourceIsRetentionPinned() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Archive = Archive();
    Seed(&Store, &Archive, true).await;
    let First = Store.ClaimMemoryCapture(0, 100).await.unwrap().unwrap();
    assert!(Store.ClaimMemoryCapture(99, 100).await.unwrap().is_none());
    let Second = Store.ClaimMemoryCapture(100, 100).await.unwrap().unwrap();
    assert!(Second.Epoch > First.Epoch);
    assert_eq!(
        Store
            .CompleteMemoryCapture(&First, 101)
            .await
            .unwrap_err()
            .Code,
        "Memory.CaptureLease"
    );
    let Pool = Database(Dir.path()).await;
    assert!(
        sqlx::query("DELETE FROM Messages WHERE SessionId='s'")
            .execute(&Pool)
            .await
            .is_err()
    );
    let View = Store.CompleteMemoryCapture(&Second, 101).await.unwrap();
    assert_eq!(View.State, MemoryCaptureState::Captured);
    sqlx::query("DELETE FROM Messages WHERE SessionId='s'")
        .execute(&Pool)
        .await
        .unwrap();
    assert_eq!(
        Store
            .ReadSource(&Archive, "w", View.Source.as_ref().unwrap())
            .await
            .unwrap()
            .unwrap()
            .Content,
        "原始用户内容 8642"
    );
}

#[tokio::test]
async fn ArchiveFailureRollsBackPartialSourceAndRetriesWithoutToolReplay() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Archive = Archive();
    Seed(&Store, &Archive, true).await;
    let Pool = Database(Dir.path()).await;
    sqlx::raw_sql("CREATE TRIGGER rejectSource BEFORE INSERT ON MemorySourceVersions BEGIN SELECT RAISE(ABORT,'simulated interrupted archive write'); END;").execute(&Pool).await.unwrap();
    let Lease = Store.ClaimMemoryCapture(0, 1000).await.unwrap().unwrap();
    let Failed = Store.CompleteMemoryCapture(&Lease, 1).await.unwrap();
    assert_eq!(Failed.State, MemoryCaptureState::Pending);
    let Count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM MemorySourceHeads")
        .fetch_one(&Pool)
        .await
        .unwrap();
    assert_eq!(Count, 0);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM Messages")
            .fetch_one(&Pool)
            .await
            .unwrap(),
        1
    );
    sqlx::query("DROP TRIGGER rejectSource")
        .execute(&Pool)
        .await
        .unwrap();
    assert!(Store.ClaimMemoryCapture(10, 1000).await.unwrap().is_none());
    Drain(&Store, 3000).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM MemorySourceVersions")
            .fetch_one(&Pool)
            .await
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn QuotaFailureIsObservableAndExplicitRetryUsesCurrentAuthorizedLimits() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let mut Archive = Archive();
    Archive.MaxVersions = 1;
    let First:MemorySourceWrite=serde_json::from_value(json!({"OperationId":"Import","SourceId":"prior","ExpectedRevision":0,"Actor":"External","Provenance":{"Kind":"Document","RecordId":"prior"},"MediaType":"text/plain","Content":"preexisting"})).unwrap();
    Store.WriteSource(&Archive, "w", &First).await.unwrap();
    Seed(&Store, &Archive, true).await;
    let Lease = Store.ClaimMemoryCapture(0, 1000).await.unwrap().unwrap();
    let Failed = Store.CompleteMemoryCapture(&Lease, 1).await.unwrap();
    assert_eq!(Failed.State, MemoryCaptureState::Failed);
    assert_eq!(Failed.ErrorCode.as_deref(), Some("Memory.Quota"));
    Archive.Revision = 2;
    Archive.MaxVersions = 10;
    assert_eq!(
        Store
            .RetryMemoryCapture(&Archive, "other", &Failed.Id, Failed.LeaseEpoch)
            .await
            .unwrap_err()
            .Code,
        "Memory.Workspace"
    );
    Store
        .RetryMemoryCapture(&Archive, "w", &Failed.Id, Failed.LeaseEpoch)
        .await
        .unwrap();
    assert!(
        Store
            .RetryMemoryCapture(&Archive, "w", &Failed.Id, Failed.LeaseEpoch)
            .await
            .is_err()
    );
    Drain(&Store, 2).await;
}

#[tokio::test]
async fn BackupRestoresQueuedEvidenceAndExpiredWorkWithoutResampling() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Archive = Archive();
    Seed(&Store, &Archive, true).await;
    let Old = Store.ClaimMemoryCapture(0, 100).await.unwrap().unwrap();
    let Backup = Dir.path().join("backup");
    Store.Backup(&Backup).await.unwrap();
    let Restored = Dir.path().join("restored");
    Store::Restore(&Backup, &Restored).await.unwrap();
    let Restored = Store::Open(&Restored).await.unwrap();
    let Lease = Restored
        .ClaimMemoryCapture(101, 1000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Old.Id, Lease.Id);
    assert!(Lease.Epoch > Old.Epoch);
    let Saved = Restored.CompleteMemoryCapture(&Lease, 102).await.unwrap();
    assert!(Saved.Source.is_some());
    assert!(
        Restored
            .ClaimMemoryCapture(103, 1000)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn DuplicateAliasesAndForeignWorkspacesFailBeforeCapture() {
    let Archive = Archive();
    let mut Snapshot = Snapshot(&Archive, true);
    assert!(
        ArmillaryServerPorts::MemoryCapture::ValidatePolicy(
            &Snapshot,
            Some("w"),
            Some("other-host")
        )
        .is_err()
    );
    assert!(
        ArmillaryServerPorts::MemoryCapture::ValidatePolicy(
            &Snapshot,
            Some("other-work"),
            Some("Host")
        )
        .is_err()
    );
    let Binding = Snapshot.Recipe.SourceMemory.as_ref().unwrap().Bindings["Project"].clone();
    Snapshot
        .Recipe
        .SourceMemory
        .as_mut()
        .unwrap()
        .Bindings
        .insert("Second".into(), Binding);
    Snapshot
        .MemoryArchives
        .as_mut()
        .unwrap()
        .insert("Second".into(), Archive);
    assert!(
        ArmillaryServerPorts::MemoryCapture::ValidatePolicy(&Snapshot, Some("w"), Some("Host"))
            .is_err()
    );
    // Extraction itself never uses invisible provider continuation data.
    let Message = TextMessage("Assistant", "visible");
    assert!(ArmillaryServerPorts::MemoryCapture::MessageSource("s", "r", &Message, 1).is_none());
}

#[tokio::test]
async fn PermissionRevocationAndCancellationFenceOldWorkersAndOriginalReads() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Archive = Archive();
    Store
        .PublishConfig("MemoryArchives", 0, json!(Archive))
        .await
        .unwrap();
    let mut Alias = Archive.clone();
    Alias.Id = "shadow".into();
    assert!(
        Store
            .PublishConfig("MemoryArchives", 0, json!(Alias))
            .await
            .is_err()
    );
    let Run = Seed(&Store, &Archive, true).await;
    Drain(&Store, 0).await;
    let Saved = Store.MemoryCaptures(&Archive, "w").await.unwrap().Items[0]
        .Source
        .clone()
        .unwrap();
    Store
        .Journal("s", &Run)
        .AppendMessage(&TextMessage("Assistant", "later original"))
        .await
        .unwrap();
    assert!(Store.ClaimMemoryCapture(1, 1000).await.unwrap().is_none());
    BackfillReplies(&Store, &Archive).await;
    let Old = Store.ClaimMemoryCapture(1, 1000).await.unwrap().unwrap();
    let mut Revoked = Archive.clone();
    Revoked.Revision = 2;
    Revoked.WorkspaceIds = vec!["new-workspace".into()];
    Store
        .PublishConfig("MemoryArchives", 1, json!(Revoked))
        .await
        .unwrap();
    let Failed = Store.CompleteMemoryCapture(&Old, 2).await.unwrap();
    assert_eq!(Failed.State, MemoryCaptureState::Failed);
    assert_eq!(Failed.ErrorCode.as_deref(), Some("Memory.Workspace"));
    assert_eq!(
        Store
            .ReadSource(&Archive, "w", &Saved)
            .await
            .unwrap_err()
            .Code,
        "Memory.Workspace"
    );
    assert_eq!(
        Store.MemoryCaptures(&Archive, "w").await.unwrap_err().Code,
        "Memory.Workspace"
    );
    let Cancelled = Store
        .CancelMemoryCapture(&Revoked, "new-workspace", &Failed.Id, Failed.LeaseEpoch)
        .await
        .unwrap();
    assert_eq!(Cancelled.State, MemoryCaptureState::Cancelled);
    assert!(Store.CompleteMemoryCapture(&Old, 3).await.is_err());
    let mut Moved = Revoked.clone();
    Moved.Revision = 3;
    Moved.Identity.SpaceId = "new-name".into();
    assert!(
        Store
            .PublishConfig("MemoryArchives", 2, json!(Moved))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn ExplicitBackfillCheckpointsBatchesAndNeverReselectsCancelledSources() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Archive = Archive();
    let Run = Seed(&Store, &Archive, false).await;
    Store
        .Journal("s", &Run)
        .AppendMessage(&TextMessage("Assistant", "historical response"))
        .await
        .unwrap();
    let Call = ToolCall {
        Id: "call-old".into(),
        Name: "Probe".into(),
        Arguments: json!({}),
    };
    let Result:ToolResult=serde_json::from_value(json!({"CallId":Call.Id,"Name":Call.Name,"Content":{"exact":73},"IsError":false,"Artifacts":[]})).unwrap();
    Store
        .Journal("s", &Run)
        .BeginCall(
            &Call,
            &SideEffect::None,
            &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Call.Name),
        )
        .await
        .unwrap();
    Store
        .Journal("s", &Run)
        .RecordCallResult(&Result)
        .await
        .unwrap();
    let mut Request:MemoryBackfillRequest=serde_json::from_value(json!({"OperationId":"First","SessionId":"s","Policy":{"Revision":1,"MaxRecordBytes":65536},"Include":{"UserMessages":true,"AgentReplies":true,"ToolResults":true},"Limit":1})).unwrap();
    let First = Store.BackfillMemory(&Archive, "w", &Request).await.unwrap();
    assert_eq!(First.CaptureIds.len(), 1);
    assert!(First.Remaining);
    assert_eq!(
        Store.BackfillMemory(&Archive, "w", &Request).await.unwrap(),
        First
    );
    Request.Limit = 2;
    assert_eq!(
        Store
            .BackfillMemory(&Archive, "w", &Request)
            .await
            .unwrap_err()
            .Code,
        "Memory.ReceiptConflict"
    );
    Request.Limit = 1;
    Store
        .CancelMemoryCapture(&Archive, "w", &First.CaptureIds[0], 0)
        .await
        .unwrap();
    Request.OperationId = "Second".into();
    let Second = Store.BackfillMemory(&Archive, "w", &Request).await.unwrap();
    assert_eq!(Second.CaptureIds.len(), 1);
    assert!(Second.Remaining);
    Request.OperationId = "third".into();
    let Third = Store.BackfillMemory(&Archive, "w", &Request).await.unwrap();
    assert_eq!(Third.CaptureIds.len(), 1);
    assert!(!Third.Remaining);
    Request.OperationId = "fourth".into();
    let Fourth = Store.BackfillMemory(&Archive, "w", &Request).await.unwrap();
    assert!(Fourth.CaptureIds.is_empty());
    assert!(!Fourth.Remaining);
    assert_eq!(
        Store
            .BackfillMemory(&Archive, "other", &Request)
            .await
            .unwrap_err()
            .Code,
        "Memory.Workspace"
    );
    Store.Close().await;
    drop(Store);
    let Reopened = Store::Open(Dir.path()).await.unwrap();
    Drain(&Reopened, 0).await;
    let Items = Reopened.MemoryCaptures(&Archive, "w").await.unwrap().Items;
    assert_eq!(
        Items
            .iter()
            .filter(|Items| Items.State == MemoryCaptureState::Captured)
            .count(),
        2
    );
    assert_eq!(
        Items
            .iter()
            .filter(|Items| Items.State == MemoryCaptureState::Cancelled)
            .count(),
        1
    );
}
