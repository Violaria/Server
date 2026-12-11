use ArmillaryCore::{
    Memory::{self, MemoryStore},
    *,
};
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use serde_json::{Value, json};
use std::sync::Arc;
fn Snapshot(Writable: bool) -> SessionSnapshot {
    serde_json::from_value(json!({
        "Recipe":{"Id":"r","Revision":1,"ModelBinding":{"Id":"b"},"Prompts":{"Memory":{"Mode":"Reference","Reference":{"Id":"p"}}},"Permissions":{"AllowedTools":["MemoryList","MemoryRead","MemorySearch","MemoryWrite","MemoryForget"],"RequireApproval":[]},"Budget":{"MaxTurns":5,"MaxOutputTokens":2048,"TimeoutSeconds":10},"Memory":{"Bindings":{"Project":{"Space":{"Id":"notes"},"Writable":Writable}},"IndexMaxLines":200,"IndexMaxBytes":25000}},
        "Binding":{"Id":"b","Revision":1,"Instance":{"Id":"i"},"ProviderModel":"m","ContextTokens":32768,"MaxOutputTokens":512,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}},
        "Instance":{"Id":"i","Revision":1,"Driver":"vLLM","Endpoint":"http://localhost:1","ResourceGroup":"g","MaxConcurrency":1,"Parameters":{"ContextMeter":"Utf8Estimate"}},
        "Prompts":{"Memory":{"Reference":{"Id":"p","Revision":1},"Sha256":Digest(b"External"),"Content":"External","Variables":{}}},"ToolDefinitions":[],
        "MemorySpaces":{"Project":{"Id":"notes","Revision":1,"Store":"SqliteMemory","Retriever":"TextMemory","Namespace":"work-notes","WorkspaceIds":["w"],"MaxDocumentBytes":131072,"MaxTotalBytes":16777216,"MaxDocuments":1024}}
    })).unwrap()
}
async fn Context(Store: &Store, Session: &str, Snapshot: SessionSnapshot) -> SessionContext {
    Store
        .CreateSession(
            Session,
            "w",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let Request = serde_json::from_value(json!({"Input":"remember"})).unwrap();
    let (Run, _) = Store.AcceptRun(Session, "k", &Request).await.unwrap();
    Store
        .Journal(Session, &Run.Id)
        .Transition(RunState::Running, None)
        .await
        .unwrap();
    SessionContext {
        WorktreeId: None,
        ModelTools: Default::default(),
        GatewaySelection: None,
        ModelControls: None,
        SessionId: Session.into(),
        RunId: Run.Id,
        WorkspaceId: "w".into(),
        Snapshot,
        Control: Arc::new(Control::default()),
    }
}
fn Call(Id: &str, Path: &str, Expected: u64, Content: Option<&str>) -> ToolCall {
    let mut Arguments = json!({"Memory":"Project","Path":Path,"ExpectedRevision":Expected});
    if let Some(Text) = Content {
        Arguments["Content"] = json!(Text);
    }
    ToolCall {
        Id: Id.into(),
        Name: if Content.is_some() {
            "MemoryWrite"
        } else {
            "MemoryForget"
        }
        .into(),
        Arguments,
    }
}
async fn Mutate(
    Store: &Store,
    Context: &SessionContext,
    Call: &ToolCall,
) -> Result<MemoryDocument> {
    Store
        .Journal(&Context.SessionId, &Context.RunId)
        .BeginCall(
            Call,
            &SideEffect::Idempotent,
            &ArmillaryCore::ToolAttributePolicy::Plain(&Call.Name),
        )
        .await?;
    RawMutate(Store, Context, Call).await
}
async fn RawMutate(
    Store: &Store,
    Context: &SessionContext,
    Call: &ToolCall,
) -> Result<MemoryDocument> {
    Store
        .Mutate(
            Context,
            Call,
            "Project",
            Call.Arguments["Path"].as_str().unwrap(),
            Call.Arguments["ExpectedRevision"].as_u64().unwrap(),
            Call.Arguments.get("Content").and_then(Value::as_str),
        )
        .await
}
fn Space(Context: &SessionContext) -> &MemorySpaceDefinition {
    &Context.Snapshot.MemorySpaces.as_ref().unwrap()["Project"]
}
#[tokio::test]
async fn ConcurrentSessionsCasReceiptsTombstoneAbaAndRestart() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let FirstContext = Context(&Store, "a", Snapshot(true)).await;
    let SecondContext = Context(&Store, "b", Snapshot(true)).await;
    let First = Call("First", "MEMORY.md", 0, Some("Original"));
    let Doc = Mutate(&Store, &FirstContext, &First).await.unwrap();
    assert_eq!(RawMutate(&Store, &FirstContext, &First).await.unwrap(), Doc);
    assert_eq!(
        RawMutate(
            &Store,
            &FirstContext,
            &Call("First", "MEMORY.md", 0, Some("Changed args"))
        )
        .await
        .unwrap_err()
        .Code,
        "Memory.ReceiptConflict"
    );
    let FirstCall = Call("a2", "MEMORY.md", 1, Some("A"));
    let SecondCall = Call("b2", "MEMORY.md", 1, Some("B"));
    let (FirstResult, SecondResult) = tokio::join!(
        Mutate(&Store, &FirstContext, &FirstCall),
        Mutate(&Store, &SecondContext, &SecondCall)
    );
    assert_eq!(
        usize::from(FirstResult.is_ok()) + usize::from(SecondResult.is_ok()),
        1
    );
    assert_eq!(
        FirstResult.err().or(SecondResult.err()).unwrap().Code,
        "Memory.RevisionConflict"
    );
    let Forgotten = Mutate(
        &Store,
        &SecondContext,
        &Call("forget", "MEMORY.md", 2, None),
    )
    .await
    .unwrap();
    assert!(Forgotten.Deleted);
    assert_eq!(Forgotten.Revision, 3);
    assert!(Forgotten.Content.is_empty());
    assert_eq!(
        Mutate(
            &Store,
            &SecondContext,
            &Call("aba", "MEMORY.md", 0, Some("stale"))
        )
        .await
        .unwrap_err()
        .Code,
        "Memory.RevisionConflict"
    );
    let Restored = Mutate(
        &Store,
        &SecondContext,
        &Call("recreate", "MEMORY.md", 3, Some("restored")),
    )
    .await
    .unwrap();
    assert_eq!(Restored.Revision, 4);
    assert_eq!(Restored.Source.SessionId, "b");
    Store.Close().await;
    let Store = Store::Open(Dir.path()).await.unwrap();
    Store.Recover().await.unwrap();
    assert_eq!(
        MemoryStore::Read(&Store, Space(&FirstContext), "MEMORY.md")
            .await
            .unwrap()
            .unwrap(),
        Restored
    );
    // Crash after commit, before recording the tool result: original receipt is still exact.
    assert_eq!(RawMutate(&Store, &FirstContext, &First).await.unwrap(), Doc);
    assert_eq!(
        Store.Snapshot("a").await.unwrap()["Runs"][0]["State"],
        "Interrupted"
    );
}
#[tokio::test]
async fn CancellationMissingIntentReadOnlyScopeAndQuotaRejectWithoutMutation() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let AgentContext = Context(&Store, "a", Snapshot(true)).await;
    assert_eq!(
        RawMutate(
            &Store,
            &AgentContext,
            &Call("no-intent", "x.md", 0, Some("x"))
        )
        .await
        .unwrap_err()
        .Code,
        "Memory.Invalid"
    );
    let mut Forged = AgentContext.clone();
    Forged.WorkspaceId = "other".into();
    assert_eq!(
        Mutate(&Store, &Forged, &Call("wrong-scope", "x.md", 0, Some("x")))
            .await
            .unwrap_err()
            .Code,
        "Memory.Workspace"
    );
    let ReadOnly = Context(&Store, "ro", Snapshot(false)).await;
    assert_eq!(
        Mutate(&Store, &ReadOnly, &Call("ro", "x.md", 0, Some("x")))
            .await
            .unwrap_err()
            .Code,
        "Memory.ReadOnly"
    );
    let mut Limited = Snapshot(true);
    let ProjectSpace = Limited
        .MemorySpaces
        .as_mut()
        .unwrap()
        .get_mut("Project")
        .unwrap();
    ProjectSpace.MaxDocumentBytes = 5;
    ProjectSpace.MaxTotalBytes = 5;
    ProjectSpace.MaxDocuments = 1;
    let LimitedContext = Context(&Store, "limited", Limited).await;
    assert_eq!(
        Mutate(
            &Store,
            &LimitedContext,
            &Call("utf8", "x.md", 0, Some("星星"))
        )
        .await
        .unwrap_err()
        .Code,
        "Memory.Quota"
    );
    Mutate(
        &Store,
        &LimitedContext,
        &Call("small", "x.md", 0, Some("星")),
    )
    .await
    .unwrap();
    assert_eq!(
        Mutate(
            &Store,
            &LimitedContext,
            &Call("count", "y.md", 0, Some("y"))
        )
        .await
        .unwrap_err()
        .Code,
        "Memory.Quota"
    );
    Mutate(&Store, &LimitedContext, &Call("del", "x.md", 1, None))
        .await
        .unwrap();
    assert_eq!(
        Mutate(
            &Store,
            &LimitedContext,
            &Call("tombstone-count", "y.md", 0, Some("y"))
        )
        .await
        .unwrap_err()
        .Code,
        "Memory.Quota"
    );
    Store.RequestRunCancel(&AgentContext.RunId).await.unwrap();
    assert_eq!(
        Mutate(
            &Store,
            &AgentContext,
            &Call("Cancel", "cancel.md", 0, Some("x"))
        )
        .await
        .unwrap_err()
        .Code,
        "Run.Cancelled"
    );
    assert!(
        MemoryStore::Read(&Store, Space(&AgentContext), "cancel.md")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        MemoryStore::Read(&Store, Space(&AgentContext), "../outside.md")
            .await
            .is_err()
    );
}
#[tokio::test]
async fn FrozenRecallSearchAndCompleteBackupAreIndependentOfLaterEdits() {
    use Memory::MemoryRetriever;
    let Dir = tempfile::tempdir().unwrap();
    let Data = Dir.path().join("data");
    let Store = Store::Open(&Data).await.unwrap();
    let Context = Context(&Store, "a", Snapshot(true)).await;
    let Doc = Mutate(
        &Store,
        &Context,
        &Call("First", "MEMORY.md", 0, Some("星环\nSee project/topic.md")),
    )
    .await
    .unwrap();
    let Policy = Context.Snapshot.Recipe.Memory.as_ref().unwrap();
    let Bound = &Context.Snapshot.MemorySpaces.as_ref().unwrap()["Project"];
    let Index = Memory::Index("Project", Bound, Policy, Some(&Doc)).unwrap();
    let Frozen = MemoryContext {
        SessionId: "a".into(),
        RunId: Context.RunId.clone(),
        LoadedAt: "now".into(),
        Indexes: vec![Index],
    };
    assert_eq!(
        Store
            .Journal("a", &Context.RunId)
            .FreezeMemory(&Frozen)
            .await
            .unwrap(),
        Frozen
    );
    Mutate(
        &Store,
        &Context,
        &Call("change", "MEMORY.md", 1, Some("new index")),
    )
    .await
    .unwrap();
    Mutate(
        &Store,
        &Context,
        &Call(
            "topic",
            "project/topic.md",
            0,
            Some("Owner prefers sidereal clocks."),
        ),
    )
    .await
    .unwrap();
    let mut Changed = Frozen.clone();
    Changed.LoadedAt = "Later".into();
    assert_eq!(
        Store
            .Journal("a", &Context.RunId)
            .FreezeMemory(&Changed)
            .await
            .unwrap(),
        Frozen
    );
    assert_eq!(
        Store
            .RunSnapshot(&Context.RunId)
            .await
            .unwrap()
            .MemoryContext,
        Some(Frozen.clone())
    );
    let Hits = Memory::TextMemoryRetriever
        .Search(
            &Store,
            Space(&Context),
            "SIDEREAL",
            5,
            &Context.Control.Cancel,
        )
        .await
        .unwrap();
    assert_eq!(Hits.len(), 1);
    assert_eq!(Hits[0].Source.SessionId, "a");
    Mutate(
        &Store,
        &Context,
        &Call("forget-topic", "project/topic.md", 1, None),
    )
    .await
    .unwrap();
    assert!(
        Memory::TextMemoryRetriever
            .Search(
                &Store,
                Space(&Context),
                "sidereal",
                5,
                &Context.Control.Cancel
            )
            .await
            .unwrap()
            .is_empty()
    );
    Store
        .Journal("a", &Context.RunId)
        .Transition(RunState::Completed, None)
        .await
        .unwrap();
    let Backup = Dir.path().join("backup");
    Store.Backup(&Backup).await.unwrap();
    let Restored = Dir.path().join("restored");
    Store::Restore(&Backup, &Restored).await.unwrap();
    let Other = Store::Open(&Restored).await.unwrap();
    assert_eq!(
        Store.Snapshot("a").await.unwrap(),
        Other.Snapshot("a").await.unwrap()
    );
    assert_eq!(
        Store.Scan(Space(&Context)).await.unwrap(),
        Other.Scan(Space(&Context)).await.unwrap()
    );
    assert_eq!(
        RawMutate(
            &Other,
            &Context,
            &Call("First", "MEMORY.md", 0, Some("星环\nSee project/topic.md"))
        )
        .await
        .unwrap(),
        Doc
    );
    assert_eq!(
        Other.Snapshot("a").await.unwrap()["MemoryContext"],
        json!(Frozen)
    );
}
#[tokio::test]
async fn RecoveryBeforeMutationDoesNotExecuteIntent() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Context = Context(&Store, "a", Snapshot(true)).await;
    let Call = Call("Pending", "pending.md", 0, Some("never committed"));
    Store
        .Journal("a", &Context.RunId)
        .BeginCall(
            &Call,
            &SideEffect::Idempotent,
            &ArmillaryCore::ToolAttributePolicy::Plain(&Call.Name),
        )
        .await
        .unwrap();
    Store.Close().await;
    let Store = Store::Open(Dir.path()).await.unwrap();
    Store.Recover().await.unwrap();
    assert!(
        MemoryStore::Read(&Store, Space(&Context), "pending.md")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        Store.Snapshot("a").await.unwrap()["Runs"][0]["State"],
        "Interrupted"
    );
    assert!(RawMutate(&Store, &Context, &Call).await.is_err());
}
#[test]
fn UnicodeBoundsMissingIndexesAndPromptAuthority() {
    assert_eq!(Memory::BoundedIndex("星月\nsecond\nthird", 1, 4), "星");
    assert_eq!(Memory::BoundedIndex("星月\nsecond", 1, 100), "星月\n");
    let mut Snapshot = Snapshot(true);
    let Policy = Snapshot.Recipe.Memory.as_ref().unwrap();
    let Bound = &Snapshot.MemorySpaces.as_ref().unwrap()["Project"];
    let Empty = Memory::Index("Project", Bound, Policy, None).unwrap();
    assert!(!Empty.Exists);
    assert_eq!(Empty.Revision, 0);
    assert_eq!(Empty.LoadedSha256, Digest(b""));
    Memory::ValidatePolicy(&Snapshot).unwrap();
    Snapshot.Prompts.clear();
    assert!(Memory::ValidatePolicy(&Snapshot).is_err());
}

#[tokio::test]
async fn MemoryCommitChild() {
    let Ok(Path) = std::env::var("ARMILLARY_MEMORY_CRASH_DIR") else {
        return;
    };
    let Store = Store::Open(std::path::Path::new(&Path)).await.unwrap();
    let CrashContext = Context(&Store, "crash", Snapshot(true)).await;
    let Call = Call("crash-write", "crash.md", 0, Some("durable before exit"));
    Store
        .Journal("crash", &CrashContext.RunId)
        .BeginCall(
            &Call,
            &SideEffect::Idempotent,
            &ArmillaryCore::ToolAttributePolicy::Plain(&Call.Name),
        )
        .await
        .unwrap();
    if std::env::var("ARMILLARY_MEMORY_CRASH_PHASE").unwrap() == "after" {
        RawMutate(&Store, &CrashContext, &Call).await.unwrap();
    }
    std::process::exit(77);
}
#[tokio::test]
async fn AbruptProcessExitOnEitherSideOfCommitKeepsAtomicReceiptAndNeverReplays() {
    for Phase in ["before", "after"] {
        let Dir = tempfile::tempdir().unwrap();
        let Status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "MemoryCommitChild", "--nocapture"])
            .env("ARMILLARY_MEMORY_CRASH_DIR", Dir.path())
            .env("ARMILLARY_MEMORY_CRASH_PHASE", Phase)
            .status()
            .unwrap();
        assert_eq!(Status.code(), Some(77));
        let Store = Store::Open(Dir.path()).await.unwrap();
        Store.Recover().await.unwrap();
        let Snap = Store.Snapshot("crash").await.unwrap();
        assert_eq!(Snap["Runs"][0]["State"], "Interrupted");
        let Run = Snap["Runs"][0]["Id"].as_str().unwrap();
        let Context = SessionContext {
            WorktreeId: None,
            ModelTools: Default::default(),
            GatewaySelection: None,
            ModelControls: None,
            SessionId: "crash".into(),
            RunId: Run.into(),
            WorkspaceId: "w".into(),
            Snapshot: Snapshot(true),
            Control: Arc::new(Control::default()),
        };
        let Doc = MemoryStore::Read(&Store, Space(&Context), "crash.md")
            .await
            .unwrap();
        assert_eq!(Doc.is_some(), Phase == "after");
        let Receipt = RawMutate(
            &Store,
            &Context,
            &Call("crash-write", "crash.md", 0, Some("durable before exit")),
        )
        .await;
        if let Some(Doc) = Doc {
            assert_eq!(Receipt.unwrap(), Doc);
        } else {
            assert!(Receipt.is_err());
        }
        assert!(
            Snap["Messages"]
                .as_array()
                .unwrap()
                .iter()
                .all(|Message| Message["Role"] != "Tool")
        );
    }
}
