use ArmillaryCore::{
    Memory::{self, MemoryStore},
    *,
};
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use serde_json::{Value, json};
use std::sync::Arc;
fn snapshot(writable: bool) -> SessionSnapshot {
    serde_json::from_value(json!({
        "recipe":{"id":"r","revision":1,"modelBinding":{"id":"b","revision":1},"prompts":{"memory":{"mode":"reference","reference":{"id":"p","revision":1}}},"permissions":{"allowedTools":["MemoryList","MemoryRead","MemorySearch","MemoryWrite","MemoryForget"],"requireApproval":[]},"budget":{"maxTurns":5,"maxOutputTokens":2048,"timeoutSeconds":10},"memory":{"bindings":{"project":{"space":{"id":"notes","revision":1},"writable":writable}},"indexMaxLines":200,"indexMaxBytes":25000}},
        "binding":{"id":"b","revision":1,"instance":{"id":"i","revision":1},"providerModel":"m","contextTokens":32768,"maxOutputTokens":512,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}},
        "instance":{"id":"i","revision":1,"driver":"vLLM","endpoint":"http://localhost:1","resourceGroup":"g","maxConcurrency":1,"parameters":{"contextMeter":"utf8Estimate"}},
        "prompts":{"memory":{"reference":{"id":"p","revision":1},"sha256":digest(b"external"),"content":"external","variables":{}}},"toolDefinitions":[],
        "memorySpaces":{"project":{"id":"notes","revision":1,"store":"sqliteMemory","retriever":"textMemory","namespace":"work-notes","workspaceIds":["w"],"maxDocumentBytes":131072,"maxTotalBytes":16777216,"maxDocuments":1024}}
    })).unwrap()
}
async fn context(store: &Store, session: &str, snapshot: SessionSnapshot) -> SessionContext {
    store
        .createSession(
            session,
            "w",
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let request = serde_json::from_value(json!({"input":"remember"})).unwrap();
    let (run, _) = store.acceptRun(session, "k", &request).await.unwrap();
    store
        .journal(session, &run.id)
        .transition(RunState::Running, None)
        .await
        .unwrap();
    SessionContext {
        worktreeId: None,
        modelTools: Default::default(),
        gatewaySelection: None,
        modelControls: None,
        sessionId: session.into(),
        runId: run.id,
        workspaceId: "w".into(),
        snapshot,
        control: Arc::new(Control::default()),
    }
}
fn call(id: &str, path: &str, expected: u64, content: Option<&str>) -> ToolCall {
    let mut arguments = json!({"memory":"project","path":path,"expectedRevision":expected});
    if let Some(text) = content {
        arguments["content"] = json!(text);
    }
    ToolCall {
        id: id.into(),
        name: if content.is_some() {
            "MemoryWrite"
        } else {
            "MemoryForget"
        }
        .into(),
        arguments,
    }
}
async fn mutate(
    store: &Store,
    context: &SessionContext,
    call: &ToolCall,
) -> Result<MemoryDocument> {
    store
        .journal(&context.sessionId, &context.runId)
        .beginCall(
            call,
            &SideEffect::Idempotent,
            &ArmillaryCore::ToolAttributePolicy::plain(&call.name),
        )
        .await?;
    rawMutate(store, context, call).await
}
async fn rawMutate(
    store: &Store,
    context: &SessionContext,
    call: &ToolCall,
) -> Result<MemoryDocument> {
    store
        .mutate(
            context,
            call,
            "project",
            call.arguments["path"].as_str().unwrap(),
            call.arguments["expectedRevision"].as_u64().unwrap(),
            call.arguments.get("content").and_then(Value::as_str),
        )
        .await
}
fn space(context: &SessionContext) -> &MemorySpaceDefinition {
    &context.snapshot.memorySpaces.as_ref().unwrap()["project"]
}
#[tokio::test]
async fn concurrentSessionsCasReceiptsTombstoneAbaAndRestart() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let firstContext = context(&store, "a", snapshot(true)).await;
    let secondContext = context(&store, "b", snapshot(true)).await;
    let first = call("first", "MEMORY.md", 0, Some("Original"));
    let doc = mutate(&store, &firstContext, &first).await.unwrap();
    assert_eq!(rawMutate(&store, &firstContext, &first).await.unwrap(), doc);
    assert_eq!(
        rawMutate(
            &store,
            &firstContext,
            &call("first", "MEMORY.md", 0, Some("Changed args"))
        )
        .await
        .unwrap_err()
        .code,
        "memory.receiptConflict"
    );
    let firstCall = call("a2", "MEMORY.md", 1, Some("A"));
    let secondCall = call("b2", "MEMORY.md", 1, Some("B"));
    let (firstResult, secondResult) = tokio::join!(
        mutate(&store, &firstContext, &firstCall),
        mutate(&store, &secondContext, &secondCall)
    );
    assert_eq!(
        usize::from(firstResult.is_ok()) + usize::from(secondResult.is_ok()),
        1
    );
    assert_eq!(
        firstResult.err().or(secondResult.err()).unwrap().code,
        "memory.revisionConflict"
    );
    let forgotten = mutate(
        &store,
        &secondContext,
        &call("forget", "MEMORY.md", 2, None),
    )
    .await
    .unwrap();
    assert!(forgotten.deleted);
    assert_eq!(forgotten.revision, 3);
    assert!(forgotten.content.is_empty());
    assert_eq!(
        mutate(
            &store,
            &secondContext,
            &call("aba", "MEMORY.md", 0, Some("stale"))
        )
        .await
        .unwrap_err()
        .code,
        "memory.revisionConflict"
    );
    let restored = mutate(
        &store,
        &secondContext,
        &call("recreate", "MEMORY.md", 3, Some("restored")),
    )
    .await
    .unwrap();
    assert_eq!(restored.revision, 4);
    assert_eq!(restored.source.sessionId, "b");
    store.close().await;
    let store = Store::open(dir.path()).await.unwrap();
    store.recover().await.unwrap();
    assert_eq!(
        MemoryStore::read(&store, space(&firstContext), "MEMORY.md")
            .await
            .unwrap()
            .unwrap(),
        restored
    );
    // Crash after commit, before recording the tool result: original receipt is still exact.
    assert_eq!(rawMutate(&store, &firstContext, &first).await.unwrap(), doc);
    assert_eq!(
        store.snapshot("a").await.unwrap()["runs"][0]["state"],
        "interrupted"
    );
}
#[tokio::test]
async fn cancellationMissingIntentReadOnlyScopeAndQuotaRejectWithoutMutation() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let agentContext = context(&store, "a", snapshot(true)).await;
    assert_eq!(
        rawMutate(
            &store,
            &agentContext,
            &call("no-intent", "x.md", 0, Some("x"))
        )
        .await
        .unwrap_err()
        .code,
        "memory.invalid"
    );
    let mut forged = agentContext.clone();
    forged.workspaceId = "other".into();
    assert_eq!(
        mutate(&store, &forged, &call("wrong-scope", "x.md", 0, Some("x")))
            .await
            .unwrap_err()
            .code,
        "memory.workspace"
    );
    let readOnly = context(&store, "ro", snapshot(false)).await;
    assert_eq!(
        mutate(&store, &readOnly, &call("ro", "x.md", 0, Some("x")))
            .await
            .unwrap_err()
            .code,
        "memory.readOnly"
    );
    let mut limited = snapshot(true);
    let projectSpace = limited
        .memorySpaces
        .as_mut()
        .unwrap()
        .get_mut("project")
        .unwrap();
    projectSpace.maxDocumentBytes = 5;
    projectSpace.maxTotalBytes = 5;
    projectSpace.maxDocuments = 1;
    let limitedContext = context(&store, "limited", limited).await;
    assert_eq!(
        mutate(
            &store,
            &limitedContext,
            &call("utf8", "x.md", 0, Some("星星"))
        )
        .await
        .unwrap_err()
        .code,
        "memory.quota"
    );
    mutate(
        &store,
        &limitedContext,
        &call("small", "x.md", 0, Some("星")),
    )
    .await
    .unwrap();
    assert_eq!(
        mutate(
            &store,
            &limitedContext,
            &call("count", "y.md", 0, Some("y"))
        )
        .await
        .unwrap_err()
        .code,
        "memory.quota"
    );
    mutate(&store, &limitedContext, &call("del", "x.md", 1, None))
        .await
        .unwrap();
    assert_eq!(
        mutate(
            &store,
            &limitedContext,
            &call("tombstone-count", "y.md", 0, Some("y"))
        )
        .await
        .unwrap_err()
        .code,
        "memory.quota"
    );
    store.requestRunCancel(&agentContext.runId).await.unwrap();
    assert_eq!(
        mutate(
            &store,
            &agentContext,
            &call("cancel", "cancel.md", 0, Some("x"))
        )
        .await
        .unwrap_err()
        .code,
        "run.cancelled"
    );
    assert!(
        MemoryStore::read(&store, space(&agentContext), "cancel.md")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        MemoryStore::read(&store, space(&agentContext), "../outside.md")
            .await
            .is_err()
    );
}
#[tokio::test]
async fn frozenRecallSearchAndCompleteBackupAreIndependentOfLaterEdits() {
    use Memory::MemoryRetriever;
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let store = Store::open(&data).await.unwrap();
    let context = context(&store, "a", snapshot(true)).await;
    let doc = mutate(
        &store,
        &context,
        &call("first", "MEMORY.md", 0, Some("星环\nSee project/topic.md")),
    )
    .await
    .unwrap();
    let policy = context.snapshot.recipe.memory.as_ref().unwrap();
    let index = Memory::index("project", &policy.bindings["project"], policy, Some(&doc)).unwrap();
    let frozen = MemoryContext {
        sessionId: "a".into(),
        runId: context.runId.clone(),
        loadedAt: "now".into(),
        indexes: vec![index],
    };
    assert_eq!(
        store
            .journal("a", &context.runId)
            .freezeMemory(&frozen)
            .await
            .unwrap(),
        frozen
    );
    mutate(
        &store,
        &context,
        &call("change", "MEMORY.md", 1, Some("new index")),
    )
    .await
    .unwrap();
    mutate(
        &store,
        &context,
        &call(
            "topic",
            "project/topic.md",
            0,
            Some("Owner prefers sidereal clocks."),
        ),
    )
    .await
    .unwrap();
    let mut changed = frozen.clone();
    changed.loadedAt = "later".into();
    assert_eq!(
        store
            .journal("a", &context.runId)
            .freezeMemory(&changed)
            .await
            .unwrap(),
        frozen
    );
    assert_eq!(
        store
            .runSnapshot(&context.runId)
            .await
            .unwrap()
            .memoryContext,
        Some(frozen.clone())
    );
    let hits = Memory::TextMemoryRetriever
        .search(
            &store,
            space(&context),
            "SIDEREAL",
            5,
            &context.control.cancel,
        )
        .await
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].source.sessionId, "a");
    mutate(
        &store,
        &context,
        &call("forget-topic", "project/topic.md", 1, None),
    )
    .await
    .unwrap();
    assert!(
        Memory::TextMemoryRetriever
            .search(
                &store,
                space(&context),
                "sidereal",
                5,
                &context.control.cancel
            )
            .await
            .unwrap()
            .is_empty()
    );
    store
        .journal("a", &context.runId)
        .transition(RunState::Completed, None)
        .await
        .unwrap();
    let backup = dir.path().join("backup");
    store.backup(&backup).await.unwrap();
    let restored = dir.path().join("restored");
    Store::restore(&backup, &restored).await.unwrap();
    let other = Store::open(&restored).await.unwrap();
    assert_eq!(
        store.snapshot("a").await.unwrap(),
        other.snapshot("a").await.unwrap()
    );
    assert_eq!(
        store.scan(space(&context)).await.unwrap(),
        other.scan(space(&context)).await.unwrap()
    );
    assert_eq!(
        rawMutate(
            &other,
            &context,
            &call("first", "MEMORY.md", 0, Some("星环\nSee project/topic.md"))
        )
        .await
        .unwrap(),
        doc
    );
    assert_eq!(
        other.snapshot("a").await.unwrap()["memoryContext"],
        json!(frozen)
    );
}
#[tokio::test]
async fn recoveryBeforeMutationDoesNotExecuteIntent() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let context = context(&store, "a", snapshot(true)).await;
    let call = call("pending", "pending.md", 0, Some("never committed"));
    store
        .journal("a", &context.runId)
        .beginCall(
            &call,
            &SideEffect::Idempotent,
            &ArmillaryCore::ToolAttributePolicy::plain(&call.name),
        )
        .await
        .unwrap();
    store.close().await;
    let store = Store::open(dir.path()).await.unwrap();
    store.recover().await.unwrap();
    assert!(
        MemoryStore::read(&store, space(&context), "pending.md")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store.snapshot("a").await.unwrap()["runs"][0]["state"],
        "interrupted"
    );
    assert!(rawMutate(&store, &context, &call).await.is_err());
}
#[test]
fn unicodeBoundsMissingIndexesAndPromptAuthority() {
    assert_eq!(Memory::boundedIndex("星月\nsecond\nthird", 1, 4), "星");
    assert_eq!(Memory::boundedIndex("星月\nsecond", 1, 100), "星月\n");
    let mut snapshot = snapshot(true);
    let policy = snapshot.recipe.memory.as_ref().unwrap();
    let empty = Memory::index("project", &policy.bindings["project"], policy, None).unwrap();
    assert!(!empty.exists);
    assert_eq!(empty.revision, 0);
    assert_eq!(empty.loadedSha256, digest(b""));
    Memory::validatePolicy(&snapshot).unwrap();
    snapshot.prompts.clear();
    assert!(Memory::validatePolicy(&snapshot).is_err());
}

#[tokio::test]
async fn memoryCommitChild() {
    let Ok(path) = std::env::var("ARMILLARY_MEMORY_CRASH_DIR") else {
        return;
    };
    let store = Store::open(std::path::Path::new(&path)).await.unwrap();
    let crashContext = context(&store, "crash", snapshot(true)).await;
    let call = call("crash-write", "crash.md", 0, Some("durable before exit"));
    store
        .journal("crash", &crashContext.runId)
        .beginCall(
            &call,
            &SideEffect::Idempotent,
            &ArmillaryCore::ToolAttributePolicy::plain(&call.name),
        )
        .await
        .unwrap();
    if std::env::var("ARMILLARY_MEMORY_CRASH_PHASE").unwrap() == "after" {
        rawMutate(&store, &crashContext, &call).await.unwrap();
    }
    std::process::exit(77);
}
#[tokio::test]
async fn abruptProcessExitOnEitherSideOfCommitKeepsAtomicReceiptAndNeverReplays() {
    for phase in ["before", "after"] {
        let dir = tempfile::tempdir().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "memoryCommitChild", "--nocapture"])
            .env("ARMILLARY_MEMORY_CRASH_DIR", dir.path())
            .env("ARMILLARY_MEMORY_CRASH_PHASE", phase)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(77));
        let store = Store::open(dir.path()).await.unwrap();
        store.recover().await.unwrap();
        let snap = store.snapshot("crash").await.unwrap();
        assert_eq!(snap["runs"][0]["state"], "interrupted");
        let run = snap["runs"][0]["id"].as_str().unwrap();
        let context = SessionContext {
            worktreeId: None,
            modelTools: Default::default(),
            gatewaySelection: None,
            modelControls: None,
            sessionId: "crash".into(),
            runId: run.into(),
            workspaceId: "w".into(),
            snapshot: snapshot(true),
            control: Arc::new(Control::default()),
        };
        let doc = MemoryStore::read(&store, space(&context), "crash.md")
            .await
            .unwrap();
        assert_eq!(doc.is_some(), phase == "after");
        let receipt = rawMutate(
            &store,
            &context,
            &call("crash-write", "crash.md", 0, Some("durable before exit")),
        )
        .await;
        if let Some(doc) = doc {
            assert_eq!(receipt.unwrap(), doc);
        } else {
            assert!(receipt.is_err());
        }
        assert!(
            snap["messages"]
                .as_array()
                .unwrap()
                .iter()
                .all(|message| message["role"] != "tool")
        );
    }
}
