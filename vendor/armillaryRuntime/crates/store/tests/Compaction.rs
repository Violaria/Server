use ArmillaryCore::*;
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use async_trait::async_trait;
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

async fn seed(store: &Store) -> SessionSnapshot {
    seedWithMemory(store, false).await
}
async fn seedWithMemory(store: &Store, memory: bool) -> SessionSnapshot {
    let mut snapshot: SessionSnapshot = serde_json::from_value(json!({
        "recipe":{"id":"r","revision":1,"modelBinding":{"id":"b","revision":1},"prompts":{"system":{"mode":"none"},"compact":{"mode":"reference","reference":{"id":"summary","revision":1}}},"permissions":{"allowedTools":[],"requireApproval":[]},"budget":{"maxTurns":4,"maxOutputTokens":1024,"timeoutSeconds":10},"compaction":{"keepRecentRounds":1,"maxSummaryTokens":128}},
        "binding":{"id":"b","revision":1,"instance":{"id":"i","revision":1},"providerModel":"m","contextTokens":32768,"maxOutputTokens":512,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}},
        "instance":{"id":"i","revision":1,"driver":"vLLM","endpoint":"http://localhost:1","resourceGroup":"g","maxConcurrency":1,"parameters":{"contextMeter":"utf8Estimate"}},
        "prompts":{"compact":{"reference":{"id":"summary","revision":1},"sha256":digest(b"External summary instruction"),"content":"External summary instruction","variables":{}}},"toolDefinitions":[],"configurationDigest":"fixture"
    })).unwrap();
    if memory {
        snapshot.recipe.memory=Some(serde_json::from_value(json!({"bindings":{"project":{"space":{"id":"notes","revision":1},"writable":false}},"indexMaxLines":200,"indexMaxBytes":25000})).unwrap());
        snapshot.memorySpaces=Some(serde_json::from_value(json!({"project":{"id":"notes","revision":1,"store":"sqliteMemory","retriever":"textMemory","namespace":"w","workspaceIds":["w"],"maxDocumentBytes":131072,"maxTotalBytes":16777216,"maxDocuments":1024}})).unwrap());
        snapshot.prompts.insert("memory".into(),serde_json::from_value(json!({"reference":{"id":"memory","revision":1},"content":"Do not summarize permanent memory.","sha256":digest(b"Do not summarize permanent memory."),"variables":{}})).unwrap());
    }
    store
        .createSession(
            "s",
            "w",
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let request: RunRequest =
        serde_json::from_value(json!({"input":"old detail ".repeat(100)})).unwrap();
    let (run, _) = store.acceptRun("s", "seed", &request).await.unwrap();
    let journal = store.journal("s", &run.id);
    for (role, content) in [
        ("assistant", "old answer ".repeat(100)),
        ("user", "recent request".into()),
        ("assistant", "recent answer".into()),
    ] {
        journal
            .appendMessage(&textMessage(role, content))
            .await
            .unwrap();
    }
    journal.transition(RunState::Completed, None).await.unwrap();
    snapshot
}
struct NoTools;
#[async_trait]
impl ToolHost for NoTools {
    async fn loadMemory(&self, context: &SessionContext) -> Result<Option<MemoryContext>> {
        let Some(policy) = &context.snapshot.recipe.memory else {
            return Ok(None);
        };
        Ok(Some(MemoryContext {
            sessionId: context.sessionId.clone(),
            runId: context.runId.clone(),
            loadedAt: "now".into(),
            indexes: vec![Memory::index(
                "project",
                &policy.bindings["project"],
                policy,
                None,
            )?],
        }))
    }

    fn describe(&self) -> Vec<ToolSpec> {
        vec![]
    }
    fn validate(&self, _: &ToolCall) -> Result<ToolSpec> {
        panic!("summary invoked tool")
    }
    async fn invoke(
        &self,
        _: &SessionContext,
        _: &ToolCall,
        _: &dyn EventSink,
    ) -> Result<ToolResult> {
        panic!("summary invoked tool")
    }
}
struct Model {
    calls: AtomicUsize,
    mode: &'static str,
    store: Store,
}
#[async_trait]
impl LanguageModel for Model {
    async fn measureContext(
        &self,
        context: &SessionContext,
        messages: &[Message],
        _: &[ToolSpec],
        budget: u64,
    ) -> Result<ContextMeasurement> {
        let total = messages
            .iter()
            .flat_map(|message| &message.blocks)
            .filter_map(|block| block.text.as_ref())
            .map(|text| text.len() as u64)
            .sum::<u64>()
            + 16;
        Context::measurement(
            &context.snapshot.binding,
            "utf8Estimate",
            total,
            None,
            budget,
        )
    }
    async fn generate(
        &self,
        context: &SessionContext,
        messages: &[Message],
        tools: &[ToolSpec],
        budget: u64,
        events: &dyn EventSink,
    ) -> Result<ModelOutput> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        assert!(tools.is_empty());
        assert!(context.snapshot.memoryContext.is_none());
        assert!(!context.snapshot.prompts.contains_key("memory"));
        assert_eq!(
            messages[messages.len() - 2].blocks[0].text.as_deref(),
            Some("External summary instruction")
        );
        assert_eq!(budget, 128);
        assert_eq!(
            context.snapshot.prompts["system"].content,
            "External summary instruction"
        );
        assert!(
            messages
                .iter()
                .flat_map(|message| &message.blocks)
                .any(|block| block.text.as_deref() == Some("Keep paths"))
        );
        events
            .emit("model.text", json!({"text":"private partial"}))
            .await?;
        events
            .emit(
                "extension.context.measured",
                json!({"invalid":"must not leak"}),
            )
            .await?;
        match self.mode {
            "cancel" => self.store.requestRunCancel(&context.runId).await?,
            "interrupt" => {
                context.control.interrupt();
                return Err(Fault::cancelled());
            }
            "source-limit" => return Err(Fault::new("model.contextLimit", "source too large")),
            "stale" => {
                self.store
                    .journal("s", &context.runId)
                    .appendMessage(&textMessage("user", "concurrent change"))
                    .await?
            }
            _ => (),
        }
        let mut message = textMessage(
            "assistant",
            match self.mode {
                "empty" => String::new(),
                "larger" => "x".repeat(5000),
                _ => "Summary of earlier work.".into(),
            },
        );
        if self.mode == "tool" {
            message.blocks.push(
                serde_json::from_value(
                    json!({"kind":"toolCall","toolCall":{"id":"bad","name":"Read","arguments":{}}}),
                )
                .unwrap(),
            );
        }
        Ok(ModelOutput {
            message,
            outputTokens: if self.mode == "budget" { 129 } else { 24 },
        })
    }
}
async fn compact(
    store: &Store,
    snapshot: SessionSnapshot,
    key: &str,
    mode: &'static str,
    attempt: Option<String>,
) -> (RunView, Result<()>) {
    let request: RunRequest = serde_json::from_value(
        json!({"input":"/compact","compaction":{"instructions":"Keep paths"}}),
    )
    .unwrap();
    let request = RunRequest {
        controls: None,
        attemptOf: attempt,
        ..request
    };
    let (run, _) = store.acceptRun("s", key, &request).await.unwrap();
    let runtime = Runtime {
        model: Arc::new(Model {
            calls: AtomicUsize::new(0),
            mode,
            store: store.clone(),
        }),
        tools: Arc::new(NoTools),
        hooks: std::sync::Arc::new(ArmillaryCore::Hooks::NoHooks),
    };
    let context = SessionContext {
        worktreeId: None,
        modelTools: Default::default(),
        gatewaySelection: None,
        modelControls: None,
        sessionId: "s".into(),
        runId: run.id.clone(),
        workspaceId: "w".into(),
        snapshot,
        control: Arc::new(Control::default()),
    };
    let result = runtime
        .runCompaction(
            context,
            store.journal("s", &run.id),
            request.compaction.as_ref().unwrap(),
        )
        .await;
    (store.run(&run.id).await.unwrap(), result)
}
#[tokio::test]
async fn committedProjectionPreservesAuditAndSurvivesRepeatRestartBackupAndIdempotency() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&dir.path().join("data")).await.unwrap();
    let snapshot = seed(&store).await;
    let original = store.snapshot("s").await.unwrap()["messages"].clone();
    let queued: SessionInputRequest =
        serde_json::from_value(json!({"input":"pending operator message","priority":"next"}))
            .unwrap();
    let queued = store.enqueueInput("s", "pending", &queued).await.unwrap();
    let (run, result) = compact(&store, snapshot.clone(), "c1", "ok", None).await;
    result.unwrap();
    assert_eq!(
        store.input("s", &queued.id).await.unwrap().state,
        InputState::Pending
    );
    assert_eq!(run.state, RunState::Completed);
    let full = store.snapshot("s").await.unwrap();
    assert_eq!(full["messages"], original);
    assert!(full.get("contextMeasurement").is_none());
    let projected = store.journal("s", &run.id).messages().await.unwrap();
    assert_eq!(projected.len(), 2);
    assert_eq!(projected[0].role, "user");
    assert_eq!(
        projected[1],
        serde_json::from_value::<Message>(original[3].clone()).unwrap()
    );
    let request = serde_json::from_value(
        json!({"input":"/compact","compaction":{"instructions":"Keep paths"}}),
    )
    .unwrap();
    let (same, accepted) = store.acceptRun("s", "c1", &request).await.unwrap();
    assert!(!accepted);
    assert_eq!(same.id, run.id);
    let events = store.events("s", 0, 256).await.unwrap();
    assert!(!events.iter().any(|event| event.r#type == "model.text"));
    assert_eq!(
        events
            .iter()
            .filter(|event| event.r#type == "run.state"
                && event.runId.as_ref() == Some(&run.id)
                && event.payload["state"] == "completed")
            .count(),
        1
    );
    store.close().await;
    let store = Store::open(&dir.path().join("data")).await.unwrap();
    store.recover().await.unwrap();
    assert_eq!(
        store.journal("s", &run.id).messages().await.unwrap(),
        projected
    );
    store
        .setSessionState("s", SessionState::Active)
        .await
        .unwrap();
    let request = serde_json::from_value(json!({"input":"more detail ".repeat(100)})).unwrap();
    let (next, _) = store.acceptRun("s", "next", &request).await.unwrap();
    store
        .journal("s", &next.id)
        .appendMessage(&textMessage("assistant", "new answer"))
        .await
        .unwrap();
    store
        .journal("s", &next.id)
        .transition(RunState::Completed, None)
        .await
        .unwrap();
    let audit = store.snapshot("s").await.unwrap()["messages"].clone();
    let (_, result) = compact(&store, snapshot, "c2", "ok", None).await;
    result.unwrap();
    let twice = store.snapshot("s").await.unwrap();
    assert_eq!(twice["compaction"]["parentId"], full["compaction"]["id"]);
    assert_eq!(twice["messages"], audit);
    store.backup(&dir.path().join("backup")).await.unwrap();
    Store::restore(&dir.path().join("backup"), &dir.path().join("restored"))
        .await
        .unwrap();
    let restored = Store::open(&dir.path().join("restored")).await.unwrap();
    assert_eq!(restored.snapshot("s").await.unwrap(), twice);
    assert_eq!(
        restored.journal("s", &run.id).messages().await.unwrap(),
        store.journal("s", &run.id).messages().await.unwrap()
    );
}
#[tokio::test]
async fn failuresAndDurableCancelDoNotPublishAProjection() {
    for mode in [
        "cancel",
        "interrupt",
        "empty",
        "larger",
        "tool",
        "budget",
        "source-limit",
        "stale",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).await.unwrap();
        let snapshot = seed(&store).await;
        let original = store.snapshot("s").await.unwrap()["messages"].clone();
        let (run, result) = compact(&store, snapshot.clone(), "c", mode, None).await;
        assert!(result.is_err(), "{mode}");
        let view = store.snapshot("s").await.unwrap();
        assert!(view.get("compaction").is_none(), "{mode}");
        if mode != "stale" {
            assert_eq!(view["messages"], original, "{mode}");
        }
        assert_eq!(
            run.state,
            match mode {
                "cancel" => RunState::Cancelled,
                "interrupt" => RunState::Interrupted,
                _ => RunState::Failed,
            }
        );
        if mode == "interrupt" {
            let wrong: RunRequest =
                serde_json::from_value(json!({"input":"hello","attemptOf":run.id})).unwrap();
            assert_eq!(
                store
                    .acceptRun("s", "wrong", &wrong)
                    .await
                    .unwrap_err()
                    .code,
                "workflow.attemptSelector"
            );
            let (_, retry) = compact(&store, snapshot, "retry", "ok", Some(run.id)).await;
            retry.unwrap();
        }
    }
}
#[tokio::test]
async fn acceptedCrashRecoversWithoutControlMessageOrPartialCheckpoint() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let snapshot = seed(&store).await;
    let original = store.snapshot("s").await.unwrap()["messages"].clone();
    let request = serde_json::from_value(
        json!({"input":"/compact","compaction":{"instructions":"Keep paths"}}),
    )
    .unwrap();
    let (run, _) = store.acceptRun("s", "crash", &request).await.unwrap();
    store.close().await;
    let store = Store::open(dir.path()).await.unwrap();
    store.recover().await.unwrap();
    assert_eq!(
        store.run(&run.id).await.unwrap().state,
        RunState::Interrupted
    );
    let full = store.snapshot("s").await.unwrap();
    assert_eq!(full["messages"], original);
    assert!(full.get("compaction").is_none());
    let (_, result) = compact(&store, snapshot, "retry", "ok", Some(run.id)).await;
    result.unwrap();
}

#[tokio::test]
async fn memoryIsFrozenForCompactionMeasurementButExcludedFromSummarySampling() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let snapshot = seedWithMemory(&store, true).await;
    let (run, result) = compact(&store, snapshot, "memory-compact", "ok", None).await;
    result.unwrap();
    let frozen = store.runSnapshot(&run.id).await.unwrap();
    assert!(frozen.memoryContext.is_some());
    assert!(frozen.prompts.contains_key("memory"));
    assert!(
        store
            .snapshot("s")
            .await
            .unwrap()
            .get("memoryContext")
            .is_some()
    );
}
#[tokio::test]
async fn theTaskMemoFollowsTheSummaryWithOpenTasksOnly() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&dir.path().join("data")).await.unwrap();
    let snapshot = seed(&store).await;
    let request: RunRequest = serde_json::from_value(json!({"input":"note the tasks"})).unwrap();
    let (run, _) = store.acceptRun("s", "memo", &request).await.unwrap();
    let input: TaskMemoInput = serde_json::from_value(json!({
        "operation":"update",
        "summary":"Ship the release",
        "tasks":[{"id":"t1","title":"Build","state":"done"},{"id":"t2","title":"Deploy","state":"pending"}]
    }))
    .unwrap();
    store
        .updateTaskMemo("s", &run.id, "call", &input)
        .await
        .unwrap();
    let journal = store.journal("s", &run.id);
    journal
        .appendMessage(&textMessage("assistant", "noted"))
        .await
        .unwrap();
    journal.transition(RunState::Completed, None).await.unwrap();
    let (compacted, result) = compact(&store, snapshot, "c1", "ok", None).await;
    result.unwrap();
    let projected = store.journal("s", &compacted.id).messages().await.unwrap();
    let checkpoint = store.snapshot("s").await.unwrap()["compaction"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(projected[1].id, format!("compaction:{checkpoint}:taskMemo"));
    let text = projected[1].blocks[0].text.as_deref().unwrap();
    let memo: serde_json::Value = serde_json::from_str(text).unwrap();
    assert_eq!(memo["taskMemo"]["summary"], "Ship the release");
    assert_eq!(
        memo["taskMemo"]["tasks"],
        json!([{"id":"t2","title":"Deploy","state":"pending"}])
    );
    assert_eq!(memo["taskMemo"]["finished"], 1);
}
