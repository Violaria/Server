use ArmillaryCore::*;
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use async_trait::async_trait;
use serde_json::{Value, json};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

struct NoTools;
#[async_trait]
impl ToolHost for NoTools {
    fn describe(&self) -> Vec<ToolSpec> {
        vec![]
    }
    fn validate(&self, _: &ToolCall) -> Result<ToolSpec> {
        panic!("summary tool")
    }
    async fn invoke(
        &self,
        _: &SessionContext,
        _: &ToolCall,
        _: &dyn EventSink,
    ) -> Result<ToolResult> {
        panic!("summary tool")
    }
}
async fn seed(store: &Store, automatic: bool, mode: &str) -> SessionSnapshot {
    let mut value = json!({
     "recipe":{"id":"r","revision":1,"modelBinding":{"id":"b","revision":1},"prompts":{"system":{"mode":"none"},"compact":{"mode":"reference","reference":{"id":"summary","revision":1}},"compactChunk":{"mode":"reference","reference":{"id":"rolling","revision":1}}},"permissions":{"allowedTools":[],"requireApproval":[]},"budget":{"maxTurns":4,"maxOutputTokens":4096,"timeoutSeconds":10},"compaction":{"keepRecentRounds":1,"maxSummaryTokens":256,"chunked":{"maxCalls":32,"maxTotalOutputTokens":2048,"maxSourceBytes":32768}}},
     "binding":{"id":"b","revision":1,"instance":{"id":"i","revision":1},"providerModel":"m","contextTokens":2200,"maxOutputTokens":512,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}},
     "instance":{"id":"i","revision":1,"driver":"vLLM","endpoint":"http://localhost:1","resourceGroup":"g","maxConcurrency":1,"parameters":{"contextMeter":"utf8Estimate"}},
     "prompts":{"compact":{"reference":{"id":"summary","revision":1},"sha256":digest(b"External summary"),"content":"External summary","variables":{}},"compactChunk":{"reference":{"id":"rolling","revision":1},"sha256":digest(b"External rolling summary"),"content":"External rolling summary","variables":{}}},"toolDefinitions":[],"configurationDigest":"fixture"
    });
    if automatic {
        value["recipe"]["compaction"]["automatic"] =
            json!({"headroomTokens":1000,"maxAttemptsPerRun":2,"maxConsecutiveFailures":3});
    }
    match mode {
        "calls" => value["recipe"]["compaction"]["chunked"]["maxCalls"] = json!(1),
        "budget" => value["recipe"]["compaction"]["chunked"]["maxTotalOutputTokens"] = json!(32),
        "source" => value["recipe"]["compaction"]["chunked"]["maxSourceBytes"] = json!(100),
        "timeout" => value["recipe"]["budget"]["timeoutSeconds"] = json!(1),
        "missing-prompt" => {
            value["prompts"]
                .as_object_mut()
                .unwrap()
                .remove("compactChunk");
        }
        _ => (),
    }
    let snapshot: SessionSnapshot = serde_json::from_value(value).unwrap();
    store
        .createSession(
            "s",
            "w",
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let request = serde_json::from_value(json!({"input":"original task ALPHA"})).unwrap();
    let (run, _) = store.acceptRun("s", "seed", &request).await.unwrap();
    let journal = store.journal("s", &run.id);
    let large = if mode == "fast" {
        "small".into()
    } else {
        "中文 🌙 λ ALPHA OMEGA ".repeat(420)
    };
    let call:Message=serde_json::from_value(json!({"id":"a","role":"assistant","blocks":[{"kind":"toolCall","toolCall":{"id":"read","name":"Read","arguments":{"path":"file"}}}]})).unwrap();
    let result:Message=serde_json::from_value(json!({"id":"t","role":"tool","blocks":[{"kind":"toolResult","toolResult":{"callId":"read","name":"Read","isError":false,"artifacts":[],"content":{"text":large}}}]})).unwrap();
    for message in [
        call,
        result,
        textMessage(
            "assistant",
            if mode == "tail" {
                "tail ".repeat(600)
            } else {
                "recent answer".into()
            },
        ),
    ] {
        journal.appendMessage(&message).await.unwrap();
    }
    journal.transition(RunState::Completed, None).await.unwrap();
    snapshot
}
struct Model {
    store: Store,
    mode: &'static str,
    calls: AtomicUsize,
    fragments: Mutex<Vec<Value>>,
    budgets: Mutex<Vec<u64>>,
}
impl Model {
    fn new(store: &Store, mode: &'static str) -> Arc<Self> {
        Arc::new(Self {
            store: store.clone(),
            mode,
            calls: AtomicUsize::new(0),
            fragments: Mutex::new(vec![]),
            budgets: Mutex::new(vec![]),
        })
    }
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
        let mut bytes = context
            .snapshot
            .prompts
            .get("system")
            .map_or(0, |prompts| prompts.content.len());
        for message in messages {
            for block in &message.blocks {
                bytes += block.text.as_ref().map_or(0, |text| text.len());
                bytes += block
                    .toolResult
                    .as_ref()
                    .map_or(0, |result| result.content.to_string().len());
            }
        }
        Context::measurement(
            &context.snapshot.binding,
            "utf8Estimate",
            bytes as u64,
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
        _: &dyn EventSink,
    ) -> Result<ModelOutput> {
        let measured = self
            .measureContext(context, messages, tools, budget)
            .await?;
        Context::requireFit(&measured)?;
        if context.snapshot.prompts.contains_key("system") {
            assert!(tools.is_empty());
            assert!(budget <= 256);
            let callIndex = self.calls.fetch_add(1, Ordering::SeqCst);
            assert!(self.store.snapshot("s").await?.get("compaction").is_none());
            let chunk = context.snapshot.prompts["system"].content == "External rolling summary";
            if chunk {
                assert_eq!(messages.len(), 2);
                assert!(messages.iter().all(|message| message.role == "user"));
                assert_eq!(
                    messages.last().unwrap().blocks[0].text.as_deref(),
                    Some("External rolling summary")
                );
                let envelope: Value =
                    serde_json::from_str(messages[0].blocks[0].text.as_deref().unwrap()).unwrap();
                assert_eq!(
                    envelope["previousSummary"],
                    if callIndex == 0 {
                        ""
                    } else {
                        "ALPHA OMEGA summary"
                    }
                );
                self.fragments.lock().unwrap().push(envelope);
            }
            if callIndex == 1 {
                match self.mode {
                    "crash-before" => std::process::exit(83),
                    "fail" => return Err(Fault::new("fixture.summary", "second fragment failed")),
                    "cancel" => {
                        self.store.requestRunCancel(&context.runId).await?;
                        context.control.cancel.cancel();
                    }
                    "timeout" => std::future::pending::<()>().await,
                    _ => (),
                }
            }
            return Ok(ModelOutput {
                message: textMessage(
                    "assistant",
                    if self.mode == "capacity" {
                        "x".repeat(2100)
                    } else {
                        "ALPHA OMEGA summary".into()
                    },
                ),
                outputTokens: 32,
            });
        }
        if self.mode == "crash-after" {
            std::process::exit(84);
        }
        self.budgets.lock().unwrap().push(budget);
        assert_eq!(
            self.store.run(&context.runId).await?.state,
            RunState::Running
        );
        Ok(ModelOutput {
            message: textMessage("assistant", "done"),
            outputTokens: 1,
        })
    }
}
async fn execute(
    store: &Store,
    snapshot: SessionSnapshot,
    model: Arc<Model>,
    automatic: bool,
) -> (RunView, Result<()>) {
    let request: RunRequest = serde_json::from_value(if automatic {
        json!({"input":"continue current task"})
    } else {
        json!({"input":"/compact","compaction":{}})
    })
    .unwrap();
    let (run, _) = store.acceptRun("s", "work", &request).await.unwrap();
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
    let runtime = Runtime {
        model,
        tools: Arc::new(NoTools),
        hooks: std::sync::Arc::new(ArmillaryCore::Hooks::NoHooks),
    };
    let journal = store.journal("s", &run.id);
    let result = if automatic {
        runtime.run(context, journal).await
    } else {
        runtime
            .runCompaction(context, journal, request.compaction.as_ref().unwrap())
            .await
    };
    (store.run(&run.id).await.unwrap(), result)
}
#[tokio::test]
async fn oversizedUnicodeToolResultIsFullyCoveredAndAtomicallyRestored() {
    for automatic in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("data")).await.unwrap();
        let snapshot = seed(&store, automatic, "ok").await;
        let original = store.snapshot("s").await.unwrap()["messages"].clone();
        let source: Vec<Message> = serde_json::from_value(original.clone()).unwrap();
        let expected = ChunkedCompaction::serializedPrefix(&source[..3], 32768).unwrap();
        if !automatic {
            store.backup(&dir.path().join("before")).await.unwrap();
        }
        let model = Model::new(&store, "ok");
        let (run, result) = execute(&store, snapshot.clone(), model.clone(), automatic).await;
        result.unwrap();
        assert_eq!(run.state, RunState::Completed);
        let full = store.snapshot("s").await.unwrap();
        let compaction: ContextCompaction =
            serde_json::from_value(full["compaction"].clone()).unwrap();
        let report = compaction.chunking.as_ref().unwrap();
        assert!(report.steps.len() > 1);
        assert_eq!(
            compaction.summaryOutputTokens,
            32 * report.steps.len() as u64
        );
        assert_eq!(compaction.prompt.id, "rolling");
        assert_eq!(
            model
                .fragments
                .lock()
                .unwrap()
                .iter()
                .map(|fragment| fragment["fragment"].as_str().unwrap())
                .collect::<String>(),
            expected
        );
        ChunkedCompaction::validateEvidence(&snapshot, &compaction, &source[..3]).unwrap();
        assert_eq!(
            &full["messages"].as_array().unwrap()[..4],
            original.as_array().unwrap()
        );
        if automatic {
            assert_eq!(
                *model.budgets.lock().unwrap(),
                [snapshot.binding.maxOutputTokens]
            );
            assert_eq!(
                full["automaticCompaction"]["lastAttempt"]["chargedOutputTokens"],
                compaction.summaryOutputTokens
            );
        }
        for mutation in ["gap", "digest", "budget", "measurement"] {
            let mut bad = compaction.clone();
            let evidence = bad.chunking.as_mut().unwrap();
            match mutation {
                "gap" => evidence.steps[1].startByte += 1,
                "digest" => evidence.sourceDigest = "0".repeat(64),
                "budget" => bad.summaryOutputTokens += 1,
                _ => evidence.steps[0].measurement.fits = false,
            };
            assert!(ChunkedCompaction::validateEvidence(&snapshot, &bad, &source[..3]).is_err());
        }
        if !automatic {
            Store::restore(&dir.path().join("before"), &dir.path().join("validation"))
                .await
                .unwrap();
            let target = Store::open(&dir.path().join("validation")).await.unwrap();
            let request: RunRequest =
                serde_json::from_value(json!({"input":"/compact","compaction":{}})).unwrap();
            let (run, _) = target.acceptRun("s", "tamper", &request).await.unwrap();
            let journal = target.journal("s", &run.id);
            journal.transition(RunState::Running, None).await.unwrap();
            let mut checkpoint = compaction.clone();
            checkpoint.runId = run.id;
            let mut bad = checkpoint.clone();
            bad.chunking.as_mut().unwrap().steps[1].startByte += 1;
            assert_eq!(
                journal.commitCompaction(&bad).await.unwrap_err().code,
                "compaction.chunkEvidence"
            );
            assert!(
                target
                    .snapshot("s")
                    .await
                    .unwrap()
                    .get("compaction")
                    .is_none()
            );
            assert_eq!(
                journal
                    .commitCompaction(&checkpoint)
                    .await
                    .unwrap_err()
                    .code,
                "compaction.usage"
            );
            for step in &checkpoint.chunking.as_ref().unwrap().steps {
                let reservation = journal
                    .reserveSampling(SamplingKind::Summary, step.outputTokens)
                    .await
                    .unwrap();
                journal
                    .commitSampling(
                        &reservation,
                        &ModelOutput {
                            message: textMessage("assistant", "fixture summary"),
                            outputTokens: step.outputTokens,
                        },
                    )
                    .await
                    .unwrap();
            }
            journal.commitCompaction(&checkpoint).await.unwrap();
            assert_eq!(
                target.snapshot("s").await.unwrap()["compaction"]["id"],
                checkpoint.id
            );
        }
        store.backup(&dir.path().join("backup")).await.unwrap();
        Store::restore(&dir.path().join("backup"), &dir.path().join("restored"))
            .await
            .unwrap();
        let restored = Store::open(&dir.path().join("restored")).await.unwrap();
        assert_eq!(restored.snapshot("s").await.unwrap(), full);
    }
}
#[tokio::test]
async fn exactSessionCheckpointReusesWithoutAnotherModelCall() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let snapshot = seed(&store, false, "fast").await;
    let model = Model::new(&store, "fast");
    execute(&store, snapshot.clone(), model.clone(), false)
        .await
        .1
        .unwrap();
    let before = store.snapshot("s").await.unwrap();
    let calls = model.calls.load(Ordering::SeqCst);
    let checkpoint: ContextCompaction =
        serde_json::from_value(before["compaction"].clone()).unwrap();
    for (key, digest, expected) in [
        (
            "reuse",
            checkpoint.sourceDigest.clone(),
            RunState::Completed,
        ),
        ("different", "0".repeat(64), RunState::Failed),
    ] {
        let request: RunRequest = serde_json::from_value(json!({
            "input":"/compact","compaction":{"reuse":{"checkpointId":checkpoint.id,"sourceDigest":digest}}
        })).unwrap();
        let (run, _) = store.acceptRun("s", key, &request).await.unwrap();
        let journal = store.journal("s", &run.id);
        let runtime = Runtime {
            model: model.clone(),
            tools: Arc::new(NoTools),
            hooks: std::sync::Arc::new(ArmillaryCore::Hooks::NoHooks),
        };
        let context = SessionContext {
            worktreeId: None,
            sessionId: "s".into(),
            runId: run.id.clone(),
            workspaceId: "w".into(),
            modelTools: Default::default(),
            gatewaySelection: None,
            modelControls: None,
            control: Arc::new(Control::default()),
            snapshot: snapshot.clone(),
        };
        let result = runtime
            .runCompaction(context, journal, request.compaction.as_ref().unwrap())
            .await;
        assert_eq!(store.run(&run.id).await.unwrap().state, expected);
        if expected == RunState::Failed {
            assert_eq!(result.unwrap_err().code, "compaction.stale");
        } else {
            assert!(result.is_ok());
        }
        assert_eq!(
            store.snapshot("s").await.unwrap()["compaction"],
            before["compaction"]
        );
        assert_eq!(model.calls.load(Ordering::SeqCst), calls);
    }
}

#[tokio::test]
async fn smallSourceKeepsSingleRequestAndExternalPrompt() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let snapshot = seed(&store, false, "fast").await;
    let model = Model::new(&store, "fast");
    execute(&store, snapshot, model.clone(), false)
        .await
        .1
        .unwrap();
    let full = store.snapshot("s").await.unwrap();
    assert!(full["compaction"].get("chunking").is_none());
    assert_eq!(model.calls.load(Ordering::SeqCst), 1);
    assert_eq!(full["compaction"]["prompt"]["id"], "summary");
}
#[tokio::test]
async fn limitsLaterFailureCancelTimeoutAndOversizedTailPublishNothing() {
    for (mode, code) in [
        ("source", "compaction.sourceLimit"),
        ("calls", "compaction.chunkCalls"),
        ("budget", "budget.output"),
        ("capacity", "compaction.chunkCapacity"),
        ("fail", "fixture.summary"),
        ("cancel", "run.cancelled"),
        ("timeout", "budget.timeout"),
        ("tail", "model.contextLimit"),
        ("missing-prompt", "compaction.prompt"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).await.unwrap();
        let snapshot = seed(&store, false, mode).await;
        let original = store.snapshot("s").await.unwrap()["messages"].clone();
        let model = Model::new(&store, mode);
        let (_, result) = execute(&store, snapshot, model.clone(), false).await;
        assert_eq!(result.unwrap_err().code, code, "{mode}");
        let full = store.snapshot("s").await.unwrap();
        assert!(full.get("compaction").is_none(), "{mode}");
        assert_eq!(full["messages"], original);
        if mode == "source" {
            assert_eq!(model.calls.load(Ordering::SeqCst), 0);
        }
    }
}
#[tokio::test]
async fn automaticLaterFailureChargesConfirmedAndUnknownChunksOnly() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let snapshot = seed(&store, true, "ok").await;
    let model = Model::new(&store, "fail");
    let (_, result) = execute(&store, snapshot, model, true).await;
    assert_eq!(result.unwrap_err().code, "model.contextLimit");
    let full = store.snapshot("s").await.unwrap();
    assert!(full.get("compaction").is_none());
    assert_eq!(
        full["automaticCompaction"]["lastAttempt"]["chargedOutputTokens"],
        32 + 256 // One confirmed chunk, one unconfirmed dispatched chunk.
    );
    assert_eq!(
        full["automaticCompaction"]["lastAttempt"]["errorCode"],
        "fixture.summary"
    );
}
#[tokio::test]
async fn chunkCrashChild() {
    let Ok(path) = std::env::var("ARMILLARY_CHUNK_CRASH_PATH") else {
        return;
    };
    let store = Store::open(std::path::Path::new(&path)).await.unwrap();
    let snapshot = seed(&store, true, "ok").await;
    let mode = if std::env::var("ARMILLARY_CHUNK_CRASH_MODE").unwrap() == "before" {
        "crash-before"
    } else {
        "crash-after"
    };
    execute(&store, snapshot, Model::new(&store, mode), true)
        .await
        .1
        .unwrap();
    panic!("must exit");
}
#[tokio::test]
async fn actualExitBetweenChunksOrAfterCommitPreservesTheCorrectProjection() {
    for (mode, code) in [("before", 83), ("after", 84)] {
        let dir = tempfile::tempdir().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "chunkCrashChild"])
            .env("ARMILLARY_CHUNK_CRASH_PATH", dir.path())
            .env("ARMILLARY_CHUNK_CRASH_MODE", mode)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(code));
        let store = Store::open(dir.path()).await.unwrap();
        store.recover().await.unwrap();
        let full = store.snapshot("s").await.unwrap();
        let attempt = &full["automaticCompaction"]["lastAttempt"];
        assert_eq!(
            store
                .run(attempt["runId"].as_str().unwrap())
                .await
                .unwrap()
                .state,
            RunState::Interrupted
        );
        assert_eq!(
            attempt["state"],
            if mode == "before" {
                "interrupted"
            } else {
                "committed"
            }
        );
        assert_eq!(full.get("compaction").is_some(), mode == "after");
        if mode == "before" {
            assert_eq!(attempt["chargedOutputTokens"], 32 + 256);
        } else {
            assert!(
                full["compaction"]["chunking"]["steps"]
                    .as_array()
                    .unwrap()
                    .len()
                    > 1
            );
        }
    }
}
