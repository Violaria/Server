use ArmillaryCore::*;
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use async_trait::async_trait;
use serde_json::json;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

struct Tools;
#[async_trait]
impl ToolHost for Tools {
    fn describe(&self) -> Vec<ToolSpec> {
        vec![ToolSpec {
            attributes: ArmillaryCore::ToolAttributePolicy::plain("Read"),
            name: "Read".into(),
            description: "Read fixture".into(),
            inputSchema: json!({"type":"object"}),
            outputSchema: json!({}),
            implementationDigest: "fixture".into(),
            sideEffect: SideEffect::None,
        }]
    }
    fn validate(&self, _: &ToolCall) -> Result<ToolSpec> {
        Ok(self.describe().remove(0))
    }
    async fn invoke(
        &self,
        _: &SessionContext,
        call: &ToolCall,
        _: &dyn EventSink,
    ) -> Result<ToolResult> {
        Ok(serde_json::from_value(json!({"callId":call.id,"name":call.name,"isError":false,"artifacts":[],"content":"tool detail ".repeat(180)})).unwrap())
    }
}
async fn seed(store: &Store, automatic: bool, budget: u64, headroom: u64) -> SessionSnapshot {
    let mut value = json!({
        "recipe":{"id":"r","revision":1,"modelBinding":{"id":"b","revision":1},"prompts":{"system":{"mode":"none"},"compact":{"mode":"reference","reference":{"id":"summary","revision":1}}},"permissions":{"allowedTools":["Read"],"requireApproval":[]},"budget":{"maxTurns":6,"maxOutputTokens":budget,"timeoutSeconds":10},"compaction":{"keepRecentRounds":1,"maxSummaryTokens":256}},
        "binding":{"id":"b","revision":1,"instance":{"id":"i","revision":1},"providerModel":"m","contextTokens":8000,"maxOutputTokens":500,"capabilities":["chat","tools"],"parameters":{},"recipe":{"version":"1","profile":"agent"}},
        "instance":{"id":"i","revision":1,"driver":"vLLM","endpoint":"http://localhost:1","resourceGroup":"g","maxConcurrency":1,"parameters":{"contextMeter":"utf8Estimate"}},
        "prompts":{"compact":{"reference":{"id":"summary","revision":1},"sha256":digest(b"External summary instruction"),"content":"External summary instruction","variables":{}}},"toolDefinitions":Tools.describe(),"configurationDigest":"fixture"
    });
    if automatic {
        value["recipe"]["compaction"]["automatic"] =
            json!({"headroomTokens":headroom,"maxAttemptsPerRun":2,"maxConsecutiveFailures":3});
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
    let request = serde_json::from_value(json!({"input":"old detail ".repeat(220)})).unwrap();
    let (run, _) = store.acceptRun("s", "seed", &request).await.unwrap();
    let journal = store.journal("s", &run.id);
    journal
        .appendMessage(&textMessage("assistant", "old answer"))
        .await
        .unwrap();
    journal.transition(RunState::Completed, None).await.unwrap();
    snapshot
}
struct Model {
    store: Store,
    mode: &'static str,
    summaries: AtomicUsize,
    main: AtomicUsize,
    budgets: Mutex<Vec<u64>>,
    entered: tokio::sync::Notify,
}
impl Model {
    fn new(store: &Store, mode: &'static str) -> Arc<Self> {
        Arc::new(Self {
            store: store.clone(),
            mode,
            summaries: AtomicUsize::new(0),
            main: AtomicUsize::new(0),
            budgets: Mutex::new(vec![]),
            entered: tokio::sync::Notify::new(),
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
        let size = messages
            .iter()
            .flat_map(|message| &message.blocks)
            .map(|block| {
                block.text.as_ref().map_or(0, |text| text.len())
                    + block
                        .toolResult
                        .as_ref()
                        .map_or(0, |result| result.content.to_string().len())
            })
            .sum::<usize>() as u64;
        Context::measurement(
            &context.snapshot.binding,
            "utf8Estimate",
            size,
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
        if context
            .snapshot
            .prompts
            .get("system")
            .is_some_and(|prompts| prompts.content == "External summary instruction")
        {
            self.summaries.fetch_add(1, Ordering::SeqCst);
            assert!(tools.is_empty());
            assert_eq!(
                messages.last().unwrap().blocks[0].text.as_deref(),
                Some("External summary instruction")
            );
            assert!(budget <= 256);
            match self.mode {
                "crash-before" => std::process::exit(77),
                "cancel" => {
                    self.store.requestRunCancel(&context.runId).await?;
                    context.control.cancel.cancel();
                }
                "timeout" => std::future::pending::<()>().await,
                "pause" => {
                    self.store
                        .setSessionState("s", SessionState::Pausing)
                        .await?;
                    context.control.pause();
                    self.entered.notify_one();
                }
                "fail" => return Err(Fault::new("fixture.summary", "Summary unavailable")),
                _ => (),
            }
            return Ok(ModelOutput {
                message: textMessage("assistant", "Summary."),
                outputTokens: 20,
            });
        }
        if self.mode == "crash-after" {
            std::process::exit(78);
        }
        let turn = self.main.fetch_add(1, Ordering::SeqCst);
        self.budgets.lock().unwrap().push(budget);
        assert_eq!(
            self.store.run(&context.runId).await?.state,
            RunState::Running
        );
        // Every projection must still have valid, complete call/result groups.
        let _ = Compaction::split(messages, 0)?;
        if turn == 0 {
            assert!(
                messages
                    .iter()
                    .flat_map(|message| &message.blocks)
                    .any(|block| block.text.as_deref() == Some("current task"))
            );
        }
        let mut message = textMessage("assistant", "done");
        if self.mode == "tools" && turn < 3 {
            message.blocks.push(serde_json::from_value(json!({"kind":"toolCall","toolCall":{"id":format!("call-{turn}"),"name":"Read","arguments":{}}})).unwrap());
        }
        Ok(ModelOutput {
            message,
            outputTokens: 1,
        })
    }
}
async fn run(
    store: &Store,
    snapshot: SessionSnapshot,
    model: Arc<Model>,
    key: &str,
) -> (RunView, Result<()>) {
    let request = serde_json::from_value(json!({"input":"current task"})).unwrap();
    let (run, _) = store.acceptRun("s", key, &request).await.unwrap();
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
    let result = Runtime {
        model,
        tools: Arc::new(Tools),
        hooks: std::sync::Arc::new(ArmillaryCore::Hooks::NoHooks),
    }
    .run(context, store.journal("s", &run.id))
    .await;
    (store.run(&run.id).await.unwrap(), result)
}
#[tokio::test]
async fn automaticCheckpointsPreserveToolPairsAndRunWithActualBudgetAndRestore() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&dir.path().join("data")).await.unwrap();
    let snapshot = seed(&store, true, 5000, 6500).await;
    let original = store.snapshot("s").await.unwrap()["messages"]
        .as_array()
        .unwrap()
        .clone();
    let model = Model::new(&store, "tools");
    let (run, result) = run(&store, snapshot, model.clone(), "work").await;
    result.unwrap();
    assert_eq!(run.state, RunState::Completed);
    assert_eq!(model.summaries.load(Ordering::SeqCst), 2);
    assert_eq!(*model.budgets.lock().unwrap(), [500, 500, 500, 500]);
    let budget = store.journal("s", &run.id).budgetState().await.unwrap();
    assert_eq!(
        (
            budget.ownTokens,
            budget.delegatedTokens,
            budget.reservedTokens
        ),
        (4, 40, 0)
    );
    assert_eq!(budget.remainingTokens(), 4956);
    let full = store.snapshot("s").await.unwrap();
    assert_eq!(
        &full["messages"].as_array().unwrap()[..original.len()],
        original
    );
    assert_eq!(full["compaction"]["trigger"], "automatic");
    assert_eq!(
        full["automaticCompaction"]["lastAttempt"]["chargedOutputTokens"],
        20
    );
    assert_eq!(full["automaticCompaction"]["consecutiveFailures"], 0);
    let events = store.events("s", 0, 256).await.unwrap();
    let commits: Vec<_> = events
        .iter()
        .filter(|event| event.r#type == "extension.compaction.committed")
        .collect();
    assert_eq!(commits.len(), 2);
    assert_eq!(commits[1].payload["parentId"], commits[0].payload["id"]);
    assert_eq!(
        events
            .iter()
            .filter(|event| event.r#type == "run.state"
                && event.runId.as_ref() == Some(&run.id)
                && event.payload["state"] == "completed")
            .count(),
        1
    );
    store.backup(&dir.path().join("backup")).await.unwrap();
    Store::restore(&dir.path().join("backup"), &dir.path().join("restored"))
        .await
        .unwrap();
    let restored = Store::open(&dir.path().join("restored")).await.unwrap();
    assert_eq!(restored.snapshot("s").await.unwrap(), full);
}
#[tokio::test]
async fn failureChargesReservationAndCircuitSurvivesRestartUntilManualSuccess() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let snapshot = seed(&store, true, 5000, 6500).await;
    for index in 1..=3 {
        let model = Model::new(&store, "fail");
        run(
            &store,
            snapshot.clone(),
            model.clone(),
            &format!("failure-{index}"),
        )
        .await
        .1
        .unwrap();
        assert_eq!(*model.budgets.lock().unwrap(), [500]);
        let state = store.snapshot("s").await.unwrap();
        assert!(state.get("compaction").is_none());
        assert_eq!(state["automaticCompaction"]["consecutiveFailures"], index);
        assert_eq!(
            state["automaticCompaction"]["lastAttempt"]["chargedOutputTokens"],
            256
        );
    }
    store.close().await;
    let store = Store::open(dir.path()).await.unwrap();
    store.recover().await.unwrap();
    store
        .setSessionState("s", SessionState::Active)
        .await
        .unwrap();
    let model = Model::new(&store, "ok");
    run(&store, snapshot.clone(), model.clone(), "circuit")
        .await
        .1
        .unwrap();
    assert_eq!(model.summaries.load(Ordering::SeqCst), 0);
    assert_eq!(*model.budgets.lock().unwrap(), [500]);
    let request: RunRequest =
        serde_json::from_value(json!({"input":"/compact","compaction":{}})).unwrap();
    let (manual, _) = store.acceptRun("s", "reset", &request).await.unwrap();
    let context = SessionContext {
        worktreeId: None,
        modelTools: Default::default(),
        gatewaySelection: None,
        modelControls: None,
        sessionId: "s".into(),
        runId: manual.id.clone(),
        workspaceId: "w".into(),
        snapshot: snapshot.clone(),
        control: Arc::new(Control::default()),
    };
    Runtime {
        model: Model::new(&store, "ok"),
        tools: Arc::new(Tools),
        hooks: std::sync::Arc::new(ArmillaryCore::Hooks::NoHooks),
    }
    .runCompaction(
        context,
        store.journal("s", &manual.id),
        request.compaction.as_ref().unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        store.snapshot("s").await.unwrap()["automaticCompaction"]["consecutiveFailures"],
        0
    );
    // New raw history permits a later automatic checkpoint after the manual reset.
    store
        .journal("s", &manual.id)
        .appendMessage(&textMessage("assistant", "detail ".repeat(400)))
        .await
        .unwrap();
    let model = Model::new(&store, "ok");
    run(&store, snapshot, model.clone(), "after-reset")
        .await
        .1
        .unwrap();
    assert_eq!(model.summaries.load(Ordering::SeqCst), 1);
}
#[tokio::test]
async fn absentPolicyBelowThresholdAndLastOutputTokenDoNotSample() {
    for (automatic, budget, headroom) in [(false, 5000, 6500), (true, 5000, 100), (true, 1, 6500)] {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).await.unwrap();
        let snapshot = seed(&store, automatic, budget, headroom).await;
        let model = Model::new(&store, "ok");
        run(&store, snapshot, model.clone(), "work")
            .await
            .1
            .unwrap();
        assert_eq!(model.summaries.load(Ordering::SeqCst), 0);
        assert!(
            store
                .snapshot("s")
                .await
                .unwrap()
                .get("automaticCompaction")
                .is_none()
        );
    }
}
#[tokio::test]
async fn cancelAndAbsoluteTimeoutSettleReservationWithoutProjection() {
    for mode in ["cancel", "timeout"] {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).await.unwrap();
        let mut snapshot = seed(&store, true, 5000, 6500).await;
        snapshot.recipe.budget.timeoutSeconds = 1;
        let model = Model::new(&store, mode);
        let (run, result) = run(&store, snapshot, model.clone(), "work").await;
        assert_eq!(
            result.unwrap_err().code,
            if mode == "cancel" {
                "run.cancelled"
            } else {
                "budget.timeout"
            }
        );
        assert_eq!(
            run.state,
            if mode == "cancel" {
                RunState::Cancelled
            } else {
                RunState::Failed
            }
        );
        assert_eq!(model.main.load(Ordering::SeqCst), 0);
        let full = store.snapshot("s").await.unwrap();
        assert!(full.get("compaction").is_none());
        assert_eq!(
            full["automaticCompaction"]["lastAttempt"]["state"],
            "failed"
        );
        assert_eq!(
            full["automaticCompaction"]["lastAttempt"]["chargedOutputTokens"],
            if mode == "cancel" { 20 } else { 256 }
        );
    }
}
#[tokio::test]
async fn pauseBetweenSamplingAndCommitWaitsThenContinuesSameRun() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    let snapshot = seed(&store, true, 5000, 6500).await;
    let request = serde_json::from_value(json!({"input":"current task"})).unwrap();
    let (run, _) = store.acceptRun("s", "work", &request).await.unwrap();
    let control = Arc::new(Control::default());
    let context = SessionContext {
        worktreeId: None,
        modelTools: Default::default(),
        gatewaySelection: None,
        modelControls: None,
        sessionId: "s".into(),
        runId: run.id.clone(),
        workspaceId: "w".into(),
        snapshot,
        control: control.clone(),
    };
    let model = Model::new(&store, "pause");
    let runtime = Runtime {
        model: model.clone(),
        tools: Arc::new(Tools),
        hooks: std::sync::Arc::new(ArmillaryCore::Hooks::NoHooks),
    };
    let journal = store.journal("s", &run.id);
    let task = tokio::spawn(async move { runtime.run(context, journal).await });
    tokio::time::timeout(std::time::Duration::from_secs(2), model.entered.notified())
        .await
        .unwrap();
    let full = store.snapshot("s").await.unwrap();
    assert!(full.get("compaction").is_none());
    assert_eq!(
        full["automaticCompaction"]["lastAttempt"]["state"],
        "started"
    );
    store
        .setSessionState("s", SessionState::Active)
        .await
        .unwrap();
    control.resume();
    task.await.unwrap().unwrap();
    assert_eq!(store.run(&run.id).await.unwrap().state, RunState::Completed);
}
#[tokio::test]
async fn crashChild() {
    let Ok(path) = std::env::var("ARMILLARY_AUTO_CRASH_PATH") else {
        return;
    };
    let store = Store::open(std::path::Path::new(&path)).await.unwrap();
    let snapshot = seed(&store, true, 5000, 6500).await;
    let mode = if std::env::var("ARMILLARY_AUTO_CRASH_MODE").unwrap() == "before" {
        "crash-before"
    } else {
        "crash-after"
    };
    run(&store, snapshot, Model::new(&store, mode), "work")
        .await
        .1
        .unwrap();
    panic!("child must exit at requested durable boundary");
}
#[tokio::test]
async fn actualProcessExitRecoversBothSidesOfCheckpointCommitWithoutReplay() {
    for (mode, code) in [("before", 77), ("after", 78)] {
        let dir = tempfile::tempdir().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "crashChild", "--nocapture"])
            .env("ARMILLARY_AUTO_CRASH_PATH", dir.path())
            .env("ARMILLARY_AUTO_CRASH_MODE", mode)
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
        assert_eq!(
            attempt["chargedOutputTokens"],
            if mode == "before" { 256 } else { 20 }
        );
        assert_eq!(
            full["automaticCompaction"]["consecutiveFailures"],
            if mode == "before" { 1 } else { 0 }
        );
        assert_eq!(full.get("compaction").is_some(), mode == "after");
        let recovered = full.clone();
        store.recover().await.unwrap();
        assert_eq!(store.snapshot("s").await.unwrap(), recovered);
        assert_eq!(full["messages"].as_array().unwrap().len(), 3);
        assert!(
            store
                .journal("s", attempt["runId"].as_str().unwrap())
                .messages()
                .await
                .unwrap()
                .len()
                <= 3
        );
    }
}
#[test]
fn thresholdIsInclusiveAndSaturatesForEffectiveWindowChanges() {
    let measurement:ContextMeasurement=serde_json::from_value(json!({"requestId":"r","binding":{"id":"b","revision":1},"source":"utf8Estimate","fits":true,"inputTokens":1000,"configuredContextTokens":8000,"effectiveContextTokens":8000,"reservedOutputTokens":500,"remainingInputTokens":6500})).unwrap();
    assert_eq!(AutomaticCompaction::threshold(&measurement, 6500), 1000);
    assert_eq!(AutomaticCompaction::threshold(&measurement, 9000), 0);
}

#[tokio::test]
async fn equalityTriggersButOneTokenBelowDoesNot() {
    for (headroom, expected) in [(5058, 1), (5057, 0)] {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).await.unwrap();
        let snapshot = seed(&store, true, 5000, headroom).await;
        let model = Model::new(&store, "ok");
        run(&store, snapshot, model.clone(), "work")
            .await
            .1
            .unwrap();
        assert_eq!(model.summaries.load(Ordering::SeqCst), expected);
    }
}
