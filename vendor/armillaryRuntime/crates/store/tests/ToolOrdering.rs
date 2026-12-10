use ArmillaryCore::{
    Control, EventSink, Fault, Journal, LanguageModel, ModelOutput, Result, Runtime,
    SessionContext, ToolHost, textMessage,
};
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use async_trait::async_trait;
use serde_json::json;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::sync::{Barrier, Semaphore};

fn call(id: &str, name: &str, mode: &str) -> ToolCall {
    ToolCall {
        id: id.into(),
        name: name.into(),
        arguments: json!({"mode":mode}),
    }
}
fn result(call: &ToolCall) -> ToolResult {
    ToolResult {
        skill: None,
        callId: call.id.clone(),
        name: call.name.clone(),
        content: json!({}),
        isError: false,
        artifacts: vec![],
        receipt: None,
    }
}
fn assistant(calls: Vec<ToolCall>) -> Message {
    let mut message = textMessage("assistant", "tools");
    message.blocks = calls
        .into_iter()
        .map(|call| ContentBlock {
            kind: "toolCall".into(),
            toolCall: Some(call),
            text: None,
            toolResult: None,
            artifact: None,
            nativeTool: None,
        })
        .collect();
    message
}
struct Model {
    turns: Vec<Vec<ToolCall>>,
    next: AtomicUsize,
}
#[async_trait]
impl LanguageModel for Model {
    async fn generate(
        &self,
        _: &SessionContext,
        _: &[Message],
        _: &[ToolDefinition],
        _: u64,
        _: &dyn EventSink,
    ) -> Result<ModelOutput> {
        let turn = self.next.fetch_add(1, Ordering::SeqCst);
        Ok(ModelOutput {
            message: self
                .turns
                .get(turn)
                .map(|calls| assistant(calls.clone()))
                .unwrap_or_else(|| textMessage("assistant", "done")),
            outputTokens: 1,
        })
    }
}
struct Tools {
    log: Mutex<Vec<String>>,
    active: AtomicUsize,
    maximum: AtomicUsize,
    value: AtomicUsize,
    changed: AtomicBool,
    entered: Semaphore,
    eight: Barrier,
    closeStore: Mutex<Option<Store>>,
}
impl Default for Tools {
    fn default() -> Self {
        Self {
            log: Mutex::new(vec![]),
            active: AtomicUsize::new(0),
            maximum: AtomicUsize::new(0),
            value: AtomicUsize::new(0),
            changed: AtomicBool::new(false),
            entered: Semaphore::new(0),
            eight: Barrier::new(8),
            closeStore: Mutex::new(None),
        }
    }
}
#[async_trait]
impl ToolHost for Tools {
    async fn prepare(&self, _: &SessionContext, call: &ToolCall) -> Result<Option<ToolPreview>> {
        Ok((call.arguments["mode"]=="prepared").then(||ArmillaryCore::filePreview(FileChangePreview{
            path:"proof.txt".into(),operation:"create".into(),beforeVersion:"missing".into(),beforeSha256:String::new(),afterSha256:ArmillaryCore::digest(b"proof"),beforeSize:"0".into(),afterSize:"5".into(),diff:"--- /dev/null\n+++ b/proof.txt\n@@ -0,0 +1,1 @@\n+proof\n\\ No newline at end of file\n".into()
        })))
    }
    async fn invokePrepared(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        preview: Option<&ToolPreview>,
        events: &dyn EventSink,
    ) -> Result<ToolResult> {
        let mut result = self.invoke(context, call, events).await?;
        if let Some(preview) = preview {
            result.receipt = Some(
                FileChangeReceipt {
                    preview: preview.clone(),
                    afterVersion: "a".repeat(64),
                    outcome: "applied".into(),
                }
                .into(),
            );
        }
        Ok(result)
    }
    fn describe(&self) -> Vec<ToolDefinition> {
        ["Read", "Set", "Effect"]
            .map(|name| ToolDefinition {
                attributes: ArmillaryCore::ToolAttributePolicy::plain(name),
                name: name.into(),
                description: name.into(),
                inputSchema: json!({"type":"object"}),
                outputSchema: json!({}),
                implementationDigest: if self.changed.load(Ordering::SeqCst) {
                    "changed"
                } else {
                    "pinned"
                }
                .into(),
                sideEffect: match name {
                    "Set" => SideEffect::Idempotent,
                    "Effect" => SideEffect::Reconcile,
                    _ => SideEffect::None,
                },
            })
            .into()
    }
    fn validate(&self, call: &ToolCall) -> Result<ToolDefinition> {
        if call.arguments["mode"] == "invalid" {
            return Err(Fault::new("tool.invalidArguments", "Invalid fixture input"));
        }
        self.describe()
            .into_iter()
            .find(|definition| definition.name == call.name)
            .ok_or_else(|| Fault::new("tool.unknown", "Unknown fixture"))
    }
    async fn invoke(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        _: &dyn EventSink,
    ) -> Result<ToolResult> {
        self.log.lock().unwrap().push(format!("start:{}", call.id));
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.maximum.fetch_max(active, Ordering::SeqCst);
        self.entered.add_permits(1);
        if call.arguments["mode"] == "barrier" {
            self.eight.wait().await;
        }
        if call.arguments["mode"] == "hang" {
            std::future::pending::<()>().await;
        }
        if call.arguments["mode"] == "unknown" {
            return Err(Fault::new("fixture.lostResponse", "Effect result unknown"));
        }
        if call.name != "Read" {
            self.value.fetch_add(1, Ordering::SeqCst);
        }
        let mut response = result(call);
        response.content = json!({"value":self.value.load(Ordering::SeqCst)});
        if call.arguments["mode"] == "wrong_id" {
            response.callId = "later".into();
        }
        if call.arguments["mode"] == "wrong_name" {
            response.name = "Other".into();
        }
        if call.arguments["mode"] == "cancel" {
            context.control.cancel.cancel();
        }
        if call.arguments["mode"] == "storage_failure" {
            let store = self.closeStore.lock().unwrap().clone().unwrap();
            store.close().await;
        }
        self.active.fetch_sub(1, Ordering::SeqCst);
        self.log.lock().unwrap().push(format!("end:{}", call.id));
        Ok(response)
    }
}
struct Harness {
    _dir: tempfile::TempDir,
    store: Store,
    context: SessionContext,
}
impl Harness {
    async fn new(tools: &Tools, approve: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).await.unwrap();
        let snapshot: SessionSnapshot = serde_json::from_value(json!({
            "recipe":{"id":"recipe","revision":1,"modelBinding":{"id":"model","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":["Read","Set","Effect"],"requireApproval":if approve {vec!["Read","Set","Effect"]} else {vec![]}},"budget":{"maxTurns":4,"maxOutputTokens":1024,"timeoutSeconds":10}},
            "binding":{"id":"model","revision":1,"instance":{"id":"instance","revision":1},"providerModel":"fixture","contextTokens":8192,"maxOutputTokens":1024,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}},
            "instance":{"id":"instance","revision":1,"driver":"vLLM","endpoint":"http://127.0.0.1:1","resourceGroup":"g","maxConcurrency":1,"parameters":{"contextMeter":"utf8Estimate"}},"prompts":{},"toolDefinitions":tools.describe()
        })).unwrap();
        store
            .createSession(
                "s",
                "w",
                &snapshot,
                &ArmillaryStore::SessionTerms::persistent(),
            )
            .await
            .unwrap();
        let (run, _) = store
            .acceptRun(
                "s",
                "k",
                &RunRequest {
                    compactionWindow: None,
                    controls: None,
                    compaction: None,
                    skill: None,
                    workflow: None,
                    input: "test".into(),
                    attemptOf: None,
                    attachments: None,
                },
            )
            .await
            .unwrap();
        Self {
            _dir: dir,
            store,
            context: SessionContext {
                worktreeId: None,
                modelTools: Default::default(),
                gatewaySelection: None,
                modelControls: None,
                sessionId: "s".into(),
                runId: run.id,
                workspaceId: "w".into(),
                snapshot,
                control: Arc::new(Control::default()),
            },
        }
    }
    fn start(
        &self,
        tools: Arc<Tools>,
        turns: Vec<Vec<ToolCall>>,
    ) -> tokio::task::JoinHandle<Result<()>> {
        let runtime = Runtime {
            tools,
            model: Arc::new(Model {
                turns,
                next: AtomicUsize::new(0),
            }),
            hooks: std::sync::Arc::new(ArmillaryCore::Hooks::NoHooks),
        };
        let context = self.context.clone();
        let journal = self.store.journal("s", &context.runId);
        tokio::spawn(async move { runtime.run(context, journal).await })
    }
    async fn results(&self) -> Vec<ToolResult> {
        self.store
            .journal("s", &self.context.runId)
            .messages()
            .await
            .unwrap()
            .into_iter()
            .flat_map(|message| message.blocks)
            .filter_map(|block| block.toolResult)
            .collect()
    }
    async fn approval(&self, id: &str) -> ApprovalView {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let approvals: Vec<ApprovalView> = serde_json::from_value(
                    self.store.snapshot("s").await.unwrap()["approvals"].clone(),
                )
                .unwrap();
                if let Some(approval) = approvals
                    .into_iter()
                    .find(|approval| approval.call.id == id && approval.status == "pending")
                {
                    return approval;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap()
    }
}

#[tokio::test]
async fn readsAreBoundedAndEffectBarriersPreserveObservableOrder() {
    let tools = Arc::new(Tools::default());
    let harness = Harness::new(&tools, false).await;
    let mut calls: Vec<_> = (0..16)
        .map(|index| call(&format!("r{index}"), "Read", "barrier"))
        .collect();
    calls.extend([
        call("set", "Set", "ok"),
        call("effect", "Effect", "ok"),
        call("last1", "Read", "ok"),
        call("last2", "Read", "ok"),
    ]);
    harness
        .start(tools.clone(), vec![calls.clone()])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(tools.maximum.load(Ordering::SeqCst), 8);
    let log = tools.log.lock().unwrap().clone();
    let position = |name: &str| log.iter().position(|entry| entry == name).unwrap();
    for index in 0..16 {
        assert!(position(&format!("end:r{index}")) < position("start:set"));
    }
    assert!(position("end:set") < position("start:effect"));
    assert!(position("end:effect") < position("start:last1"));
    let results = harness.results().await;
    assert_eq!(
        results
            .iter()
            .map(|result| &result.callId)
            .collect::<Vec<_>>(),
        calls.iter().map(|call| &call.id).collect::<Vec<_>>()
    );
    assert_eq!(results.last().unwrap().content["value"], 2);
}

#[tokio::test]
async fn unknownOrMisassociatedEffectStopsFollowingDispatch() {
    for mode in ["unknown", "wrong_id", "wrong_name"] {
        let tools = Arc::new(Tools::default());
        let harness = Harness::new(&tools, false).await;
        let error = harness
            .start(
                tools.clone(),
                vec![vec![
                    call("first", "Effect", mode),
                    call("later", "Set", "ok"),
                ]],
            )
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code, "tool.effectUnknown");
        assert_eq!(
            harness
                .store
                .run(&harness.context.runId)
                .await
                .unwrap()
                .state,
            RunState::ReconcileRequired
        );
        assert!(!tools.log.lock().unwrap().contains(&"start:later".into()));
        assert!(harness.results().await.is_empty());
    }
}

#[tokio::test]
async fn cancellationStopsTheNextBarrierAfterAConfirmedEffect() {
    let tools = Arc::new(Tools::default());
    let harness = Harness::new(&tools, false).await;
    assert_eq!(
        harness
            .start(
                tools.clone(),
                vec![vec![
                    call("first", "Effect", "cancel"),
                    call("later", "Set", "ok")
                ]]
            )
            .await
            .unwrap()
            .unwrap_err()
            .code,
        "run.cancelled"
    );
    assert_eq!(
        harness
            .store
            .run(&harness.context.runId)
            .await
            .unwrap()
            .state,
        RunState::Cancelled
    );
    let results = harness.results().await;
    assert!(!results[0].isError);
    assert!(results[1].isError);
    assert!(!tools.log.lock().unwrap().contains(&"start:later".into()));
}

#[tokio::test]
async fn approvalDoesNotAuthorizeAChangedDefinitionOrCancelledRun() {
    for cancel in [false, true] {
        let tools = Arc::new(Tools::default());
        let harness = Harness::new(&tools, true).await;
        let task = harness.start(tools.clone(), vec![vec![call("read", "Read", "ok")]]);
        let approval = harness.approval("read").await;
        if cancel {
            harness.context.control.cancel.cancel();
        } else {
            tools.changed.store(true, Ordering::SeqCst);
            harness
                .store
                .decideApproval(&approval.id, "approve")
                .await
                .unwrap();
        }
        let outcome = task.await.unwrap();
        if cancel {
            assert_eq!(outcome.unwrap_err().code, "run.cancelled");
        } else {
            outcome.unwrap();
            assert_eq!(
                harness.results().await[0].content["error"]["code"],
                "tool.definitionChanged"
            );
        }
        assert!(tools.log.lock().unwrap().is_empty());
        assert!(
            harness
                .store
                .events("s", 0, 128)
                .await
                .unwrap()
                .iter()
                .all(|event| event.r#type != "tool.intent")
        );
        if cancel {
            assert_eq!(
                harness
                    .store
                    .decideApproval(&approval.id, "approve")
                    .await
                    .unwrap_err()
                    .code,
                "approval.expired"
            );
        }
    }
}

#[tokio::test]
async fn rejectedApprovalIsDurableWhileASiblingIsPending() {
    let tools = Arc::new(Tools::default());
    let harness = Harness::new(&tools, true).await;
    let task = harness.start(
        tools.clone(),
        vec![vec![
            call("slow", "Read", "hang"),
            call("denied", "Read", "ok"),
        ]],
    );
    harness
        .store
        .decideApproval(&harness.approval("slow").await.id, "approve")
        .await
        .unwrap();
    harness
        .store
        .decideApproval(&harness.approval("denied").await.id, "deny")
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), tools.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    assert!(harness.results().await.is_empty());
    let events = harness.store.events("s", 0, 128).await.unwrap();
    assert!(
        events
            .iter()
            .any(|event| event.r#type == "tool.result" && event.payload["callId"] == "denied")
    );
    assert!(
        !events
            .iter()
            .any(|event| event.r#type == "tool.intent" && event.payload["call"]["id"] == "denied")
    );
    task.abort();
    let _ = task.await;
    harness.store.recover().await.unwrap();
    let results = harness.results().await;
    assert_eq!(
        results
            .iter()
            .map(|result| result.callId.as_str())
            .collect::<Vec<_>>(),
        ["slow", "denied"]
    );
    assert_eq!(results[1].content["error"]["code"], "permission.denied");
    assert!(!tools.log.lock().unwrap().contains(&"start:denied".into()));
}

#[tokio::test]
async fn repeatedCallIdsAcrossTurnsFailBeforeTheRepeatedMessage() {
    let tools = Arc::new(Tools::default());
    let harness = Harness::new(&tools, false).await;
    let repeated = call("reused", "Set", "ok");
    assert_eq!(
        harness
            .start(tools.clone(), vec![vec![repeated.clone()], vec![repeated]])
            .await
            .unwrap()
            .unwrap_err()
            .code,
        "model.invalidCalls"
    );
    assert_eq!(tools.value.load(Ordering::SeqCst), 1);
    let messages = harness
        .store
        .journal("s", &harness.context.runId)
        .messages()
        .await
        .unwrap();
    assert_eq!(
        messages
            .iter()
            .filter(|message| message.role == "assistant")
            .count(),
        1
    );
}

#[tokio::test]
async fn resultIdentityAndIdempotentFinishProtectTheJournal() {
    let tools = Tools::default();
    let harness = Harness::new(&tools, false).await;
    let journal = harness.store.journal("s", &harness.context.runId);
    let original = call("a", "Read", "ok");
    let response = result(&original);
    assert_eq!(
        journal.finishCall(&response).await.unwrap_err().code,
        "tool.missingIntent"
    );
    journal
        .beginCall(
            &original,
            &SideEffect::None,
            &ArmillaryCore::ToolAttributePolicy::plain(&original.name),
        )
        .await
        .unwrap();
    assert_eq!(
        journal
            .beginCall(
                &original,
                &SideEffect::Reconcile,
                &ArmillaryCore::ToolAttributePolicy::plain(&original.name)
            )
            .await
            .unwrap_err()
            .code,
        "tool.callConflict"
    );
    let mut wrong = response.clone();
    wrong.name = "Wrong".into();
    assert_eq!(
        journal.recordCallResult(&wrong).await.unwrap_err().code,
        "tool.resultMismatch"
    );
    journal.finishCall(&response).await.unwrap();
    let before = harness.store.snapshot("s").await.unwrap();
    journal.finishCall(&response).await.unwrap();
    assert_eq!(before, harness.store.snapshot("s").await.unwrap());
    let effect = call("unknown", "Effect", "ok");
    journal
        .beginCall(
            &effect,
            &SideEffect::Reconcile,
            &ArmillaryCore::ToolAttributePolicy::plain(&effect.name),
        )
        .await
        .unwrap();
    let mut denial = result(&effect);
    denial.isError = true;
    assert_eq!(
        journal
            .recordRejection(
                &effect,
                &denial,
                &ArmillaryCore::ToolAttributePolicy::plain(&effect.name)
            )
            .await
            .unwrap_err()
            .code,
        "tool.callConflict"
    );
    assert_eq!(
        harness.store.recover().await.unwrap()[0].state,
        RunState::ReconcileRequired
    );
}

#[tokio::test]
async fn persistenceFailureAfterEffectBlocksLaterDispatchAndRequiresRecovery() {
    let tools = Arc::new(Tools::default());
    let harness = Harness::new(&tools, false).await;
    *tools.closeStore.lock().unwrap() = Some(harness.store.clone());
    harness
        .start(
            tools.clone(),
            vec![vec![
                call("first", "Effect", "storage_failure"),
                call("later", "Set", "ok"),
            ]],
        )
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(tools.value.load(Ordering::SeqCst), 1);
    assert!(!tools.log.lock().unwrap().contains(&"start:later".into()));
    let reopened = Store::open(harness._dir.path()).await.unwrap();
    assert_eq!(
        reopened.recover().await.unwrap()[0].state,
        RunState::ReconcileRequired
    );
}

#[tokio::test]
async fn readIdentityErrorIsRecordedForTheOriginalCall() {
    let tools = Arc::new(Tools::default());
    let harness = Harness::new(&tools, false).await;
    harness
        .start(
            tools,
            vec![vec![
                call("bad", "Read", "wrong_id"),
                call("later", "Read", "ok"),
            ]],
        )
        .await
        .unwrap()
        .unwrap();
    let results = harness.results().await;
    assert_eq!(results[0].callId, "bad");
    assert_eq!(results[0].content["error"]["code"], "tool.resultMismatch");
    assert_eq!(results[1].callId, "later");
    assert!(!results[1].isError);
}

#[tokio::test]
async fn actualProcessExitKeepsRejectionBeforeOrderedMessageCompletion() {
    const ENV: &str = "ARMILLARY_REJECTION_CRASH_TEST";
    if let Some(path) = std::env::var_os(ENV) {
        let tools = Tools::default();
        let harness = Harness::new(&tools, false).await;
        // Use a separately named persistent directory so TempDir cleanup cannot affect
        // the parent process's evidence after an abrupt exit.
        let store = Store::open(std::path::Path::new(&path)).await.unwrap();
        store
            .createSession(
                "s",
                "w",
                &harness.context.snapshot,
                &ArmillaryStore::SessionTerms::persistent(),
            )
            .await
            .unwrap();
        let (run, _) = store
            .acceptRun(
                "s",
                "k",
                &RunRequest {
                    compactionWindow: None,
                    controls: None,
                    compaction: None,
                    skill: None,
                    workflow: None,
                    input: "test".into(),
                    attemptOf: None,
                    attachments: None,
                },
            )
            .await
            .unwrap();
        let journal = store.journal("s", &run.id);
        let slow = call("slow", "Read", "hang");
        let denied = call("denied", "Read", "ok");
        journal
            .appendMessage(&assistant(vec![slow.clone(), denied.clone()]))
            .await
            .unwrap();
        journal
            .beginCall(
                &slow,
                &SideEffect::None,
                &ArmillaryCore::ToolAttributePolicy::plain(&slow.name),
            )
            .await
            .unwrap();
        let mut response = result(&denied);
        response.isError = true;
        response.content =
            json!({"error":{"code":"permission.denied","message":"User denied this call"}});
        journal
            .recordRejection(
                &denied,
                &response,
                &ArmillaryCore::ToolAttributePolicy::plain(&denied.name),
            )
            .await
            .unwrap();
        journal
            .recordRejection(
                &denied,
                &response,
                &ArmillaryCore::ToolAttributePolicy::plain(&denied.name),
            )
            .await
            .unwrap();
        harness.store.close().await;
        drop(harness);
        std::process::exit(73);
    }
    let dir = tempfile::tempdir().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "actualProcessExitKeepsRejectionBeforeOrderedMessageCompletion",
            "--nocapture",
        ])
        .env(ENV, dir.path())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(73));
    let store = Store::open(dir.path()).await.unwrap();
    let run = store.recover().await.unwrap().pop().unwrap();
    assert_eq!(run.state, RunState::Interrupted);
    let messages = store.journal("s", &run.id).messages().await.unwrap();
    let results: Vec<_> = messages
        .iter()
        .flat_map(|message| &message.blocks)
        .filter_map(|block| block.toolResult.as_ref())
        .collect();
    assert_eq!(
        results
            .iter()
            .map(|result| result.callId.as_str())
            .collect::<Vec<_>>(),
        ["slow", "denied"]
    );
    assert_eq!(results[1].content["error"]["code"], "permission.denied");
    assert!(store.recover().await.unwrap().is_empty());
    let events = store.events("s", 0, 128).await.unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.r#type == "tool.result" && event.payload["callId"] == "denied")
            .count(),
        1
    );
    assert!(
        !events
            .iter()
            .any(|event| event.r#type == "tool.intent" && event.payload["call"]["id"] == "denied")
    );
}

#[tokio::test]
async fn preparedApprovalRequiresDisplayedDigestAndReceiptMatchesIntent() {
    let tools = Arc::new(Tools::default());
    let harness = Harness::new(&tools, true).await;
    let task = harness.start(
        tools.clone(),
        vec![vec![call("prepared", "Effect", "prepared")]],
    );
    let approval = harness.approval("prepared").await;
    let preview = approval.preview.unwrap();
    for digest in [None, Some("bad")] {
        assert_eq!(
            harness
                .store
                .decidePreparedApproval(&approval.id, "approve", digest)
                .await
                .unwrap_err()
                .code,
            "approval.previewMismatch"
        );
    }
    assert!(tools.log.lock().unwrap().is_empty());
    assert!(
        harness
            .store
            .events("s", 0, 128)
            .await
            .unwrap()
            .iter()
            .all(|event| event.r#type != "tool.intent")
    );
    harness
        .store
        .decidePreparedApproval(&approval.id, "approve", Some(preview.Digest()))
        .await
        .unwrap();
    task.await.unwrap().unwrap();
    let result = harness.results().await.remove(0);
    assert_eq!(result.receipt.as_ref().unwrap().Preview(), &preview);
    let event = harness
        .store
        .events("s", 0, 128)
        .await
        .unwrap()
        .into_iter()
        .find(|event| event.r#type == "tool.intent")
        .unwrap();
    assert_eq!(event.payload["preview"], json!(preview));
    let mut wrong = result.clone();
    if let Some(ArmillaryProtocol::EffectReceipt::FileChange(receipt)) = wrong.receipt.as_mut() {
        receipt.fileChange.preview.FileChangeDetailsMut().unwrap().path = "different".into();
    }
    assert_eq!(
        harness
            .store
            .journal("s", &harness.context.runId)
            .recordCallResult(&wrong)
            .await
            .unwrap_err()
            .code,
        "tool.receiptMismatch"
    );
    let saved = harness.store.snapshot("s").await.unwrap();
    harness.store.close().await;
    let reopened = Store::open(harness._dir.path()).await.unwrap();
    assert_eq!(saved, reopened.snapshot("s").await.unwrap());
}

#[tokio::test]
async fn preparedDenialNeedsNoDigestAndNeverDispatches() {
    let tools = Arc::new(Tools::default());
    let harness = Harness::new(&tools, true).await;
    let task = harness.start(
        tools.clone(),
        vec![vec![call("prepared", "Effect", "prepared")]],
    );
    let approval = harness.approval("prepared").await;
    harness
        .store
        .decideApproval(&approval.id, "deny")
        .await
        .unwrap();
    task.await.unwrap().unwrap();
    assert!(tools.log.lock().unwrap().is_empty());
    assert_eq!(
        harness.results().await[0].content["error"]["code"],
        "permission.denied"
    );
    assert!(
        harness
            .store
            .events("s", 0, 128)
            .await
            .unwrap()
            .iter()
            .all(|event| event.r#type != "tool.intent")
    );
}
