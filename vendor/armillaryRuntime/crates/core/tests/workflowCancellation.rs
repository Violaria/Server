use armillaryCore::{Control, Result, SessionContext, digest, workflow::*};
use armillaryProtocol::*;
use async_trait::async_trait;
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;
use tokio::sync::{Mutex, Semaphore};

struct Unchanging;
#[async_trait]
impl ReadinessWatch for Unchanging {
    async fn changed(&mut self) {
        std::future::pending().await
    }
}
struct State {
    write: Mutex<()>,
    started: Semaphore,
    finished: AtomicBool,
}
struct LockedNode(Arc<State>);
#[async_trait]
impl NodeExecutor for LockedNode {
    fn specification(&self) -> NodeSpec {
        NodeSpec {
            kind: "locked".into(),
            implementationDigest: digest(b"locked-node"),
            configSchema: json!({}),
            inputSchema: json!({}),
            outputSchema: json!({}),
            sideEffect: SideEffect::None,
        }
    }
    async fn execute(&self, _: &NodeContext, _: &Value, _: &Value) -> Result<Value> {
        // Reproduce cancellation during a pending database write: the journal
        // needs this same lock to persist the final workflow step state.
        let _write = self.0.write.lock().await;
        self.0.started.add_permits(1);
        std::future::pending().await
    }
}
struct Recorder(Arc<State>);
#[async_trait]
impl WorkflowJournal for Recorder {
    async fn steps(&self) -> Result<Vec<WorkflowStepRun>> {
        Ok(vec![])
    }
    async fn ready(&self) -> Result<bool> {
        Ok(true)
    }
    async fn watch(&self) -> Result<Box<dyn ReadinessWatch>> {
        Ok(Box::new(Unchanging))
    }
    async fn begin(
        &self,
        path: &str,
        node: &WorkflowNode,
        input: &Value,
        _: bool,
    ) -> Result<WorkflowStepRun> {
        Ok(
            serde_json::from_value(json!({"nodeId":node.id,"stepPath":path,"attempt":1,
            "state":"running","input":input,"startedAt":"2026-11-09T00:00:00Z",
            "updatedAt":"2026-11-09T00:00:00Z"}))
            .unwrap(),
        )
    }
    async fn finish(&self, _: &str, _: u64, result: &Result<Value>) -> Result<()> {
        let _write = self.0.write.lock().await;
        assert!(result.is_err());
        self.0.finished.store(true, Ordering::SeqCst);
        Ok(())
    }
    async fn interruptRunning(&self) -> Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn cancellationAndTimeoutReleaseNodeLocksBeforePersistingCompletion() {
    for cancel in [true, false] {
        let state = Arc::new(State {
            write: Mutex::new(()),
            started: Semaphore::new(0),
            finished: AtomicBool::new(false),
        });
        let registry = Registry::new(vec![Arc::new(LockedNode(state.clone()))]).unwrap();
        let control = Arc::new(Control::default());
        let context = SessionContext {
            worktreeId: None,
            modelTools: Default::default(),
            gatewaySelection: None,
            sessionId: "s".into(),
            runId: "r".into(),
            workspaceId: "w".into(),
            modelControls: None,
            control: control.clone(),
            snapshot: serde_json::from_str(include_str!("../../../fixtures/agents/session.json"))
                .unwrap(),
        };
        let definition: WorkflowDefinition =
            serde_json::from_value(json!({"id":"flow","revision":1,
            "inputSchema":{},"outputSchema":{},"maxConcurrent":1,"timeoutSeconds":30,
            "nodes":[{"id":"locked","kind":"locked","config":{},"input":null,"dependsOn":[],
                "timeoutSeconds":if cancel {10} else {1},"maxAttempts":1}],
            "output":{"$step":"locked","pointer":""}}))
            .unwrap();
        let journal = Arc::new(Recorder(state.clone()));
        let work = tokio::spawn(async move {
            registry
                .execute(&context, "job", &definition, &json!({}), journal)
                .await
        });
        tokio::time::timeout(Duration::from_secs(3), state.started.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        if cancel {
            control.cancel.cancel();
        }
        let error = tokio::time::timeout(Duration::from_secs(3), work)
            .await
            .expect("completion must not deadlock behind the cancelled operation")
            .unwrap()
            .unwrap_err();
        assert_eq!(
            error.code,
            if cancel {
                "run.cancelled"
            } else {
                "workflow.stepTimeout"
            }
        );
        assert!(state.finished.load(Ordering::SeqCst));
    }
}

struct Siblings {
    started: Semaphore,
    finishes: std::sync::Mutex<Vec<(String, bool)>>,
    interruptions: std::sync::atomic::AtomicUsize,
}
/// An effect that has already happened when cancellation arrives and reports it afterwards.
struct SettlingEffect(Arc<Siblings>);
#[async_trait]
impl NodeExecutor for SettlingEffect {
    fn journalsEffects(&self) -> bool {
        true
    }
    fn specification(&self) -> NodeSpec {
        NodeSpec {
            kind: "settling".into(),
            implementationDigest: digest(b"settling-node"),
            configSchema: json!({}),
            inputSchema: json!({}),
            outputSchema: json!({}),
            sideEffect: SideEffect::Reconcile,
        }
    }
    async fn execute(&self, context: &NodeContext, _: &Value, _: &Value) -> Result<Value> {
        self.0.started.add_permits(1);
        context.session.control.cancel.cancelled().await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        Ok(json!("applied"))
    }
}
/// Ends once its sibling runs: with a fault, or with a value when configured to succeed.
struct AfterSibling(Arc<Siblings>);
#[async_trait]
impl NodeExecutor for AfterSibling {
    fn specification(&self) -> NodeSpec {
        NodeSpec {
            kind: "after".into(),
            implementationDigest: digest(b"after-node"),
            configSchema: json!({}),
            inputSchema: json!({}),
            outputSchema: json!({}),
            sideEffect: SideEffect::None,
        }
    }
    async fn execute(&self, _: &NodeContext, config: &Value, _: &Value) -> Result<Value> {
        self.0.started.acquire().await.unwrap().forget();
        if config["succeed"] == json!(true) {
            Ok(json!("value"))
        } else {
            Err(armillaryCore::Fault::new("probe.failed", "Sibling failed"))
        }
    }
}
struct SiblingJournal(Arc<Siblings>);
#[async_trait]
impl WorkflowJournal for SiblingJournal {
    async fn steps(&self) -> Result<Vec<WorkflowStepRun>> {
        Ok(vec![])
    }
    async fn ready(&self) -> Result<bool> {
        Ok(true)
    }
    async fn watch(&self) -> Result<Box<dyn ReadinessWatch>> {
        Ok(Box::new(Unchanging))
    }
    async fn begin(
        &self,
        path: &str,
        node: &WorkflowNode,
        input: &Value,
        _: bool,
    ) -> Result<WorkflowStepRun> {
        Ok(
            serde_json::from_value(json!({"nodeId":node.id,"stepPath":path,"attempt":1,
            "state":"running","input":input,"startedAt":"2026-11-09T00:00:00Z",
            "updatedAt":"2026-11-09T00:00:00Z"}))
            .unwrap(),
        )
    }
    async fn finish(&self, path: &str, _: u64, result: &Result<Value>) -> Result<()> {
        if path == "trigger" && result.is_ok() {
            return Err(armillaryCore::Fault::new(
                "storage.failure",
                "Result commit failed",
            ));
        }
        self.0
            .finishes
            .lock()
            .unwrap()
            .push((path.into(), result.is_ok()));
        Ok(())
    }
    async fn interruptRunning(&self) -> Result<()> {
        self.0.interruptions.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}
async fn runSiblings(triggerSucceeds: bool) -> (armillaryCore::Fault, Arc<Siblings>) {
    let state = Arc::new(Siblings {
        started: Semaphore::new(0),
        finishes: Default::default(),
        interruptions: Default::default(),
    });
    let registry = Registry::new(vec![
        Arc::new(SettlingEffect(state.clone())),
        Arc::new(AfterSibling(state.clone())),
    ])
    .unwrap();
    let context = SessionContext {
        worktreeId: None,
        modelTools: Default::default(),
        gatewaySelection: None,
        sessionId: "s".into(),
        runId: "r".into(),
        workspaceId: "w".into(),
        modelControls: None,
        control: Arc::new(Control::default()),
        snapshot: serde_json::from_str(include_str!("../../../fixtures/agents/session.json"))
            .unwrap(),
    };
    let definition: WorkflowDefinition = serde_json::from_value(json!({"id":"flow","revision":1,
        "inputSchema":{},"outputSchema":{},"maxConcurrent":2,"timeoutSeconds":30,
        "nodes":[
            {"id":"effect","kind":"settling","config":{},"input":null,"dependsOn":[],
                "timeoutSeconds":10,"maxAttempts":1},
            {"id":"trigger","kind":"after","config":{"succeed":triggerSucceeds},"input":null,
                "dependsOn":[],"timeoutSeconds":10,"maxAttempts":1}],
        "output":{"$step":"effect","pointer":""}}))
    .unwrap();
    let journal = Arc::new(SiblingJournal(state.clone()));
    let error = tokio::time::timeout(
        Duration::from_secs(5),
        registry.execute(&context, "job", &definition, &json!({}), journal),
    )
    .await
    .unwrap()
    .unwrap_err();
    (error, state)
}

#[tokio::test]
async fn aFailedSiblingDrainsTheEffectAndRecordsItsCompletedResult() {
    let (error, state) = runSiblings(false).await;
    assert_eq!(error.code, "probe.failed");
    let finishes = state.finishes.lock().unwrap().clone();
    assert!(finishes.contains(&("trigger".into(), false)));
    // The effect returned its value after cancellation: it completed.
    assert!(finishes.contains(&("effect".into(), true)));
    assert_eq!(state.interruptions.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn anUnrecordedResultFailsTheScopeAfterDrainingAndInterruptsReservations() {
    let (error, state) = runSiblings(true).await;
    assert_eq!(error.code, "storage.failure");
    // The scope must not return while the effect node still runs.
    assert_eq!(
        state.finishes.lock().unwrap().clone(),
        vec![("effect".to_string(), true)]
    );
    assert_eq!(state.interruptions.load(Ordering::SeqCst), 1);
}

struct Echo;
#[async_trait]
impl NodeExecutor for Echo {
    fn specification(&self) -> NodeSpec {
        NodeSpec {
            kind: "echo".into(),
            implementationDigest: digest(b"echo-node"),
            configSchema: json!({}),
            inputSchema: json!({}),
            outputSchema: json!({}),
            sideEffect: SideEffect::None,
        }
    }
    async fn execute(&self, _: &NodeContext, _: &Value, input: &Value) -> Result<Value> {
        Ok(input.clone())
    }
}
struct Gate {
    ready: AtomicBool,
    asked: std::sync::atomic::AtomicUsize,
    changes: tokio::sync::watch::Sender<u64>,
}
struct GateWatch(tokio::sync::watch::Receiver<u64>);
#[async_trait]
impl ReadinessWatch for GateWatch {
    async fn changed(&mut self) {
        self.0.changed().await.unwrap();
    }
}
struct GateJournal(Arc<Gate>);
#[async_trait]
impl WorkflowJournal for GateJournal {
    async fn steps(&self) -> Result<Vec<WorkflowStepRun>> {
        Ok(vec![])
    }
    async fn ready(&self) -> Result<bool> {
        self.0.asked.fetch_add(1, Ordering::SeqCst);
        Ok(self.0.ready.load(Ordering::SeqCst))
    }
    async fn watch(&self) -> Result<Box<dyn ReadinessWatch>> {
        Ok(Box::new(GateWatch(self.0.changes.subscribe())))
    }
    async fn begin(
        &self,
        path: &str,
        node: &WorkflowNode,
        input: &Value,
        _: bool,
    ) -> Result<WorkflowStepRun> {
        Ok(
            serde_json::from_value(json!({"nodeId":node.id,"stepPath":path,"attempt":1,
            "state":"running","input":input,"startedAt":"2026-11-09T00:00:00Z",
            "updatedAt":"2026-11-09T00:00:00Z"}))
            .unwrap(),
        )
    }
    async fn finish(&self, _: &str, _: u64, _: &Result<Value>) -> Result<()> {
        Ok(())
    }
    async fn interruptRunning(&self) -> Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn aPausedScopeAsksReadinessOnceAndResumesWhenItChanges() {
    let gate = Arc::new(Gate {
        ready: AtomicBool::new(false),
        asked: Default::default(),
        changes: tokio::sync::watch::channel(0).0,
    });
    let registry = Registry::new(vec![Arc::new(Echo)]).unwrap();
    let context = SessionContext {
        worktreeId: None,
        modelTools: Default::default(),
        gatewaySelection: None,
        sessionId: "s".into(),
        runId: "r".into(),
        workspaceId: "w".into(),
        modelControls: None,
        control: Arc::new(Control::default()),
        snapshot: serde_json::from_str(include_str!("../../../fixtures/agents/session.json"))
            .unwrap(),
    };
    let definition: WorkflowDefinition = serde_json::from_value(json!({"id":"flow","revision":1,
        "inputSchema":{},"outputSchema":{},"maxConcurrent":1,"timeoutSeconds":30,
        "nodes":[{"id":"only","kind":"echo","config":{},"input":7,"dependsOn":[],
            "timeoutSeconds":10,"maxAttempts":1}],
        "output":{"$step":"only","pointer":""}}))
    .unwrap();
    let journal = Arc::new(GateJournal(gate.clone()));
    let work = tokio::spawn(async move {
        registry
            .execute(&context, "job", &definition, &json!({}), journal)
            .await
    });
    // Nothing changes: the paused scope must not ask again.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(gate.asked.load(Ordering::SeqCst), 1);
    assert!(!work.is_finished());
    gate.ready.store(true, Ordering::SeqCst);
    let resumed = std::time::Instant::now();
    gate.changes.send_modify(|version| *version += 1);
    let output = tokio::time::timeout(Duration::from_secs(3), work)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(output, json!(7));
    assert!(resumed.elapsed() < Duration::from_millis(250));
}
