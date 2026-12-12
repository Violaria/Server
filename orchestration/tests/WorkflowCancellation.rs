use ArmillaryProtocol::*;
use ArmillaryServerPorts::{Control, Digest, Result, SessionContext, Workflow::*};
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
    async fn Changed(&mut self) {
        std::future::pending().await
    }
}
struct State {
    Write: Mutex<()>,
    Started: Semaphore,
    Finished: AtomicBool,
}
struct LockedNode(Arc<State>);
#[async_trait]
impl NodeExecutor for LockedNode {
    fn Specification(&self) -> NodeSpec {
        NodeSpec {
            Kind: "locked".into(),
            ImplementationDigest: Digest(b"locked-node"),
            ConfigSchema: json!({}),
            InputSchema: json!({}),
            OutputSchema: json!({}),
            SideEffect: SideEffect::None,
        }
    }
    async fn Execute(&self, _: &NodeContext, _: &Value, _: &Value) -> Result<Value> {
        // Reproduce cancellation during a pending database write: the journal
        // needs this same lock to persist the final workflow step state.
        let _Write = self.0.Write.lock().await;
        self.0.Started.add_permits(1);
        std::future::pending().await
    }
}
struct Recorder(Arc<State>);
#[async_trait]
impl WorkflowJournal for Recorder {
    async fn Steps(&self) -> Result<Vec<WorkflowStepRun>> {
        Ok(vec![])
    }
    async fn Ready(&self) -> Result<bool> {
        Ok(true)
    }
    async fn Watch(&self) -> Result<Box<dyn ReadinessWatch>> {
        Ok(Box::new(Unchanging))
    }
    async fn Begin(
        &self,
        Path: &str,
        Node: &WorkflowNode,
        Input: &Value,
        _: bool,
    ) -> Result<WorkflowStepRun> {
        Ok(
            serde_json::from_value(json!({"NodeId":Node.Id,"StepPath":Path,"Attempt":1,
            "State":"Running","Input":Input,"StartedAt":"2026-11-09T00:00:00Z",
            "UpdatedAt":"2026-11-09T00:00:00Z"}))
            .unwrap(),
        )
    }
    async fn Finish(&self, _: &str, _: u64, Result: &Result<Value>) -> Result<()> {
        let _Write = self.0.Write.lock().await;
        assert!(Result.is_err());
        self.0.Finished.store(true, Ordering::SeqCst);
        Ok(())
    }
    async fn InterruptRunning(&self) -> Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn CancellationAndTimeoutReleaseNodeLocksBeforePersistingCompletion() {
    for Cancel in [true, false] {
        let State = Arc::new(State {
            Write: Mutex::new(()),
            Started: Semaphore::new(0),
            Finished: AtomicBool::new(false),
        });
        let Registry = Registry::New(vec![Arc::new(LockedNode(State.clone()))]).unwrap();
        let Control = Arc::new(Control::default());
        let Context = SessionContext {
            WorktreeId: None,
            ModelTools: Default::default(),
            GatewaySelection: None,
            SessionId: "s".into(),
            RunId: "r".into(),
            WorkspaceId: "w".into(),
            ModelControls: None,
            Control: Control.clone(),
            Snapshot: serde_json::from_str(include_str!("../../fixtures/agents/session.json"))
                .unwrap(),
        };
        let Definition: WorkflowDefinition =
            serde_json::from_value(json!({"Id":"flow","Revision":1,
            "InputSchema":{},"OutputSchema":{},"MaxConcurrent":1,"TimeoutSeconds":30,
            "Nodes":[{"Id":"locked","Kind":"locked","Config":{},"Input":null,"DependsOn":[],
                "TimeoutSeconds":if Cancel {10} else {1},"MaxAttempts":1}],
            "Output":{"$Step":"locked","Pointer":""}}))
            .unwrap();
        let Journal = Arc::new(Recorder(State.clone()));
        let Work = tokio::spawn(async move {
            ArmillaryServerOrchestration::Escapement::Escapement
                .Execute(&Registry, &Context, "Job", &Definition, &json!({}), Journal)
                .await
        });
        tokio::time::timeout(Duration::from_secs(3), State.Started.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        if Cancel {
            Control.Cancel.cancel();
        }
        let Error = tokio::time::timeout(Duration::from_secs(3), Work)
            .await
            .expect("completion must not deadlock behind the cancelled operation")
            .unwrap()
            .unwrap_err();
        assert_eq!(
            Error.Code,
            if Cancel {
                "Run.Cancelled"
            } else {
                "Workflow.StepTimeout"
            }
        );
        assert!(State.Finished.load(Ordering::SeqCst));
    }
}

struct Siblings {
    Started: Semaphore,
    Finishes: std::sync::Mutex<Vec<(String, bool)>>,
    Interruptions: std::sync::atomic::AtomicUsize,
}
/// An effect that has already happened when cancellation arrives and reports it afterwards.
struct SettlingEffect(Arc<Siblings>);
#[async_trait]
impl NodeExecutor for SettlingEffect {
    fn JournalsEffects(&self) -> bool {
        true
    }
    fn Specification(&self) -> NodeSpec {
        NodeSpec {
            Kind: "settling".into(),
            ImplementationDigest: Digest(b"settling-node"),
            ConfigSchema: json!({}),
            InputSchema: json!({}),
            OutputSchema: json!({}),
            SideEffect: SideEffect::Reconcile,
        }
    }
    async fn Execute(&self, Context: &NodeContext, _: &Value, _: &Value) -> Result<Value> {
        self.0.Started.add_permits(1);
        Context.Session.Control.Cancel.cancelled().await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        Ok(json!("Applied"))
    }
}
/// Ends once its sibling runs: with a fault, or with a value when configured to succeed.
struct AfterSibling(Arc<Siblings>);
#[async_trait]
impl NodeExecutor for AfterSibling {
    fn Specification(&self) -> NodeSpec {
        NodeSpec {
            Kind: "after".into(),
            ImplementationDigest: Digest(b"after-node"),
            ConfigSchema: json!({}),
            InputSchema: json!({}),
            OutputSchema: json!({}),
            SideEffect: SideEffect::None,
        }
    }
    async fn Execute(&self, _: &NodeContext, Config: &Value, _: &Value) -> Result<Value> {
        self.0.Started.acquire().await.unwrap().forget();
        if Config["succeed"] == json!(true) {
            Ok(json!("Value"))
        } else {
            Err(ArmillaryServerPorts::Fault::New(
                "Probe.Failed",
                "Sibling failed",
            ))
        }
    }
}
struct SiblingJournal(Arc<Siblings>);
#[async_trait]
impl WorkflowJournal for SiblingJournal {
    async fn Steps(&self) -> Result<Vec<WorkflowStepRun>> {
        Ok(vec![])
    }
    async fn Ready(&self) -> Result<bool> {
        Ok(true)
    }
    async fn Watch(&self) -> Result<Box<dyn ReadinessWatch>> {
        Ok(Box::new(Unchanging))
    }
    async fn Begin(
        &self,
        Path: &str,
        Node: &WorkflowNode,
        Input: &Value,
        _: bool,
    ) -> Result<WorkflowStepRun> {
        Ok(
            serde_json::from_value(json!({"NodeId":Node.Id,"StepPath":Path,"Attempt":1,
            "State":"Running","Input":Input,"StartedAt":"2026-11-09T00:00:00Z",
            "UpdatedAt":"2026-11-09T00:00:00Z"}))
            .unwrap(),
        )
    }
    async fn Finish(&self, Path: &str, _: u64, Result: &Result<Value>) -> Result<()> {
        if Path == "Trigger" && Result.is_ok() {
            return Err(ArmillaryServerPorts::Fault::New(
                "Storage.Failure",
                "Result commit failed",
            ));
        }
        self.0
            .Finishes
            .lock()
            .unwrap()
            .push((Path.into(), Result.is_ok()));
        Ok(())
    }
    async fn InterruptRunning(&self) -> Result<()> {
        self.0.Interruptions.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}
async fn RunSiblings(TriggerSucceeds: bool) -> (ArmillaryServerPorts::Fault, Arc<Siblings>) {
    let State = Arc::new(Siblings {
        Started: Semaphore::new(0),
        Finishes: Default::default(),
        Interruptions: Default::default(),
    });
    let Registry = Registry::New(vec![
        Arc::new(SettlingEffect(State.clone())),
        Arc::new(AfterSibling(State.clone())),
    ])
    .unwrap();
    let Context = SessionContext {
        WorktreeId: None,
        ModelTools: Default::default(),
        GatewaySelection: None,
        SessionId: "s".into(),
        RunId: "r".into(),
        WorkspaceId: "w".into(),
        ModelControls: None,
        Control: Arc::new(Control::default()),
        Snapshot: serde_json::from_str(include_str!("../../fixtures/agents/session.json")).unwrap(),
    };
    let Definition: WorkflowDefinition = serde_json::from_value(json!({"Id":"flow","Revision":1,
        "InputSchema":{},"OutputSchema":{},"MaxConcurrent":2,"TimeoutSeconds":30,
        "Nodes":[
            {"Id":"Effect","Kind":"settling","Config":{},"Input":null,"DependsOn":[],
                "TimeoutSeconds":10,"MaxAttempts":1},
            {"Id":"Trigger","Kind":"after","Config":{"succeed":TriggerSucceeds},"Input":null,
                "DependsOn":[],"TimeoutSeconds":10,"MaxAttempts":1}],
        "Output":{"$Step":"Effect","Pointer":""}}))
    .unwrap();
    let Journal = Arc::new(SiblingJournal(State.clone()));
    let Error = tokio::time::timeout(
        Duration::from_secs(5),
        ArmillaryServerOrchestration::Escapement::Escapement.Execute(
            &Registry,
            &Context,
            "Job",
            &Definition,
            &json!({}),
            Journal,
        ),
    )
    .await
    .unwrap()
    .unwrap_err();
    (Error, State)
}

#[tokio::test]
async fn AFailedSiblingDrainsTheEffectAndRecordsItsCompletedResult() {
    let (Error, State) = RunSiblings(false).await;
    assert_eq!(Error.Code, "Probe.Failed");
    let Finishes = State.Finishes.lock().unwrap().clone();
    assert!(Finishes.contains(&("Trigger".into(), false)));
    // The effect returned its value after cancellation: it completed.
    assert!(Finishes.contains(&("Effect".into(), true)));
    assert_eq!(State.Interruptions.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn AnUnrecordedResultFailsTheScopeAfterDrainingAndInterruptsReservations() {
    let (Error, State) = RunSiblings(true).await;
    assert_eq!(Error.Code, "Storage.Failure");
    // The scope must not return while the effect node still runs.
    assert_eq!(
        State.Finishes.lock().unwrap().clone(),
        vec![("Effect".to_string(), true)]
    );
    assert_eq!(State.Interruptions.load(Ordering::SeqCst), 1);
}

struct Echo;
#[async_trait]
impl NodeExecutor for Echo {
    fn Specification(&self) -> NodeSpec {
        NodeSpec {
            Kind: "echo".into(),
            ImplementationDigest: Digest(b"echo-node"),
            ConfigSchema: json!({}),
            InputSchema: json!({}),
            OutputSchema: json!({}),
            SideEffect: SideEffect::None,
        }
    }
    async fn Execute(&self, _: &NodeContext, _: &Value, Input: &Value) -> Result<Value> {
        Ok(Input.clone())
    }
}
struct Gate {
    Ready: AtomicBool,
    Asked: std::sync::atomic::AtomicUsize,
    Changes: tokio::sync::watch::Sender<u64>,
}
struct GateWatch(tokio::sync::watch::Receiver<u64>);
#[async_trait]
impl ReadinessWatch for GateWatch {
    async fn Changed(&mut self) {
        self.0.changed().await.unwrap();
    }
}
struct GateJournal(Arc<Gate>);
#[async_trait]
impl WorkflowJournal for GateJournal {
    async fn Steps(&self) -> Result<Vec<WorkflowStepRun>> {
        Ok(vec![])
    }
    async fn Ready(&self) -> Result<bool> {
        self.0.Asked.fetch_add(1, Ordering::SeqCst);
        Ok(self.0.Ready.load(Ordering::SeqCst))
    }
    async fn Watch(&self) -> Result<Box<dyn ReadinessWatch>> {
        Ok(Box::new(GateWatch(self.0.Changes.subscribe())))
    }
    async fn Begin(
        &self,
        Path: &str,
        Node: &WorkflowNode,
        Input: &Value,
        _: bool,
    ) -> Result<WorkflowStepRun> {
        Ok(
            serde_json::from_value(json!({"NodeId":Node.Id,"StepPath":Path,"Attempt":1,
            "State":"Running","Input":Input,"StartedAt":"2026-11-09T00:00:00Z",
            "UpdatedAt":"2026-11-09T00:00:00Z"}))
            .unwrap(),
        )
    }
    async fn Finish(&self, _: &str, _: u64, _: &Result<Value>) -> Result<()> {
        Ok(())
    }
    async fn InterruptRunning(&self) -> Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn APausedScopeAsksReadinessOnceAndResumesWhenItChanges() {
    let Gate = Arc::new(Gate {
        Ready: AtomicBool::new(false),
        Asked: Default::default(),
        Changes: tokio::sync::watch::channel(0).0,
    });
    let Registry = Registry::New(vec![Arc::new(Echo)]).unwrap();
    let Context = SessionContext {
        WorktreeId: None,
        ModelTools: Default::default(),
        GatewaySelection: None,
        SessionId: "s".into(),
        RunId: "r".into(),
        WorkspaceId: "w".into(),
        ModelControls: None,
        Control: Arc::new(Control::default()),
        Snapshot: serde_json::from_str(include_str!("../../fixtures/agents/session.json")).unwrap(),
    };
    let Definition: WorkflowDefinition = serde_json::from_value(json!({"Id":"flow","Revision":1,
        "InputSchema":{},"OutputSchema":{},"MaxConcurrent":1,"TimeoutSeconds":30,
        "Nodes":[{"Id":"only","Kind":"echo","Config":{},"Input":7,"DependsOn":[],
            "TimeoutSeconds":10,"MaxAttempts":1}],
        "Output":{"$Step":"only","Pointer":""}}))
    .unwrap();
    let Journal = Arc::new(GateJournal(Gate.clone()));
    let Work = tokio::spawn(async move {
        ArmillaryServerOrchestration::Escapement::Escapement
            .Execute(&Registry, &Context, "Job", &Definition, &json!({}), Journal)
            .await
    });
    // Nothing changes: the paused scope must not ask again.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(Gate.Asked.load(Ordering::SeqCst), 1);
    assert!(!Work.is_finished());
    Gate.Ready.store(true, Ordering::SeqCst);
    let Resumed = std::time::Instant::now();
    Gate.Changes.send_modify(|Version| *Version += 1);
    let Output = tokio::time::timeout(Duration::from_secs(3), Work)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(Output, json!(7));
    assert!(Resumed.elapsed() < Duration::from_millis(250));
}
