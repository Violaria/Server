use ArmillaryProtocol::*;
use ArmillaryServerPorts::*;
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
    fn Describe(&self) -> Vec<ToolSpec> {
        vec![ToolSpec {
            Freeform: None,
            Attributes: ArmillaryServerPorts::ToolAttributePolicy::Plain("Read"),
            Name: "Read".into(),
            Description: "Read fixture".into(),
            InputSchema: json!({"type":"object"}),
            OutputSchema: json!({}),
            ImplementationDigest: "Fixture".into(),
            SideEffect: SideEffect::None,
        }]
    }
    fn Validate(&self, _: &ToolCall) -> Result<ToolSpec> {
        Ok(self.Describe().remove(0))
    }
    async fn Invoke(
        &self,
        _: &SessionContext,
        Call: &ToolCall,
        _: &dyn EventSink,
    ) -> Result<ToolResult> {
        Ok(serde_json::from_value(json!({"CallId":Call.Id,"Name":Call.Name,"IsError":false,"Artifacts":[],"Content":"tool detail ".repeat(180)})).unwrap())
    }
}
async fn Seed(Store: &Store, Automatic: bool, Budget: u64, Headroom: u64) -> SessionSnapshot {
    let mut Value = json!({
        "Recipe":{"Id":"r","Revision":1,"ModelRoute":{"Id":"b"},"Prompts":{"System":{"Mode":"None"},"Compact":{"Mode":"Reference","Reference":{"Id":"Summary"}}},"Permissions":{"AllowedTools":["Read"],"RequireApproval":[]},"Budget":{"MaxTurns":6,"MaxOutputTokens":Budget,"TimeoutSeconds":10},"Compaction":{"KeepRecentRounds":1,"MaxSummaryTokens":256}},
        "Binding":{"Id":"b","Revision":1,"Instance":{"Id":"i"},"ProviderModel":"m","ContextTokens":8000,"MaxOutputTokens":500,"Capabilities":["Chat","Tools"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}},
        "Instance":{"Id":"i","Revision":1,"Driver":"vLLM","Endpoint":"http://localhost:1","ResourceGroup":"g","MaxConcurrency":1,"Parameters":{"ContextMeter":"Utf8Estimate"}},
        "Prompts":{"Compact":{"Reference":{"Id":"Summary","Revision":1},"Sha256":Digest(b"External summary instruction"),"Content":"External summary instruction","Variables":{}}},"ToolDefinitions":Tools.Describe(),"ConfigurationDigest":"Fixture"
    });
    if Automatic {
        Value["Recipe"]["Compaction"]["Automatic"] =
            json!({"HeadroomTokens":Headroom,"MaxAttemptsPerRun":2,"MaxConsecutiveFailures":3});
    }
    let Snapshot: SessionSnapshot = serde_json::from_value(Value).unwrap();
    Store
        .CreateSession(
            "s",
            "w",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let Request = serde_json::from_value(json!({"Input":"old detail ".repeat(220)})).unwrap();
    let (Run, _) = Store.AcceptRun("s", "seed", &Request).await.unwrap();
    let Journal = Store.Journal("s", &Run.Id);
    Journal
        .AppendMessage(&TextMessage("Assistant", "old answer"))
        .await
        .unwrap();
    Journal.Transition(RunState::Completed, None).await.unwrap();
    Snapshot
}
struct Model {
    Store: Store,
    Mode: &'static str,
    Summaries: AtomicUsize,
    Main: AtomicUsize,
    Budgets: Mutex<Vec<u64>>,
    Entered: tokio::sync::Notify,
}
impl Model {
    fn New(Store: &Store, Mode: &'static str) -> Arc<Self> {
        Arc::new(Self {
            Store: Store.clone(),
            Mode,
            Summaries: AtomicUsize::new(0),
            Main: AtomicUsize::new(0),
            Budgets: Mutex::new(vec![]),
            Entered: tokio::sync::Notify::new(),
        })
    }
}
#[async_trait]
impl LanguageModel for Model {
    async fn MeasureContext(
        &self,
        Context: &SessionContext,
        Messages: &[Message],
        _: &[ToolSpec],
        Budget: u64,
    ) -> Result<ContextMeasurement> {
        let Size = Messages
            .iter()
            .flat_map(|Message| &Message.Blocks)
            .map(|Block| {
                Block.Text.as_ref().map_or(0, |Text| Text.len())
                    + Block
                        .ToolResult
                        .as_ref()
                        .map_or(0, |Result| Result.Content.to_string().len())
            })
            .sum::<usize>() as u64;
        Context::Measurement(
            &Context.Snapshot.Binding,
            "Utf8Estimate",
            Size,
            None,
            Budget,
        )
    }
    async fn Generate(
        &self,
        Context: &SessionContext,
        Messages: &[Message],
        Toolset: &[ToolSpec],
        Budget: u64,
        _: &dyn EventSink,
    ) -> Result<ModelOutput> {
        if Context
            .Snapshot
            .Prompts
            .get("System")
            .is_some_and(|Prompts| Prompts.Content == "External summary instruction")
        {
            self.Summaries.fetch_add(1, Ordering::SeqCst);
            assert!(Toolset.is_empty());
            assert_eq!(
                Messages.last().unwrap().Blocks[0].Text.as_deref(),
                Some("External summary instruction")
            );
            assert!(Budget <= 256);
            match self.Mode {
                "crash-before" => std::process::exit(77),
                "Cancel" => {
                    self.Store.RequestRunCancel(&Context.RunId).await?;
                    Context.Control.Cancel.cancel();
                }
                "Timeout" => std::future::pending::<()>().await,
                "pause" => {
                    self.Store
                        .SetSessionState("s", SessionState::Pausing)
                        .await?;
                    Context.Control.Pause();
                    self.Entered.notify_one();
                }
                "fail" => return Err(Fault::New("Fixture.Summary", "Summary unavailable")),
                _ => (),
            }
            return Ok(ModelOutput {
                Message: TextMessage("Assistant", "Summary."),
                OutputTokens: 20,
            });
        }
        if self.Mode == "crash-after" {
            std::process::exit(78);
        }
        let Turn = self.Main.fetch_add(1, Ordering::SeqCst);
        self.Budgets.lock().unwrap().push(Budget);
        assert_eq!(
            self.Store.Run(&Context.RunId).await?.State,
            RunState::Running
        );
        // Every projection must still have valid, complete call/result groups.
        let _ = Compaction::Split(Messages, 0)?;
        if Turn == 0 {
            assert!(
                Messages
                    .iter()
                    .flat_map(|Message| &Message.Blocks)
                    .any(|Block| Block.Text.as_deref() == Some("current task"))
            );
        }
        let mut Message = TextMessage("Assistant", "Done");
        if self.Mode == "Tools" && Turn < 3 {
            Message.Blocks.push(serde_json::from_value(json!({"Kind":"ToolCall","ToolCall":{"Id":format!("call-{Turn}"),"Name":"Read","Arguments":{}}})).unwrap());
        }
        Ok(ModelOutput {
            Message,
            OutputTokens: 1,
        })
    }
}
async fn Run(
    Store: &Store,
    Snapshot: SessionSnapshot,
    Model: Arc<Model>,
    Key: &str,
) -> (RunView, Result<()>) {
    let Request = serde_json::from_value(json!({"Input":"current task"})).unwrap();
    let (Run, _) = Store.AcceptRun("s", Key, &Request).await.unwrap();
    let Context = SessionContext {
        WorktreeId: None,
        ModelTools: Default::default(),
        GatewaySelection: None,
        ModelControls: None,
        SessionId: "s".into(),
        RunId: Run.Id.clone(),
        WorkspaceId: "w".into(),
        Snapshot,
        Control: Arc::new(Control::default()),
    };
    let Result = ArmillaryServerOrchestration::Execution(&Runtime {
        Model,
        Tools: Arc::new(Tools),
        Hooks: std::sync::Arc::new(ArmillaryServerPorts::Hooks::NoHooks),
    })
    .Run(Context, Store.Journal("s", &Run.Id))
    .await;
    (Store.Run(&Run.Id).await.unwrap(), Result)
}
#[tokio::test]
async fn AutomaticCheckpointsPreserveToolPairsAndRunWithActualBudgetAndRestore() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(&Dir.path().join("data")).await.unwrap();
    let Snapshot = Seed(&Store, true, 5000, 6500).await;
    let Original = Store.Snapshot("s").await.unwrap()["Messages"]
        .as_array()
        .unwrap()
        .clone();
    let Model = Model::New(&Store, "Tools");
    let (Run, Result) = Run(&Store, Snapshot, Model.clone(), "work").await;
    Result.unwrap();
    assert_eq!(Run.State, RunState::Completed);
    assert_eq!(Model.Summaries.load(Ordering::SeqCst), 2);
    assert_eq!(*Model.Budgets.lock().unwrap(), [500, 500, 500, 500]);
    let Budget = Store.Journal("s", &Run.Id).BudgetState().await.unwrap();
    assert_eq!(
        (
            Budget.OwnTokens,
            Budget.DelegatedTokens,
            Budget.ReservedTokens
        ),
        (4, 40, 0)
    );
    assert_eq!(Budget.RemainingTokens(), 4956);
    let Full = Store.Snapshot("s").await.unwrap();
    assert_eq!(
        &Full["Messages"].as_array().unwrap()[..Original.len()],
        Original
    );
    assert_eq!(Full["Compaction"]["Trigger"], "Automatic");
    assert_eq!(
        Full["AutomaticCompaction"]["LastAttempt"]["ChargedOutputTokens"],
        20
    );
    assert_eq!(Full["AutomaticCompaction"]["ConsecutiveFailures"], 0);
    let Events = Store.Events("s", 0, 256).await.unwrap();
    let Commits: Vec<_> = Events
        .iter()
        .filter(|Event| Event.Type == "Extension.Compaction.Committed")
        .collect();
    assert_eq!(Commits.len(), 2);
    assert_eq!(Commits[1].Payload["ParentId"], Commits[0].Payload["Id"]);
    assert_eq!(
        Events
            .iter()
            .filter(|Event| Event.Type == "Run.State"
                && Event.RunId.as_ref() == Some(&Run.Id)
                && Event.Payload["State"] == "Completed")
            .count(),
        1
    );
    Store.Backup(&Dir.path().join("backup")).await.unwrap();
    Store::Restore(&Dir.path().join("backup"), &Dir.path().join("restored"))
        .await
        .unwrap();
    let Restored = Store::Open(&Dir.path().join("restored")).await.unwrap();
    assert_eq!(Restored.Snapshot("s").await.unwrap(), Full);
}
#[tokio::test]
async fn FailureChargesReservationAndCircuitSurvivesRestartUntilManualSuccess() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Snapshot = Seed(&Store, true, 5000, 6500).await;
    for Index in 1..=3 {
        let Model = Model::New(&Store, "fail");
        Run(
            &Store,
            Snapshot.clone(),
            Model.clone(),
            &format!("failure-{Index}"),
        )
        .await
        .1
        .unwrap();
        assert_eq!(*Model.Budgets.lock().unwrap(), [500]);
        let State = Store.Snapshot("s").await.unwrap();
        assert!(State.get("Compaction").is_none());
        assert_eq!(State["AutomaticCompaction"]["ConsecutiveFailures"], Index);
        assert_eq!(
            State["AutomaticCompaction"]["LastAttempt"]["ChargedOutputTokens"],
            256
        );
    }
    Store.Close().await;
    let Store = Store::Open(Dir.path()).await.unwrap();
    Store.Recover().await.unwrap();
    Store
        .SetSessionState("s", SessionState::Active)
        .await
        .unwrap();
    let Model = Model::New(&Store, "Ok");
    Run(&Store, Snapshot.clone(), Model.clone(), "Circuit")
        .await
        .1
        .unwrap();
    assert_eq!(Model.Summaries.load(Ordering::SeqCst), 0);
    assert_eq!(*Model.Budgets.lock().unwrap(), [500]);
    let Request: RunRequest =
        serde_json::from_value(json!({"Input":"/compact","Compaction":{}})).unwrap();
    let (Manual, _) = Store.AcceptRun("s", "reset", &Request).await.unwrap();
    let Context = SessionContext {
        WorktreeId: None,
        ModelTools: Default::default(),
        GatewaySelection: None,
        ModelControls: None,
        SessionId: "s".into(),
        RunId: Manual.Id.clone(),
        WorkspaceId: "w".into(),
        Snapshot: Snapshot.clone(),
        Control: Arc::new(Control::default()),
    };
    ArmillaryServerOrchestration::Execution(&Runtime {
        Model: Model::New(&Store, "Ok"),
        Tools: Arc::new(Tools),
        Hooks: std::sync::Arc::new(ArmillaryServerPorts::Hooks::NoHooks),
    })
    .RunCompaction(
        Context,
        Store.Journal("s", &Manual.Id),
        Request.Compaction.as_ref().unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        Store.Snapshot("s").await.unwrap()["AutomaticCompaction"]["ConsecutiveFailures"],
        0
    );
    // New raw history permits a later automatic checkpoint after the manual reset.
    Store
        .Journal("s", &Manual.Id)
        .AppendMessage(&TextMessage("Assistant", "detail ".repeat(400)))
        .await
        .unwrap();
    let Model = Model::New(&Store, "Ok");
    Run(&Store, Snapshot, Model.clone(), "after-reset")
        .await
        .1
        .unwrap();
    assert_eq!(Model.Summaries.load(Ordering::SeqCst), 1);
}
#[tokio::test]
async fn AbsentPolicyBelowThresholdAndLastOutputTokenDoNotSample() {
    for (Automatic, Budget, Headroom) in [(false, 5000, 6500), (true, 5000, 100), (true, 1, 6500)] {
        let Dir = tempfile::tempdir().unwrap();
        let Store = Store::Open(Dir.path()).await.unwrap();
        let Snapshot = Seed(&Store, Automatic, Budget, Headroom).await;
        let Model = Model::New(&Store, "Ok");
        Run(&Store, Snapshot, Model.clone(), "work")
            .await
            .1
            .unwrap();
        assert_eq!(Model.Summaries.load(Ordering::SeqCst), 0);
        assert!(
            Store
                .Snapshot("s")
                .await
                .unwrap()
                .get("AutomaticCompaction")
                .is_none()
        );
    }
}
#[tokio::test]
async fn CancelAndAbsoluteTimeoutSettleReservationWithoutProjection() {
    for Mode in ["Cancel", "Timeout"] {
        let Dir = tempfile::tempdir().unwrap();
        let Store = Store::Open(Dir.path()).await.unwrap();
        let mut Snapshot = Seed(&Store, true, 5000, 6500).await;
        Snapshot.Recipe.Budget.TimeoutSeconds = 1;
        let Model = Model::New(&Store, Mode);
        let (Run, Result) = Run(&Store, Snapshot, Model.clone(), "work").await;
        assert_eq!(
            Result.unwrap_err().Code,
            if Mode == "Cancel" {
                "Run.Cancelled"
            } else {
                "Budget.Timeout"
            }
        );
        assert_eq!(
            Run.State,
            if Mode == "Cancel" {
                RunState::Cancelled
            } else {
                RunState::Failed
            }
        );
        assert_eq!(Model.Main.load(Ordering::SeqCst), 0);
        let Full = Store.Snapshot("s").await.unwrap();
        assert!(Full.get("Compaction").is_none());
        assert_eq!(
            Full["AutomaticCompaction"]["LastAttempt"]["State"],
            "Failed"
        );
        assert_eq!(
            Full["AutomaticCompaction"]["LastAttempt"]["ChargedOutputTokens"],
            if Mode == "Cancel" { 20 } else { 256 }
        );
    }
}
#[tokio::test]
async fn PauseBetweenSamplingAndCommitWaitsThenContinuesSameRun() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Snapshot = Seed(&Store, true, 5000, 6500).await;
    let Request = serde_json::from_value(json!({"Input":"current task"})).unwrap();
    let (Run, _) = Store.AcceptRun("s", "work", &Request).await.unwrap();
    let Control = Arc::new(Control::default());
    let Context = SessionContext {
        WorktreeId: None,
        ModelTools: Default::default(),
        GatewaySelection: None,
        ModelControls: None,
        SessionId: "s".into(),
        RunId: Run.Id.clone(),
        WorkspaceId: "w".into(),
        Snapshot,
        Control: Control.clone(),
    };
    let Model = Model::New(&Store, "pause");
    let Runtime = Runtime {
        Model: Model.clone(),
        Tools: Arc::new(Tools),
        Hooks: std::sync::Arc::new(ArmillaryServerPorts::Hooks::NoHooks),
    };
    let Journal = Store.Journal("s", &Run.Id);
    let Task = tokio::spawn(async move {
        ArmillaryServerOrchestration::Execution(&Runtime)
            .Run(Context, Journal)
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), Model.Entered.notified())
        .await
        .unwrap();
    let Full = Store.Snapshot("s").await.unwrap();
    assert!(Full.get("Compaction").is_none());
    assert_eq!(
        Full["AutomaticCompaction"]["LastAttempt"]["State"],
        "Started"
    );
    Store
        .SetSessionState("s", SessionState::Active)
        .await
        .unwrap();
    Control.Resume();
    Task.await.unwrap().unwrap();
    assert_eq!(Store.Run(&Run.Id).await.unwrap().State, RunState::Completed);
}
#[tokio::test]
async fn CrashChild() {
    let Ok(Path) = std::env::var("ARMILLARY_AUTO_CRASH_PATH") else {
        return;
    };
    let Store = Store::Open(std::path::Path::new(&Path)).await.unwrap();
    let Snapshot = Seed(&Store, true, 5000, 6500).await;
    let Mode = if std::env::var("ARMILLARY_AUTO_CRASH_MODE").unwrap() == "before" {
        "crash-before"
    } else {
        "crash-after"
    };
    Run(&Store, Snapshot, Model::New(&Store, Mode), "work")
        .await
        .1
        .unwrap();
    panic!("child must exit at requested durable boundary");
}
#[tokio::test]
async fn ActualProcessExitRecoversBothSidesOfCheckpointCommitWithoutReplay() {
    for (Mode, Code) in [("before", 77), ("after", 78)] {
        let Dir = tempfile::tempdir().unwrap();
        let Status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "CrashChild", "--nocapture"])
            .env("ARMILLARY_AUTO_CRASH_PATH", Dir.path())
            .env("ARMILLARY_AUTO_CRASH_MODE", Mode)
            .status()
            .unwrap();
        assert_eq!(Status.code(), Some(Code));
        let Store = Store::Open(Dir.path()).await.unwrap();
        Store.Recover().await.unwrap();
        let Full = Store.Snapshot("s").await.unwrap();
        let Attempt = &Full["AutomaticCompaction"]["LastAttempt"];
        assert_eq!(
            Store
                .Run(Attempt["RunId"].as_str().unwrap())
                .await
                .unwrap()
                .State,
            RunState::Interrupted
        );
        assert_eq!(
            Attempt["State"],
            if Mode == "before" {
                "Interrupted"
            } else {
                "Committed"
            }
        );
        assert_eq!(
            Attempt["ChargedOutputTokens"],
            if Mode == "before" { 256 } else { 20 }
        );
        assert_eq!(
            Full["AutomaticCompaction"]["ConsecutiveFailures"],
            if Mode == "before" { 1 } else { 0 }
        );
        assert_eq!(Full.get("Compaction").is_some(), Mode == "after");
        let Recovered = Full.clone();
        Store.Recover().await.unwrap();
        assert_eq!(Store.Snapshot("s").await.unwrap(), Recovered);
        assert_eq!(Full["Messages"].as_array().unwrap().len(), 3);
        assert!(
            Store
                .Journal("s", Attempt["RunId"].as_str().unwrap())
                .Messages()
                .await
                .unwrap()
                .len()
                <= 3
        );
    }
}
#[test]
fn ThresholdIsInclusiveAndSaturatesForEffectiveWindowChanges() {
    let Measurement:ContextMeasurement=serde_json::from_value(json!({"RequestId":"r","Binding":{"Id":"b","Revision":1},"Source":"Utf8Estimate","Fits":true,"InputTokens":1000,"ConfiguredContextTokens":8000,"EffectiveContextTokens":8000,"ReservedOutputTokens":500,"RemainingInputTokens":6500})).unwrap();
    assert_eq!(AutomaticCompaction::Threshold(&Measurement, 6500), 1000);
    assert_eq!(AutomaticCompaction::Threshold(&Measurement, 9000), 0);
}

#[tokio::test]
async fn EqualityTriggersButOneTokenBelowDoesNot() {
    for (Headroom, Expected) in [(5058, 1), (5057, 0)] {
        let Dir = tempfile::tempdir().unwrap();
        let Store = Store::Open(Dir.path()).await.unwrap();
        let Snapshot = Seed(&Store, true, 5000, Headroom).await;
        let Model = Model::New(&Store, "Ok");
        Run(&Store, Snapshot, Model.clone(), "work")
            .await
            .1
            .unwrap();
        assert_eq!(Model.Summaries.load(Ordering::SeqCst), Expected);
    }
}
