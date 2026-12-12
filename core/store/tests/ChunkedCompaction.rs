use ArmillaryProtocol::*;
use ArmillaryServerPorts::*;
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
    fn Describe(&self) -> Vec<ToolSpec> {
        vec![]
    }
    fn Validate(&self, _: &ToolCall) -> Result<ToolSpec> {
        panic!("summary tool")
    }
    async fn Invoke(
        &self,
        _: &SessionContext,
        _: &ToolCall,
        _: &dyn EventSink,
    ) -> Result<ToolResult> {
        panic!("summary tool")
    }
}
async fn Seed(Store: &Store, Automatic: bool, Mode: &str) -> SessionSnapshot {
    let mut Value = json!({
     "Recipe":{"Id":"r","Revision":1,"ModelRoute":{"Id":"b"},"Prompts":{"System":{"Mode":"None"},"Compact":{"Mode":"Reference","Reference":{"Id":"Summary"}},"CompactChunk":{"Mode":"Reference","Reference":{"Id":"rolling"}}},"Permissions":{"AllowedTools":[],"RequireApproval":[]},"Budget":{"MaxTurns":4,"MaxOutputTokens":4096,"TimeoutSeconds":10},"Compaction":{"KeepRecentRounds":1,"MaxSummaryTokens":256,"Chunked":{"MaxCalls":32,"MaxTotalOutputTokens":2048,"MaxSourceBytes":32768}}},
     "Binding":{"Id":"b","Revision":1,"Instance":{"Id":"i"},"ProviderModel":"m","ContextTokens":2200,"MaxOutputTokens":512,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}},
     "Instance":{"Id":"i","Revision":1,"Driver":"vLLM","Endpoint":"http://localhost:1","ResourceGroup":"g","MaxConcurrency":1,"Parameters":{"ContextMeter":"Utf8Estimate"}},
     "Prompts":{"Compact":{"Reference":{"Id":"Summary","Revision":1},"Sha256":Digest(b"External summary"),"Content":"External summary","Variables":{}},"CompactChunk":{"Reference":{"Id":"rolling","Revision":1},"Sha256":Digest(b"External rolling summary"),"Content":"External rolling summary","Variables":{}}},"ToolDefinitions":[],"ConfigurationDigest":"Fixture"
    });
    if Automatic {
        Value["Recipe"]["Compaction"]["Automatic"] =
            json!({"HeadroomTokens":1000,"MaxAttemptsPerRun":2,"MaxConsecutiveFailures":3});
    }
    match Mode {
        "calls" => Value["Recipe"]["Compaction"]["Chunked"]["MaxCalls"] = json!(1),
        "budget" => Value["Recipe"]["Compaction"]["Chunked"]["MaxTotalOutputTokens"] = json!(32),
        "source" => Value["Recipe"]["Compaction"]["Chunked"]["MaxSourceBytes"] = json!(100),
        "Timeout" => Value["Recipe"]["Budget"]["TimeoutSeconds"] = json!(1),
        "missing-prompt" => {
            Value["Prompts"]
                .as_object_mut()
                .unwrap()
                .remove("CompactChunk");
        }
        _ => (),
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
    let Request = serde_json::from_value(json!({"Input":"original task ALPHA"})).unwrap();
    let (Run, _) = Store.AcceptRun("s", "seed", &Request).await.unwrap();
    let Journal = Store.Journal("s", &Run.Id);
    let Large = if Mode == "fast" {
        "small".into()
    } else {
        "中文 🌙 λ ALPHA OMEGA ".repeat(420)
    };
    let Call:Message=serde_json::from_value(json!({"Id":"a","Role":"Assistant","Blocks":[{"Kind":"ToolCall","ToolCall":{"Id":"Read","Name":"Read","Arguments":{"Path":"file"}}}]})).unwrap();
    let Result:Message=serde_json::from_value(json!({"Id":"t","Role":"Tool","Blocks":[{"Kind":"ToolResult","ToolResult":{"CallId":"Read","Name":"Read","IsError":false,"Artifacts":[],"Content":{"Text":Large}}}]})).unwrap();
    for Message in [
        Call,
        Result,
        TextMessage(
            "Assistant",
            if Mode == "tail" {
                "tail ".repeat(600)
            } else {
                "recent answer".into()
            },
        ),
    ] {
        Journal.AppendMessage(&Message).await.unwrap();
    }
    Journal.Transition(RunState::Completed, None).await.unwrap();
    Snapshot
}
struct Model {
    Store: Store,
    Mode: &'static str,
    Calls: AtomicUsize,
    Fragments: Mutex<Vec<Value>>,
    Budgets: Mutex<Vec<u64>>,
}
impl Model {
    fn New(Store: &Store, Mode: &'static str) -> Arc<Self> {
        Arc::new(Self {
            Store: Store.clone(),
            Mode,
            Calls: AtomicUsize::new(0),
            Fragments: Mutex::new(vec![]),
            Budgets: Mutex::new(vec![]),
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
        let mut Bytes = Context
            .Snapshot
            .Prompts
            .get("System")
            .map_or(0, |Prompts| Prompts.Content.len());
        for Message in Messages {
            for Block in &Message.Blocks {
                Bytes += Block.Text.as_ref().map_or(0, |Text| Text.len());
                Bytes += Block
                    .ToolResult
                    .as_ref()
                    .map_or(0, |Result| Result.Content.to_string().len());
            }
        }
        Context::Measurement(
            &Context.Snapshot.Binding,
            "Utf8Estimate",
            Bytes as u64,
            None,
            Budget,
        )
    }
    async fn Generate(
        &self,
        Context: &SessionContext,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Budget: u64,
        _: &dyn EventSink,
    ) -> Result<ModelOutput> {
        let Measured = self
            .MeasureContext(Context, Messages, Tools, Budget)
            .await?;
        Context::RequireFit(&Measured)?;
        if Context.Snapshot.Prompts.contains_key("System") {
            assert!(Tools.is_empty());
            assert!(Budget <= 256);
            let CallIndex = self.Calls.fetch_add(1, Ordering::SeqCst);
            assert!(self.Store.Snapshot("s").await?.get("Compaction").is_none());
            let Chunk = Context.Snapshot.Prompts["System"].Content == "External rolling summary";
            if Chunk {
                assert_eq!(Messages.len(), 2);
                assert!(Messages.iter().all(|Message| Message.Role == "User"));
                assert_eq!(
                    Messages.last().unwrap().Blocks[0].Text.as_deref(),
                    Some("External rolling summary")
                );
                let Envelope: Value =
                    serde_json::from_str(Messages[0].Blocks[0].Text.as_deref().unwrap()).unwrap();
                assert_eq!(
                    Envelope["PreviousSummary"],
                    if CallIndex == 0 {
                        ""
                    } else {
                        "ALPHA OMEGA summary"
                    }
                );
                self.Fragments.lock().unwrap().push(Envelope);
            }
            if CallIndex == 1 {
                match self.Mode {
                    "crash-before" => std::process::exit(83),
                    "fail" => return Err(Fault::New("Fixture.Summary", "second fragment failed")),
                    "Cancel" => {
                        self.Store.RequestRunCancel(&Context.RunId).await?;
                        Context.Control.Cancel.cancel();
                    }
                    "Timeout" => std::future::pending::<()>().await,
                    _ => (),
                }
            }
            return Ok(ModelOutput {
                Message: TextMessage(
                    "Assistant",
                    if self.Mode == "capacity" {
                        "x".repeat(2100)
                    } else {
                        "ALPHA OMEGA summary".into()
                    },
                ),
                OutputTokens: 32,
            });
        }
        if self.Mode == "crash-after" {
            std::process::exit(84);
        }
        self.Budgets.lock().unwrap().push(Budget);
        assert_eq!(
            self.Store.Run(&Context.RunId).await?.State,
            RunState::Running
        );
        Ok(ModelOutput {
            Message: TextMessage("Assistant", "Done"),
            OutputTokens: 1,
        })
    }
}
async fn Execute(
    Store: &Store,
    Snapshot: SessionSnapshot,
    Model: Arc<Model>,
    Automatic: bool,
) -> (RunView, Result<()>) {
    let Request: RunRequest = serde_json::from_value(if Automatic {
        json!({"Input":"continue current task"})
    } else {
        json!({"Input":"/compact","Compaction":{}})
    })
    .unwrap();
    let (Run, _) = Store.AcceptRun("s", "work", &Request).await.unwrap();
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
    let Runtime = Runtime {
        Model,
        Tools: Arc::new(NoTools),
        Hooks: std::sync::Arc::new(ArmillaryServerPorts::Hooks::NoHooks),
    };
    let Journal = Store.Journal("s", &Run.Id);
    let Result = if Automatic {
        ArmillaryServerOrchestration::Execution(&Runtime)
            .Run(Context, Journal)
            .await
    } else {
        ArmillaryServerOrchestration::Execution(&Runtime)
            .RunCompaction(Context, Journal, Request.Compaction.as_ref().unwrap())
            .await
    };
    (Store.Run(&Run.Id).await.unwrap(), Result)
}
#[tokio::test]
async fn OversizedUnicodeToolResultIsFullyCoveredAndAtomicallyRestored() {
    for Automatic in [false, true] {
        let Dir = tempfile::tempdir().unwrap();
        let Store = Store::Open(&Dir.path().join("data")).await.unwrap();
        let Snapshot = Seed(&Store, Automatic, "Ok").await;
        let Original = Store.Snapshot("s").await.unwrap()["Messages"].clone();
        let Source: Vec<Message> = serde_json::from_value(Original.clone()).unwrap();
        let Expected = ChunkedCompaction::SerializedPrefix(&Source[..3], 32768).unwrap();
        if !Automatic {
            Store.Backup(&Dir.path().join("before")).await.unwrap();
        }
        let Model = Model::New(&Store, "Ok");
        let (Run, Result) = Execute(&Store, Snapshot.clone(), Model.clone(), Automatic).await;
        Result.unwrap();
        assert_eq!(Run.State, RunState::Completed);
        let Full = Store.Snapshot("s").await.unwrap();
        let Compaction: ContextCompaction =
            serde_json::from_value(Full["Compaction"].clone()).unwrap();
        let Report = Compaction.Chunking.as_ref().unwrap();
        assert!(Report.Steps.len() > 1);
        assert_eq!(
            Compaction.SummaryOutputTokens,
            32 * Report.Steps.len() as u64
        );
        assert_eq!(Compaction.Prompt.Id, "rolling");
        assert_eq!(
            Model
                .Fragments
                .lock()
                .unwrap()
                .iter()
                .map(|Fragment| Fragment["Fragment"].as_str().unwrap())
                .collect::<String>(),
            Expected
        );
        ChunkedCompaction::ValidateEvidence(&Snapshot, &Compaction, &Source[..3]).unwrap();
        assert_eq!(
            &Full["Messages"].as_array().unwrap()[..4],
            Original.as_array().unwrap()
        );
        if Automatic {
            assert_eq!(
                *Model.Budgets.lock().unwrap(),
                [Snapshot.Binding.MaxOutputTokens]
            );
            assert_eq!(
                Full["AutomaticCompaction"]["LastAttempt"]["ChargedOutputTokens"],
                Compaction.SummaryOutputTokens
            );
        }
        for Mutation in ["gap", "digest", "budget", "measurement"] {
            let mut Bad = Compaction.clone();
            let Evidence = Bad.Chunking.as_mut().unwrap();
            match Mutation {
                "gap" => Evidence.Steps[1].StartByte += 1,
                "digest" => Evidence.SourceDigest = "0".repeat(64),
                "budget" => Bad.SummaryOutputTokens += 1,
                _ => Evidence.Steps[0].Measurement.Fits = false,
            };
            assert!(ChunkedCompaction::ValidateEvidence(&Snapshot, &Bad, &Source[..3]).is_err());
        }
        if !Automatic {
            Store::Restore(&Dir.path().join("before"), &Dir.path().join("validation"))
                .await
                .unwrap();
            let Target = Store::Open(&Dir.path().join("validation")).await.unwrap();
            let Request: RunRequest =
                serde_json::from_value(json!({"Input":"/compact","Compaction":{}})).unwrap();
            let (Run, _) = Target.AcceptRun("s", "tamper", &Request).await.unwrap();
            let Journal = Target.Journal("s", &Run.Id);
            Journal.Transition(RunState::Running, None).await.unwrap();
            let mut Checkpoint = Compaction.clone();
            Checkpoint.RunId = Run.Id;
            let mut Bad = Checkpoint.clone();
            Bad.Chunking.as_mut().unwrap().Steps[1].StartByte += 1;
            assert_eq!(
                Journal.CommitCompaction(&Bad).await.unwrap_err().Code,
                "Compaction.ChunkEvidence"
            );
            assert!(
                Target
                    .Snapshot("s")
                    .await
                    .unwrap()
                    .get("Compaction")
                    .is_none()
            );
            assert_eq!(
                Journal
                    .CommitCompaction(&Checkpoint)
                    .await
                    .unwrap_err()
                    .Code,
                "Compaction.Usage"
            );
            for Step in &Checkpoint.Chunking.as_ref().unwrap().Steps {
                let Reservation = Journal
                    .ReserveSampling(SamplingKind::Summary, Step.OutputTokens)
                    .await
                    .unwrap();
                Journal
                    .CommitSampling(
                        &Reservation,
                        &ModelOutput {
                            Message: TextMessage("Assistant", "fixture summary"),
                            OutputTokens: Step.OutputTokens,
                        },
                    )
                    .await
                    .unwrap();
            }
            Journal.CommitCompaction(&Checkpoint).await.unwrap();
            assert_eq!(
                Target.Snapshot("s").await.unwrap()["Compaction"]["Id"],
                Checkpoint.Id
            );
        }
        Store.Backup(&Dir.path().join("backup")).await.unwrap();
        Store::Restore(&Dir.path().join("backup"), &Dir.path().join("restored"))
            .await
            .unwrap();
        let Restored = Store::Open(&Dir.path().join("restored")).await.unwrap();
        assert_eq!(Restored.Snapshot("s").await.unwrap(), Full);
    }
}
#[tokio::test]
async fn ExactSessionCheckpointReusesWithoutAnotherModelCall() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Snapshot = Seed(&Store, false, "fast").await;
    let Model = Model::New(&Store, "fast");
    Execute(&Store, Snapshot.clone(), Model.clone(), false)
        .await
        .1
        .unwrap();
    let Before = Store.Snapshot("s").await.unwrap();
    let Calls = Model.Calls.load(Ordering::SeqCst);
    let Checkpoint: ContextCompaction =
        serde_json::from_value(Before["Compaction"].clone()).unwrap();
    for (Key, Digest, Expected) in [
        (
            "reuse",
            Checkpoint.SourceDigest.clone(),
            RunState::Completed,
        ),
        ("different", "0".repeat(64), RunState::Failed),
    ] {
        let Request: RunRequest = serde_json::from_value(json!({
            "Input":"/compact","Compaction":{"Reuse":{"CheckpointId":Checkpoint.Id,"SourceDigest":Digest}}
        })).unwrap();
        let (Run, _) = Store.AcceptRun("s", Key, &Request).await.unwrap();
        let Journal = Store.Journal("s", &Run.Id);
        let Runtime = Runtime {
            Model: Model.clone(),
            Tools: Arc::new(NoTools),
            Hooks: std::sync::Arc::new(ArmillaryServerPorts::Hooks::NoHooks),
        };
        let Context = SessionContext {
            WorktreeId: None,
            SessionId: "s".into(),
            RunId: Run.Id.clone(),
            WorkspaceId: "w".into(),
            ModelTools: Default::default(),
            GatewaySelection: None,
            ModelControls: None,
            Control: Arc::new(Control::default()),
            Snapshot: Snapshot.clone(),
        };
        let Result = ArmillaryServerOrchestration::Execution(&Runtime)
            .RunCompaction(Context, Journal, Request.Compaction.as_ref().unwrap())
            .await;
        assert_eq!(Store.Run(&Run.Id).await.unwrap().State, Expected);
        if Expected == RunState::Failed {
            assert_eq!(Result.unwrap_err().Code, "Compaction.Stale");
        } else {
            assert!(Result.is_ok());
        }
        assert_eq!(
            Store.Snapshot("s").await.unwrap()["Compaction"],
            Before["Compaction"]
        );
        assert_eq!(Model.Calls.load(Ordering::SeqCst), Calls);
    }
}

#[tokio::test]
async fn SmallSourceKeepsSingleRequestAndExternalPrompt() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Snapshot = Seed(&Store, false, "fast").await;
    let Model = Model::New(&Store, "fast");
    Execute(&Store, Snapshot, Model.clone(), false)
        .await
        .1
        .unwrap();
    let Full = Store.Snapshot("s").await.unwrap();
    assert!(Full["Compaction"].get("Chunking").is_none());
    assert_eq!(Model.Calls.load(Ordering::SeqCst), 1);
    assert_eq!(Full["Compaction"]["Prompt"]["Id"], "Summary");
}
#[tokio::test]
async fn LimitsLaterFailureCancelTimeoutAndOversizedTailPublishNothing() {
    for (Mode, Code) in [
        ("source", "Compaction.SourceLimit"),
        ("calls", "Compaction.ChunkCalls"),
        ("budget", "Budget.Output"),
        ("capacity", "Compaction.ChunkCapacity"),
        ("fail", "Fixture.Summary"),
        ("Cancel", "Run.Cancelled"),
        ("Timeout", "Budget.Timeout"),
        ("tail", "Model.ContextLimit"),
        ("missing-prompt", "Compaction.Prompt"),
    ] {
        let Dir = tempfile::tempdir().unwrap();
        let Store = Store::Open(Dir.path()).await.unwrap();
        let Snapshot = Seed(&Store, false, Mode).await;
        let Original = Store.Snapshot("s").await.unwrap()["Messages"].clone();
        let Model = Model::New(&Store, Mode);
        let (_, Result) = Execute(&Store, Snapshot, Model.clone(), false).await;
        assert_eq!(Result.unwrap_err().Code, Code, "{Mode}");
        let Full = Store.Snapshot("s").await.unwrap();
        assert!(Full.get("Compaction").is_none(), "{Mode}");
        assert_eq!(Full["Messages"], Original);
        if Mode == "source" {
            assert_eq!(Model.Calls.load(Ordering::SeqCst), 0);
        }
    }
}
#[tokio::test]
async fn AutomaticLaterFailureChargesConfirmedAndUnknownChunksOnly() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Snapshot = Seed(&Store, true, "Ok").await;
    let Model = Model::New(&Store, "fail");
    let (_, Result) = Execute(&Store, Snapshot, Model, true).await;
    assert_eq!(Result.unwrap_err().Code, "Model.ContextLimit");
    let Full = Store.Snapshot("s").await.unwrap();
    assert!(Full.get("Compaction").is_none());
    assert_eq!(
        Full["AutomaticCompaction"]["LastAttempt"]["ChargedOutputTokens"],
        32 + 256 // One confirmed chunk, one unconfirmed dispatched chunk.
    );
    assert_eq!(
        Full["AutomaticCompaction"]["LastAttempt"]["ErrorCode"],
        "Fixture.Summary"
    );
}
#[tokio::test]
async fn ChunkCrashChild() {
    let Ok(Path) = std::env::var("ARMILLARY_CHUNK_CRASH_PATH") else {
        return;
    };
    let Store = Store::Open(std::path::Path::new(&Path)).await.unwrap();
    let Snapshot = Seed(&Store, true, "Ok").await;
    let Mode = if std::env::var("ARMILLARY_CHUNK_CRASH_MODE").unwrap() == "before" {
        "crash-before"
    } else {
        "crash-after"
    };
    Execute(&Store, Snapshot, Model::New(&Store, Mode), true)
        .await
        .1
        .unwrap();
    panic!("must exit");
}
#[tokio::test]
async fn ActualExitBetweenChunksOrAfterCommitPreservesTheCorrectProjection() {
    for (Mode, Code) in [("before", 83), ("after", 84)] {
        let Dir = tempfile::tempdir().unwrap();
        let Status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "ChunkCrashChild"])
            .env("ARMILLARY_CHUNK_CRASH_PATH", Dir.path())
            .env("ARMILLARY_CHUNK_CRASH_MODE", Mode)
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
        assert_eq!(Full.get("Compaction").is_some(), Mode == "after");
        if Mode == "before" {
            assert_eq!(Attempt["ChargedOutputTokens"], 32 + 256);
        } else {
            assert!(
                Full["Compaction"]["Chunking"]["Steps"]
                    .as_array()
                    .unwrap()
                    .len()
                    > 1
            );
        }
    }
}
