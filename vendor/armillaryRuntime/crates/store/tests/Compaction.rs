use ArmillaryCore::*;
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use async_trait::async_trait;
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

async fn Seed(Store: &Store) -> SessionSnapshot {
    SeedWithMemory(Store, false).await
}
async fn SeedWithMemory(Store: &Store, Memory: bool) -> SessionSnapshot {
    let mut Snapshot: SessionSnapshot = serde_json::from_value(json!({
        "Recipe":{"Id":"r","Revision":1,"ModelBinding":{"Id":"b","Revision":1},"Prompts":{"System":{"Mode":"None"},"Compact":{"Mode":"Reference","Reference":{"Id":"Summary","Revision":1}}},"Permissions":{"AllowedTools":[],"RequireApproval":[]},"Budget":{"MaxTurns":4,"MaxOutputTokens":1024,"TimeoutSeconds":10},"Compaction":{"KeepRecentRounds":1,"MaxSummaryTokens":128}},
        "Binding":{"Id":"b","Revision":1,"Instance":{"Id":"i","Revision":1},"ProviderModel":"m","ContextTokens":32768,"MaxOutputTokens":512,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}},
        "Instance":{"Id":"i","Revision":1,"Driver":"vLLM","Endpoint":"http://localhost:1","ResourceGroup":"g","MaxConcurrency":1,"Parameters":{"contextMeter":"Utf8Estimate"}},
        "Prompts":{"Compact":{"Reference":{"Id":"Summary","Revision":1},"Sha256":Digest(b"External summary instruction"),"Content":"External summary instruction","Variables":{}}},"ToolDefinitions":[],"ConfigurationDigest":"Fixture"
    })).unwrap();
    if Memory {
        Snapshot.Recipe.Memory=Some(serde_json::from_value(json!({"Bindings":{"Project":{"Space":{"Id":"notes","Revision":1},"Writable":false}},"IndexMaxLines":200,"IndexMaxBytes":25000})).unwrap());
        Snapshot.MemorySpaces=Some(serde_json::from_value(json!({"Project":{"Id":"notes","Revision":1,"Store":"SqliteMemory","Retriever":"TextMemory","Namespace":"w","WorkspaceIds":["w"],"MaxDocumentBytes":131072,"MaxTotalBytes":16777216,"MaxDocuments":1024}})).unwrap());
        Snapshot.Prompts.insert("Memory".into(),serde_json::from_value(json!({"Reference":{"Id":"memory","Revision":1},"Content":"Do not summarize permanent memory.","Sha256":Digest(b"Do not summarize permanent memory."),"Variables":{}})).unwrap());
    }
    Store
        .CreateSession(
            "s",
            "w",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let Request: RunRequest =
        serde_json::from_value(json!({"Input":"old detail ".repeat(100)})).unwrap();
    let (Run, _) = Store.AcceptRun("s", "seed", &Request).await.unwrap();
    let Journal = Store.Journal("s", &Run.Id);
    for (Role, Content) in [
        ("Assistant", "old answer ".repeat(100)),
        ("User", "recent request".into()),
        ("Assistant", "recent answer".into()),
    ] {
        Journal
            .AppendMessage(&TextMessage(Role, Content))
            .await
            .unwrap();
    }
    Journal.Transition(RunState::Completed, None).await.unwrap();
    Snapshot
}
struct NoTools;
#[async_trait]
impl ToolHost for NoTools {
    async fn LoadMemory(&self, Context: &SessionContext) -> Result<Option<MemoryContext>> {
        let Some(Policy) = &Context.Snapshot.Recipe.Memory else {
            return Ok(None);
        };
        Ok(Some(MemoryContext {
            SessionId: Context.SessionId.clone(),
            RunId: Context.RunId.clone(),
            LoadedAt: "now".into(),
            Indexes: vec![Memory::Index(
                "Project",
                &Policy.Bindings["Project"],
                Policy,
                None,
            )?],
        }))
    }

    fn Describe(&self) -> Vec<ToolSpec> {
        vec![]
    }
    fn Validate(&self, _: &ToolCall) -> Result<ToolSpec> {
        panic!("summary invoked tool")
    }
    async fn Invoke(
        &self,
        _: &SessionContext,
        _: &ToolCall,
        _: &dyn EventSink,
    ) -> Result<ToolResult> {
        panic!("summary invoked tool")
    }
}
struct Model {
    Calls: AtomicUsize,
    Mode: &'static str,
    Store: Store,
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
        let Total = Messages
            .iter()
            .flat_map(|Message| &Message.Blocks)
            .filter_map(|Block| Block.Text.as_ref())
            .map(|Text| Text.len() as u64)
            .sum::<u64>()
            + 16;
        Context::Measurement(
            &Context.Snapshot.Binding,
            "Utf8Estimate",
            Total,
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
        Events: &dyn EventSink,
    ) -> Result<ModelOutput> {
        self.Calls.fetch_add(1, Ordering::SeqCst);
        assert!(Tools.is_empty());
        assert!(Context.Snapshot.MemoryContext.is_none());
        assert!(!Context.Snapshot.Prompts.contains_key("Memory"));
        assert_eq!(
            Messages[Messages.len() - 2].Blocks[0].Text.as_deref(),
            Some("External summary instruction")
        );
        assert_eq!(Budget, 128);
        assert_eq!(
            Context.Snapshot.Prompts["System"].Content,
            "External summary instruction"
        );
        assert!(
            Messages
                .iter()
                .flat_map(|Message| &Message.Blocks)
                .any(|Block| Block.Text.as_deref() == Some("Keep paths"))
        );
        Events
            .Emit("Model.Text", json!({"Text":"private partial"}))
            .await?;
        Events
            .Emit(
                "Extension.Context.Measured",
                json!({"invalid":"must not leak"}),
            )
            .await?;
        match self.Mode {
            "Cancel" => self.Store.RequestRunCancel(&Context.RunId).await?,
            "interrupt" => {
                Context.Control.Interrupt();
                return Err(Fault::Cancelled());
            }
            "source-limit" => return Err(Fault::New("Model.ContextLimit", "source too large")),
            "stale" => {
                self.Store
                    .Journal("s", &Context.RunId)
                    .AppendMessage(&TextMessage("User", "concurrent change"))
                    .await?
            }
            _ => (),
        }
        let mut Message = TextMessage(
            "Assistant",
            match self.Mode {
                "Empty" => String::new(),
                "larger" => "x".repeat(5000),
                _ => "Summary of earlier work.".into(),
            },
        );
        if self.Mode == "Tool" {
            Message.Blocks.push(
                serde_json::from_value(
                    json!({"Kind":"ToolCall","ToolCall":{"Id":"bad","Name":"Read","Arguments":{}}}),
                )
                .unwrap(),
            );
        }
        Ok(ModelOutput {
            Message,
            OutputTokens: if self.Mode == "budget" { 129 } else { 24 },
        })
    }
}
async fn Compact(
    Store: &Store,
    Snapshot: SessionSnapshot,
    Key: &str,
    Mode: &'static str,
    Attempt: Option<String>,
) -> (RunView, Result<()>) {
    let Request: RunRequest = serde_json::from_value(
        json!({"Input":"/compact","Compaction":{"Instructions":"Keep paths"}}),
    )
    .unwrap();
    let Request = RunRequest {
        Controls: None,
        AttemptOf: Attempt,
        ..Request
    };
    let (Run, _) = Store.AcceptRun("s", Key, &Request).await.unwrap();
    let Runtime = Runtime {
        Model: Arc::new(Model {
            Calls: AtomicUsize::new(0),
            Mode,
            Store: Store.clone(),
        }),
        Tools: Arc::new(NoTools),
        Hooks: std::sync::Arc::new(ArmillaryCore::Hooks::NoHooks),
    };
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
    let Result = Runtime
        .RunCompaction(
            Context,
            Store.Journal("s", &Run.Id),
            Request.Compaction.as_ref().unwrap(),
        )
        .await;
    (Store.Run(&Run.Id).await.unwrap(), Result)
}
#[tokio::test]
async fn CommittedProjectionPreservesAuditAndSurvivesRepeatRestartBackupAndIdempotency() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(&Dir.path().join("data")).await.unwrap();
    let Snapshot = Seed(&Store).await;
    let Original = Store.Snapshot("s").await.unwrap()["Messages"].clone();
    let Queued: SessionInputRequest =
        serde_json::from_value(json!({"Input":"pending operator message","Priority":"Next"}))
            .unwrap();
    let Queued = Store.EnqueueInput("s", "Pending", &Queued).await.unwrap();
    let (Run, Result) = Compact(&Store, Snapshot.clone(), "c1", "Ok", None).await;
    Result.unwrap();
    assert_eq!(
        Store.Input("s", &Queued.Id).await.unwrap().State,
        InputState::Pending
    );
    assert_eq!(Run.State, RunState::Completed);
    let Full = Store.Snapshot("s").await.unwrap();
    assert_eq!(Full["Messages"], Original);
    assert!(Full.get("ContextMeasurement").is_none());
    let Projected = Store.Journal("s", &Run.Id).Messages().await.unwrap();
    assert_eq!(Projected.len(), 2);
    assert_eq!(Projected[0].Role, "User");
    assert_eq!(
        Projected[1],
        serde_json::from_value::<Message>(Original[3].clone()).unwrap()
    );
    let Request = serde_json::from_value(
        json!({"Input":"/compact","Compaction":{"Instructions":"Keep paths"}}),
    )
    .unwrap();
    let (Same, Accepted) = Store.AcceptRun("s", "c1", &Request).await.unwrap();
    assert!(!Accepted);
    assert_eq!(Same.Id, Run.Id);
    let Events = Store.Events("s", 0, 256).await.unwrap();
    assert!(!Events.iter().any(|Event| Event.Type == "Model.Text"));
    assert_eq!(
        Events
            .iter()
            .filter(|Event| Event.Type == "Run.State"
                && Event.RunId.as_ref() == Some(&Run.Id)
                && Event.Payload["State"] == "Completed")
            .count(),
        1
    );
    Store.Close().await;
    let Store = Store::Open(&Dir.path().join("data")).await.unwrap();
    Store.Recover().await.unwrap();
    assert_eq!(
        Store.Journal("s", &Run.Id).Messages().await.unwrap(),
        Projected
    );
    Store
        .SetSessionState("s", SessionState::Active)
        .await
        .unwrap();
    let Request = serde_json::from_value(json!({"Input":"more detail ".repeat(100)})).unwrap();
    let (Next, _) = Store.AcceptRun("s", "Next", &Request).await.unwrap();
    Store
        .Journal("s", &Next.Id)
        .AppendMessage(&TextMessage("Assistant", "new answer"))
        .await
        .unwrap();
    Store
        .Journal("s", &Next.Id)
        .Transition(RunState::Completed, None)
        .await
        .unwrap();
    let Audit = Store.Snapshot("s").await.unwrap()["Messages"].clone();
    let (_, Result) = Compact(&Store, Snapshot, "c2", "Ok", None).await;
    Result.unwrap();
    let Twice = Store.Snapshot("s").await.unwrap();
    assert_eq!(Twice["Compaction"]["ParentId"], Full["Compaction"]["Id"]);
    assert_eq!(Twice["Messages"], Audit);
    Store.Backup(&Dir.path().join("backup")).await.unwrap();
    Store::Restore(&Dir.path().join("backup"), &Dir.path().join("restored"))
        .await
        .unwrap();
    let Restored = Store::Open(&Dir.path().join("restored")).await.unwrap();
    assert_eq!(Restored.Snapshot("s").await.unwrap(), Twice);
    assert_eq!(
        Restored.Journal("s", &Run.Id).Messages().await.unwrap(),
        Store.Journal("s", &Run.Id).Messages().await.unwrap()
    );
}
#[tokio::test]
async fn FailuresAndDurableCancelDoNotPublishAProjection() {
    for Mode in [
        "Cancel",
        "interrupt",
        "Empty",
        "larger",
        "Tool",
        "budget",
        "source-limit",
        "stale",
    ] {
        let Dir = tempfile::tempdir().unwrap();
        let Store = Store::Open(Dir.path()).await.unwrap();
        let Snapshot = Seed(&Store).await;
        let Original = Store.Snapshot("s").await.unwrap()["Messages"].clone();
        let (Run, Result) = Compact(&Store, Snapshot.clone(), "c", Mode, None).await;
        assert!(Result.is_err(), "{Mode}");
        let View = Store.Snapshot("s").await.unwrap();
        assert!(View.get("Compaction").is_none(), "{Mode}");
        if Mode != "stale" {
            assert_eq!(View["Messages"], Original, "{Mode}");
        }
        assert_eq!(
            Run.State,
            match Mode {
                "Cancel" => RunState::Cancelled,
                "interrupt" => RunState::Interrupted,
                _ => RunState::Failed,
            }
        );
        if Mode == "interrupt" {
            let Wrong: RunRequest =
                serde_json::from_value(json!({"Input":"hello","AttemptOf":Run.Id})).unwrap();
            assert_eq!(
                Store
                    .AcceptRun("s", "wrong", &Wrong)
                    .await
                    .unwrap_err()
                    .Code,
                "Workflow.AttemptSelector"
            );
            let (_, Retry) = Compact(&Store, Snapshot, "Retry", "Ok", Some(Run.Id)).await;
            Retry.unwrap();
        }
    }
}
#[tokio::test]
async fn AcceptedCrashRecoversWithoutControlMessageOrPartialCheckpoint() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Snapshot = Seed(&Store).await;
    let Original = Store.Snapshot("s").await.unwrap()["Messages"].clone();
    let Request = serde_json::from_value(
        json!({"Input":"/compact","Compaction":{"Instructions":"Keep paths"}}),
    )
    .unwrap();
    let (Run, _) = Store.AcceptRun("s", "crash", &Request).await.unwrap();
    Store.Close().await;
    let Store = Store::Open(Dir.path()).await.unwrap();
    Store.Recover().await.unwrap();
    assert_eq!(
        Store.Run(&Run.Id).await.unwrap().State,
        RunState::Interrupted
    );
    let Full = Store.Snapshot("s").await.unwrap();
    assert_eq!(Full["Messages"], Original);
    assert!(Full.get("Compaction").is_none());
    let (_, Result) = Compact(&Store, Snapshot, "Retry", "Ok", Some(Run.Id)).await;
    Result.unwrap();
}

#[tokio::test]
async fn MemoryIsFrozenForCompactionMeasurementButExcludedFromSummarySampling() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Snapshot = SeedWithMemory(&Store, true).await;
    let (Run, Result) = Compact(&Store, Snapshot, "memory-compact", "Ok", None).await;
    Result.unwrap();
    let Frozen = Store.RunSnapshot(&Run.Id).await.unwrap();
    assert!(Frozen.MemoryContext.is_some());
    assert!(Frozen.Prompts.contains_key("Memory"));
    assert!(
        Store
            .Snapshot("s")
            .await
            .unwrap()
            .get("MemoryContext")
            .is_some()
    );
}
#[tokio::test]
async fn TheTaskMemoFollowsTheSummaryWithOpenTasksOnly() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(&Dir.path().join("data")).await.unwrap();
    let Snapshot = Seed(&Store).await;
    let Request: RunRequest = serde_json::from_value(json!({"Input":"note the tasks"})).unwrap();
    let (Run, _) = Store.AcceptRun("s", "memo", &Request).await.unwrap();
    let Input: TaskMemoInput = serde_json::from_value(json!({
        "Operation":"Update",
        "Summary":"Ship the release",
        "Tasks":[{"Id":"t1","Title":"Build","State":"Done"},{"Id":"t2","Title":"Deploy","State":"Pending"}]
    }))
    .unwrap();
    Store
        .UpdateTaskMemo("s", &Run.Id, "Call", &Input)
        .await
        .unwrap();
    let Journal = Store.Journal("s", &Run.Id);
    Journal
        .AppendMessage(&TextMessage("Assistant", "noted"))
        .await
        .unwrap();
    Journal.Transition(RunState::Completed, None).await.unwrap();
    let (Compacted, Result) = Compact(&Store, Snapshot, "c1", "Ok", None).await;
    Result.unwrap();
    let Projected = Store.Journal("s", &Compacted.Id).Messages().await.unwrap();
    let Checkpoint = Store.Snapshot("s").await.unwrap()["Compaction"]["Id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(Projected[1].Id, format!("compaction:{Checkpoint}:taskMemo"));
    let Text = Projected[1].Blocks[0].Text.as_deref().unwrap();
    let Memo: serde_json::Value = serde_json::from_str(Text).unwrap();
    assert_eq!(Memo["TaskMemo"]["Summary"], "Ship the release");
    assert_eq!(
        Memo["TaskMemo"]["Tasks"],
        json!([{"Id":"t2","Title":"Deploy","State":"Pending"}])
    );
    assert_eq!(Memo["TaskMemo"]["Finished"], 1);
}
