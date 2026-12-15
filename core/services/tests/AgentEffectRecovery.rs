use ArmillaryProtocol::*;
use ArmillaryServerPorts::{
    AgentJournal, ApprovalJournal, Control, EventSink, LanguageModel, ModelOutput, Runtime,
    SessionContext, TextMessage, ToolHost, ToolJournal, ToolSpec,
};
use ArmillaryStore::Store;
use ArmillaryTools::{Tools, Workers, Workspace};
use serde_json::json;
use std::{collections::BTreeMap, path::Path, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;
struct FinalModel;
#[async_trait::async_trait]
impl LanguageModel for FinalModel {
    async fn Generate(
        &self,
        _: &SessionContext,
        Messages: &[Message],
        _: &[ToolSpec],
        _: u64,
        _: &dyn EventSink,
    ) -> ArmillaryServerPorts::Result<ModelOutput> {
        assert_eq!(
            Messages
                .iter()
                .filter(|Message| Message.Role == "Tool")
                .count(),
            1
        );
        Ok(ModelOutput {
            Message: TextMessage("Assistant", "Recovered from the confirmed effect receipt"),
            OutputTokens: 3,
        })
    }
}
struct NoDispatch {
    Definitions: Vec<ToolSpec>,
}
#[async_trait::async_trait]
impl ToolHost for NoDispatch {
    fn Describe(&self) -> Vec<ToolSpec> {
        self.Definitions.clone()
    }
    fn Validate(&self, Call: &ToolCall) -> ArmillaryServerPorts::Result<ToolSpec> {
        Ok(self
            .Definitions
            .iter()
            .find(|Definition| Definition.Name == Call.Name)
            .unwrap()
            .clone())
    }
    async fn Prepare(
        &self,
        _: &SessionContext,
        _: &ToolCall,
    ) -> ArmillaryServerPorts::Result<Option<ToolPreview>> {
        panic!("Confirmed tool must bypass preparation")
    }
    async fn Invoke(
        &self,
        _: &SessionContext,
        _: &ToolCall,
        _: &dyn EventSink,
    ) -> ArmillaryServerPorts::Result<ToolResult> {
        panic!("Effect must never be executed twice")
    }
}
fn RoleArchive() -> MemoryArchiveDefinition {
    serde_json::from_value(json!({"Id":"role","Revision":1,"Identity":{"Authority":"Fixture","SpaceId":"researcher"},"Scope":{"Kind":"AgentRole","Key":"researcher"},"WorkspaceIds":["w"],"MaxSourceBytes":65536,"MaxTotalBytes":1048576,"MaxVersions":100})).unwrap()
}
async fn Child(Path: &Path, Phase: &str) {
    let Workspace = Workspace::Open(Path).unwrap();
    let Fingerprint = Workspace.Fingerprint().unwrap();
    let Tools = Tools::New(
        BTreeMap::from([("w".into(), Workspace)]),
        Workers::default(),
        "Read text".into(),
    )
    .unwrap()
    .WithFileTools(BTreeMap::from([(
        "Write".into(),
        "Write a versioned file".into(),
    )]))
    .unwrap();
    let Store = Store::Open(&Path.join("data")).await.unwrap();
    let mut Snapshot: SessionSnapshot =
        serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
    Snapshot.WorkspaceFingerprint = Some(Fingerprint);
    Snapshot.ToolDefinitions = Tools.Describe();
    Snapshot.Recipe.Permissions.AllowedTools = vec!["Read".into(), "Write".into()];
    Snapshot.Recipe.Permissions.RequireApproval = vec!["Write".into()];
    Snapshot
        .AgentDefinitions
        .as_mut()
        .unwrap()
        .get_mut("research")
        .unwrap()
        .Definition
        .Tools = vec!["Write".into()];
    let Role = Snapshot
        .AgentDefinitions
        .as_mut()
        .unwrap()
        .get_mut("research")
        .unwrap();
    Role.Definition.SourceMemory=Some(serde_json::from_value(json!({"Bindings":{"role":{"Archive":{"Id":"role","Revision":1},"Policy":{"Revision":1,"MaxRecordBytes":65536}}}})).unwrap());
    Role.MemoryArchives = Some(BTreeMap::from([("role".into(), RoleArchive())]));
    Store
        .CreateSession(
            "s",
            "w",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let Request=serde_json::from_value(json!({"Agent":"research","Input":"write proof","Origin":{"Kind":"Host"},"Budget":{"MaxTurns":8,"MaxOutputTokens":4096,"MaxTokensPerTurn":512,"TimeoutSeconds":300},"ContextMode":"Empty","Mode":"Background"})).unwrap();
    let Acceptance = Store.AcceptAgent("s", "start", &Request).await.unwrap();
    Store
        .ClaimAgentExecution("s", &Acceptance.AgentId, &Acceptance.ExecutionId)
        .await
        .unwrap();
    std::fs::write(
        Path.join("acceptance.json"),
        ArmillaryServerPorts::StableJson::ToVec(&Acceptance).unwrap(),
    )
    .unwrap();
    let Control = Arc::new(Control::default());
    let Snapshot = Store
        .AgentExecutionSnapshot("s", &Acceptance.AgentId, &Acceptance.ExecutionId)
        .await
        .unwrap();
    let Context = SessionContext {
        WorktreeId: None,
        ModelTools: Default::default(),
        GatewaySelection: None,
        ModelControls: None,
        SessionId: "s".into(),
        RunId: Acceptance.ExecutionId.clone(),
        WorkspaceId: "w".into(),
        Snapshot,
        Control: Control.clone(),
    };
    let Journal = Store
        .AgentJournal(
            "s",
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            Control.Cancel.clone(),
        )
        .await
        .unwrap();
    let Call = ToolCall {
        Id: "write".into(),
        Name: "Write".into(),
        Arguments: json!({"Path":"proof.txt","ExpectedVersion":"Missing","Content":"one durable filesystem effect 星"}),
    };
    let mut Message = TextMessage("Assistant", "");
    Message.Blocks[0] = ContentBlock {
        Kind: "ToolCall".into(),
        Text: None,
        ToolCall: Some(Call.clone()),
        ToolResult: None,
        Artifact: None,
        NativeTool: None,
    };
    let Sample = Journal.ReserveModel(64).await.unwrap();
    Journal
        .CommitModel(
            &Sample,
            &ModelOutput {
                Message,
                OutputTokens: 8,
            },
        )
        .await
        .unwrap();
    let Preview = Tools.Prepare(&Context, &Call).await.unwrap().unwrap();
    let Spec = Tools.ValidateFor(&Context, &Call).unwrap();
    let ApprovalTask = {
        let Journal = Journal.clone();
        let Call = Call.clone();
        let Preview = Preview.clone();
        tokio::spawn(async move {
            Journal
                .Approval(
                    &Call,
                    Some(&Preview),
                    &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Call.Name),
                    None,
                    &CancellationToken::new(),
                )
                .await
        })
    };
    let Approval = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(Approval) = Store
                .AgentActivities("s", &Acceptance.AgentId, &Acceptance.ExecutionId, 0)
                .await
                .unwrap()
                .Items
                .into_iter()
                .find_map(|Value| Value.Approval)
            {
                break Approval;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    Store
        .DecideAgentApproval(
            "s",
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            &Approval.Id,
            &ApprovalDecision {
                Decision: "Approve".into(),
                PreviewDigest: Some(Preview.Digest().into()),
                Remember: None,
                Answers: None,
            },
            None,
        )
        .await
        .unwrap();
    assert!(ApprovalTask.await.unwrap().unwrap());
    Journal
        .BeginPreparedCall(
            &Call,
            &Spec.SideEffect,
            Some(&Preview),
            &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Call.Name),
        )
        .await
        .unwrap();
    if Phase == "intent" {
        std::process::exit(73);
    }
    let Result = Tools
        .InvokePrepared(&Context, &Call, Some(&Preview), Journal.as_ref())
        .await
        .unwrap();
    assert!(!Result.IsError);
    assert!(Result.Receipt.is_some());
    std::fs::write(
        Path.join("result.json"),
        ArmillaryServerPorts::StableJson::ToVec(&Result).unwrap(),
    )
    .unwrap();
    if Phase == "result" {
        Journal.RecordCallResult(&Result).await.unwrap();
    }
    std::process::exit(73);
}
#[tokio::test]
async fn EffectExitChild() {
    if let Some(Path) = std::env::var_os("ARMILLARY_AGENT_EFFECT_DIR") {
        Child(
            Path::new(&Path),
            &std::env::var("ARMILLARY_AGENT_EFFECT_PHASE").unwrap(),
        )
        .await;
    }
}
#[tokio::test]
async fn ActualAgentEffectExitRequiresReconciliationOrReusesConfirmedResult() {
    for Phase in ["intent", "dispatch", "result"] {
        let Dir = tempfile::tempdir().unwrap();
        let Status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "EffectExitChild", "--nocapture"])
            .env("ARMILLARY_AGENT_EFFECT_DIR", Dir.path())
            .env("ARMILLARY_AGENT_EFFECT_PHASE", Phase)
            .status()
            .unwrap();
        assert_eq!(Status.code(), Some(73));
        let AgentAcceptance: AgentAcceptance =
            serde_json::from_slice(&std::fs::read(Dir.path().join("acceptance.json")).unwrap())
                .unwrap();
        let Store = Store::Open(&Dir.path().join("data")).await.unwrap();
        Store.Recover().await.unwrap();
        let Before = Store
            .AgentExecution("s", &AgentAcceptance.AgentId, &AgentAcceptance.ExecutionId)
            .await
            .unwrap();
        assert_eq!(Before.Usage.OwnTokens, 8);
        let Bytes = std::fs::read(Dir.path().join("proof.txt")).ok();
        assert_eq!(Bytes.is_some(), Phase != "intent");
        if Phase != "result" {
            assert_eq!(Before.State, AgentExecutionState::ReconcileRequired);
            assert_eq!(
                Store
                    .RecoverAgentExecution(
                        "s",
                        &AgentAcceptance.AgentId,
                        &AgentAcceptance.ExecutionId,
                        "cannot-bypass"
                    )
                    .await
                    .unwrap_err()
                    .Code,
                "Agent.ReconcileRequired"
            );
            let Result = if Phase == "intent" {
                ToolResult {
                    Skill: None,
                    CallId: "write".into(),
                    Name: "Write".into(),
                    Content: json!({"verified":"file absent; effect did not happen"}),
                    IsError: true,
                    Artifacts: vec![],
                    Receipt: None,
                }
            } else {
                serde_json::from_slice(&std::fs::read(Dir.path().join("result.json")).unwrap())
                    .unwrap()
            };
            let Request = AgentReconcileRequest {
                ActivityId: "write".into(),
                Result,
                Note: "Inspected the filesystem and compared the durable approved preview".into(),
            };
            let Confirmed = Store
                .ReconcileAgentActivityKeyed(
                    "s",
                    &AgentAcceptance.AgentId,
                    &AgentAcceptance.ExecutionId,
                    "investigated",
                    &Request,
                )
                .await
                .unwrap();
            assert_eq!(
                Store
                    .ReconcileAgentActivityKeyed(
                        "s",
                        &AgentAcceptance.AgentId,
                        &AgentAcceptance.ExecutionId,
                        "investigated",
                        &Request
                    )
                    .await
                    .unwrap(),
                Confirmed
            );
        } else {
            assert_eq!(Before.State, AgentExecutionState::Interrupted);
        }
        let Recovered = Store
            .RecoverAgentExecution(
                "s",
                &AgentAcceptance.AgentId,
                &AgentAcceptance.ExecutionId,
                "recover",
            )
            .await
            .unwrap();
        assert_eq!(Recovered.DeadlineAt, Before.DeadlineAt);
        Store
            .ClaimAgentExecution("s", &AgentAcceptance.AgentId, &AgentAcceptance.ExecutionId)
            .await
            .unwrap();
        let Control = Arc::new(Control::default());
        let Journal = Store
            .AgentJournal(
                "s",
                &AgentAcceptance.AgentId,
                &AgentAcceptance.ExecutionId,
                Control.Cancel.clone(),
            )
            .await
            .unwrap();
        let Context = SessionContext {
            WorktreeId: None,
            ModelTools: Default::default(),
            GatewaySelection: None,
            ModelControls: None,
            SessionId: "s".into(),
            RunId: AgentAcceptance.ExecutionId.clone(),
            WorkspaceId: "w".into(),
            Snapshot: Store
                .AgentExecutionSnapshot("s", &AgentAcceptance.AgentId, &AgentAcceptance.ExecutionId)
                .await
                .unwrap(),
            Control,
        };
        ArmillaryServerOrchestration::Execution(&Runtime {
            Model: Arc::new(FinalModel),
            Tools: Arc::new(NoDispatch {
                Definitions: Context.Snapshot.ToolDefinitions.clone(),
            }),
            Hooks: std::sync::Arc::new(ArmillaryServerPorts::Hooks::NoHooks),
        })
        .RunAgent(&Context, Journal.as_ref(), 64)
        .await
        .unwrap();
        Journal
            .FinishExecution(AgentExecutionState::Completed, None)
            .await
            .unwrap();
        assert_eq!(std::fs::read(Dir.path().join("proof.txt")).ok(), Bytes);
        let FinalView = Store
            .AgentExecution("s", &AgentAcceptance.AgentId, &AgentAcceptance.ExecutionId)
            .await
            .unwrap();
        assert_eq!(FinalView.Usage.OwnTokens, 11);
        // A private input and an ordinary Write stay in the execution transcript.
        // Neither is a memory write, even after manual reconciliation.
        let Transcript = Store
            .AgentTranscript(
                "s",
                &AgentAcceptance.AgentId,
                &AgentAcceptance.ExecutionId,
                0,
            )
            .await
            .unwrap();
        assert!(Transcript.Complete);
        let Blocks = Transcript.Items.iter().flat_map(|Message| &Message.Blocks);
        assert_eq!(
            Blocks
                .clone()
                .filter(|Block| Block.Text.as_deref() == Some("write proof"))
                .count(),
            1
        );
        let Results: Vec<_> = Blocks
            .filter_map(|Block| Block.ToolResult.as_ref())
            .collect();
        assert_eq!(Results.len(), 1);
        assert_eq!(Results[0].CallId, "write");
        assert_eq!(Results[0].IsError, Phase == "intent");
        assert!(Store.ClaimMemoryCapture(0, 1000).await.unwrap().is_none());
        let Captures = Store.MemoryCaptures(&RoleArchive(), "w").await.unwrap();
        assert!(Captures.Items.is_empty());
        let Backup = Dir.path().join("backup");
        Store.Backup(&Backup).await.unwrap();
        let Restored = Dir.path().join("restored");
        Store::Restore(&Backup, &Restored).await.unwrap();
        let Restored = Store::Open(&Restored).await.unwrap();
        assert_eq!(
            Restored
                .AgentTranscript(
                    "s",
                    &AgentAcceptance.AgentId,
                    &AgentAcceptance.ExecutionId,
                    0
                )
                .await
                .unwrap(),
            Transcript
        );
        assert_eq!(
            Restored.MemoryCaptures(&RoleArchive(), "w").await.unwrap(),
            Captures
        );
        assert_eq!(
            Restored
                .AgentExecution("s", &AgentAcceptance.AgentId, &AgentAcceptance.ExecutionId)
                .await
                .unwrap(),
            FinalView
        );
    }
}
