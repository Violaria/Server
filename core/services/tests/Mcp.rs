#[path = "../../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryProtocol::*;
use ArmillaryServerCore::{Host, HostConfig};
use ArmillaryServerPorts::{
    AgentJournal, Control, Digest, EventSink, LanguageModel, ModelOutput, RunJournal, Runtime,
    SessionContext, ToolHost, ToolSpec, TranscriptJournal,
};
use ArmillaryTools::{Tools, Workers, Workspace};
use serde_json::json;
use std::{collections::BTreeMap, path::Path, sync::Arc, time::Duration};
struct NeverModel;
#[async_trait::async_trait]
impl LanguageModel for NeverModel {
    async fn Generate(
        &self,
        _: &SessionContext,
        _: &[Message],
        _: &[ToolSpec],
        _: u64,
        _: &dyn EventSink,
    ) -> ArmillaryServerPorts::Result<ModelOutput> {
        panic!("Node tool execution does not sample a model")
    }
}
async fn Setup(Root: &Path) -> (Arc<Host>, Arc<Tools>, SessionContext) {
    let Source = include_bytes!("../../tools/tests/fixtures/mcp.py");
    std::fs::write(Root.join("mcp.py"), Source).unwrap();
    let Program = Path::new("/usr/bin/python3").canonicalize().unwrap();
    let Descriptor = json!({"name":"echo","description":"untrusted remote description","inputSchema":{"type":"object","properties":{"message":{"type":"string","x-mcp-header":"query"},"mode":{"type":"string"}},"required":["message"],"additionalProperties":false},"outputSchema":{"type":"object","required":["pid","message"],"properties":{"pid":{"type":"integer"},"message":{"type":"string"}}}});
    let Config:HostConfig=serde_json::from_value(json!({"DataDir":Root.join("data"),"Workspaces":{"work":Root},"ReadDescription":"Read text","Jobs":{"MaxConcurrent":2,"MaxActivePerSession":4,"Descriptions":{"StartJob":"Start configured job","GetJob":"Inspect job","CancelJob":"Cancel job"},"WorkflowDescription":"Execute configured workflow"},"McpServers":[{"Id":"local","ProtocolVersion":"2025-11-25","Transport":{"Kind":"Stdio","Program":{"Path":Program,"Sha256":Digest(&std::fs::read(&Program).unwrap())},"Directory":Root,"Arguments":["-u","mcp.py"],"Files":{"mcp.py":Digest(Source)}},"Workspaces":["work"],"TimeoutSeconds":1,"MaxConnections":4,"Tools":[{"Name":"Local.Echo","Description":"Operator echo","Descriptor":Descriptor,"SideEffect":"Reconcile"}]}]})).unwrap();
    let Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    for (Kind, Body) in [
        (
            "Instances",
            json!({"Id":"local","Revision":1,"Driver":"vLLM","Endpoint":"http://127.0.0.1:1","ResourceGroup":"gpu","MaxConcurrency":1,"Parameters":{"ContextMeter":"Utf8Estimate"}}),
        ),
        (
            "Bindings",
            json!({"Id":"brain","Revision":1,"Instance":{"Id":"local"},"ProviderModel":"Fixture","ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}}),
        ),
        (
            "Recipes",
            json!({"Id":"Agent","Revision":1,"ModelRoute":{"Id":"brain"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["Local.Echo"],"RequireApproval":["Local.Echo"]},"Budget":{"MaxTurns":4,"MaxOutputTokens":4096,"TimeoutSeconds":20}}),
        ),
    ] {
        if Kind == "Recipes" {
            crate::ModelRoutes::Single(&Host.Store, "brain", 1).await;
        }
        Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, Kind, 0, Body)
            .await
            .unwrap();
    }
    let Session = Host
        .CreateSession(
            &ArmillaryServerCore::Caller::LocalOwner,
            SessionCreate {
                Anonymous: None,
                ApprovalMode: None,
                Worktree: None,
                Model: None,
                Controls: None,
                Recipe: VersionRef {
                    Id: "Agent".into(),
                    Revision: 1,
                }
                .into(),
                WorkspaceId: "work".into(),
            },
        )
        .await
        .unwrap();
    let (Run, _) = Host
        .Store
        .AcceptRun(
            &Session.Id,
            "Once",
            &RunRequest {
                TimeZone: None,
                CompactionWindow: None,
                Input: "echo".into(),
                AttemptOf: None,
                Driven: None,
                Controls: None,
                Workflow: None,
                Compaction: None,
                Skill: None,
                Attachments: None,
            },
        )
        .await
        .unwrap();
    let Context = SessionContext {
        WorktreeId: None,
        ModelTools: Default::default(),
        GatewaySelection: None,
        ModelControls: None,
        SessionId: Session.Id.clone(),
        RunId: Run.Id,
        WorkspaceId: "work".into(),
        Snapshot: Host.Store.SessionSnapshot(&Session.Id).await.unwrap(),
        Control: Arc::new(Control::default()),
    };
    let Tools = Arc::new(
        Tools::New(
            BTreeMap::from([("work".into(), Workspace::Open(Root).unwrap())]),
            Workers::default(),
            "Read text".into(),
        )
        .unwrap()
        .WithMcp(Host.Tooling.Mcp.clone())
        .unwrap(),
    );
    assert_eq!(
        Context
            .Snapshot
            .ToolDefinitions
            .iter()
            .find(|Definition| Definition.Name == "Local.Echo"),
        Tools
            .Describe()
            .iter()
            .find(|Spec| Spec.Name == "Local.Echo")
    );
    Host.Store
        .Journal(&Context.SessionId, &Context.RunId)
        .Transition(RunState::Running, None)
        .await
        .unwrap();
    (Host, Tools, Context)
}
fn Call(Mode: &str) -> ToolCall {
    ToolCall {
        Id: "echo".into(),
        Name: "Local.Echo".into(),
        Arguments: json!({"message":"Confirmed","mode":Mode}),
    }
}
async fn Decide(Host: &Host, Session: &str, Decision: &str) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let Snapshot = Host
                .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, Session)
                .await
                .unwrap();
            if let Some(Approval) = Snapshot["Approvals"]
                .as_array()
                .unwrap()
                .iter()
                .find(|Approval| Approval["Status"] == "Pending")
            {
                Host.DecidePreparedApproval(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    Approval["Id"].as_str().unwrap(),
                    Decision,
                    Approval
                        .pointer("/Preview/Digest")
                        .and_then(serde_json::Value::as_str),
                )
                .await
                .unwrap();
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn ApprovalConfirmedResultReuseAndSessionCloseUseSharedRuntime() {
    let Root = tempfile::tempdir().unwrap();
    let (Host, Tools, Context) = Setup(Root.path()).await;
    assert!(Host.Meta().Features.contains(&"McpTools".into()));
    let Runtime = Runtime {
        Model: Arc::new(NeverModel),
        Tools,
        Hooks: std::sync::Arc::new(ArmillaryServerPorts::Hooks::NoHooks),
    };
    let Journal = Host.Store.Journal(&Context.SessionId, &Context.RunId);
    let Call = Call("normal");
    let (First, ()) = tokio::join!(
        Runtime.RunNodeTool(&Context, Journal.as_ref(), &Call),
        Decide(&Host, &Context.SessionId, "Approve")
    );
    let First = First.unwrap();
    assert!(!First.IsError);
    std::fs::write(Root.path().join("mcp.py"), "changed after confirmed result").unwrap();
    let Again = Runtime
        .RunNodeTool(&Context, Journal.as_ref(), &Call)
        .await
        .unwrap();
    assert_eq!(First, Again);
    assert_eq!(
        std::fs::read_to_string(Root.path().join("calls"))
            .unwrap()
            .lines()
            .count(),
        1
    );
    assert_eq!(Host.Tooling.McpConnections().Items[0].ActiveConnections, 1);
    Host.Lifecycle(
        &ArmillaryServerCore::Caller::LocalOwner,
        &Context.SessionId,
        "close",
    )
    .await
    .unwrap();
    assert_eq!(Host.McpConnections().Items[0].ActiveConnections, 0);
    Host.Stop().await;
}
#[tokio::test]
async fn ApprovalDenialNeverDispatchesAnMcpEffect() {
    let Root = tempfile::tempdir().unwrap();
    let (Host, Tools, Context) = Setup(Root.path()).await;
    let Runtime = Runtime {
        Model: Arc::new(NeverModel),
        Tools,
        Hooks: std::sync::Arc::new(ArmillaryServerPorts::Hooks::NoHooks),
    };
    let Journal = Host.Store.Journal(&Context.SessionId, &Context.RunId);
    let Call = Call("normal");
    let (Result, ()) = tokio::join!(
        Runtime.RunNodeTool(&Context, Journal.as_ref(), &Call),
        Decide(&Host, &Context.SessionId, "Deny")
    );
    assert!(Result.unwrap().IsError);
    assert!(!Root.path().join("calls").exists());
    Host.Stop().await;
}
#[tokio::test]
async fn DispatchedMcpTimeoutRequiresReconciliationAfterRestartWithoutReplay() {
    let Root = tempfile::tempdir().unwrap();
    let (Host, Tools, Context) = Setup(Root.path()).await;
    let Runtime = Runtime {
        Model: Arc::new(NeverModel),
        Tools,
        Hooks: std::sync::Arc::new(ArmillaryServerPorts::Hooks::NoHooks),
    };
    let Journal = Host.Store.Journal(&Context.SessionId, &Context.RunId);
    let Call = Call("slow");
    let (Result, ()) = tokio::join!(
        Runtime.RunNodeTool(&Context, Journal.as_ref(), &Call),
        Decide(&Host, &Context.SessionId, "Approve")
    );
    assert_eq!(Result.unwrap_err().Code, "Tool.EffectUnknown");
    let Config = Host.Config.clone();
    Host.Stop().await;
    drop(Journal);
    Host.Store.Close().await;
    drop(Host);
    drop(Runtime);
    let Restarted = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    assert_eq!(
        Restarted
            .Run(&ArmillaryServerCore::Caller::LocalOwner, &Context.RunId)
            .await
            .unwrap()
            .State,
        RunState::ReconcileRequired
    );
    let Events = Restarted
        .Events(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Context.SessionId,
            0,
            128,
        )
        .await
        .unwrap();
    assert_eq!(
        Events
            .iter()
            .filter(|Event| Event.Type == "Tool.Intent")
            .count(),
        1
    );
    assert!(!Events.iter().any(|Event| Event.Type == "Tool.Result"));
    assert_eq!(
        std::fs::read_to_string(Root.path().join("calls"))
            .unwrap()
            .lines()
            .count(),
        1
    );
    Restarted.Stop().await;
}
#[tokio::test]
async fn ChildAgentPrivateJournalApprovesAndReusesMcpResult() {
    let Root = tempfile::tempdir().unwrap();
    let (Host, Tools, Context) = Setup(Root.path()).await;
    // This test manually owns the private journal. Keep its execution queue
    // separate from the live Host scheduler, which otherwise races this claim
    // and correctly fences the manually held journal under CPU load.
    let Store = Arc::new(
        ArmillaryStore::Store::Open(&Root.path().join("manual-child"))
            .await
            .unwrap(),
    );
    let mut Snapshot: SessionSnapshot =
        serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
    Snapshot.Recipe.Permissions.AllowedTools = vec!["Local.Echo".into()];
    Snapshot.Recipe.Permissions.RequireApproval = vec!["Local.Echo".into()];
    Snapshot.ToolDefinitions = Context.Snapshot.ToolDefinitions.clone();
    Snapshot
        .AgentDefinitions
        .as_mut()
        .unwrap()
        .get_mut("research")
        .unwrap()
        .Definition
        .Tools = vec!["Local.Echo".into()];
    Store
        .CreateSession(
            "Child",
            "work",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let Request=serde_json::from_value(json!({"Agent":"research","Input":"echo","Origin":{"Kind":"Host"},"Budget":{"MaxTurns":8,"MaxOutputTokens":4096,"MaxTokensPerTurn":512,"TimeoutSeconds":300},"ContextMode":"Empty","Mode":"Background"})).unwrap();
    let Accepted = Store.AcceptAgent("Child", "start", &Request).await.unwrap();
    Store
        .ClaimAgentExecution("Child", &Accepted.AgentId, &Accepted.ExecutionId)
        .await
        .unwrap();
    let mut Context = Context;
    Context.SessionId = "Child".into();
    Context.RunId = Accepted.ExecutionId.clone();
    Context.Snapshot = Store
        .AgentExecutionSnapshot("Child", &Accepted.AgentId, &Accepted.ExecutionId)
        .await
        .unwrap();
    let Journal = Store
        .AgentJournal(
            "Child",
            &Accepted.AgentId,
            &Accepted.ExecutionId,
            Context.Control.Cancel.clone(),
        )
        .await
        .unwrap();
    let Runtime = Runtime {
        Model: Arc::new(NeverModel),
        Tools,
        Hooks: std::sync::Arc::new(ArmillaryServerPorts::Hooks::NoHooks),
    };
    let Call = Call("normal");
    let mut Message = ArmillaryServerPorts::TextMessage("Assistant", "");
    Message.Blocks[0] = ContentBlock {
        Kind: "ToolCall".into(),
        Text: None,
        ToolCall: Some(Call.clone()),
        ToolResult: None,
        Artifact: None,
        NativeTool: None,
    };
    let Reservation = Journal.ReserveModel(64).await.unwrap();
    Journal
        .CommitModel(
            &Reservation,
            &ModelOutput {
                Message,
                OutputTokens: 8,
            },
        )
        .await
        .unwrap();
    let Decision = async {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let Page = Store
                    .AgentActivities("Child", &Accepted.AgentId, &Accepted.ExecutionId, 0)
                    .await
                    .unwrap();
                if let Some(Approval) = Page.Items.into_iter().find_map(|Item| Item.Approval) {
                    Store
                        .DecideAgentApproval(
                            "Child",
                            &Accepted.AgentId,
                            &Accepted.ExecutionId,
                            &Approval.Id,
                            &ApprovalDecision {
                                Decision: "Approve".into(),
                                PreviewDigest: Approval
                                    .Preview
                                    .as_ref()
                                    .map(|Preview| Preview.Digest().to_owned()),
                                Remember: None,
                                Answers: None,
                            },
                            None,
                        )
                        .await
                        .unwrap();
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    };
    let (Result, ()) = tokio::join!(
        Runtime.RunNodeTool(&Context, Journal.as_ref(), &Call),
        Decision
    );
    let Result = Result.unwrap();
    assert!(!Result.IsError);
    assert_eq!(
        Runtime
            .RunNodeTool(&Context, Journal.as_ref(), &Call)
            .await
            .unwrap(),
        Result
    );
    assert_eq!(
        std::fs::read_to_string(Root.path().join("calls"))
            .unwrap()
            .lines()
            .count(),
        1
    );
    Host.Stop().await;
}
#[tokio::test]
async fn EscapementEffectNodeUsesMcpAndItsOwnApprovalJournal() {
    let Root = tempfile::tempdir().unwrap();
    let (Host, _Tools, Context) = Setup(Root.path()).await;
    Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Workflows",0,json!({"Id":"mcp-flow","Revision":1,"InputSchema":{"type":"object"},"OutputSchema":{},"Nodes":[{"Id":"echo","Kind":"ToolWithEffects","Config":{"Tool":"Local.Echo"},"Input":{"message":"Workflow","mode":"normal"},"DependsOn":[],"TimeoutSeconds":20,"MaxAttempts":1}],"Output":{"$Step":"echo","Pointer":""},"MaxConcurrent":1,"TimeoutSeconds":30})).await.unwrap();
    let mut Recipe = Host.Config("Recipes", "Agent", 1).await.unwrap();
    Recipe["Revision"] = json!(2);
    Recipe["WorkflowBindings"] = json!({"flow":{"Id":"mcp-flow"}});
    Recipe["Permissions"]["AllowedTools"] =
        json!(["Local.Echo", "StartJob", "GetJob", "CancelJob"]);
    Recipe["Permissions"]["RequireApproval"] = json!(["Local.Echo", "StartJob"]);
    Host.PublishConfig(
        &ArmillaryServerCore::Caller::LocalOwner,
        "Recipes",
        1,
        Recipe,
    )
    .await
    .unwrap();
    let Session = Host
        .CreateSession(
            &ArmillaryServerCore::Caller::LocalOwner,
            SessionCreate {
                Anonymous: None,
                ApprovalMode: None,
                Worktree: None,
                Model: None,
                Controls: None,
                Recipe: VersionRef {
                    Id: "Agent".into(),
                    Revision: 2,
                }
                .into(),
                WorkspaceId: "work".into(),
            },
        )
        .await
        .unwrap();
    let _Run = Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session.Id,
            "Workflow",
            RunRequest {
                TimeZone: None,
                CompactionWindow: None,
                Input: "Workflow".into(),
                AttemptOf: None,
                Driven: None,
                Controls: None,
                Compaction: None,
                Skill: None,
                Workflow: Some(WorkflowRunInput {
                    ConfirmationDigest: None,
                    Candidate: None,
                    Workflow: "flow".into(),
                    Input: json!({}),
                }),
                Attachments: None,
            },
        )
        .await
        .unwrap();
    let Job = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let Snapshot = Host
                .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &Session.Id)
                .await
                .unwrap();
            for Approval in Snapshot["Approvals"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|Approval| Approval["Status"] == "Pending")
            {
                Host.DecidePreparedApproval(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    Approval["Id"].as_str().unwrap(),
                    "Approve",
                    Approval
                        .pointer("/Preview/Digest")
                        .and_then(serde_json::Value::as_str),
                )
                .await
                .unwrap();
            }
            let Jobs = Host
                .Jobs(&ArmillaryServerCore::Caller::LocalOwner, &Session.Id, None)
                .await
                .unwrap();
            if let Some(Job) = Jobs.Items.first() {
                if Job.State == JobState::Completed {
                    break Job.clone();
                }
                assert_ne!(Job.State, JobState::Failed);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let Activities = Host
        .WorkflowActivities(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session.Id,
            &Job.Id,
            "echo",
            0,
        )
        .await
        .unwrap();
    assert_eq!(
        Activities.Items[0].Approval.as_ref().unwrap().Status,
        "Approved"
    );
    assert!(Activities.Items[0].Result.is_some());
    assert_eq!(
        std::fs::read_to_string(Root.path().join("calls"))
            .unwrap()
            .lines()
            .count(),
        1
    );
    assert_eq!(
        Host.Store
            .Journal(&Context.SessionId, &Context.RunId)
            .Messages()
            .await
            .unwrap()
            .iter()
            .filter(|Message| Message.Role == "Tool")
            .count(),
        0
    );
    Host.Stop().await;
}
#[tokio::test]
async fn ChangedArgumentsCannotReuseAnApprovedMcpPreview() {
    let Root = tempfile::tempdir().unwrap();
    let (Host, Tools, Context) = Setup(Root.path()).await;
    let mut Call = Call("normal");
    let Preview = Tools.Prepare(&Context, &Call).await.unwrap().unwrap();
    ArmillaryServerPorts::ValidatePreview(&Preview).unwrap();
    Call.Arguments["message"] = json!("substituted after approval");
    let Journal = Host.Store.Journal(&Context.SessionId, &Context.RunId);
    let Result = Tools
        .InvokePrepared(&Context, &Call, Some(&Preview), Journal.as_ref())
        .await
        .unwrap();
    assert!(Result.IsError);
    assert!(Result.Receipt.is_none());
    assert_eq!(Result.Content["Error"]["Code"], "Tool.InvalidPreview");
    assert!(!Root.path().join("calls").exists());
    Host.Stop().await;
}

#[tokio::test]
async fn InventoryShowsOnlyTheCurrentExecutionSnapshot() {
    let Root = tempfile::tempdir().unwrap();
    let (Host, Tools, Context) = Setup(Root.path()).await;
    let Call = ToolCall {
        Id: "Tools".into(),
        Name: "ListTools".into(),
        Arguments: json!({}),
    };
    let Result = Tools
        .Invoke(
            &Context,
            &Call,
            Host.Store
                .Journal(&Context.SessionId, &Context.RunId)
                .as_ref(),
        )
        .await
        .unwrap();
    let Offered = Result.Content["Tools"].as_array().unwrap();
    assert_eq!(Offered.len(), 2);
    assert!(Offered.contains(&json!({"Name":"Local.Echo","Description":"Operator echo"})));
    assert!(Offered.iter().any(|Tool| {
        Tool["Name"] == "GetCurrentTime"
            && Tool["Description"]
                .as_str()
                .is_some_and(|Text| !Text.is_empty())
    }));
    assert!(Tools.Describe().iter().any(|Spec| Spec.Name == "Read"));
    assert!(
        Tools
            .Validate(&ToolCall {
                Arguments: json!({"Scope":"Host"}),
                ..Call
            })
            .is_err()
    );
    Host.Stop().await;
}
