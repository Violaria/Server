#[path = "Support/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryCore::{
    AgentJournal, Control, EventSink, Journal, LanguageModel, ModelOutput, Runtime, SessionContext,
    ToolHost, ToolSpec, digest,
};
use ArmillaryHost::{Host, HostConfig};
use ArmillaryProtocol::*;
use ArmillaryTools::{Tools, Workers, Workspace};
use serde_json::json;
use std::{collections::BTreeMap, path::Path, sync::Arc, time::Duration};
struct NeverModel;
#[async_trait::async_trait]
impl LanguageModel for NeverModel {
    async fn generate(
        &self,
        _: &SessionContext,
        _: &[Message],
        _: &[ToolSpec],
        _: u64,
        _: &dyn EventSink,
    ) -> ArmillaryCore::Result<ModelOutput> {
        panic!("Node tool execution does not sample a model")
    }
}
async fn setup(root: &Path) -> (Arc<Host>, Arc<Tools>, SessionContext) {
    let source = include_bytes!("../../tools/tests/fixtures/mcp.py");
    std::fs::write(root.join("mcp.py"), source).unwrap();
    let program = Path::new("/usr/bin/python3").canonicalize().unwrap();
    let descriptor = json!({"name":"echo","description":"untrusted remote description","inputSchema":{"type":"object","properties":{"message":{"type":"string","x-mcp-header":"query"},"mode":{"type":"string"}},"required":["message"],"additionalProperties":false},"outputSchema":{"type":"object","required":["pid","message"],"properties":{"pid":{"type":"integer"},"message":{"type":"string"}}}});
    let config:HostConfig=serde_json::from_value(json!({"dataDir":root.join("data"),"workspaces":{"work":root},"readDescription":"Read text","jobs":{"maxConcurrent":2,"maxActivePerSession":4,"descriptions":{"StartJob":"Start configured job","GetJob":"Inspect job","CancelJob":"Cancel job"},"workflowDescription":"Execute configured workflow"},"mcpServers":[{"id":"local","protocolVersion":"2025-11-25","transport":{"kind":"stdio","program":{"path":program,"sha256":digest(&std::fs::read(&program).unwrap())},"directory":root,"arguments":["-u","mcp.py"],"files":{"mcp.py":digest(source)}},"workspaces":["work"],"timeoutSeconds":1,"maxConnections":4,"tools":[{"name":"local.echo","description":"Operator echo","descriptor":descriptor,"sideEffect":"reconcile"}]}]})).unwrap();
    let host = Host::open(config, ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    for (kind, body) in [
        (
            "instances",
            json!({"id":"local","revision":1,"driver":"vLLM","endpoint":"http://127.0.0.1:1","resourceGroup":"gpu","maxConcurrency":1,"parameters":{"contextMeter":"utf8Estimate"}}),
        ),
        (
            "bindings",
            json!({"id":"brain","revision":1,"instance":{"id":"local","revision":1},"providerModel":"fixture","contextTokens":32768,"maxOutputTokens":1024,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}}),
        ),
        (
            "recipes",
            json!({"id":"agent","revision":1,"modelRoute":{"id":"brain","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":["local.echo"],"requireApproval":["local.echo"]},"budget":{"maxTurns":4,"maxOutputTokens":4096,"timeoutSeconds":20}}),
        ),
    ] {
        if kind == "recipes" {
            crate::ModelRoutes::single(&host.store, "brain", 1).await;
        }
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, kind, 0, body)
            .await
            .unwrap();
    }
    let session = host
        .createSession(
            &ArmillaryHost::Caller::LocalOwner,
            SessionCreate {
                anonymous: None,
                approvalMode: None,
                worktree: None,
                model: None,
                controls: None,
                recipe: VersionRef {
                    id: "agent".into(),
                    revision: 1,
                }
                .into(),
                workspaceId: "work".into(),
            },
        )
        .await
        .unwrap();
    let (run, _) = host
        .store
        .acceptRun(
            &session.id,
            "once",
            &RunRequest {
                compactionWindow: None,
                input: "echo".into(),
                attemptOf: None,
                controls: None,
                workflow: None,
                compaction: None,
                skill: None,
                attachments: None,
            },
        )
        .await
        .unwrap();
    let context = SessionContext {
        worktreeId: None,
        modelTools: Default::default(),
        gatewaySelection: None,
        modelControls: None,
        sessionId: session.id.clone(),
        runId: run.id,
        workspaceId: "work".into(),
        snapshot: host.store.sessionSnapshot(&session.id).await.unwrap(),
        control: Arc::new(Control::default()),
    };
    let tools = Arc::new(
        Tools::new(
            BTreeMap::from([("work".into(), Workspace::open(root).unwrap())]),
            Workers::default(),
            "Read text".into(),
        )
        .unwrap()
        .withMcp(host.mcp.clone())
        .unwrap(),
    );
    assert_eq!(
        context
            .snapshot
            .toolDefinitions
            .iter()
            .find(|definition| definition.name == "local.echo"),
        tools
            .describe()
            .iter()
            .find(|spec| spec.name == "local.echo")
    );
    host.store
        .journal(&context.sessionId, &context.runId)
        .transition(RunState::Running, None)
        .await
        .unwrap();
    (host, tools, context)
}
fn call(mode: &str) -> ToolCall {
    ToolCall {
        id: "echo".into(),
        name: "local.echo".into(),
        arguments: json!({"message":"confirmed","mode":mode}),
    }
}
async fn decide(host: &Host, session: &str, decision: &str) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let snapshot = host
                .snapshot(&ArmillaryHost::Caller::LocalOwner, session)
                .await
                .unwrap();
            if let Some(approval) = snapshot["approvals"]
                .as_array()
                .unwrap()
                .iter()
                .find(|approval| approval["status"] == "pending")
            {
                host.decidePreparedApproval(
                    &ArmillaryHost::Caller::LocalOwner,
                    approval["id"].as_str().unwrap(),
                    decision,
                    approval
                        .pointer("/preview/digest")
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
async fn approvalConfirmedResultReuseAndSessionCloseUseSharedRuntime() {
    let root = tempfile::tempdir().unwrap();
    let (host, tools, context) = setup(root.path()).await;
    assert!(host.meta().features.contains(&"mcpTools".into()));
    let runtime = Runtime {
        model: Arc::new(NeverModel),
        tools,
        hooks: std::sync::Arc::new(ArmillaryCore::Hooks::NoHooks),
    };
    let journal = host.store.journal(&context.sessionId, &context.runId);
    let call = call("normal");
    let (first, ()) = tokio::join!(
        runtime.runNodeTool(&context, journal.as_ref(), &call),
        decide(&host, &context.sessionId, "approve")
    );
    let first = first.unwrap();
    assert!(!first.isError);
    std::fs::write(root.path().join("mcp.py"), "changed after confirmed result").unwrap();
    let again = runtime
        .runNodeTool(&context, journal.as_ref(), &call)
        .await
        .unwrap();
    assert_eq!(first, again);
    assert_eq!(
        std::fs::read_to_string(root.path().join("calls"))
            .unwrap()
            .lines()
            .count(),
        1
    );
    assert_eq!(host.mcpConnections().items[0].activeConnections, 1);
    host.lifecycle(
        &ArmillaryHost::Caller::LocalOwner,
        &context.sessionId,
        "close",
    )
    .await
    .unwrap();
    assert_eq!(host.mcpConnections().items[0].activeConnections, 0);
    host.stop().await;
}
#[tokio::test]
async fn approvalDenialNeverDispatchesAnMcpEffect() {
    let root = tempfile::tempdir().unwrap();
    let (host, tools, context) = setup(root.path()).await;
    let runtime = Runtime {
        model: Arc::new(NeverModel),
        tools,
        hooks: std::sync::Arc::new(ArmillaryCore::Hooks::NoHooks),
    };
    let journal = host.store.journal(&context.sessionId, &context.runId);
    let call = call("normal");
    let (result, ()) = tokio::join!(
        runtime.runNodeTool(&context, journal.as_ref(), &call),
        decide(&host, &context.sessionId, "deny")
    );
    assert!(result.unwrap().isError);
    assert!(!root.path().join("calls").exists());
    host.stop().await;
}
#[tokio::test]
async fn dispatchedMcpTimeoutRequiresReconciliationAfterRestartWithoutReplay() {
    let root = tempfile::tempdir().unwrap();
    let (host, tools, context) = setup(root.path()).await;
    let runtime = Runtime {
        model: Arc::new(NeverModel),
        tools,
        hooks: std::sync::Arc::new(ArmillaryCore::Hooks::NoHooks),
    };
    let journal = host.store.journal(&context.sessionId, &context.runId);
    let call = call("slow");
    let (result, ()) = tokio::join!(
        runtime.runNodeTool(&context, journal.as_ref(), &call),
        decide(&host, &context.sessionId, "approve")
    );
    assert_eq!(result.unwrap_err().code, "tool.effectUnknown");
    let config = host.config.clone();
    host.stop().await;
    drop(journal);
    host.store.close().await;
    drop(host);
    drop(runtime);
    let restarted = Host::open(config, ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    assert_eq!(
        restarted
            .run(&ArmillaryHost::Caller::LocalOwner, &context.runId)
            .await
            .unwrap()
            .state,
        RunState::ReconcileRequired
    );
    let events = restarted
        .events(
            &ArmillaryHost::Caller::LocalOwner,
            &context.sessionId,
            0,
            128,
        )
        .await
        .unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.r#type == "tool.intent")
            .count(),
        1
    );
    assert!(!events.iter().any(|event| event.r#type == "tool.result"));
    assert_eq!(
        std::fs::read_to_string(root.path().join("calls"))
            .unwrap()
            .lines()
            .count(),
        1
    );
    restarted.stop().await;
}
#[tokio::test]
async fn childAgentPrivateJournalApprovesAndReusesMcpResult() {
    let root = tempfile::tempdir().unwrap();
    let (host, tools, context) = setup(root.path()).await;
    // This test manually owns the private journal. Keep its execution queue
    // separate from the live Host scheduler, which otherwise races this claim
    // and correctly fences the manually held journal under CPU load.
    let store = Arc::new(
        ArmillaryStore::Store::open(&root.path().join("manual-child"))
            .await
            .unwrap(),
    );
    let mut snapshot: SessionSnapshot =
        serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
    snapshot.recipe.permissions.allowedTools = vec!["local.echo".into()];
    snapshot.recipe.permissions.requireApproval = vec!["local.echo".into()];
    snapshot.toolDefinitions = context.snapshot.toolDefinitions.clone();
    snapshot
        .agentDefinitions
        .as_mut()
        .unwrap()
        .get_mut("research")
        .unwrap()
        .definition
        .tools = vec!["local.echo".into()];
    store
        .createSession(
            "child",
            "work",
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let request=serde_json::from_value(json!({"agent":"research","input":"echo","origin":{"kind":"host"},"budget":{"maxTurns":8,"maxOutputTokens":4096,"maxTokensPerTurn":512,"timeoutSeconds":300},"contextMode":"empty","mode":"background"})).unwrap();
    let accepted = store.acceptAgent("child", "start", &request).await.unwrap();
    store
        .claimAgentExecution("child", &accepted.agentId, &accepted.executionId)
        .await
        .unwrap();
    let mut context = context;
    context.sessionId = "child".into();
    context.runId = accepted.executionId.clone();
    context.snapshot = store
        .agentExecutionSnapshot("child", &accepted.agentId, &accepted.executionId)
        .await
        .unwrap();
    let journal = store
        .agentJournal(
            "child",
            &accepted.agentId,
            &accepted.executionId,
            context.control.cancel.clone(),
        )
        .await
        .unwrap();
    let runtime = Runtime {
        model: Arc::new(NeverModel),
        tools,
        hooks: std::sync::Arc::new(ArmillaryCore::Hooks::NoHooks),
    };
    let call = call("normal");
    let mut message = ArmillaryCore::textMessage("assistant", "");
    message.blocks[0] = ContentBlock {
        kind: "toolCall".into(),
        text: None,
        toolCall: Some(call.clone()),
        toolResult: None,
        artifact: None,
        nativeTool: None,
    };
    let reservation = journal.reserveModel(64).await.unwrap();
    journal
        .commitModel(
            &reservation,
            &ModelOutput {
                message,
                outputTokens: 8,
            },
        )
        .await
        .unwrap();
    let decision = async {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let page = store
                    .agentActivities("child", &accepted.agentId, &accepted.executionId, 0)
                    .await
                    .unwrap();
                if let Some(approval) = page.items.into_iter().find_map(|item| item.approval) {
                    store
                        .decideAgentApproval(
                            "child",
                            &accepted.agentId,
                            &accepted.executionId,
                            &approval.id,
                            &ApprovalDecision {
                                decision: "approve".into(),
                                previewDigest: approval
                                    .preview
                                    .as_ref()
                                    .map(|preview| preview.Digest().to_owned()),
                                remember: None,
                                answers: None,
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
    let (result, ()) = tokio::join!(
        runtime.runNodeTool(&context, journal.as_ref(), &call),
        decision
    );
    let result = result.unwrap();
    assert!(!result.isError);
    assert_eq!(
        runtime
            .runNodeTool(&context, journal.as_ref(), &call)
            .await
            .unwrap(),
        result
    );
    assert_eq!(
        std::fs::read_to_string(root.path().join("calls"))
            .unwrap()
            .lines()
            .count(),
        1
    );
    host.stop().await;
}
#[tokio::test]
async fn escapementEffectNodeUsesMcpAndItsOwnApprovalJournal() {
    let root = tempfile::tempdir().unwrap();
    let (host, _tools, context) = setup(root.path()).await;
    host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "workflows",0,json!({"id":"mcp-flow","revision":1,"inputSchema":{"type":"object"},"outputSchema":{},"nodes":[{"id":"echo","kind":"toolWithEffects","config":{"tool":"local.echo"},"input":{"message":"workflow","mode":"normal"},"dependsOn":[],"timeoutSeconds":20,"maxAttempts":1}],"output":{"$step":"echo","pointer":""},"maxConcurrent":1,"timeoutSeconds":30})).await.unwrap();
    let mut recipe = host.config("recipes", "agent", 1).await.unwrap();
    recipe["revision"] = json!(2);
    recipe["workflowBindings"] = json!({"flow":{"id":"mcp-flow","revision":1}});
    recipe["permissions"]["allowedTools"] =
        json!(["local.echo", "StartJob", "GetJob", "CancelJob"]);
    recipe["permissions"]["requireApproval"] = json!(["local.echo", "StartJob"]);
    host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "recipes", 1, recipe)
        .await
        .unwrap();
    let session = host
        .createSession(
            &ArmillaryHost::Caller::LocalOwner,
            SessionCreate {
                anonymous: None,
                approvalMode: None,
                worktree: None,
                model: None,
                controls: None,
                recipe: VersionRef {
                    id: "agent".into(),
                    revision: 2,
                }
                .into(),
                workspaceId: "work".into(),
            },
        )
        .await
        .unwrap();
    let _run = host
        .startRun(
            &ArmillaryHost::Caller::LocalOwner,
            &session.id,
            "workflow",
            RunRequest {
                compactionWindow: None,
                input: "workflow".into(),
                attemptOf: None,
                controls: None,
                compaction: None,
                skill: None,
                workflow: Some(WorkflowRunInput {
                    confirmationDigest: None,
                    candidate: None,
                    workflow: "flow".into(),
                    input: json!({}),
                }),
                attachments: None,
            },
        )
        .await
        .unwrap();
    let job = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let snapshot = host
                .snapshot(&ArmillaryHost::Caller::LocalOwner, &session.id)
                .await
                .unwrap();
            for approval in snapshot["approvals"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|approval| approval["status"] == "pending")
            {
                host.decidePreparedApproval(
                    &ArmillaryHost::Caller::LocalOwner,
                    approval["id"].as_str().unwrap(),
                    "approve",
                    approval
                        .pointer("/preview/digest")
                        .and_then(serde_json::Value::as_str),
                )
                .await
                .unwrap();
            }
            let jobs = host
                .jobs(&ArmillaryHost::Caller::LocalOwner, &session.id, None)
                .await
                .unwrap();
            if let Some(job) = jobs.items.first() {
                if job.state == JobState::Completed {
                    break job.clone();
                }
                assert_ne!(job.state, JobState::Failed);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let activities = host
        .workflowActivities(
            &ArmillaryHost::Caller::LocalOwner,
            &session.id,
            &job.id,
            "echo",
            0,
        )
        .await
        .unwrap();
    assert_eq!(
        activities.items[0].approval.as_ref().unwrap().status,
        "approved"
    );
    assert!(activities.items[0].result.is_some());
    assert_eq!(
        std::fs::read_to_string(root.path().join("calls"))
            .unwrap()
            .lines()
            .count(),
        1
    );
    assert_eq!(
        host.store
            .journal(&context.sessionId, &context.runId)
            .messages()
            .await
            .unwrap()
            .iter()
            .filter(|message| message.role == "tool")
            .count(),
        0
    );
    host.stop().await;
}
#[tokio::test]
async fn changedArgumentsCannotReuseAnApprovedMcpPreview() {
    let root = tempfile::tempdir().unwrap();
    let (host, tools, context) = setup(root.path()).await;
    let mut call = call("normal");
    let preview = tools.prepare(&context, &call).await.unwrap().unwrap();
    ArmillaryCore::validatePreview(&preview).unwrap();
    call.arguments["message"] = json!("substituted after approval");
    let journal = host.store.journal(&context.sessionId, &context.runId);
    let result = tools
        .invokePrepared(&context, &call, Some(&preview), journal.as_ref())
        .await
        .unwrap();
    assert!(result.isError);
    assert!(result.receipt.is_none());
    assert_eq!(result.content["error"]["code"], "tool.invalidPreview");
    assert!(!root.path().join("calls").exists());
    host.stop().await;
}

#[tokio::test]
async fn inventoryShowsOnlyTheCurrentExecutionSnapshot() {
    let root = tempfile::tempdir().unwrap();
    let (host, tools, context) = setup(root.path()).await;
    let call = ToolCall {
        id: "tools".into(),
        name: "ListTools".into(),
        arguments: json!({}),
    };
    let result = tools
        .invoke(
            &context,
            &call,
            host.store
                .journal(&context.sessionId, &context.runId)
                .as_ref(),
        )
        .await
        .unwrap();
    assert_eq!(
        result.content,
        json!({"tools":[{"name":"local.echo","description":"Operator echo"}]})
    );
    assert!(tools.describe().iter().any(|spec| spec.name == "Read"));
    assert!(
        tools
            .validate(&ToolCall {
                arguments: json!({"scope":"host"}),
                ..call
            })
            .is_err()
    );
    host.stop().await;
}
