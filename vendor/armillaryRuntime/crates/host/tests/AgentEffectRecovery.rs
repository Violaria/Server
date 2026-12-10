use ArmillaryCore::{
    AgentJournal, Control, EventSink, Journal, LanguageModel, ModelOutput, Runtime, SessionContext,
    ToolHost, ToolSpec, textMessage,
};
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use ArmillaryTools::{Tools, Workers, Workspace};
use serde_json::json;
use std::{collections::BTreeMap, path::Path, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;
struct FinalModel;
#[async_trait::async_trait]
impl LanguageModel for FinalModel {
    async fn generate(
        &self,
        _: &SessionContext,
        messages: &[Message],
        _: &[ToolSpec],
        _: u64,
        _: &dyn EventSink,
    ) -> ArmillaryCore::Result<ModelOutput> {
        assert_eq!(
            messages
                .iter()
                .filter(|message| message.role == "tool")
                .count(),
            1
        );
        Ok(ModelOutput {
            message: textMessage("assistant", "Recovered from the confirmed effect receipt"),
            outputTokens: 3,
        })
    }
}
struct NoDispatch {
    definitions: Vec<ToolSpec>,
}
#[async_trait::async_trait]
impl ToolHost for NoDispatch {
    fn describe(&self) -> Vec<ToolSpec> {
        self.definitions.clone()
    }
    fn validate(&self, call: &ToolCall) -> ArmillaryCore::Result<ToolSpec> {
        Ok(self
            .definitions
            .iter()
            .find(|definition| definition.name == call.name)
            .unwrap()
            .clone())
    }
    async fn prepare(
        &self,
        _: &SessionContext,
        _: &ToolCall,
    ) -> ArmillaryCore::Result<Option<ToolPreview>> {
        panic!("Confirmed tool must bypass preparation")
    }
    async fn invoke(
        &self,
        _: &SessionContext,
        _: &ToolCall,
        _: &dyn EventSink,
    ) -> ArmillaryCore::Result<ToolResult> {
        panic!("Effect must never be executed twice")
    }
}
fn roleArchive() -> MemoryArchiveDefinition {
    serde_json::from_value(json!({"id":"role","revision":1,"identity":{"authority":"fixture","spaceId":"researcher"},"scope":{"kind":"agentRole","key":"researcher"},"workspaceIds":["w"],"maxSourceBytes":65536,"maxTotalBytes":1048576,"maxVersions":100})).unwrap()
}
async fn child(path: &Path, phase: &str) {
    let workspace = Workspace::open(path).unwrap();
    let fingerprint = workspace.fingerprint().unwrap();
    let tools = Tools::new(
        BTreeMap::from([("w".into(), workspace)]),
        Workers::default(),
        "Read text".into(),
    )
    .unwrap()
    .withFileTools(BTreeMap::from([(
        "Write".into(),
        "Write a versioned file".into(),
    )]))
    .unwrap();
    let store = Store::open(&path.join("data")).await.unwrap();
    let mut snapshot: SessionSnapshot =
        serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
    snapshot.workspaceFingerprint = Some(fingerprint);
    snapshot.toolDefinitions = tools.describe();
    snapshot.recipe.permissions.allowedTools = vec!["Read".into(), "Write".into()];
    snapshot.recipe.permissions.requireApproval = vec!["Write".into()];
    snapshot
        .agentDefinitions
        .as_mut()
        .unwrap()
        .get_mut("research")
        .unwrap()
        .definition
        .tools = vec!["Write".into()];
    let role = snapshot
        .agentDefinitions
        .as_mut()
        .unwrap()
        .get_mut("research")
        .unwrap();
    role.definition.sourceMemory=Some(serde_json::from_value(json!({"bindings":{"role":{"archive":{"id":"role","revision":1},"policy":{"revision":1,"visibleMessages":true,"assistantText":false,"toolResults":true,"maxRecordBytes":65536}}}})).unwrap());
    role.memoryArchives = Some(BTreeMap::from([("role".into(), roleArchive())]));
    store
        .createSession(
            "s",
            "w",
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let request=serde_json::from_value(json!({"agent":"research","input":"write proof","origin":{"kind":"host"},"budget":{"maxTurns":8,"maxOutputTokens":4096,"maxTokensPerTurn":512,"timeoutSeconds":300},"contextMode":"empty","mode":"background"})).unwrap();
    let acceptance = store.acceptAgent("s", "start", &request).await.unwrap();
    store
        .claimAgentExecution("s", &acceptance.agentId, &acceptance.executionId)
        .await
        .unwrap();
    std::fs::write(
        path.join("acceptance.json"),
        ArmillaryCore::StableJson::toVec(&acceptance).unwrap(),
    )
    .unwrap();
    let control = Arc::new(Control::default());
    let snapshot = store
        .agentExecutionSnapshot("s", &acceptance.agentId, &acceptance.executionId)
        .await
        .unwrap();
    let context = SessionContext {
        worktreeId: None,
        modelTools: Default::default(),
        gatewaySelection: None,
        modelControls: None,
        sessionId: "s".into(),
        runId: acceptance.executionId.clone(),
        workspaceId: "w".into(),
        snapshot,
        control: control.clone(),
    };
    let journal = store
        .agentJournal(
            "s",
            &acceptance.agentId,
            &acceptance.executionId,
            control.cancel.clone(),
        )
        .await
        .unwrap();
    let call = ToolCall {
        id: "write".into(),
        name: "Write".into(),
        arguments: json!({"path":"proof.txt","expectedVersion":"missing","content":"one durable filesystem effect 星"}),
    };
    let mut message = textMessage("assistant", "");
    message.blocks[0] = ContentBlock {
        kind: "toolCall".into(),
        text: None,
        toolCall: Some(call.clone()),
        toolResult: None,
        artifact: None,
        nativeTool: None,
    };
    let sample = journal.reserveModel(64).await.unwrap();
    journal
        .commitModel(
            &sample,
            &ModelOutput {
                message,
                outputTokens: 8,
            },
        )
        .await
        .unwrap();
    let preview = tools.prepare(&context, &call).await.unwrap().unwrap();
    let spec = tools.validateFor(&context, &call).unwrap();
    let approvalTask = {
        let journal = journal.clone();
        let call = call.clone();
        let preview = preview.clone();
        tokio::spawn(async move {
            journal
                .approval(
                    &call,
                    Some(&preview),
                    &ArmillaryCore::ToolAttributePolicy::plain(&call.name),
                    None,
                    &CancellationToken::new(),
                )
                .await
        })
    };
    let approval = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(approval) = store
                .agentActivities("s", &acceptance.agentId, &acceptance.executionId, 0)
                .await
                .unwrap()
                .items
                .into_iter()
                .find_map(|value| value.approval)
            {
                break approval;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    store
        .decideAgentApproval(
            "s",
            &acceptance.agentId,
            &acceptance.executionId,
            &approval.id,
            &ApprovalDecision {
                decision: "approve".into(),
                previewDigest: Some(preview.Digest().into()),
                remember: None,
                answers: None,
            },
            None,
        )
        .await
        .unwrap();
    assert!(approvalTask.await.unwrap().unwrap());
    journal
        .beginPreparedCall(
            &call,
            &spec.sideEffect,
            Some(&preview),
            &ArmillaryCore::ToolAttributePolicy::plain(&call.name),
        )
        .await
        .unwrap();
    if phase == "intent" {
        std::process::exit(73);
    }
    let result = tools
        .invokePrepared(&context, &call, Some(&preview), journal.as_ref())
        .await
        .unwrap();
    assert!(!result.isError);
    assert!(result.receipt.is_some());
    std::fs::write(
        path.join("result.json"),
        ArmillaryCore::StableJson::toVec(&result).unwrap(),
    )
    .unwrap();
    if phase == "result" {
        journal.recordCallResult(&result).await.unwrap();
    }
    std::process::exit(73);
}
#[tokio::test]
async fn effectExitChild() {
    if let Some(path) = std::env::var_os("ARMILLARY_AGENT_EFFECT_DIR") {
        child(
            Path::new(&path),
            &std::env::var("ARMILLARY_AGENT_EFFECT_PHASE").unwrap(),
        )
        .await;
    }
}
#[tokio::test]
async fn actualAgentEffectExitRequiresReconciliationOrReusesConfirmedResult() {
    for phase in ["intent", "dispatch", "result"] {
        let dir = tempfile::tempdir().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "effectExitChild", "--nocapture"])
            .env("ARMILLARY_AGENT_EFFECT_DIR", dir.path())
            .env("ARMILLARY_AGENT_EFFECT_PHASE", phase)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(73));
        let agentAcceptance: AgentAcceptance =
            serde_json::from_slice(&std::fs::read(dir.path().join("acceptance.json")).unwrap())
                .unwrap();
        let store = Store::open(&dir.path().join("data")).await.unwrap();
        store.recover().await.unwrap();
        let before = store
            .agentExecution("s", &agentAcceptance.agentId, &agentAcceptance.executionId)
            .await
            .unwrap();
        assert_eq!(before.usage.ownTokens, 8);
        let bytes = std::fs::read(dir.path().join("proof.txt")).ok();
        assert_eq!(bytes.is_some(), phase != "intent");
        if phase != "result" {
            assert_eq!(before.state, AgentExecutionState::ReconcileRequired);
            assert_eq!(
                store
                    .recoverAgentExecution(
                        "s",
                        &agentAcceptance.agentId,
                        &agentAcceptance.executionId,
                        "cannot-bypass"
                    )
                    .await
                    .unwrap_err()
                    .code,
                "agent.reconcileRequired"
            );
            let result = if phase == "intent" {
                ToolResult {
                    skill: None,
                    callId: "write".into(),
                    name: "Write".into(),
                    content: json!({"verified":"file absent; effect did not happen"}),
                    isError: true,
                    artifacts: vec![],
                    receipt: None,
                }
            } else {
                serde_json::from_slice(&std::fs::read(dir.path().join("result.json")).unwrap())
                    .unwrap()
            };
            let request = AgentReconcileRequest {
                activityId: "write".into(),
                result,
                note: "Inspected the filesystem and compared the durable approved preview".into(),
            };
            let confirmed = store
                .reconcileAgentActivityKeyed(
                    "s",
                    &agentAcceptance.agentId,
                    &agentAcceptance.executionId,
                    "investigated",
                    &request,
                )
                .await
                .unwrap();
            assert_eq!(
                store
                    .reconcileAgentActivityKeyed(
                        "s",
                        &agentAcceptance.agentId,
                        &agentAcceptance.executionId,
                        "investigated",
                        &request
                    )
                    .await
                    .unwrap(),
                confirmed
            );
        } else {
            assert_eq!(before.state, AgentExecutionState::Interrupted);
        }
        let recovered = store
            .recoverAgentExecution(
                "s",
                &agentAcceptance.agentId,
                &agentAcceptance.executionId,
                "recover",
            )
            .await
            .unwrap();
        assert_eq!(recovered.deadlineAt, before.deadlineAt);
        store
            .claimAgentExecution("s", &agentAcceptance.agentId, &agentAcceptance.executionId)
            .await
            .unwrap();
        let control = Arc::new(Control::default());
        let journal = store
            .agentJournal(
                "s",
                &agentAcceptance.agentId,
                &agentAcceptance.executionId,
                control.cancel.clone(),
            )
            .await
            .unwrap();
        let context = SessionContext {
            worktreeId: None,
            modelTools: Default::default(),
            gatewaySelection: None,
            modelControls: None,
            sessionId: "s".into(),
            runId: agentAcceptance.executionId.clone(),
            workspaceId: "w".into(),
            snapshot: store
                .agentExecutionSnapshot("s", &agentAcceptance.agentId, &agentAcceptance.executionId)
                .await
                .unwrap(),
            control,
        };
        Runtime {
            model: Arc::new(FinalModel),
            tools: Arc::new(NoDispatch {
                definitions: context.snapshot.toolDefinitions.clone(),
            }),
            hooks: std::sync::Arc::new(ArmillaryCore::Hooks::NoHooks),
        }
        .runAgent(&context, journal.as_ref(), 64)
        .await
        .unwrap();
        journal
            .finishExecution(AgentExecutionState::Completed, None)
            .await
            .unwrap();
        assert_eq!(std::fs::read(dir.path().join("proof.txt")).ok(), bytes);
        let finalView = store
            .agentExecution("s", &agentAcceptance.agentId, &agentAcceptance.executionId)
            .await
            .unwrap();
        assert_eq!(finalView.usage.ownTokens, 11);
        // Capture accepted private input and the confirmed effect without dispatching it again,
        // including the receipt created by post-crash reconciliation.
        while let Some(lease) = store.claimMemoryCapture(0, 1000).await.unwrap() {
            assert_eq!(
                store.completeMemoryCapture(&lease, 0).await.unwrap().state,
                MemoryCaptureState::Captured
            );
        }
        let captures = store.memoryCaptures(&roleArchive(), "w").await.unwrap();
        assert_eq!(captures.items.len(), 2);
        assert_eq!(
            captures
                .items
                .iter()
                .filter(|capture| capture.provenance.kind == MemorySourceKind::ToolResult)
                .count(),
            1
        );
        assert!(captures.items.iter().all(|capture|matches!(&capture.provenance.execution,Some(MemoryExecutionScope::Agent(scope)) if scope.executionId==agentAcceptance.executionId && scope.agentId==agentAcceptance.agentId)));
        let backup = dir.path().join("backup");
        store.backup(&backup).await.unwrap();
        let restored = dir.path().join("restored");
        Store::restore(&backup, &restored).await.unwrap();
        let restored = Store::open(&restored).await.unwrap();
        assert_eq!(
            restored.memoryCaptures(&roleArchive(), "w").await.unwrap(),
            captures
        );
        assert_eq!(
            restored
                .agentExecution("s", &agentAcceptance.agentId, &agentAcceptance.executionId)
                .await
                .unwrap(),
            finalView
        );
    }
}
