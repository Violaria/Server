use ArmillaryCore::{AgentJournal, Journal, ModelOutput, textMessage};
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use serde_json::{Value, json};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

fn snapshot() -> SessionSnapshot {
    let mut snapshot: SessionSnapshot =
        serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
    snapshot.recipe.permissions.requireApproval = vec!["Write".into()];
    snapshot
        .agentDefinitions
        .as_mut()
        .unwrap()
        .get_mut("research")
        .unwrap()
        .definition
        .tools
        .push("Write".into());
    snapshot
}
fn fixture(name: &str) -> Value {
    let values: Vec<Value> = serde_json::from_str(include_str!(
        "../../../vendor/armillaryProtocolRust/fixtures.json"
    ))
    .unwrap();
    let mut value = values
        .into_iter()
        .find(|value| value["name"] == name)
        .unwrap()["value"]
        .clone();
    if name == "file preview" {
        value["digest"] = json!(ArmillaryCore::digest(
            &ArmillaryCore::StableJson::toVec(&value["fileChange"]).unwrap()
        ));
    } else if name == "file receipt" {
        value["receipt"]["fileChange"]["preview"] = fixture("file preview");
    }
    value
}
async fn seed(snapshot: &SessionSnapshot) -> (tempfile::TempDir, Store, AgentAcceptance) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    store
        .createSession(
            "s",
            "w",
            snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    store
        .createSession(
            "other",
            "w",
            snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let request = serde_json::from_value(json!({"agent":"research","input":"Do the task","origin":{"kind":"host"},"budget":{"maxTurns":8,"maxOutputTokens":4096,"maxTokensPerTurn":2048,"timeoutSeconds":300},"contextMode":"empty","mode":"background"})).unwrap();
    let accepted = store.acceptAgent("s", "start", &request).await.unwrap();
    store
        .claimAgentExecution("s", &accepted.agentId, &accepted.executionId)
        .await
        .unwrap();
    (dir, store, accepted)
}
async fn pending(store: &Store, agentAcceptance: &AgentAcceptance) -> AgentApprovalView {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let page = store
                .agentActivities(
                    "s",
                    &agentAcceptance.agentId,
                    &agentAcceptance.executionId,
                    0,
                )
                .await
                .unwrap();
            if let Some(value) = page.items.into_iter().find_map(|value| value.approval) {
                return value;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}
async fn reactivateForJournalTest(dir: &std::path::Path, agentAcceptance: &AgentAcceptance) {
    // Scheduler/explicit resume is B01 4.4. This fixture only reattaches the journal after recovery.
    let pool = sqlx::SqlitePool::connect(&format!(
        "sqlite:{}",
        dir.join("armillarium.sqlite3").display()
    ))
    .await
    .unwrap();
    sqlx::query("UPDATE AgentExecutions SET State='running',Body=json_set(Body,'$.state','running') WHERE Id=?").bind(&agentAcceptance.executionId).execute(&pool).await.unwrap();
    pool.close().await;
}
#[tokio::test]
async fn modelAndToolReceiptsSurviveReopenWithoutParentRunOrJob() {
    let (dir, store, acceptance) = seed(&snapshot()).await;
    let journal = store
        .agentJournal(
            "s",
            &acceptance.agentId,
            &acceptance.executionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(
        store
            .agentJournal(
                "other",
                &acceptance.agentId,
                &acceptance.executionId,
                CancellationToken::new()
            )
            .await
            .is_err()
    );
    let reservation = journal.reserveModel(100).await.unwrap();
    let call = ToolCall {
        id: "read".into(),
        name: "Read".into(),
        arguments: json!({}),
    };
    let mut message = textMessage("assistant", "Reading");
    message.blocks.push(ContentBlock {
        kind: "toolCall".into(),
        text: None,
        toolCall: Some(call.clone()),
        toolResult: None,
        artifact: None,
        nativeTool: None,
    });
    journal
        .commitModel(
            &reservation,
            &ModelOutput {
                message,
                outputTokens: 12,
            },
        )
        .await
        .unwrap();
    assert!(
        journal
            .beginCall(
                &call,
                &SideEffect::None,
                &ArmillaryCore::ToolAttributePolicy::plain(&call.name)
            )
            .await
            .unwrap()
            .is_none()
    );
    let result = ToolResult {
        callId: call.id.clone(),
        name: call.name.clone(),
        content: json!({"text":"found"}),
        isError: false,
        artifacts: vec![],
        receipt: None,
        skill: None,
    };
    journal.recordCallResult(&result).await.unwrap();
    journal.recordCallResult(&result).await.unwrap();
    journal.finishCall(&result).await.unwrap();
    journal.finishCall(&result).await.unwrap();
    assert_eq!(journal.messages().await.unwrap().len(), 3);
    let mut conflicting = result.clone();
    conflicting.content = json!({"text":"changed"});
    assert_eq!(
        journal
            .recordCallResult(&conflicting)
            .await
            .unwrap_err()
            .code,
        "tool.resultConflict"
    );
    assert_eq!(
        journal
            .transition(RunState::Completed, None)
            .await
            .unwrap_err()
            .code,
        "agent.parentState"
    );
    let view = store
        .agentExecution("s", &acceptance.agentId, &acceptance.executionId)
        .await
        .unwrap();
    assert_eq!(
        (
            view.usage.turns,
            view.usage.ownTokens,
            view.usage.reservedTokens
        ),
        (1, 12, 0)
    );
    drop(journal);
    drop(store);
    let store = Store::open(dir.path()).await.unwrap();
    store.recover().await.unwrap();
    reactivateForJournalTest(dir.path(), &acceptance).await;
    let journal = store
        .agentJournal(
            "s",
            &acceptance.agentId,
            &acceptance.executionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(journal.savedCall(&call).await.unwrap(), Some(result));
    assert_eq!(journal.state().await.unwrap().chargedTokens, 12);
    assert_eq!(
        store
            .agentActivities("s", &acceptance.agentId, &acceptance.executionId, 0)
            .await
            .unwrap()
            .items
            .len(),
        2
    );
}
#[tokio::test]
async fn concurrentSamplingReservationsAndUnconfirmedCostSurviveRecovery() {
    let (_dir, store, acceptance) = seed(&snapshot()).await;
    let journal = store
        .agentJournal(
            "s",
            &acceptance.agentId,
            &acceptance.executionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let (first, second, third) = tokio::join!(
        journal.reserveModel(2048),
        journal.reserveModel(2048),
        journal.reserveModel(2048)
    );
    assert_eq!(
        [first, second, third]
            .iter()
            .filter(|result| result.is_ok())
            .count(),
        2
    );
    store.recover().await.unwrap();
    let execution = store
        .agentExecution("s", &acceptance.agentId, &acceptance.executionId)
        .await
        .unwrap();
    assert_eq!(execution.state, AgentExecutionState::Interrupted);
    assert_eq!(
        (
            execution.usage.turns,
            execution.usage.reservedTokens,
            execution.usage.ownTokens
        ),
        (2, 4096, 0)
    );
    assert_eq!(
        journal
            .commitModel(
                "1",
                &ModelOutput {
                    message: textMessage("assistant", "late"),
                    outputTokens: 1
                }
            )
            .await
            .unwrap_err()
            .code,
        "agent.staleExecution"
    );
    assert_eq!(
        store
            .agentActivities("s", &acceptance.agentId, &acceptance.executionId, 0)
            .await
            .unwrap()
            .items
            .iter()
            .filter(|agentId| agentId.state == WorkflowActivityState::Interrupted)
            .count(),
        2
    );
}
#[tokio::test]
async fn oversizedProjectionRollsBackUsageAndModelReceiptTogether() {
    let mut snapshot = snapshot();
    snapshot.recipe.agents.as_mut().unwrap().maxTranscriptBytes = 1024;
    let (_dir, store, acceptance) = seed(&snapshot).await;
    let journal = store
        .agentJournal(
            "s",
            &acceptance.agentId,
            &acceptance.executionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let reservation = journal.reserveModel(100).await.unwrap();
    assert!(
        journal
            .commitModel(
                &reservation,
                &ModelOutput {
                    message: textMessage("assistant", "星".repeat(1000)),
                    outputTokens: 10
                }
            )
            .await
            .is_err()
    );
    let execution = store
        .agentExecution("s", &acceptance.agentId, &acceptance.executionId)
        .await
        .unwrap();
    assert_eq!(
        (execution.usage.ownTokens, execution.usage.reservedTokens),
        (0, 100)
    );
    let page = store
        .agentActivities("s", &acceptance.agentId, &acceptance.executionId, 0)
        .await
        .unwrap();
    assert_eq!(page.items[0].state, WorkflowActivityState::Running);
    assert!(page.items[0].result.is_none());
    journal
        .commitModel(
            &reservation,
            &ModelOutput {
                message: textMessage("assistant", "short"),
                outputTokens: 10,
            },
        )
        .await
        .unwrap();
}
#[tokio::test]
async fn effectApprovalIsOwnedAndUnknownDispatchRequiresInvestigation() {
    let (dir, store, acceptance) = seed(&snapshot()).await;
    let journal = store
        .agentJournal(
            "s",
            &acceptance.agentId,
            &acceptance.executionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let call = ToolCall {
        id: "c".into(),
        name: "Write".into(),
        arguments: json!({"path":"hello.txt"}),
    };
    let preview: ToolPreview = serde_json::from_value(fixture("file preview")).unwrap();
    assert_eq!(
        journal
            .beginPreparedCall(
                &call,
                &SideEffect::Idempotent,
                Some(&preview),
                &ArmillaryCore::ToolAttributePolicy::plain(&call.name)
            )
            .await
            .unwrap_err()
            .code,
        "approval.required"
    );
    let waiting = {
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
    let approval = pending(&store, &acceptance).await;
    assert_eq!(
        (
            approval.agentId.as_str(),
            approval.executionId.as_str(),
            approval.epoch
        ),
        (
            acceptance.agentId.as_str(),
            acceptance.executionId.as_str(),
            1
        )
    );
    assert!(
        store
            .decideAgentApproval(
                "other",
                &acceptance.agentId,
                &acceptance.executionId,
                &approval.id,
                &ApprovalDecision {
                    answers: None,
                    decision: "approve".into(),
                    previewDigest: Some(preview.Digest().into()),
                    remember: None,
                },
                None,
            )
            .await
            .is_err()
    );
    assert_eq!(
        store
            .decideAgentApproval(
                "s",
                &acceptance.agentId,
                &acceptance.executionId,
                &approval.id,
                &ApprovalDecision {
                    answers: None,
                    decision: "approve".into(),
                    previewDigest: Some("wrong").map(str::to_owned),
                    remember: None,
                },
                None,
            )
            .await
            .unwrap_err()
            .code,
        "approval.previewMismatch"
    );
    store
        .decideAgentApproval(
            "s",
            &acceptance.agentId,
            &acceptance.executionId,
            &approval.id,
            &ApprovalDecision {
                answers: None,
                decision: "approve".into(),
                previewDigest: Some(preview.Digest().into()),
                remember: None,
            },
            None,
        )
        .await
        .unwrap();
    assert!(waiting.await.unwrap().unwrap());
    assert!(
        journal
            .beginPreparedCall(
                &call,
                &SideEffect::Idempotent,
                Some(&preview),
                &ArmillaryCore::ToolAttributePolicy::plain(&call.name)
            )
            .await
            .unwrap()
            .is_none()
    );
    store.recover().await.unwrap();
    assert_eq!(
        store
            .agentExecution("s", &acceptance.agentId, &acceptance.executionId)
            .await
            .unwrap()
            .state,
        AgentExecutionState::ReconcileRequired
    );
    let result: ToolResult = serde_json::from_value(fixture("file receipt")).unwrap();
    assert_eq!(
        journal.recordCallResult(&result).await.unwrap_err().code,
        "agent.staleExecution"
    );
    let request = AgentReconcileRequest {
        activityId: "c".into(),
        result: result.clone(),
        note: "Fixture verified committed file hash".into(),
    };
    assert!(
        store
            .reconcileAgentActivity(
                "other",
                &acceptance.agentId,
                &acceptance.executionId,
                &request
            )
            .await
            .is_err()
    );
    let operator: ExecutionActor = serde_json::from_value(json!({"kind":"localOwner"})).unwrap();
    let saved = ArmillaryStore::withCommandActor(
        operator.clone(),
        store.reconcileAgentActivity("s", &acceptance.agentId, &acceptance.executionId, &request),
    )
    .await
    .unwrap();
    assert!(
        store
            .events("s", 0, 1000)
            .await
            .unwrap()
            .iter()
            .any(|event| event.actor.as_ref() == Some(&operator)
                && event.payload.to_string().contains(&request.note))
    );
    assert_eq!(saved.reconciliationNote, Some(request.note));
    assert_eq!(
        store
            .agentExecution("s", &acceptance.agentId, &acceptance.executionId)
            .await
            .unwrap()
            .state,
        AgentExecutionState::Interrupted
    );
    reactivateForJournalTest(dir.path(), &acceptance).await;
    let resumed = store
        .agentJournal(
            "s",
            &acceptance.agentId,
            &acceptance.executionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        resumed.savedCall(&call).await.unwrap(),
        Some(result.clone())
    );
    resumed.finishCall(&result).await.unwrap();
    assert_eq!(resumed.messages().await.unwrap().len(), 2);
}
#[tokio::test]
async fn unconsumedApprovalExpiresOnRecoveryWithoutUnknownEffect() {
    let (_dir, store, acceptance) = seed(&snapshot()).await;
    let journal = store
        .agentJournal(
            "s",
            &acceptance.agentId,
            &acceptance.executionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let call = ToolCall {
        id: "c".into(),
        name: "Write".into(),
        arguments: json!({}),
    };
    let preview: ToolPreview = serde_json::from_value(fixture("file preview")).unwrap();
    let waiting = {
        let journal = journal.clone();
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
    let approval = pending(&store, &acceptance).await;
    store.recover().await.unwrap();
    assert!(waiting.await.unwrap().is_err());
    assert_eq!(
        store
            .agentApproval(
                "s",
                &acceptance.agentId,
                &acceptance.executionId,
                &approval.id
            )
            .await
            .unwrap()
            .status,
        "expired"
    );
    assert_eq!(
        store
            .agentExecution("s", &acceptance.agentId, &acceptance.executionId)
            .await
            .unwrap()
            .state,
        AgentExecutionState::Interrupted
    );
}

#[tokio::test]
async fn sharedModelLoopUsesPrivateJournalAndReusesCommittedCompletion() {
    use ArmillaryCore::{
        Control, EventSink, LanguageModel, Result, Runtime, SessionContext, ToolHost, ToolSpec,
    };
    use async_trait::async_trait;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    struct Model(AtomicUsize);
    #[async_trait]
    impl LanguageModel for Model {
        async fn generate(
            &self,
            _context: &SessionContext,
            messages: &[Message],
            _tools: &[ToolSpec],
            _remaining: u64,
            _events: &dyn EventSink,
        ) -> Result<ModelOutput> {
            let callIndex = self.0.fetch_add(1, Ordering::SeqCst);
            let message = if callIndex == 0 {
                serde_json::from_value(json!({"id":"model-call","role":"assistant","blocks":[{"kind":"toolCall","toolCall":{"id":"read","name":"Read","arguments":{}}}]})).unwrap()
            } else {
                assert_eq!(callIndex, 1);
                assert!(messages.iter().any(|message| message.role == "tool"));
                textMessage("assistant", "Task finished")
            };
            Ok(ModelOutput {
                message,
                outputTokens: 10,
            })
        }
    }
    struct Tools {
        spec: ToolSpec,
        calls: AtomicUsize,
    }
    #[async_trait]
    impl ToolHost for Tools {
        fn describe(&self) -> Vec<ToolSpec> {
            vec![self.spec.clone()]
        }
        fn validate(&self, _call: &ToolCall) -> Result<ToolSpec> {
            Ok(self.spec.clone())
        }
        async fn invoke(
            &self,
            _context: &SessionContext,
            call: &ToolCall,
            _events: &dyn EventSink,
        ) -> Result<ToolResult> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(ToolResult {
                callId: call.id.clone(),
                name: call.name.clone(),
                content: json!({"text":"fixture"}),
                isError: false,
                artifacts: vec![],
                receipt: None,
                skill: None,
            })
        }
    }
    let snapshot = snapshot();
    let (_dir, store, acceptance) = seed(&snapshot).await;
    let control = Arc::new(Control::default());
    let journal = store
        .agentJournal(
            "s",
            &acceptance.agentId,
            &acceptance.executionId,
            control.cancel.clone(),
        )
        .await
        .unwrap();
    let view = store
        .agentExecution("s", &acceptance.agentId, &acceptance.executionId)
        .await
        .unwrap();
    let child = ArmillaryCore::Agents::childSnapshot(&snapshot, "research", &view.budget).unwrap();
    // run_id is intentionally absent: the private loop must not create or transition a main Run.
    let context = SessionContext {
        worktreeId: None,
        modelTools: Default::default(),
        gatewaySelection: None,
        modelControls: None,
        sessionId: "s".into(),
        runId: String::new(),
        workspaceId: "w".into(),
        snapshot: child,
        control,
    };
    let model = Arc::new(Model(AtomicUsize::new(0)));
    let tools = Arc::new(Tools {
        spec: snapshot.toolDefinitions[0].clone(),
        calls: AtomicUsize::new(0),
    });
    let runtime = Runtime {
        model: model.clone(),
        tools: tools.clone(),
        hooks: std::sync::Arc::new(ArmillaryCore::Hooks::NoHooks),
    };
    let result = runtime
        .runAgent(&context, journal.as_ref(), 100)
        .await
        .unwrap();
    assert_eq!(result["text"], "Task finished");
    assert_eq!(result["chargedTokens"], 20);
    assert_eq!(
        runtime
            .runAgent(&context, journal.as_ref(), 100)
            .await
            .unwrap(),
        result
    );
    assert_eq!(model.0.load(Ordering::SeqCst), 2);
    assert_eq!(tools.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        store
            .agentActivities("s", &acceptance.agentId, &acceptance.executionId, 0)
            .await
            .unwrap()
            .items
            .len(),
        3
    );
}

#[tokio::test]
async fn hooksRefuseAnAgentsCallAndGiveItAnotherTurn() {
    use ArmillaryCore::{
        Control, EventSink, Fault, LanguageModel, Result, Runtime, SessionContext, ToolHost,
        ToolSpec,
        Hooks::{HookHost, HookVerdict},
    };
    use async_trait::async_trait;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    struct Model(AtomicUsize);
    #[async_trait]
    impl LanguageModel for Model {
        async fn generate(
            &self,
            _context: &SessionContext,
            messages: &[Message],
            _tools: &[ToolSpec],
            _remaining: u64,
            _events: &dyn EventSink,
        ) -> Result<ModelOutput> {
            let message = match self.0.fetch_add(1, Ordering::SeqCst) {
                0 => serde_json::from_value(json!({"id":"model-call","role":"assistant","blocks":[{"kind":"toolCall","toolCall":{"id":"read","name":"Read","arguments":{}}}]})).unwrap(),
                1 => textMessage("assistant", "First answer"),
                _ => {
                    let last = messages.last().unwrap();
                    assert_eq!(last.source.as_ref().unwrap().kind, "hook");
                    textMessage("assistant", "Second answer")
                }
            };
            Ok(ModelOutput {
                message,
                outputTokens: 10,
            })
        }
    }
    struct Tools(ToolSpec);
    #[async_trait]
    impl ToolHost for Tools {
        fn describe(&self) -> Vec<ToolSpec> {
            vec![self.0.clone()]
        }
        fn validate(&self, _call: &ToolCall) -> Result<ToolSpec> {
            Ok(self.0.clone())
        }
        async fn invoke(
            &self,
            _context: &SessionContext,
            _call: &ToolCall,
            _events: &dyn EventSink,
        ) -> Result<ToolResult> {
            panic!("a refused call is never dispatched")
        }
    }
    struct Hooks;
    #[async_trait]
    impl HookHost for Hooks {
        async fn preToolUse(&self, _: &SessionContext, _: &ToolCall) -> Result<HookVerdict> {
            Ok(HookVerdict::Refuse(Fault::new("hook.denied", "Not now")))
        }
        async fn postToolUse(
            &self,
            _: &SessionContext,
            _: &ToolCall,
            _: &ToolResult,
        ) -> Result<Vec<HookNotice>> {
            panic!("a refused call has no postToolUse")
        }
        async fn stop(
            &self,
            _: &SessionContext,
            text: &str,
            continuations: u64,
        ) -> Result<Vec<HookNotice>> {
            Ok(match (text, continuations) {
                ("First answer", 0) => vec![HookNotice {
                    hook: "guard.end".into(),
                    message: "Check it again".into(),
                }],
                ("Second answer", 1) => vec![],
                other => panic!("{other:?}"),
            })
        }
    }
    let snapshot = snapshot();
    let (_dir, store, acceptance) = seed(&snapshot).await;
    let control = Arc::new(Control::default());
    let journal = store
        .agentJournal(
            "s",
            &acceptance.agentId,
            &acceptance.executionId,
            control.cancel.clone(),
        )
        .await
        .unwrap();
    let view = store
        .agentExecution("s", &acceptance.agentId, &acceptance.executionId)
        .await
        .unwrap();
    let context = SessionContext {
        worktreeId: None,
        modelTools: Default::default(),
        gatewaySelection: None,
        modelControls: None,
        sessionId: "s".into(),
        runId: String::new(),
        workspaceId: "w".into(),
        snapshot: ArmillaryCore::Agents::childSnapshot(&snapshot, "research", &view.budget)
            .unwrap(),
        control,
    };
    let runtime = Runtime {
        model: Arc::new(Model(AtomicUsize::new(0))),
        tools: Arc::new(Tools(snapshot.toolDefinitions[0].clone())),
        hooks: Arc::new(Hooks),
    };
    let result = runtime
        .runAgent(&context, journal.as_ref(), 100)
        .await
        .unwrap();
    assert_eq!(result["text"], "Second answer");
    assert_eq!(result["turns"], 3);
}

#[tokio::test]
async fn backupRestoresUnconfirmedSamplingAsAnInterruptedExecution() {
    let (dir, store, acceptance) = seed(&snapshot()).await;
    let journal = store
        .agentJournal(
            "s",
            &acceptance.agentId,
            &acceptance.executionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    journal.reserveModel(123).await.unwrap();
    let backup = dir.path().join("journal-backup");
    store.backup(&backup).await.unwrap();
    let restoredPath = dir.path().join("restored");
    Store::restore(&backup, &restoredPath).await.unwrap();
    let restored = Store::open(&restoredPath).await.unwrap();
    restored.recover().await.unwrap();
    let execution = restored
        .agentExecution("s", &acceptance.agentId, &acceptance.executionId)
        .await
        .unwrap();
    assert_eq!(execution.usage.reservedTokens, 123);
    assert_eq!(execution.state, AgentExecutionState::Interrupted);
    let activities = restored
        .agentActivities("s", &acceptance.agentId, &acceptance.executionId, 0)
        .await
        .unwrap();
    assert_eq!(activities.items.len(), 1);
    assert_eq!(
        activities.items[0].state,
        WorkflowActivityState::Interrupted
    );
    assert_eq!(activities.items[0].reservedTokens, Some(123));
}

#[tokio::test]
async fn pausedExecutionResumesWhenItsSessionDoes() {
    let (_dir, store, acceptance) = seed(&snapshot()).await;
    let journal = store
        .agentJournal(
            "s",
            &acceptance.agentId,
            &acceptance.executionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    store
        .setSessionState("s", SessionState::Pausing)
        .await
        .unwrap();
    let waiting = tokio::spawn(async move { journal.checkpoint("turn").await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!waiting.is_finished());
    store
        .setSessionState("s", SessionState::Active)
        .await
        .unwrap();
    // Well inside the timed recheck: the resume itself wakes the execution.
    tokio::time::timeout(Duration::from_millis(500), waiting)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

fn roleArchive() -> MemoryArchiveDefinition {
    serde_json::from_value(json!({"id":"role","revision":1,"identity":{"authority":"fixture","spaceId":"researcher"},"scope":{"kind":"agentRole","key":"researcher"},"workspaceIds":["w"],"maxSourceBytes":65536,"maxTotalBytes":1048576,"maxVersions":100})).unwrap()
}
/// A Recipe that gates nothing, so only what a tool declares decides.
fn ungated() -> SessionSnapshot {
    let mut snapshot = snapshot();
    snapshot.recipe.permissions.requireApproval = vec![];
    snapshot
}
#[tokio::test]
async fn privateCaptureCollectsOnlyResultsOfToolsDeclaringCapture() {
    use ArmillaryCore::ToolAttributeRules;
    let mut snapshot = ungated();
    let role = snapshot
        .agentDefinitions
        .as_mut()
        .unwrap()
        .get_mut("research")
        .unwrap();
    role.definition.sourceMemory=Some(serde_json::from_value(json!({"bindings":{"role":{"archive":{"id":"role","revision":1},"policy":{"revision":1,"visibleMessages":true,"assistantText":false,"toolResults":true,"maxRecordBytes":65536}}}})).unwrap());
    role.memoryArchives = Some(std::collections::BTreeMap::from([(
        "role".into(),
        roleArchive(),
    )]));
    let (_dir, store, acceptance) = seed(&snapshot).await;
    let journal = store
        .agentJournal(
            "s",
            &acceptance.agentId,
            &acceptance.executionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    // The declaration decides in both directions; the tool name decides nothing.
    for (id, attributes) in [
        (
            "quiet",
            ArmillaryCore::ToolAttributePolicy::plain("Read").uncaptured(),
        ),
        ("kept", ArmillaryCore::ToolAttributePolicy::plain("Read")),
    ] {
        let call = ToolCall {
            id: id.into(),
            name: "Read".into(),
            arguments: json!({}),
        };
        let result: ToolResult = serde_json::from_value(
            json!({"callId":id,"name":"Read","content":{"text":id},"isError":false,"artifacts":[]}),
        )
        .unwrap();
        assert!(
            journal
                .beginCall(&call, &SideEffect::None, &attributes)
                .await
                .unwrap()
                .is_none()
        );
        journal.recordCallResult(&result).await.unwrap();
        journal.finishCall(&result).await.unwrap();
    }
    let calls: Vec<_> = store
        .memoryCaptures(&roleArchive(), "w")
        .await
        .unwrap()
        .items
        .into_iter()
        .filter_map(|capture| capture.provenance.callId)
        .collect();
    assert_eq!(calls, ["kept"]);
}

#[tokio::test]
async fn delegatedDispatchFollowsWhatTheToolDeclares() {
    use ArmillaryCore::ToolAttributeRules;
    use ArmillaryProtocol::{ToolApprovalKind, ToolScope};
    let (_dir, store, acceptance) = seed(&ungated()).await;
    let journal = store
        .agentJournal(
            "s",
            &acceptance.agentId,
            &acceptance.executionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let call = |id: &str| ToolCall {
        id: id.into(),
        name: "Write".into(),
        arguments: json!({"path":"hello.txt"}),
    };
    let effect = SideEffect::Idempotent;
    // An effect recorded only by its caller waits for a preview and an approval.
    let plain = ArmillaryCore::ToolAttributePolicy::plain("Write");
    assert_eq!(
        journal
            .beginCall(&call("plain"), &effect, &plain)
            .await
            .unwrap_err()
            .code,
        "agent.preview"
    );
    assert_eq!(
        journal
            .approval(
                &call("plain"),
                None,
                &plain,
                None,
                &CancellationToken::new()
            )
            .await
            .unwrap_err()
            .code,
        "agent.preview"
    );
    let preview: ToolPreview = serde_json::from_value(fixture("file preview")).unwrap();
    assert_eq!(
        journal
            .beginPreparedCall(&call("plain"), &effect, Some(&preview), &plain)
            .await
            .unwrap_err()
            .code,
        "approval.required"
    );
    // A tool that records its own calls dispatches its effect directly.
    let recorded = plain.clone().selfRecorded();
    assert!(
        journal
            .beginCall(&call("recorded"), &effect, &recorded)
            .await
            .unwrap()
            .is_none()
    );
    // A tool that acts on main-Session state never reaches a delegated dispatch.
    let main =
        ArmillaryCore::ToolAttributePolicy::declared("skill", ToolApprovalKind::Never, ToolScope::Main);
    assert_eq!(
        journal
            .beginCall(&call("main"), &SideEffect::None, &main)
            .await
            .unwrap_err()
            .code,
        "agent.permission"
    );
    assert_eq!(
        journal
            .approval(&call("main"), None, &main, None, &CancellationToken::new())
            .await
            .unwrap_err()
            .code,
        "agent.permission"
    );
}
fn compacting() -> SessionSnapshot {
    let mut value = serde_json::to_value(snapshot()).unwrap();
    value["recipe"]["prompts"]["compact"] =
        json!({"mode":"reference","reference":{"id":"summary","revision":1}});
    value["recipe"]["compaction"] = json!({"keepRecentRounds":1,"maxSummaryTokens":256,"automatic":{"headroomTokens":1024,"maxAttemptsPerRun":2,"maxConsecutiveFailures":2}});
    value["prompts"]["compact"] = json!({"reference":{"id":"summary","revision":1},"sha256":ArmillaryCore::digest(b"Summarize"),"content":"Summarize","variables":{}});
    serde_json::from_value(value).unwrap()
}
fn measured(input: u64) -> Value {
    json!({"requestId":"r","binding":{"id":"model","revision":1},"source":"utf8Estimate","inputTokens":input,"reservedOutputTokens":2048,"configuredContextTokens":32768,"effectiveContextTokens":32768,"remainingInputTokens":32768 - input - 2048,"fits":true})
}
#[tokio::test]
async fn agentCompactionProjectsItsSummaryAndChargesWithoutATurn() {
    let (_dir, store, acceptance) = seed(&compacting()).await;
    let journal = store
        .agentJournal(
            "s",
            &acceptance.agentId,
            &acceptance.executionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    for text in ["First answer", "Second answer"] {
        let reservation = journal.reserveModel(100).await.unwrap();
        journal
            .commitModel(
                &reservation,
                &ModelOutput {
                    message: textMessage("assistant", text),
                    outputTokens: 10,
                },
            )
            .await
            .unwrap();
    }
    let source = journal.messages().await.unwrap();
    assert_eq!(source.len(), 3);
    let digest = ArmillaryCore::Compaction::sourceDigest(&source);
    let summary = journal
        .reserveSampling(ArmillaryCore::SamplingKind::Summary, 200)
        .await
        .unwrap();
    journal
        .commitSampling(
            &summary,
            &ModelOutput {
                message: textMessage("assistant", "The task and its first answer"),
                outputTokens: 30,
            },
        )
        .await
        .unwrap();
    let attempt: AutomaticCompactionAttempt = serde_json::from_value(json!({"id":"attempt","sessionId":"s","runId":acceptance.executionId,"sourceDigest":digest,"state":"started","inputTokens":30000,"thresholdTokens":29000,"reservedOutputTokens":200,"chargedOutputTokens":200,"windowTokens":32768,"windowSource":"agent"})).unwrap();
    assert!(journal.beginAutomaticCompaction(&attempt).await.unwrap());
    let checkpoint: ContextCompaction = serde_json::from_value(json!({"id":"checkpoint","sessionId":"s","runId":acceptance.executionId,"throughMessageId":source[1].id,"sourceDigest":digest,"summary":"The task and its first answer","prompt":{"id":"summary","revision":1},"promptDigest":ArmillaryCore::digest(b"Summarize"),"before":measured(30000),"after":measured(2000),"summarizedMessages":2,"retainedMessages":1,"summaryOutputTokens":30,"trigger":"automatic"})).unwrap();
    journal
        .commitAutomaticCompaction("attempt", &checkpoint)
        .await
        .unwrap();
    let projected = journal.messages().await.unwrap();
    assert_eq!(
        projected
            .iter()
            .map(|message| message.id.as_str())
            .collect::<Vec<_>>(),
        ["compaction:checkpoint", source[2].id.as_str()]
    );
    // The checkpoint summarized a projection that no longer exists.
    let mut repeated = attempt.clone();
    repeated.id = "again".into();
    assert_eq!(
        journal
            .beginAutomaticCompaction(&repeated)
            .await
            .unwrap_err()
            .code,
        "compaction.stale"
    );
    let view = store
        .agentExecution("s", &acceptance.agentId, &acceptance.executionId)
        .await
        .unwrap();
    assert_eq!((view.usage.turns, view.usage.ownTokens), (2, 50));
    assert_eq!(
        view.compaction.map(|checkpoint| checkpoint.id),
        Some("checkpoint".into())
    );
}
#[tokio::test]
async fn agentLoopCompactsAtItsTriggerAndContinuesFromTheSummary() {
    use ArmillaryCore::{
        Control, EventSink, LanguageModel, Result, Runtime, SessionContext, ToolHost, ToolSpec,
    };
    use async_trait::async_trait;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    const SUMMARY: &str = "The task and the first read";
    struct Model(AtomicUsize);
    #[async_trait]
    impl LanguageModel for Model {
        async fn measureContext(
            &self,
            _context: &SessionContext,
            messages: &[Message],
            tools: &[ToolSpec],
            _remaining: u64,
        ) -> Result<ContextMeasurement> {
            let summarized = messages.iter().any(|message| {
                message
                    .blocks
                    .iter()
                    .any(|block| block.text.as_deref() == Some(SUMMARY))
            });
            let reads = messages
                .iter()
                .filter(|message| message.role == "tool")
                .count();
            let input = if !tools.is_empty() && !summarized && reads >= 2 {
                30_000
            } else {
                2_000
            };
            Ok(serde_json::from_value(measured(input)).unwrap())
        }
        async fn generate(
            &self,
            _context: &SessionContext,
            messages: &[Message],
            tools: &[ToolSpec],
            _remaining: u64,
            _events: &dyn EventSink,
        ) -> Result<ModelOutput> {
            self.0.fetch_add(1, Ordering::SeqCst);
            let reads = messages
                .iter()
                .filter(|message| message.role == "tool")
                .count();
            let message = if tools.is_empty() {
                textMessage("assistant", SUMMARY)
            } else if messages[0].id.starts_with("compaction:") {
                textMessage("assistant", "Task finished")
            } else {
                serde_json::from_value(json!({"id":format!("read-{reads}"),"role":"assistant","blocks":[{"kind":"toolCall","toolCall":{"id":format!("read{reads}"),"name":"Read","arguments":{}}}]})).unwrap()
            };
            Ok(ModelOutput {
                message,
                outputTokens: 10,
            })
        }
    }
    struct Tools(ToolSpec);
    #[async_trait]
    impl ToolHost for Tools {
        fn describe(&self) -> Vec<ToolSpec> {
            vec![self.0.clone()]
        }
        fn validate(&self, _call: &ToolCall) -> Result<ToolSpec> {
            Ok(self.0.clone())
        }
        async fn invoke(
            &self,
            _context: &SessionContext,
            call: &ToolCall,
            _events: &dyn EventSink,
        ) -> Result<ToolResult> {
            Ok(ToolResult {
                callId: call.id.clone(),
                name: call.name.clone(),
                content: json!({"text":"fixture"}),
                isError: false,
                artifacts: vec![],
                receipt: None,
                skill: None,
            })
        }
    }
    let snapshot = compacting();
    let (_dir, store, acceptance) = seed(&snapshot).await;
    let control = Arc::new(Control::default());
    let journal = store
        .agentJournal(
            "s",
            &acceptance.agentId,
            &acceptance.executionId,
            control.cancel.clone(),
        )
        .await
        .unwrap();
    let view = store
        .agentExecution("s", &acceptance.agentId, &acceptance.executionId)
        .await
        .unwrap();
    let child = ArmillaryCore::Agents::childSnapshot(&snapshot, "research", &view.budget).unwrap();
    assert!(child.prompts.contains_key("compact"));
    let context = SessionContext {
        worktreeId: None,
        modelTools: Default::default(),
        gatewaySelection: None,
        modelControls: None,
        sessionId: "s".into(),
        runId: acceptance.executionId.clone(),
        workspaceId: "w".into(),
        snapshot: child,
        control,
    };
    let model = Arc::new(Model(AtomicUsize::new(0)));
    let runtime = Runtime {
        model: model.clone(),
        tools: Arc::new(Tools(snapshot.toolDefinitions[0].clone())),
        hooks: std::sync::Arc::new(ArmillaryCore::Hooks::NoHooks),
    };
    let result = runtime
        .runAgent(&context, journal.as_ref(), 100)
        .await
        .unwrap();
    assert_eq!(result["text"], "Task finished");
    // Two reads, one summary and the final answer; the summary is charged without a turn.
    assert_eq!(model.0.load(Ordering::SeqCst), 4);
    assert_eq!(
        (result["turns"].as_u64(), result["chargedTokens"].as_u64()),
        (Some(3), Some(40))
    );
    let projected = journal.messages().await.unwrap();
    assert!(projected[0].id.starts_with("compaction:"));
    assert_eq!(projected.len(), 4);
}

#[tokio::test]
async fn parkedAgentFencesTheOldWorkerAndKeepsTheOriginalDeadlineAndDecision() {
    use ArmillaryCore::{Control, SessionContext};
    for stop in [false, true] {
        let snap = snapshot();
        let (_dir, store, acceptance) = seed(&snap).await;
        let (agent, execution) = (&acceptance.agentId, &acceptance.executionId);
        let original = store.agentExecution("s", agent, execution).await.unwrap();
        let ctx = SessionContext {
            sessionId: "s".into(),
            runId: String::new(),
            workspaceId: "w".into(),
            worktreeId: None,
            snapshot: ArmillaryCore::Agents::childSnapshot(&snap, "research", &original.budget)
                .unwrap(),
            control: std::sync::Arc::new(Control::default()),
            modelTools: Default::default(),
            gatewaySelection: None,
            modelControls: None,
        };
        let journal = store
            .agentJournal("s", agent, execution, CancellationToken::new())
            .await
            .unwrap();
        let call = ToolCall {
            id: "c".into(),
            name: "Write".into(),
            arguments: json!({"path":"hello.txt"}),
        };
        let preview: ToolPreview = serde_json::from_value(fixture("file preview")).unwrap();
        let waiting = {
            let (j, c, ctx, p) = (journal.clone(), call.clone(), ctx.clone(), preview.clone());
            tokio::spawn(async move {
                j.approvalForTurn(
                    &ctx,
                    std::slice::from_ref(&c),
                    &c,
                    Some(&p),
                    &ArmillaryCore::ToolAttributePolicy::plain("Write"),
                    Default::default(),
                )
                .await
            })
        };
        let first = pending(&store, &acceptance).await;
        waiting.abort();
        let _ = waiting.await;
        if stop {
            store.requestAgentStop("s", agent, "stop").await.unwrap();
        }
        store.recover().await.unwrap();
        let recovered = store.agentExecution("s", agent, execution).await.unwrap();
        assert_eq!(recovered.deadlineAt, original.deadlineAt);
        if stop {
            assert_eq!(recovered.state, AgentExecutionState::Cancelled);
            assert_eq!(
                store
                    .agentApproval("s", agent, execution, &first.id)
                    .await
                    .unwrap()
                    .status,
                "expired"
            );
            continue;
        }
        assert_eq!(recovered.state, AgentExecutionState::Queued);
        assert!(journal.parkedToolTurn().await.is_err());
        store
            .claimAgentExecution("s", agent, execution)
            .await
            .unwrap();
        let current = store
            .agentJournal("s", agent, execution, CancellationToken::new())
            .await
            .unwrap();
        let ArmillaryCore::ParkedToolTurn {
            calls,
            waitingCall: id,
            ..
        } = current.parkedToolTurn().await.unwrap().unwrap();
        assert_eq!(calls, vec![call.clone()]);
        assert_eq!(id, call.id);
        let decision = store
            .decideAgentApproval(
                "s",
                agent,
                execution,
                &first.id,
                &ApprovalDecision {
                    answers: None,
                    decision: "approve".into(),
                    previewDigest: Some(preview.Digest().to_owned()),
                    remember: None,
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(decision.epoch, first.epoch + 1);
        assert!(
            current
                .approvalForTurn(
                    &ctx,
                    &calls,
                    &call,
                    Some(&preview),
                    &ArmillaryCore::ToolAttributePolicy::plain("Write"),
                    Default::default()
                )
                .await
                .unwrap()
        );
        let mut drifted = fixture("file preview");
        let sourceHash = ArmillaryCore::digest(b"existing content");
        drifted["fileChange"]["beforeVersion"] = json!(sourceHash);
        drifted["fileChange"]["beforeSha256"] = json!(sourceHash);
        drifted["fileChange"]["beforeSize"] = json!("16");
        drifted["fileChange"]["operation"] = json!("replace");
        drifted["digest"] = json!(ArmillaryCore::digest(
            &ArmillaryCore::StableJson::toVec(&drifted["fileChange"]).unwrap()
        ));
        let preview: ToolPreview = serde_json::from_value(drifted).unwrap();
        let review = {
            let (j, c, ctx, preview) =
                (current.clone(), call.clone(), ctx.clone(), preview.clone());
            tokio::spawn(async move {
                j.approvalForTurn(
                    &ctx,
                    std::slice::from_ref(&c),
                    &c,
                    Some(&preview),
                    &ArmillaryCore::ToolAttributePolicy::plain("Write"),
                    Default::default(),
                )
                .await
            })
        };
        let fresh = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let item = pending(&store, &acceptance).await;
                if item.id != first.id {
                    break item;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(fresh.status, "pending");
        assert_eq!(
            store
                .agentApproval("s", agent, execution, &first.id)
                .await
                .unwrap()
                .status,
            "expired"
        );
        store
            .decideAgentApproval(
                "s",
                agent,
                execution,
                &fresh.id,
                &ApprovalDecision {
                    answers: None,
                    decision: "approve".into(),
                    previewDigest: Some(preview.Digest().to_owned()),
                    remember: None,
                },
                None,
            )
            .await
            .unwrap();
        assert!(review.await.unwrap().unwrap());
        current
            .beginPreparedCall(
                &call,
                &SideEffect::Idempotent,
                Some(&preview),
                &ArmillaryCore::ToolAttributePolicy::plain("Write"),
            )
            .await
            .unwrap();
        store.recover().await.unwrap();
        assert_eq!(
            store
                .agentExecution("s", agent, execution)
                .await
                .unwrap()
                .state,
            AgentExecutionState::ReconcileRequired
        );
    }
}
