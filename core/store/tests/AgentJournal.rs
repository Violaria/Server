use ArmillaryProtocol::*;
use ArmillaryServerPorts::{
    AgentJournal, ApprovalJournal, CheckpointJournal, CompactionJournal, ModelOutput,
    SamplingJournal, TextMessage, ToolJournal, TranscriptJournal,
};
use ArmillaryStore::Store;
use serde_json::{Value, json};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

fn Snapshot() -> SessionSnapshot {
    let mut Snapshot: SessionSnapshot =
        serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
    Snapshot.Recipe.Permissions.RequireApproval = vec!["Write".into()];
    Snapshot
        .AgentDefinitions
        .as_mut()
        .unwrap()
        .get_mut("research")
        .unwrap()
        .Definition
        .Tools
        .push("Write".into());
    Snapshot
}
fn Fixture(Name: &str) -> Value {
    let Values: Vec<Value> = serde_json::from_str(include_str!(
        "../../../vendor/armillaryProtocolRust/fixtures.json"
    ))
    .unwrap();
    let mut Value = Values
        .into_iter()
        .find(|Value| Value["Name"] == Name)
        .unwrap()["Value"]
        .clone();
    if Name == "file preview" {
        Value["Digest"] = json!(ArmillaryServerPorts::Digest(
            &ArmillaryServerPorts::StableJson::ToVec(&Value["FileChange"]).unwrap()
        ));
    } else if Name == "file receipt" {
        Value["Receipt"]["FileChange"]["Preview"] = Fixture("file preview");
    }
    Value
}
async fn Seed(Snapshot: &SessionSnapshot) -> (tempfile::TempDir, Store, AgentAcceptance) {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    Store
        .CreateSession(
            "s",
            "w",
            Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    Store
        .CreateSession(
            "other",
            "w",
            Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let Request = serde_json::from_value(json!({"Agent":"research","Input":"Do the task","Origin":{"Kind":"Host"},"Budget":{"MaxTurns":8,"MaxOutputTokens":4096,"MaxTokensPerTurn":2048,"TimeoutSeconds":300},"ContextMode":"Empty","Mode":"Background"})).unwrap();
    let Accepted = Store.AcceptAgent("s", "start", &Request).await.unwrap();
    Store
        .ClaimAgentExecution("s", &Accepted.AgentId, &Accepted.ExecutionId)
        .await
        .unwrap();
    (Dir, Store, Accepted)
}
async fn Pending(Store: &Store, AgentAcceptance: &AgentAcceptance) -> AgentApprovalView {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let Page = Store
                .AgentActivities(
                    "s",
                    &AgentAcceptance.AgentId,
                    &AgentAcceptance.ExecutionId,
                    0,
                )
                .await
                .unwrap();
            if let Some(Value) = Page.Items.into_iter().find_map(|Value| Value.Approval) {
                return Value;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}
async fn ReactivateForJournalTest(Dir: &std::path::Path, AgentAcceptance: &AgentAcceptance) {
    // Scheduler/explicit resume is B01 4.4. This fixture only reattaches the journal after recovery.
    let Pool = sqlx::SqlitePool::connect(&format!(
        "sqlite:{}",
        Dir.join("armillarium.sqlite3").display()
    ))
    .await
    .unwrap();
    sqlx::query("UPDATE AgentExecutions SET State='Running',Body=json_set(Body,'$.State','Running') WHERE Id=?").bind(&AgentAcceptance.ExecutionId).execute(&Pool).await.unwrap();
    Pool.close().await;
}
#[tokio::test]
async fn ModelAndToolReceiptsSurviveReopenWithoutParentRunOrJob() {
    let (Dir, Store, Acceptance) = Seed(&Snapshot()).await;
    let Journal = Store
        .AgentJournal(
            "s",
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(
        Store
            .AgentJournal(
                "other",
                &Acceptance.AgentId,
                &Acceptance.ExecutionId,
                CancellationToken::new()
            )
            .await
            .is_err()
    );
    let Reservation = Journal.ReserveModel(100).await.unwrap();
    let Call = ToolCall {
        Id: "Read".into(),
        Name: "Read".into(),
        Arguments: json!({}),
    };
    let mut Message = TextMessage("Assistant", "Reading");
    Message.Blocks.push(ContentBlock {
        Kind: "ToolCall".into(),
        Text: None,
        ToolCall: Some(Call.clone()),
        ToolResult: None,
        Artifact: None,
        NativeTool: None,
    });
    Journal
        .CommitModel(
            &Reservation,
            &ModelOutput {
                Message,
                OutputTokens: 12,
            },
        )
        .await
        .unwrap();
    assert!(
        Journal
            .BeginCall(
                &Call,
                &SideEffect::None,
                &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Call.Name)
            )
            .await
            .unwrap()
            .is_none()
    );
    let Result = ToolResult {
        CallId: Call.Id.clone(),
        Name: Call.Name.clone(),
        Content: json!({"Text":"found"}),
        IsError: false,
        Artifacts: vec![],
        Receipt: None,
        Skill: None,
    };
    Journal.RecordCallResult(&Result).await.unwrap();
    Journal.RecordCallResult(&Result).await.unwrap();
    Journal.FinishCall(&Result).await.unwrap();
    Journal.FinishCall(&Result).await.unwrap();
    assert_eq!(Journal.Messages().await.unwrap().len(), 3);
    let mut Conflicting = Result.clone();
    Conflicting.Content = json!({"Text":"changed"});
    assert_eq!(
        Journal
            .RecordCallResult(&Conflicting)
            .await
            .unwrap_err()
            .Code,
        "Tool.ResultConflict"
    );
    assert!(
        Journal
            .AutomaticCompaction()
            .unwrap()
            .SummaryPrograms()
            .is_none()
    );
    assert!(Journal.Deadline().await.unwrap().is_some());
    let View = Store
        .AgentExecution("s", &Acceptance.AgentId, &Acceptance.ExecutionId)
        .await
        .unwrap();
    assert_eq!(
        (
            View.Usage.Turns,
            View.Usage.OwnTokens,
            View.Usage.ReservedTokens
        ),
        (1, 12, 0)
    );
    drop(Journal);
    drop(Store);
    let Store = Store::Open(Dir.path()).await.unwrap();
    Store.Recover().await.unwrap();
    ReactivateForJournalTest(Dir.path(), &Acceptance).await;
    let Journal = Store
        .AgentJournal(
            "s",
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(Journal.SavedCall(&Call).await.unwrap(), Some(Result));
    assert_eq!(Journal.State().await.unwrap().ChargedTokens, 12);
    assert_eq!(
        Store
            .AgentActivities("s", &Acceptance.AgentId, &Acceptance.ExecutionId, 0)
            .await
            .unwrap()
            .Items
            .len(),
        2
    );
}
#[tokio::test]
async fn ConcurrentSamplingReservationsAndUnconfirmedCostSurviveRecovery() {
    let (_Dir, Store, Acceptance) = Seed(&Snapshot()).await;
    let Journal = Store
        .AgentJournal(
            "s",
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let (First, Second, Third) = tokio::join!(
        Journal.ReserveModel(2048),
        Journal.ReserveModel(2048),
        Journal.ReserveModel(2048)
    );
    assert_eq!(
        [First, Second, Third]
            .iter()
            .filter(|Result| Result.is_ok())
            .count(),
        2
    );
    Store.Recover().await.unwrap();
    let Execution = Store
        .AgentExecution("s", &Acceptance.AgentId, &Acceptance.ExecutionId)
        .await
        .unwrap();
    assert_eq!(Execution.State, AgentExecutionState::Interrupted);
    assert_eq!(
        (
            Execution.Usage.Turns,
            Execution.Usage.ReservedTokens,
            Execution.Usage.OwnTokens
        ),
        (2, 4096, 0)
    );
    assert_eq!(
        Journal
            .CommitModel(
                "1",
                &ModelOutput {
                    Message: TextMessage("Assistant", "late"),
                    OutputTokens: 1
                }
            )
            .await
            .unwrap_err()
            .Code,
        "Agent.StaleExecution"
    );
    assert_eq!(
        Store
            .AgentActivities("s", &Acceptance.AgentId, &Acceptance.ExecutionId, 0)
            .await
            .unwrap()
            .Items
            .iter()
            .filter(|AgentId| AgentId.State == WorkflowActivityState::Interrupted)
            .count(),
        2
    );
}
#[tokio::test]
async fn OversizedProjectionRollsBackUsageAndModelReceiptTogether() {
    let mut Snapshot = Snapshot();
    Snapshot.Recipe.Agents.as_mut().unwrap().MaxTranscriptBytes = 1024;
    let (_Dir, Store, Acceptance) = Seed(&Snapshot).await;
    let Journal = Store
        .AgentJournal(
            "s",
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let Reservation = Journal.ReserveModel(100).await.unwrap();
    assert!(
        Journal
            .CommitModel(
                &Reservation,
                &ModelOutput {
                    Message: TextMessage("Assistant", "星".repeat(1000)),
                    OutputTokens: 10
                }
            )
            .await
            .is_err()
    );
    let Execution = Store
        .AgentExecution("s", &Acceptance.AgentId, &Acceptance.ExecutionId)
        .await
        .unwrap();
    assert_eq!(
        (Execution.Usage.OwnTokens, Execution.Usage.ReservedTokens),
        (0, 100)
    );
    let Page = Store
        .AgentActivities("s", &Acceptance.AgentId, &Acceptance.ExecutionId, 0)
        .await
        .unwrap();
    assert_eq!(Page.Items[0].State, WorkflowActivityState::Running);
    assert!(Page.Items[0].Result.is_none());
    Journal
        .CommitModel(
            &Reservation,
            &ModelOutput {
                Message: TextMessage("Assistant", "short"),
                OutputTokens: 10,
            },
        )
        .await
        .unwrap();
}
#[tokio::test]
async fn EffectApprovalIsOwnedAndUnknownDispatchRequiresInvestigation() {
    let (Dir, Store, Acceptance) = Seed(&Snapshot()).await;
    let Journal = Store
        .AgentJournal(
            "s",
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let Call = ToolCall {
        Id: "c".into(),
        Name: "Write".into(),
        Arguments: json!({"Path":"hello.txt"}),
    };
    let Preview: ToolPreview = serde_json::from_value(Fixture("file preview")).unwrap();
    assert_eq!(
        Journal
            .BeginPreparedCall(
                &Call,
                &SideEffect::Idempotent,
                Some(&Preview),
                &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Call.Name)
            )
            .await
            .unwrap_err()
            .Code,
        "Approval.Required"
    );
    let Waiting = {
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
    let Approval = Pending(&Store, &Acceptance).await;
    assert_eq!(
        (
            Approval.AgentId.as_str(),
            Approval.ExecutionId.as_str(),
            Approval.Epoch
        ),
        (
            Acceptance.AgentId.as_str(),
            Acceptance.ExecutionId.as_str(),
            1
        )
    );
    assert!(
        Store
            .DecideAgentApproval(
                "other",
                &Acceptance.AgentId,
                &Acceptance.ExecutionId,
                &Approval.Id,
                &ApprovalDecision {
                    Answers: None,
                    Decision: "Approve".into(),
                    PreviewDigest: Some(Preview.Digest().into()),
                    Remember: None,
                },
                None,
            )
            .await
            .is_err()
    );
    assert_eq!(
        Store
            .DecideAgentApproval(
                "s",
                &Acceptance.AgentId,
                &Acceptance.ExecutionId,
                &Approval.Id,
                &ApprovalDecision {
                    Answers: None,
                    Decision: "Approve".into(),
                    PreviewDigest: Some("wrong").map(str::to_owned),
                    Remember: None,
                },
                None,
            )
            .await
            .unwrap_err()
            .Code,
        "Approval.PreviewMismatch"
    );
    Store
        .DecideAgentApproval(
            "s",
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            &Approval.Id,
            &ApprovalDecision {
                Answers: None,
                Decision: "Approve".into(),
                PreviewDigest: Some(Preview.Digest().into()),
                Remember: None,
            },
            None,
        )
        .await
        .unwrap();
    assert!(Waiting.await.unwrap().unwrap());
    assert!(
        Journal
            .BeginPreparedCall(
                &Call,
                &SideEffect::Idempotent,
                Some(&Preview),
                &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Call.Name)
            )
            .await
            .unwrap()
            .is_none()
    );
    Store.Recover().await.unwrap();
    assert_eq!(
        Store
            .AgentExecution("s", &Acceptance.AgentId, &Acceptance.ExecutionId)
            .await
            .unwrap()
            .State,
        AgentExecutionState::ReconcileRequired
    );
    let Result: ToolResult = serde_json::from_value(Fixture("file receipt")).unwrap();
    assert_eq!(
        Journal.RecordCallResult(&Result).await.unwrap_err().Code,
        "Agent.StaleExecution"
    );
    let Request = AgentReconcileRequest {
        ActivityId: "c".into(),
        Result: Result.clone(),
        Note: "Fixture verified committed file hash".into(),
    };
    assert!(
        Store
            .ReconcileAgentActivity(
                "other",
                &Acceptance.AgentId,
                &Acceptance.ExecutionId,
                &Request
            )
            .await
            .is_err()
    );
    let Operator: ExecutionActor = serde_json::from_value(json!({"Kind":"LocalOwner"})).unwrap();
    let Saved = ArmillaryStore::WithCommandActor(
        Operator.clone(),
        Store.ReconcileAgentActivity("s", &Acceptance.AgentId, &Acceptance.ExecutionId, &Request),
    )
    .await
    .unwrap();
    assert!(
        Store
            .Events("s", 0, 1000)
            .await
            .unwrap()
            .iter()
            .any(|Event| Event.Actor.as_ref() == Some(&Operator)
                && Event.Payload.to_string().contains(&Request.Note))
    );
    assert_eq!(Saved.ReconciliationNote, Some(Request.Note));
    assert_eq!(
        Store
            .AgentExecution("s", &Acceptance.AgentId, &Acceptance.ExecutionId)
            .await
            .unwrap()
            .State,
        AgentExecutionState::Interrupted
    );
    ReactivateForJournalTest(Dir.path(), &Acceptance).await;
    let Resumed = Store
        .AgentJournal(
            "s",
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        Resumed.SavedCall(&Call).await.unwrap(),
        Some(Result.clone())
    );
    Resumed.FinishCall(&Result).await.unwrap();
    assert_eq!(Resumed.Messages().await.unwrap().len(), 2);
}
#[tokio::test]
async fn UnconsumedApprovalExpiresOnRecoveryWithoutUnknownEffect() {
    let (_Dir, Store, Acceptance) = Seed(&Snapshot()).await;
    let Journal = Store
        .AgentJournal(
            "s",
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let Call = ToolCall {
        Id: "c".into(),
        Name: "Write".into(),
        Arguments: json!({}),
    };
    let Preview: ToolPreview = serde_json::from_value(Fixture("file preview")).unwrap();
    let Waiting = {
        let Journal = Journal.clone();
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
    let Approval = Pending(&Store, &Acceptance).await;
    Store.Recover().await.unwrap();
    assert!(Waiting.await.unwrap().is_err());
    assert_eq!(
        Store
            .AgentApproval(
                "s",
                &Acceptance.AgentId,
                &Acceptance.ExecutionId,
                &Approval.Id
            )
            .await
            .unwrap()
            .Status,
        "Expired"
    );
    assert_eq!(
        Store
            .AgentExecution("s", &Acceptance.AgentId, &Acceptance.ExecutionId)
            .await
            .unwrap()
            .State,
        AgentExecutionState::Interrupted
    );
}

#[tokio::test]
async fn SharedModelLoopUsesPrivateJournalAndReusesCommittedCompletion() {
    use ArmillaryServerPorts::{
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
        async fn Generate(
            &self,
            _Context: &SessionContext,
            Messages: &[Message],
            _Tools: &[ToolSpec],
            _Remaining: u64,
            _Events: &dyn EventSink,
        ) -> Result<ModelOutput> {
            let CallIndex = self.0.fetch_add(1, Ordering::SeqCst);
            let Message = if CallIndex == 0 {
                serde_json::from_value(json!({"Id":"model-call","Role":"Assistant","Blocks":[{"Kind":"ToolCall","ToolCall":{"Id":"Read","Name":"Read","Arguments":{}}}]})).unwrap()
            } else {
                assert_eq!(CallIndex, 1);
                assert!(Messages.iter().any(|Message| Message.Role == "Tool"));
                TextMessage("Assistant", "Task finished")
            };
            Ok(ModelOutput {
                Message,
                OutputTokens: 10,
            })
        }
    }
    struct Tools {
        Spec: ToolSpec,
        Calls: AtomicUsize,
    }
    #[async_trait]
    impl ToolHost for Tools {
        fn Describe(&self) -> Vec<ToolSpec> {
            vec![self.Spec.clone()]
        }
        fn Validate(&self, _Call: &ToolCall) -> Result<ToolSpec> {
            Ok(self.Spec.clone())
        }
        async fn Invoke(
            &self,
            _Context: &SessionContext,
            Call: &ToolCall,
            _Events: &dyn EventSink,
        ) -> Result<ToolResult> {
            self.Calls.fetch_add(1, Ordering::SeqCst);
            Ok(ToolResult {
                CallId: Call.Id.clone(),
                Name: Call.Name.clone(),
                Content: json!({"Text":"Fixture"}),
                IsError: false,
                Artifacts: vec![],
                Receipt: None,
                Skill: None,
            })
        }
    }
    let Snapshot = Snapshot();
    let (_Dir, Store, Acceptance) = Seed(&Snapshot).await;
    let Control = Arc::new(Control::default());
    let Journal = Store
        .AgentJournal(
            "s",
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            Control.Cancel.clone(),
        )
        .await
        .unwrap();
    let View = Store
        .AgentExecution("s", &Acceptance.AgentId, &Acceptance.ExecutionId)
        .await
        .unwrap();
    let Child =
        ArmillaryServerPorts::Agents::ChildSnapshot(&Snapshot, "research", &View.Budget).unwrap();
    // run_id is intentionally absent: the private loop must not create or transition a main Run.
    let Context = SessionContext {
        WorktreeId: None,
        ModelTools: Default::default(),
        GatewaySelection: None,
        ModelControls: None,
        SessionId: "s".into(),
        RunId: String::new(),
        WorkspaceId: "w".into(),
        Snapshot: Child,
        Control,
    };
    let FakeModel = Arc::new(Model(AtomicUsize::new(0)));
    let Tools = Arc::new(Tools {
        Spec: Snapshot.ToolDefinitions[0].clone(),
        Calls: AtomicUsize::new(0),
    });
    let Runtime = Runtime {
        Model: FakeModel.clone(),
        Tools: Tools.clone(),
        Hooks: std::sync::Arc::new(ArmillaryServerPorts::Hooks::NoHooks),
    };
    let Result = ArmillaryServerOrchestration::Execution(&Runtime)
        .RunAgent(&Context, Journal.as_ref(), 100)
        .await
        .unwrap();
    assert_eq!(Result["Text"], "Task finished");
    assert_eq!(Result["ChargedTokens"], 20);
    assert_eq!(
        ArmillaryServerOrchestration::Execution(&Runtime)
            .RunAgent(&Context, Journal.as_ref(), 100)
            .await
            .unwrap(),
        Result
    );
    assert_eq!(FakeModel.0.load(Ordering::SeqCst), 2);
    assert_eq!(Tools.Calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        Store
            .AgentActivities("s", &Acceptance.AgentId, &Acceptance.ExecutionId, 0)
            .await
            .unwrap()
            .Items
            .len(),
        3
    );
}

#[tokio::test]
async fn HooksRefuseAnAgentsCallAndGiveItAnotherTurn() {
    use ArmillaryServerPorts::{
        Control, EventSink, Fault,
        Hooks::{HookHost, HookVerdict},
        LanguageModel, Result, Runtime, SessionContext, ToolHost, ToolSpec,
    };
    use async_trait::async_trait;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    struct Model(AtomicUsize);
    #[async_trait]
    impl LanguageModel for Model {
        async fn Generate(
            &self,
            _Context: &SessionContext,
            Messages: &[Message],
            _Tools: &[ToolSpec],
            _Remaining: u64,
            _Events: &dyn EventSink,
        ) -> Result<ModelOutput> {
            let Message = match self.0.fetch_add(1, Ordering::SeqCst) {
                0 => serde_json::from_value(json!({"Id":"model-call","Role":"Assistant","Blocks":[{"Kind":"ToolCall","ToolCall":{"Id":"Read","Name":"Read","Arguments":{}}}]})).unwrap(),
                1 => TextMessage("Assistant", "First answer"),
                _ => {
                    let Last = Messages.last().unwrap();
                    assert_eq!(Last.Source.as_ref().unwrap().Kind, "Hook");
                    TextMessage("Assistant", "Second answer")
                }
            };
            Ok(ModelOutput {
                Message,
                OutputTokens: 10,
            })
        }
    }
    struct Tools(ToolSpec);
    #[async_trait]
    impl ToolHost for Tools {
        fn Describe(&self) -> Vec<ToolSpec> {
            vec![self.0.clone()]
        }
        fn Validate(&self, _Call: &ToolCall) -> Result<ToolSpec> {
            Ok(self.0.clone())
        }
        async fn Invoke(
            &self,
            _Context: &SessionContext,
            _Call: &ToolCall,
            _Events: &dyn EventSink,
        ) -> Result<ToolResult> {
            panic!("a refused call is never dispatched")
        }
    }
    struct Hooks;
    #[async_trait]
    impl HookHost for Hooks {
        async fn PreToolUse(&self, _: &SessionContext, _: &ToolCall) -> Result<HookVerdict> {
            Ok(HookVerdict::Refuse(Fault::New("Hook.Denied", "Not now")))
        }
        async fn PostToolUse(
            &self,
            _: &SessionContext,
            _: &ToolCall,
            _: &ToolResult,
        ) -> Result<Vec<HookNotice>> {
            panic!("a refused call has no postToolUse")
        }
        async fn Stop(
            &self,
            _: &SessionContext,
            Text: &str,
            Continuations: u64,
        ) -> Result<Vec<HookNotice>> {
            Ok(match (Text, Continuations) {
                ("First answer", 0) => vec![HookNotice {
                    Hook: "Guard.End".into(),
                    Message: "Check it again".into(),
                }],
                ("Second answer", 1) => vec![],
                Other => panic!("{Other:?}"),
            })
        }
    }
    let Snapshot = Snapshot();
    let (_Dir, Store, Acceptance) = Seed(&Snapshot).await;
    let Control = Arc::new(Control::default());
    let Journal = Store
        .AgentJournal(
            "s",
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            Control.Cancel.clone(),
        )
        .await
        .unwrap();
    let View = Store
        .AgentExecution("s", &Acceptance.AgentId, &Acceptance.ExecutionId)
        .await
        .unwrap();
    let Context = SessionContext {
        WorktreeId: None,
        ModelTools: Default::default(),
        GatewaySelection: None,
        ModelControls: None,
        SessionId: "s".into(),
        RunId: String::new(),
        WorkspaceId: "w".into(),
        Snapshot: ArmillaryServerPorts::Agents::ChildSnapshot(&Snapshot, "research", &View.Budget)
            .unwrap(),
        Control,
    };
    let Runtime = Runtime {
        Model: Arc::new(Model(AtomicUsize::new(0))),
        Tools: Arc::new(Tools(Snapshot.ToolDefinitions[0].clone())),
        Hooks: Arc::new(Hooks),
    };
    let Result = ArmillaryServerOrchestration::Execution(&Runtime)
        .RunAgent(&Context, Journal.as_ref(), 100)
        .await
        .unwrap();
    assert_eq!(Result["Text"], "Second answer");
    assert_eq!(Result["Turns"], 3);
}

#[tokio::test]
async fn BackupRestoresUnconfirmedSamplingAsAnInterruptedExecution() {
    let (Dir, Store, Acceptance) = Seed(&Snapshot()).await;
    let Journal = Store
        .AgentJournal(
            "s",
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    Journal.ReserveModel(123).await.unwrap();
    let Backup = Dir.path().join("journal-backup");
    Store.Backup(&Backup).await.unwrap();
    let RestoredPath = Dir.path().join("restored");
    Store::Restore(&Backup, &RestoredPath).await.unwrap();
    let Restored = Store::Open(&RestoredPath).await.unwrap();
    Restored.Recover().await.unwrap();
    let Execution = Restored
        .AgentExecution("s", &Acceptance.AgentId, &Acceptance.ExecutionId)
        .await
        .unwrap();
    assert_eq!(Execution.Usage.ReservedTokens, 123);
    assert_eq!(Execution.State, AgentExecutionState::Interrupted);
    let Activities = Restored
        .AgentActivities("s", &Acceptance.AgentId, &Acceptance.ExecutionId, 0)
        .await
        .unwrap();
    assert_eq!(Activities.Items.len(), 1);
    assert_eq!(
        Activities.Items[0].State,
        WorkflowActivityState::Interrupted
    );
    assert_eq!(Activities.Items[0].ReservedTokens, Some(123));
}

#[tokio::test]
async fn PausedExecutionResumesWhenItsSessionDoes() {
    let (_Dir, Store, Acceptance) = Seed(&Snapshot()).await;
    let Journal = Store
        .AgentJournal(
            "s",
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    Store
        .SetSessionState("s", SessionState::Pausing)
        .await
        .unwrap();
    let Waiting = tokio::spawn(async move { Journal.Checkpoint("turn").await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!Waiting.is_finished());
    Store
        .SetSessionState("s", SessionState::Active)
        .await
        .unwrap();
    // Well inside the timed recheck: the resume itself wakes the execution.
    tokio::time::timeout(Duration::from_millis(500), Waiting)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

fn RoleArchive() -> MemoryArchiveDefinition {
    serde_json::from_value(json!({"Id":"role","Revision":1,"Identity":{"Authority":"Fixture","SpaceId":"researcher"},"Scope":{"Kind":"AgentRole","Key":"researcher"},"WorkspaceIds":["w"],"MaxSourceBytes":65536,"MaxTotalBytes":1048576,"MaxVersions":100})).unwrap()
}
/// A Recipe that gates nothing, so only what a tool declares decides.
fn Ungated() -> SessionSnapshot {
    let mut Snapshot = Snapshot();
    Snapshot.Recipe.Permissions.RequireApproval = vec![];
    Snapshot
}
#[tokio::test]
async fn PrivateCaptureCollectsOnlyResultsOfToolsDeclaringCapture() {
    use ArmillaryServerPorts::ToolAttributeRules;
    let mut Snapshot = Ungated();
    let Role = Snapshot
        .AgentDefinitions
        .as_mut()
        .unwrap()
        .get_mut("research")
        .unwrap();
    Role.Definition.SourceMemory=Some(serde_json::from_value(json!({"Bindings":{"role":{"Archive":{"Id":"role","Revision":1},"Policy":{"Revision":1,"MaxRecordBytes":65536}}}})).unwrap());
    Role.MemoryArchives = Some(std::collections::BTreeMap::from([(
        "role".into(),
        RoleArchive(),
    )]));
    let (_Dir, Store, Acceptance) = Seed(&Snapshot).await;
    let Journal = Store
        .AgentJournal(
            "s",
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    // The declaration decides in both directions; the tool name decides nothing.
    for (Id, Attributes) in [
        (
            "quiet",
            ArmillaryServerPorts::ToolAttributePolicy::Plain("Read"),
        ),
        (
            "kept",
            ArmillaryServerPorts::ToolAttributePolicy::Plain("Read").Captured(),
        ),
    ] {
        let Call = ToolCall {
            Id: Id.into(),
            Name: "Read".into(),
            Arguments: json!({}),
        };
        let Result: ToolResult = serde_json::from_value(
            json!({"CallId":Id,"Name":"Read","Content":{"Text":Id},"IsError":false,"Artifacts":[]}),
        )
        .unwrap();
        assert!(
            Journal
                .BeginCall(&Call, &SideEffect::None, &Attributes)
                .await
                .unwrap()
                .is_none()
        );
        Journal.RecordCallResult(&Result).await.unwrap();
        Journal.FinishCall(&Result).await.unwrap();
    }
    let Calls: Vec<_> = Store
        .MemoryCaptures(&RoleArchive(), "w")
        .await
        .unwrap()
        .Items
        .into_iter()
        .filter_map(|Capture| Capture.Provenance.CallId)
        .collect();
    assert_eq!(Calls, ["kept"]);
}

#[tokio::test]
async fn DelegatedDispatchFollowsWhatTheToolDeclares() {
    use ArmillaryProtocol::{ToolApprovalKind, ToolScope};
    use ArmillaryServerPorts::ToolAttributeRules;
    let (_Dir, Store, Acceptance) = Seed(&Ungated()).await;
    let Journal = Store
        .AgentJournal(
            "s",
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let Call = |Id: &str| ToolCall {
        Id: Id.into(),
        Name: "Write".into(),
        Arguments: json!({"Path":"hello.txt"}),
    };
    let Effect = SideEffect::Idempotent;
    // An effect recorded only by its caller waits for a preview and an approval.
    let Plain = ArmillaryServerPorts::ToolAttributePolicy::Plain("Write");
    assert_eq!(
        Journal
            .BeginCall(&Call("plain"), &Effect, &Plain)
            .await
            .unwrap_err()
            .Code,
        "Agent.Preview"
    );
    assert_eq!(
        Journal
            .Approval(
                &Call("plain"),
                None,
                &Plain,
                None,
                &CancellationToken::new()
            )
            .await
            .unwrap_err()
            .Code,
        "Agent.Preview"
    );
    let Preview: ToolPreview = serde_json::from_value(Fixture("file preview")).unwrap();
    assert_eq!(
        Journal
            .BeginPreparedCall(&Call("plain"), &Effect, Some(&Preview), &Plain)
            .await
            .unwrap_err()
            .Code,
        "Approval.Required"
    );
    // A tool that records its own calls dispatches its effect directly.
    let Recorded = Plain.clone().SelfRecorded();
    assert!(
        Journal
            .BeginCall(&Call("recorded"), &Effect, &Recorded)
            .await
            .unwrap()
            .is_none()
    );
    // A tool that acts on main-Session state never reaches a delegated dispatch.
    let Main = ArmillaryServerPorts::ToolAttributePolicy::Declared(
        "skill",
        ToolApprovalKind::Never,
        ToolScope::Main,
    );
    assert_eq!(
        Journal
            .BeginCall(&Call("main"), &SideEffect::None, &Main)
            .await
            .unwrap_err()
            .Code,
        "Agent.Permission"
    );
    assert_eq!(
        Journal
            .Approval(&Call("main"), None, &Main, None, &CancellationToken::new())
            .await
            .unwrap_err()
            .Code,
        "Agent.Permission"
    );
}
fn Compacting() -> SessionSnapshot {
    let mut Value = serde_json::to_value(Snapshot()).unwrap();
    Value["Recipe"]["Prompts"]["Compact"] =
        json!({"Mode":"Reference","Reference":{"Id":"Summary"}});
    Value["Recipe"]["Compaction"] = json!({"KeepRecentRounds":1,"MaxSummaryTokens":256,"Automatic":{"HeadroomTokens":1024,"MaxAttemptsPerRun":2,"MaxConsecutiveFailures":2}});
    Value["Prompts"]["Compact"] = json!({"Reference":{"Id":"Summary","Revision":1},"Sha256":ArmillaryServerPorts::Digest(b"Summarize"),"Content":"Summarize","Variables":{}});
    serde_json::from_value(Value).unwrap()
}
fn Measured(Input: u64) -> Value {
    json!({"RequestId":"r","Binding":{"Id":"Model","Revision":1},"Source":"Utf8Estimate","InputTokens":Input,"ReservedOutputTokens":2048,"ConfiguredContextTokens":32768,"EffectiveContextTokens":32768,"RemainingInputTokens":32768 - Input - 2048,"Fits":true})
}
#[tokio::test]
async fn AgentCompactionProjectsItsSummaryAndChargesWithoutATurn() {
    let (_Dir, Store, Acceptance) = Seed(&Compacting()).await;
    let Journal = Store
        .AgentJournal(
            "s",
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    for Text in ["First answer", "Second answer"] {
        let Reservation = Journal.ReserveModel(100).await.unwrap();
        Journal
            .CommitModel(
                &Reservation,
                &ModelOutput {
                    Message: TextMessage("Assistant", Text),
                    OutputTokens: 10,
                },
            )
            .await
            .unwrap();
    }
    let Source = Journal.Messages().await.unwrap();
    assert_eq!(Source.len(), 3);
    let Digest = ArmillaryServerPorts::Compaction::SourceDigest(&Source);
    let Summary = Journal
        .ReserveSampling(ArmillaryServerPorts::SamplingKind::Summary, 200)
        .await
        .unwrap();
    Journal
        .CommitSampling(
            &Summary,
            &ModelOutput {
                Message: TextMessage("Assistant", "The task and its first answer"),
                OutputTokens: 30,
            },
        )
        .await
        .unwrap();
    let Attempt: AutomaticCompactionAttempt = serde_json::from_value(json!({"Id":"attempt","SessionId":"s","RunId":Acceptance.ExecutionId,"SourceDigest":Digest,"State":"Started","InputTokens":30000,"ThresholdTokens":29000,"ReservedOutputTokens":200,"ChargedOutputTokens":200,"WindowTokens":32768,"WindowSource":"Agent"})).unwrap();
    assert!(Journal.BeginAutomaticCompaction(&Attempt).await.unwrap());
    let Checkpoint: ContextCompaction = serde_json::from_value(json!({"Id":"checkpoint","SessionId":"s","RunId":Acceptance.ExecutionId,"ThroughMessageId":Source[1].Id,"SourceDigest":Digest,"Summary":"The task and its first answer","Prompt":{"Id":"Summary","Revision":1},"PromptDigest":ArmillaryServerPorts::Digest(b"Summarize"),"Before":Measured(30000),"After":Measured(2000),"SummarizedMessages":2,"RetainedMessages":1,"SummaryOutputTokens":30,"Trigger":"Automatic"})).unwrap();
    Journal
        .CommitAutomaticCompaction("attempt", &Checkpoint)
        .await
        .unwrap();
    let Projected = Journal.Messages().await.unwrap();
    assert_eq!(
        Projected
            .iter()
            .map(|Message| Message.Id.as_str())
            .collect::<Vec<_>>(),
        ["compaction:checkpoint", Source[2].Id.as_str()]
    );
    // The checkpoint summarized a projection that no longer exists.
    let mut Repeated = Attempt.clone();
    Repeated.Id = "again".into();
    assert_eq!(
        Journal
            .BeginAutomaticCompaction(&Repeated)
            .await
            .unwrap_err()
            .Code,
        "Compaction.Stale"
    );
    let View = Store
        .AgentExecution("s", &Acceptance.AgentId, &Acceptance.ExecutionId)
        .await
        .unwrap();
    assert_eq!((View.Usage.Turns, View.Usage.OwnTokens), (2, 50));
    assert_eq!(
        View.Compaction.map(|Checkpoint| Checkpoint.Id),
        Some("checkpoint".into())
    );
}
#[tokio::test]
async fn AgentLoopCompactsAtItsTriggerAndContinuesFromTheSummary() {
    use ArmillaryServerPorts::{
        Control, EventSink, LanguageModel, Result, Runtime, SessionContext, ToolHost, ToolSpec,
    };
    use async_trait::async_trait;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    const Summary: &str = "The task and the first read";
    struct Model(AtomicUsize);
    #[async_trait]
    impl LanguageModel for Model {
        async fn MeasureContext(
            &self,
            _Context: &SessionContext,
            Messages: &[Message],
            Toolset: &[ToolSpec],
            _Remaining: u64,
        ) -> Result<ContextMeasurement> {
            let Summarized = Messages.iter().any(|Message| {
                Message
                    .Blocks
                    .iter()
                    .any(|Block| Block.Text.as_deref() == Some(Summary))
            });
            let Reads = Messages
                .iter()
                .filter(|Message| Message.Role == "Tool")
                .count();
            let Input = if !Toolset.is_empty() && !Summarized && Reads >= 2 {
                30_000
            } else {
                2_000
            };
            Ok(serde_json::from_value(Measured(Input)).unwrap())
        }
        async fn Generate(
            &self,
            _Context: &SessionContext,
            Messages: &[Message],
            Toolset: &[ToolSpec],
            _Remaining: u64,
            _Events: &dyn EventSink,
        ) -> Result<ModelOutput> {
            self.0.fetch_add(1, Ordering::SeqCst);
            let Reads = Messages
                .iter()
                .filter(|Message| Message.Role == "Tool")
                .count();
            let Message = if Toolset.is_empty() {
                TextMessage("Assistant", Summary)
            } else if Messages[0].Id.starts_with("compaction:") {
                TextMessage("Assistant", "Task finished")
            } else {
                serde_json::from_value(json!({"Id":format!("read-{Reads}"),"Role":"Assistant","Blocks":[{"Kind":"ToolCall","ToolCall":{"Id":format!("read{Reads}"),"Name":"Read","Arguments":{}}}]})).unwrap()
            };
            Ok(ModelOutput {
                Message,
                OutputTokens: 10,
            })
        }
    }
    struct Tools(ToolSpec);
    #[async_trait]
    impl ToolHost for Tools {
        fn Describe(&self) -> Vec<ToolSpec> {
            vec![self.0.clone()]
        }
        fn Validate(&self, _Call: &ToolCall) -> Result<ToolSpec> {
            Ok(self.0.clone())
        }
        async fn Invoke(
            &self,
            _Context: &SessionContext,
            Call: &ToolCall,
            _Events: &dyn EventSink,
        ) -> Result<ToolResult> {
            Ok(ToolResult {
                CallId: Call.Id.clone(),
                Name: Call.Name.clone(),
                Content: json!({"Text":"Fixture"}),
                IsError: false,
                Artifacts: vec![],
                Receipt: None,
                Skill: None,
            })
        }
    }
    let Snapshot = Compacting();
    let (_Dir, Store, Acceptance) = Seed(&Snapshot).await;
    let Control = Arc::new(Control::default());
    let Journal = Store
        .AgentJournal(
            "s",
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            Control.Cancel.clone(),
        )
        .await
        .unwrap();
    let View = Store
        .AgentExecution("s", &Acceptance.AgentId, &Acceptance.ExecutionId)
        .await
        .unwrap();
    let Child =
        ArmillaryServerPorts::Agents::ChildSnapshot(&Snapshot, "research", &View.Budget).unwrap();
    assert!(Child.Prompts.contains_key("Compact"));
    let Context = SessionContext {
        WorktreeId: None,
        ModelTools: Default::default(),
        GatewaySelection: None,
        ModelControls: None,
        SessionId: "s".into(),
        RunId: Acceptance.ExecutionId.clone(),
        WorkspaceId: "w".into(),
        Snapshot: Child,
        Control,
    };
    let FakeModel = Arc::new(Model(AtomicUsize::new(0)));
    let Runtime = Runtime {
        Model: FakeModel.clone(),
        Tools: Arc::new(Tools(Snapshot.ToolDefinitions[0].clone())),
        Hooks: std::sync::Arc::new(ArmillaryServerPorts::Hooks::NoHooks),
    };
    let Result = ArmillaryServerOrchestration::Execution(&Runtime)
        .RunAgent(&Context, Journal.as_ref(), 100)
        .await
        .unwrap();
    assert_eq!(Result["Text"], "Task finished");
    // Two reads, one summary and the final answer; the summary is charged without a turn.
    assert_eq!(FakeModel.0.load(Ordering::SeqCst), 4);
    assert_eq!(
        (Result["Turns"].as_u64(), Result["ChargedTokens"].as_u64()),
        (Some(3), Some(40))
    );
    let Projected = Journal.Messages().await.unwrap();
    assert!(Projected[0].Id.starts_with("compaction:"));
    assert_eq!(Projected.len(), 4);
}

#[tokio::test]
async fn ParkedAgentFencesTheOldWorkerAndKeepsTheOriginalDeadlineAndDecision() {
    use ArmillaryServerPorts::{Control, SessionContext};
    for Stop in [false, true] {
        let Snap = Snapshot();
        let (_Dir, Store, Acceptance) = Seed(&Snap).await;
        let (Agent, Execution) = (&Acceptance.AgentId, &Acceptance.ExecutionId);
        let Original = Store.AgentExecution("s", Agent, Execution).await.unwrap();
        let Ctx = SessionContext {
            SessionId: "s".into(),
            RunId: String::new(),
            WorkspaceId: "w".into(),
            WorktreeId: None,
            Snapshot: ArmillaryServerPorts::Agents::ChildSnapshot(
                &Snap,
                "research",
                &Original.Budget,
            )
            .unwrap(),
            Control: std::sync::Arc::new(Control::default()),
            ModelTools: Default::default(),
            GatewaySelection: None,
            ModelControls: None,
        };
        let Journal = Store
            .AgentJournal("s", Agent, Execution, CancellationToken::new())
            .await
            .unwrap();
        let Call = ToolCall {
            Id: "c".into(),
            Name: "Write".into(),
            Arguments: json!({"Path":"hello.txt"}),
        };
        let Preview: ToolPreview = serde_json::from_value(Fixture("file preview")).unwrap();
        let Waiting = {
            let (J, C, Ctx, P) = (Journal.clone(), Call.clone(), Ctx.clone(), Preview.clone());
            tokio::spawn(async move {
                J.ApprovalForTurn(
                    &Ctx,
                    std::slice::from_ref(&C),
                    &C,
                    Some(&P),
                    &ArmillaryServerPorts::ToolAttributePolicy::Plain("Write"),
                    Default::default(),
                )
                .await
            })
        };
        let First = Pending(&Store, &Acceptance).await;
        Waiting.abort();
        let _ = Waiting.await;
        if Stop {
            Store.RequestAgentStop("s", Agent, "Stop").await.unwrap();
        }
        Store.Recover().await.unwrap();
        let Recovered = Store.AgentExecution("s", Agent, Execution).await.unwrap();
        assert_eq!(Recovered.DeadlineAt, Original.DeadlineAt);
        if Stop {
            assert_eq!(Recovered.State, AgentExecutionState::Cancelled);
            assert_eq!(
                Store
                    .AgentApproval("s", Agent, Execution, &First.Id)
                    .await
                    .unwrap()
                    .Status,
                "Expired"
            );
            continue;
        }
        assert_eq!(Recovered.State, AgentExecutionState::Queued);
        assert!(Journal.ParkedToolTurn().await.is_err());
        Store
            .ClaimAgentExecution("s", Agent, Execution)
            .await
            .unwrap();
        let Current = Store
            .AgentJournal("s", Agent, Execution, CancellationToken::new())
            .await
            .unwrap();
        let ArmillaryServerPorts::ParkedToolTurn {
            Calls,
            WaitingCall: Id,
            ..
        } = Current.ParkedToolTurn().await.unwrap().unwrap();
        assert_eq!(Calls, vec![Call.clone()]);
        assert_eq!(Id, Call.Id);
        let Decision = Store
            .DecideAgentApproval(
                "s",
                Agent,
                Execution,
                &First.Id,
                &ApprovalDecision {
                    Answers: None,
                    Decision: "Approve".into(),
                    PreviewDigest: Some(Preview.Digest().to_owned()),
                    Remember: None,
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(Decision.Epoch, First.Epoch + 1);
        assert!(
            Current
                .ApprovalForTurn(
                    &Ctx,
                    &Calls,
                    &Call,
                    Some(&Preview),
                    &ArmillaryServerPorts::ToolAttributePolicy::Plain("Write"),
                    Default::default()
                )
                .await
                .unwrap()
        );
        let mut Drifted = Fixture("file preview");
        let SourceHash = ArmillaryServerPorts::Digest(b"existing content");
        Drifted["FileChange"]["BeforeVersion"] = json!(SourceHash);
        Drifted["FileChange"]["BeforeSha256"] = json!(SourceHash);
        Drifted["FileChange"]["BeforeSize"] = json!("16");
        Drifted["FileChange"]["Operation"] = json!("Replace");
        Drifted["Digest"] = json!(ArmillaryServerPorts::Digest(
            &ArmillaryServerPorts::StableJson::ToVec(&Drifted["FileChange"]).unwrap()
        ));
        let Preview: ToolPreview = serde_json::from_value(Drifted).unwrap();
        let Review = {
            let (J, C, Ctx, Preview) =
                (Current.clone(), Call.clone(), Ctx.clone(), Preview.clone());
            tokio::spawn(async move {
                J.ApprovalForTurn(
                    &Ctx,
                    std::slice::from_ref(&C),
                    &C,
                    Some(&Preview),
                    &ArmillaryServerPorts::ToolAttributePolicy::Plain("Write"),
                    Default::default(),
                )
                .await
            })
        };
        let Fresh = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let Item = Pending(&Store, &Acceptance).await;
                if Item.Id != First.Id {
                    break Item;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(Fresh.Status, "Pending");
        assert_eq!(
            Store
                .AgentApproval("s", Agent, Execution, &First.Id)
                .await
                .unwrap()
                .Status,
            "Expired"
        );
        Store
            .DecideAgentApproval(
                "s",
                Agent,
                Execution,
                &Fresh.Id,
                &ApprovalDecision {
                    Answers: None,
                    Decision: "Approve".into(),
                    PreviewDigest: Some(Preview.Digest().to_owned()),
                    Remember: None,
                },
                None,
            )
            .await
            .unwrap();
        assert!(Review.await.unwrap().unwrap());
        Current
            .BeginPreparedCall(
                &Call,
                &SideEffect::Idempotent,
                Some(&Preview),
                &ArmillaryServerPorts::ToolAttributePolicy::Plain("Write"),
            )
            .await
            .unwrap();
        Store.Recover().await.unwrap();
        assert_eq!(
            Store
                .AgentExecution("s", Agent, Execution)
                .await
                .unwrap()
                .State,
            AgentExecutionState::ReconcileRequired
        );
    }
}
