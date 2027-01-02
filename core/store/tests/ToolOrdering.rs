use ArmillaryProtocol::*;
use ArmillaryServerPorts::{
    Control, EventSink, Fault, LanguageModel, ModelOutput, Result, Runtime, SessionContext,
    TextMessage, ToolHost, ToolJournal, TranscriptJournal,
};
use ArmillaryStore::Store;
use async_trait::async_trait;
use serde_json::json;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::sync::{Barrier, Semaphore};

fn Call(Id: &str, Name: &str, Mode: &str) -> ToolCall {
    ToolCall {
        Id: Id.into(),
        Name: Name.into(),
        Arguments: json!({"Mode":Mode}),
    }
}
fn Result(Call: &ToolCall) -> ToolResult {
    ToolResult {
        Skill: None,
        CallId: Call.Id.clone(),
        Name: Call.Name.clone(),
        Content: json!({}),
        IsError: false,
        Artifacts: vec![],
        Receipt: None,
    }
}
fn Assistant(Calls: Vec<ToolCall>) -> Message {
    let mut Message = TextMessage("Assistant", "Tools");
    Message.Blocks = Calls
        .into_iter()
        .map(|Call| ContentBlock {
            Kind: "ToolCall".into(),
            ToolCall: Some(Call),
            Text: None,
            ToolResult: None,
            Artifact: None,
            NativeTool: None,
        })
        .collect();
    Message
}
struct Model {
    Turns: Vec<Vec<ToolCall>>,
    Next: AtomicUsize,
}
#[async_trait]
impl LanguageModel for Model {
    async fn Generate(
        &self,
        _: &SessionContext,
        _: &[Message],
        _: &[ToolDefinition],
        _: u64,
        _: &dyn EventSink,
    ) -> Result<ModelOutput> {
        let Turn = self.Next.fetch_add(1, Ordering::SeqCst);
        Ok(ModelOutput {
            Message: self
                .Turns
                .get(Turn)
                .map(|Calls| Assistant(Calls.clone()))
                .unwrap_or_else(|| TextMessage("Assistant", "Done")),
            OutputTokens: 1,
        })
    }
}
struct Tools {
    Log: Mutex<Vec<String>>,
    Active: AtomicUsize,
    Maximum: AtomicUsize,
    Value: AtomicUsize,
    Changed: AtomicBool,
    Entered: Semaphore,
    Eight: Barrier,
    CloseStore: Mutex<Option<Store>>,
}
impl Default for Tools {
    fn default() -> Self {
        Self {
            Log: Mutex::new(vec![]),
            Active: AtomicUsize::new(0),
            Maximum: AtomicUsize::new(0),
            Value: AtomicUsize::new(0),
            Changed: AtomicBool::new(false),
            Entered: Semaphore::new(0),
            Eight: Barrier::new(8),
            CloseStore: Mutex::new(None),
        }
    }
}
#[async_trait]
impl ToolHost for Tools {
    async fn Prepare(&self, _: &SessionContext, Call: &ToolCall) -> Result<Option<ToolPreview>> {
        if Call.Arguments["Mode"] == "Message" {
            let Phone = PhonePlan {
                PhoneId: "a".repeat(64),
                Package: "example.chat".into(),
                Action: PhoneAction::SendMessage,
                BindingDigest: "b".repeat(64),
                BindingRevision: Some(1),
                ReviewId: Some("01234567-0123-4567-89ab-0123456789ab".into()),
            };
            return Ok(Some(ToolPreview::Phone(PhoneToolPreview {
                Kind: "Phone".into(),
                Digest: ArmillaryServerPorts::StableJson::Digest(&json!(Phone)),
                Phone,
            })));
        }
        Ok((Call.Arguments["Mode"]=="Prepared").then(||ArmillaryServerPorts::FilePreview(FileChangePreview{
            Path:"proof.txt".into(),Operation:"Create".into(),BeforeVersion:"Missing".into(),BeforeSha256:String::new(),AfterSha256:ArmillaryServerPorts::Digest(b"proof"),BeforeSize:"0".into(),AfterSize:"5".into(),Diff:"--- /dev/null\n+++ b/proof.txt\n@@ -0,0 +1,1 @@\n+proof\n\\ No newline at end of file\n".into()
        })))
    }
    async fn InvokePrepared(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
        Events: &dyn EventSink,
    ) -> Result<ToolResult> {
        let mut Result = self.Invoke(Context, Call, Events).await?;
        if let Some(Preview @ ToolPreview::Phone(_)) = Preview {
            Result.Receipt = Some(EffectReceipt::Phone(PhoneEffectReceipt {
                Kind: "Phone".into(),
                Phone: PhoneReceipt {
                    Preview: Preview.clone(),
                    Applied: true,
                    Verified: true,
                },
            }));
        } else if let Some(Preview) = Preview {
            Result.Receipt = Some(
                FileChangeReceipt {
                    Preview: Preview.clone(),
                    AfterVersion: "a".repeat(64),
                    Outcome: "Applied".into(),
                }
                .into(),
            );
        }
        Ok(Result)
    }
    fn Describe(&self) -> Vec<ToolDefinition> {
        ["Read", "Set", "Effect", "ScreenDelete"]
            .map(|Name| ToolDefinition {
                Freeform: None,
                Attributes: ArmillaryServerPorts::ToolAttributePolicy::Plain(Name),
                Name: Name.into(),
                Description: Name.into(),
                InputSchema: json!({"type":"object"}),
                OutputSchema: json!({}),
                ImplementationDigest: if self.Changed.load(Ordering::SeqCst) {
                    "changed"
                } else {
                    "pinned"
                }
                .into(),
                SideEffect: match Name {
                    "Set" => SideEffect::Idempotent,
                    "Effect" | "ScreenDelete" => SideEffect::Reconcile,
                    _ => SideEffect::None,
                },
            })
            .into()
    }
    fn Validate(&self, Call: &ToolCall) -> Result<ToolDefinition> {
        if Call.Arguments["Mode"] == "Invalid" {
            return Err(Fault::New("Tool.InvalidArguments", "Invalid fixture input"));
        }
        self.Describe()
            .into_iter()
            .find(|Definition| Definition.Name == Call.Name)
            .ok_or_else(|| Fault::New("Tool.Unknown", "Unknown fixture"))
    }
    async fn Invoke(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        _: &dyn EventSink,
    ) -> Result<ToolResult> {
        self.Log.lock().unwrap().push(format!("start:{}", Call.Id));
        let Active = self.Active.fetch_add(1, Ordering::SeqCst) + 1;
        self.Maximum.fetch_max(Active, Ordering::SeqCst);
        self.Entered.add_permits(1);
        if Call.Arguments["Mode"] == "barrier" {
            self.Eight.wait().await;
        }
        if Call.Arguments["Mode"] == "hang" {
            std::future::pending::<()>().await;
        }
        if Call.Arguments["Mode"] == "Unknown" {
            return Err(Fault::New("Fixture.LostResponse", "Effect result unknown"));
        }
        if Call.Name != "Read" {
            self.Value.fetch_add(1, Ordering::SeqCst);
        }
        let mut Response = Result(Call);
        Response.Content = json!({"Value":self.Value.load(Ordering::SeqCst)});
        if Call.Arguments["Mode"] == "wrong_id" {
            Response.CallId = "Later".into();
        }
        if Call.Arguments["Mode"] == "wrong_name" {
            Response.Name = "Other".into();
        }
        if Call.Arguments["Mode"] == "Cancel" {
            Context.Control.Cancel.cancel();
        }
        if Call.Arguments["Mode"] == "storage_failure" {
            let Store = self.CloseStore.lock().unwrap().clone().unwrap();
            Store.Close().await;
        }
        self.Active.fetch_sub(1, Ordering::SeqCst);
        self.Log.lock().unwrap().push(format!("end:{}", Call.Id));
        Ok(Response)
    }
}
struct Harness {
    _Dir: tempfile::TempDir,
    Store: Store,
    Context: SessionContext,
}
impl Harness {
    async fn New(Tools: &Tools, Approve: bool) -> Self {
        let Dir = tempfile::tempdir().unwrap();
        let Store = Store::Open(Dir.path()).await.unwrap();
        let Snapshot: SessionSnapshot = serde_json::from_value(json!({
            "Recipe":{"Id":"Recipe","Revision":1,"ModelRoute":{"Id":"Model"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["Read","Set","Effect","ScreenDelete"],"RequireApproval":if Approve {vec!["Read","Set","Effect","ScreenDelete"]} else {vec![]}},"Budget":{"MaxTurns":4,"MaxOutputTokens":1024,"TimeoutSeconds":10}},
            "Binding":{"Id":"Model","Revision":1,"Instance":{"Id":"Instance"},"ProviderModel":"Fixture","ContextTokens":8192,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}},
            "Instance":{"Id":"Instance","Revision":1,"Driver":"vLLM","Endpoint":"http://127.0.0.1:1","ResourceGroup":"g","MaxConcurrency":1,"Parameters":{"ContextMeter":"Utf8Estimate"}},"Prompts":{},"ToolDefinitions":Tools.Describe()
        })).unwrap();
        Store
            .CreateSession(
                "s",
                "w",
                &Snapshot,
                &ArmillaryStore::SessionTerms::Persistent(),
            )
            .await
            .unwrap();
        let (Run, _) = Store
            .AcceptRun(
                "s",
                "k",
                &RunRequest {
                    TimeZone: None,
                    CompactionWindow: None,
                    Controls: None,
                    Compaction: None,
                    Skill: None,
                    Workflow: None,
                    Input: "test".into(),
                    AttemptOf: None,
                    Driven: None,
                    Attachments: None,
                },
            )
            .await
            .unwrap();
        Self {
            _Dir: Dir,
            Store,
            Context: SessionContext {
                WorktreeId: None,
                ModelTools: Default::default(),
                GatewaySelection: None,
                ModelControls: None,
                SessionId: "s".into(),
                RunId: Run.Id,
                WorkspaceId: "w".into(),
                Snapshot,
                Control: Arc::new(Control::default()),
            },
        }
    }
    fn Start(
        &self,
        Tools: Arc<Tools>,
        Turns: Vec<Vec<ToolCall>>,
    ) -> tokio::task::JoinHandle<Result<()>> {
        let Runtime = Runtime {
            Tools,
            Model: Arc::new(Model {
                Turns,
                Next: AtomicUsize::new(0),
            }),
            Hooks: std::sync::Arc::new(ArmillaryServerPorts::Hooks::NoHooks),
        };
        let Context = self.Context.clone();
        let Journal = self.Store.Journal("s", &Context.RunId);
        tokio::spawn(async move {
            ArmillaryServerOrchestration::Execution(&Runtime)
                .Run(Context, Journal)
                .await
        })
    }
    async fn Results(&self) -> Vec<ToolResult> {
        self.Store
            .Journal("s", &self.Context.RunId)
            .Messages()
            .await
            .unwrap()
            .into_iter()
            .flat_map(|Message| Message.Blocks)
            .filter_map(|Block| Block.ToolResult)
            .collect()
    }
    async fn Approval(&self, Id: &str) -> ApprovalView {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let Approvals: Vec<ApprovalView> = serde_json::from_value(
                    self.Store.Snapshot("s").await.unwrap()["Approvals"].clone(),
                )
                .unwrap();
                if let Some(Approval) = Approvals
                    .into_iter()
                    .find(|Approval| Approval.Call.Id == Id && Approval.Status == "Pending")
                {
                    return Approval;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap()
    }
}

#[tokio::test]
async fn ReadsAreBoundedAndEffectBarriersPreserveObservableOrder() {
    let Tools = Arc::new(Tools::default());
    let Harness = Harness::New(&Tools, false).await;
    let mut Calls: Vec<_> = (0..16)
        .map(|Index| Call(&format!("r{Index}"), "Read", "barrier"))
        .collect();
    Calls.extend([
        Call("set", "Set", "Ok"),
        Call("Effect", "Effect", "Ok"),
        Call("last1", "Read", "Ok"),
        Call("last2", "Read", "Ok"),
    ]);
    Harness
        .Start(Tools.clone(), vec![Calls.clone()])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Tools.Maximum.load(Ordering::SeqCst), 8);
    let Log = Tools.Log.lock().unwrap().clone();
    let Position = |Name: &str| Log.iter().position(|Entry| Entry == Name).unwrap();
    for Index in 0..16 {
        assert!(Position(&format!("end:r{Index}")) < Position("start:set"));
    }
    assert!(Position("end:set") < Position("start:Effect"));
    assert!(Position("end:Effect") < Position("start:last1"));
    let Results = Harness.Results().await;
    assert_eq!(
        Results
            .iter()
            .map(|Result| &Result.CallId)
            .collect::<Vec<_>>(),
        Calls.iter().map(|Call| &Call.Id).collect::<Vec<_>>()
    );
    assert_eq!(Results.last().unwrap().Content["Value"], 2);
}

#[tokio::test]
async fn UnknownOrMisassociatedEffectStopsFollowingDispatch() {
    for Mode in ["Unknown", "wrong_id", "wrong_name"] {
        let Tools = Arc::new(Tools::default());
        let Harness = Harness::New(&Tools, false).await;
        let Error = Harness
            .Start(
                Tools.clone(),
                vec![vec![
                    Call("First", "Effect", Mode),
                    Call("Later", "Set", "Ok"),
                ]],
            )
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(Error.Code, "Tool.EffectUnknown");
        assert_eq!(
            Harness
                .Store
                .Run(&Harness.Context.RunId)
                .await
                .unwrap()
                .State,
            RunState::ReconcileRequired
        );
        assert!(!Tools.Log.lock().unwrap().contains(&"start:Later".into()));
        assert!(Harness.Results().await.is_empty());
    }
}

#[tokio::test]
async fn CancellationStopsTheNextBarrierAfterAConfirmedEffect() {
    let Tools = Arc::new(Tools::default());
    let Harness = Harness::New(&Tools, false).await;
    assert_eq!(
        Harness
            .Start(
                Tools.clone(),
                vec![vec![
                    Call("First", "Effect", "Cancel"),
                    Call("Later", "Set", "Ok")
                ]]
            )
            .await
            .unwrap()
            .unwrap_err()
            .Code,
        "Run.Cancelled"
    );
    assert_eq!(
        Harness
            .Store
            .Run(&Harness.Context.RunId)
            .await
            .unwrap()
            .State,
        RunState::Cancelled
    );
    let Results = Harness.Results().await;
    assert!(!Results[0].IsError);
    assert!(Results[1].IsError);
    assert!(!Tools.Log.lock().unwrap().contains(&"start:Later".into()));
}

#[tokio::test]
async fn ApprovalDoesNotAuthorizeAChangedDefinitionOrCancelledRun() {
    for Cancel in [false, true] {
        let Tools = Arc::new(Tools::default());
        let Harness = Harness::New(&Tools, true).await;
        let Task = Harness.Start(Tools.clone(), vec![vec![Call("Read", "Read", "Ok")]]);
        let Approval = Harness.Approval("Read").await;
        if Cancel {
            Harness.Context.Control.Cancel.cancel();
        } else {
            Tools.Changed.store(true, Ordering::SeqCst);
            Harness
                .Store
                .DecideApproval(&Approval.Id, "Approve")
                .await
                .unwrap();
        }
        let Outcome = Task.await.unwrap();
        if Cancel {
            assert_eq!(Outcome.unwrap_err().Code, "Run.Cancelled");
        } else {
            Outcome.unwrap();
            assert_eq!(
                Harness.Results().await[0].Content["Error"]["Code"],
                "Tool.DefinitionChanged"
            );
        }
        assert!(Tools.Log.lock().unwrap().is_empty());
        assert!(
            Harness
                .Store
                .Events("s", 0, 128)
                .await
                .unwrap()
                .iter()
                .all(|Event| Event.Type != "Tool.Intent")
        );
        if Cancel {
            assert_eq!(
                Harness
                    .Store
                    .DecideApproval(&Approval.Id, "Approve")
                    .await
                    .unwrap_err()
                    .Code,
                "Approval.Expired"
            );
        }
    }
}

#[tokio::test]
async fn RejectedApprovalIsDurableWhileASiblingIsPending() {
    let Tools = Arc::new(Tools::default());
    let Harness = Harness::New(&Tools, true).await;
    let Task = Harness.Start(
        Tools.clone(),
        vec![vec![
            Call("slow", "Read", "hang"),
            Call("Denied", "Read", "Ok"),
        ]],
    );
    Harness
        .Store
        .DecideApproval(&Harness.Approval("slow").await.Id, "Approve")
        .await
        .unwrap();
    Harness
        .Store
        .DecideApproval(&Harness.Approval("Denied").await.Id, "Deny")
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), Tools.Entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    assert!(Harness.Results().await.is_empty());
    let Events = Harness.Store.Events("s", 0, 128).await.unwrap();
    assert!(
        Events
            .iter()
            .any(|Event| Event.Type == "Tool.Result" && Event.Payload["CallId"] == "Denied")
    );
    assert!(
        !Events
            .iter()
            .any(|Event| Event.Type == "Tool.Intent" && Event.Payload["Call"]["Id"] == "Denied")
    );
    Task.abort();
    let _ = Task.await;
    Harness.Store.Recover().await.unwrap();
    let Results = Harness.Results().await;
    assert_eq!(
        Results
            .iter()
            .map(|Result| Result.CallId.as_str())
            .collect::<Vec<_>>(),
        ["slow", "Denied"]
    );
    assert_eq!(Results[1].Content["Error"]["Code"], "Permission.Denied");
    assert!(!Tools.Log.lock().unwrap().contains(&"start:Denied".into()));
}

#[tokio::test]
async fn RepeatedCallIdsAcrossTurnsFailBeforeTheRepeatedMessage() {
    let Tools = Arc::new(Tools::default());
    let Harness = Harness::New(&Tools, false).await;
    let Repeated = Call("reused", "Set", "Ok");
    assert_eq!(
        Harness
            .Start(Tools.clone(), vec![vec![Repeated.clone()], vec![Repeated]])
            .await
            .unwrap()
            .unwrap_err()
            .Code,
        "Model.InvalidCalls"
    );
    assert_eq!(Tools.Value.load(Ordering::SeqCst), 1);
    let Messages = Harness
        .Store
        .Journal("s", &Harness.Context.RunId)
        .Messages()
        .await
        .unwrap();
    assert_eq!(
        Messages
            .iter()
            .filter(|Message| Message.Role == "Assistant")
            .count(),
        1
    );
}

#[tokio::test]
async fn ResultIdentityAndIdempotentFinishProtectTheJournal() {
    let Tools = Tools::default();
    let Harness = Harness::New(&Tools, false).await;
    let Journal = Harness.Store.Journal("s", &Harness.Context.RunId);
    let Original = Call("a", "Read", "Ok");
    let Response = Result(&Original);
    assert_eq!(
        Journal.FinishCall(&Response).await.unwrap_err().Code,
        "Tool.MissingIntent"
    );
    Journal
        .BeginCall(
            &Original,
            &SideEffect::None,
            &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Original.Name),
        )
        .await
        .unwrap();
    assert_eq!(
        Journal
            .BeginCall(
                &Original,
                &SideEffect::Reconcile,
                &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Original.Name)
            )
            .await
            .unwrap_err()
            .Code,
        "Tool.CallConflict"
    );
    let mut Wrong = Response.clone();
    Wrong.Name = "Wrong".into();
    assert_eq!(
        Journal.RecordCallResult(&Wrong).await.unwrap_err().Code,
        "Tool.ResultMismatch"
    );
    Journal.FinishCall(&Response).await.unwrap();
    let Before = Harness.Store.Snapshot("s").await.unwrap();
    Journal.FinishCall(&Response).await.unwrap();
    assert_eq!(Before, Harness.Store.Snapshot("s").await.unwrap());
    let Effect = Call("Unknown", "Effect", "Ok");
    Journal
        .BeginCall(
            &Effect,
            &SideEffect::Reconcile,
            &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Effect.Name),
        )
        .await
        .unwrap();
    let mut Denial = Result(&Effect);
    Denial.IsError = true;
    assert_eq!(
        Journal
            .RecordRejection(
                &Effect,
                &Denial,
                &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Effect.Name)
            )
            .await
            .unwrap_err()
            .Code,
        "Tool.CallConflict"
    );
    assert_eq!(
        Harness.Store.Recover().await.unwrap()[0].State,
        RunState::ReconcileRequired
    );
}

#[tokio::test]
async fn PersistenceFailureAfterEffectBlocksLaterDispatchAndRequiresRecovery() {
    let Tools = Arc::new(Tools::default());
    let Harness = Harness::New(&Tools, false).await;
    *Tools.CloseStore.lock().unwrap() = Some(Harness.Store.clone());
    Harness
        .Start(
            Tools.clone(),
            vec![vec![
                Call("First", "Effect", "storage_failure"),
                Call("Later", "Set", "Ok"),
            ]],
        )
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(Tools.Value.load(Ordering::SeqCst), 1);
    assert!(!Tools.Log.lock().unwrap().contains(&"start:Later".into()));
    let Reopened = Store::Open(Harness._Dir.path()).await.unwrap();
    assert_eq!(
        Reopened.Recover().await.unwrap()[0].State,
        RunState::ReconcileRequired
    );
}

#[tokio::test]
async fn ReadIdentityErrorIsRecordedForTheOriginalCall() {
    let Tools = Arc::new(Tools::default());
    let Harness = Harness::New(&Tools, false).await;
    Harness
        .Start(
            Tools,
            vec![vec![
                Call("bad", "Read", "wrong_id"),
                Call("Later", "Read", "Ok"),
            ]],
        )
        .await
        .unwrap()
        .unwrap();
    let Results = Harness.Results().await;
    assert_eq!(Results[0].CallId, "bad");
    assert_eq!(Results[0].Content["Error"]["Code"], "Tool.ResultMismatch");
    assert_eq!(Results[1].CallId, "Later");
    assert!(!Results[1].IsError);
}

#[tokio::test]
async fn ActualProcessExitKeepsRejectionBeforeOrderedMessageCompletion() {
    const Env: &str = "ARMILLARY_REJECTION_CRASH_TEST";
    if let Some(Path) = std::env::var_os(Env) {
        let Tools = Tools::default();
        let Harness = Harness::New(&Tools, false).await;
        // Use a separately named persistent directory so TempDir cleanup cannot affect
        // the parent process's evidence after an abrupt exit.
        let Store = Store::Open(std::path::Path::new(&Path)).await.unwrap();
        Store
            .CreateSession(
                "s",
                "w",
                &Harness.Context.Snapshot,
                &ArmillaryStore::SessionTerms::Persistent(),
            )
            .await
            .unwrap();
        let (Run, _) = Store
            .AcceptRun(
                "s",
                "k",
                &RunRequest {
                    TimeZone: None,
                    CompactionWindow: None,
                    Controls: None,
                    Compaction: None,
                    Skill: None,
                    Workflow: None,
                    Input: "test".into(),
                    AttemptOf: None,
                    Driven: None,
                    Attachments: None,
                },
            )
            .await
            .unwrap();
        let Journal = Store.Journal("s", &Run.Id);
        let Slow = Call("slow", "Read", "hang");
        let Denied = Call("Denied", "Read", "Ok");
        Journal
            .AppendMessage(&Assistant(vec![Slow.clone(), Denied.clone()]))
            .await
            .unwrap();
        Journal
            .BeginCall(
                &Slow,
                &SideEffect::None,
                &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Slow.Name),
            )
            .await
            .unwrap();
        let mut Response = Result(&Denied);
        Response.IsError = true;
        Response.Content =
            json!({"Error":{"Code":"Permission.Denied","Message":"User denied this call"}});
        Journal
            .RecordRejection(
                &Denied,
                &Response,
                &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Denied.Name),
            )
            .await
            .unwrap();
        Journal
            .RecordRejection(
                &Denied,
                &Response,
                &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Denied.Name),
            )
            .await
            .unwrap();
        Harness.Store.Close().await;
        drop(Harness);
        std::process::exit(73);
    }
    let Dir = tempfile::tempdir().unwrap();
    let Status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "ActualProcessExitKeepsRejectionBeforeOrderedMessageCompletion",
            "--nocapture",
        ])
        .env(Env, Dir.path())
        .status()
        .unwrap();
    assert_eq!(Status.code(), Some(73));
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Run = Store.Recover().await.unwrap().pop().unwrap();
    assert_eq!(Run.State, RunState::Interrupted);
    let Messages = Store.Journal("s", &Run.Id).Messages().await.unwrap();
    let Results: Vec<_> = Messages
        .iter()
        .flat_map(|Message| &Message.Blocks)
        .filter_map(|Block| Block.ToolResult.as_ref())
        .collect();
    assert_eq!(
        Results
            .iter()
            .map(|Result| Result.CallId.as_str())
            .collect::<Vec<_>>(),
        ["slow", "Denied"]
    );
    assert_eq!(Results[1].Content["Error"]["Code"], "Permission.Denied");
    assert!(Store.Recover().await.unwrap().is_empty());
    let Events = Store.Events("s", 0, 128).await.unwrap();
    assert_eq!(
        Events
            .iter()
            .filter(|Event| Event.Type == "Tool.Result" && Event.Payload["CallId"] == "Denied")
            .count(),
        1
    );
    assert!(
        !Events
            .iter()
            .any(|Event| Event.Type == "Tool.Intent" && Event.Payload["Call"]["Id"] == "Denied")
    );
}

#[tokio::test]
async fn PreparedApprovalRequiresDisplayedDigestAndReceiptMatchesIntent() {
    let Tools = Arc::new(Tools::default());
    let Harness = Harness::New(&Tools, true).await;
    let Task = Harness.Start(
        Tools.clone(),
        vec![vec![Call("Prepared", "Effect", "Prepared")]],
    );
    let Approval = Harness.Approval("Prepared").await;
    let Preview = Approval.Preview.unwrap();
    for Digest in [None, Some("bad")] {
        assert_eq!(
            Harness
                .Store
                .DecidePreparedApproval(&Approval.Id, "Approve", Digest)
                .await
                .unwrap_err()
                .Code,
            "Approval.PreviewMismatch"
        );
    }
    assert!(Tools.Log.lock().unwrap().is_empty());
    assert!(
        Harness
            .Store
            .Events("s", 0, 128)
            .await
            .unwrap()
            .iter()
            .all(|Event| Event.Type != "Tool.Intent")
    );
    Harness
        .Store
        .DecidePreparedApproval(&Approval.Id, "Approve", Some(Preview.Digest()))
        .await
        .unwrap();
    Task.await.unwrap().unwrap();
    let Result = Harness.Results().await.remove(0);
    assert_eq!(Result.Receipt.as_ref().unwrap().Preview(), &Preview);
    let Event = Harness
        .Store
        .Events("s", 0, 128)
        .await
        .unwrap()
        .into_iter()
        .find(|Event| Event.Type == "Tool.Intent")
        .unwrap();
    assert_eq!(Event.Payload["Preview"], json!(Preview));
    let mut Wrong = Result.clone();
    if let Some(ArmillaryProtocol::EffectReceipt::FileChange(Receipt)) = Wrong.Receipt.as_mut() {
        Receipt
            .FileChange
            .Preview
            .FileChangeDetailsMut()
            .unwrap()
            .Path = "different".into();
    }
    assert_eq!(
        Harness
            .Store
            .Journal("s", &Harness.Context.RunId)
            .RecordCallResult(&Wrong)
            .await
            .unwrap_err()
            .Code,
        "Tool.ReceiptMismatch"
    );
    let Saved = Harness.Store.Snapshot("s").await.unwrap();
    Harness.Store.Close().await;
    let Reopened = Store::Open(Harness._Dir.path()).await.unwrap();
    assert_eq!(Saved, Reopened.Snapshot("s").await.unwrap());
}

#[tokio::test]
async fn PreparedDenialNeedsNoDigestAndNeverDispatches() {
    let Tools = Arc::new(Tools::default());
    let Harness = Harness::New(&Tools, true).await;
    let Task = Harness.Start(
        Tools.clone(),
        vec![vec![Call("Prepared", "Effect", "Prepared")]],
    );
    let Approval = Harness.Approval("Prepared").await;
    Harness
        .Store
        .DecideApproval(&Approval.Id, "Deny")
        .await
        .unwrap();
    Task.await.unwrap().unwrap();
    assert!(Tools.Log.lock().unwrap().is_empty());
    assert_eq!(
        Harness.Results().await[0].Content["Error"]["Code"],
        "Permission.Denied"
    );
    assert!(
        Harness
            .Store
            .Events("s", 0, 128)
            .await
            .unwrap()
            .iter()
            .all(|Event| Event.Type != "Tool.Intent")
    );
}

#[tokio::test]
async fn MessageReviewRequiresAnotherExplicitDecisionAfterTheInterval() {
    let Tools = Arc::new(Tools::default());
    let Harness = Harness::New(&Tools, true).await;
    let Task = Harness.Start(
        Tools.clone(),
        vec![vec![Call("Review", "Effect", "Message")]],
    );
    let Approval = Harness.Approval("Review").await;
    let Preview = Approval.Preview.as_ref().unwrap();
    let Reopened = Store::Open(Harness._Dir.path()).await.unwrap();
    assert_eq!(
        Reopened
            .DecidePreparedApproval(&Approval.Id, "Approve", Some(Preview.Digest()))
            .await
            .unwrap_err()
            .Code,
        "Approval.ReviewPending"
    );
    drop(Reopened);
    // The process owning this live run also owns its approval wakeup.
    let Approve = || {
        Harness
            .Store
            .DecidePreparedApproval(&Approval.Id, "Approve", Some(Preview.Digest()))
    };
    tokio::time::sleep(Duration::from_secs(LimitSensitiveReviewSeconds)).await;
    assert_eq!(Harness.Approval("Review").await.Id, Approval.Id);
    assert!(Tools.Log.lock().unwrap().is_empty());
    assert_eq!(
        Harness
            .Store
            .DecidePreparedApproval(&Approval.Id, "Approve", Some("wrong"))
            .await
            .unwrap_err()
            .Code,
        "Approval.PreviewMismatch"
    );
    Approve().await.unwrap();
    Task.await.unwrap().unwrap();
    assert_eq!(
        Harness.Results().await[0]
            .Receipt
            .as_ref()
            .unwrap()
            .Preview(),
        Preview
    );
    assert_eq!(Approve().await.unwrap_err().Code, "Approval.Expired");
}

#[tokio::test]
async fn DeletingForGoodWaitsForAPersonInEveryMode() {
    let Tools = Arc::new(Tools::default());
    let Harness = Harness::New(&Tools, true).await;
    let Session = Harness.Context.SessionId.clone();
    Harness
        .Store
        .SetApprovalMode(&Session, "ApproveAll", "Owner")
        .await
        .unwrap();
    let Task = Harness.Start(
        Tools.clone(),
        vec![vec![
            Call("First", "Effect", "Ok"),
            Call("Gone", "ScreenDelete", "Ok"),
        ]],
    );
    let Approval = Harness.Approval("Gone").await;
    assert!(Approval.SuggestedRules.is_none());
    let Early = Harness.Store.DecideApproval(&Approval.Id, "Approve").await;
    assert_eq!(Early.unwrap_err().Code, "Approval.ReviewPending");
    tokio::time::sleep(Duration::from_secs(LimitSensitiveReviewSeconds)).await;
    Harness
        .Store
        .DecideApproval(&Approval.Id, "Approve")
        .await
        .unwrap();
    Task.await.unwrap().unwrap();
    assert_eq!(Tools.Log.lock().unwrap().len(), 4);
}

#[tokio::test]
async fn MessageReviewMayBeDeniedImmediatelyWithoutADigest() {
    let Tools = Arc::new(Tools::default());
    let Harness = Harness::New(&Tools, true).await;
    let Task = Harness.Start(
        Tools.clone(),
        vec![vec![Call("Review", "Effect", "Message")]],
    );
    let Approval = Harness.Approval("Review").await;
    assert!(Approval.SuggestedRules.is_none());
    assert_eq!(
        Harness
            .Store
            .DecideApproval(&Approval.Id, "Deny")
            .await
            .unwrap()
            .Status,
        "Denied"
    );
    Task.await.unwrap().unwrap();
    assert!(Tools.Log.lock().unwrap().is_empty());
}

#[tokio::test]
async fn UpgradeStartsOneReviewForPendingMessagesAndBlocksUnsafeRollback() {
    let Tools = Tools::default();
    let Harness = Harness::New(&Tools, true).await;
    let Database = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(Harness._Dir.path().join("armillarium.sqlite3")),
    )
    .await
    .unwrap();
    let Rollback = include_str!("../schema/rollback/67-ApprovalReview.sql");
    let Later = concat!(
        include_str!("../schema/rollback/69-ScreenTime.sql"),
        "\n",
        include_str!("../schema/rollback/68-ScreenInputs.sql")
    );
    sqlx::raw_sql(Later).execute(&Database).await.unwrap();
    sqlx::raw_sql(Rollback).execute(&Database).await.unwrap();
    let Call = Call("Review", "Effect", "Message");
    let Preview = Tools.Prepare(&Harness.Context, &Call).await.unwrap();
    let mut Body = json!(Call);
    Body["Preview"] = json!(Preview);
    sqlx::query("INSERT INTO ExecutionApprovals(OwnerKind,Id,SessionId,RunId,CallId,Body,State) VALUES('Run','review','s',?,'Review',?,'Pending')")
        .bind(&Harness.Context.RunId).bind(Body.to_string()).execute(&Database).await.unwrap();
    let Started = chrono::Utc::now().timestamp_millis();
    let Read = || {
        sqlx::query_scalar::<_, i64>("SELECT RequestedMs FROM ExecutionApprovals WHERE Id='review'")
            .fetch_one(&Database)
    };
    Store::Open(Harness._Dir.path()).await.unwrap();
    let Timestamp = Read().await.unwrap();
    assert!(Timestamp >= Started);
    sqlx::raw_sql(Later).execute(&Database).await.unwrap();
    assert!(sqlx::raw_sql(Rollback).execute(&Database).await.is_err());
    Store::Open(Harness._Dir.path()).await.unwrap();
    assert_eq!(Read().await.unwrap(), Timestamp);
}
