use super::*;
use ArmillaryServerPorts::{AgentJournal, ModelOutput, RunJournal, ToolJournal};
use axum::{Json, Router, response::Html, routing::get};
use std::sync::atomic::{AtomicUsize, Ordering};

struct Fixture {
    _Root: tempfile::TempDir,
    Host: Arc<Host>,
    Context: SessionContext,
    Requests: Arc<AtomicUsize>,
    Base: String,
    Server: tokio::task::JoinHandle<()>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.Server.abort();
    }
}
async fn Fixture(Limit: u64) -> Fixture {
    let Root = tempfile::tempdir().unwrap();
    let Requests = Arc::new(AtomicUsize::new(0));
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Addr = Listener.local_addr().unwrap();
    let Base = format!("http://{Addr}");
    let Counter = Requests.clone();
    let Url = format!("{Base}/page");
    let Counter2 = Requests.clone();
    let Counter3 = Requests.clone();
    let App = Router::new().route("/search",get(move || {let Counter=Counter.clone();let Url=Url.clone();async move {
        Counter.fetch_add(1,Ordering::SeqCst);
        Json(json!({"results":[{"title":"Source","url":Url,"content":"Search snippet"}],"unresponsive_engines":[["fixture","timeout"]]}))
    }})).route("/page",get(move || {let Counter=Counter2.clone();async move {
        Counter.fetch_add(1,Ordering::SeqCst);Html("<html><head><script>bad()</script></head><body>Actual source 星月<script>bad()</script></body></html>")
    }})).route("/slow",get(move || {let Counter=Counter3.clone();async move {
        Counter.fetch_add(1,Ordering::SeqCst);tokio::time::sleep(Duration::from_secs(5)).await;Html("late")
    }}));
    let Server = tokio::spawn(async move {
        axum::serve(Listener, App).await.unwrap();
    });
    let Config:HostConfig=serde_json::from_value(json!({"DataDir":Root.path().join("data"),"Workspaces":{"work":Root.path(),"other":Root.path()},"ReadDescription":"Read text","ResearchEgress":{"lan":{"Mode":"Direct"}},"ToolDescriptions":{"WebSearch":"Search configured sources","WebFetch":"Read authorized web pages"}})).unwrap();
    let Host = Host::Open(
        Config,
        crate::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    // Manually exercise the real journals without racing the background scheduler.
    Host.Stop().await;
    let mut Snapshot: SessionSnapshot =
        serde_json::from_str(include_str!("../../../../../fixtures/agents/session.json")).unwrap();
    let Scope = json!({"Id":"local","Revision":1,"PublicWeb":false,"AllowedOrigins":[Base],"AllowedPorts":[Addr.port()],"EgressRef":"lan","MaxRedirects":2,"TimeoutMs":400,"MaxWireBytes":4096,"MaxDecodedBytes":8192,"MaxTextBytes":4096});
    Snapshot.Recipe.Permissions.AllowedTools = Tools.iter().map(|Name| Name.to_string()).collect();
    Snapshot.Recipe.Permissions.RequireApproval.clear();
    Snapshot.Recipe.Research=Some(serde_json::from_value(json!({"Search":{"web":{"Id":"Search","Revision":1}},"FetchScope":{"Id":"local","Revision":1},"Budget":{"MaxRequests":Limit,"MaxTotalBytes":32768}})).unwrap());
    Snapshot.Research=Some(serde_json::from_value(json!({"Search":{"web":{"Scope":Scope,"Instance":{"Id":"local","Revision":1,"Provider":"Searxng","Endpoint":format!("{Base}/search"),"Scope":{"Id":"local","Revision":1},"MaxConcurrency":2},"Recipe":{"Id":"Search","Revision":1,"Instance":{"Id":"local","Revision":1},"NativeParameters":{"Query":{"language":"en"}},"AllowedOverrides":["/Query/pageno"],"AllowedDomains":[],"BlockedDomains":[],"MaxResults":10}}},"FetchScope":Scope,"EgressDigests":{}})).unwrap());
    let Child = &mut Snapshot
        .AgentDefinitions
        .as_mut()
        .unwrap()
        .get_mut("research")
        .unwrap()
        .Definition;
    Child.Tools.clear();
    Child.InheritTools = Some(ArmillaryProtocol::ToolInheritance { Exclude: None });
    Host.Tooling.ResearchRegistry().Pin(&mut Snapshot).unwrap();
    Snapshot.ToolDefinitions = Host
        .Tooling
        .Engine()
        .DescribeFor(&Snapshot)
        .into_iter()
        .filter(|Spec| Tools.contains(&Spec.Name.as_str()))
        .collect();
    Host.Store
        .CreateSession(
            "s",
            "work",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let (Run, _) = Host
        .Store
        .AcceptRun(
            "s",
            "Run",
            &serde_json::from_value(json!({"Input":"Research"})).unwrap(),
        )
        .await
        .unwrap();
    Host.Store
        .Journal("s", &Run.Id)
        .Transition(RunState::Running, None)
        .await
        .unwrap();
    let Context = SessionContext {
        WorktreeId: None,
        SessionId: "s".into(),
        RunId: Run.Id,
        WorkspaceId: "work".into(),
        Snapshot,
        Control: Arc::new(Control::default()),
        ModelTools: Default::default(),
        GatewaySelection: None,
        ModelControls: None,
    };
    Fixture {
        _Root: Root,
        Host,
        Context,
        Requests,
        Base,
        Server,
    }
}
fn Search(Id: &str) -> ToolCall {
    ToolCall {
        Id: Id.into(),
        Name: "WebSearch".into(),
        Arguments: json!({"Binding":"web","Query":"source","NativeOverrides":{}}),
    }
}
fn Fetch(Fixture: &Fixture, Id: &str, Path: &str) -> ToolCall {
    ToolCall {
        Id: Id.into(),
        Name: "WebFetch".into(),
        Arguments: json!({"Url":format!("{}{Path}",Fixture.Base)}),
    }
}

#[tokio::test]
async fn SearchFetchCitationsAreSessionOwnedAndDurableWithoutMemory() {
    let Fixture = Fixture(2).await;
    let Journal = Fixture.Host.Store.Journal("s", &Fixture.Context.RunId);
    assert!(Fixture.Context.Snapshot.Recipe.SourceMemory.is_none());
    assert!(Fixture.Host.ResearchCapabilities().SessionToolsAvailable);
    let Call = Search("Search");
    let Result = Fixture
        .Host
        .Runtime
        .RunNodeTool(&Fixture.Context, Journal.as_ref(), &Call)
        .await
        .unwrap();
    assert!(!Result.IsError, "{:?}", Result.Content);
    let Receipt = match &Result.Receipt {
        Some(EffectReceipt::Research(Receipt)) => &Receipt.Research,
        _ => panic!("missing receipt"),
    };
    let (_, Bytes) = Fixture
        .Host
        .Store
        .Artifact("s", &Receipt.Evidence.Id)
        .await
        .unwrap();
    let Evidence: ResearchSearchEvidence = serde_json::from_slice(&Bytes).unwrap();
    assert_eq!(Evidence.Results[0].Snippet, "Search snippet");
    assert_eq!(Evidence.PartialErrors.len(), 1);
    assert!(matches!(Evidence.Owner, Some(ResearchCallOwner::Run(_))));
    assert!(
        Fixture
            .Host
            .Store
            .Artifact("other", &Receipt.Evidence.Id)
            .await
            .is_err()
    );
    assert_eq!(
        Result,
        Fixture
            .Host
            .Runtime
            .RunNodeTool(&Fixture.Context, Journal.as_ref(), &Call)
            .await
            .unwrap()
    );
    let Page = Fixture
        .Host
        .Runtime
        .RunNodeTool(
            &Fixture.Context,
            Journal.as_ref(),
            &Fetch(&Fixture, "page", "/page"),
        )
        .await
        .unwrap();
    assert!(!Page.IsError, "{:?}", Page.Content);
    let Text = Page.Content["Text"]["Text"].as_str().unwrap();
    assert!(Text.contains("Actual source 星月"));
    assert!(!Text.contains("bad()"));
    assert_eq!(Page.Content["Text"]["End"], Text.len());
    assert_eq!(Page.Artifacts[0].MediaType, "application/octet-stream");
    let Again = Fixture
        .Host
        .Runtime
        .RunNodeTool(&Fixture.Context, Journal.as_ref(), &Search("over-budget"))
        .await
        .unwrap();
    assert!(Again.IsError);
    assert_eq!(Again.Content["Code"], "Research.BudgetExhausted");
    assert_eq!(Fixture.Requests.load(Ordering::SeqCst), 2);
    let Events = Fixture.Host.Store.Events("s", 0, 256).await.unwrap();
    assert_eq!(
        Events
            .iter()
            .filter(|Event| Event.Type == "Tool.Intent")
            .count(),
        3
    );
}

#[tokio::test]
async fn InvalidOverridesScopeAndTamperedPreviewNeverDispatch() {
    let Fixture = Fixture(2).await;
    let Journal = Fixture.Host.Store.Journal("s", &Fixture.Context.RunId);
    let mut Call = Search("Invalid");
    Call.Arguments["NativeOverrides"] = json!({"Query":{"pageno":0}});
    let Result = Fixture
        .Host
        .Runtime
        .RunNodeTool(&Fixture.Context, Journal.as_ref(), &Call)
        .await
        .unwrap();
    assert!(Result.IsError);
    Call = Search("endpoint");
    Call.Arguments["NativeOverrides"] = json!({"Endpoint":"http://127.0.0.1:1"});
    assert!(
        Fixture
            .Host
            .Tooling
            .Engine()
            .Prepare(&Fixture.Context, &Call)
            .await
            .is_err()
    );
    let mut Call = Fetch(&Fixture, "Denied", "/page");
    Call.Arguments["Url"] = json!("http://169.254.169.254/latest");
    assert!(
        Fixture
            .Host
            .Tooling
            .Engine()
            .Prepare(&Fixture.Context, &Call)
            .await
            .is_err()
    );
    let Call = Fetch(&Fixture, "tamper", "/page");
    let mut Preview = Fixture
        .Host
        .Tooling
        .Engine()
        .Prepare(&Fixture.Context, &Call)
        .await
        .unwrap()
        .unwrap();
    if let ToolPreview::Research(Preview) = &mut Preview {
        Preview.Research.Scope.PublicWeb = true;
    }
    assert_eq!(
        Fixture
            .Host
            .Tooling
            .Engine()
            .InvokePrepared(&Fixture.Context, &Call, Some(&Preview), Journal.as_ref())
            .await
            .unwrap_err()
            .Code,
        "Tool.InvalidPreview"
    );
    assert_eq!(Fixture.Requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn TimeoutAfterSendRetainsBudgetAndRequiresReconciliation() {
    let Fixture = Fixture(1).await;
    let Journal = Fixture.Host.Store.Journal("s", &Fixture.Context.RunId);
    let Call = Fetch(&Fixture, "slow", "/slow");
    assert_eq!(
        Fixture
            .Host
            .Runtime
            .RunNodeTool(&Fixture.Context, Journal.as_ref(), &Call)
            .await
            .unwrap_err()
            .Code,
        "Tool.EffectUnknown"
    );
    assert!(
        Fixture
            .Host
            .Runtime
            .RunNodeTool(&Fixture.Context, Journal.as_ref(), &Call)
            .await
            .is_err()
    );
    Fixture.Host.Store.Recover().await.unwrap();
    assert_eq!(
        Fixture
            .Host
            .Store
            .Run(&Fixture.Context.RunId)
            .await
            .unwrap()
            .State,
        RunState::ReconcileRequired
    );
    assert_eq!(Fixture.Requests.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn ChildUsesFrozenBindingsPrivateReceiptsAndSharedParentBudget() {
    let Fixture = Fixture(2).await;
    let Parent = Fixture.Host.Store.Journal("s", &Fixture.Context.RunId);
    let Result = Fixture
        .Host
        .Runtime
        .RunNodeTool(
            &Fixture.Context,
            Parent.as_ref(),
            &Fetch(&Fixture, "same", "/page"),
        )
        .await
        .unwrap();
    let Accepted=Fixture.Host.Store.AcceptAgent("s","Child",&serde_json::from_value(json!({"Agent":"research","Input":"Read","Origin":{"Kind":"Run","RunId":Fixture.Context.RunId},"Budget":{"MaxTurns":8,"MaxOutputTokens":100,"MaxTokensPerTurn":100,"TimeoutSeconds":300},"ContextMode":"Empty","Mode":"Background"})).unwrap()).await.unwrap();
    Fixture
        .Host
        .Store
        .ClaimAgentExecution("s", &Accepted.AgentId, &Accepted.ExecutionId)
        .await
        .unwrap();
    let mut Context = Fixture.Context.clone();
    Context.RunId = Accepted.ExecutionId.clone();
    Context.Snapshot = Fixture
        .Host
        .Store
        .AgentExecutionSnapshot("s", &Accepted.AgentId, &Accepted.ExecutionId)
        .await
        .unwrap();
    let Journal = Fixture
        .Host
        .Store
        .AgentJournal(
            "s",
            &Accepted.AgentId,
            &Accepted.ExecutionId,
            Context.Control.Cancel.clone(),
        )
        .await
        .unwrap();
    let Call = Fetch(&Fixture, "same", "/page");
    let mut Message = ArmillaryServerPorts::TextMessage("Assistant", "");
    Message.Blocks = vec![ContentBlock {
        Kind: "ToolCall".into(),
        Text: None,
        ToolCall: Some(Call.clone()),
        ToolResult: None,
        Artifact: None,
        NativeTool: None,
    }];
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
    // Exercise the same scoped adapter as a real delegated execution.
    let ChildRuntime = Runtime {
        Model: Fixture.Host.Runtime.Model.clone(),
        Tools: Arc::new(Fixture.Host.Tooling.Engine().Scoped(&Accepted.ExecutionId)),
        Hooks: Fixture.Host.Runtime.Hooks.clone(),
    };
    assert!(
        Context
            .Snapshot
            .ToolDefinitions
            .iter()
            .any(|Tool| Tool.Name == "WebSearch")
    );
    let Child = ChildRuntime
        .RunNodeTool(&Context, Journal.as_ref(), &Call)
        .await
        .unwrap();
    assert_eq!(Child.CallId, Call.Id);
    assert!(!Child.IsError, "{:?}", Child.Content);
    assert_ne!(
        Child.Content["Evidence"]["Id"],
        Result.Content["Evidence"]["Id"]
    );
    let (_, Bytes) = Fixture
        .Host
        .Store
        .Artifact("s", Child.Content["Evidence"]["Id"].as_str().unwrap())
        .await
        .unwrap();
    let Evidence: ResearchPageEvidence = serde_json::from_slice(&Bytes).unwrap();
    assert!(matches!(Evidence.Owner, Some(ResearchCallOwner::Agent(_))));
    assert_eq!(
        Child,
        ChildRuntime
            .RunNodeTool(&Context, Journal.as_ref(), &Call)
            .await
            .unwrap()
    );
    let Exhausted = Fixture
        .Host
        .Runtime
        .RunNodeTool(&Fixture.Context, Parent.as_ref(), &Search("over"))
        .await
        .unwrap();
    assert_eq!(Exhausted.Content["Code"], "Research.BudgetExhausted");
    assert_eq!(Fixture.Requests.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn CommittedEvidenceSurvivesLostOuterAcknowledgement() {
    let Fixture = Fixture(1).await;
    let Call = Fetch(&Fixture, "lost-ack", "/page");
    let Journal = Fixture.Host.Store.Journal("s", &Fixture.Context.RunId);
    let Preview = Fixture
        .Host
        .Tooling
        .Engine()
        .Prepare(&Fixture.Context, &Call)
        .await
        .unwrap()
        .unwrap();
    Journal
        .BeginPreparedCall(
            &Call,
            &SideEffect::Reconcile,
            Some(&Preview),
            &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Call.Name),
        )
        .await
        .unwrap();
    let Result = Fixture
        .Host
        .Tooling
        .Engine()
        .InvokePrepared(&Fixture.Context, &Call, Some(&Preview), Journal.as_ref())
        .await
        .unwrap();
    // Deliberately omit the Runtime's record_call_result and finish_call.
    assert_eq!(
        Journal.SavedCall(&Call).await.unwrap(),
        Some(Result.clone())
    );
    Fixture.Host.Store.Recover().await.unwrap();
    assert_eq!(
        Fixture
            .Host
            .Store
            .Run(&Fixture.Context.RunId)
            .await
            .unwrap()
            .State,
        RunState::Interrupted
    );
    assert_eq!(
        Fixture
            .Host
            .Runtime
            .RunNodeTool(&Fixture.Context, Journal.as_ref(), &Call)
            .await
            .unwrap(),
        Result
    );
    assert_eq!(Fixture.Requests.load(Ordering::SeqCst), 1);
    assert_eq!(
        Fixture
            .Host
            .Store
            .Events("s", 0, 128)
            .await
            .unwrap()
            .iter()
            .filter(|Event| Event.Type == "Tool.Result")
            .count(),
        1
    );
}

#[tokio::test]
async fn WorkflowNodeUsesSameResearchToolAndOriginatingRunAllowance() {
    let Fixture = Fixture(1).await;
    let Parent = Fixture.Host.Store.Journal("s", &Fixture.Context.RunId);
    let Start: ToolCall =
        serde_json::from_value(json!({"Id":"Job","Name":"StartJob","Arguments":{}})).unwrap();
    let Plan=ArmillaryServerPorts::JobPreview(serde_json::from_value(json!({"Kind":"Escapement","ExecutorDigest":"Fixture","SideEffect":"None","Input":{},"Prepared":{"WorkflowBudget":{"MaxTurns":4,"MaxOutputTokens":4096}},"TimeoutSeconds":300,"OutputLimitBytes":4096})).unwrap());
    Parent
        .BeginPreparedCall(
            &Start,
            &SideEffect::Idempotent,
            Some(&Plan),
            &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Start.Name),
        )
        .await
        .unwrap();
    let ToolPreview::Job(Plan) = Plan else {
        panic!("job preview")
    };
    let (Job, _, _) = Fixture
        .Host
        .Store
        .AcceptRegisteredJob(
            &Fixture.Context,
            &Start,
            &Plan,
            4,
            ArmillaryServerPorts::ExecutionClass::Workflow,
        )
        .await
        .unwrap();
    Fixture
        .Host
        .Store
        .StartJob("s", &Job.Summary.Id)
        .await
        .unwrap();
    let Node:WorkflowNode=serde_json::from_value(json!({"Id":"Research","Kind":"ToolWithEffects","DependsOn":[],"Config":{},"Input":{},"MaxAttempts":2,"TimeoutSeconds":20})).unwrap();
    Fixture
        .Host
        .Store
        .BeginWorkflowStep("s", &Job.Summary.Id, "Research", &Node, &json!({}), false)
        .await
        .unwrap();
    let Node = ArmillaryServerPorts::Workflow::NodeContext {
        Session: Fixture.Context.clone(),
        WorkflowId: Job.Summary.Id,
        NodeId: "Research".into(),
        Attempt: 1,
        StepPath: "Research".into(),
        Deadline: tokio::time::Instant::now() + Duration::from_secs(20),
    };
    let Journal = Fixture
        .Host
        .Store
        .WorkflowJournal(Node.clone(), None, json!({}))
        .await
        .unwrap();
    assert!(Journal.AutomaticCompaction().is_none());
    assert!(Journal.Deadline().await.unwrap().is_none());
    let Call = Fetch(&Fixture, "node", "/page");
    let Nodes = crate::WorkflowAgents::Nodes(
        Fixture.Host.Store.clone(),
        Fixture.Host.Gateway.ModelsDriver().clone(),
        Fixture.Host.Gateway.Inference().clone(),
        Fixture.Host.Tooling.Engine().clone(),
        Fixture.Host.Tooling.HookRegistry().clone(),
        Fixture.Host.Tooling.Engine().HostLink(),
        Vec::new(),
    );
    let Executor = Nodes
        .iter()
        .find(|Node| Node.Specification().Kind == "ToolWithEffects")
        .unwrap();
    Executor
        .ValidateSession(&Fixture.Context.Snapshot, &json!({"Tool":"WebFetch"}))
        .unwrap();
    let Result: ToolResult = serde_json::from_value(
        Executor
            .Execute(&Node, &json!({"Tool":"WebFetch"}), &Call.Arguments)
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(!Result.IsError, "{:?}", Result.Content);
    assert_eq!(
        Journal.SavedCall(&Call).await.unwrap(),
        Some(Result.clone())
    );
    let (_, Bytes) = Fixture
        .Host
        .Store
        .Artifact("s", Result.Content["Evidence"]["Id"].as_str().unwrap())
        .await
        .unwrap();
    let Evidence: ResearchPageEvidence = serde_json::from_slice(&Bytes).unwrap();
    assert!(matches!(
        Evidence.Owner,
        Some(ResearchCallOwner::Workflow(_))
    ));
    let Exhausted = Fixture
        .Host
        .Runtime
        .RunNodeTool(&Fixture.Context, Parent.as_ref(), &Search("over"))
        .await
        .unwrap();
    assert_eq!(Exhausted.Content["Code"], "Research.BudgetExhausted");
    assert_eq!(Fixture.Requests.load(Ordering::SeqCst), 1);
}

async fn Archive(Fixture: &Fixture, Id: &str, MaxSourceBytes: u64) -> VersionRef {
    Fixture.Host.PublishConfig(&crate::Caller::LocalOwner, "MemoryArchives",0,json!({"Id":Id,"Revision":1,"Identity":{"Authority":Fixture.Host.HostId,"SpaceId":Id},"Scope":{"Kind":"Project","Key":"work"},"WorkspaceIds":["work"],"MaxSourceBytes":MaxSourceBytes,"MaxTotalBytes":1048576,"MaxVersions":20})).await.unwrap();
    VersionRef {
        Id: Id.into(),
        Revision: 1,
    }
}
#[tokio::test]
async fn SelectedPageCollectionPreservesExactSourceAndReusesItsOperation() {
    let mut Fixture = Fixture(2).await;
    let Journal = Fixture.Host.Store.Journal("s", &Fixture.Context.RunId);
    let Page = Fixture
        .Host
        .Runtime
        .RunNodeTool(
            &Fixture.Context,
            Journal.as_ref(),
            &Fetch(&Fixture, "page", "/page"),
        )
        .await
        .unwrap();
    let Reference = Archive(&Fixture, "pages", 65536).await;
    let Request = ResearchCollectRequest {
        OperationId: "selected-page".into(),
        SessionId: "s".into(),
        EvidenceArtifactId: Page.Content["Evidence"]["Id"].as_str().unwrap().into(),
        Archive: Reference.clone(),
    };
    let Receipt = Fixture
        .Host
        .CollectResearchPage(&crate::Caller::LocalOwner, Request.clone())
        .await
        .unwrap();
    assert_eq!(
        Fixture
            .Host
            .CollectResearchPage(&crate::Caller::LocalOwner, Request.clone())
            .await
            .unwrap(),
        Receipt
    );
    let mut Moved = Request.clone();
    Moved.Archive = Archive(&Fixture, "other-pages", 65536).await;
    assert_eq!(
        Fixture
            .Host
            .CollectResearchPage(&crate::Caller::LocalOwner, Moved.clone())
            .await
            .unwrap_err()
            .Code,
        "Memory.ReceiptConflict"
    );
    Moved.OperationId = "separate-authorized-copy".into();
    assert_eq!(
        Fixture
            .Host
            .CollectResearchPage(&crate::Caller::LocalOwner, Moved)
            .await
            .unwrap()
            .Source
            .Space
            .SpaceId,
        "other-pages"
    );
    let Source = Fixture
        .Host
        .ReadMemorySource(&Reference, "work", &Receipt.Source)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        Source.Content,
        Page.Content["Text"]["Text"].as_str().unwrap()
    );
    let Web = Source.Version.Provenance.Web.as_ref().unwrap();
    assert_eq!(Web.OriginalUrl, format!("{}/page", Fixture.Base));
    assert_eq!(Web.RawSha256, Page.Artifacts[0].Sha256);
    assert_eq!(
        Web.TextSha256,
        ArmillaryServerPorts::Digest(Source.Content.as_bytes())
    );
    assert!(!Web.Truncated);
    let Fake = MemorySourceWrite {
        OperationId: "fake".into(),
        SourceId: "fake".into(),
        ExpectedRevision: 0,
        Actor: MemorySourceActor::External,
        Provenance: Source.Version.Provenance,
        MediaType: "text/plain".into(),
        Content: Source.Content,
    };
    assert_eq!(
        Fixture
            .Host
            .ImportMemorySource(&Reference, "work", Fake)
            .await
            .unwrap_err()
            .Code,
        "Memory.SourceReserved"
    );
    // Collecting a second accepted page under the same key cannot replace it.
    let Second = Fixture
        .Host
        .Runtime
        .RunNodeTool(
            &Fixture.Context,
            Journal.as_ref(),
            &Fetch(&Fixture, "Second", "/page"),
        )
        .await
        .unwrap();
    let mut Changed = Request.clone();
    Changed.EvidenceArtifactId = Second.Content["Evidence"]["Id"].as_str().unwrap().into();
    assert_eq!(
        Fixture
            .Host
            .CollectResearchPage(&crate::Caller::LocalOwner, Changed)
            .await
            .unwrap_err()
            .Code,
        "Memory.ReceiptConflict"
    );
    let Config = Fixture.Host.Config.clone();
    Fixture.Host.Store.Close().await;
    drop(Journal);
    let Requests = Fixture.Requests.clone();
    // Release the old Host lock while keeping its temporary data directory.
    let _SavedRoot = std::mem::replace(&mut Fixture._Root, tempfile::tempdir().unwrap());
    drop(Fixture);
    let Reopened = Host::Open(
        Config,
        crate::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    assert_eq!(
        Reopened
            .CollectResearchPage(&crate::Caller::LocalOwner, Request)
            .await
            .unwrap(),
        Receipt
    );
    assert!(
        Reopened
            .ReadMemorySource(&Reference, "work", &Receipt.Source)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(Requests.load(Ordering::SeqCst), 2);
    Reopened.Stop().await;
}

#[tokio::test]
async fn CollectionRejectsForgedArtifactsSearchResultsQuotaAndRevokedArchive() {
    let Fixture = Fixture(2).await;
    let Journal = Fixture.Host.Store.Journal("s", &Fixture.Context.RunId);
    let Page = Fixture
        .Host
        .Runtime
        .RunNodeTool(
            &Fixture.Context,
            Journal.as_ref(),
            &Fetch(&Fixture, "page", "/page"),
        )
        .await
        .unwrap();
    let Reference = Archive(&Fixture, "pages", 65536).await;
    let mut Request = ResearchCollectRequest {
        OperationId: "collect".into(),
        SessionId: "s".into(),
        EvidenceArtifactId: Page.Content["Evidence"]["Id"].as_str().unwrap().into(),
        Archive: Reference.clone(),
    };
    let (_, Bytes) = Fixture
        .Host
        .Store
        .Artifact("s", &Request.EvidenceArtifactId)
        .await
        .unwrap();
    let Forged = Fixture
        .Host
        .Store
        .PublishArtifact(
            "s",
            &Bytes,
            "application/json",
            json!({"Kind":"ResearchPageEvidence"}),
        )
        .await
        .unwrap();
    let mut Bad = Request.clone();
    Bad.EvidenceArtifactId = Forged.Id;
    assert_eq!(
        Fixture
            .Host
            .CollectResearchPage(&crate::Caller::LocalOwner, Bad)
            .await
            .unwrap_err()
            .Code,
        "Research.EvidenceMissing"
    );
    let Search = Fixture
        .Host
        .Runtime
        .RunNodeTool(&Fixture.Context, Journal.as_ref(), &Search("Search"))
        .await
        .unwrap();
    let mut Bad = Request.clone();
    Bad.EvidenceArtifactId = Search.Content["Evidence"]["Id"].as_str().unwrap().into();
    assert_eq!(
        Fixture
            .Host
            .CollectResearchPage(&crate::Caller::LocalOwner, Bad)
            .await
            .unwrap_err()
            .Code,
        "Research.NotCollectable"
    );
    let Limited = Archive(&Fixture, "limited", 1).await;
    let mut Bad = Request.clone();
    Bad.Archive = Limited;
    assert_eq!(
        Fixture
            .Host
            .CollectResearchPage(&crate::Caller::LocalOwner, Bad)
            .await
            .unwrap_err()
            .Code,
        "Memory.Quota"
    );
    let mut Revoked = Fixture
        .Host
        .Config("MemoryArchives", "pages", 1)
        .await
        .unwrap();
    Revoked["Revision"] = json!(2);
    Revoked["WorkspaceIds"] = json!(["other"]);
    Fixture
        .Host
        .PublishConfig(&crate::Caller::LocalOwner, "MemoryArchives", 1, Revoked)
        .await
        .unwrap();
    Request.OperationId = "Revoked".into();
    assert_eq!(
        Fixture
            .Host
            .CollectResearchPage(&crate::Caller::LocalOwner, Request)
            .await
            .unwrap_err()
            .Code,
        "Memory.Workspace"
    );
}

#[tokio::test]
async fn ComposedHostPreservesConfiguredToolDeclarations() {
    let Fixture = Fixture(1).await;
    let Definitions = Fixture.Host.Tooling.Engine().Describe();
    let Attributes = |Name: &str| {
        &Definitions
            .iter()
            .find(|Spec| Spec.Name == Name)
            .expect("Configured tool is described")
            .Attributes
    };
    assert_eq!(Attributes("Read").DisplayKey, "File.Read");
    for Name in Tools {
        let Research = Attributes(Name);
        assert!(!Research.Capture && Research.SelfRecorded, "{Name}");
        assert_eq!(Research.Approval.Kind, ToolApprovalKind::Never, "{Name}");
    }
    for Spec in &Definitions {
        ArmillaryProtocol::ValidateDocument("ToolDefinition", &json!(Spec)).unwrap();
    }
    // An unconfigured provider cannot grant authority through a name-only fallback.
    for Name in [
        "Exec",
        "AgentStart",
        "MemoryWrite",
        "StartJob",
        "CronCreate",
    ] {
        assert!(!Definitions.iter().any(|Spec| Spec.Name == Name), "{Name}");
    }
}
