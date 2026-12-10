use super::*;
use ArmillaryCore::{AgentJournal, Journal, ModelOutput};
use axum::{Json, Router, response::Html, routing::get};
use std::sync::atomic::{AtomicUsize, Ordering};

struct Fixture {
    _root: tempfile::TempDir,
    host: Arc<Host>,
    context: SessionContext,
    requests: Arc<AtomicUsize>,
    base: String,
    server: tokio::task::JoinHandle<()>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}
async fn fixture(limit: u64) -> Fixture {
    let root = tempfile::tempdir().unwrap();
    let requests = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{addr}");
    let counter = requests.clone();
    let url = format!("{base}/page");
    let counter2 = requests.clone();
    let counter3 = requests.clone();
    let app = Router::new().route("/search",get(move || {let counter=counter.clone();let url=url.clone();async move {
        counter.fetch_add(1,Ordering::SeqCst);
        Json(json!({"results":[{"title":"Source","url":url,"content":"Search snippet"}],"unresponsive_engines":[["fixture","timeout"]]}))
    }})).route("/page",get(move || {let counter=counter2.clone();async move {
        counter.fetch_add(1,Ordering::SeqCst);Html("<html><head><script>bad()</script></head><body>Actual source 星月<script>bad()</script></body></html>")
    }})).route("/slow",get(move || {let counter=counter3.clone();async move {
        counter.fetch_add(1,Ordering::SeqCst);tokio::time::sleep(Duration::from_secs(5)).await;Html("late")
    }}));
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let config:HostConfig=serde_json::from_value(json!({"dataDir":root.path().join("data"),"workspaces":{"work":root.path(),"other":root.path()},"readDescription":"Read text","researchEgress":{"lan":{"mode":"direct"}},"toolDescriptions":{"WebSearch":"Search configured sources","WebFetch":"Read authorized web pages"}})).unwrap();
    let host = Host::open(config, crate::HostExtensions::default())
        .await
        .unwrap();
    // Manually exercise the real journals without racing the background scheduler.
    host.stop().await;
    let mut snapshot: SessionSnapshot =
        serde_json::from_str(include_str!("../../../../../fixtures/agents/session.json")).unwrap();
    let scope = json!({"id":"local","revision":1,"publicWeb":false,"allowedOrigins":[base],"allowedPorts":[addr.port()],"egressRef":"lan","maxRedirects":2,"timeoutMs":400,"maxWireBytes":4096,"maxDecodedBytes":8192,"maxTextBytes":4096});
    snapshot.recipe.permissions.allowedTools = TOOLS.iter().map(|name| name.to_string()).collect();
    snapshot.recipe.permissions.requireApproval.clear();
    snapshot.recipe.research=Some(serde_json::from_value(json!({"search":{"web":{"id":"search","revision":1}},"fetchScope":{"id":"local","revision":1},"budget":{"maxRequests":limit,"maxTotalBytes":32768}})).unwrap());
    snapshot.research=Some(serde_json::from_value(json!({"search":{"web":{"scope":scope,"instance":{"id":"local","revision":1,"provider":"searxng","endpoint":format!("{base}/search"),"scope":{"id":"local","revision":1},"maxConcurrency":2},"recipe":{"id":"search","revision":1,"instance":{"id":"local","revision":1},"nativeParameters":{"query":{"language":"en"}},"allowedOverrides":["/query/pageno"],"allowedDomains":[],"blockedDomains":[],"maxResults":10}}},"fetchScope":scope,"egressDigests":{}})).unwrap());
    snapshot
        .agentDefinitions
        .as_mut()
        .unwrap()
        .get_mut("research")
        .unwrap()
        .definition
        .tools = vec!["WebFetch".into()];
    host.research.pin(&mut snapshot).unwrap();
    snapshot.toolDefinitions = host
        .tools
        .describeFor(&snapshot)
        .into_iter()
        .filter(|spec| TOOLS.contains(&spec.name.as_str()))
        .collect();
    host.store
        .createSession(
            "s",
            "work",
            &snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let (run, _) = host
        .store
        .acceptRun(
            "s",
            "run",
            &serde_json::from_value(json!({"input":"research"})).unwrap(),
        )
        .await
        .unwrap();
    host.store
        .journal("s", &run.id)
        .transition(RunState::Running, None)
        .await
        .unwrap();
    let context = SessionContext {
        worktreeId: None,
        sessionId: "s".into(),
        runId: run.id,
        workspaceId: "work".into(),
        snapshot,
        control: Arc::new(Control::default()),
        modelTools: Default::default(),
        gatewaySelection: None,
        modelControls: None,
    };
    Fixture {
        _root: root,
        host,
        context,
        requests,
        base,
        server,
    }
}
fn search(id: &str) -> ToolCall {
    ToolCall {
        id: id.into(),
        name: "WebSearch".into(),
        arguments: json!({"binding":"web","query":"source","nativeOverrides":{}}),
    }
}
fn fetch(fixture: &Fixture, id: &str, path: &str) -> ToolCall {
    ToolCall {
        id: id.into(),
        name: "WebFetch".into(),
        arguments: json!({"url":format!("{}{path}",fixture.base)}),
    }
}

#[tokio::test]
async fn searchFetchCitationsAreSessionOwnedAndDurableWithoutMemory() {
    let fixture = fixture(2).await;
    let journal = fixture.host.store.journal("s", &fixture.context.runId);
    assert!(fixture.context.snapshot.recipe.sourceMemory.is_none());
    assert!(fixture.host.researchCapabilities().sessionToolsAvailable);
    let call = search("search");
    let result = fixture
        .host
        .runtime
        .runNodeTool(&fixture.context, journal.as_ref(), &call)
        .await
        .unwrap();
    assert!(!result.isError, "{:?}", result.content);
    let receipt = match &result.receipt {
        Some(EffectReceipt::Research(receipt)) => &receipt.research,
        _ => panic!("missing receipt"),
    };
    let (_, bytes) = fixture
        .host
        .store
        .artifact("s", &receipt.evidence.id)
        .await
        .unwrap();
    let evidence: ResearchSearchEvidence = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(evidence.results[0].snippet, "Search snippet");
    assert_eq!(evidence.partialErrors.len(), 1);
    assert!(matches!(evidence.owner, Some(ResearchCallOwner::Run(_))));
    assert!(
        fixture
            .host
            .store
            .artifact("other", &receipt.evidence.id)
            .await
            .is_err()
    );
    assert_eq!(
        result,
        fixture
            .host
            .runtime
            .runNodeTool(&fixture.context, journal.as_ref(), &call)
            .await
            .unwrap()
    );
    let page = fixture
        .host
        .runtime
        .runNodeTool(
            &fixture.context,
            journal.as_ref(),
            &fetch(&fixture, "page", "/page"),
        )
        .await
        .unwrap();
    assert!(!page.isError, "{:?}", page.content);
    let text = page.content["text"]["text"].as_str().unwrap();
    assert!(text.contains("Actual source 星月"));
    assert!(!text.contains("bad()"));
    assert_eq!(page.content["text"]["end"], text.len());
    assert_eq!(page.artifacts[0].mediaType, "application/octet-stream");
    let again = fixture
        .host
        .runtime
        .runNodeTool(&fixture.context, journal.as_ref(), &search("over-budget"))
        .await
        .unwrap();
    assert!(again.isError);
    assert_eq!(again.content["code"], "research.budgetExhausted");
    assert_eq!(fixture.requests.load(Ordering::SeqCst), 2);
    let events = fixture.host.store.events("s", 0, 256).await.unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.r#type == "tool.intent")
            .count(),
        3
    );
}

#[tokio::test]
async fn invalidOverridesScopeAndTamperedPreviewNeverDispatch() {
    let fixture = fixture(2).await;
    let journal = fixture.host.store.journal("s", &fixture.context.runId);
    let mut call = search("invalid");
    call.arguments["nativeOverrides"] = json!({"query":{"pageno":0}});
    let result = fixture
        .host
        .runtime
        .runNodeTool(&fixture.context, journal.as_ref(), &call)
        .await
        .unwrap();
    assert!(result.isError);
    call = search("endpoint");
    call.arguments["nativeOverrides"] = json!({"endpoint":"http://127.0.0.1:1"});
    assert!(
        fixture
            .host
            .tools
            .prepare(&fixture.context, &call)
            .await
            .is_err()
    );
    let mut call = fetch(&fixture, "denied", "/page");
    call.arguments["url"] = json!("http://169.254.169.254/latest");
    assert!(
        fixture
            .host
            .tools
            .prepare(&fixture.context, &call)
            .await
            .is_err()
    );
    let call = fetch(&fixture, "tamper", "/page");
    let mut preview = fixture
        .host
        .tools
        .prepare(&fixture.context, &call)
        .await
        .unwrap()
        .unwrap();
    if let ToolPreview::Research(preview) = &mut preview {
        preview.research.scope.publicWeb = true;
    }
    assert_eq!(
        fixture
            .host
            .tools
            .invokePrepared(&fixture.context, &call, Some(&preview), journal.as_ref())
            .await
            .unwrap_err()
            .code,
        "tool.invalidPreview"
    );
    assert_eq!(fixture.requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn timeoutAfterSendRetainsBudgetAndRequiresReconciliation() {
    let fixture = fixture(1).await;
    let journal = fixture.host.store.journal("s", &fixture.context.runId);
    let call = fetch(&fixture, "slow", "/slow");
    assert_eq!(
        fixture
            .host
            .runtime
            .runNodeTool(&fixture.context, journal.as_ref(), &call)
            .await
            .unwrap_err()
            .code,
        "tool.effectUnknown"
    );
    assert!(
        fixture
            .host
            .runtime
            .runNodeTool(&fixture.context, journal.as_ref(), &call)
            .await
            .is_err()
    );
    fixture.host.store.recover().await.unwrap();
    assert_eq!(
        fixture
            .host
            .store
            .run(&fixture.context.runId)
            .await
            .unwrap()
            .state,
        RunState::ReconcileRequired
    );
    assert_eq!(fixture.requests.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn childUsesFrozenBindingsPrivateReceiptsAndSharedParentBudget() {
    let fixture = fixture(2).await;
    let parent = fixture.host.store.journal("s", &fixture.context.runId);
    let result = fixture
        .host
        .runtime
        .runNodeTool(
            &fixture.context,
            parent.as_ref(),
            &fetch(&fixture, "same", "/page"),
        )
        .await
        .unwrap();
    let accepted=fixture.host.store.acceptAgent("s","child",&serde_json::from_value(json!({"agent":"research","input":"read","origin":{"kind":"run","runId":fixture.context.runId},"budget":{"maxTurns":8,"maxOutputTokens":100,"maxTokensPerTurn":100,"timeoutSeconds":300},"contextMode":"empty","mode":"background"})).unwrap()).await.unwrap();
    fixture
        .host
        .store
        .claimAgentExecution("s", &accepted.agentId, &accepted.executionId)
        .await
        .unwrap();
    let mut context = fixture.context.clone();
    context.runId = accepted.executionId.clone();
    context.snapshot = fixture
        .host
        .store
        .agentExecutionSnapshot("s", &accepted.agentId, &accepted.executionId)
        .await
        .unwrap();
    let journal = fixture
        .host
        .store
        .agentJournal(
            "s",
            &accepted.agentId,
            &accepted.executionId,
            context.control.cancel.clone(),
        )
        .await
        .unwrap();
    let call = fetch(&fixture, "same", "/page");
    let mut message = ArmillaryCore::textMessage("assistant", "");
    message.blocks = vec![ContentBlock {
        kind: "toolCall".into(),
        text: None,
        toolCall: Some(call.clone()),
        toolResult: None,
        artifact: None,
        nativeTool: None,
    }];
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
    let child = fixture
        .host
        .runtime
        .runNodeTool(&context, journal.as_ref(), &call)
        .await
        .unwrap();
    assert!(!child.isError, "{:?}", child.content);
    assert_ne!(
        child.content["evidence"]["id"],
        result.content["evidence"]["id"]
    );
    let (_, bytes) = fixture
        .host
        .store
        .artifact("s", child.content["evidence"]["id"].as_str().unwrap())
        .await
        .unwrap();
    let evidence: ResearchPageEvidence = serde_json::from_slice(&bytes).unwrap();
    assert!(matches!(evidence.owner, Some(ResearchCallOwner::Agent(_))));
    assert_eq!(
        child,
        fixture
            .host
            .runtime
            .runNodeTool(&context, journal.as_ref(), &call)
            .await
            .unwrap()
    );
    let exhausted = fixture
        .host
        .runtime
        .runNodeTool(&fixture.context, parent.as_ref(), &search("over"))
        .await
        .unwrap();
    assert_eq!(exhausted.content["code"], "research.budgetExhausted");
    assert_eq!(fixture.requests.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn committedEvidenceSurvivesLostOuterAcknowledgement() {
    let fixture = fixture(1).await;
    let call = fetch(&fixture, "lost-ack", "/page");
    let journal = fixture.host.store.journal("s", &fixture.context.runId);
    let preview = fixture
        .host
        .tools
        .prepare(&fixture.context, &call)
        .await
        .unwrap()
        .unwrap();
    journal
        .beginPreparedCall(
            &call,
            &SideEffect::Reconcile,
            Some(&preview),
            &ArmillaryCore::ToolAttributePolicy::plain(&call.name),
        )
        .await
        .unwrap();
    let result = fixture
        .host
        .tools
        .invokePrepared(&fixture.context, &call, Some(&preview), journal.as_ref())
        .await
        .unwrap();
    // Deliberately omit the Runtime's record_call_result and finish_call.
    assert_eq!(
        journal.savedCall(&call).await.unwrap(),
        Some(result.clone())
    );
    fixture.host.store.recover().await.unwrap();
    assert_eq!(
        fixture
            .host
            .store
            .run(&fixture.context.runId)
            .await
            .unwrap()
            .state,
        RunState::Interrupted
    );
    assert_eq!(
        fixture
            .host
            .runtime
            .runNodeTool(&fixture.context, journal.as_ref(), &call)
            .await
            .unwrap(),
        result
    );
    assert_eq!(fixture.requests.load(Ordering::SeqCst), 1);
    assert_eq!(
        fixture
            .host
            .store
            .events("s", 0, 128)
            .await
            .unwrap()
            .iter()
            .filter(|event| event.r#type == "tool.result")
            .count(),
        1
    );
}

#[tokio::test]
async fn workflowNodeUsesSameResearchToolAndOriginatingRunAllowance() {
    let fixture = fixture(1).await;
    let parent = fixture.host.store.journal("s", &fixture.context.runId);
    let start: ToolCall =
        serde_json::from_value(json!({"id":"job","name":"StartJob","arguments":{}})).unwrap();
    let plan=ArmillaryCore::jobPreview(serde_json::from_value(json!({"kind":"escapement","executorDigest":"fixture","sideEffect":"none","input":{},"prepared":{"workflowBudget":{"maxTurns":4,"maxOutputTokens":4096}},"timeoutSeconds":300,"outputLimitBytes":4096})).unwrap());
    parent
        .beginPreparedCall(
            &start,
            &SideEffect::Idempotent,
            Some(&plan),
            &ArmillaryCore::ToolAttributePolicy::plain(&start.name),
        )
        .await
        .unwrap();
    let ToolPreview::Job(plan) = plan else {
        panic!("job preview")
    };
    let (job, _, _) = fixture
        .host
        .store
        .acceptJob(&fixture.context, &start, &plan, 4)
        .await
        .unwrap();
    fixture
        .host
        .store
        .startJob("s", &job.summary.id)
        .await
        .unwrap();
    let node:WorkflowNode=serde_json::from_value(json!({"id":"research","kind":"toolWithEffects","dependsOn":[],"config":{},"input":{},"maxAttempts":2,"timeoutSeconds":20})).unwrap();
    fixture
        .host
        .store
        .beginWorkflowStep("s", &job.summary.id, "research", &node, &json!({}), false)
        .await
        .unwrap();
    let node = ArmillaryCore::Workflow::NodeContext {
        session: fixture.context.clone(),
        workflowId: job.summary.id,
        nodeId: "research".into(),
        attempt: 1,
        stepPath: "research".into(),
        deadline: tokio::time::Instant::now() + Duration::from_secs(20),
    };
    let journal = fixture
        .host
        .store
        .workflowJournal(node.clone(), None, json!({}))
        .await
        .unwrap();
    let call = fetch(&fixture, "node", "/page");
    let nodes = crate::WorkflowAgents::nodes(
        fixture.host.store.clone(),
        fixture.host.driver.clone(),
        fixture.host.inference.clone(),
        fixture.host.tools.clone(),
        fixture.host.hooks.clone(),
        Arc::new(std::sync::OnceLock::new()),
        Vec::new(),
    );
    let executor = nodes
        .iter()
        .find(|node| node.specification().kind == "toolWithEffects")
        .unwrap();
    executor
        .validateSession(&fixture.context.snapshot, &json!({"tool":"WebFetch"}))
        .unwrap();
    let result: ToolResult = serde_json::from_value(
        executor
            .execute(&node, &json!({"tool":"WebFetch"}), &call.arguments)
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(!result.isError, "{:?}", result.content);
    assert_eq!(
        journal.savedCall(&call).await.unwrap(),
        Some(result.clone())
    );
    let (_, bytes) = fixture
        .host
        .store
        .artifact("s", result.content["evidence"]["id"].as_str().unwrap())
        .await
        .unwrap();
    let evidence: ResearchPageEvidence = serde_json::from_slice(&bytes).unwrap();
    assert!(matches!(
        evidence.owner,
        Some(ResearchCallOwner::Workflow(_))
    ));
    let exhausted = fixture
        .host
        .runtime
        .runNodeTool(&fixture.context, parent.as_ref(), &search("over"))
        .await
        .unwrap();
    assert_eq!(exhausted.content["code"], "research.budgetExhausted");
    assert_eq!(fixture.requests.load(Ordering::SeqCst), 1);
}

async fn archive(fixture: &Fixture, id: &str, maxSourceBytes: u64) -> VersionRef {
    fixture.host.publishConfig(&crate::Caller::LocalOwner, "memoryArchives",0,json!({"id":id,"revision":1,"identity":{"authority":fixture.host.hostId,"spaceId":id},"scope":{"kind":"project","key":"work"},"workspaceIds":["work"],"maxSourceBytes":maxSourceBytes,"maxTotalBytes":1048576,"maxVersions":20})).await.unwrap();
    VersionRef {
        id: id.into(),
        revision: 1,
    }
}
#[tokio::test]
async fn selectedPageCollectionPreservesExactSourceAndReusesItsOperation() {
    let mut fixture = fixture(2).await;
    let journal = fixture.host.store.journal("s", &fixture.context.runId);
    let page = fixture
        .host
        .runtime
        .runNodeTool(
            &fixture.context,
            journal.as_ref(),
            &fetch(&fixture, "page", "/page"),
        )
        .await
        .unwrap();
    let reference = archive(&fixture, "pages", 65536).await;
    let request = ResearchCollectRequest {
        operationId: "selected-page".into(),
        sessionId: "s".into(),
        evidenceArtifactId: page.content["evidence"]["id"].as_str().unwrap().into(),
        archive: reference.clone(),
    };
    let receipt = fixture
        .host
        .collectResearchPage(&crate::Caller::LocalOwner, request.clone())
        .await
        .unwrap();
    assert_eq!(
        fixture
            .host
            .collectResearchPage(&crate::Caller::LocalOwner, request.clone())
            .await
            .unwrap(),
        receipt
    );
    let mut moved = request.clone();
    moved.archive = archive(&fixture, "other-pages", 65536).await;
    assert_eq!(
        fixture
            .host
            .collectResearchPage(&crate::Caller::LocalOwner, moved.clone())
            .await
            .unwrap_err()
            .code,
        "memory.receiptConflict"
    );
    moved.operationId = "separate-authorized-copy".into();
    assert_eq!(
        fixture
            .host
            .collectResearchPage(&crate::Caller::LocalOwner, moved)
            .await
            .unwrap()
            .source
            .space
            .spaceId,
        "other-pages"
    );
    let source = fixture
        .host
        .readMemorySource(&reference, "work", &receipt.source)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        source.content,
        page.content["text"]["text"].as_str().unwrap()
    );
    let web = source.version.provenance.web.as_ref().unwrap();
    assert_eq!(web.originalUrl, format!("{}/page", fixture.base));
    assert_eq!(web.rawSha256, page.artifacts[0].sha256);
    assert_eq!(
        web.textSha256,
        ArmillaryCore::digest(source.content.as_bytes())
    );
    assert!(!web.truncated);
    let fake = MemorySourceWrite {
        operationId: "fake".into(),
        sourceId: "fake".into(),
        expectedRevision: 0,
        actor: MemorySourceActor::External,
        provenance: source.version.provenance,
        mediaType: "text/plain".into(),
        content: source.content,
    };
    assert_eq!(
        fixture
            .host
            .importMemorySource(&reference, "work", fake)
            .await
            .unwrap_err()
            .code,
        "memory.sourceReserved"
    );
    // Collecting a second accepted page under the same key cannot replace it.
    let second = fixture
        .host
        .runtime
        .runNodeTool(
            &fixture.context,
            journal.as_ref(),
            &fetch(&fixture, "second", "/page"),
        )
        .await
        .unwrap();
    let mut changed = request.clone();
    changed.evidenceArtifactId = second.content["evidence"]["id"].as_str().unwrap().into();
    assert_eq!(
        fixture
            .host
            .collectResearchPage(&crate::Caller::LocalOwner, changed)
            .await
            .unwrap_err()
            .code,
        "memory.receiptConflict"
    );
    let config = fixture.host.config.clone();
    fixture.host.store.close().await;
    drop(journal);
    let requests = fixture.requests.clone();
    // Release the old Host lock while keeping its temporary data directory.
    let _savedRoot = std::mem::replace(&mut fixture._root, tempfile::tempdir().unwrap());
    drop(fixture);
    let reopened = Host::open(config, crate::HostExtensions::default())
        .await
        .unwrap();
    assert_eq!(
        reopened
            .collectResearchPage(&crate::Caller::LocalOwner, request)
            .await
            .unwrap(),
        receipt
    );
    assert!(
        reopened
            .readMemorySource(&reference, "work", &receipt.source)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(requests.load(Ordering::SeqCst), 2);
    reopened.stop().await;
}

#[tokio::test]
async fn collectionRejectsForgedArtifactsSearchResultsQuotaAndRevokedArchive() {
    let fixture = fixture(2).await;
    let journal = fixture.host.store.journal("s", &fixture.context.runId);
    let page = fixture
        .host
        .runtime
        .runNodeTool(
            &fixture.context,
            journal.as_ref(),
            &fetch(&fixture, "page", "/page"),
        )
        .await
        .unwrap();
    let reference = archive(&fixture, "pages", 65536).await;
    let mut request = ResearchCollectRequest {
        operationId: "collect".into(),
        sessionId: "s".into(),
        evidenceArtifactId: page.content["evidence"]["id"].as_str().unwrap().into(),
        archive: reference.clone(),
    };
    let (_, bytes) = fixture
        .host
        .store
        .artifact("s", &request.evidenceArtifactId)
        .await
        .unwrap();
    let forged = fixture
        .host
        .store
        .publishArtifact(
            "s",
            &bytes,
            "application/json",
            json!({"kind":"ResearchPageEvidence"}),
        )
        .await
        .unwrap();
    let mut bad = request.clone();
    bad.evidenceArtifactId = forged.id;
    assert_eq!(
        fixture
            .host
            .collectResearchPage(&crate::Caller::LocalOwner, bad)
            .await
            .unwrap_err()
            .code,
        "research.evidenceMissing"
    );
    let search = fixture
        .host
        .runtime
        .runNodeTool(&fixture.context, journal.as_ref(), &search("search"))
        .await
        .unwrap();
    let mut bad = request.clone();
    bad.evidenceArtifactId = search.content["evidence"]["id"].as_str().unwrap().into();
    assert_eq!(
        fixture
            .host
            .collectResearchPage(&crate::Caller::LocalOwner, bad)
            .await
            .unwrap_err()
            .code,
        "research.notCollectable"
    );
    let limited = archive(&fixture, "limited", 1).await;
    let mut bad = request.clone();
    bad.archive = limited;
    assert_eq!(
        fixture
            .host
            .collectResearchPage(&crate::Caller::LocalOwner, bad)
            .await
            .unwrap_err()
            .code,
        "memory.quota"
    );
    let mut revoked = fixture
        .host
        .config("memoryArchives", "pages", 1)
        .await
        .unwrap();
    revoked["revision"] = json!(2);
    revoked["workspaceIds"] = json!(["other"]);
    fixture
        .host
        .publishConfig(&crate::Caller::LocalOwner, "memoryArchives", 1, revoked)
        .await
        .unwrap();
    request.operationId = "revoked".into();
    assert_eq!(
        fixture
            .host
            .collectResearchPage(&crate::Caller::LocalOwner, request)
            .await
            .unwrap_err()
            .code,
        "memory.workspace"
    );
}

#[tokio::test]
async fn composedHostPreservesConfiguredToolDeclarations() {
    let fixture = fixture(1).await;
    let definitions = fixture.host.tools.describe();
    let attributes = |name: &str| {
        &definitions
            .iter()
            .find(|spec| spec.name == name)
            .expect("Configured tool is described")
            .attributes
    };
    assert_eq!(attributes("Read").displayKey, "file.read");
    for name in TOOLS {
        let research = attributes(name);
        assert!(!research.capture && research.selfRecorded, "{name}");
        assert_eq!(research.approval.kind, ToolApprovalKind::Never, "{name}");
    }
    for spec in &definitions {
        ArmillaryProtocol::ValidateDocument("ToolDefinition", &json!(spec)).unwrap();
    }
    // An unconfigured provider cannot grant authority through a name-only fallback.
    for name in [
        "Exec",
        "AgentStart",
        "MemoryWrite",
        "StartJob",
        "CronCreate",
    ] {
        assert!(!definitions.iter().any(|spec| spec.name == name), "{name}");
    }
}
