#[path = "Support/ModelRoutes.rs"]
mod ModelRoutes;
#[path = "WorkflowAgents/Effects.rs"]
mod WorkflowEffects;
use ArmillaryCore::id;
use ArmillaryHost::{Host, HostConfig};
use ArmillaryProtocol::*;
use axum::{Json, Router, extract::State, http::header, response::IntoResponse, routing::post};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::sync::{Mutex, Semaphore};

struct Backend {
    requests: Mutex<Vec<Value>>,
    gate: Semaphore,
}
impl Default for Backend {
    fn default() -> Self {
        Self {
            requests: Mutex::new(Vec::new()),
            gate: Semaphore::new(0),
        }
    }
}
async fn chat(State(backend): State<Arc<Backend>>, Json(body): Json<Value>) -> impl IntoResponse {
    backend.requests.lock().await.push(body.clone());
    let messages = body["messages"].as_array().unwrap();
    let last = messages.last().unwrap();
    let first = messages
        .iter()
        .find(|message| message["role"] == "user")
        .unwrap()["content"]
        .as_str()
        .unwrap();
    let mut calls = vec![];
    let text;
    if body["model"] == "root" {
        if last["role"] == "tool" {
            text = "Submitted".to_owned();
        } else {
            text = String::new();
            calls.push(json!({"index":0,"id":"launch","type":"function","function":{"name":"StartJob","arguments":json!({"kind":"escapement","input":{"workflow":"flow","input":{}}}).to_string()}}));
        }
    } else {
        if first == "blocked" || first == "pause" {
            backend.gate.acquire().await.unwrap().forget();
        }
        let count = messages
            .iter()
            .filter(|message| message["role"] == "assistant")
            .count();
        if first == "crash" && count > 0 {
            backend.gate.acquire().await.unwrap().forget();
        }
        let rounds = if first == "accepted-once" {
            0
        } else if first == "pages" {
            5
        } else {
            1
        };
        if count < rounds {
            text = String::new();
            calls.push(json!({"index":0,"id":format!("read-{count}"),"type":"function","function":{"name":if first == "denied" {"Write"} else {"Read"},"arguments":json!({"path":"input.txt"}).to_string()}}));
            if first == "effect" {
                calls[0]["function"]["name"] = json!("Write");
                calls[0]["function"]["arguments"]=json!(json!({"path":"agent.txt","expectedVersion":"missing","content":"agent effect"}).to_string());
            }
            if first == "partial" {
                calls.push(json!({"index":1,"id":"pending","type":"function","function":{"name":"CallCapability","arguments":json!({"binding":"slow","input":{"texts":["pause"]}}).to_string()}}));
            }
        } else {
            text = if first == "accepted-once" {
                "accepted gateway result".to_owned()
            } else {
                messages
                    .iter()
                    .filter(|message| message["role"] == "tool")
                    .map(|message| message["content"].as_str().unwrap())
                    .collect::<Vec<_>>()
                    .join("\n")
            };
        }
    }
    let delta = if calls.is_empty() {
        json!({"content":text})
    } else {
        json!({"tool_calls":calls})
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":delta,"finish_reason":if calls.is_empty(){"stop"}else{"tool_calls"}}]}),
            json!({"choices":[],"usage":{"completion_tokens":7}})
        ),
    )
}
async fn embed(State(backend): State<Arc<Backend>>, Json(body): Json<Value>) -> Json<Value> {
    backend
        .requests
        .lock()
        .await
        .push(json!({"embedding":true}));
    backend.gate.acquire().await.unwrap().forget();
    Json(json!({"model":body["model"],"data":[{"index":0,"embedding":[1.0,2.0]}]}))
}
fn node(name: &str, kind: &str, input: Value, config: Value) -> Value {
    json!({"id":name,"kind":kind,"config":config,"input":input,"dependsOn":[],"timeoutSeconds":30,"maxAttempts":3})
}
fn agent(input: &str) -> Value {
    node(
        "agent",
        "agent",
        json!(input),
        json!({"model":"helper","prompt":"review","tools":["Read"],"maxTurns":8,"maxOutputTokens":2048,"maxTokensPerTurn":128}),
    )
}
struct Fixture {
    dir: tempfile::TempDir,
    host: Arc<Host>,
    backend: Arc<Backend>,
    _task: tokio::task::JoinHandle<()>,
}
impl Fixture {
    async fn new(nodes: Vec<Value>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("input.txt"), "persisted original 星").unwrap();
        let backend = Arc::new(Backend::default());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let serverState = backend.clone();
        let task = tokio::spawn(async move {
            axum::serve(
                listener,
                Router::new()
                    .route("/v1/chat/completions", post(chat))
                    .route("/v1/embeddings", post(embed))
                    .with_state(serverState),
            )
            .await
            .unwrap();
        });
        let config:HostConfig = serde_json::from_value(json!({"toolDescriptions":{"Write":"Write a versioned file.","Edit":"Edit a versioned file."},"capabilityDescription":"Invoke a bound capability.","dataDir":dir.path().join("data"),"workspaces":{"work":dir.path()},"jobs":{"workflowDescription":"Submit a workflow.","maxConcurrent":2,"maxActivePerSession":4,"descriptions":{"StartJob":"Submit.","GetJob":"Inspect.","CancelJob":"Cancel."}}})).unwrap();
        let host = Host::open(config, ArmillaryHost::HostExtensions::default())
            .await
            .unwrap();
        for name in ["root", "helper"] {
            host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "instances",0,json!({"id":name,"revision":1,"driver":"vLLM","endpoint":endpoint,"resourceGroup":name,"maxConcurrency":2,"parameters":{"contextMeter":"utf8Estimate"}})).await.unwrap();
            host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "bindings",0,json!({"id":name,"revision":1,"instance":{"id":name,"revision":1},"providerModel":name,"parameters":{},"contextTokens":32768,"maxOutputTokens":1024,"capabilities":["chat"],"recipe":{"version":"1","profile":"agent"}})).await.unwrap();
        }
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner,
            "prompts",
            0,
            json!({"id":"review","revision":1,"content":"Configured review prompt.","variables":[]}),
        )
        .await
        .unwrap();
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "workflows",0,json!({"id":"flow","revision":1,"inputSchema":{"type":"object"},"outputSchema":{},"nodes":nodes,"output":{"$step":nodes[0]["id"],"pointer":""},"maxConcurrent":2,"timeoutSeconds":120})).await.unwrap();
        crate::ModelRoutes::single(&host.store, "root", 1).await;
        crate::ModelRoutes::single(&host.store, "helper", 1).await;
        let mut recipe = json!({"id":"r","revision":1,"modelRoute":{"id":"root","revision":1},"modelRoutes":[{"modelBinding":{"id":"helper","revision":1},"route":{"id":"helper","revision":1}}],"modelBindings":{"helper":{"id":"helper","revision":1}},"workflowBindings":{"flow":{"id":"flow","revision":1}},"prompts":{"system":{"mode":"none"},"review":{"mode":"reference","reference":{"id":"review","revision":1}}},"permissions":{"allowedTools":["Read","StartJob","GetJob","CancelJob"],"requireApproval":["StartJob"]},"budget":{"maxTurns":8,"maxOutputTokens":4096,"timeoutSeconds":30}});
        if nodes
            .iter()
            .any(|node| node["kind"] == "toolWithEffects" || node["kind"] == "agentWithEffects")
        {
            recipe["permissions"]["allowedTools"]
                .as_array_mut()
                .unwrap()
                .extend([json!("Write"), json!("Edit")]);
            recipe["permissions"]["requireApproval"]
                .as_array_mut()
                .unwrap()
                .extend([json!("Write"), json!("Edit")]);
        }
        if nodes.iter().any(|node| node["input"] == "partial") {
            host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "instances",0,json!({"id":"slow","revision":1,"driver":"OpenAI-Embeddings","endpoint":endpoint,"resourceGroup":"slow","maxConcurrency":1,"parameters":{}})).await.unwrap();
            host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "capabilities",0,json!({"id":"text.embedding","revision":1,"version":"1.0.0","inputSchema":{"type":"object","required":["texts"]},"outputSchema":{"type":"object","required":["vectors","dimensions"]},"parametersSchema":{"type":"object","additionalProperties":false},"streaming":false,"sideEffect":"none"})).await.unwrap();
            host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "capabilityBindings",0,json!({"id":"slow","revision":1,"capability":{"id":"text.embedding","revision":1},"instance":{"id":"slow","revision":1},"model":"fixture","parameters":{},"timeoutSeconds":30,"maxOutputBytes":4096})).await.unwrap();
            recipe["capabilityBindings"] = json!({"slow":{"id":"slow","revision":1}});
            recipe["permissions"]["allowedTools"]
                .as_array_mut()
                .unwrap()
                .push(json!("CallCapability"));
        }
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "memorySpaces",0,json!({"id":"parent-memory","revision":1,"store":"sqliteMemory","retriever":"textMemory","namespace":"parent","workspaceIds":["work"],"maxDocumentBytes":131072,"maxTotalBytes":16777216,"maxDocuments":1024})).await.unwrap();
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "prompts",0,json!({"id":"memory","revision":1,"content":"PRIVATE MAIN AGENT MEMORY INSTRUCTIONS","variables":[]})).await.unwrap();
        recipe["memory"] = json!({"bindings":{"project":{"space":{"id":"parent-memory","revision":1},"writable":false}},"indexMaxLines":200,"indexMaxBytes":25000});
        recipe["prompts"]["memory"] =
            json!({"mode":"reference","reference":{"id":"memory","revision":1}});
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "recipes", 0, recipe)
            .await
            .unwrap();
        Self {
            dir,
            host,
            backend,
            _task: task,
        }
    }
    async fn session(&self) -> ArmillaryCore::Result<SessionView> {
        self.host
            .createSession(
                &ArmillaryHost::Caller::LocalOwner,
                SessionCreate {
                    anonymous: None,
                    approvalMode: None,
                    worktree: None,
                    model: None,
                    controls: None,
                    recipe: VersionRef {
                        id: "r".into(),
                        revision: 1,
                    }
                    .into(),
                    workspaceId: "work".into(),
                },
            )
            .await
    }
    async fn launch(&self) -> (String, String) {
        let session = self.session().await.unwrap().id;
        let run = self
            .host
            .startRun(
                &ArmillaryHost::Caller::LocalOwner,
                &session,
                &id(),
                RunRequest {
                    compactionWindow: None,
                    controls: None,
                    compaction: None,
                    skill: None,
                    workflow: None,
                    input: "launch".into(),
                    attemptOf: None,
                    attachments: None,
                },
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let snapshot = self
                    .host
                    .snapshot(&ArmillaryHost::Caller::LocalOwner, &session)
                    .await
                    .unwrap();
                for approval in
                    snapshot["approvals"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter(|approval| {
                            approval["status"] == "pending" && approval["workflow"].is_null()
                        })
                {
                    assert!(approval["preview"]["job"]["prepared"]["nodeDependencies"].is_object());
                    self.host
                        .decidePreparedApproval(
                            &ArmillaryHost::Caller::LocalOwner,
                            approval["id"].as_str().unwrap(),
                            "approve",
                            approval["preview"]["digest"].as_str(),
                        )
                        .await
                        .unwrap();
                }
                if self
                    .host
                    .run(&ArmillaryHost::Caller::LocalOwner, &run.id)
                    .await
                    .unwrap()
                    .state
                    == RunState::Completed
                {
                    let jobs = self
                        .host
                        .jobs(&ArmillaryHost::Caller::LocalOwner, &session, None)
                        .await
                        .unwrap();
                    return (session, jobs.items[0].id.clone());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }
    async fn wait(&self, session: &str, jobId: &str, want: JobState) -> JobView {
        let result = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let job = self
                    .host
                    .job(&ArmillaryHost::Caller::LocalOwner, session, jobId)
                    .await
                    .unwrap();
                if job.summary.state == want {
                    return job;
                }
                assert!(
                    matches!(
                        job.summary.state,
                        JobState::Queued | JobState::Running | JobState::Waiting
                    ),
                    "{job:?}"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        match result {
            Ok(job) => job,
            Err(error) => panic!(
                "waiting for {want:?}: {error:?}; current={:?}",
                self.host
                    .job(&ArmillaryHost::Caller::LocalOwner, session, jobId)
                    .await
            ),
        }
    }
    async fn sampled(&self, count: usize) {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if self
                    .backend
                    .requests
                    .lock()
                    .await
                    .iter()
                    .filter(|request| request["model"] == "helper")
                    .count()
                    >= count
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|error| panic!("timed out awaiting helper request {count}: {error:?}"));
    }
}

#[tokio::test]
async fn agentAndToolNodesPinDependenciesAndKeepTranscriptsPrivate() {
    let fixture = Fixture::new(vec![
        agent("ordinary"),
        node(
            "read",
            "tool",
            json!({"path":"input.txt"}),
            json!({"tool":"Read"}),
        ),
    ])
    .await;
    let (sessionId, jobId) = fixture.launch().await;
    let done = fixture.wait(&sessionId, &jobId, JobState::Completed).await;
    let steps = done.workflowSteps.as_ref().unwrap();
    let output = steps
        .iter()
        .find(|step| step.nodeId == "agent")
        .unwrap()
        .output
        .as_ref()
        .unwrap();
    assert!(
        output["text"]
            .as_str()
            .unwrap()
            .contains("persisted original")
    );
    assert_eq!(output["turns"], 2);
    assert_eq!(output["chargedTokens"], 14);
    assert_eq!(output["artifacts"].as_array().unwrap().len(), 1);
    let page = fixture
        .host
        .workflowActivities(
            &ArmillaryHost::Caller::LocalOwner,
            &sessionId,
            &jobId,
            "agent",
            0,
        )
        .await
        .unwrap();
    assert_eq!(page.items.len(), 3);
    assert!(
        page.items
            .iter()
            .all(|activity| activity.state == WorkflowActivityState::Completed)
    );
    ArmillaryProtocol::ValidateDocument("WorkflowActivityPage", &json!(page)).unwrap();
    assert_eq!(
        fixture
            .host
            .workflowActivities(
                &ArmillaryHost::Caller::LocalOwner,
                &sessionId,
                &jobId,
                "read",
                0
            )
            .await
            .unwrap()
            .items
            .len(),
        1
    );
    let other = fixture.session().await.unwrap();
    assert!(
        fixture
            .host
            .workflowActivities(
                &ArmillaryHost::Caller::LocalOwner,
                &other.id,
                &jobId,
                "agent",
                0
            )
            .await
            .is_err()
    );
    assert!(
        fixture
            .host
            .workflowActivities(
                &ArmillaryHost::Caller::LocalOwner,
                &sessionId,
                &jobId,
                "agent/../read",
                0
            )
            .await
            .is_err()
    );
    assert!(
        fixture
            .host
            .workflowActivities(
                &ArmillaryHost::Caller::LocalOwner,
                &sessionId,
                &jobId,
                "agent",
                u64::MAX
            )
            .await
            .is_err()
    );
    let parent = fixture
        .host
        .snapshot(&ArmillaryHost::Caller::LocalOwner, &sessionId)
        .await
        .unwrap();
    assert!(
        !parent["messages"]
            .to_string()
            .contains("persisted original")
    );
    let requests = fixture.backend.requests.lock().await;
    for request in requests
        .iter()
        .filter(|request| request["model"] == "helper")
    {
        assert_eq!(
            request["messages"][0]["content"],
            "Configured review prompt."
        );
        assert!(!request.to_string().contains("PRIVATE MAIN AGENT MEMORY"));
        assert!(!request.to_string().contains("memoryContext"));
        assert_eq!(request["tools"].as_array().unwrap().len(), 1);
        assert_eq!(request["tools"][0]["function"]["name"], "Read");
    }
    drop(requests);
    fixture.host.stop().await;
}

#[tokio::test]
async fn activitiesPaginateAndToolDenialsAreRecordedWithoutEffects() {
    let fixture = Fixture::new(vec![agent("pages")]).await;
    let (sessionId, jobId) = fixture.launch().await;
    fixture.wait(&sessionId, &jobId, JobState::Completed).await;
    let first = fixture
        .host
        .workflowActivities(
            &ArmillaryHost::Caller::LocalOwner,
            &sessionId,
            &jobId,
            "agent",
            0,
        )
        .await
        .unwrap();
    assert_eq!(first.items.len(), 8);
    assert!(!first.complete);
    let second = fixture
        .host
        .workflowActivities(
            &ArmillaryHost::Caller::LocalOwner,
            &sessionId,
            &jobId,
            "agent",
            first.nextCursor.parse().unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(second.items.len(), 3);
    assert!(second.complete);
    assert!(
        second.items[0].sequence.parse::<u64>().unwrap() > first.nextCursor.parse::<u64>().unwrap()
    );
    fixture.host.stop().await;
    let fixture = Fixture::new(vec![agent("denied")]).await;
    let (sessionId, jobId) = fixture.launch().await;
    fixture.wait(&sessionId, &jobId, JobState::Completed).await;
    let page = fixture
        .host
        .workflowActivities(
            &ArmillaryHost::Caller::LocalOwner,
            &sessionId,
            &jobId,
            "agent",
            0,
        )
        .await
        .unwrap();
    assert_eq!(page.items[1].result.as_ref().unwrap()["isError"], true);
    assert_eq!(
        std::fs::read_to_string(fixture.dir.path().join("input.txt")).unwrap(),
        "persisted original 星"
    );
    fixture.host.stop().await;
}

#[tokio::test]
async fn rejectsUnknownModelsPromptsToolsAndExpandedBudgetsAtSessionBinding() {
    for (key, value) in [
        ("model", json!("missing")),
        ("prompt", json!("missing")),
        ("tools", json!(["StartJob"])),
        ("tools", json!(["Write"])),
        ("maxTurns", json!(9)),
        ("maxOutputTokens", json!(8192)),
        ("maxTokensPerTurn", json!(2048)),
    ] {
        let mut node = agent("ordinary");
        node["config"][key] = value;
        let fixture = Fixture::new(vec![node]).await;
        assert!(fixture.session().await.is_err(), "{key}");
        fixture.host.stop().await;
    }
}

#[tokio::test]
async fn pauseBlocksToolDispatchAndCancelPropagatesToSampling() {
    let fixture = Fixture::new(vec![agent("pause")]).await;
    let (sessionId, jobId) = fixture.launch().await;
    fixture.sampled(1).await;
    fixture
        .host
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &sessionId, "pause")
        .await
        .unwrap();
    fixture.backend.gate.add_permits(1);
    tokio::time::sleep(Duration::from_millis(150)).await;
    let page = fixture
        .host
        .workflowActivities(
            &ArmillaryHost::Caller::LocalOwner,
            &sessionId,
            &jobId,
            "agent",
            0,
        )
        .await
        .unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].state, WorkflowActivityState::Completed);
    fixture
        .host
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &sessionId, "resume")
        .await
        .unwrap();
    fixture.sampled(2).await;
    fixture
        .host
        .cancelJob(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId)
        .await
        .unwrap();
    fixture.wait(&sessionId, &jobId, JobState::Cancelled).await;
    let page = fixture
        .host
        .workflowActivities(
            &ArmillaryHost::Caller::LocalOwner,
            &sessionId,
            &jobId,
            "agent",
            0,
        )
        .await
        .unwrap();
    assert_eq!(
        page.items.last().unwrap().state,
        WorkflowActivityState::Interrupted
    );
    fixture.host.stop().await;
}

#[tokio::test]
async fn interruptedSamplingKeepsReservationsAndPinnedConfiguration() {
    let mut node = agent("blocked");
    node["config"]["maxTurns"] = json!(1);
    let mut fixture = Fixture::new(vec![node]).await;
    let (sessionId, jobId) = fixture.launch().await;
    fixture.sampled(1).await;
    let before = fixture
        .host
        .store
        .sessionSnapshot(&sessionId)
        .await
        .unwrap();
    fixture.host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "bindings",1,json!({"id":"helper","revision":2,"instance":{"id":"helper","revision":1},"providerModel":"replacement","parameters":{},"contextTokens":32768,"maxOutputTokens":1024,"capabilities":["chat"],"recipe":{"version":"1","profile":"agent"}})).await.unwrap();
    let config = fixture.host.config.clone();
    fixture.host.stop().await;
    drop(fixture.host);
    fixture.host = Host::open(config, ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    assert_eq!(
        fixture
            .host
            .store
            .sessionSnapshot(&sessionId)
            .await
            .unwrap(),
        before
    );
    fixture
        .host
        .resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId)
        .await
        .unwrap();
    let done = fixture.wait(&sessionId, &jobId, JobState::Failed).await;
    assert!(
        json!(done)
            .to_string()
            .contains("gateway.reconcileRequired")
    );
    let page = fixture
        .host
        .workflowActivities(
            &ArmillaryHost::Caller::LocalOwner,
            &sessionId,
            &jobId,
            "agent",
            0,
        )
        .await
        .unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].reservedTokens, Some(128));
    assert_eq!(page.items[0].outputTokens, None);
    assert_eq!(
        fixture
            .backend
            .requests
            .lock()
            .await
            .iter()
            .filter(|request| request["model"] == "helper")
            .count(),
        1
    );
    fixture.host.stop().await;
}

#[tokio::test]
async fn acceptedGatewayResultSurvivesJournalFailureWithoutAnotherModelRequest() {
    use ArmillaryCore::Gateway::Ledger::GatewayLedger;
    let mut node = agent("accepted-once");
    node["config"]["maxTurns"] = json!(1);
    node["config"]["maxOutputTokens"] = json!(128);
    let mut fixture = Fixture::new(vec![node]).await;
    let database = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(fixture.host.config.dataDir.join("armillarium.sqlite3")),
    )
    .await
    .unwrap();
    sqlx::query("CREATE TRIGGER rejectProjection BEFORE INSERT ON WorkflowMessages WHEN NEW.Id='model:1' BEGIN SELECT RAISE(ABORT,'injected journal projection failure'); END")
        .execute(&database).await.unwrap();
    let (sessionId, jobId) = fixture.launch().await;
    fixture.wait(&sessionId, &jobId, JobState::Failed).await;
    let query: GatewayUsageQuery = serde_json::from_value(json!({"fromUnixMs":0,
        "untilUnixMs":9007199254740991_u64,"limit":100,"consumer":"escapement.generate"}))
    .unwrap();
    let ledger = fixture.host.store.gatewayUsage(&query).await.unwrap();
    assert_eq!(ledger.items.len(), 1);
    let attempt = ledger.items[0].attempt.attemptId.clone();
    let accepted = fixture
        .host
        .store
        .gatewayResponse(&attempt)
        .await
        .unwrap()
        .unwrap();
    let activities = fixture
        .host
        .workflowActivities(
            &ArmillaryHost::Caller::LocalOwner,
            &sessionId,
            &jobId,
            "agent",
            0,
        )
        .await
        .unwrap();
    assert_eq!(activities.items.len(), 1);
    assert_eq!(activities.items[0].reservedTokens, Some(128));
    assert_eq!(activities.items[0].outputTokens, None);
    let config = fixture.host.config.clone();
    fixture.host.stop().await;
    drop(fixture.host);
    sqlx::query("DROP TRIGGER rejectProjection")
        .execute(&database)
        .await
        .unwrap();
    database.close().await;
    fixture.host = Host::open(config, ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    fixture
        .host
        .resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId)
        .await
        .unwrap();
    let done = fixture.wait(&sessionId, &jobId, JobState::Completed).await;
    let output = done
        .workflowSteps
        .as_ref()
        .unwrap()
        .iter()
        .rev()
        .find(|step| step.nodeId == "agent")
        .unwrap()
        .output
        .as_ref()
        .unwrap_or_else(|| panic!("completed workflow has no output: {done:?}"));
    assert_eq!(output["text"], "accepted gateway result");
    assert_eq!(output["turns"], 1);
    assert_eq!(output["chargedTokens"], 7);
    assert_eq!(
        fixture
            .backend
            .requests
            .lock()
            .await
            .iter()
            .filter(|request| request["model"] == "helper")
            .count(),
        1
    );
    let ledger = fixture.host.store.gatewayUsage(&query).await.unwrap();
    assert_eq!(ledger.items.len(), 1);
    assert_eq!(ledger.items[0].attempt.state, GatewayAttemptState::Settled);
    assert_eq!(
        fixture
            .host
            .store
            .gatewayResponse(&attempt)
            .await
            .unwrap()
            .unwrap(),
        accepted
    );
    fixture.host.stop().await;
}

const AGENT_CRASH_ENV: &str = "ARMILLARY_AGENT_CRASH";

// Runs in the child process: reaches the recorded point, saves where it was and exits.
async fn exitProcessAtTheRecordedAgentState(path: String) {
    let mode = std::env::var("ARMILLARY_AGENT_CRASH_MODE").unwrap();
    let mut node = agent(&mode);
    if mode == "partial" {
        node["config"]["tools"] = json!(["Read", "CallCapability"]);
    }
    let fixture = Fixture::new(vec![node]).await;
    let (sessionId, jobId) = fixture.launch().await;
    if mode == "crash" {
        fixture.sampled(2).await;
    } else {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let page = fixture
                    .host
                    .workflowActivities(
                        &ArmillaryHost::Caller::LocalOwner,
                        &sessionId,
                        &jobId,
                        "agent",
                        0,
                    )
                    .await
                    .unwrap();
                if page.items.iter().any(|value| {
                    value.id == "read-0" && value.state == WorkflowActivityState::Completed
                }) && fixture
                    .backend
                    .requests
                    .lock()
                    .await
                    .iter()
                    .any(|request| request["embedding"] == true)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    let snapshot = fixture
        .host
        .store
        .sessionSnapshot(&sessionId)
        .await
        .unwrap();
    std::fs::write(path,json!({"config":fixture.host.config,"session":sessionId,"job":jobId,"endpoint":snapshot.instance.endpoint}).to_string()).unwrap();
    std::process::exit(74);
}

async fn assertRecoveryAfterProcessExit(mode: &str) {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("crash.json");
    let status = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "actualProcessExitPreservesReceiptsAndBlocksUnknownModelReplay",
            "--nocapture",
        ])
        .env(AGENT_CRASH_ENV, &path)
        .env("ARMILLARY_AGENT_CRASH_MODE", mode)
        .status()
        .await
        .unwrap();
    assert_eq!(status.code(), Some(74));
    let saved: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let config: HostConfig = serde_json::from_value(saved["config"].clone()).unwrap();
    let root = config.dataDir.parent().unwrap().to_owned();
    std::fs::write(root.join("input.txt"), "changed after crash").unwrap();
    let sharedBackend = Arc::new(Backend::default());
    sharedBackend.gate.add_permits(1);
    let listener = tokio::net::TcpListener::bind(
        saved["endpoint"]
            .as_str()
            .unwrap()
            .strip_prefix("http://")
            .unwrap(),
    )
    .await
    .unwrap();
    let router = Router::new()
        .route("/v1/chat/completions", post(chat))
        .route("/v1/embeddings", post(embed))
        .with_state(sharedBackend.clone());
    let task = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let host = Host::open(config.clone(), ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    let (sessionId, jobId) = (
        saved["session"].as_str().unwrap(),
        saved["job"].as_str().unwrap(),
    );
    assert_eq!(
        host.job(&ArmillaryHost::Caller::LocalOwner, sessionId, jobId)
            .await
            .unwrap()
            .summary
            .state,
        JobState::Interrupted
    );
    let before = host
        .workflowActivities(
            &ArmillaryHost::Caller::LocalOwner,
            sessionId,
            jobId,
            "agent",
            0,
        )
        .await
        .unwrap();
    assert_eq!(before.items.len(), 3);
    assert_eq!(before.items[0].state, WorkflowActivityState::Completed);
    let savedRead = before
        .items
        .iter()
        .find(|activity| activity.id == "read-0")
        .unwrap();
    assert_eq!(savedRead.state, WorkflowActivityState::Completed);
    assert_eq!(
        before
            .items
            .iter()
            .filter(|activity| activity.state == WorkflowActivityState::Interrupted)
            .count(),
        1
    );
    host.resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, sessionId, jobId)
        .await
        .unwrap();
    let expected = if mode == "crash" {
        JobState::Failed
    } else {
        JobState::Completed
    };
    let done = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let job = host
                .job(&ArmillaryHost::Caller::LocalOwner, sessionId, jobId)
                .await
                .unwrap();
            if job.summary.state == expected {
                break job;
            }
            assert!(
                matches!(
                    job.summary.state,
                    JobState::Queued | JobState::Running | JobState::Waiting
                ),
                "{job:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    if mode == "crash" {
        assert!(
            json!(done)
                .to_string()
                .contains("gateway.reconcileRequired")
        );
        assert!(
            sharedBackend.requests.lock().await.is_empty(),
            "unknown inference must not be resent"
        );
    } else {
        let output = done
            .workflowSteps
            .as_ref()
            .unwrap()
            .last()
            .unwrap()
            .output
            .as_ref()
            .unwrap();
        assert!(
            output["text"]
                .as_str()
                .unwrap()
                .contains("persisted original")
        );
        assert_eq!(output["turns"], 2);
        assert_eq!(output["chargedTokens"], 14);
        assert_eq!(
            sharedBackend
                .requests
                .lock()
                .await
                .iter()
                .filter(|request| request["model"] == "helper")
                .count(),
            1
        );
    }
    let after = host
        .workflowActivities(
            &ArmillaryHost::Caller::LocalOwner,
            sessionId,
            jobId,
            "agent",
            0,
        )
        .await
        .unwrap();
    assert_eq!(after.items.len(), if mode == "crash" { 3 } else { 4 });
    assert_eq!(
        after
            .items
            .iter()
            .find(|activity| activity.id == "read-0")
            .unwrap(),
        savedRead
    );
    host.stop().await;
    drop(host);
    task.abort();
    assertRestoredStoreKeepsAgentActivities(
        temp.path(),
        &config.dataDir,
        sessionId,
        jobId,
        mode,
        &after,
    )
    .await;
    std::fs::remove_dir_all(root).unwrap();
}

async fn assertRestoredStoreKeepsAgentActivities(
    temp: &std::path::Path,
    dataDir: &std::path::Path,
    sessionId: &str,
    jobId: &str,
    mode: &str,
    after: &WorkflowActivityPage,
) {
    let store = ArmillaryStore::Store::open(dataDir).await.unwrap();
    let backup = temp.join("backup");
    store.backup(&backup).await.unwrap();
    store.close().await;
    let restored = temp.join("restored");
    ArmillaryStore::Store::restore(&backup, &restored)
        .await
        .unwrap();
    let store = ArmillaryStore::Store::open(&restored).await.unwrap();
    assert_eq!(
        store
            .workflowActivities(sessionId, jobId, "agent", 0)
            .await
            .unwrap(),
        *after
    );
    assert_eq!(
        store
            .workflowTranscript(sessionId, jobId, "agent")
            .await
            .unwrap()
            .len(),
        if mode == "crash" { 3 } else { 5 }
    );
    store.close().await;
}

#[tokio::test]
async fn actualProcessExitPreservesReceiptsAndBlocksUnknownModelReplay() {
    if let Ok(path) = std::env::var(AGENT_CRASH_ENV) {
        exitProcessAtTheRecordedAgentState(path).await;
    }
    for mode in ["crash", "partial"] {
        assertRecoveryAfterProcessExit(mode).await;
    }
}

#[tokio::test]
async fn aReadOnlyToolNodeAsksAgainOnItsNextAttempt() {
    let fixture = Fixture::new(vec![node(
        "read",
        "tool",
        json!({"path":"late.txt"}),
        json!({"tool":"Read"}),
    )])
    .await;
    let (sessionId, jobId) = fixture.launch().await;
    fixture.wait(&sessionId, &jobId, JobState::Failed).await;
    std::fs::write(fixture.dir.path().join("late.txt"), "arrived later").unwrap();
    fixture
        .host
        .resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId)
        .await
        .unwrap();
    let done = fixture.wait(&sessionId, &jobId, JobState::Completed).await;
    let last = done.workflowSteps.unwrap().pop().unwrap();
    assert_eq!(
        (last.attempt, last.state),
        (2, WorkflowStepState::Completed)
    );
    assert!(json!(last.output).to_string().contains("arrived later"));
}

#[tokio::test]
async fn retryPolicyRequiresEveryToolToDeclareReadOnlyRetry() {
    let fixture = Fixture::new(vec![node(
        "read",
        "tool",
        json!({"path":"input.txt"}),
        json!({"tool":"Read"}),
    )])
    .await;
    let retry = json!({"mode":"retry","retryOn":["upstream"],"initialDelayMilliseconds":10,"maxDelayMilliseconds":10});
    let mut revision = 1;
    let mut publish = |mut candidate: Value| {
        candidate["failurePolicy"] = retry.clone();
        revision += 1;
        let host = fixture.host.clone();
        let current = revision;
        async move {
            host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "workflows",current-1,json!({"id":"flow","revision":current,"inputSchema":{"type":"object"},"outputSchema":{},"nodes":[candidate],"output":{"$step":"step","pointer":""},"maxConcurrent":2,"timeoutSeconds":120})).await
        }
    };
    // An Agent that only samples its model qualifies: confirmed replies are
    // reused and unknown samples never retry.
    let mut sampling = agent("ordinary");
    sampling["id"] = json!("step");
    sampling["config"]["tools"] = json!([]);
    publish(sampling.clone()).await.unwrap();
    // Read and GetJob have no side effects but declare no retry authority.
    for tool in ["Read", "GetJob"] {
        let undeclaredTool = node("step", "tool", json!({}), json!({"tool":tool}));
        assert_eq!(
            publish(undeclaredTool).await.unwrap_err().code,
            "workflow.retryPolicy"
        );
        let mut agentWithUndeclared = sampling.clone();
        agentWithUndeclared["config"]["tools"] = json!([tool]);
        assert_eq!(
            publish(agentWithUndeclared).await.unwrap_err().code,
            "workflow.retryPolicy"
        );
    }
    fixture.host.stop().await;
}
