#[path = "Support/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryCore::{
    Fault, Result, digest, id,
    Workflow::{NodeContext, NodeExecutor, NodeSpec, evaluate, graph},
};
use ArmillaryHost::{Host, HostConfig};
use ArmillaryProtocol::*;
use async_trait::async_trait;
use axum::{Json, Router, http::header, response::IntoResponse, routing::post};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::{Mutex, Semaphore};
struct Probe {
    calls: Mutex<BTreeMap<String, u64>>,
    release: Semaphore,
    digest: &'static str,
    active: std::sync::atomic::AtomicUsize,
    peak: std::sync::atomic::AtomicUsize,
}
impl Probe {
    fn new(digest: &'static str) -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::new(BTreeMap::new()),
            release: Semaphore::new(0),
            digest,
            active: std::sync::atomic::AtomicUsize::new(0),
            peak: std::sync::atomic::AtomicUsize::new(0),
        })
    }
}
#[async_trait]
impl NodeExecutor for Probe {
    fn specification(&self) -> NodeSpec {
        NodeSpec {
            kind: "testNode".into(),
            implementationDigest: digest(self.digest.as_bytes()),
            configSchema: json!({"type":"object","properties":{"wait":{"type":"boolean"},"failFirst":{"type":"boolean"},"panic":{"type":"boolean"},"waitValue":{},"delayMs":{"type":"integer","minimum":0,"maximum":1000}},"additionalProperties":false}),
            inputSchema: json!({}),
            outputSchema: json!({}),
            sideEffect: SideEffect::None,
        }
    }
    async fn execute(&self, context: &NodeContext, config: &Value, input: &Value) -> Result<Value> {
        *self
            .calls
            .lock()
            .await
            .entry(context.stepPath.clone())
            .or_default() += 1;
        struct Active<'a>(&'a std::sync::atomic::AtomicUsize);
        impl Drop for Active<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
            }
        }
        let active = self
            .active
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1;
        let _active = Active(&self.active);
        self.peak
            .fetch_max(active, std::sync::atomic::Ordering::SeqCst);
        if let Some(delay) = config["delayMs"].as_u64() {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        assert!(config["panic"] != true, "Fixture node panic");
        if config["failFirst"] == true && context.attempt == 1 {
            return Err(Fault::new("test.first", "First attempt failed"));
        }
        if config["wait"] == true || config.get("waitValue") == Some(input) {
            tokio::select! {permit=self.release.acquire()=>permit.unwrap().forget(),_=context.session.control.cancel.cancelled()=>return Err(Fault::cancelled())}
        }
        Ok(input.clone())
    }
}
async fn chat(Json(body): Json<Value>) -> impl IntoResponse {
    let system = body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] == "system")
        .and_then(|message| message["content"].as_str())
        .unwrap_or_default();
    if system.starts_with("fixture-orchestrator-") {
        let input = body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|message| message["role"] == "user")
            .unwrap()["content"]
            .as_str()
            .unwrap();
        let text = if system == "fixture-orchestrator-review" {
            let input: Value = serde_json::from_str(input).unwrap();
            json!({"approved":input["iteration"]==1,"revisionRequests":if input["iteration"]==1 {vec![]} else {vec!["Revise using the evidence"]}}).to_string()
        } else {
            "A draft from the fixture provider.".into()
        };
        return (
            [(header::CONTENT_TYPE, "text/event-stream")],
            format!(
                "data: {}\n\ndata: [DONE]\n\n",
                json!({"choices":[{"index":0,"delta":{"content":text},"finish_reason":"stop"}],"usage":{"completion_tokens":7}})
            ),
        );
    }
    let last = body["messages"].as_array().unwrap().last().unwrap();
    let done = last["role"] == "tool";
    let delta = if done {
        json!({"content":"Accepted."})
    } else {
        json!({"tool_calls":[{"index":0,"id":id(),"type":"function","function":{"name":"StartJob","arguments":json!({"kind":"escapement","input":serde_json::from_str::<Value>(last["content"].as_str().unwrap()).unwrap()}).to_string()}}]})
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":delta,"finish_reason":if done{"stop"}else{"tool_calls"}}]})
        ),
    )
}
fn node(id: &str, input: Value, config: Value) -> Value {
    json!({"id":id,"kind":"testNode","config":config,"input":input,"dependsOn":[],"timeoutSeconds":30,"maxAttempts":2})
}
fn definition(nodes: Vec<Value>, output: Value) -> Value {
    json!({"id":"flow","revision":1,"inputSchema":{"type":"object"},"outputSchema":{},"nodes":nodes,"output":output,"maxConcurrent":2,"timeoutSeconds":120})
}
struct Fixture {
    host: Arc<Host>,
    probe: Arc<Probe>,
    _dir: tempfile::TempDir,
    model: tokio::task::JoinHandle<()>,
}
impl Fixture {
    async fn new(definition: Value) -> Self {
        Self::withChildren(definition, vec![]).await
    }
    async fn withChildren(definition: Value, children: Vec<Value>) -> Self {
        Self::withNodes(definition, children, vec![]).await
    }
    async fn withNodes(
        definition: Value,
        children: Vec<Value>,
        mut nodes: Vec<Arc<dyn NodeExecutor>>,
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let model = tokio::spawn(async move {
            axum::serve(
                listener,
                Router::new().route("/v1/chat/completions", post(chat)),
            )
            .await
            .unwrap();
        });
        let config:HostConfig=serde_json::from_value(json!({"dataDir":dir.path().join("data"),"workspaces":{"work":dir.path()},"jobs":{"workflowDescription":"Submit an escapement workflow Job with workflow alias and input.","maxConcurrent":2,"maxActivePerSession":4,"descriptions":{"StartJob":"Submit a Job.","GetJob":"Read a Job.","CancelJob":"Cancel a Job."}}})).unwrap();
        let probe = Probe::new("v1");
        nodes.push(probe.clone());
        let host = Host::open(
            config,
            ArmillaryHost::HostExtensions {
                workflowNodes: nodes,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "instances",0,json!({"id":"i","revision":1,"driver":"vLLM","endpoint":endpoint,"resourceGroup":"g","maxConcurrency":1,"parameters":{"contextMeter":"utf8Estimate"}})).await.unwrap();
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "bindings",0,json!({"id":"b","revision":1,"instance":{"id":"i","revision":1},"providerModel":"fixture","parameters":{},"contextTokens":32768,"maxOutputTokens":1024,"capabilities":["chat"],"recipe":{"version":"1","profile":"agent"}})).await.unwrap();
        let mut bindings = json!({"flow":{"id":"flow","revision":1}});
        for child in children {
            bindings[child["id"].as_str().unwrap()] =
                json!({"id":child["id"],"revision":child["revision"]});
            host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "workflows", 0, child)
                .await
                .unwrap();
        }
        host.publishConfig(
            &ArmillaryHost::Caller::LocalOwner,
            "workflows",
            0,
            definition,
        )
        .await
        .unwrap();
        for role in ["write", "review"] {
            host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "prompts",0,json!({"id":role,"revision":1,"content":format!("fixture-orchestrator-{role}"),"variables":[]})).await.unwrap();
        }
        crate::ModelRoutes::single(&host.store, "b", 1).await;
        // The four workflow samples share their Run with the two controller turns.
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "recipes",0,json!({"id":"r","revision":1,"modelRoute":{"id":"b","revision":1},"workflowBindings":bindings,"prompts":{"system":{"mode":"none"},"write":{"mode":"reference","reference":{"id":"write","revision":1}},"review":{"mode":"reference","reference":{"id":"review","revision":1}}},"permissions":{"allowedTools":["StartJob","GetJob","CancelJob"],"requireApproval":["StartJob"]},"budget":{"maxTurns":6,"maxOutputTokens":4096,"timeoutSeconds":30}})).await.unwrap();
        Self {
            host,
            probe,
            _dir: dir,
            model,
        }
    }
    async fn launch(&self) -> (String, String) {
        let session = self
            .host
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
            .unwrap();
        let run = self
            .host
            .startRun(
                &ArmillaryHost::Caller::LocalOwner,
                &session.id,
                &id(),
                RunRequest {
                    compactionWindow: None,
                    controls: None,
                    compaction: None,
                    skill: None,
                    workflow: None,
                    input: json!({"workflow":"flow","input":{"text":"hello 星","go":false}})
                        .to_string(),
                    attemptOf: None,
                    attachments: None,
                },
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let snapshot = self
                    .host
                    .snapshot(&ArmillaryHost::Caller::LocalOwner, &session.id)
                    .await
                    .unwrap();
                for approval in snapshot["approvals"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|approval| approval["status"] == "pending")
                {
                    assert_eq!(approval["preview"]["job"]["kind"], "escapement");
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
                        .jobs(&ArmillaryHost::Caller::LocalOwner, &session.id, None)
                        .await
                        .unwrap();
                    assert_eq!(jobs.items.len(), 1, "{snapshot}");
                    break (session.id.clone(), jobs.items[0].id.clone());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }
    async fn wait(&self, session: &str, job: &str, state: JobState) -> JobView {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let view = self
                    .host
                    .job(&ArmillaryHost::Caller::LocalOwner, session, job)
                    .await
                    .unwrap();
                if view.summary.state == state {
                    break view;
                }
                assert!(
                    !matches!(
                        view.summary.state,
                        JobState::Failed
                            | JobState::Cancelled
                            | JobState::Interrupted
                            | JobState::Completed
                    ),
                    "unexpected terminal workflow state: {view:?}"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }
    async fn called(&self, name: &str) {
        tokio::time::timeout(Duration::from_secs(15), async {
            while !self.probe.calls.lock().await.contains_key(name) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    async fn finish(&self) {
        self.host.stop().await;
        self.model.abort();
    }
}
#[tokio::test]
async fn draftCheckUsesFrozenBindingsWithoutPublishingTheCandidate() {
    let fixture = Fixture::new(definition(
        vec![node("echo", json!(1), json!({}))],
        json!(null),
    ))
    .await;
    let owner = ArmillaryHost::Caller::LocalOwner;
    let session = fixture
        .host
        .createSession(
            &owner,
            serde_json::from_value(json!({
                "recipe":{"id":"r","revision":1},"workspaceId":"work"
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    let mut candidate = definition(
        vec![composed("call", "subflow", "absent", json!(null), 0)],
        json!(null),
    );
    candidate["id"] = json!("Unpublished");
    let mut request: WorkflowCheckRequest =
        serde_json::from_value(json!({"definition": candidate})).unwrap();
    let ports = fixture.host.checkWorkflow(&owner, &request).await.unwrap();
    assert_eq!(ports.nodes["call"].kind, "subflow");
    request.sessionId = Some(session.id);
    assert_eq!(
        fixture
            .host
            .checkWorkflow(&owner, &request)
            .await
            .unwrap_err()
            .code,
        "workflow.notBound"
    );
    let reader = ArmillaryHost::Caller::Principal {
        keyId: None,
        id: "reader".into(),
        access: serde_json::from_value(json!({
            "scopes":["configuration:read"],
            "grants":{"models":{"kind":"all"},"recipes":{"kind":"all"},"workspaces":{"kind":"all"}}
        }))
        .unwrap(),
    };
    assert_eq!(
        fixture
            .host
            .checkWorkflow(&reader, &request)
            .await
            .unwrap_err()
            .code,
        "auth.scopeMissing"
    );
    request.definition.nodes[0].config["workflow"] = json!("flow");
    fixture.host.checkWorkflow(&owner, &request).await.unwrap();
    assert_eq!(fixture.host.configs("workflows").await.unwrap().len(), 1);
    assert!(fixture.probe.calls.lock().await.is_empty());
    fixture.finish().await;
}

#[test]
fn dagMappingRejectsCyclesUnknownRefsAndExpansionAndPreservesMarkerLiterals() {
    let valid = definition(
        vec![
            node("input", json!(1), json!({})),
            node("b", json!({"$step":"input","pointer":""}), json!({})),
        ],
        json!({"$step":"b","pointer":""}),
    );
    assert!(graph(&serde_json::from_value(valid.clone()).unwrap()).is_ok());
    for (field, value, code) in [
        ("dependsOn", json!(["b"]), "workflow.cycle"),
        (
            "input",
            json!({"$step":"missing","pointer":""}),
            "workflow.reference",
        ),
        ("input", json!({"$input":"/~q"}), "workflow.pointer"),
    ] {
        let mut bad = valid.clone();
        bad["nodes"][0][field] = value;
        assert_eq!(
            graph(&serde_json::from_value(bad).unwrap())
                .err()
                .unwrap()
                .code,
            code
        );
    }
    assert_eq!(
        evaluate(
            &json!({"$literal":{"$input":"a"}}),
            &json!({}),
            &BTreeMap::new()
        )
        .unwrap(),
        json!({"$input":"a"})
    );
    assert_eq!(
        evaluate(
            &json!({"$step":"input","pointer":"/a~1b"}),
            &json!({}),
            &BTreeMap::from([("input".into(), json!({"a/b":4}))])
        )
        .unwrap(),
        json!(4)
    );
    assert_eq!(
        evaluate(
            &json!([{"$input":""},{"$input":""}]),
            &json!("x".repeat(40000)),
            &BTreeMap::new()
        )
        .unwrap_err()
        .code,
        "workflow.valueLimit"
    );
}
#[tokio::test]
async fn parallelCustomNodesJoinAfterCommitConditionsSkipAndVersionsPin() {
    let mut skipped = node("unused", json!("no"), json!({}));
    skipped["when"] = json!({"$input":"/go"});
    let fixture = Fixture::new(definition(
        vec![
            node("a", json!({"$input":"/text"}), json!({"wait":true})),
            node("b", json!(2), json!({"wait":true})),
            skipped,
            node(
                "join",
                json!({"a":{"$step":"a","pointer":""},"b":{"$step":"b","pointer":""}}),
                json!({}),
            ),
        ],
        json!({"$step":"join","pointer":""}),
    ))
    .await;
    let (session, job) = fixture.launch().await;
    fixture.called("a").await;
    fixture.called("b").await;
    assert!(!fixture.probe.calls.lock().await.contains_key("join"));
    let snapshot = fixture
        .host
        .snapshot(&ArmillaryHost::Caller::LocalOwner, &session)
        .await
        .unwrap()["configSnapshot"]
        .clone();
    let mut revised = fixture.host.config("workflows", "flow", 1).await.unwrap();
    revised["revision"] = json!(2);
    revised["output"] = json!("new");
    fixture
        .host
        .publishConfig(&ArmillaryHost::Caller::LocalOwner, "workflows", 1, revised)
        .await
        .unwrap();
    fixture.probe.release.add_permits(2);
    let job = fixture.wait(&session, &job, JobState::Completed).await;
    assert_eq!(job.workflowSteps.as_ref().unwrap().len(), 4);
    assert!(!fixture.probe.calls.lock().await.contains_key("unused"));
    let artifact = &job.outcome.unwrap().artifacts[0];
    let bytes = fixture
        .host
        .artifact(&ArmillaryHost::Caller::LocalOwner, &session, &artifact.id)
        .await
        .unwrap()
        .1;
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap(),
        json!({"a":"hello 星","b":2})
    );
    assert_eq!(
        fixture
            .host
            .snapshot(&ArmillaryHost::Caller::LocalOwner, &session)
            .await
            .unwrap()["configSnapshot"],
        snapshot
    );
    fixture.finish().await;
}
#[tokio::test]
async fn pauseBlocksDispatchAndCloseCancelsOwnedFlow() {
    let fixture = Fixture::new(definition(
        vec![
            node("a", json!(1), json!({"wait":true})),
            node("b", json!({"$step":"a","pointer":""}), json!({"wait":true})),
        ],
        json!({"$step":"b","pointer":""}),
    ))
    .await;
    let (sessionId, jobId) = fixture.launch().await;
    fixture.called("a").await;
    fixture
        .host
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &sessionId, "pause")
        .await
        .unwrap();
    fixture.probe.release.add_permits(1);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(!fixture.probe.calls.lock().await.contains_key("b"));
    fixture
        .host
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &sessionId, "resume")
        .await
        .unwrap();
    fixture.called("b").await;
    fixture
        .host
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &sessionId, "close")
        .await
        .unwrap();
    fixture.wait(&sessionId, &jobId, JobState::Cancelled).await;
    assert!(
        fixture
            .host
            .resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId)
            .await
            .is_err()
    );
    fixture.finish().await;
}
#[tokio::test]
async fn shutdownResumeReusesCommittedNodesAndRejectsDriftAndDuplicateResume() {
    let mut fixture = Fixture::new(definition(
        vec![
            node("saved", json!(1), json!({})),
            node(
                "blocked",
                json!({"$step":"saved","pointer":""}),
                json!({"wait":true}),
            ),
        ],
        json!({"$step":"blocked","pointer":""}),
    ))
    .await;
    let (sessionId, jobId) = fixture.launch().await;
    fixture.called("blocked").await;
    let config = fixture.host.config.clone();
    fixture.host.stop().await;
    assert_eq!(
        fixture
            .host
            .job(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId)
            .await
            .unwrap()
            .summary
            .state,
        JobState::Interrupted
    );
    drop(fixture.host);
    let changed = Probe::new("v2");
    fixture.host = Host::open(
        config.clone(),
        ArmillaryHost::HostExtensions {
            workflowNodes: vec![changed],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        fixture
            .host
            .resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId)
            .await
            .unwrap_err()
            .code,
        "workflow.planChanged"
    );
    fixture.host.stop().await;
    drop(fixture.host);
    fixture.host = Host::open(
        config,
        ArmillaryHost::HostExtensions {
            workflowNodes: vec![fixture.probe.clone()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let (first, second) = tokio::join!(
        fixture
            .host
            .resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId),
        fixture
            .host
            .resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId)
    );
    assert_eq!(usize::from(first.is_ok()) + usize::from(second.is_ok()), 1);
    fixture.probe.release.add_permits(1);
    let result = fixture.wait(&sessionId, &jobId, JobState::Completed).await;
    let calls = fixture.probe.calls.lock().await;
    assert_eq!(calls["saved"], 1);
    assert_eq!(calls["blocked"], 2);
    drop(calls);
    assert_eq!(result.workflowSteps.unwrap().len(), 3);
    fixture.finish().await;
}

#[tokio::test]
async fn failureResumeKeepsCheckpointInputAndAttemptBudgetAndOwner() {
    let mut failFirstNode = node(
        "retry",
        json!({"$input":"/text"}),
        json!({"failFirst":true}),
    );
    failFirstNode["maxAttempts"] = json!(2);
    let fixture = Fixture::new(definition(
        vec![failFirstNode],
        json!({"$step":"retry","pointer":""}),
    ))
    .await;
    let (sessionId, jobId) = fixture.launch().await;
    let failed = fixture.wait(&sessionId, &jobId, JobState::Failed).await;
    assert_eq!(
        failed.workflowSteps.as_ref().unwrap()[0].state,
        WorkflowStepState::Failed
    );
    // A flat plan carries the same composition section that resume reads.
    assert_eq!(
        failed.preview.job.prepared["composition"],
        json!({"version":1,"definitions":{},"nodes":{},"stepLimits":{"retry":2}})
    );
    let foreign = fixture
        .host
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
        .unwrap();
    assert!(
        fixture
            .host
            .resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, &foreign.id, &jobId)
            .await
            .is_err()
    );
    assert!(
        fixture
            .host
            .job(&ArmillaryHost::Caller::LocalOwner, &foreign.id, &jobId)
            .await
            .is_err()
    );
    fixture
        .host
        .resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId)
        .await
        .unwrap();
    let done = fixture.wait(&sessionId, &jobId, JobState::Completed).await;
    let steps = done.workflowSteps.unwrap();
    assert_eq!(steps.len(), 2);
    assert_eq!(steps[0].input, steps[1].input);
    assert!(
        fixture
            .host
            .resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId)
            .await
            .is_err()
    );
    fixture.finish().await;
    let mut node = node("once", json!(1), json!({"failFirst":true}));
    node["maxAttempts"] = json!(1);
    let fixture = Fixture::new(definition(vec![node], json!({"$step":"once","pointer":""}))).await;
    let (sessionId, jobId) = fixture.launch().await;
    fixture.wait(&sessionId, &jobId, JobState::Failed).await;
    assert_eq!(
        fixture
            .host
            .resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId)
            .await
            .unwrap_err()
            .code,
        "workflow.attempts"
    );
    assert_eq!(fixture.probe.calls.lock().await["once"], 1);
    fixture.finish().await;
}

#[tokio::test]
async fn abruptProcessExitRecoversStepIntentAndBackupWithoutReplayingCompletedNodes() {
    const ENV: &str = "ARMILLARY_WORKFLOW_CRASH_TEST";
    if let Ok(path) = std::env::var(ENV) {
        let fixture = Fixture::new(definition(
            vec![
                node("saved", json!(7), json!({})),
                node(
                    "blocked",
                    json!({"$step":"saved","pointer":""}),
                    json!({"wait":true}),
                ),
            ],
            json!({"$step":"blocked","pointer":""}),
        ))
        .await;
        let (session, job) = fixture.launch().await;
        fixture.called("blocked").await;
        std::fs::write(
            path,
            ArmillaryCore::StableJson::toVec(
                &json!({"config":fixture.host.config,"session":session,"job":job}),
            )
            .unwrap(),
        )
        .unwrap();
        std::process::exit(73);
    }
    let root = tempfile::tempdir().unwrap();
    let state = root.path().join("crash.json");
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "abruptProcessExitRecoversStepIntentAndBackupWithoutReplayingCompletedNodes",
            "--nocapture",
        ])
        .env(ENV, &state)
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(73));
    let data: Value = serde_json::from_slice(&std::fs::read(&state).unwrap()).unwrap();
    let config: HostConfig = serde_json::from_value(data["config"].clone()).unwrap();
    let childDir = config.dataDir.parent().unwrap().to_owned();
    let session = data["session"].as_str().unwrap();
    let jobId = data["job"].as_str().unwrap();
    let probe = Probe::new("v1");
    probe.release.add_permits(1);
    let host = Host::open(
        config.clone(),
        ArmillaryHost::HostExtensions {
            workflowNodes: vec![probe.clone()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let job = host
        .job(&ArmillaryHost::Caller::LocalOwner, session, jobId)
        .await
        .unwrap();
    assert_eq!(job.summary.state, JobState::Interrupted);
    let steps = job.workflowSteps.unwrap();
    assert!(
        steps
            .iter()
            .any(|step| step.nodeId == "saved" && step.state == WorkflowStepState::Completed)
    );
    assert!(
        steps
            .iter()
            .any(|step| step.nodeId == "blocked" && step.state == WorkflowStepState::Interrupted)
    );
    host.resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, session, jobId)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let job = host
                .job(&ArmillaryHost::Caller::LocalOwner, session, jobId)
                .await
                .unwrap();
            if job.summary.state == JobState::Completed {
                break;
            }
            assert!(!matches!(
                job.summary.state,
                JobState::Failed | JobState::Cancelled
            ));
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(!probe.calls.lock().await.contains_key("saved"));
    assert_eq!(probe.calls.lock().await["blocked"], 1);
    let completed = host
        .job(&ArmillaryHost::Caller::LocalOwner, session, jobId)
        .await
        .unwrap();
    host.stop().await;
    drop(host);
    let store = ArmillaryStore::Store::open(&config.dataDir).await.unwrap();
    let backup = root.path().join("backup");
    store.backup(&backup).await.unwrap();
    store.close().await;
    let restored = root.path().join("restored");
    ArmillaryStore::Store::restore(&backup, &restored)
        .await
        .unwrap();
    let store = ArmillaryStore::Store::open(&restored).await.unwrap();
    assert_eq!(store.job(session, jobId).await.unwrap(), completed);
    store.close().await;
    std::fs::remove_dir_all(childDir).unwrap();
}

#[tokio::test]
async fn executorPanicIsAFailedCheckpointAndCancelsParallelWork() {
    let fixture = Fixture::new(definition(
        vec![
            node("waiting", json!(1), json!({"wait":true})),
            node("panics", json!(1), json!({"panic":true})),
        ],
        json!(null),
    ))
    .await;
    let (sessionId, jobId) = fixture.launch().await;
    let job = fixture.wait(&sessionId, &jobId, JobState::Failed).await;
    assert_eq!(job.error.unwrap().code, "workflow.executorPanic");
    let steps = job.workflowSteps.unwrap();
    assert_eq!(steps.len(), 2);
    assert!(
        steps
            .iter()
            .all(|step| step.state == WorkflowStepState::Failed)
    );
    assert!(
        fixture
            .host
            .job(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId)
            .await
            .unwrap()
            .summary
            .state
            == JobState::Failed
    );
    fixture.finish().await;
}

fn childFlow(id: &str, nodes: Vec<Value>, output: Value) -> Value {
    let mut value = definition(nodes, output);
    value["id"] = json!(id);
    value["inputSchema"] = json!({});
    value
}
fn composed(id: &str, kind: &str, workflow: &str, input: Value, maxItems: u64) -> Value {
    let mut value = node(id, input, json!({"workflow":workflow}));
    value["kind"] = json!(kind);
    if kind == "foreach" {
        value["config"]["maxItems"] = json!(maxItems);
    }
    value
}
async fn flowOutput(fixture: &Fixture, sessionId: &str, job: &JobView) -> Value {
    let reference = &job.outcome.as_ref().unwrap().artifacts[0];
    serde_json::from_slice(
        &fixture
            .host
            .artifact(&ArmillaryHost::Caller::LocalOwner, sessionId, &reference.id)
            .await
            .unwrap()
            .1,
    )
    .unwrap()
}
#[tokio::test]
async fn nestedBatchesKeepPathsOrderAndPinnedChildRevisionsWithOneSlot() {
    let leaf = childFlow(
        "leaf",
        vec![node("echo", json!({"$input":""}), json!({"wait":true}))],
        json!({"$step":"echo","pointer":""}),
    );
    let middle = childFlow(
        "middle",
        vec![composed("call", "subflow", "leaf", json!({"$input":""}), 0)],
        json!({"$step":"call","pointer":""}),
    );
    let input = json!([null,"星",{"x":2}]);
    let mut root = definition(
        vec![composed("batch", "foreach", "middle", input.clone(), 3)],
        json!({"$step":"batch","pointer":""}),
    );
    root["maxConcurrent"] = json!(1);
    let fixture = Fixture::withChildren(root, vec![leaf.clone(), middle]).await;
    let (sessionId, jobId) = fixture.launch().await;
    fixture.called("batch/0/call/echo").await;
    let pinned = fixture
        .host
        .snapshot(&ArmillaryHost::Caller::LocalOwner, &sessionId)
        .await
        .unwrap()["configSnapshot"]
        .clone();
    let mut revised = leaf;
    revised["revision"] = json!(2);
    revised["output"] = json!("changed");
    fixture
        .host
        .publishConfig(&ArmillaryHost::Caller::LocalOwner, "workflows", 1, revised)
        .await
        .unwrap();
    fixture.probe.release.add_permits(3);
    let result = fixture.wait(&sessionId, &jobId, JobState::Completed).await;
    assert_eq!(flowOutput(&fixture, &sessionId, &result).await, input);
    let steps = result.workflowSteps.unwrap();
    assert_eq!(steps.len(), 7);
    assert!(
        steps
            .iter()
            .any(|step| step.nodeId == "echo"
                && step.stepPath.as_deref() == Some("batch/2/call/echo"))
    );
    assert_eq!(
        steps.iter().filter(|step| step.stepPath.is_none()).count(),
        1
    );
    assert_eq!(
        fixture.probe.peak.load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert_eq!(
        fixture
            .host
            .snapshot(&ArmillaryHost::Caller::LocalOwner, &sessionId)
            .await
            .unwrap()["configSnapshot"],
        pinned
    );
    assert_eq!(
        result.preview.job.prepared["composition"]["definitions"]["leaf"]["revision"],
        1
    );
    assert!(
        fixture
            .host
            .workflowNodes()
            .items
            .iter()
            .any(|manifest| manifest.kind == "foreach"
                && manifest.configSchema["properties"]["maxItems"]["maximum"] == 16)
    );
    fixture.finish().await;
}
#[tokio::test]
async fn leafConcurrencyIsSharedAcrossParallelContainers() {
    for limit in [1, 2] {
        let child = childFlow(
            "leaf",
            vec![
                node("a", json!(1), json!({"delayMs":40})),
                node("b", json!(2), json!({"delayMs":40})),
            ],
            json!({"a":{"$step":"a","pointer":""},"b":{"$step":"b","pointer":""}}),
        );
        let mut root = definition(
            vec![
                composed("left", "subflow", "leaf", json!(null), 0),
                composed("right", "subflow", "leaf", json!(null), 0),
            ],
            json!({"$step":"right","pointer":""}),
        );
        root["maxConcurrent"] = json!(limit);
        let fixture = Fixture::withChildren(root, vec![child]).await;
        let (sessionId, jobId) = fixture.launch().await;
        let result = fixture.wait(&sessionId, &jobId, JobState::Completed).await;
        assert_eq!(result.workflowSteps.unwrap().len(), 6);
        assert_eq!(
            fixture.probe.peak.load(std::sync::atomic::Ordering::SeqCst),
            limit as usize
        );
        fixture.finish().await;
    }
}
#[tokio::test]
async fn emptySkippedAndOversizedCollectionsDoNotDispatchChildren() {
    for (input, skip, error) in [
        (json!([]), false, false),
        (json!([1, 2, 3]), false, true),
        (json!([1]), true, false),
    ] {
        let child = childFlow(
            "leaf",
            vec![node("echo", json!({"$input":""}), json!({}))],
            json!({"$step":"echo","pointer":""}),
        );
        let mut batch = composed("batch", "foreach", "leaf", input, 2);
        if skip {
            batch["when"] = json!(false);
        }
        let fixture = Fixture::withChildren(
            definition(vec![batch], json!({"$step":"batch","pointer":""})),
            vec![child],
        )
        .await;
        let (sessionId, jobId) = fixture.launch().await;
        let result = fixture
            .wait(
                &sessionId,
                &jobId,
                if error {
                    JobState::Failed
                } else {
                    JobState::Completed
                },
            )
            .await;
        assert!(fixture.probe.calls.lock().await.is_empty());
        assert_eq!(result.workflowSteps.as_ref().unwrap().len(), 1);
        if error {
            assert_eq!(result.error.unwrap().code, "workflow.items");
        } else {
            assert_eq!(
                flowOutput(&fixture, &sessionId, &result).await,
                if skip { json!(null) } else { json!([]) }
            );
        }
        fixture.finish().await;
    }
}
#[tokio::test]
async fn compositionRejectsUnknownRecursionExpansionDepthAndLeafPermissionsBeforeInference() {
    let child = childFlow("leaf", vec![node("echo", json!(1), json!({}))], json!(null));
    let cases = vec![
        (
            definition(
                vec![composed("call", "subflow", "absent", json!(null), 0)],
                json!(null),
            ),
            vec![child.clone()],
            "workflow.notBound",
        ),
        (
            definition(
                vec![composed("call", "subflow", "flow", json!(null), 0)],
                json!(null),
            ),
            vec![child.clone()],
            "workflow.recursion",
        ),
        (
            definition(
                vec![composed("batch", "foreach", "leaf", json!([]), 16)],
                json!(null),
            ),
            vec![childFlow(
                "leaf",
                vec![
                    node("a", json!(1), json!({})),
                    node("b", json!(2), json!({})),
                ],
                json!(null),
            )],
            "workflow.expansionLimit",
        ),
    ];
    for (root, children, code) in cases {
        let fixture = Fixture::withChildren(root, children).await;
        let error = fixture
            .host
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
            .unwrap_err();
        assert_eq!(error.code, code);
        assert!(fixture.probe.calls.lock().await.is_empty());
        fixture.finish().await;
    }
    let children = (0..5)
        .map(|index| {
            childFlow(
                &format!("child{index}"),
                vec![if index == 4 {
                    node("echo", json!(1), json!({}))
                } else {
                    composed(
                        "call",
                        "subflow",
                        &format!("child{}", index + 1),
                        json!(null),
                        0,
                    )
                }],
                json!(null),
            )
        })
        .collect();
    let fixture = Fixture::withChildren(
        definition(
            vec![composed("call", "subflow", "child0", json!(null), 0)],
            json!(null),
        ),
        children,
    )
    .await;
    assert_eq!(
        fixture
            .host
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
                        revision: 1
                    }
                    .into(),
                    workspaceId: "work".into()
                }
            )
            .await
            .unwrap_err()
            .code,
        "workflow.nesting"
    );
    fixture.finish().await;
    let mut cap = node("cap", json!({}), json!({"binding":"unauthorized"}));
    cap["kind"] = json!("capability");
    let fixture = Fixture::withChildren(
        definition(
            vec![composed("call", "subflow", "leaf", json!(null), 0)],
            json!(null),
        ),
        vec![childFlow("leaf", vec![cap], json!(null))],
    )
    .await;
    assert_eq!(
        fixture
            .host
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
                        revision: 1
                    }
                    .into(),
                    workspaceId: "work".into()
                }
            )
            .await
            .unwrap_err()
            .code,
        "workflow.permission"
    );
    fixture.finish().await;
}
#[tokio::test]
async fn nestedRecoveryPreservesCommittedItemsAndRejectsChildImplementationDrift() {
    let child = childFlow(
        "leaf",
        vec![node("echo", json!({"$input":""}), json!({"waitValue":2}))],
        json!({"$step":"echo","pointer":""}),
    );
    let mut fixture = Fixture::withChildren(
        definition(
            vec![composed("batch", "foreach", "leaf", json!([1, 2, 3]), 3)],
            json!({"$step":"batch","pointer":""}),
        ),
        vec![child],
    )
    .await;
    let (sessionId, jobId) = fixture.launch().await;
    fixture.called("batch/1/echo").await;
    let config = fixture.host.config.clone();
    fixture.host.stop().await;
    assert_eq!(
        fixture
            .host
            .job(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId)
            .await
            .unwrap()
            .summary
            .state,
        JobState::Interrupted
    );
    drop(fixture.host);
    fixture.host = Host::open(
        config.clone(),
        ArmillaryHost::HostExtensions {
            workflowNodes: vec![Probe::new("v2")],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        fixture
            .host
            .resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId)
            .await
            .unwrap_err()
            .code,
        "workflow.planChanged"
    );
    fixture.host.stop().await;
    drop(fixture.host);
    fixture.host = Host::open(
        config,
        ArmillaryHost::HostExtensions {
            workflowNodes: vec![fixture.probe.clone()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let (first, second) = tokio::join!(
        fixture
            .host
            .resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId),
        fixture
            .host
            .resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId)
    );
    assert_eq!(usize::from(first.is_ok()) + usize::from(second.is_ok()), 1);
    fixture.probe.release.add_permits(1);
    let result = fixture.wait(&sessionId, &jobId, JobState::Completed).await;
    assert_eq!(
        flowOutput(&fixture, &sessionId, &result).await,
        json!([1, 2, 3])
    );
    assert_eq!(result.workflowSteps.unwrap().len(), 6);
    let calls = fixture.probe.calls.lock().await;
    assert_eq!(calls["batch/0/echo"], 1);
    assert_eq!(calls["batch/1/echo"], 2);
    assert_eq!(calls["batch/2/echo"], 1);
    drop(calls);
    fixture.finish().await;
}
#[tokio::test]
async fn nestedPauseCloseAndParentTimeoutSettleDescendantsBeforeJob() {
    for timeout in [false, true] {
        let child = childFlow(
            "leaf",
            vec![node("echo", json!({"$input":""}), json!({"waitValue":1}))],
            json!({"$step":"echo","pointer":""}),
        );
        let mut batch = composed("batch", "foreach", "leaf", json!([1, 2]), 2);
        if timeout {
            batch["timeoutSeconds"] = json!(1);
        }
        let fixture = Fixture::withChildren(
            definition(vec![batch], json!({"$step":"batch","pointer":""})),
            vec![child],
        )
        .await;
        let (sessionId, jobId) = fixture.launch().await;
        fixture.called("batch/0/echo").await;
        if !timeout {
            fixture
                .host
                .lifecycle(&ArmillaryHost::Caller::LocalOwner, &sessionId, "pause")
                .await
                .unwrap();
            fixture.probe.release.add_permits(1);
            tokio::time::sleep(Duration::from_millis(150)).await;
            assert!(
                !fixture
                    .probe
                    .calls
                    .lock()
                    .await
                    .contains_key("batch/1/echo")
            );
            fixture
                .host
                .lifecycle(&ArmillaryHost::Caller::LocalOwner, &sessionId, "close")
                .await
                .unwrap();
        }
        let result = fixture
            .wait(
                &sessionId,
                &jobId,
                if timeout {
                    JobState::Failed
                } else {
                    JobState::Cancelled
                },
            )
            .await;
        assert!(
            result
                .workflowSteps
                .unwrap()
                .iter()
                .all(|step| step.state != WorkflowStepState::Running)
        );
        assert_eq!(
            fixture
                .probe
                .active
                .load(std::sync::atomic::Ordering::SeqCst),
            0
        );
        fixture.finish().await;
    }
}

#[tokio::test]
async fn durableCloseBeforeCancellationNotificationIsStillCancelled() {
    let child = childFlow(
        "leaf",
        vec![node("echo", json!({"$input":""}), json!({"waitValue":1}))],
        json!({"$step":"echo","pointer":""}),
    );
    let fixture = Fixture::withChildren(
        definition(
            vec![composed("batch", "foreach", "leaf", json!([1, 2]), 2)],
            json!({"$step":"batch","pointer":""}),
        ),
        vec![child],
    )
    .await;
    let (sessionId, jobId) = fixture.launch().await;
    fixture.called("batch/0/echo").await;
    fixture
        .host
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &sessionId, "pause")
        .await
        .unwrap();
    fixture.probe.release.add_permits(1);
    // The same durable close written by lifecycle(), before token delivery.
    fixture
        .host
        .store
        .setSessionState(&sessionId, SessionState::Closing)
        .await
        .unwrap();
    let result = fixture.wait(&sessionId, &jobId, JobState::Cancelled).await;
    assert!(
        result
            .workflowSteps
            .unwrap()
            .iter()
            .all(|step| step.state != WorkflowStepState::Running)
    );
    assert_eq!(
        fixture
            .probe
            .active
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    fixture.finish().await;
}

#[tokio::test]
async fn abruptNestedExitReusesCommittedItemsAfterActualProcessRestart() {
    const ENV: &str = "ARMILLARY_NESTED_CRASH_TEST";
    if let Ok(path) = std::env::var(ENV) {
        let child = childFlow(
            "leaf",
            vec![node("echo", json!({"$input":""}), json!({"waitValue":2}))],
            json!({"$step":"echo","pointer":""}),
        );
        let fixture = Fixture::withChildren(
            definition(
                vec![composed("batch", "foreach", "leaf", json!([1, 2, 3]), 3)],
                json!({"$step":"batch","pointer":""}),
            ),
            vec![child],
        )
        .await;
        let (sessionId, jobId) = fixture.launch().await;
        fixture.called("batch/1/echo").await;
        std::fs::write(
            path,
            json!({"config":fixture.host.config,"session":sessionId,"job":jobId}).to_string(),
        )
        .unwrap();
        std::process::exit(74);
    }
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("crash.json");
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "abruptNestedExitReusesCommittedItemsAfterActualProcessRestart",
            "--nocapture",
        ])
        .env(ENV, &path)
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(74));
    let saved: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let config: HostConfig = serde_json::from_value(saved["config"].clone()).unwrap();
    let dir = config.dataDir.parent().unwrap().to_owned();
    let (savedSession, savedJob) = (
        saved["session"].as_str().unwrap(),
        saved["job"].as_str().unwrap(),
    );
    let probe = Probe::new("v1");
    probe.release.add_permits(1);
    let host = Host::open(
        config.clone(),
        ArmillaryHost::HostExtensions {
            workflowNodes: vec![probe.clone()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let job = host
        .job(&ArmillaryHost::Caller::LocalOwner, savedSession, savedJob)
        .await
        .unwrap();
    assert_eq!(job.summary.state, JobState::Interrupted);
    assert!(
        job.workflowSteps
            .as_ref()
            .unwrap()
            .iter()
            .any(|step| step.stepPath.as_deref() == Some("batch/0/echo")
                && step.state == WorkflowStepState::Completed)
    );
    host.resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, savedSession, savedJob)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let job = host
                .job(&ArmillaryHost::Caller::LocalOwner, savedSession, savedJob)
                .await
                .unwrap();
            if job.summary.state == JobState::Completed {
                break;
            }
            assert!(matches!(
                job.summary.state,
                JobState::Queued | JobState::Running
            ));
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(!probe.calls.lock().await.contains_key("batch/0/echo"));
    assert_eq!(probe.calls.lock().await["batch/1/echo"], 1);
    assert_eq!(probe.calls.lock().await["batch/2/echo"], 1);
    let done = host
        .job(&ArmillaryHost::Caller::LocalOwner, savedSession, savedJob)
        .await
        .unwrap();
    host.stop().await;
    drop(host);
    let store = ArmillaryStore::Store::open(&config.dataDir).await.unwrap();
    let backup = temp.path().join("backup");
    store.backup(&backup).await.unwrap();
    store.close().await;
    let restored = temp.path().join("restored");
    ArmillaryStore::Store::restore(&backup, &restored)
        .await
        .unwrap();
    let store = ArmillaryStore::Store::open(&restored).await.unwrap();
    assert_eq!(store.job(savedSession, savedJob).await.unwrap(), done);
    store.close().await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[path = "Workflows/Waits.rs"]
mod DurableWaitTests;
#[path = "Workflows/Triggers.rs"]
mod ServiceTriggerTests;
#[path = "Workflows/Settlement.rs"]
mod SettlementTests;

#[path = "Workflows/Orchestration.rs"]
mod OrchestrationTests;

#[tokio::test]
async fn unpublishedTrialPinsItsOwnRootAndUsesOrdinaryApproval() {
    let fixture = Fixture::new(definition(
        vec![node("published", json!(1), json!({}))],
        json!(null),
    ))
    .await;
    let host = &fixture.host;
    let owner = ArmillaryHost::Caller::LocalOwner;
    let candidate: Value = serde_json::from_str(include_str!(
        "../../../fixtures/workflows/conditionalDelivery.json"
    ))
    .unwrap();
    for decision in ["deny", "approve"] {
        let session = host
            .createSession(
                &owner,
                serde_json::from_value(
                    json!({"recipe":{"id":"r","revision":1},"workspaceId":"work"}),
                )
                .unwrap(),
            )
            .await
            .unwrap()
            .id;
        let original = host.store.sessionSnapshot(&session).await.unwrap();
        let request: RunRequest = serde_json::from_value(json!({"input":"trial","workflow":{"workflow":"trial","input":{"title":"proof","approved":true},"candidate":candidate}})).unwrap();
        let reader = ArmillaryHost::Caller::Principal { keyId: None, id:"reader".into(), access:serde_json::from_value(json!({"scopes":["sessions:read","sessions:write"],"grants":{"models":{"kind":"all"},"recipes":{"kind":"all"},"workspaces":{"kind":"all"}}})).unwrap() };
        assert_eq!(
            host.startRun(&reader, &session, "trial", request.clone())
                .await
                .unwrap_err()
                .code,
            "auth.scopeMissing"
        );
        let run = host
            .startRun(&owner, &session, "trial", request.clone())
            .await
            .unwrap();
        assert_eq!(
            run.id,
            host.startRun(&owner, &session, "trial", request.clone())
                .await
                .unwrap()
                .id
        );
        let mut changed = request;
        changed.workflow.as_mut().unwrap().input["title"] = json!("changed");
        assert_eq!(
            host.startRun(&owner, &session, "trial", changed)
                .await
                .unwrap_err()
                .code,
            "idempotency.conflict"
        );
        let frozen = host.store.runSnapshot(&run.id).await.unwrap();
        assert_eq!(
            json!(frozen.workflowDefinitions.unwrap()["trial"]),
            candidate
        );
        assert_eq!(
            original,
            host.store.sessionSnapshot(&session).await.unwrap()
        );
        let approval = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let snapshot = host.snapshot(&owner, &session).await.unwrap();
                if let Some(a) = snapshot["approvals"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|a| a["status"] == "pending")
                {
                    break a.clone();
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            approval["preview"]["job"]["prepared"]["definition"],
            candidate
        );
        assert!(
            host.jobs(&owner, &session, None)
                .await
                .unwrap()
                .items
                .is_empty()
        );
        host.decidePreparedApproval(
            &owner,
            approval["id"].as_str().unwrap(),
            decision,
            approval["preview"]["digest"].as_str(),
        )
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let state = host.run(&owner, &run.id).await.unwrap().state;
                if matches!(
                    state,
                    RunState::Completed | RunState::Failed | RunState::Cancelled
                ) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let jobs = host.jobs(&owner, &session, None).await.unwrap().items;
        if decision == "approve" {
            assert_eq!(jobs.len(), 1);
            let job = fixture
                .wait(&session, &jobs[0].id, JobState::Completed)
                .await;
            assert_eq!(job.summary.runId, run.id);
            assert_eq!(flowOutput(&fixture, &session, &job).await, json!("proof"));
        } else {
            assert!(jobs.is_empty());
        }
    }
    assert_eq!(host.configs("workflows").await.unwrap().len(), 1);
    fixture.finish().await;
}
