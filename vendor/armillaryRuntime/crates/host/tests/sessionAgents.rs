#[path = "support/modelRoutes.rs"]
mod modelRoutes;
use armillaryHost::{Host, HostConfig};
use armillaryProtocol::*;
use axum::{Json, Router, extract::State, http::header, response::IntoResponse, routing::post};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::sync::{Mutex, Semaphore};
struct Backend {
    requests: Mutex<Vec<Value>>,
    gate: Semaphore,
}
async fn chat(State(backend): State<Arc<Backend>>, Json(body): Json<Value>) -> impl IntoResponse {
    backend.requests.lock().await.push(body.clone());
    let messages = body["messages"].as_array().unwrap();
    let first = messages
        .iter()
        .find(|message| message["role"] == "user")
        .unwrap()["content"]
        .as_str()
        .unwrap();
    let assistantCount = messages
        .iter()
        .filter(|message| message["role"] == "assistant")
        .count();
    if first == "blocked" && assistantCount == 0 {
        backend.gate.acquire().await.unwrap().forget();
    }
    let (name, args) = if body["model"] == "root" && assistantCount == 0 {
        (
            "AgentStart",
            json!({"agent":"helper","input":if matches!(first,"spawn-blocked"|"fail-parent"|"wait-blocked"){"blocked"}else{"read"},"contextMode":"empty","mode":if matches!(first,"background"|"spawn-blocked"|"fail-parent"){"background"}else{"foreground"},"waitMs":if matches!(first,"spawn-blocked"|"fail-parent"){0}else if first=="wait-blocked"{20000}else{1000},"budget":{"maxTurns":4,"maxOutputTokens":512,"maxTokensPerTurn":128,"timeoutSeconds":20}}),
        )
    } else if first == "read" && assistantCount == 0 {
        ("Read", json!({"path":"input.txt"}))
    } else {
        ("", json!({}))
    };
    let (name, args) = if first == "fail-parent" && assistantCount > 0 {
        ("Read", json!({"path":"input.txt"}))
    } else {
        (name, args)
    };
    let delta = if name.is_empty() {
        json!({"content":format!("done:{}",messages.last().unwrap()["content"])})
    } else {
        json!({"tool_calls":[{"index":0,"id":if first=="fail-parent" {"call-0".to_string()}else{format!("call-{assistantCount}")},"type":"function","function":{"name":name,"arguments":args.to_string()}}]})
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":delta,"finish_reason":if name.is_empty(){"stop"}else{"tool_calls"}}]}),
            json!({"choices":[],"usage":{"completion_tokens":7}})
        ),
    )
}
struct Fixture {
    dir: tempfile::TempDir,
    host: Arc<Host>,
    backend: Arc<Backend>,
    task: tokio::task::JoinHandle<()>,
}
impl Fixture {
    async fn new() -> Self {
        Self::withConcurrency(1).await
    }
    async fn withConcurrency(concurrency: u64) -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("input.txt"), "original evidence 星").unwrap();
        let backend = Arc::new(Backend {
            requests: Mutex::default(),
            gate: Semaphore::new(0),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let serverState = backend.clone();
        let task = tokio::spawn(async move {
            axum::serve(
                listener,
                Router::new()
                    .route("/v1/chat/completions", post(chat))
                    .with_state(serverState),
            )
            .await
            .unwrap()
        });
        let config:HostConfig=serde_json::from_value(json!({"dataDir":dir.path().join("data"),"workspaces":{"w":dir.path()},"readDescription":"Read text","jobs":{"workflowDescription":"Run a configured workflow.","maxConcurrent":2,"maxActivePerSession":4,"descriptions":{"StartJob":"Submit a workflow.","GetJob":"Inspect a workflow.","CancelJob":"Cancel a workflow."}},"toolDescriptions":{"AgentStart":"Delegate an explicit task.","AgentContinue":"Continue with an explicit budget.","AgentSend":"Deliver input without restarting.","AgentResult":"Read a child result.","AgentStop":"Stop a child subtree."}})).unwrap();
        let host = Host::open(config, armillaryHost::HostExtensions::default())
            .await
            .unwrap();
        host.publishConfig(&armillaryHost::Caller::LocalOwner, "instances",0,json!({"id":"local","revision":1,"driver":"vLLM","endpoint":endpoint,"resourceGroup":"gpu","maxConcurrency":concurrency,"parameters":{"contextMeter":"utf8Estimate"}})).await.unwrap();
        for name in ["root", "helper"] {
            host.publishConfig(&armillaryHost::Caller::LocalOwner, "bindings",0,json!({"id":name,"revision":1,"instance":{"id":"local","revision":1},"providerModel":name,"contextTokens":32768,"maxOutputTokens":512,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}})).await.unwrap();
        }
        crate::modelRoutes::single(&host.store, "root", 1).await;
        crate::modelRoutes::single(&host.store, "helper", 1).await;
        host.publishConfig(&armillaryHost::Caller::LocalOwner, "agents",0,json!({"id":"helper","revision":1,"modelRoute":{"id":"helper","revision":1},"prompt":{"mode":"none"},"tools":["Read"],"delegates":[],"budget":{"maxTurns":8,"maxOutputTokens":4096,"maxTokensPerTurn":512,"timeoutSeconds":60}})).await.unwrap();
        host.publishConfig(&armillaryHost::Caller::LocalOwner, "agents",0,json!({"id":"coordinator","revision":1,"modelRoute":{"id":"root","revision":1},"prompt":{"mode":"none"},"tools":["Read","AgentStart"],"delegates":["helper"],"budget":{"maxTurns":8,"maxOutputTokens":4096,"maxTokensPerTurn":512,"timeoutSeconds":60}})).await.unwrap();
        host.publishConfig(&armillaryHost::Caller::LocalOwner, "recipes",0,json!({"id":"r","revision":1,"modelRoute":{"id":"root","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":["Read","AgentStart","AgentContinue","AgentSend","AgentResult","AgentStop"],"requireApproval":[]},"budget":{"maxTurns":8,"maxOutputTokens":8192,"timeoutSeconds":60},"agents":{"bindings":{"helper":{"id":"helper","revision":1},"coordinator":{"id":"coordinator","revision":1}},"maxAgents":8,"maxActiveExecutions":4,"maxDepth":3,"maxExecutions":16,"maxInboxMessages":16,"maxInboxBytes":65536,"maxTranscriptBytes":131072}})).await.unwrap();
        Self {
            dir,
            host,
            backend,
            task,
        }
    }
    async fn session(&self) -> String {
        self.host
            .createSession(
                &armillaryHost::Caller::LocalOwner,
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
                    workspaceId: "w".into(),
                },
            )
            .await
            .unwrap()
            .id
    }
    async fn start(&self, session: &str, key: &str, input: &str) -> AgentAcceptance {
        self.host
            .startAgent(
                &armillaryHost::Caller::LocalOwner,
                session,
                key,
                &request(input),
            )
            .await
            .unwrap()
    }
    async fn waitRequests(&self, count: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if self.backend.requests.lock().await.len() >= count {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    async fn finish(&self, session: &str, agentAcceptance: &AgentAcceptance) -> AgentExecution {
        self.host
            .waitAgent(
                &armillaryHost::Caller::LocalOwner,
                session,
                &agentAcceptance.agentId,
                &agentAcceptance.executionId,
                5000,
            )
            .await
            .unwrap()
    }
    async fn stop(self) {
        self.host.stop().await;
        self.task.abort();
    }
}
fn request(input: &str) -> AgentStartRequest {
    serde_json::from_value(json!({"agent":"helper","input":input,"origin":{"kind":"host"},"contextMode":"empty","mode":"background","budget":{"maxTurns":8,"maxOutputTokens":4096,"maxTokensPerTurn":128,"timeoutSeconds":30}})).unwrap()
}

#[tokio::test]
async fn operatorCommandsRequireHostOriginBeforeAdmission() {
    let fixture = Fixture::new().await;
    let session = fixture.session().await;
    let owner = armillaryHost::Caller::LocalOwner;
    let mut start = request("Observe.");
    start.origin = AgentOrigin::Run(AgentRunOrigin {
        kind: "run".into(),
        runId: armillaryCore::id(),
    });
    let continuation = AgentContinueRequest {
        input: start.input.clone(),
        origin: start.origin.clone(),
        budget: start.budget.clone(),
        mode: start.mode.clone(),
        waitMs: None,
    };
    assert_eq!(
        fixture
            .host
            .startAgent(&owner, &session, "start", &start)
            .await
            .unwrap_err()
            .code,
        "agent.invalid"
    );
    assert_eq!(
        fixture
            .host
            .continueAgent(&owner, &session, "absent", "continue", &continuation)
            .await
            .unwrap_err()
            .code,
        "agent.invalid"
    );
    assert!(
        fixture
            .host
            .agents(&owner, &session)
            .await
            .unwrap()
            .items
            .is_empty()
    );
    fixture.stop().await;
}

#[tokio::test]
async fn foregroundParentReleasesTheOnlyModelPermitAndSharesBudget() {
    let fixture = Fixture::new().await;
    let session = fixture.session().await;
    let run = fixture
        .host
        .startRun(
            &armillaryHost::Caller::LocalOwner,
            &session,
            "main",
            RunRequest {
                compactionWindow: None,
                controls: None,
                input: "foreground".into(),
                attemptOf: None,
                workflow: None,
                compaction: None,
                skill: None,
                attachments: None,
            },
        )
        .await
        .unwrap();
    let completed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run = fixture
                .host
                .run(&armillaryHost::Caller::LocalOwner, &run.id)
                .await
                .unwrap();
            if matches!(run.state, RunState::Completed | RunState::Failed) {
                break run;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(completed.state, RunState::Completed);
    let agents = fixture.host.store.agents(&session).await.unwrap();
    assert_eq!(agents.items.len(), 1);
    let execution = agents.items[0].execution.as_ref().unwrap();
    assert_eq!(execution.state, AgentExecutionState::Completed);
    assert_eq!(execution.usage.ownTokens, 14);
    assert!(
        execution
            .resultText
            .as_ref()
            .unwrap()
            .contains("original evidence")
    );
    let events = fixture
        .host
        .events(&armillaryHost::Caller::LocalOwner, &session, 0, 256)
        .await
        .unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.r#type == "extension.agent.result")
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event.r#type == "extension.agent.resultConsumed")
            .count(),
        1
    );
    assert!(fixture.backend.requests.lock().await.len() >= 4);
    fixture.stop().await;
}
#[tokio::test]
async fn inboxArrivingDuringSamplingPreventsEarlyCompletionAndContinuationIsExplicit() {
    let fixture = Fixture::new().await;
    let session = fixture.session().await;
    let acceptance = fixture.start(&session, "start", "blocked").await;
    fixture.waitRequests(1).await;
    let message = AgentMessageRequest {
        input: "next direction 星".into(),
    };
    let sent = fixture
        .host
        .sendAgentMessage(
            &armillaryHost::Caller::LocalOwner,
            &session,
            &acceptance.agentId,
            "message",
            &message,
        )
        .await
        .unwrap();
    assert_eq!(
        sent,
        fixture
            .host
            .sendAgentMessage(
                &armillaryHost::Caller::LocalOwner,
                &session,
                &acceptance.agentId,
                "message",
                &message
            )
            .await
            .unwrap()
    );
    fixture.backend.gate.add_permits(1);
    let done = fixture.finish(&session, &acceptance).await;
    assert_eq!(done.state, AgentExecutionState::Completed);
    assert_eq!(done.usage.turns, 2);
    assert!(done.resultText.unwrap().contains("next direction"));
    fixture
        .host
        .sendAgentMessage(
            &armillaryHost::Caller::LocalOwner,
            &session,
            &acceptance.agentId,
            "later",
            &AgentMessageRequest {
                input: "queued after completion".into(),
            },
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(fixture.backend.requests.lock().await.len(), 2);
    let mut continued = serde_json::to_value(request("continue")).unwrap();
    for key in ["agent", "contextMode"] {
        continued.as_object_mut().unwrap().remove(key);
    }
    let request: AgentContinueRequest = serde_json::from_value(continued).unwrap();
    let continueAcceptance = fixture
        .host
        .continueAgent(
            &armillaryHost::Caller::LocalOwner,
            &session,
            &acceptance.agentId,
            "continue",
            &request,
        )
        .await
        .unwrap();
    assert_eq!(acceptance.agentId, continueAcceptance.agentId);
    assert_ne!(acceptance.executionId, continueAcceptance.executionId);
    let completed = fixture.finish(&session, &continueAcceptance).await;
    assert_eq!(completed.state, AgentExecutionState::Completed);
    assert_eq!(completed.resultText.as_deref(), Some("done:\"continue\""));
    let calls = fixture.backend.requests.lock().await;
    let messages = calls.last().unwrap()["messages"].as_array().unwrap();
    assert_eq!(messages.last().unwrap()["content"], "continue");
    assert_eq!(
        messages[messages.len() - 2]["content"],
        "queued after completion"
    );
    drop(calls);
    assert_eq!(
        fixture
            .host
            .continueAgent(
                &armillaryHost::Caller::LocalOwner,
                &session,
                &acceptance.agentId,
                "continue",
                &request
            )
            .await
            .unwrap(),
        continueAcceptance
    );
    assert_eq!(
        fixture
            .host
            .store
            .agentExecution(&session, &acceptance.agentId, &acceptance.executionId)
            .await
            .unwrap()
            .usage
            .turns,
        2
    );
    fixture.stop().await;
}
#[tokio::test]
async fn pauseStopsDispatchAndStopPreservesSiblings() {
    let fixture = Fixture::new().await;
    let session = fixture.session().await;
    fixture
        .host
        .lifecycle(&armillaryHost::Caller::LocalOwner, &session, "pause")
        .await
        .unwrap();
    assert!(
        fixture
            .host
            .startAgent(
                &armillaryHost::Caller::LocalOwner,
                &session,
                "paused",
                &request("read")
            )
            .await
            .is_err()
    );
    fixture
        .host
        .lifecycle(&armillaryHost::Caller::LocalOwner, &session, "resume")
        .await
        .unwrap();
    let acceptance = fixture.start(&session, "a", "blocked").await;
    fixture.waitRequests(1).await;
    let readAcceptance = fixture.start(&session, "b", "read").await;
    fixture
        .host
        .stopAgent(
            &armillaryHost::Caller::LocalOwner,
            &session,
            &acceptance.agentId,
            "stop",
        )
        .await
        .unwrap();
    assert_eq!(
        fixture.finish(&session, &acceptance).await.state,
        AgentExecutionState::Cancelled
    );
    assert_eq!(
        fixture.finish(&session, &readAcceptance).await.state,
        AgentExecutionState::Completed
    );
    fixture
        .host
        .lifecycle(&armillaryHost::Caller::LocalOwner, &session, "close")
        .await
        .unwrap();
    assert_eq!(
        fixture
            .host
            .startAgent(
                &armillaryHost::Caller::LocalOwner,
                &session,
                "a",
                &request("blocked")
            )
            .await
            .unwrap(),
        acceptance
    );
    assert!(
        fixture
            .host
            .sendAgentMessage(
                &armillaryHost::Caller::LocalOwner,
                &session,
                &acceptance.agentId,
                "afterclose",
                &AgentMessageRequest { input: "no".into() }
            )
            .await
            .is_err()
    );
    fixture.stop().await;
}
#[tokio::test]
async fn localShutdownPreservesBudgetDeadlineAndBlocksUnknownInferenceReplay() {
    let fixture = Fixture::new().await;
    let session = fixture.session().await;
    let acceptance = fixture.start(&session, "a", "blocked").await;
    fixture.waitRequests(1).await;
    let before = fixture
        .host
        .store
        .agentExecution(&session, &acceptance.agentId, &acceptance.executionId)
        .await
        .unwrap();
    fixture.host.stop().await;
    let stopped = fixture
        .host
        .store
        .agentExecution(&session, &acceptance.agentId, &acceptance.executionId)
        .await
        .unwrap();
    assert_eq!(stopped.state, AgentExecutionState::Interrupted);
    assert_eq!(stopped.usage.reservedTokens, 128);
    let config = fixture.host.config.clone();
    fixture.host.store.close().await;
    drop(fixture.host);
    let host = Host::open(config, armillaryHost::HostExtensions::default())
        .await
        .unwrap();
    host.sendAgentMessage(
        &armillaryHost::Caller::LocalOwner,
        &session,
        &acceptance.agentId,
        "message",
        &AgentMessageRequest {
            input: "continued direction".into(),
        },
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(fixture.backend.requests.lock().await.len(), 1);
    let resumed = host
        .recoverAgent(
            &armillaryHost::Caller::LocalOwner,
            &session,
            &acceptance.agentId,
            &acceptance.executionId,
            "recover",
        )
        .await
        .unwrap();
    assert_eq!(resumed.deadlineAt, before.deadlineAt);
    assert_eq!(resumed.usage.reservedTokens, 128);
    fixture.backend.gate.add_permits(2);
    let done = host
        .waitAgent(
            &armillaryHost::Caller::LocalOwner,
            &session,
            &acceptance.agentId,
            &acceptance.executionId,
            5000,
        )
        .await
        .unwrap();
    assert_eq!(done.state, AgentExecutionState::Failed);
    assert!(
        json!(done)
            .to_string()
            .contains("gateway.reconcileRequired")
    );
    assert_eq!(fixture.backend.requests.lock().await.len(), 1);
    assert_eq!(done.usage.turns, 1);
    assert_eq!(done.usage.reservedTokens, 128);
    assert_eq!(done.deadlineAt, before.deadlineAt);
    host.stop().await;
    fixture.task.abort();
    drop(fixture.dir);
}
#[tokio::test]
async fn reboundWorkspaceRejectedBeforeDispatchButReceiptsRemainReadable() {
    let fixture = Fixture::new().await;
    let session = fixture.session().await;
    let acceptance = fixture.start(&session, "a", "read").await;
    assert_eq!(
        fixture.finish(&session, &acceptance).await.state,
        AgentExecutionState::Completed
    );
    fixture.host.stop().await;
    let mut config = fixture.host.config.clone();
    fixture.host.store.close().await;
    drop(fixture.host);
    let other = tempfile::tempdir().unwrap();
    config.workspaces.insert("w".into(), other.path().into());
    let host = Host::open(config, armillaryHost::HostExtensions::default())
        .await
        .unwrap();
    assert_eq!(
        host.startAgent(
            &armillaryHost::Caller::LocalOwner,
            &session,
            "a",
            &request("read")
        )
        .await
        .unwrap(),
        acceptance
    );
    assert!(
        host.startAgent(
            &armillaryHost::Caller::LocalOwner,
            &session,
            "new",
            &request("read")
        )
        .await
        .is_err()
    );
    host.stop().await;
    fixture.task.abort();
    drop(fixture.dir);
}

#[tokio::test]
async fn backgroundDescendantsSurviveSuccessButParentFailureAndSubtreeStopCancelThem() {
    let fixture = Fixture::withConcurrency(2).await;
    let session = fixture.session().await;
    for (index, input) in ["spawn-blocked", "fail-parent", "spawn-blocked"]
        .iter()
        .enumerate()
    {
        let mut startRequest = request(input);
        startRequest.agent = "coordinator".into();
        let parent = fixture
            .host
            .startAgent(
                &armillaryHost::Caller::LocalOwner,
                &session,
                &format!("parent-{index}"),
                &startRequest,
            )
            .await
            .unwrap();
        let ended = fixture.finish(&session, &parent).await;
        let views = fixture
            .host
            .agents(&armillaryHost::Caller::LocalOwner, &session)
            .await
            .unwrap();
        let child = views
            .items
            .iter()
            .find(|view| view.identity.parentAgentId.as_deref() == Some(&parent.agentId))
            .unwrap()
            .execution
            .as_ref()
            .unwrap()
            .clone();
        if *input == "fail-parent" {
            assert_eq!(ended.state, AgentExecutionState::Failed);
            assert_eq!(
                fixture
                    .host
                    .waitAgent(
                        &armillaryHost::Caller::LocalOwner,
                        &session,
                        &child.agentId,
                        &child.id,
                        5000
                    )
                    .await
                    .unwrap()
                    .state,
                AgentExecutionState::Cancelled
            );
        } else {
            assert_eq!(ended.state, AgentExecutionState::Completed);
            assert!(matches!(
                child.state,
                AgentExecutionState::Queued | AgentExecutionState::Running
            ));
            if index == 0 {
                fixture.backend.gate.add_permits(1);
                assert_eq!(
                    fixture
                        .host
                        .waitAgent(
                            &armillaryHost::Caller::LocalOwner,
                            &session,
                            &child.agentId,
                            &child.id,
                            5000
                        )
                        .await
                        .unwrap()
                        .state,
                    AgentExecutionState::Completed
                );
            } else {
                fixture
                    .host
                    .stopAgent(
                        &armillaryHost::Caller::LocalOwner,
                        &session,
                        &parent.agentId,
                        "stop-completed-parent",
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    fixture
                        .host
                        .waitAgent(
                            &armillaryHost::Caller::LocalOwner,
                            &session,
                            &child.agentId,
                            &child.id,
                            5000
                        )
                        .await
                        .unwrap()
                        .state,
                    AgentExecutionState::Cancelled
                );
            }
        }
    }
    fixture.stop().await;
}

#[tokio::test]
async fn aCancelledCallerStopsWaitingForItsForegroundAgent() {
    let fixture = Fixture::new().await;
    let session = fixture.session().await;
    let run = fixture
        .host
        .startRun(
            &armillaryHost::Caller::LocalOwner,
            &session,
            "main",
            RunRequest {
                compactionWindow: None,
                controls: None,
                input: "wait-blocked".into(),
                attemptOf: None,
                workflow: None,
                compaction: None,
                skill: None,
                attachments: None,
            },
        )
        .await
        .unwrap();
    // The parent sampled AgentStart and the child's first request is held.
    fixture.waitRequests(2).await;
    // A replacing input cancels the Run's control without stopping its Agents.
    fixture
        .host
        .enqueueInput(
            &armillaryHost::Caller::LocalOwner,
            &session,
            "replace",
            SessionInputRequest {
                compactionWindow: None,
                whenOnline: None,
                skill: None,
                input: "replacement".into(),
                priority: InputPriority::Now,
                attachments: None,
            },
        )
        .await
        .unwrap();
    let state = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let state = fixture
                .host
                .run(&armillaryHost::Caller::LocalOwner, &run.id)
                .await
                .unwrap()
                .state;
            if !matches!(state, RunState::Running | RunState::AwaitingPermission) {
                break state;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the foreground wait must end with its caller");
    assert_eq!(state, RunState::Cancelled);
    fixture.backend.gate.add_permits(8);
    fixture.stop().await;
}

#[tokio::test]
async fn anAgentDefinitionCannotBeGrantedAMainScopedTool() {
    let fixture = Fixture::new().await;
    for tool in ["StartJob", "GetJob", "CancelJob"] {
        let error = fixture.host.publishConfig(&armillaryHost::Caller::LocalOwner, "agents",0,json!({"id":"scoped","revision":1,"modelRoute":{"id":"helper","revision":1},"prompt":{"mode":"none"},"tools":["Read",tool],"delegates":[],"budget":{"maxTurns":4,"maxOutputTokens":1024,"maxTokensPerTurn":128,"timeoutSeconds":30}})).await.unwrap_err();
        assert_eq!(error.code, "agent.permission", "{tool}");
        assert_eq!(error.params["tool"], tool);
    }
    // A tool declared for every scope is accepted.
    fixture.host.publishConfig(&armillaryHost::Caller::LocalOwner, "agents",0,json!({"id":"scoped","revision":1,"modelRoute":{"id":"helper","revision":1},"prompt":{"mode":"none"},"tools":["Read","AgentStart"],"delegates":[],"budget":{"maxTurns":4,"maxOutputTokens":1024,"maxTokensPerTurn":128,"timeoutSeconds":30}})).await.unwrap();
    fixture.stop().await;
}

#[tokio::test]
async fn anOperatorWithOnlyTheParentRouteCannotDispatchTheHelperModel() {
    let fixture = Fixture::new().await;
    let host = &fixture.host;
    let owner = armillaryHost::Caller::LocalOwner;
    let access = json!({"scopes":["sessions:write"],"grants":{"models":{"kind":"ids","ids":["root"]},"recipes":{"kind":"ids","ids":["r"]},"workspaces":{"kind":"ids","ids":["w"]}}});
    host.createPrincipal(
        &owner,
        serde_json::from_value(json!({"id":"writer","name":"Writer","access":access})).unwrap(),
    )
    .await
    .unwrap();
    let key = host
        .createKey(
            &owner,
            "writer",
            serde_json::from_value(json!({"name":"parent-only","access":access})).unwrap(),
        )
        .await
        .unwrap();
    let (caller, _) = host.authenticate(&key.secret).await.unwrap();
    let session = host
        .createSession(
            &caller,
            serde_json::from_value(json!({"recipe":{"id":"r","revision":1},"workspaceId":"w"}))
                .unwrap(),
        )
        .await
        .unwrap();
    let request = serde_json::from_value(json!({"agent":"helper","input":"read","origin":{"kind":"host"},"contextMode":"empty","mode":"background","budget":{"maxTurns":1,"maxTokensPerTurn":32,"maxOutputTokens":32,"timeoutSeconds":5}})).unwrap();
    let child = host
        .startAgent(&caller, &session.id, "restricted-child", &request)
        .await
        .unwrap();
    let settled = host
        .waitAgent(
            &owner,
            &session.id,
            &child.agentId,
            &child.executionId,
            5000,
        )
        .await
        .unwrap();
    assert_eq!(settled.state, AgentExecutionState::Failed);
    assert_eq!(settled.error.unwrap().code, "auth.grantRevoked");
    assert!(fixture.backend.requests.lock().await.is_empty());
    host.stop().await;
    fixture.task.abort();
}
