#[path = "Support/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryHost::{Host, HostConfig};
use ArmillaryProtocol::*;
use axum::{Json, Router, extract::State, http::header, response::IntoResponse, routing::post};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::sync::{Mutex, Semaphore};
struct Backend {
    Requests: Mutex<Vec<Value>>,
    Gate: Semaphore,
}
async fn Chat(State(Backend): State<Arc<Backend>>, Json(Body): Json<Value>) -> impl IntoResponse {
    Backend.Requests.lock().await.push(Body.clone());
    let Messages = Body["Messages"].as_array().unwrap();
    let First = Messages
        .iter()
        .find(|Message| Message["Role"] == "User")
        .unwrap()["Content"]
        .as_str()
        .unwrap();
    let AssistantCount = Messages
        .iter()
        .filter(|Message| Message["Role"] == "Assistant")
        .count();
    if First == "Blocked" && AssistantCount == 0 {
        Backend.Gate.acquire().await.unwrap().forget();
    }
    let (Name, Args) = if Body["Model"] == "root" && AssistantCount == 0 {
        (
            "AgentStart",
            json!({"Agent":"helper","Input":if matches!(First,"spawn-blocked"|"fail-parent"|"wait-blocked"){"Blocked"}else{"Read"},"ContextMode":"Empty","Mode":if matches!(First,"Background"|"spawn-blocked"|"fail-parent"){"Background"}else{"Foreground"},"WaitMs":if matches!(First,"spawn-blocked"|"fail-parent"){0}else if First=="wait-blocked"{20000}else{1000},"Budget":{"MaxTurns":4,"MaxOutputTokens":512,"MaxTokensPerTurn":128,"TimeoutSeconds":20}}),
        )
    } else if First == "Read" && AssistantCount == 0 {
        ("Read", json!({"Path":"input.txt"}))
    } else {
        ("", json!({}))
    };
    let (Name, Args) = if First == "fail-parent" && AssistantCount > 0 {
        ("Read", json!({"Path":"input.txt"}))
    } else {
        (Name, Args)
    };
    let Delta = if Name.is_empty() {
        json!({"Content":format!("done:{}",Messages.last().unwrap()["Content"])})
    } else {
        json!({"tool_calls":[{"index":0,"id":if First=="fail-parent" {"call-0".to_string()}else{format!("call-{AssistantCount}")},"type":"function","function":{"name":Name,"arguments":Args.to_string()}}]})
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":Delta,"finish_reason":if Name.is_empty(){"Stop"}else{"tool_calls"}}]}),
            json!({"choices":[],"usage":{"completion_tokens":7}})
        ),
    )
}
struct Fixture {
    Dir: tempfile::TempDir,
    Host: Arc<Host>,
    Backend: Arc<Backend>,
    Task: tokio::task::JoinHandle<()>,
}
impl Fixture {
    async fn New() -> Self {
        Self::WithConcurrency(1).await
    }
    async fn WithConcurrency(Concurrency: u64) -> Self {
        let Dir = tempfile::tempdir().unwrap();
        std::fs::write(Dir.path().join("input.txt"), "original evidence 星").unwrap();
        let Backend = Arc::new(Backend {
            Requests: Mutex::default(),
            Gate: Semaphore::new(0),
        });
        let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let Endpoint = format!("http://{}", Listener.local_addr().unwrap());
        let ServerState = Backend.clone();
        let Task = tokio::spawn(async move {
            axum::serve(
                Listener,
                Router::new()
                    .route("/v1/chat/completions", post(Chat))
                    .with_state(ServerState),
            )
            .await
            .unwrap()
        });
        let Config:HostConfig=serde_json::from_value(json!({"DataDir":Dir.path().join("data"),"Workspaces":{"w":Dir.path()},"readDescription":"Read text","Jobs":{"workflowDescription":"Run a configured workflow.","MaxConcurrent":2,"MaxActivePerSession":4,"Descriptions":{"StartJob":"Submit a workflow.","GetJob":"Inspect a workflow.","CancelJob":"Cancel a workflow."}},"toolDescriptions":{"AgentStart":"Delegate an explicit task.","AgentContinue":"Continue with an explicit budget.","AgentSend":"Deliver input without restarting.","AgentResult":"Read a child result.","AgentStop":"Stop a child subtree."}})).unwrap();
        let Host = Host::Open(Config, ArmillaryHost::HostExtensions::default())
            .await
            .unwrap();
        Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, "Instances",0,json!({"Id":"local","Revision":1,"Driver":"vLLM","Endpoint":Endpoint,"ResourceGroup":"gpu","MaxConcurrency":Concurrency,"Parameters":{"contextMeter":"Utf8Estimate"}})).await.unwrap();
        for Name in ["root", "helper"] {
            Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, "Bindings",0,json!({"Id":Name,"Revision":1,"Instance":{"Id":"local","Revision":1},"ProviderModel":Name,"ContextTokens":32768,"MaxOutputTokens":512,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}})).await.unwrap();
        }
        crate::ModelRoutes::Single(&Host.Store, "root", 1).await;
        crate::ModelRoutes::Single(&Host.Store, "helper", 1).await;
        Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, "Agents",0,json!({"Id":"helper","Revision":1,"ModelRoute":{"Id":"helper","Revision":1},"Prompt":{"Mode":"None"},"Tools":["Read"],"Delegates":[],"Budget":{"MaxTurns":8,"MaxOutputTokens":4096,"MaxTokensPerTurn":512,"TimeoutSeconds":60}})).await.unwrap();
        Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, "Agents",0,json!({"Id":"coordinator","Revision":1,"ModelRoute":{"Id":"root","Revision":1},"Prompt":{"Mode":"None"},"Tools":["Read","AgentStart"],"Delegates":["helper"],"Budget":{"MaxTurns":8,"MaxOutputTokens":4096,"MaxTokensPerTurn":512,"TimeoutSeconds":60}})).await.unwrap();
        Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, "Recipes",0,json!({"Id":"r","Revision":1,"ModelRoute":{"Id":"root","Revision":1},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["Read","AgentStart","AgentContinue","AgentSend","AgentResult","AgentStop"],"RequireApproval":[]},"Budget":{"MaxTurns":8,"MaxOutputTokens":8192,"TimeoutSeconds":60},"Agents":{"Bindings":{"helper":{"Id":"helper","Revision":1},"coordinator":{"Id":"coordinator","Revision":1}},"MaxAgents":8,"MaxActiveExecutions":4,"MaxDepth":3,"MaxExecutions":16,"MaxInboxMessages":16,"MaxInboxBytes":65536,"MaxTranscriptBytes":131072}})).await.unwrap();
        Self {
            Dir,
            Host,
            Backend,
            Task,
        }
    }
    async fn Session(&self) -> String {
        self.Host
            .CreateSession(
                &ArmillaryHost::Caller::LocalOwner,
                SessionCreate {
                    Anonymous: None,
                    ApprovalMode: None,
                    Worktree: None,
                    Model: None,
                    Controls: None,
                    Recipe: VersionRef {
                        Id: "r".into(),
                        Revision: 1,
                    }
                    .into(),
                    WorkspaceId: "w".into(),
                },
            )
            .await
            .unwrap()
            .Id
    }
    async fn Start(&self, Session: &str, Key: &str, Input: &str) -> AgentAcceptance {
        self.Host
            .StartAgent(
                &ArmillaryHost::Caller::LocalOwner,
                Session,
                Key,
                &Request(Input),
            )
            .await
            .unwrap()
    }
    async fn WaitRequests(&self, Count: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if self.Backend.Requests.lock().await.len() >= Count {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    async fn Finish(&self, Session: &str, AgentAcceptance: &AgentAcceptance) -> AgentExecution {
        self.Host
            .WaitAgent(
                &ArmillaryHost::Caller::LocalOwner,
                Session,
                &AgentAcceptance.AgentId,
                &AgentAcceptance.ExecutionId,
                5000,
            )
            .await
            .unwrap()
    }
    async fn Stop(self) {
        self.Host.Stop().await;
        self.Task.abort();
    }
}
fn Request(Input: &str) -> AgentStartRequest {
    serde_json::from_value(json!({"Agent":"helper","Input":Input,"Origin":{"Kind":"Host"},"ContextMode":"Empty","Mode":"Background","Budget":{"MaxTurns":8,"MaxOutputTokens":4096,"MaxTokensPerTurn":128,"TimeoutSeconds":30}})).unwrap()
}

#[tokio::test]
async fn OperatorCommandsRequireHostOriginBeforeAdmission() {
    let Fixture = Fixture::New().await;
    let Session = Fixture.Session().await;
    let Owner = ArmillaryHost::Caller::LocalOwner;
    let mut Start = Request("Observe.");
    Start.Origin = AgentOrigin::Run(AgentRunOrigin {
        Kind: "Run".into(),
        RunId: ArmillaryCore::Id(),
    });
    let Continuation = AgentContinueRequest {
        Input: Start.Input.clone(),
        Origin: Start.Origin.clone(),
        Budget: Start.Budget.clone(),
        Mode: Start.Mode.clone(),
        WaitMs: None,
    };
    assert_eq!(
        Fixture
            .Host
            .StartAgent(&Owner, &Session, "start", &Start)
            .await
            .unwrap_err()
            .Code,
        "Agent.Invalid"
    );
    assert_eq!(
        Fixture
            .Host
            .ContinueAgent(&Owner, &Session, "absent", "Continue", &Continuation)
            .await
            .unwrap_err()
            .Code,
        "Agent.Invalid"
    );
    assert!(
        Fixture
            .Host
            .Agents(&Owner, &Session)
            .await
            .unwrap()
            .Items
            .is_empty()
    );
    Fixture.Stop().await;
}

#[tokio::test]
async fn ForegroundParentReleasesTheOnlyModelPermitAndSharesBudget() {
    let Fixture = Fixture::New().await;
    let Session = Fixture.Session().await;
    let Run = Fixture
        .Host
        .StartRun(
            &ArmillaryHost::Caller::LocalOwner,
            &Session,
            "main",
            RunRequest {
                CompactionWindow: None,
                Controls: None,
                Input: "Foreground".into(),
                AttemptOf: None,
                Workflow: None,
                Compaction: None,
                Skill: None,
                Attachments: None,
            },
        )
        .await
        .unwrap();
    let Completed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let Run = Fixture
                .Host
                .Run(&ArmillaryHost::Caller::LocalOwner, &Run.Id)
                .await
                .unwrap();
            if matches!(Run.State, RunState::Completed | RunState::Failed) {
                break Run;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(Completed.State, RunState::Completed);
    let Agents = Fixture.Host.Store.Agents(&Session).await.unwrap();
    assert_eq!(Agents.Items.len(), 1);
    let Execution = Agents.Items[0].Execution.as_ref().unwrap();
    assert_eq!(Execution.State, AgentExecutionState::Completed);
    assert_eq!(Execution.Usage.OwnTokens, 14);
    assert!(
        Execution
            .ResultText
            .as_ref()
            .unwrap()
            .contains("original evidence")
    );
    let Events = Fixture
        .Host
        .Events(&ArmillaryHost::Caller::LocalOwner, &Session, 0, 256)
        .await
        .unwrap();
    assert_eq!(
        Events
            .iter()
            .filter(|Event| Event.Type == "Extension.Agent.Result")
            .count(),
        1
    );
    assert_eq!(
        Events
            .iter()
            .filter(|Event| Event.Type == "Extension.Agent.ResultConsumed")
            .count(),
        1
    );
    assert!(Fixture.Backend.Requests.lock().await.len() >= 4);
    Fixture.Stop().await;
}
#[tokio::test]
async fn InboxArrivingDuringSamplingPreventsEarlyCompletionAndContinuationIsExplicit() {
    let Fixture = Fixture::New().await;
    let Session = Fixture.Session().await;
    let Acceptance = Fixture.Start(&Session, "start", "Blocked").await;
    Fixture.WaitRequests(1).await;
    let Message = AgentMessageRequest {
        Input: "next direction 星".into(),
    };
    let Sent = Fixture
        .Host
        .SendAgentMessage(
            &ArmillaryHost::Caller::LocalOwner,
            &Session,
            &Acceptance.AgentId,
            "Message",
            &Message,
        )
        .await
        .unwrap();
    assert_eq!(
        Sent,
        Fixture
            .Host
            .SendAgentMessage(
                &ArmillaryHost::Caller::LocalOwner,
                &Session,
                &Acceptance.AgentId,
                "Message",
                &Message
            )
            .await
            .unwrap()
    );
    Fixture.Backend.Gate.add_permits(1);
    let Done = Fixture.Finish(&Session, &Acceptance).await;
    assert_eq!(Done.State, AgentExecutionState::Completed);
    assert_eq!(Done.Usage.Turns, 2);
    assert!(Done.ResultText.unwrap().contains("next direction"));
    Fixture
        .Host
        .SendAgentMessage(
            &ArmillaryHost::Caller::LocalOwner,
            &Session,
            &Acceptance.AgentId,
            "Later",
            &AgentMessageRequest {
                Input: "queued after completion".into(),
            },
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(Fixture.Backend.Requests.lock().await.len(), 2);
    let mut Continued = serde_json::to_value(Request("Continue")).unwrap();
    for Key in ["Agent", "contextMode"] {
        Continued.as_object_mut().unwrap().remove(Key);
    }
    let Request: AgentContinueRequest = serde_json::from_value(Continued).unwrap();
    let ContinueAcceptance = Fixture
        .Host
        .ContinueAgent(
            &ArmillaryHost::Caller::LocalOwner,
            &Session,
            &Acceptance.AgentId,
            "Continue",
            &Request,
        )
        .await
        .unwrap();
    assert_eq!(Acceptance.AgentId, ContinueAcceptance.AgentId);
    assert_ne!(Acceptance.ExecutionId, ContinueAcceptance.ExecutionId);
    let Completed = Fixture.Finish(&Session, &ContinueAcceptance).await;
    assert_eq!(Completed.State, AgentExecutionState::Completed);
    assert_eq!(Completed.ResultText.as_deref(), Some("done:\"continue\""));
    let Calls = Fixture.Backend.Requests.lock().await;
    let Messages = Calls.last().unwrap()["Messages"].as_array().unwrap();
    assert_eq!(Messages.last().unwrap()["Content"], "Continue");
    assert_eq!(
        Messages[Messages.len() - 2]["Content"],
        "queued after completion"
    );
    drop(Calls);
    assert_eq!(
        Fixture
            .Host
            .ContinueAgent(
                &ArmillaryHost::Caller::LocalOwner,
                &Session,
                &Acceptance.AgentId,
                "Continue",
                &Request
            )
            .await
            .unwrap(),
        ContinueAcceptance
    );
    assert_eq!(
        Fixture
            .Host
            .Store
            .AgentExecution(&Session, &Acceptance.AgentId, &Acceptance.ExecutionId)
            .await
            .unwrap()
            .Usage
            .Turns,
        2
    );
    Fixture.Stop().await;
}
#[tokio::test]
async fn PauseStopsDispatchAndStopPreservesSiblings() {
    let Fixture = Fixture::New().await;
    let Session = Fixture.Session().await;
    Fixture
        .Host
        .Lifecycle(&ArmillaryHost::Caller::LocalOwner, &Session, "pause")
        .await
        .unwrap();
    assert!(
        Fixture
            .Host
            .StartAgent(
                &ArmillaryHost::Caller::LocalOwner,
                &Session,
                "Paused",
                &Request("Read")
            )
            .await
            .is_err()
    );
    Fixture
        .Host
        .Lifecycle(&ArmillaryHost::Caller::LocalOwner, &Session, "resume")
        .await
        .unwrap();
    let Acceptance = Fixture.Start(&Session, "a", "Blocked").await;
    Fixture.WaitRequests(1).await;
    let ReadAcceptance = Fixture.Start(&Session, "b", "Read").await;
    Fixture
        .Host
        .StopAgent(
            &ArmillaryHost::Caller::LocalOwner,
            &Session,
            &Acceptance.AgentId,
            "Stop",
        )
        .await
        .unwrap();
    assert_eq!(
        Fixture.Finish(&Session, &Acceptance).await.State,
        AgentExecutionState::Cancelled
    );
    assert_eq!(
        Fixture.Finish(&Session, &ReadAcceptance).await.State,
        AgentExecutionState::Completed
    );
    Fixture
        .Host
        .Lifecycle(&ArmillaryHost::Caller::LocalOwner, &Session, "close")
        .await
        .unwrap();
    assert_eq!(
        Fixture
            .Host
            .StartAgent(
                &ArmillaryHost::Caller::LocalOwner,
                &Session,
                "a",
                &Request("Blocked")
            )
            .await
            .unwrap(),
        Acceptance
    );
    assert!(
        Fixture
            .Host
            .SendAgentMessage(
                &ArmillaryHost::Caller::LocalOwner,
                &Session,
                &Acceptance.AgentId,
                "afterclose",
                &AgentMessageRequest { Input: "no".into() }
            )
            .await
            .is_err()
    );
    Fixture.Stop().await;
}
#[tokio::test]
async fn LocalShutdownPreservesBudgetDeadlineAndBlocksUnknownInferenceReplay() {
    let Fixture = Fixture::New().await;
    let Session = Fixture.Session().await;
    let Acceptance = Fixture.Start(&Session, "a", "Blocked").await;
    Fixture.WaitRequests(1).await;
    let Before = Fixture
        .Host
        .Store
        .AgentExecution(&Session, &Acceptance.AgentId, &Acceptance.ExecutionId)
        .await
        .unwrap();
    Fixture.Host.Stop().await;
    let Stopped = Fixture
        .Host
        .Store
        .AgentExecution(&Session, &Acceptance.AgentId, &Acceptance.ExecutionId)
        .await
        .unwrap();
    assert_eq!(Stopped.State, AgentExecutionState::Interrupted);
    assert_eq!(Stopped.Usage.ReservedTokens, 128);
    let Config = Fixture.Host.Config.clone();
    Fixture.Host.Store.Close().await;
    drop(Fixture.Host);
    let Host = Host::Open(Config, ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    Host.SendAgentMessage(
        &ArmillaryHost::Caller::LocalOwner,
        &Session,
        &Acceptance.AgentId,
        "Message",
        &AgentMessageRequest {
            Input: "continued direction".into(),
        },
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(Fixture.Backend.Requests.lock().await.len(), 1);
    let Resumed = Host
        .RecoverAgent(
            &ArmillaryHost::Caller::LocalOwner,
            &Session,
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            "recover",
        )
        .await
        .unwrap();
    assert_eq!(Resumed.DeadlineAt, Before.DeadlineAt);
    assert_eq!(Resumed.Usage.ReservedTokens, 128);
    Fixture.Backend.Gate.add_permits(2);
    let Done = Host
        .WaitAgent(
            &ArmillaryHost::Caller::LocalOwner,
            &Session,
            &Acceptance.AgentId,
            &Acceptance.ExecutionId,
            5000,
        )
        .await
        .unwrap();
    assert_eq!(Done.State, AgentExecutionState::Failed);
    assert!(
        json!(Done)
            .to_string()
            .contains("Gateway.ReconcileRequired")
    );
    assert_eq!(Fixture.Backend.Requests.lock().await.len(), 1);
    assert_eq!(Done.Usage.Turns, 1);
    assert_eq!(Done.Usage.ReservedTokens, 128);
    assert_eq!(Done.DeadlineAt, Before.DeadlineAt);
    Host.Stop().await;
    Fixture.Task.abort();
    drop(Fixture.Dir);
}
#[tokio::test]
async fn ReboundWorkspaceRejectedBeforeDispatchButReceiptsRemainReadable() {
    let Fixture = Fixture::New().await;
    let Session = Fixture.Session().await;
    let Acceptance = Fixture.Start(&Session, "a", "Read").await;
    assert_eq!(
        Fixture.Finish(&Session, &Acceptance).await.State,
        AgentExecutionState::Completed
    );
    Fixture.Host.Stop().await;
    let mut Config = Fixture.Host.Config.clone();
    Fixture.Host.Store.Close().await;
    drop(Fixture.Host);
    let Other = tempfile::tempdir().unwrap();
    Config.Workspaces.insert("w".into(), Other.path().into());
    let Host = Host::Open(Config, ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    assert_eq!(
        Host.StartAgent(
            &ArmillaryHost::Caller::LocalOwner,
            &Session,
            "a",
            &Request("Read")
        )
        .await
        .unwrap(),
        Acceptance
    );
    assert!(
        Host.StartAgent(
            &ArmillaryHost::Caller::LocalOwner,
            &Session,
            "new",
            &Request("Read")
        )
        .await
        .is_err()
    );
    Host.Stop().await;
    Fixture.Task.abort();
    drop(Fixture.Dir);
}

#[tokio::test]
async fn BackgroundDescendantsSurviveSuccessButParentFailureAndSubtreeStopCancelThem() {
    let Fixture = Fixture::WithConcurrency(2).await;
    let Session = Fixture.Session().await;
    for (Index, Input) in ["spawn-blocked", "fail-parent", "spawn-blocked"]
        .iter()
        .enumerate()
    {
        let mut StartRequest = Request(Input);
        StartRequest.Agent = "coordinator".into();
        let Parent = Fixture
            .Host
            .StartAgent(
                &ArmillaryHost::Caller::LocalOwner,
                &Session,
                &format!("parent-{Index}"),
                &StartRequest,
            )
            .await
            .unwrap();
        let Ended = Fixture.Finish(&Session, &Parent).await;
        let Views = Fixture
            .Host
            .Agents(&ArmillaryHost::Caller::LocalOwner, &Session)
            .await
            .unwrap();
        let Child = Views
            .Items
            .iter()
            .find(|View| View.Identity.ParentAgentId.as_deref() == Some(&Parent.AgentId))
            .unwrap()
            .Execution
            .as_ref()
            .unwrap()
            .clone();
        if *Input == "fail-parent" {
            assert_eq!(Ended.State, AgentExecutionState::Failed);
            assert_eq!(
                Fixture
                    .Host
                    .WaitAgent(
                        &ArmillaryHost::Caller::LocalOwner,
                        &Session,
                        &Child.AgentId,
                        &Child.Id,
                        5000
                    )
                    .await
                    .unwrap()
                    .State,
                AgentExecutionState::Cancelled
            );
        } else {
            assert_eq!(Ended.State, AgentExecutionState::Completed);
            assert!(matches!(
                Child.State,
                AgentExecutionState::Queued | AgentExecutionState::Running
            ));
            if Index == 0 {
                Fixture.Backend.Gate.add_permits(1);
                assert_eq!(
                    Fixture
                        .Host
                        .WaitAgent(
                            &ArmillaryHost::Caller::LocalOwner,
                            &Session,
                            &Child.AgentId,
                            &Child.Id,
                            5000
                        )
                        .await
                        .unwrap()
                        .State,
                    AgentExecutionState::Completed
                );
            } else {
                Fixture
                    .Host
                    .StopAgent(
                        &ArmillaryHost::Caller::LocalOwner,
                        &Session,
                        &Parent.AgentId,
                        "stop-completed-parent",
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    Fixture
                        .Host
                        .WaitAgent(
                            &ArmillaryHost::Caller::LocalOwner,
                            &Session,
                            &Child.AgentId,
                            &Child.Id,
                            5000
                        )
                        .await
                        .unwrap()
                        .State,
                    AgentExecutionState::Cancelled
                );
            }
        }
    }
    Fixture.Stop().await;
}

#[tokio::test]
async fn ACancelledCallerStopsWaitingForItsForegroundAgent() {
    let Fixture = Fixture::New().await;
    let Session = Fixture.Session().await;
    let Run = Fixture
        .Host
        .StartRun(
            &ArmillaryHost::Caller::LocalOwner,
            &Session,
            "main",
            RunRequest {
                CompactionWindow: None,
                Controls: None,
                Input: "wait-blocked".into(),
                AttemptOf: None,
                Workflow: None,
                Compaction: None,
                Skill: None,
                Attachments: None,
            },
        )
        .await
        .unwrap();
    // The parent sampled AgentStart and the child's first request is held.
    Fixture.WaitRequests(2).await;
    // A replacing input cancels the Run's control without stopping its Agents.
    Fixture
        .Host
        .EnqueueInput(
            &ArmillaryHost::Caller::LocalOwner,
            &Session,
            "Replace",
            SessionInputRequest {
                CompactionWindow: None,
                WhenOnline: None,
                Skill: None,
                Input: "replacement".into(),
                Priority: InputPriority::Now,
                Attachments: None,
            },
        )
        .await
        .unwrap();
    let Shared = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let Shared = Fixture
                .Host
                .Run(&ArmillaryHost::Caller::LocalOwner, &Run.Id)
                .await
                .unwrap()
                .State;
            if !matches!(Shared, RunState::Running | RunState::AwaitingPermission) {
                break Shared;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the foreground wait must end with its caller");
    assert_eq!(Shared, RunState::Cancelled);
    Fixture.Backend.Gate.add_permits(8);
    Fixture.Stop().await;
}

#[tokio::test]
async fn AnAgentDefinitionCannotBeGrantedAMainScopedTool() {
    let Fixture = Fixture::New().await;
    for Tool in ["StartJob", "GetJob", "CancelJob"] {
        let Error = Fixture.Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, "Agents",0,json!({"Id":"scoped","Revision":1,"ModelRoute":{"Id":"helper","Revision":1},"Prompt":{"Mode":"None"},"Tools":["Read",Tool],"Delegates":[],"Budget":{"MaxTurns":4,"MaxOutputTokens":1024,"MaxTokensPerTurn":128,"TimeoutSeconds":30}})).await.unwrap_err();
        assert_eq!(Error.Code, "Agent.Permission", "{Tool}");
        assert_eq!(Error.Params["Tool"], Tool);
    }
    // A tool declared for every scope is accepted.
    Fixture.Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, "Agents",0,json!({"Id":"scoped","Revision":1,"ModelRoute":{"Id":"helper","Revision":1},"Prompt":{"Mode":"None"},"Tools":["Read","AgentStart"],"Delegates":[],"Budget":{"MaxTurns":4,"MaxOutputTokens":1024,"MaxTokensPerTurn":128,"TimeoutSeconds":30}})).await.unwrap();
    Fixture.Stop().await;
}

#[tokio::test]
async fn AnOperatorWithOnlyTheParentRouteCannotDispatchTheHelperModel() {
    let Fixture = Fixture::New().await;
    let Host = &Fixture.Host;
    let Owner = ArmillaryHost::Caller::LocalOwner;
    let Access = json!({"Scopes":["Sessions:Write"],"Grants":{"Models":{"Kind":"Ids","Ids":["root"]},"Recipes":{"Kind":"Ids","Ids":["r"]},"Workspaces":{"Kind":"Ids","Ids":["w"]}}});
    Host.CreatePrincipal(
        &Owner,
        serde_json::from_value(json!({"Id":"writer","Name":"Writer","Access":Access})).unwrap(),
    )
    .await
    .unwrap();
    let Key = Host
        .CreateKey(
            &Owner,
            "writer",
            serde_json::from_value(json!({"Name":"parent-only","Access":Access})).unwrap(),
        )
        .await
        .unwrap();
    let (Caller, _) = Host.Authenticate(&Key.Secret).await.unwrap();
    let Session = Host
        .CreateSession(
            &Caller,
            serde_json::from_value(json!({"Recipe":{"Id":"r","Revision":1},"WorkspaceId":"w"}))
                .unwrap(),
        )
        .await
        .unwrap();
    let Request = serde_json::from_value(json!({"Agent":"helper","Input":"Read","Origin":{"Kind":"Host"},"ContextMode":"Empty","Mode":"Background","Budget":{"MaxTurns":1,"MaxTokensPerTurn":32,"MaxOutputTokens":32,"TimeoutSeconds":5}})).unwrap();
    let Child = Host
        .StartAgent(&Caller, &Session.Id, "restricted-child", &Request)
        .await
        .unwrap();
    let Settled = Host
        .WaitAgent(
            &Owner,
            &Session.Id,
            &Child.AgentId,
            &Child.ExecutionId,
            5000,
        )
        .await
        .unwrap();
    assert_eq!(Settled.State, AgentExecutionState::Failed);
    assert_eq!(Settled.Error.unwrap().Code, "Auth.GrantRevoked");
    assert!(Fixture.Backend.Requests.lock().await.is_empty());
    Host.Stop().await;
    Fixture.Task.abort();
}
