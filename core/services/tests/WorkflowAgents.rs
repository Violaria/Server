#[path = "../../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
#[path = "WorkflowAgents/Effects.rs"]
mod WorkflowEffects;
use ArmillaryProtocol::*;
use ArmillaryServerCore::{Host, HostConfig};
use ArmillaryServerPorts::Id;
use axum::{Json, Router, extract::State, http::header, response::IntoResponse, routing::post};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::sync::{Mutex, Semaphore};

struct Backend {
    Requests: Mutex<Vec<Value>>,
    Gate: Semaphore,
}
impl Default for Backend {
    fn default() -> Self {
        Self {
            Requests: Mutex::new(Vec::new()),
            Gate: Semaphore::new(0),
        }
    }
}
async fn Chat(State(Backend): State<Arc<Backend>>, Json(Body): Json<Value>) -> impl IntoResponse {
    Backend.Requests.lock().await.push(Body.clone());
    let Messages = Body["messages"].as_array().unwrap();
    let Last = Messages.last().unwrap();
    let First = Messages
        .iter()
        .find(|Message| Message["role"] == "user")
        .unwrap()["content"]
        .as_str()
        .unwrap();
    let mut Calls = vec![];
    let Text;
    if Body["model"] == "root" {
        if Last["role"] == "tool" {
            Text = "Submitted".to_owned();
        } else {
            Text = String::new();
            Calls.push(json!({"index":0,"id":"Launch","type":"function","function":{"name":"StartJob","arguments":json!({"Kind":"Escapement","Input":{"Workflow":"flow","Input":{}}}).to_string()}}));
        }
    } else {
        if First == "Blocked" || First == "pause" {
            Backend.Gate.acquire().await.unwrap().forget();
        }
        let Count = Messages
            .iter()
            .filter(|Message| Message["role"] == "assistant")
            .count();
        if First == "crash" && Count > 0 {
            Backend.Gate.acquire().await.unwrap().forget();
        }
        let Rounds = if First == "accepted-once" {
            0
        } else if First == "pages" {
            5
        } else {
            1
        };
        if Count < Rounds {
            Text = String::new();
            Calls.push(json!({"index":0,"id":format!("read-{Count}"),"type":"function","function":{"name":if First == "Denied" {"Write"} else {"Read"},"arguments":json!({"Path":"input.txt"}).to_string()}}));
            if First == "Effect" {
                Calls[0]["function"]["name"] = json!("Write");
                Calls[0]["function"]["arguments"]=json!(json!({"Path":"agent.txt","ExpectedVersion":"Missing","Content":"agent effect"}).to_string());
            }
            if First == "Partial" {
                Calls.push(json!({"index":1,"id":"Pending","type":"function","function":{"name":"CallCapability","arguments":json!({"Binding":"slow","Input":{"Texts":["pause"]}}).to_string()}}));
            }
        } else {
            Text = if First == "accepted-once" {
                "accepted gateway result".to_owned()
            } else {
                Messages
                    .iter()
                    .filter(|Message| Message["role"] == "tool")
                    .map(|Message| Message["content"].as_str().unwrap())
                    .collect::<Vec<_>>()
                    .join("\n")
            };
        }
    }
    let Delta = if Calls.is_empty() {
        json!({"content":Text})
    } else {
        json!({"tool_calls":Calls})
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":Delta,"finish_reason":if Calls.is_empty(){"stop"}else{"tool_calls"}}]}),
            json!({"choices":[],"usage":{"completion_tokens":7}})
        ),
    )
}
async fn Embed(State(Backend): State<Arc<Backend>>, Json(Body): Json<Value>) -> Json<Value> {
    Backend
        .Requests
        .lock()
        .await
        .push(json!({"Embedding":true}));
    Backend.Gate.acquire().await.unwrap().forget();
    Json(json!({"model":Body["model"],"data":[{"index":0,"embedding":[1.0,2.0]}]}))
}
fn Node(Name: &str, Kind: &str, Input: Value, Config: Value) -> Value {
    json!({"Id":Name,"Kind":Kind,"Config":Config,"Input":Input,"DependsOn":[],"TimeoutSeconds":30,"MaxAttempts":3})
}
fn Agent(Input: &str) -> Value {
    Node(
        "Agent",
        "Agent",
        json!(Input),
        json!({"Model":"helper","Prompt":"review","Tools":["Read"],"MaxTurns":8,"MaxOutputTokens":2048,"MaxTokensPerTurn":128}),
    )
}
struct Fixture {
    Dir: tempfile::TempDir,
    Host: Arc<Host>,
    Backend: Arc<Backend>,
    _Task: tokio::task::JoinHandle<()>,
}
impl Fixture {
    async fn New(Nodes: Vec<Value>) -> Self {
        let Dir = tempfile::tempdir().unwrap();
        std::fs::write(Dir.path().join("input.txt"), "persisted original 星").unwrap();
        let Backend = Arc::new(Backend::default());
        let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let Endpoint = format!("http://{}", Listener.local_addr().unwrap());
        let ServerState = Backend.clone();
        let Task = tokio::spawn(async move {
            axum::serve(
                Listener,
                Router::new()
                    .route("/v1/chat/completions", post(Chat))
                    .route("/v1/embeddings", post(Embed))
                    .with_state(ServerState),
            )
            .await
            .unwrap();
        });
        let Config:HostConfig = serde_json::from_value(json!({"ToolDescriptions":{"Write":"Write a versioned file.","Edit":"Edit a versioned file."},"CapabilityDescription":"Invoke a bound capability.","DataDir":Dir.path().join("data"),"Workspaces":{"work":Dir.path()},"Jobs":{"WorkflowDescription":"Submit a workflow.","MaxConcurrent":2,"MaxActivePerSession":4,"Descriptions":{"StartJob":"Submit.","GetJob":"Inspect.","CancelJob":"Cancel."}}})).unwrap();
        let Host = Host::Open(
            Config,
            ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
        )
        .await
        .unwrap();
        for Name in ["root", "helper"] {
            Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Instances",0,json!({"Id":Name,"Revision":1,"Driver":"vLLM","Endpoint":Endpoint,"ResourceGroup":Name,"MaxConcurrency":2,"Parameters":{"ContextMeter":"Utf8Estimate"}})).await.unwrap();
            Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Bindings",0,json!({"Id":Name,"Revision":1,"Instance":{"Id":Name},"ProviderModel":Name,"Parameters":{},"ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Recipe":{"Version":"1","Profile":"Agent"}})).await.unwrap();
        }
        Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner,
            "Prompts",
            0,
            json!({"Id":"Review","Revision":1,"Content":"Configured review prompt.","Variables":[]}),
        )
        .await
        .unwrap();
        Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Workflows",0,json!({"Id":"flow","Revision":1,"InputSchema":{"type":"object"},"OutputSchema":{},"Nodes":Nodes,"Output":{"$Step":Nodes[0]["Id"],"Pointer":""},"MaxConcurrent":2,"TimeoutSeconds":120})).await.unwrap();
        crate::ModelRoutes::Single(&Host.Store, "root", 1).await;
        crate::ModelRoutes::Single(&Host.Store, "helper", 1).await;
        let mut Recipe = json!({"Id":"r","Revision":1,"ModelRoute":{"Id":"root"},"ModelRoutes":[{"ModelBinding":{"Id":"helper"},"Route":{"Id":"helper"}}],"ModelBindings":{"helper":{"Id":"helper"}},"WorkflowBindings":{"flow":{"Id":"flow"}},"Prompts":{"System":{"Mode":"None"},"review":{"Mode":"Reference","Reference":{"Id":"Review"}}},"Permissions":{"AllowedTools":["Read","StartJob","GetJob","CancelJob"],"RequireApproval":["StartJob"]},"Budget":{"MaxTurns":8,"MaxOutputTokens":4096,"TimeoutSeconds":30}});
        if Nodes
            .iter()
            .any(|Node| Node["Kind"] == "ToolWithEffects" || Node["Kind"] == "AgentWithEffects")
        {
            Recipe["Permissions"]["AllowedTools"]
                .as_array_mut()
                .unwrap()
                .extend([json!("Write"), json!("Edit")]);
            Recipe["Permissions"]["RequireApproval"]
                .as_array_mut()
                .unwrap()
                .extend([json!("Write"), json!("Edit")]);
        }
        if Nodes.iter().any(|Node| Node["Input"] == "Partial") {
            Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Instances",0,json!({"Id":"slow","Revision":1,"Driver":"OpenAI-Embeddings","Endpoint":Endpoint,"ResourceGroup":"slow","MaxConcurrency":1,"Parameters":{}})).await.unwrap();
            Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Capabilities",0,json!({"Id":"Text.Embedding","Revision":1,"Version":"1.0.0","InputSchema":{"type":"object","required":["Texts"]},"OutputSchema":{"type":"object","required":["Vectors","Dimensions"]},"ParametersSchema":{"type":"object","additionalProperties":false},"Streaming":false,"SideEffect":"None"})).await.unwrap();
            Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "CapabilityBindings",0,json!({"Id":"slow","Revision":1,"Capability":{"Id":"Text.Embedding"},"Instance":{"Id":"slow"},"Model":"Fixture","Parameters":{},"TimeoutSeconds":30,"MaxOutputBytes":4096})).await.unwrap();
            Recipe["CapabilityBindings"] = json!({"slow":{"Id":"slow"}});
            Recipe["Permissions"]["AllowedTools"]
                .as_array_mut()
                .unwrap()
                .push(json!("CallCapability"));
        }
        Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Prompts",0,json!({"Id":"memory","Revision":1,"Content":"PRIVATE MAIN AGENT MEMORY INSTRUCTIONS","Variables":[]})).await.unwrap();
        Recipe["Prompts"]["Memory"] = json!({"Mode":"Reference","Reference":{"Id":"memory"}});
        Host.PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Recipes",
            0,
            Recipe,
        )
        .await
        .unwrap();
        Self {
            Dir,
            Host,
            Backend,
            _Task: Task,
        }
    }
    async fn Session(&self) -> ArmillaryServerPorts::Result<SessionView> {
        self.Host
            .CreateSession(
                &ArmillaryServerCore::Caller::LocalOwner,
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
                    WorkspaceId: "work".into(),
                },
            )
            .await
    }
    async fn Launch(&self) -> (String, String) {
        let Session = self.Session().await.unwrap().Id;
        let Run = self
            .Host
            .StartRun(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session,
                &Id(),
                RunRequest {
                    TimeZone: None,
                    CompactionWindow: None,
                    Controls: None,
                    Compaction: None,
                    Skill: None,
                    Workflow: None,
                    Input: "Launch".into(),
                    AttemptOf: None,
                    Driven: None,
                    Attachments: None,
                },
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let Snapshot = self
                    .Host
                    .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &Session)
                    .await
                    .unwrap();
                for Approval in
                    Snapshot["Approvals"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter(|Approval| {
                            Approval["Status"] == "Pending" && Approval["Workflow"].is_null()
                        })
                {
                    assert!(Approval["Preview"]["Job"]["Prepared"]["NodeDependencies"].is_object());
                    self.Host
                        .DecidePreparedApproval(
                            &ArmillaryServerCore::Caller::LocalOwner,
                            Approval["Id"].as_str().unwrap(),
                            "Approve",
                            Approval["Preview"]["Digest"].as_str(),
                        )
                        .await
                        .unwrap();
                }
                if self
                    .Host
                    .Run(&ArmillaryServerCore::Caller::LocalOwner, &Run.Id)
                    .await
                    .unwrap()
                    .State
                    == RunState::Completed
                {
                    let Jobs = self
                        .Host
                        .Jobs(&ArmillaryServerCore::Caller::LocalOwner, &Session, None)
                        .await
                        .unwrap();
                    return (Session, Jobs.Items[0].Id.clone());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }
    async fn Wait(&self, Session: &str, JobId: &str, Want: JobState) -> JobView {
        let Result = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let Job = self
                    .Host
                    .Job(&ArmillaryServerCore::Caller::LocalOwner, Session, JobId)
                    .await
                    .unwrap();
                if Job.Summary.State == Want {
                    return Job;
                }
                assert!(
                    matches!(
                        Job.Summary.State,
                        JobState::Queued | JobState::Running | JobState::Waiting
                    ),
                    "{Job:?}"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        match Result {
            Ok(Job) => Job,
            Err(Error) => panic!(
                "waiting for {Want:?}: {Error:?}; current={:?}",
                self.Host
                    .Job(&ArmillaryServerCore::Caller::LocalOwner, Session, JobId)
                    .await
            ),
        }
    }
    async fn Sampled(&self, Count: usize) {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if self
                    .Backend
                    .Requests
                    .lock()
                    .await
                    .iter()
                    .filter(|Request| Request["model"] == "helper")
                    .count()
                    >= Count
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|Error| panic!("timed out awaiting helper request {Count}: {Error:?}"));
    }
}

#[tokio::test]
async fn AgentAndToolNodesPinDependenciesAndKeepTranscriptsPrivate() {
    let Fixture = Fixture::New(vec![
        Agent("ordinary"),
        Node(
            "Read",
            "Tool",
            json!({"Path":"input.txt"}),
            json!({"Tool":"Read"}),
        ),
    ])
    .await;
    let (SessionId, JobId) = Fixture.Launch().await;
    let Done = Fixture.Wait(&SessionId, &JobId, JobState::Completed).await;
    let Steps = Done.WorkflowSteps.as_ref().unwrap();
    let Output = Steps
        .iter()
        .find(|Step| Step.NodeId == "Agent")
        .unwrap()
        .Output
        .as_ref()
        .unwrap();
    assert!(
        Output["Text"]
            .as_str()
            .unwrap()
            .contains("persisted original")
    );
    assert_eq!(Output["Turns"], 2);
    assert_eq!(Output["ChargedTokens"], 14);
    assert_eq!(Output["Artifacts"].as_array().unwrap().len(), 1);
    let Page = Fixture
        .Host
        .WorkflowActivities(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SessionId,
            &JobId,
            "Agent",
            0,
        )
        .await
        .unwrap();
    assert_eq!(Page.Items.len(), 3);
    assert!(
        Page.Items
            .iter()
            .all(|Activity| Activity.State == WorkflowActivityState::Completed)
    );
    ArmillaryProtocol::ValidateDocument("WorkflowActivityPage", &json!(Page)).unwrap();
    assert_eq!(
        Fixture
            .Host
            .WorkflowActivities(
                &ArmillaryServerCore::Caller::LocalOwner,
                &SessionId,
                &JobId,
                "Read",
                0
            )
            .await
            .unwrap()
            .Items
            .len(),
        1
    );
    let Other = Fixture.Session().await.unwrap();
    assert!(
        Fixture
            .Host
            .WorkflowActivities(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Other.Id,
                &JobId,
                "Agent",
                0
            )
            .await
            .is_err()
    );
    assert!(
        Fixture
            .Host
            .WorkflowActivities(
                &ArmillaryServerCore::Caller::LocalOwner,
                &SessionId,
                &JobId,
                "agent/../read",
                0
            )
            .await
            .is_err()
    );
    assert!(
        Fixture
            .Host
            .WorkflowActivities(
                &ArmillaryServerCore::Caller::LocalOwner,
                &SessionId,
                &JobId,
                "Agent",
                u64::MAX
            )
            .await
            .is_err()
    );
    let Parent = Fixture
        .Host
        .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &SessionId)
        .await
        .unwrap();
    assert!(
        !Parent["Messages"]
            .to_string()
            .contains("persisted original")
    );
    let Requests = Fixture.Backend.Requests.lock().await;
    for Request in Requests
        .iter()
        .filter(|Request| Request["model"] == "helper")
    {
        assert_eq!(
            Request["messages"][0]["content"],
            "Configured review prompt."
        );
        assert!(!Request.to_string().contains("PRIVATE MAIN AGENT MEMORY"));
        assert!(!Request.to_string().contains("MemoryContext"));
        assert_eq!(Request["tools"].as_array().unwrap().len(), 1);
        assert_eq!(Request["tools"][0]["function"]["name"], "Read");
    }
    drop(Requests);
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn ActivitiesPaginateAndToolDenialsAreRecordedWithoutEffects() {
    let Fixture = Fixture::New(vec![Agent("pages")]).await;
    let (SessionId, JobId) = Fixture.Launch().await;
    Fixture.Wait(&SessionId, &JobId, JobState::Completed).await;
    let First = Fixture
        .Host
        .WorkflowActivities(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SessionId,
            &JobId,
            "Agent",
            0,
        )
        .await
        .unwrap();
    assert_eq!(First.Items.len(), 8);
    assert!(!First.Complete);
    let Second = Fixture
        .Host
        .WorkflowActivities(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SessionId,
            &JobId,
            "Agent",
            First.NextCursor.parse().unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(Second.Items.len(), 3);
    assert!(Second.Complete);
    assert!(
        Second.Items[0].Sequence.parse::<u64>().unwrap() > First.NextCursor.parse::<u64>().unwrap()
    );
    Fixture.Host.Stop().await;
    let Fixture = Fixture::New(vec![Agent("Denied")]).await;
    let (SessionId, JobId) = Fixture.Launch().await;
    Fixture.Wait(&SessionId, &JobId, JobState::Completed).await;
    let Page = Fixture
        .Host
        .WorkflowActivities(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SessionId,
            &JobId,
            "Agent",
            0,
        )
        .await
        .unwrap();
    assert_eq!(Page.Items[1].Result.as_ref().unwrap()["IsError"], true);
    assert_eq!(
        std::fs::read_to_string(Fixture.Dir.path().join("input.txt")).unwrap(),
        "persisted original 星"
    );
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn RejectsUnknownModelsPromptsToolsAndExpandedBudgetsAtSessionBinding() {
    for (Key, Value) in [
        ("Model", json!("missing")),
        ("Prompt", json!("missing")),
        ("Tools", json!(["StartJob"])),
        ("Tools", json!(["Write"])),
        ("MaxTurns", json!(9)),
        ("MaxOutputTokens", json!(8192)),
        ("MaxTokensPerTurn", json!(2048)),
    ] {
        let mut Node = Agent("ordinary");
        Node["Config"][Key] = Value;
        let Fixture = Fixture::New(vec![Node]).await;
        assert!(Fixture.Session().await.is_err(), "{Key}");
        Fixture.Host.Stop().await;
    }
}

#[tokio::test]
async fn PauseBlocksToolDispatchAndCancelPropagatesToSampling() {
    let Fixture = Fixture::New(vec![Agent("pause")]).await;
    let (SessionId, JobId) = Fixture.Launch().await;
    Fixture.Sampled(1).await;
    Fixture
        .Host
        .Lifecycle(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SessionId,
            "pause",
        )
        .await
        .unwrap();
    Fixture.Backend.Gate.add_permits(1);
    tokio::time::sleep(Duration::from_millis(150)).await;
    let Page = Fixture
        .Host
        .WorkflowActivities(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SessionId,
            &JobId,
            "Agent",
            0,
        )
        .await
        .unwrap();
    assert_eq!(Page.Items.len(), 1);
    assert_eq!(Page.Items[0].State, WorkflowActivityState::Completed);
    Fixture
        .Host
        .Lifecycle(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SessionId,
            "resume",
        )
        .await
        .unwrap();
    Fixture.Sampled(2).await;
    Fixture
        .Host
        .CancelJob(&ArmillaryServerCore::Caller::LocalOwner, &SessionId, &JobId)
        .await
        .unwrap();
    Fixture.Wait(&SessionId, &JobId, JobState::Cancelled).await;
    let Page = Fixture
        .Host
        .WorkflowActivities(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SessionId,
            &JobId,
            "Agent",
            0,
        )
        .await
        .unwrap();
    assert_eq!(
        Page.Items.last().unwrap().State,
        WorkflowActivityState::Interrupted
    );
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn InterruptedSamplingKeepsReservationsAndPinnedConfiguration() {
    let mut Node = Agent("Blocked");
    Node["Config"]["MaxTurns"] = json!(1);
    let mut Fixture = Fixture::New(vec![Node]).await;
    let (SessionId, JobId) = Fixture.Launch().await;
    Fixture.Sampled(1).await;
    let Before = Fixture
        .Host
        .Store
        .SessionSnapshot(&SessionId)
        .await
        .unwrap();
    Fixture.Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Bindings",1,json!({"Id":"helper","Revision":2,"Instance":{"Id":"helper"},"ProviderModel":"replacement","Parameters":{},"ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Recipe":{"Version":"1","Profile":"Agent"}})).await.unwrap();
    let Config = Fixture.Host.Config.clone();
    Fixture.Host.Stop().await;
    drop(Fixture.Host);
    Fixture.Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    assert_eq!(
        Fixture
            .Host
            .Store
            .SessionSnapshot(&SessionId)
            .await
            .unwrap(),
        Before
    );
    Fixture
        .Host
        .ResumeWorkflow(&ArmillaryServerCore::Caller::LocalOwner, &SessionId, &JobId)
        .await
        .unwrap();
    let Done = Fixture.Wait(&SessionId, &JobId, JobState::Failed).await;
    assert!(
        json!(Done)
            .to_string()
            .contains("Gateway.ReconcileRequired")
    );
    let Page = Fixture
        .Host
        .WorkflowActivities(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SessionId,
            &JobId,
            "Agent",
            0,
        )
        .await
        .unwrap();
    assert_eq!(Page.Items.len(), 1);
    assert_eq!(Page.Items[0].ReservedTokens, Some(128));
    assert_eq!(Page.Items[0].OutputTokens, None);
    assert_eq!(
        Fixture
            .Backend
            .Requests
            .lock()
            .await
            .iter()
            .filter(|Request| Request["model"] == "helper")
            .count(),
        1
    );
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn AcceptedGatewayResultSurvivesJournalFailureWithoutAnotherModelRequest() {
    use ArmillaryServerPorts::Gateway::Ledger::GatewayLedger;
    let mut Node = Agent("accepted-once");
    Node["Config"]["MaxTurns"] = json!(1);
    Node["Config"]["MaxOutputTokens"] = json!(128);
    let mut Fixture = Fixture::New(vec![Node]).await;
    let Database = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(Fixture.Host.Config.DataDir.join("armillarium.sqlite3")),
    )
    .await
    .unwrap();
    sqlx::query("CREATE TRIGGER rejectProjection BEFORE INSERT ON WorkflowMessages WHEN NEW.Id='model:1' BEGIN SELECT RAISE(ABORT,'injected journal projection failure'); END")
        .execute(&Database).await.unwrap();
    let (SessionId, JobId) = Fixture.Launch().await;
    Fixture.Wait(&SessionId, &JobId, JobState::Failed).await;
    let Query: GatewayUsageQuery = serde_json::from_value(json!({"FromUnixMs":0,
        "UntilUnixMs":9007199254740991_u64,"Limit":100,"Consumer":"Escapement.Generate"}))
    .unwrap();
    let Ledger = Fixture.Host.Store.GatewayUsage(&Query).await.unwrap();
    assert_eq!(Ledger.Items.len(), 1);
    let Attempt = Ledger.Items[0].Attempt.AttemptId.clone();
    let Accepted = Fixture
        .Host
        .Store
        .GatewayResponse(&Attempt)
        .await
        .unwrap()
        .unwrap();
    let Activities = Fixture
        .Host
        .WorkflowActivities(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SessionId,
            &JobId,
            "Agent",
            0,
        )
        .await
        .unwrap();
    assert_eq!(Activities.Items.len(), 1);
    assert_eq!(Activities.Items[0].ReservedTokens, Some(128));
    assert_eq!(Activities.Items[0].OutputTokens, None);
    let Config = Fixture.Host.Config.clone();
    Fixture.Host.Stop().await;
    drop(Fixture.Host);
    sqlx::query("DROP TRIGGER rejectProjection")
        .execute(&Database)
        .await
        .unwrap();
    Database.close().await;
    Fixture.Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    Fixture
        .Host
        .ResumeWorkflow(&ArmillaryServerCore::Caller::LocalOwner, &SessionId, &JobId)
        .await
        .unwrap();
    let Done = Fixture.Wait(&SessionId, &JobId, JobState::Completed).await;
    let Output = Done
        .WorkflowSteps
        .as_ref()
        .unwrap()
        .iter()
        .rev()
        .find(|Step| Step.NodeId == "Agent")
        .unwrap()
        .Output
        .as_ref()
        .unwrap_or_else(|| panic!("completed workflow has no output: {Done:?}"));
    assert_eq!(Output["Text"], "accepted gateway result");
    assert_eq!(Output["Turns"], 1);
    assert_eq!(Output["ChargedTokens"], 7);
    assert_eq!(
        Fixture
            .Backend
            .Requests
            .lock()
            .await
            .iter()
            .filter(|Request| Request["model"] == "helper")
            .count(),
        1
    );
    let Ledger = Fixture.Host.Store.GatewayUsage(&Query).await.unwrap();
    assert_eq!(Ledger.Items.len(), 1);
    assert_eq!(Ledger.Items[0].Attempt.State, GatewayAttemptState::Settled);
    assert_eq!(
        Fixture
            .Host
            .Store
            .GatewayResponse(&Attempt)
            .await
            .unwrap()
            .unwrap(),
        Accepted
    );
    Fixture.Host.Stop().await;
}

const AgentCrashEnv: &str = "ARMILLARY_AGENT_CRASH";

// Runs in the child process: reaches the recorded point, saves where it was and exits.
async fn ExitProcessAtTheRecordedAgentState(Path: String) {
    let Mode = std::env::var("ARMILLARY_AGENT_CRASH_MODE").unwrap();
    let mut Node = Agent(&Mode);
    if Mode == "Partial" {
        Node["Config"]["Tools"] = json!(["Read", "CallCapability"]);
    }
    let Fixture = Fixture::New(vec![Node]).await;
    let (SessionId, JobId) = Fixture.Launch().await;
    if Mode == "crash" {
        Fixture.Sampled(2).await;
    } else {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let Page = Fixture
                    .Host
                    .WorkflowActivities(
                        &ArmillaryServerCore::Caller::LocalOwner,
                        &SessionId,
                        &JobId,
                        "Agent",
                        0,
                    )
                    .await
                    .unwrap();
                if Page.Items.iter().any(|Value| {
                    Value.Id == "read-0" && Value.State == WorkflowActivityState::Completed
                }) && Fixture
                    .Backend
                    .Requests
                    .lock()
                    .await
                    .iter()
                    .any(|Request| Request["Embedding"] == true)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    let Snapshot = Fixture
        .Host
        .Store
        .SessionSnapshot(&SessionId)
        .await
        .unwrap();
    std::fs::write(Path,json!({"Config":Fixture.Host.Config,"Session":SessionId,"Job":JobId,"Endpoint":Snapshot.Instance.Endpoint}).to_string()).unwrap();
    std::process::exit(74);
}

async fn AssertRecoveryAfterProcessExit(Mode: &str) {
    let Temp = tempfile::tempdir().unwrap();
    let Path = Temp.path().join("crash.json");
    let Status = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "ActualProcessExitPreservesReceiptsAndBlocksUnknownModelReplay",
            "--nocapture",
        ])
        .env(AgentCrashEnv, &Path)
        .env("ARMILLARY_AGENT_CRASH_MODE", Mode)
        .status()
        .await
        .unwrap();
    assert_eq!(Status.code(), Some(74));
    let Saved: Value = serde_json::from_slice(&std::fs::read(Path).unwrap()).unwrap();
    let Config: HostConfig = serde_json::from_value(Saved["Config"].clone()).unwrap();
    let Root = Config.DataDir.parent().unwrap().to_owned();
    std::fs::write(Root.join("input.txt"), "changed after crash").unwrap();
    let SharedBackend = Arc::new(Backend::default());
    SharedBackend.Gate.add_permits(1);
    let Listener = tokio::net::TcpListener::bind(
        Saved["Endpoint"]
            .as_str()
            .unwrap()
            .strip_prefix("http://")
            .unwrap(),
    )
    .await
    .unwrap();
    let Router = Router::new()
        .route("/v1/chat/completions", post(Chat))
        .route("/v1/embeddings", post(Embed))
        .with_state(SharedBackend.clone());
    let Task = tokio::spawn(async move {
        axum::serve(Listener, Router).await.unwrap();
    });
    let Host = Host::Open(
        Config.clone(),
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    let (SessionId, JobId) = (
        Saved["Session"].as_str().unwrap(),
        Saved["Job"].as_str().unwrap(),
    );
    assert_eq!(
        Host.Job(&ArmillaryServerCore::Caller::LocalOwner, SessionId, JobId)
            .await
            .unwrap()
            .Summary
            .State,
        JobState::Interrupted
    );
    let Before = Host
        .WorkflowActivities(
            &ArmillaryServerCore::Caller::LocalOwner,
            SessionId,
            JobId,
            "Agent",
            0,
        )
        .await
        .unwrap();
    assert_eq!(Before.Items.len(), 3);
    assert_eq!(Before.Items[0].State, WorkflowActivityState::Completed);
    let SavedRead = Before
        .Items
        .iter()
        .find(|Activity| Activity.Id == "read-0")
        .unwrap();
    assert_eq!(SavedRead.State, WorkflowActivityState::Completed);
    assert_eq!(
        Before
            .Items
            .iter()
            .filter(|Activity| Activity.State == WorkflowActivityState::Interrupted)
            .count(),
        1
    );
    Host.ResumeWorkflow(&ArmillaryServerCore::Caller::LocalOwner, SessionId, JobId)
        .await
        .unwrap();
    let Expected = if Mode == "crash" {
        JobState::Failed
    } else {
        JobState::Completed
    };
    let Done = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let Job = Host
                .Job(&ArmillaryServerCore::Caller::LocalOwner, SessionId, JobId)
                .await
                .unwrap();
            if Job.Summary.State == Expected {
                break Job;
            }
            assert!(
                matches!(
                    Job.Summary.State,
                    JobState::Queued | JobState::Running | JobState::Waiting
                ),
                "{Job:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    if Mode == "crash" {
        assert!(
            json!(Done)
                .to_string()
                .contains("Gateway.ReconcileRequired")
        );
        assert!(
            SharedBackend.Requests.lock().await.is_empty(),
            "unknown inference must not be resent"
        );
    } else {
        let Output = Done
            .WorkflowSteps
            .as_ref()
            .unwrap()
            .last()
            .unwrap()
            .Output
            .as_ref()
            .unwrap();
        assert!(
            Output["Text"]
                .as_str()
                .unwrap()
                .contains("persisted original")
        );
        assert_eq!(Output["Turns"], 2);
        assert_eq!(Output["ChargedTokens"], 14);
        assert_eq!(
            SharedBackend
                .Requests
                .lock()
                .await
                .iter()
                .filter(|Request| Request["model"] == "helper")
                .count(),
            1
        );
    }
    let After = Host
        .WorkflowActivities(
            &ArmillaryServerCore::Caller::LocalOwner,
            SessionId,
            JobId,
            "Agent",
            0,
        )
        .await
        .unwrap();
    assert_eq!(After.Items.len(), if Mode == "crash" { 3 } else { 4 });
    assert_eq!(
        After
            .Items
            .iter()
            .find(|Activity| Activity.Id == "read-0")
            .unwrap(),
        SavedRead
    );
    Host.Stop().await;
    drop(Host);
    Task.abort();
    AssertRestoredStoreKeepsAgentActivities(
        Temp.path(),
        &Config.DataDir,
        SessionId,
        JobId,
        Mode,
        &After,
    )
    .await;
    std::fs::remove_dir_all(Root).unwrap();
}

async fn AssertRestoredStoreKeepsAgentActivities(
    Temp: &std::path::Path,
    DataDir: &std::path::Path,
    SessionId: &str,
    JobId: &str,
    Mode: &str,
    After: &WorkflowActivityPage,
) {
    let Store = ArmillaryStore::Store::Open(DataDir).await.unwrap();
    let Backup = Temp.join("backup");
    Store.Backup(&Backup).await.unwrap();
    Store.Close().await;
    let Restored = Temp.join("restored");
    ArmillaryStore::Store::Restore(&Backup, &Restored)
        .await
        .unwrap();
    let Store = ArmillaryStore::Store::Open(&Restored).await.unwrap();
    assert_eq!(
        Store
            .WorkflowActivities(SessionId, JobId, "Agent", 0)
            .await
            .unwrap(),
        *After
    );
    assert_eq!(
        Store
            .WorkflowTranscript(SessionId, JobId, "Agent")
            .await
            .unwrap()
            .len(),
        if Mode == "crash" { 3 } else { 5 }
    );
    Store.Close().await;
}

#[tokio::test]
async fn ActualProcessExitPreservesReceiptsAndBlocksUnknownModelReplay() {
    if let Ok(Path) = std::env::var(AgentCrashEnv) {
        ExitProcessAtTheRecordedAgentState(Path).await;
    }
    for Mode in ["crash", "Partial"] {
        AssertRecoveryAfterProcessExit(Mode).await;
    }
}

#[tokio::test]
async fn AReadOnlyToolNodeAsksAgainOnItsNextAttempt() {
    let Fixture = Fixture::New(vec![Node(
        "Read",
        "Tool",
        json!({"Path":"late.txt"}),
        json!({"Tool":"Read"}),
    )])
    .await;
    let (SessionId, JobId) = Fixture.Launch().await;
    Fixture.Wait(&SessionId, &JobId, JobState::Failed).await;
    std::fs::write(Fixture.Dir.path().join("late.txt"), "arrived later").unwrap();
    Fixture
        .Host
        .ResumeWorkflow(&ArmillaryServerCore::Caller::LocalOwner, &SessionId, &JobId)
        .await
        .unwrap();
    let Done = Fixture.Wait(&SessionId, &JobId, JobState::Completed).await;
    let Last = Done.WorkflowSteps.unwrap().pop().unwrap();
    assert_eq!(
        (Last.Attempt, Last.State),
        (2, WorkflowStepState::Completed)
    );
    assert!(json!(Last.Output).to_string().contains("arrived later"));
}

#[tokio::test]
async fn RetryPolicyRequiresEveryToolToDeclareReadOnlyRetry() {
    let Fixture = Fixture::New(vec![Node(
        "Read",
        "Tool",
        json!({"Path":"input.txt"}),
        json!({"Tool":"Read"}),
    )])
    .await;
    let Retry = json!({"Mode":"Retry","RetryOn":["Upstream"],"InitialDelayMilliseconds":10,"MaxDelayMilliseconds":10});
    let mut Revision = 1;
    let mut Publish = |mut Candidate: Value| {
        Candidate["FailurePolicy"] = Retry.clone();
        Revision += 1;
        let Host = Fixture.Host.clone();
        let Current = Revision;
        async move {
            Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Workflows",Current-1,json!({"Id":"flow","Revision":Current,"InputSchema":{"type":"object"},"OutputSchema":{},"Nodes":[Candidate],"Output":{"$Step":"step","Pointer":""},"MaxConcurrent":2,"TimeoutSeconds":120})).await
        }
    };
    // An Agent that only samples its model qualifies: confirmed replies are
    // reused and unknown samples never retry.
    let mut Sampling = Agent("ordinary");
    Sampling["Id"] = json!("step");
    Sampling["Config"]["Tools"] = json!([]);
    Publish(Sampling.clone()).await.unwrap();
    // Read and GetJob have no side effects but declare no retry authority.
    for Tool in ["Read", "GetJob"] {
        let UndeclaredTool = Node("step", "Tool", json!({}), json!({"Tool":Tool}));
        assert_eq!(
            Publish(UndeclaredTool).await.unwrap_err().Code,
            "Workflow.RetryPolicy"
        );
        let mut AgentWithUndeclared = Sampling.clone();
        AgentWithUndeclared["Config"]["Tools"] = json!([Tool]);
        assert_eq!(
            Publish(AgentWithUndeclared).await.unwrap_err().Code,
            "Workflow.RetryPolicy"
        );
    }
    Fixture.Host.Stop().await;
}
