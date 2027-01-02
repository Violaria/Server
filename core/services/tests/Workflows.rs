#[path = "../../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryProtocol::*;
use ArmillaryServerCore::{Host, HostConfig};
use ArmillaryServerPorts::{
    Digest, Fault, Id, Result,
    Workflow::{Evaluate, Graph, NodeContext, NodeExecutor, NodeSpec},
};
use async_trait::async_trait;
use axum::{Json, Router, http::header, response::IntoResponse, routing::post};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::{Mutex, Semaphore};
struct Probe {
    Calls: Mutex<BTreeMap<String, u64>>,
    Release: Semaphore,
    Digest: &'static str,
    Active: std::sync::atomic::AtomicUsize,
    Peak: std::sync::atomic::AtomicUsize,
}
impl Probe {
    fn New(Digest: &'static str) -> Arc<Self> {
        Arc::new(Self {
            Calls: Mutex::new(BTreeMap::new()),
            Release: Semaphore::new(0),
            Digest,
            Active: std::sync::atomic::AtomicUsize::new(0),
            Peak: std::sync::atomic::AtomicUsize::new(0),
        })
    }
}
#[async_trait]
impl NodeExecutor for Probe {
    fn Specification(&self) -> NodeSpec {
        NodeSpec {
            Kind: "testNode".into(),
            ImplementationDigest: Digest(self.Digest.as_bytes()),
            ConfigSchema: json!({"type":"object","properties":{"wait":{"type":"boolean"},"failFirst":{"type":"boolean"},"panic":{"type":"boolean"},"waitValue":{},"delayMs":{"type":"integer","minimum":0,"maximum":1000}},"additionalProperties":false}),
            InputSchema: json!({}),
            OutputSchema: json!({}),
            SideEffect: SideEffect::None,
        }
    }
    async fn Execute(&self, Context: &NodeContext, Config: &Value, Input: &Value) -> Result<Value> {
        *self
            .Calls
            .lock()
            .await
            .entry(Context.StepPath.clone())
            .or_default() += 1;
        struct Active<'a>(&'a std::sync::atomic::AtomicUsize);
        impl Drop for Active<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
            }
        }
        let Activity = self
            .Active
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1;
        let _Active = Active(&self.Active);
        self.Peak
            .fetch_max(Activity, std::sync::atomic::Ordering::SeqCst);
        if let Some(Delay) = Config["delayMs"].as_u64() {
            tokio::time::sleep(Duration::from_millis(Delay)).await;
        }
        assert!(Config["panic"] != true, "Fixture node panic");
        if Config["failFirst"] == true && Context.Attempt == 1 {
            return Err(Fault::New("test.first", "First attempt failed"));
        }
        if Config["wait"] == true || Config.get("waitValue") == Some(Input) {
            tokio::select! {Permit=self.Release.acquire()=>Permit.unwrap().forget(),_=Context.Session.Control.Cancel.cancelled()=>return Err(Fault::Cancelled())}
        }
        Ok(Input.clone())
    }
}
async fn Chat(Json(Body): Json<Value>) -> impl IntoResponse {
    let System = Body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|Message| Message["role"] == "system")
        .and_then(|Message| Message["content"].as_str())
        .unwrap_or_default();
    if System.starts_with("fixture-orchestrator-") {
        let Input = Body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|Message| Message["role"] == "user")
            .unwrap()["content"]
            .as_str()
            .unwrap();
        let Text = if System == "fixture-orchestrator-review" {
            let Input: Value = serde_json::from_str(Input).unwrap();
            json!({"Approved":Input["Iteration"]==1,"revisionRequests":if Input["Iteration"]==1 {vec![]} else {vec!["Revise using the evidence"]}}).to_string()
        } else {
            "A draft from the fixture provider.".into()
        };
        return (
            [(header::CONTENT_TYPE, "text/event-stream")],
            format!(
                "data: {}\n\ndata: [DONE]\n\n",
                json!({"choices":[{"index":0,"delta":{"content":Text},"finish_reason":"stop"}],"usage":{"completion_tokens":7}})
            ),
        );
    }
    let Last = Body["messages"].as_array().unwrap().last().unwrap();
    let Done = Last["role"] == "tool";
    let Delta = if Done {
        json!({"content":"Accepted."})
    } else {
        json!({"tool_calls":[{"index":0,"id":Id(),"type":"function","function":{"name":"StartJob","arguments":json!({"Kind":"Escapement","Input":serde_json::from_str::<Value>(Last["content"].as_str().unwrap()).unwrap()}).to_string()}}]})
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":Delta,"finish_reason":if Done{"stop"}else{"tool_calls"}}]})
        ),
    )
}
fn Node(Id: &str, Input: Value, Config: Value) -> Value {
    json!({"Id":Id,"Kind":"testNode","Config":Config,"Input":Input,"DependsOn":[],"TimeoutSeconds":30,"MaxAttempts":2})
}
fn Definition(Nodes: Vec<Value>, Output: Value) -> Value {
    json!({"Id":"flow","Revision":1,"InputSchema":{"type":"object"},"OutputSchema":{},"Nodes":Nodes,"Output":Output,"MaxConcurrent":2,"TimeoutSeconds":120})
}
struct Fixture {
    Host: Arc<Host>,
    Probe: Arc<Probe>,
    _Dir: tempfile::TempDir,
    Model: tokio::task::JoinHandle<()>,
}
impl Fixture {
    async fn New(Definition: Value) -> Self {
        Self::WithChildren(Definition, vec![]).await
    }
    async fn WithChildren(Definition: Value, Children: Vec<Value>) -> Self {
        Self::WithNodes(Definition, Children, vec![]).await
    }
    async fn WithNodes(
        Definition: Value,
        Children: Vec<Value>,
        mut Nodes: Vec<Arc<dyn NodeExecutor>>,
    ) -> Self {
        let Dir = tempfile::tempdir().unwrap();
        let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let Endpoint = format!("http://{}", Listener.local_addr().unwrap());
        let Model = tokio::spawn(async move {
            axum::serve(
                Listener,
                Router::new().route("/v1/chat/completions", post(Chat)),
            )
            .await
            .unwrap();
        });
        let Config:HostConfig=serde_json::from_value(json!({"DataDir":Dir.path().join("data"),"Workspaces":{"work":Dir.path()},"Jobs":{"WorkflowDescription":"Submit an escapement workflow Job with workflow alias and input.","MaxConcurrent":2,"MaxActivePerSession":4,"Descriptions":{"StartJob":"Submit a Job.","GetJob":"Read a Job.","CancelJob":"Cancel a Job."}}})).unwrap();
        let Probe = Probe::New("v1");
        Nodes.push(Probe.clone());
        let Host =
            Host::Open(
                Config,
                ArmillaryServerCore::HostExtensions {
                    WorkflowNodes: Nodes,
                    ..ArmillaryServerCore::HostExtensions::New(
                        ArmillaryServerOrchestration::Executors(),
                    )
                },
            )
            .await
            .unwrap();
        Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Instances",0,json!({"Id":"i","Revision":1,"Driver":"vLLM","Endpoint":Endpoint,"ResourceGroup":"g","MaxConcurrency":1,"Parameters":{"ContextMeter":"Utf8Estimate"}})).await.unwrap();
        Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Bindings",0,json!({"Id":"b","Revision":1,"Instance":{"Id":"i"},"ProviderModel":"Fixture","Parameters":{},"ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Recipe":{"Version":"1","Profile":"Agent"}})).await.unwrap();
        let mut Bindings = json!({"flow":{"Id":"flow"}});
        for Child in Children {
            Bindings[Child["Id"].as_str().unwrap()] = json!({"Id":Child["Id"]});
            Host.PublishConfig(
                &ArmillaryServerCore::Caller::LocalOwner,
                "Workflows",
                0,
                Child,
            )
            .await
            .unwrap();
        }
        Host.PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Workflows",
            0,
            Definition,
        )
        .await
        .unwrap();
        for Role in ["write", "review"] {
            Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Prompts",0,json!({"Id":Role,"Revision":1,"Content":format!("fixture-orchestrator-{Role}"),"Variables":[]})).await.unwrap();
        }
        crate::ModelRoutes::Single(&Host.Store, "b", 1).await;
        // The four workflow samples share their Run with the two controller turns.
        Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Recipes",0,json!({"Id":"r","Revision":1,"ModelRoute":{"Id":"b"},"WorkflowBindings":Bindings,"Prompts":{"System":{"Mode":"None"},"write":{"Mode":"Reference","Reference":{"Id":"write"}},"review":{"Mode":"Reference","Reference":{"Id":"review"}}},"Permissions":{"AllowedTools":["StartJob","GetJob","CancelJob"],"RequireApproval":["StartJob"]},"Budget":{"MaxTurns":6,"MaxOutputTokens":4096,"TimeoutSeconds":30}})).await.unwrap();
        Self {
            Host,
            Probe,
            _Dir: Dir,
            Model,
        }
    }
    async fn Launch(&self) -> (String, String) {
        let Session = self
            .Host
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
            .unwrap();
        let Run = self
            .Host
            .StartRun(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session.Id,
                &Id(),
                RunRequest {
                    TimeZone: None,
                    CompactionWindow: None,
                    Controls: None,
                    Compaction: None,
                    Skill: None,
                    Workflow: None,
                    Input: json!({"Workflow":"flow","Input":{"Text":"hello 星","go":false}})
                        .to_string(),
                    AttemptOf: None,
                    Driven: None,
                    Attachments: None,
                },
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let Snapshot = self
                    .Host
                    .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &Session.Id)
                    .await
                    .unwrap();
                for Approval in Snapshot["Approvals"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|Approval| Approval["Status"] == "Pending")
                {
                    assert_eq!(Approval["Preview"]["Job"]["Kind"], "Escapement");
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
                        .Jobs(&ArmillaryServerCore::Caller::LocalOwner, &Session.Id, None)
                        .await
                        .unwrap();
                    assert_eq!(Jobs.Items.len(), 1, "{Snapshot}");
                    break (Session.Id.clone(), Jobs.Items[0].Id.clone());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }
    async fn Wait(&self, Session: &str, Job: &str, State: JobState) -> JobView {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let View = self
                    .Host
                    .Job(&ArmillaryServerCore::Caller::LocalOwner, Session, Job)
                    .await
                    .unwrap();
                if View.Summary.State == State {
                    break View;
                }
                assert!(
                    !matches!(
                        View.Summary.State,
                        JobState::Failed
                            | JobState::Cancelled
                            | JobState::Interrupted
                            | JobState::Completed
                    ),
                    "unexpected terminal workflow state: {View:?}"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }
    async fn Called(&self, Name: &str) {
        tokio::time::timeout(Duration::from_secs(15), async {
            while !self.Probe.Calls.lock().await.contains_key(Name) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    async fn Finish(&self) {
        self.Host.Stop().await;
        self.Model.abort();
    }
}
#[tokio::test]
async fn DraftCheckUsesFrozenBindingsWithoutPublishingTheCandidate() {
    let Fixture = Fixture::New(Definition(
        vec![Node("echo", json!(1), json!({}))],
        json!(null),
    ))
    .await;
    let Owner = ArmillaryServerCore::Caller::LocalOwner;
    let Session = Fixture
        .Host
        .CreateSession(
            &Owner,
            serde_json::from_value(json!({
                "Recipe":{"Id":"r","Revision":1},"WorkspaceId":"work"
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    let mut Candidate = Definition(
        vec![Composed("Call", "Subflow", "absent", json!(null), 0)],
        json!(null),
    );
    Candidate["Id"] = json!("Unpublished");
    let mut Request: WorkflowCheckRequest =
        serde_json::from_value(json!({"Definition": Candidate})).unwrap();
    let Ports = Fixture.Host.CheckWorkflow(&Owner, &Request).await.unwrap();
    assert_eq!(Ports.Nodes["Call"].Kind, "Subflow");
    Request.SessionId = Some(Session.Id);
    assert_eq!(
        Fixture
            .Host
            .CheckWorkflow(&Owner, &Request)
            .await
            .unwrap_err()
            .Code,
        "Workflow.NotBound"
    );
    let Reader = ArmillaryServerCore::Caller::Principal {
        KeyId: None,
        Id: "reader".into(),
        Access: serde_json::from_value(json!({
            "Scopes":["Configuration:Read"],
            "Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"All"},"Workspaces":{"Kind":"All"}}
        }))
        .unwrap(),
    };
    assert_eq!(
        Fixture
            .Host
            .CheckWorkflow(&Reader, &Request)
            .await
            .unwrap_err()
            .Code,
        "Auth.ScopeMissing"
    );
    Request.Definition.Nodes[0].Config["Workflow"] = json!("flow");
    Fixture.Host.CheckWorkflow(&Owner, &Request).await.unwrap();
    assert_eq!(Fixture.Host.Configs("Workflows").await.unwrap().len(), 1);
    assert!(Fixture.Probe.Calls.lock().await.is_empty());
    Fixture.Finish().await;
}

#[test]
fn DagMappingRejectsCyclesUnknownRefsAndExpansionAndPreservesMarkerLiterals() {
    let Valid = Definition(
        vec![
            Node("Input", json!(1), json!({})),
            Node("b", json!({"$Step":"Input","Pointer":""}), json!({})),
        ],
        json!({"$Step":"b","Pointer":""}),
    );
    assert!(Graph(&serde_json::from_value(Valid.clone()).unwrap()).is_ok());
    for (Field, Value, Code) in [
        ("DependsOn", json!(["b"]), "Workflow.Cycle"),
        (
            "Input",
            json!({"$Step":"missing","Pointer":""}),
            "Workflow.Reference",
        ),
        ("Input", json!({"$Input":"/~q"}), "Workflow.Pointer"),
    ] {
        let mut Bad = Valid.clone();
        Bad["Nodes"][0][Field] = Value;
        assert_eq!(
            Graph(&serde_json::from_value(Bad).unwrap())
                .err()
                .unwrap()
                .Code,
            Code
        );
    }
    assert_eq!(
        Evaluate(
            &json!({"$Literal":{"$Input":"a"}}),
            &json!({}),
            &BTreeMap::new()
        )
        .unwrap(),
        json!({"$Input":"a"})
    );
    assert_eq!(
        Evaluate(
            &json!({"$Step":"Input","Pointer":"/a~1b"}),
            &json!({}),
            &BTreeMap::from([("Input".into(), json!({"a/b":4}))])
        )
        .unwrap(),
        json!(4)
    );
    assert_eq!(
        Evaluate(
            &json!([{"$Input":""},{"$Input":""}]),
            &json!("x".repeat(40000)),
            &BTreeMap::new()
        )
        .unwrap_err()
        .Code,
        "Workflow.ValueLimit"
    );
}
#[tokio::test]
async fn ParallelCustomNodesJoinAfterCommitConditionsSkipAndVersionsPin() {
    let mut Skipped = Node("unused", json!("no"), json!({}));
    Skipped["When"] = json!({"$Input":"/go"});
    let Fixture = Fixture::New(Definition(
        vec![
            Node("a", json!({"$Input":"/Text"}), json!({"wait":true})),
            Node("b", json!(2), json!({"wait":true})),
            Skipped,
            Node(
                "join",
                json!({"a":{"$Step":"a","Pointer":""},"b":{"$Step":"b","Pointer":""}}),
                json!({}),
            ),
        ],
        json!({"$Step":"join","Pointer":""}),
    ))
    .await;
    let (Session, Job) = Fixture.Launch().await;
    Fixture.Called("a").await;
    Fixture.Called("b").await;
    assert!(!Fixture.Probe.Calls.lock().await.contains_key("join"));
    let Snapshot = Fixture
        .Host
        .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &Session)
        .await
        .unwrap()["ConfigSnapshot"]
        .clone();
    let mut Revised = Fixture.Host.Config("Workflows", "flow", 1).await.unwrap();
    Revised["Revision"] = json!(2);
    Revised["Output"] = json!("new");
    Fixture
        .Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Workflows",
            1,
            Revised,
        )
        .await
        .unwrap();
    Fixture.Probe.Release.add_permits(2);
    let Job = Fixture.Wait(&Session, &Job, JobState::Completed).await;
    assert_eq!(Job.WorkflowSteps.as_ref().unwrap().len(), 4);
    assert!(!Fixture.Probe.Calls.lock().await.contains_key("unused"));
    let Artifact = &Job.Outcome.unwrap().Artifacts[0];
    let Bytes = Fixture
        .Host
        .Artifact(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            &Artifact.Id,
        )
        .await
        .unwrap()
        .1;
    assert_eq!(
        serde_json::from_slice::<Value>(&Bytes).unwrap(),
        json!({"a":"hello 星","b":2})
    );
    assert_eq!(
        Fixture
            .Host
            .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &Session)
            .await
            .unwrap()["ConfigSnapshot"],
        Snapshot
    );
    Fixture.Finish().await;
}
#[tokio::test]
async fn PauseBlocksDispatchAndCloseCancelsOwnedFlow() {
    let Fixture = Fixture::New(Definition(
        vec![
            Node("a", json!(1), json!({"wait":true})),
            Node("b", json!({"$Step":"a","Pointer":""}), json!({"wait":true})),
        ],
        json!({"$Step":"b","Pointer":""}),
    ))
    .await;
    let (SessionId, JobId) = Fixture.Launch().await;
    Fixture.Called("a").await;
    Fixture
        .Host
        .Lifecycle(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SessionId,
            "pause",
        )
        .await
        .unwrap();
    Fixture.Probe.Release.add_permits(1);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(!Fixture.Probe.Calls.lock().await.contains_key("b"));
    Fixture
        .Host
        .Lifecycle(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SessionId,
            "resume",
        )
        .await
        .unwrap();
    Fixture.Called("b").await;
    Fixture
        .Host
        .Lifecycle(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SessionId,
            "close",
        )
        .await
        .unwrap();
    Fixture.Wait(&SessionId, &JobId, JobState::Cancelled).await;
    assert!(
        Fixture
            .Host
            .ResumeWorkflow(&ArmillaryServerCore::Caller::LocalOwner, &SessionId, &JobId)
            .await
            .is_err()
    );
    Fixture.Finish().await;
}
#[tokio::test]
async fn ShutdownResumeReusesCommittedNodesAndRejectsDriftAndDuplicateResume() {
    let mut Fixture = Fixture::New(Definition(
        vec![
            Node("saved", json!(1), json!({})),
            Node(
                "Blocked",
                json!({"$Step":"saved","Pointer":""}),
                json!({"wait":true}),
            ),
        ],
        json!({"$Step":"Blocked","Pointer":""}),
    ))
    .await;
    let (SessionId, JobId) = Fixture.Launch().await;
    Fixture.Called("Blocked").await;
    let Config = Fixture.Host.Config.clone();
    Fixture.Host.Stop().await;
    assert_eq!(
        Fixture
            .Host
            .Job(&ArmillaryServerCore::Caller::LocalOwner, &SessionId, &JobId)
            .await
            .unwrap()
            .Summary
            .State,
        JobState::Interrupted
    );
    drop(Fixture.Host);
    let Changed = Probe::New("v2");
    Fixture.Host = Host::Open(
        Config.clone(),
        ArmillaryServerCore::HostExtensions {
            WorkflowNodes: vec![Changed],
            ..ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors())
        },
    )
    .await
    .unwrap();
    assert_eq!(
        Fixture
            .Host
            .ResumeWorkflow(&ArmillaryServerCore::Caller::LocalOwner, &SessionId, &JobId)
            .await
            .unwrap_err()
            .Code,
        "Workflow.PlanChanged"
    );
    Fixture.Host.Stop().await;
    drop(Fixture.Host);
    Fixture.Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions {
            WorkflowNodes: vec![Fixture.Probe.clone()],
            ..ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors())
        },
    )
    .await
    .unwrap();
    let (First, Second) = tokio::join!(
        Fixture
            .Host
            .ResumeWorkflow(&ArmillaryServerCore::Caller::LocalOwner, &SessionId, &JobId),
        Fixture
            .Host
            .ResumeWorkflow(&ArmillaryServerCore::Caller::LocalOwner, &SessionId, &JobId)
    );
    assert_eq!(usize::from(First.is_ok()) + usize::from(Second.is_ok()), 1);
    Fixture.Probe.Release.add_permits(1);
    let Result = Fixture.Wait(&SessionId, &JobId, JobState::Completed).await;
    let Calls = Fixture.Probe.Calls.lock().await;
    assert_eq!(Calls["saved"], 1);
    assert_eq!(Calls["Blocked"], 2);
    drop(Calls);
    assert_eq!(Result.WorkflowSteps.unwrap().len(), 3);
    Fixture.Finish().await;
}

#[tokio::test]
async fn FailureResumeKeepsCheckpointInputAndAttemptBudgetAndOwner() {
    let mut FailFirstNode = Node(
        "Retry",
        json!({"$Input":"/Text"}),
        json!({"failFirst":true}),
    );
    FailFirstNode["MaxAttempts"] = json!(2);
    let Fixture = Fixture::New(Definition(
        vec![FailFirstNode],
        json!({"$Step":"Retry","Pointer":""}),
    ))
    .await;
    let (SessionId, JobId) = Fixture.Launch().await;
    let Failed = Fixture.Wait(&SessionId, &JobId, JobState::Failed).await;
    assert_eq!(
        Failed.WorkflowSteps.as_ref().unwrap()[0].State,
        WorkflowStepState::Failed
    );
    // A flat plan carries the same composition section that resume reads.
    assert_eq!(
        Failed.Preview.Job.Prepared["Composition"],
        json!({"Version":1,"Definitions":{},"Nodes":{},"StepLimits":{"Retry":2}})
    );
    let Foreign = Fixture
        .Host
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
        .unwrap();
    assert!(
        Fixture
            .Host
            .ResumeWorkflow(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Foreign.Id,
                &JobId
            )
            .await
            .is_err()
    );
    assert!(
        Fixture
            .Host
            .Job(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Foreign.Id,
                &JobId
            )
            .await
            .is_err()
    );
    Fixture
        .Host
        .ResumeWorkflow(&ArmillaryServerCore::Caller::LocalOwner, &SessionId, &JobId)
        .await
        .unwrap();
    let Done = Fixture.Wait(&SessionId, &JobId, JobState::Completed).await;
    let Steps = Done.WorkflowSteps.unwrap();
    assert_eq!(Steps.len(), 2);
    assert_eq!(Steps[0].Input, Steps[1].Input);
    assert!(
        Fixture
            .Host
            .ResumeWorkflow(&ArmillaryServerCore::Caller::LocalOwner, &SessionId, &JobId)
            .await
            .is_err()
    );
    Fixture.Finish().await;
    let mut Node = Node("Once", json!(1), json!({"failFirst":true}));
    Node["MaxAttempts"] = json!(1);
    let Fixture = Fixture::New(Definition(vec![Node], json!({"$Step":"Once","Pointer":""}))).await;
    let (SessionId, JobId) = Fixture.Launch().await;
    Fixture.Wait(&SessionId, &JobId, JobState::Failed).await;
    assert_eq!(
        Fixture
            .Host
            .ResumeWorkflow(&ArmillaryServerCore::Caller::LocalOwner, &SessionId, &JobId)
            .await
            .unwrap_err()
            .Code,
        "Workflow.Attempts"
    );
    assert_eq!(Fixture.Probe.Calls.lock().await["Once"], 1);
    Fixture.Finish().await;
}

#[tokio::test]
async fn AbruptProcessExitRecoversStepIntentAndBackupWithoutReplayingCompletedNodes() {
    const Env: &str = "ARMILLARY_WORKFLOW_CRASH_TEST";
    if let Ok(Path) = std::env::var(Env) {
        let Fixture = Fixture::New(Definition(
            vec![
                Node("saved", json!(7), json!({})),
                Node(
                    "Blocked",
                    json!({"$Step":"saved","Pointer":""}),
                    json!({"wait":true}),
                ),
            ],
            json!({"$Step":"Blocked","Pointer":""}),
        ))
        .await;
        let (Session, Job) = Fixture.Launch().await;
        Fixture.Called("Blocked").await;
        std::fs::write(
            Path,
            ArmillaryServerPorts::StableJson::ToVec(
                &json!({"Config":Fixture.Host.Config,"Session":Session,"Job":Job}),
            )
            .unwrap(),
        )
        .unwrap();
        std::process::exit(73);
    }
    let Root = tempfile::tempdir().unwrap();
    let State = Root.path().join("crash.json");
    let Status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "AbruptProcessExitRecoversStepIntentAndBackupWithoutReplayingCompletedNodes",
            "--nocapture",
        ])
        .env(Env, &State)
        .status()
        .unwrap();
    assert_eq!(Status.code(), Some(73));
    let Data: Value = serde_json::from_slice(&std::fs::read(&State).unwrap()).unwrap();
    let Config: HostConfig = serde_json::from_value(Data["Config"].clone()).unwrap();
    let ChildDir = Config.DataDir.parent().unwrap().to_owned();
    let Session = Data["Session"].as_str().unwrap();
    let JobId = Data["Job"].as_str().unwrap();
    let Probe = Probe::New("v1");
    Probe.Release.add_permits(1);
    let Host = Host::Open(
        Config.clone(),
        ArmillaryServerCore::HostExtensions {
            WorkflowNodes: vec![Probe.clone()],
            ..ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors())
        },
    )
    .await
    .unwrap();
    let Job = Host
        .Job(&ArmillaryServerCore::Caller::LocalOwner, Session, JobId)
        .await
        .unwrap();
    assert_eq!(Job.Summary.State, JobState::Interrupted);
    let Steps = Job.WorkflowSteps.unwrap();
    assert!(
        Steps
            .iter()
            .any(|Step| Step.NodeId == "saved" && Step.State == WorkflowStepState::Completed)
    );
    assert!(
        Steps
            .iter()
            .any(|Step| Step.NodeId == "Blocked" && Step.State == WorkflowStepState::Interrupted)
    );
    Host.ResumeWorkflow(&ArmillaryServerCore::Caller::LocalOwner, Session, JobId)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let Job = Host
                .Job(&ArmillaryServerCore::Caller::LocalOwner, Session, JobId)
                .await
                .unwrap();
            if Job.Summary.State == JobState::Completed {
                break;
            }
            assert!(!matches!(
                Job.Summary.State,
                JobState::Failed | JobState::Cancelled
            ));
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(!Probe.Calls.lock().await.contains_key("saved"));
    assert_eq!(Probe.Calls.lock().await["Blocked"], 1);
    let Completed = Host
        .Job(&ArmillaryServerCore::Caller::LocalOwner, Session, JobId)
        .await
        .unwrap();
    Host.Stop().await;
    drop(Host);
    let Store = ArmillaryStore::Store::Open(&Config.DataDir).await.unwrap();
    let Backup = Root.path().join("backup");
    Store.Backup(&Backup).await.unwrap();
    Store.Close().await;
    let Restored = Root.path().join("restored");
    ArmillaryStore::Store::Restore(&Backup, &Restored)
        .await
        .unwrap();
    let Store = ArmillaryStore::Store::Open(&Restored).await.unwrap();
    assert_eq!(Store.Job(Session, JobId).await.unwrap(), Completed);
    Store.Close().await;
    std::fs::remove_dir_all(ChildDir).unwrap();
}

#[tokio::test]
async fn ExecutorPanicIsAFailedCheckpointAndCancelsParallelWork() {
    let Fixture = Fixture::New(Definition(
        vec![
            Node("Waiting", json!(1), json!({"wait":true})),
            Node("panics", json!(1), json!({"panic":true})),
        ],
        json!(null),
    ))
    .await;
    let (SessionId, JobId) = Fixture.Launch().await;
    let Job = Fixture.Wait(&SessionId, &JobId, JobState::Failed).await;
    assert_eq!(Job.Error.unwrap().Code, "Workflow.ExecutorPanic");
    let Steps = Job.WorkflowSteps.unwrap();
    assert_eq!(Steps.len(), 2);
    assert!(
        Steps
            .iter()
            .all(|Step| Step.State == WorkflowStepState::Failed)
    );
    assert!(
        Fixture
            .Host
            .Job(&ArmillaryServerCore::Caller::LocalOwner, &SessionId, &JobId)
            .await
            .unwrap()
            .Summary
            .State
            == JobState::Failed
    );
    Fixture.Finish().await;
}

fn ChildFlow(Id: &str, Nodes: Vec<Value>, Output: Value) -> Value {
    let mut Value = Definition(Nodes, Output);
    Value["Id"] = json!(Id);
    Value["InputSchema"] = json!({});
    Value
}
fn Composed(Id: &str, Kind: &str, Workflow: &str, Input: Value, MaxItems: u64) -> Value {
    let mut Value = Node(Id, Input, json!({"Workflow":Workflow}));
    Value["Kind"] = json!(Kind);
    if Kind == "Foreach" {
        Value["Config"]["MaxItems"] = json!(MaxItems);
    }
    Value
}
async fn FlowOutput(Fixture: &Fixture, SessionId: &str, Job: &JobView) -> Value {
    let Reference = &Job.Outcome.as_ref().unwrap().Artifacts[0];
    serde_json::from_slice(
        &Fixture
            .Host
            .Artifact(
                &ArmillaryServerCore::Caller::LocalOwner,
                SessionId,
                &Reference.Id,
            )
            .await
            .unwrap()
            .1,
    )
    .unwrap()
}
#[tokio::test]
async fn NestedBatchesKeepPathsOrderAndPinnedChildRevisionsWithOneSlot() {
    let Leaf = ChildFlow(
        "leaf",
        vec![Node("echo", json!({"$Input":""}), json!({"wait":true}))],
        json!({"$Step":"echo","Pointer":""}),
    );
    let Middle = ChildFlow(
        "middle",
        vec![Composed("call", "Subflow", "leaf", json!({"$Input":""}), 0)],
        json!({"$Step":"call","Pointer":""}),
    );
    let Input = json!([null,"星",{"x":2}]);
    let mut Root = Definition(
        vec![Composed("batch", "Foreach", "middle", Input.clone(), 3)],
        json!({"$Step":"batch","Pointer":""}),
    );
    Root["MaxConcurrent"] = json!(1);
    let Fixture = Fixture::WithChildren(Root, vec![Leaf.clone(), Middle]).await;
    let (SessionId, JobId) = Fixture.Launch().await;
    Fixture.Called("batch/0/call/echo").await;
    let Pinned = Fixture
        .Host
        .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &SessionId)
        .await
        .unwrap()["ConfigSnapshot"]
        .clone();
    let mut Revised = Leaf;
    Revised["Revision"] = json!(2);
    Revised["Output"] = json!("changed");
    Fixture
        .Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Workflows",
            1,
            Revised,
        )
        .await
        .unwrap();
    Fixture.Probe.Release.add_permits(3);
    let Result = Fixture.Wait(&SessionId, &JobId, JobState::Completed).await;
    assert_eq!(FlowOutput(&Fixture, &SessionId, &Result).await, Input);
    let Steps = Result.WorkflowSteps.unwrap();
    assert_eq!(Steps.len(), 7);
    assert!(
        Steps
            .iter()
            .any(|Step| Step.NodeId == "echo"
                && Step.StepPath.as_deref() == Some("batch/2/call/echo"))
    );
    assert_eq!(
        Steps.iter().filter(|Step| Step.StepPath.is_none()).count(),
        1
    );
    assert_eq!(
        Fixture.Probe.Peak.load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert_eq!(
        Fixture
            .Host
            .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &SessionId)
            .await
            .unwrap()["ConfigSnapshot"],
        Pinned
    );
    assert_eq!(
        Result.Preview.Job.Prepared["Composition"]["Definitions"]["leaf"]["Revision"],
        1
    );
    assert!(
        Fixture
            .Host
            .WorkflowNodes()
            .Items
            .iter()
            .any(|Manifest| Manifest.Kind == "Foreach"
                && Manifest.ConfigSchema["properties"]["MaxItems"]["maximum"] == 16)
    );
    Fixture.Finish().await;
}
#[tokio::test]
async fn LeafConcurrencyIsSharedAcrossParallelContainers() {
    for Limit in [1, 2] {
        let Child = ChildFlow(
            "leaf",
            vec![
                Node("a", json!(1), json!({"delayMs":40})),
                Node("b", json!(2), json!({"delayMs":40})),
            ],
            json!({"a":{"$Step":"a","Pointer":""},"b":{"$Step":"b","Pointer":""}}),
        );
        let mut Root = Definition(
            vec![
                Composed("left", "Subflow", "leaf", json!(null), 0),
                Composed("right", "Subflow", "leaf", json!(null), 0),
            ],
            json!({"$Step":"right","Pointer":""}),
        );
        Root["MaxConcurrent"] = json!(Limit);
        let Fixture = Fixture::WithChildren(Root, vec![Child]).await;
        let (SessionId, JobId) = Fixture.Launch().await;
        let Result = Fixture.Wait(&SessionId, &JobId, JobState::Completed).await;
        assert_eq!(Result.WorkflowSteps.unwrap().len(), 6);
        assert_eq!(
            Fixture.Probe.Peak.load(std::sync::atomic::Ordering::SeqCst),
            Limit as usize
        );
        Fixture.Finish().await;
    }
}
#[tokio::test]
async fn EmptySkippedAndOversizedCollectionsDoNotDispatchChildren() {
    for (Input, Skip, Error) in [
        (json!([]), false, false),
        (json!([1, 2, 3]), false, true),
        (json!([1]), true, false),
    ] {
        let Child = ChildFlow(
            "leaf",
            vec![Node("echo", json!({"$Input":""}), json!({}))],
            json!({"$Step":"echo","Pointer":""}),
        );
        let mut Batch = Composed("batch", "Foreach", "leaf", Input, 2);
        if Skip {
            Batch["When"] = json!(false);
        }
        let Fixture = Fixture::WithChildren(
            Definition(vec![Batch], json!({"$Step":"batch","Pointer":""})),
            vec![Child],
        )
        .await;
        let (SessionId, JobId) = Fixture.Launch().await;
        let Result = Fixture
            .Wait(
                &SessionId,
                &JobId,
                if Error {
                    JobState::Failed
                } else {
                    JobState::Completed
                },
            )
            .await;
        assert!(Fixture.Probe.Calls.lock().await.is_empty());
        assert_eq!(Result.WorkflowSteps.as_ref().unwrap().len(), 1);
        if Error {
            assert_eq!(Result.Error.unwrap().Code, "Workflow.Items");
        } else {
            assert_eq!(
                FlowOutput(&Fixture, &SessionId, &Result).await,
                if Skip { json!(null) } else { json!([]) }
            );
        }
        Fixture.Finish().await;
    }
}
#[tokio::test]
async fn CompositionRejectsUnknownRecursionExpansionDepthAndLeafPermissionsBeforeInference() {
    let Child = ChildFlow("leaf", vec![Node("echo", json!(1), json!({}))], json!(null));
    let Cases = vec![
        (
            Definition(
                vec![Composed("Call", "Subflow", "absent", json!(null), 0)],
                json!(null),
            ),
            vec![Child.clone()],
            "Workflow.NotBound",
        ),
        (
            Definition(
                vec![Composed("Call", "Subflow", "flow", json!(null), 0)],
                json!(null),
            ),
            vec![Child.clone()],
            "Workflow.Recursion",
        ),
        (
            Definition(
                vec![Composed("batch", "Foreach", "leaf", json!([]), 16)],
                json!(null),
            ),
            vec![ChildFlow(
                "leaf",
                vec![
                    Node("a", json!(1), json!({})),
                    Node("b", json!(2), json!({})),
                ],
                json!(null),
            )],
            "Workflow.ExpansionLimit",
        ),
    ];
    for (Root, Children, Code) in Cases {
        let Fixture = Fixture::WithChildren(Root, Children).await;
        let Error = Fixture
            .Host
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
            .unwrap_err();
        assert_eq!(Error.Code, Code);
        assert!(Fixture.Probe.Calls.lock().await.is_empty());
        Fixture.Finish().await;
    }
    let Children = (0..5)
        .map(|Index| {
            ChildFlow(
                &format!("child{Index}"),
                vec![if Index == 4 {
                    Node("echo", json!(1), json!({}))
                } else {
                    Composed(
                        "Call",
                        "Subflow",
                        &format!("child{}", Index + 1),
                        json!(null),
                        0,
                    )
                }],
                json!(null),
            )
        })
        .collect();
    let Fixture = Fixture::WithChildren(
        Definition(
            vec![Composed("Call", "Subflow", "child0", json!(null), 0)],
            json!(null),
        ),
        Children,
    )
    .await;
    assert_eq!(
        Fixture
            .Host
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
                        Revision: 1
                    }
                    .into(),
                    WorkspaceId: "work".into()
                }
            )
            .await
            .unwrap_err()
            .Code,
        "Workflow.Nesting"
    );
    Fixture.Finish().await;
    let mut Cap = Node("cap", json!({}), json!({"Binding":"Unauthorized"}));
    Cap["Kind"] = json!("Capability");
    let Fixture = Fixture::WithChildren(
        Definition(
            vec![Composed("Call", "Subflow", "leaf", json!(null), 0)],
            json!(null),
        ),
        vec![ChildFlow("leaf", vec![Cap], json!(null))],
    )
    .await;
    assert_eq!(
        Fixture
            .Host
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
                        Revision: 1
                    }
                    .into(),
                    WorkspaceId: "work".into()
                }
            )
            .await
            .unwrap_err()
            .Code,
        "Workflow.Permission"
    );
    Fixture.Finish().await;
}
#[tokio::test]
async fn NestedRecoveryPreservesCommittedItemsAndRejectsChildImplementationDrift() {
    let Child = ChildFlow(
        "leaf",
        vec![Node("echo", json!({"$Input":""}), json!({"waitValue":2}))],
        json!({"$Step":"echo","Pointer":""}),
    );
    let mut Fixture = Fixture::WithChildren(
        Definition(
            vec![Composed("batch", "Foreach", "leaf", json!([1, 2, 3]), 3)],
            json!({"$Step":"batch","Pointer":""}),
        ),
        vec![Child],
    )
    .await;
    let (SessionId, JobId) = Fixture.Launch().await;
    Fixture.Called("batch/1/echo").await;
    let Config = Fixture.Host.Config.clone();
    Fixture.Host.Stop().await;
    assert_eq!(
        Fixture
            .Host
            .Job(&ArmillaryServerCore::Caller::LocalOwner, &SessionId, &JobId)
            .await
            .unwrap()
            .Summary
            .State,
        JobState::Interrupted
    );
    drop(Fixture.Host);
    Fixture.Host = Host::Open(
        Config.clone(),
        ArmillaryServerCore::HostExtensions {
            WorkflowNodes: vec![Probe::New("v2")],
            ..ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors())
        },
    )
    .await
    .unwrap();
    assert_eq!(
        Fixture
            .Host
            .ResumeWorkflow(&ArmillaryServerCore::Caller::LocalOwner, &SessionId, &JobId)
            .await
            .unwrap_err()
            .Code,
        "Workflow.PlanChanged"
    );
    Fixture.Host.Stop().await;
    drop(Fixture.Host);
    Fixture.Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions {
            WorkflowNodes: vec![Fixture.Probe.clone()],
            ..ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors())
        },
    )
    .await
    .unwrap();
    let (First, Second) = tokio::join!(
        Fixture
            .Host
            .ResumeWorkflow(&ArmillaryServerCore::Caller::LocalOwner, &SessionId, &JobId),
        Fixture
            .Host
            .ResumeWorkflow(&ArmillaryServerCore::Caller::LocalOwner, &SessionId, &JobId)
    );
    assert_eq!(usize::from(First.is_ok()) + usize::from(Second.is_ok()), 1);
    Fixture.Probe.Release.add_permits(1);
    let Result = Fixture.Wait(&SessionId, &JobId, JobState::Completed).await;
    assert_eq!(
        FlowOutput(&Fixture, &SessionId, &Result).await,
        json!([1, 2, 3])
    );
    assert_eq!(Result.WorkflowSteps.unwrap().len(), 6);
    let Calls = Fixture.Probe.Calls.lock().await;
    assert_eq!(Calls["batch/0/echo"], 1);
    assert_eq!(Calls["batch/1/echo"], 2);
    assert_eq!(Calls["batch/2/echo"], 1);
    drop(Calls);
    Fixture.Finish().await;
}
#[tokio::test]
async fn NestedPauseCloseAndParentTimeoutSettleDescendantsBeforeJob() {
    for Timeout in [false, true] {
        let Child = ChildFlow(
            "leaf",
            vec![Node("echo", json!({"$Input":""}), json!({"waitValue":1}))],
            json!({"$Step":"echo","Pointer":""}),
        );
        let mut Batch = Composed("batch", "Foreach", "leaf", json!([1, 2]), 2);
        if Timeout {
            Batch["TimeoutSeconds"] = json!(1);
        }
        let Fixture = Fixture::WithChildren(
            Definition(vec![Batch], json!({"$Step":"batch","Pointer":""})),
            vec![Child],
        )
        .await;
        let (SessionId, JobId) = Fixture.Launch().await;
        Fixture.Called("batch/0/echo").await;
        if !Timeout {
            Fixture
                .Host
                .Lifecycle(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    &SessionId,
                    "pause",
                )
                .await
                .unwrap();
            Fixture.Probe.Release.add_permits(1);
            tokio::time::sleep(Duration::from_millis(150)).await;
            assert!(
                !Fixture
                    .Probe
                    .Calls
                    .lock()
                    .await
                    .contains_key("batch/1/echo")
            );
            Fixture
                .Host
                .Lifecycle(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    &SessionId,
                    "close",
                )
                .await
                .unwrap();
        }
        let Result = Fixture
            .Wait(
                &SessionId,
                &JobId,
                if Timeout {
                    JobState::Failed
                } else {
                    JobState::Cancelled
                },
            )
            .await;
        assert!(
            Result
                .WorkflowSteps
                .unwrap()
                .iter()
                .all(|Step| Step.State != WorkflowStepState::Running)
        );
        assert_eq!(
            Fixture
                .Probe
                .Active
                .load(std::sync::atomic::Ordering::SeqCst),
            0
        );
        Fixture.Finish().await;
    }
}

#[tokio::test]
async fn DurableCloseBeforeCancellationNotificationIsStillCancelled() {
    let Child = ChildFlow(
        "leaf",
        vec![Node("echo", json!({"$Input":""}), json!({"waitValue":1}))],
        json!({"$Step":"echo","Pointer":""}),
    );
    let Fixture = Fixture::WithChildren(
        Definition(
            vec![Composed("batch", "Foreach", "leaf", json!([1, 2]), 2)],
            json!({"$Step":"batch","Pointer":""}),
        ),
        vec![Child],
    )
    .await;
    let (SessionId, JobId) = Fixture.Launch().await;
    Fixture.Called("batch/0/echo").await;
    Fixture
        .Host
        .Lifecycle(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SessionId,
            "pause",
        )
        .await
        .unwrap();
    Fixture.Probe.Release.add_permits(1);
    // The same durable close written by lifecycle(), before token delivery.
    Fixture
        .Host
        .Store
        .SetSessionState(&SessionId, SessionState::Closing)
        .await
        .unwrap();
    let Result = Fixture.Wait(&SessionId, &JobId, JobState::Cancelled).await;
    assert!(
        Result
            .WorkflowSteps
            .unwrap()
            .iter()
            .all(|Step| Step.State != WorkflowStepState::Running)
    );
    assert_eq!(
        Fixture
            .Probe
            .Active
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    Fixture.Finish().await;
}

#[tokio::test]
async fn AbruptNestedExitReusesCommittedItemsAfterActualProcessRestart() {
    const Env: &str = "ARMILLARY_NESTED_CRASH_TEST";
    if let Ok(Path) = std::env::var(Env) {
        let Child = ChildFlow(
            "leaf",
            vec![Node("echo", json!({"$Input":""}), json!({"waitValue":2}))],
            json!({"$Step":"echo","Pointer":""}),
        );
        let Fixture = Fixture::WithChildren(
            Definition(
                vec![Composed("batch", "Foreach", "leaf", json!([1, 2, 3]), 3)],
                json!({"$Step":"batch","Pointer":""}),
            ),
            vec![Child],
        )
        .await;
        let (SessionId, JobId) = Fixture.Launch().await;
        Fixture.Called("batch/1/echo").await;
        std::fs::write(
            Path,
            json!({"Config":Fixture.Host.Config,"Session":SessionId,"Job":JobId}).to_string(),
        )
        .unwrap();
        std::process::exit(74);
    }
    let Temp = tempfile::tempdir().unwrap();
    let Path = Temp.path().join("crash.json");
    let Status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "AbruptNestedExitReusesCommittedItemsAfterActualProcessRestart",
            "--nocapture",
        ])
        .env(Env, &Path)
        .status()
        .unwrap();
    assert_eq!(Status.code(), Some(74));
    let Saved: Value = serde_json::from_slice(&std::fs::read(Path).unwrap()).unwrap();
    let Config: HostConfig = serde_json::from_value(Saved["Config"].clone()).unwrap();
    let Dir = Config.DataDir.parent().unwrap().to_owned();
    let (SavedSession, SavedJob) = (
        Saved["Session"].as_str().unwrap(),
        Saved["Job"].as_str().unwrap(),
    );
    let Probe = Probe::New("v1");
    Probe.Release.add_permits(1);
    let Host = Host::Open(
        Config.clone(),
        ArmillaryServerCore::HostExtensions {
            WorkflowNodes: vec![Probe.clone()],
            ..ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors())
        },
    )
    .await
    .unwrap();
    let Job = Host
        .Job(
            &ArmillaryServerCore::Caller::LocalOwner,
            SavedSession,
            SavedJob,
        )
        .await
        .unwrap();
    assert_eq!(Job.Summary.State, JobState::Interrupted);
    assert!(
        Job.WorkflowSteps
            .as_ref()
            .unwrap()
            .iter()
            .any(|Step| Step.StepPath.as_deref() == Some("batch/0/echo")
                && Step.State == WorkflowStepState::Completed)
    );
    Host.ResumeWorkflow(
        &ArmillaryServerCore::Caller::LocalOwner,
        SavedSession,
        SavedJob,
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let Job = Host
                .Job(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    SavedSession,
                    SavedJob,
                )
                .await
                .unwrap();
            if Job.Summary.State == JobState::Completed {
                break;
            }
            assert!(matches!(
                Job.Summary.State,
                JobState::Queued | JobState::Running
            ));
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(!Probe.Calls.lock().await.contains_key("batch/0/echo"));
    assert_eq!(Probe.Calls.lock().await["batch/1/echo"], 1);
    assert_eq!(Probe.Calls.lock().await["batch/2/echo"], 1);
    let Done = Host
        .Job(
            &ArmillaryServerCore::Caller::LocalOwner,
            SavedSession,
            SavedJob,
        )
        .await
        .unwrap();
    Host.Stop().await;
    drop(Host);
    let Store = ArmillaryStore::Store::Open(&Config.DataDir).await.unwrap();
    let Backup = Temp.path().join("backup");
    Store.Backup(&Backup).await.unwrap();
    Store.Close().await;
    let Restored = Temp.path().join("restored");
    ArmillaryStore::Store::Restore(&Backup, &Restored)
        .await
        .unwrap();
    let Store = ArmillaryStore::Store::Open(&Restored).await.unwrap();
    assert_eq!(Store.Job(SavedSession, SavedJob).await.unwrap(), Done);
    Store.Close().await;
    std::fs::remove_dir_all(Dir).unwrap();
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
async fn UnpublishedTrialPinsItsOwnRootAndUsesOrdinaryApproval() {
    let Fixture = Fixture::New(Definition(
        vec![Node("Published", json!(1), json!({}))],
        json!(null),
    ))
    .await;
    let Host = &Fixture.Host;
    let Owner = ArmillaryServerCore::Caller::LocalOwner;
    let Candidate: Value = serde_json::from_str(include_str!(
        "../../../fixtures/workflows/conditionalDelivery.json"
    ))
    .unwrap();
    for Decision in ["Deny", "Approve"] {
        let Session = Host
            .CreateSession(
                &Owner,
                serde_json::from_value(
                    json!({"Recipe":{"Id":"r","Revision":1},"WorkspaceId":"work"}),
                )
                .unwrap(),
            )
            .await
            .unwrap()
            .Id;
        let Original = Host.Store.SessionSnapshot(&Session).await.unwrap();
        let Request: RunRequest = serde_json::from_value(json!({"Input":"trial","Workflow":{"Workflow":"trial","Input":{"Title":"proof","Approved":true},"Candidate":Candidate}})).unwrap();
        let Reader = ArmillaryServerCore::Caller::Principal { KeyId: None, Id:"reader".into(), Access:serde_json::from_value(json!({"Scopes":["Sessions:Read","Sessions:Write"],"Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"All"},"Workspaces":{"Kind":"All"}}})).unwrap() };
        assert_eq!(
            Host.StartRun(&Reader, &Session, "trial", Request.clone())
                .await
                .unwrap_err()
                .Code,
            "Auth.ScopeMissing"
        );
        let Run = Host
            .StartRun(&Owner, &Session, "trial", Request.clone())
            .await
            .unwrap();
        assert_eq!(
            Run.Id,
            Host.StartRun(&Owner, &Session, "trial", Request.clone())
                .await
                .unwrap()
                .Id
        );
        let mut Changed = Request;
        Changed.Workflow.as_mut().unwrap().Input["Title"] = json!("changed");
        assert_eq!(
            Host.StartRun(&Owner, &Session, "trial", Changed)
                .await
                .unwrap_err()
                .Code,
            "Idempotency.Conflict"
        );
        let Frozen = Host.Store.RunSnapshot(&Run.Id).await.unwrap();
        assert_eq!(
            json!(Frozen.WorkflowDefinitions.unwrap()["trial"]),
            Candidate
        );
        assert_eq!(
            Original,
            Host.Store.SessionSnapshot(&Session).await.unwrap()
        );
        let Approval = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let Snapshot = Host.Snapshot(&Owner, &Session).await.unwrap();
                if let Some(A) = Snapshot["Approvals"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|A| A["Status"] == "Pending")
                {
                    break A.clone();
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            Approval["Preview"]["Job"]["Prepared"]["Definition"],
            Candidate
        );
        assert!(
            Host.Jobs(&Owner, &Session, None)
                .await
                .unwrap()
                .Items
                .is_empty()
        );
        Host.DecidePreparedApproval(
            &Owner,
            Approval["Id"].as_str().unwrap(),
            Decision,
            Approval["Preview"]["Digest"].as_str(),
        )
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let State = Host.Run(&Owner, &Run.Id).await.unwrap().State;
                if matches!(
                    State,
                    RunState::Completed | RunState::Failed | RunState::Cancelled
                ) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let Jobs = Host.Jobs(&Owner, &Session, None).await.unwrap().Items;
        if Decision == "Approve" {
            assert_eq!(Jobs.len(), 1);
            let Job = Fixture
                .Wait(&Session, &Jobs[0].Id, JobState::Completed)
                .await;
            assert_eq!(Job.Summary.RunId, Run.Id);
            assert_eq!(FlowOutput(&Fixture, &Session, &Job).await, json!("proof"));
        } else {
            assert!(Jobs.is_empty());
        }
    }
    assert_eq!(Host.Configs("Workflows").await.unwrap().len(), 1);
    Fixture.Finish().await;
}
