#[path = "../../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryProtocol::*;
use ArmillaryServerCore::{Host, HostConfig};
use ArmillaryServerPorts::Gateway::GatewayConfigurationStore;
use ArmillaryServerPorts::{RunJournal, ToolJournal};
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
    let Messages = Body["messages"].as_array().unwrap();
    let Last = Messages.last().unwrap();
    if Last["content"] == "hold" {
        Backend.Gate.acquire().await.unwrap().forget();
    }
    let Tools = Last["content"] == "Tools";
    let Delta = if Tools {
        json!({"tool_calls":[
            {"index":0,"id":"read-a","type":"function","function":{"name":"Read","arguments":"{\"Path\":\"input.txt\"}"}},
            {"index":1,"id":"read-b","type":"function","function":{"name":"Read","arguments":"{\"Path\":\"input.txt\"}"}}
        ]})
    } else {
        json!({"content":"Done"})
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":Delta,"finish_reason":if Tools{"tool_calls"}else{"stop"}}]}),
            json!({"choices":[],"usage":{"completion_tokens":4}})
        ),
    )
}
struct Fixture {
    _Dir: tempfile::TempDir,
    Host: Arc<Host>,
    Backend: Arc<Backend>,
    Task: tokio::task::JoinHandle<()>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.Task.abort();
    }
}
impl Fixture {
    async fn New() -> Self {
        let Dir = tempfile::tempdir().unwrap();
        std::fs::write(Dir.path().join("input.txt"), "source").unwrap();
        let Backend = Arc::new(Backend {
            Requests: Mutex::new(vec![]),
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
            .unwrap();
        });
        let Config:HostConfig=serde_json::from_value(json!({"DataDir":Dir.path().join("data"),"Workspaces":{"work":Dir.path()},"ReadDescription":"Read text"})).unwrap();
        let Host = Host::Open(
            Config,
            ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
        )
        .await
        .unwrap();
        for (Kind, Body) in [
            (
                "Instances",
                json!({"Id":"local","Revision":1,"Driver":"vLLM","Endpoint":Endpoint,"ResourceGroup":"g","MaxConcurrency":4,"Parameters":{"ContextMeter":"Utf8Estimate"}}),
            ),
            (
                "Bindings",
                json!({"Id":"brain","Revision":1,"Instance":{"Id":"local"},"ProviderModel":"Fixture","ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}}),
            ),
            (
                "Recipes",
                json!({"Id":"Agent","Revision":1,"ModelRoute":{"Id":"brain"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["Read"],"RequireApproval":["Read"]},"Budget":{"MaxTurns":4,"MaxOutputTokens":4096,"TimeoutSeconds":20}}),
            ),
        ] {
            if Kind == "Recipes" {
                crate::ModelRoutes::Single(&Host.Store, "brain", 1).await;
            }
            Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, Kind, 0, Body)
                .await
                .unwrap();
        }
        Self {
            _Dir: Dir,
            Host,
            Backend,
            Task,
        }
    }
    async fn Reopen(&mut self) {
        let Config = self.Host.Config.clone();
        self.Host.Stop().await;
        self.Host.Store.Close().await;
        // Release the old Host's data-directory lock before opening its successor.
        let Replacement = Fixture::New().await;
        drop(std::mem::replace(&mut self.Host, Replacement.Host.clone()));
        self.Host = Host::Open(
            Config,
            ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
        )
        .await
        .unwrap();
    }
    async fn Session(&self) -> String {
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
                        Id: "Agent".into(),
                        Revision: 1,
                    }
                    .into(),
                    WorkspaceId: "work".into(),
                },
            )
            .await
            .unwrap()
            .Id
    }
    async fn Enqueue(&self, Session: &str, Key: &str, Priority: InputPriority) -> SessionInput {
        self.Host
            .EnqueueInput(
                &ArmillaryServerCore::Caller::LocalOwner,
                Session,
                Key,
                SessionInputRequest {
                    TimeZone: None,
                    CompactionWindow: None,
                    WhenOnline: None,
                    Skill: None,
                    Input: Key.into(),
                    Priority,
                    Attachments: None,
                },
            )
            .await
            .unwrap()
    }
    async fn Run(&self, Session: &str, Input: &str) -> RunView {
        self.Host
            .StartRun(
                &ArmillaryServerCore::Caller::LocalOwner,
                Session,
                Input,
                RunRequest {
                    TimeZone: None,
                    CompactionWindow: None,
                    Controls: None,
                    Compaction: None,
                    Skill: None,
                    Input: Input.into(),
                    AttemptOf: None,
                    Driven: None,
                    Workflow: None,
                    Attachments: None,
                },
            )
            .await
            .unwrap()
    }
    async fn Completed(&self, Session: &str, Count: usize) -> Value {
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let Value = self
                    .Host
                    .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, Session)
                    .await
                    .unwrap();
                if Value["Runs"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|Run| Run["State"] == "Completed")
                    .count()
                    >= Count
                {
                    return Value;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .unwrap()
    }
    async fn ApprovalIds(&self, Session: &str) -> Vec<String> {
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let Value = self
                    .Host
                    .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, Session)
                    .await
                    .unwrap();
                let Ids: Vec<_> = Value["Approvals"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|Approval| Approval["Status"] == "Pending")
                    .map(|Item| Item["Id"].as_str().unwrap().to_owned())
                    .collect();
                if !Ids.is_empty() {
                    return Ids;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .unwrap()
    }
}

#[tokio::test]
async fn PausedBatchIsFifoDistinctAtomicReplayableAndWithdrawable() {
    let Fixture = Fixture::New().await;
    let Session = Fixture.Session().await;
    Fixture
        .Host
        .Lifecycle(&ArmillaryServerCore::Caller::LocalOwner, &Session, "pause")
        .await
        .unwrap();
    let First = Fixture
        .Enqueue(&Session, "First", InputPriority::Later)
        .await;
    let Second = Fixture
        .Enqueue(&Session, "Second", InputPriority::Now)
        .await;
    let Gone = Fixture
        .Enqueue(&Session, "withdraw", InputPriority::Next)
        .await;
    assert_eq!(
        Fixture
            .Host
            .WithdrawInput(&ArmillaryServerCore::Caller::LocalOwner, &Session, &Gone.Id)
            .await
            .unwrap()
            .State,
        InputState::Withdrawn
    );
    assert_eq!(
        Fixture
            .Host
            .WithdrawInput(&ArmillaryServerCore::Caller::LocalOwner, &Session, &Gone.Id)
            .await
            .unwrap()
            .State,
        InputState::Withdrawn
    );
    assert_eq!(
        Fixture
            .Host
            .Inputs(&ArmillaryServerCore::Caller::LocalOwner, &Session)
            .await
            .unwrap()
            .BlockedReason
            .as_deref(),
        Some("Session.Paused")
    );
    Fixture
        .Host
        .Lifecycle(&ArmillaryServerCore::Caller::LocalOwner, &Session, "resume")
        .await
        .unwrap();
    Fixture.Completed(&Session, 1).await;
    let LaterInput = Fixture
        .Enqueue(&Session, "First", InputPriority::Later)
        .await;
    let NowInput = Fixture
        .Enqueue(&Session, "Second", InputPriority::Now)
        .await;
    assert_eq!(
        First.Actor,
        Some(ArmillaryServerCore::Caller::LocalOwner.Actor())
    );
    assert_eq!(LaterInput.Actor, First.Actor);
    let Run = Fixture
        .Host
        .Run(
            &ArmillaryServerCore::Caller::LocalOwner,
            LaterInput.RunId.as_ref().unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        json!(Run.Actor),
        json!({"Kind":"Host","Task":"sessionInputs"})
    );
    assert_eq!(LaterInput.Id, First.Id);
    assert_eq!(NowInput.Id, Second.Id);
    assert_eq!(LaterInput.RunId, NowInput.RunId);
    assert_ne!(LaterInput.MessageId, NowInput.MessageId);
    let Request = &Fixture.Backend.Requests.lock().await[0];
    assert_eq!(Request["messages"][0]["content"], "First");
    assert_eq!(Request["messages"][1]["content"], "Second");
    assert_eq!(
        Fixture
            .Host
            .WithdrawInput(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session,
                &First.Id
            )
            .await
            .unwrap_err()
            .Code,
        "Input.ConsumedConflict"
    );
    assert_eq!(
        Fixture
            .Host
            .EnqueueInput(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session,
                "First",
                SessionInputRequest {
                    TimeZone: None,
                    CompactionWindow: None,
                    WhenOnline: None,
                    Skill: None,
                    Input: "changed".into(),
                    Priority: InputPriority::Later,
                    Attachments: None,
                }
            )
            .await
            .unwrap_err()
            .Code,
        "Idempotency.Conflict"
    );
    Fixture
        .Host
        .Lifecycle(&ArmillaryServerCore::Caller::LocalOwner, &Session, "close")
        .await
        .unwrap();
    assert_eq!(
        Fixture
            .Enqueue(&Session, "First", InputPriority::Later)
            .await
            .Id,
        First.Id
    );
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn NextFollowsEntireToolBatchWhileLaterGetsNewRun() {
    let Fixture = Fixture::New().await;
    let Session = Fixture.Session().await;
    let Run = Fixture.Run(&Session, "Tools").await;
    let Approvals = Fixture.ApprovalIds(&Session).await;
    let Next = Fixture
        .Enqueue(&Session, "steering", InputPriority::Next)
        .await;
    let Later = Fixture
        .Enqueue(&Session, "follow-up", InputPriority::Later)
        .await;
    assert_eq!(
        Fixture
            .Host
            .Input(&ArmillaryServerCore::Caller::LocalOwner, &Session, &Next.Id)
            .await
            .unwrap()
            .State,
        InputState::Pending
    );
    for Approval in Approvals {
        Fixture
            .Host
            .DecideApproval(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Approval,
                "Approve",
            )
            .await
            .unwrap();
    }
    let Second = Fixture.ApprovalIds(&Session).await;
    assert_eq!(
        Fixture
            .Host
            .Input(&ArmillaryServerCore::Caller::LocalOwner, &Session, &Next.Id)
            .await
            .unwrap()
            .State,
        InputState::Pending
    );
    for ApprovalId in Second {
        Fixture
            .Host
            .DecideApproval(
                &ArmillaryServerCore::Caller::LocalOwner,
                &ApprovalId,
                "Approve",
            )
            .await
            .unwrap();
    }
    Fixture.Completed(&Session, 2).await;
    assert_eq!(
        Fixture
            .Host
            .Input(&ArmillaryServerCore::Caller::LocalOwner, &Session, &Next.Id)
            .await
            .unwrap()
            .RunId
            .as_deref(),
        Some(Run.Id.as_str())
    );
    assert_ne!(
        Fixture
            .Host
            .Input(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session,
                &Later.Id
            )
            .await
            .unwrap()
            .RunId
            .as_deref(),
        Some(Run.Id.as_str())
    );
    let Requests = Fixture.Backend.Requests.lock().await;
    let Messages = Requests[1]["messages"].as_array().unwrap();
    let Pos = Messages
        .iter()
        .position(|Message| Message["content"] == "steering")
        .unwrap();
    assert_eq!(Messages[Pos - 1]["role"], "tool");
    assert_eq!(Messages[Pos - 2]["role"], "tool");
    assert!(
        !Messages
            .iter()
            .any(|Message| Message["content"] == "follow-up")
    );
    assert_eq!(Requests.len(), 3);
    drop(Requests);
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn NowCancelsActiveGenerationBeforeStartingReplacement() {
    let Fixture = Fixture::New().await;
    let Session = Fixture.Session().await;
    let Run = Fixture.Run(&Session, "hold").await;
    tokio::time::timeout(Duration::from_secs(4), async {
        while Fixture.Backend.Requests.lock().await.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let Now = Fixture
        .Enqueue(&Session, "replacement", InputPriority::Now)
        .await;
    Fixture.Completed(&Session, 1).await;
    assert_eq!(
        Fixture
            .Host
            .Run(&ArmillaryServerCore::Caller::LocalOwner, &Run.Id)
            .await
            .unwrap()
            .State,
        RunState::Cancelled
    );
    assert_eq!(
        Fixture
            .Host
            .Input(&ArmillaryServerCore::Caller::LocalOwner, &Session, &Now.Id)
            .await
            .unwrap()
            .State,
        InputState::Consumed
    );
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn QueuedNowWhilePausedCancelsBeforeResumingOriginalToolChain() {
    let Fixture = Fixture::New().await;
    let Session = Fixture.Session().await;
    let Run = Fixture.Run(&Session, "Tools").await;
    Fixture.ApprovalIds(&Session).await;
    Fixture
        .Host
        .Lifecycle(&ArmillaryServerCore::Caller::LocalOwner, &Session, "pause")
        .await
        .unwrap();
    let Item = Fixture
        .Enqueue(&Session, "replacement", InputPriority::Now)
        .await;
    assert_eq!(
        Fixture
            .Host
            .Input(&ArmillaryServerCore::Caller::LocalOwner, &Session, &Item.Id)
            .await
            .unwrap()
            .State,
        InputState::Pending
    );
    Fixture
        .Host
        .Lifecycle(&ArmillaryServerCore::Caller::LocalOwner, &Session, "resume")
        .await
        .unwrap();
    Fixture.Completed(&Session, 1).await;
    assert_eq!(
        Fixture
            .Host
            .Run(&ArmillaryServerCore::Caller::LocalOwner, &Run.Id)
            .await
            .unwrap()
            .State,
        RunState::Cancelled
    );
    assert_eq!(Fixture.Backend.Requests.lock().await.len(), 2);
    assert!(
        Fixture
            .Host
            .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &Session)
            .await
            .unwrap()["Approvals"]
            .as_array()
            .unwrap()
            .iter()
            .all(|Approval| Approval["Status"] != "Pending")
    );
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn RestartHoldsPendingInputsAndCloseWithdraws() {
    let mut Fixture = Fixture::New().await;
    let Session = Fixture.Session().await;
    Fixture
        .Host
        .Lifecycle(&ArmillaryServerCore::Caller::LocalOwner, &Session, "pause")
        .await
        .unwrap();
    let Input = Fixture
        .Enqueue(&Session, "restart", InputPriority::Later)
        .await;
    // Model a crash after active-state commit but before the dispatch tick.
    Fixture.Host.Stop().await;
    Fixture
        .Host
        .Store
        .SetSessionState(&Session, SessionState::Active)
        .await
        .unwrap();
    let Config = Fixture.Host.Config.clone();
    Fixture.Host.Store.Close().await;
    let Replacement = Fixture::New().await;
    let Old = std::mem::replace(&mut Fixture.Host, Replacement.Host.clone());
    drop(Old);
    Fixture.Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    assert_eq!(
        Fixture.Host.Store.Session(&Session).await.unwrap().State,
        SessionState::Paused
    );
    assert_eq!(
        Fixture
            .Host
            .Input(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session,
                &Input.Id
            )
            .await
            .unwrap()
            .State,
        InputState::Pending
    );
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(Fixture.Backend.Requests.lock().await.is_empty());
    Fixture
        .Host
        .Lifecycle(&ArmillaryServerCore::Caller::LocalOwner, &Session, "resume")
        .await
        .unwrap();
    Fixture.Completed(&Session, 1).await;
    Fixture
        .Host
        .Lifecycle(&ArmillaryServerCore::Caller::LocalOwner, &Session, "pause")
        .await
        .unwrap();
    let Closed = Fixture
        .Enqueue(&Session, "Closed", InputPriority::Later)
        .await;
    Fixture
        .Host
        .Lifecycle(&ArmillaryServerCore::Caller::LocalOwner, &Session, "close")
        .await
        .unwrap();
    assert_eq!(
        Fixture
            .Host
            .Input(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session,
                &Closed.Id
            )
            .await
            .unwrap()
            .State,
        InputState::Withdrawn
    );
    Fixture.Host.Stop().await;
    Replacement.Host.Stop().await;
}

#[tokio::test]
async fn UnknownEffectBlocksQueueAndWithdrawRaceCannotCreatePartialBatch() {
    let Fixture = Fixture::New().await;
    let Session = Fixture.Session().await;
    let (Run, _) = Fixture
        .Host
        .Store
        .AcceptRun(
            &Session,
            "Unknown",
            &RunRequest {
                TimeZone: None,
                CompactionWindow: None,
                Controls: None,
                Compaction: None,
                Skill: None,
                Input: "Unknown".into(),
                AttemptOf: None,
                Driven: None,
                Workflow: None,
                Attachments: None,
            },
        )
        .await
        .unwrap();
    let Journal = Fixture.Host.Store.Journal(&Session, &Run.Id);
    Journal
        .BeginCall(
            &ToolCall {
                Id: "Effect".into(),
                Name: "Write".into(),
                Arguments: json!({}),
            },
            &SideEffect::Reconcile,
            &ArmillaryServerPorts::ToolAttributePolicy::Plain("Tool"),
        )
        .await
        .unwrap();
    Journal.Transition(RunState::Cancelled, None).await.unwrap();
    assert_eq!(
        Fixture
            .Host
            .Run(&ArmillaryServerCore::Caller::LocalOwner, &Run.Id)
            .await
            .unwrap()
            .State,
        RunState::ReconcileRequired
    );
    let Item = Fixture
        .Enqueue(&Session, "do not bypass", InputPriority::Now)
        .await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while Fixture
            .Host
            .Inputs(&ArmillaryServerCore::Caller::LocalOwner, &Session)
            .await
            .unwrap()
            .BlockedReason
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("input worker records the unresolved effect");

    assert_eq!(
        Fixture
            .Host
            .Input(&ArmillaryServerCore::Caller::LocalOwner, &Session, &Item.Id)
            .await
            .unwrap()
            .State,
        InputState::Pending
    );
    assert!(Fixture.Backend.Requests.lock().await.is_empty());
    assert_eq!(
        Fixture
            .Host
            .Inputs(&ArmillaryServerCore::Caller::LocalOwner, &Session)
            .await
            .unwrap()
            .BlockedReason
            .as_deref(),
        Some("Run.Active")
    );
    let SecondSession = Fixture.Session().await;
    Fixture
        .Host
        .Lifecycle(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SecondSession,
            "pause",
        )
        .await
        .unwrap();
    let First = Fixture
        .Enqueue(&SecondSession, "a", InputPriority::Later)
        .await;
    let Second = Fixture
        .Enqueue(&SecondSession, "b", InputPriority::Later)
        .await;
    Fixture
        .Host
        .WithdrawInput(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SecondSession,
            &Second.Id,
        )
        .await
        .unwrap();
    Fixture.Host.Stop().await;
    Fixture
        .Host
        .Store
        .SetSessionState(&SecondSession, SessionState::Active)
        .await
        .unwrap();
    let Error = Fixture
        .Host
        .Store
        .AcceptInputBatch(&SecondSession, &[First.clone(), Second])
        .await
        .unwrap_err();
    assert_eq!(Error.Code, "Input.ChangedConflict");
    // Check atomically before the autonomous dispatcher can accept the remaining input.
    let Events = Fixture
        .Host
        .Events(
            &ArmillaryServerCore::Caller::LocalOwner,
            &SecondSession,
            0,
            256,
        )
        .await
        .unwrap();
    assert!(
        !Events
            .iter()
            .any(|Event| Event.Type == "Extension.Input.State"
                && Event.Payload["InputId"] == First.Id
                && Event.Payload["State"] == "Consumed")
    );
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn CapacityValidationAndSessionIdentityDoNotBypassReplay() {
    let Fixture = Fixture::New().await;
    let Session = Fixture.Session().await;
    let Other = Fixture.Session().await;
    Fixture
        .Host
        .Lifecycle(&ArmillaryServerCore::Caller::LocalOwner, &Session, "pause")
        .await
        .unwrap();
    let First = Fixture
        .Enqueue(&Session, "First", InputPriority::Next)
        .await;
    for Index in 1..100 {
        Fixture
            .Enqueue(&Session, &format!("item-{Index}"), InputPriority::Later)
            .await;
    }
    assert_eq!(
        Fixture
            .Enqueue(&Session, "First", InputPriority::Next)
            .await
            .Id,
        First.Id
    );
    assert_eq!(
        Fixture
            .Host
            .EnqueueInput(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session,
                "overflow",
                SessionInputRequest {
                    TimeZone: None,
                    CompactionWindow: None,
                    WhenOnline: None,
                    Skill: None,
                    Input: "overflow".into(),
                    Priority: InputPriority::Next,
                    Attachments: None,
                }
            )
            .await
            .unwrap_err()
            .Code,
        "Input.Capacity"
    );
    assert_eq!(
        Fixture
            .Host
            .WithdrawInput(&ArmillaryServerCore::Caller::LocalOwner, &Other, &First.Id)
            .await
            .unwrap_err()
            .Code,
        "Input.NotFound"
    );
    for Input in ["   ".to_string(), "中".repeat(30000)] {
        assert_eq!(
            Fixture
                .Host
                .EnqueueInput(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    &Other,
                    "Invalid",
                    SessionInputRequest {
                        TimeZone: None,
                        CompactionWindow: None,
                        WhenOnline: None,
                        Skill: None,
                        Input,
                        Priority: InputPriority::Next,
                        Attachments: None,
                    }
                )
                .await
                .unwrap_err()
                .Code,
            "Input.Invalid"
        );
    }
    assert!(
        Fixture
            .Host
            .Inputs(&ArmillaryServerCore::Caller::LocalOwner, &Other)
            .await
            .unwrap()
            .Pending
            .is_empty()
    );
    Fixture
        .Host
        .Lifecycle(&ArmillaryServerCore::Caller::LocalOwner, &Session, "close")
        .await
        .unwrap();
    assert_eq!(
        Fixture
            .Enqueue(&Session, "First", InputPriority::Next)
            .await
            .State,
        InputState::Withdrawn
    );
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn InterruptedRunRequiresExplicitAttemptBeforeQueueContinues() {
    let Fixture = Fixture::New().await;
    let Session = Fixture.Session().await;
    let Request = RunRequest {
        TimeZone: None,
        CompactionWindow: None,
        Controls: None,
        Compaction: None,
        Skill: None,
        Input: "original".into(),
        AttemptOf: None,
        Driven: None,
        Workflow: None,
        Attachments: None,
    };
    let (Run, _) = Fixture
        .Host
        .Store
        .AcceptRun(&Session, "crashed", &Request)
        .await
        .unwrap();
    Fixture
        .Host
        .Store
        .Journal(&Session, &Run.Id)
        .Transition(RunState::Interrupted, None)
        .await
        .unwrap();
    let Input = Fixture
        .Enqueue(&Session, "Held", InputPriority::Later)
        .await;
    // The dispatcher refuses the queue once it has checked the Session.
    let mut Blocked = None;
    for _ in 0..100 {
        Blocked = Fixture
            .Host
            .Inputs(&ArmillaryServerCore::Caller::LocalOwner, &Session)
            .await
            .unwrap()
            .BlockedReason;
        if Blocked.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(Blocked.as_deref(), Some("Run.AttemptRequired"));
    assert_eq!(
        Fixture
            .Host
            .Input(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session,
                &Input.Id
            )
            .await
            .unwrap()
            .State,
        InputState::Pending
    );
    assert!(Fixture.Backend.Requests.lock().await.is_empty());
    Fixture
        .Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            "explicit",
            RunRequest {
                TimeZone: None,
                CompactionWindow: None,
                Controls: None,
                Compaction: None,
                Skill: None,
                Input: "Continue".into(),
                AttemptOf: Some(Run.Id),
                Driven: None,
                Workflow: None,
                Attachments: None,
            },
        )
        .await
        .unwrap();
    Fixture.Completed(&Session, 1).await;
    Fixture
        .Host
        .Lifecycle(&ArmillaryServerCore::Caller::LocalOwner, &Session, "resume")
        .await
        .unwrap();
    Fixture.Completed(&Session, 2).await;
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn AnUnreadableQueueDoesNotKeepOtherSessionsWaiting() {
    let Fixture = Fixture::New().await;
    let Broken = Fixture.Session().await;
    let Healthy = Fixture.Session().await;
    Fixture
        .Host
        .Lifecycle(&ArmillaryServerCore::Caller::LocalOwner, &Broken, "pause")
        .await
        .unwrap();
    Fixture
        .Enqueue(&Broken, "First", InputPriority::Later)
        .await;
    // The earlier Session is scanned first and its queue cannot be read.
    let Database = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(Fixture.Host.Config.DataDir.join("armillarium.sqlite3")),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE SessionInputs SET Request='{' WHERE SessionId=?")
        .bind(&Broken)
        .execute(&Database)
        .await
        .unwrap();
    sqlx::query("UPDATE Sessions SET State='Active' WHERE Id=?")
        .bind(&Broken)
        .execute(&Database)
        .await
        .unwrap();
    Database.close().await;
    Fixture
        .Enqueue(&Healthy, "Second", InputPriority::Later)
        .await;
    Fixture.Completed(&Healthy, 1).await;
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn SessionEventsCompleteASubscriptionAndAnIdleSessionDoesNot() {
    let Fixture = Fixture::New().await;
    let Session = Fixture.Session().await;
    let mut Events = Fixture
        .Host
        .EventsChanged(&ArmillaryServerCore::Caller::LocalOwner, &Session)
        .await
        .unwrap();
    // Nothing is appended: the subscription stays pending.
    assert!(
        tokio::time::timeout(Duration::from_millis(300), Events.Changed())
            .await
            .is_err()
    );
    Fixture
        .Enqueue(&Session, "First", InputPriority::Later)
        .await;
    tokio::time::timeout(Duration::from_secs(2), Events.Changed())
        .await
        .expect("an appended event must complete the subscription");
    Fixture.Completed(&Session, 1).await;
    assert_eq!(
        Fixture
            .Host
            .EventsChanged(&ArmillaryServerCore::Caller::LocalOwner, "missing")
            .await
            .err()
            .unwrap()
            .Code,
        "Session.NotFound"
    );
    Fixture.Host.Stop().await;
}
#[tokio::test]
async fn DispatchersWaitOnSubscriptionsAndWaitersReleaseTheirs() {
    let Fixture = Fixture::New().await;
    // Idle dispatchers hold one subscription per global topic they read: inputs,
    // Jobs, Agent executions, Runs, gateway configuration, memory queries and
    // memory work. No per-Session topic is held while idle.
    tokio::time::timeout(Duration::from_secs(2), async {
        while Fixture.Host.Store.SubscribedTopics() != 7 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the dispatchers must be subscribed");
    let Session = Fixture.Session().await;
    // Nothing else wakes a dispatcher, so a missed change ends this wait.
    Fixture
        .Enqueue(&Session, "First", InputPriority::Later)
        .await;
    Fixture.Completed(&Session, 1).await;
    assert_eq!(Fixture.Host.Store.SubscribedTopics(), 7);
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn NamedRecipeBranchesFollowAtAdmissionAndKeepAcceptedSnapshots() {
    let F = Fixture::New().await;
    let Owner = ArmillaryServerCore::Caller::LocalOwner;
    let Session = F.Session().await;
    let OldRun = F.Run(&Session, "hold").await;
    let OldSnapshot = F.Host.RunSnapshot(&Owner, &OldRun.Id).await.unwrap();
    let mut Root = F.Host.Config("Recipes", "Agent", 1).await.unwrap();
    let Fields = Root.as_object_mut().unwrap();
    Fields.remove("Id");
    Fields.remove("Revision");
    let Permissions = Fields
        .insert(
            "Permissions".into(),
            json!({"AllowedTools":[],"RequireApproval":[]}),
        )
        .unwrap();
    let mut Family = json!({"Id":"Agent","Revision":1,"Root":Root,"Branches":{"Coding":{"Permissions":Permissions}},"LegacyBranches":{"1":"Coding"}});
    F.Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "RecipeFamilies",
            0,
            Family.clone(),
        )
        .await
        .unwrap();
    assert!(
        F.Host
            .Recipe(&Owner, "Agent")
            .await
            .unwrap()
            .Tools
            .is_empty()
    );
    assert_eq!(
        F.Host.Recipe(&Owner, "Agent@Coding").await.unwrap().Tools,
        ["Read"]
    );
    let Root = F.Host.Recipe(&Owner, "Agent@root").await.unwrap();
    assert_eq!(Root, F.Host.Recipe(&Owner, "Agent").await.unwrap());
    assert_eq!(Root.Recipe.Id, "Agent@root");
    let FirstPage = F.Host.Recipes(&Owner, None).await.unwrap();
    assert_eq!(FirstPage.Items[0], Root);
    let Page = F.Host.Recipes(&Owner, Some("Agent@root")).await.unwrap();
    assert_eq!(
        Page.Items,
        [F.Host.Recipe(&Owner, "Agent@Coding").await.unwrap()]
    );
    assert_eq!(Page, F.Host.Recipes(&Owner, Some("Agent")).await.unwrap());
    let mut Reserved = Family.clone();
    Reserved["Revision"] = json!(2);
    Reserved["Branches"]["root"] = json!({});
    assert_eq!(
        F.Host
            .PublishConfig(
                &ArmillaryServerCore::Caller::LocalOwner,
                "RecipeFamilies",
                1,
                Reserved
            )
            .await
            .unwrap_err()
            .Code,
        "Config.Invalid"
    );
    assert_eq!(F.Host.Recipes(&Owner, None).await.unwrap().Items.len(), 2);
    assert_eq!(
        F.Host.RunSnapshot(&Owner, &OldRun.Id).await.unwrap(),
        OldSnapshot
    );
    assert_eq!(F.Run(&Session, "hold").await.Id, OldRun.Id);
    F.Backend.Gate.add_permits(1);
    F.Completed(&Session, 1).await;
    F.Enqueue(&Session, "Next", InputPriority::Next).await;
    let Resumed = F.Completed(&Session, 2).await;
    assert_eq!(Resumed["Session"]["Recipe"]["Id"], "Agent@Coding");
    Family["Revision"] = json!(2);
    Family["Root"]["Budget"]["MaxTurns"] = json!(6);
    F.Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "RecipeFamilies",
            1,
            Family.clone(),
        )
        .await
        .unwrap();
    let Next = F.Run(&Session, "after edit").await;
    let Snapshot = F.Host.RunSnapshot(&Owner, &Next.Id).await.unwrap();
    assert_eq!(Snapshot.Recipe.Budget.MaxTurns, 6);
    assert_eq!(
        Snapshot.Recipe.Permissions.AllowedTools,
        ["Read", "GetCurrentTime"]
    );
    assert_eq!(
        F.Host.RunSnapshot(&Owner, &OldRun.Id).await.unwrap(),
        OldSnapshot
    );
    assert!(
        F.Host
            .PublishConfig(
                &ArmillaryServerCore::Caller::LocalOwner,
                "RecipeFamilies",
                1,
                Family.clone()
            )
            .await
            .is_err()
    );
    Family["Revision"] = json!(3);
    Family["Branches"]["Broken"] = json!({"Budget":null});
    assert!(
        F.Host
            .PublishConfig(
                &ArmillaryServerCore::Caller::LocalOwner,
                "RecipeFamilies",
                2,
                Family
            )
            .await
            .is_err()
    );
    assert_eq!(F.Host.Recipes(&Owner, None).await.unwrap().Items.len(), 2);
    F.Completed(&Session, 3).await;
    F.Host.Stop().await;
}

#[tokio::test]
async fn ExplicitRootUsesTheFamilyGrantAndPreservesLegacyLiteralNames() {
    let F = Fixture::New().await;
    let Owner = ArmillaryServerCore::Caller::LocalOwner;
    let mut Root = F.Host.Config("Recipes", "Agent", 1).await.unwrap();
    Root.as_object_mut().unwrap().remove("Id");
    Root.as_object_mut().unwrap().remove("Revision");
    let Family = json!({"Id":"Agent","Revision":1,"Root":Root,"Branches":{"Coding":{}},"LegacyBranches":{"1":""}});
    F.Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "RecipeFamilies",
            0,
            Family,
        )
        .await
        .unwrap();
    let Reader = ArmillaryServerCore::Caller::Principal {
        KeyId: None, Id: "reader".into(),
        Access: serde_json::from_value(json!({"Scopes":[],"Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"Ids","Ids":["Agent"]},"Workspaces":{"Kind":"All"}}})).unwrap()
    };
    let Catalog = F.Host.Recipes(&Reader, None).await.unwrap();
    assert_eq!(
        Catalog.Items,
        [F.Host.Recipe(&Reader, "Agent@root").await.unwrap()]
    );
    assert_eq!(
        F.Host
            .Recipe(&Reader, "Agent@Coding")
            .await
            .unwrap_err()
            .Code,
        "Recipe.NotFound"
    );
    let mut Literal = Root;
    Literal["Id"] = json!("Agent@root");
    Literal["Revision"] = json!(1);
    assert_eq!(
        F.Host
            .PublishConfig(
                &ArmillaryServerCore::Caller::LocalOwner,
                "Recipes",
                0,
                Literal.clone()
            )
            .await
            .unwrap_err()
            .Code,
        "Config.Invalid"
    );

    // Schema 11 originally permitted a literal recipe with this name.
    let Database = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(F.Host.Config.DataDir.join("armillarium.sqlite3")),
    )
    .await
    .unwrap();
    sqlx::query("INSERT INTO Configs(Kind,Id,Revision,Body) VALUES('Recipes','Agent@root',1,?)")
        .bind(Literal.to_string())
        .execute(&Database)
        .await
        .unwrap();
    assert_eq!(
        F.Host.Recipe(&Owner, "Agent@root").await.unwrap().Recipe.Id,
        "Agent@root"
    );
    assert_eq!(
        F.Host.Recipe(&Reader, "Agent@root").await.unwrap_err().Code,
        "Recipe.NotFound"
    );
    assert_eq!(
        F.Host.Recipes(&Reader, None).await.unwrap().Items[0]
            .Recipe
            .Id,
        "Agent"
    );
    Database.close().await;
    F.Host.Stop().await;
}

#[tokio::test]
async fn RenamingKeepsHistoryAndMovesGrants() {
    let F = Fixture::New().await;
    let Owner = ArmillaryServerCore::Caller::LocalOwner;
    let mut Root = F.Host.Config("Recipes", "Agent", 1).await.unwrap();
    Root.as_object_mut().unwrap().remove("Id");
    Root.as_object_mut().unwrap().remove("Revision");
    let Family = json!({"Id":"Agent","Revision":1,"Root":Root,"Branches":{"Coding":{"Budget":{"MaxTurns":3}},"Other":{}},"LegacyBranches":{"1":"Coding"}});
    F.Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "RecipeFamilies",
            0,
            Family,
        )
        .await
        .unwrap();
    let Access = json!({"Scopes":["Sessions:Read"],"Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"Ids","Ids":["Agent@Coding","Agent@Other"]},"Workspaces":{"Kind":"All"}}});
    F.Host
        .CreatePrincipal(
            &Owner,
            serde_json::from_value(json!({"Id":"reader","Name":"reader","Access":Access})).unwrap(),
        )
        .await
        .unwrap();
    let Rename = |Family: &str, Branch: Option<&str>, Name: &str, Expected: u64| {
        serde_json::from_value::<ArmillaryProtocol::RecipeRename>(json!({
            "Family": Family, "Branch": Branch, "Name": Name, "ExpectedRevision": Expected
        }))
        .unwrap()
    };
    assert_eq!(
        F.Host
            .RenameRecipe(Rename("Agent", Some("Coding"), "Other", 1))
            .await
            .unwrap_err()
            .Code,
        "Config.NameConflict"
    );
    assert_eq!(
        F.Host
            .RenameRecipe(Rename("Agent", Some("Coding"), "Code", 2))
            .await
            .unwrap_err()
            .Code,
        "Config.RevisionConflict"
    );
    let Renamed = F
        .Host
        .RenameRecipe(Rename("Agent", Some("Coding"), "Code", 1))
        .await
        .unwrap();
    assert_eq!(Renamed["Revision"], 2);
    assert_eq!(Renamed["Branches"]["Code"]["Budget"]["MaxTurns"], 3);
    assert!(Renamed["Branches"].get("Coding").is_none());
    assert_eq!(Renamed["LegacyBranches"]["1"], "Code");
    let Code = F.Host.Recipe(&Owner, "Agent@Code").await.unwrap();
    assert_eq!(Code.Recipe.Revision, 1);
    assert_eq!(
        F.Host.Config("Recipes", "Agent@Code", 1).await.unwrap()["Budget"]["MaxTurns"],
        3
    );
    assert!(F.Host.Recipe(&Owner, "Agent@Coding").await.is_err());
    assert_eq!(
        F.Host
            .Principal("reader")
            .await
            .unwrap()
            .Access
            .Grants
            .Recipes,
        serde_json::from_value(json!({"Kind":"Ids","Ids":["Agent@Code","Agent@Other"]})).unwrap()
    );

    let Renamed = F
        .Host
        .RenameRecipe(Rename("Agent", None, "bot", 2))
        .await
        .unwrap();
    assert_eq!(Renamed["Id"], "bot");
    assert_eq!(
        F.Host.Config("RecipeFamilies", "bot", 1).await.unwrap()["Id"],
        "bot"
    );
    assert!(F.Host.Config("RecipeFamilies", "Agent", 1).await.is_err());
    assert_eq!(
        F.Host.Config("Recipes", "bot", 1).await.unwrap()["Id"],
        "bot"
    );
    assert_eq!(
        F.Host.Recipe(&Owner, "bot@Code").await.unwrap().Recipe.Id,
        "bot@Code"
    );
    assert!(F.Host.Recipe(&Owner, "Agent@Other").await.is_err());
    assert_eq!(
        F.Host
            .Principal("reader")
            .await
            .unwrap()
            .Access
            .Grants
            .Recipes,
        serde_json::from_value(json!({"Kind":"Ids","Ids":["bot@Code","bot@Other"]})).unwrap()
    );
    let mut Next = Renamed.clone();
    Next["Revision"] = json!(3);
    Next["Branches"]["Code"]["Budget"]["MaxTurns"] = json!(4);
    F.Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "RecipeFamilies",
            2,
            Next,
        )
        .await
        .unwrap();
    assert_eq!(
        F.Host
            .Recipe(&Owner, "bot@Code")
            .await
            .unwrap()
            .Recipe
            .Revision,
        2
    );
    F.Host.Stop().await;
}

async fn FamilyOf(F: &Fixture, Id: &str, Branches: Value, Expected: u64) -> Value {
    let mut Root = F.Host.Config("Recipes", "Agent", 1).await.unwrap();
    Root.as_object_mut().unwrap().remove("Id");
    Root.as_object_mut().unwrap().remove("Revision");
    F.Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "RecipeFamilies",
            Expected,
            json!({"Id":Id,"Revision":Expected + 1,"Root":Root,"Branches":Branches}),
        )
        .await
        .unwrap()
}

async fn SessionOn(F: &Fixture, Recipe: &str) -> Result<SessionView, ArmillaryServerPorts::Fault> {
    F.Host
        .CreateSession(
            &ArmillaryServerCore::Caller::LocalOwner,
            serde_json::from_value(json!({"Recipe":{"Id":Recipe},"WorkspaceId":"work"})).unwrap(),
        )
        .await
}

fn Listed(Configs: &[Value], Id: &str) -> bool {
    Configs.iter().any(|Config| Config["Id"] == Id)
}

#[tokio::test]
async fn DeletingAFamilyRemovesItsMembersAndKeepsPinnedSessions() {
    let F = Fixture::New().await;
    let Owner = ArmillaryServerCore::Caller::LocalOwner;
    FamilyOf(&F, "team", json!({"Coding":{"Budget":{"MaxTurns":3}}}), 0).await;
    let Access = json!({"Scopes":["Sessions:Read"],"Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"Ids","Ids":["team@Coding","Agent"]},"Workspaces":{"Kind":"All"}}});
    F.Host
        .CreatePrincipal(
            &Owner,
            serde_json::from_value(json!({"Id":"reader","Name":"reader","Access":Access})).unwrap(),
        )
        .await
        .unwrap();
    let Session = SessionOn(&F, "team@Coding").await.unwrap().Id;
    assert_eq!(
        F.Host
            .DeleteConfig(&Owner, "RecipeFamilies", "team", 2)
            .await
            .unwrap_err()
            .Code,
        "Config.RevisionConflict"
    );
    assert_eq!(
        F.Host
            .DeleteConfig(&Owner, "Recipes", "team@Coding", 1)
            .await
            .unwrap_err()
            .Code,
        "Config.Invalid"
    );
    let Deletion = F
        .Host
        .DeleteConfig(&Owner, "RecipeFamilies", "team", 1)
        .await
        .unwrap();
    let Removed: Vec<_> = Deletion
        .Deleted
        .iter()
        .map(|Item| (Item.Kind.as_str(), Item.Id.as_str(), Item.Revision))
        .collect();
    assert_eq!(
        Removed,
        [
            ("RecipeFamilies", "team", 1),
            ("Recipes", "team", 1),
            ("Recipes", "team@Coding", 1)
        ]
    );
    let Recipes = F.Host.Configs("Recipes").await.unwrap();
    assert!(!Listed(&Recipes, "team") && !Listed(&Recipes, "team@Coding"));
    assert!(Listed(&Recipes, "Agent"));
    assert!(!Listed(
        &F.Host.Configs("RecipeFamilies").await.unwrap(),
        "team"
    ));
    assert!(F.Host.Recipe(&Owner, "team@Coding").await.is_err());
    assert_eq!(
        SessionOn(&F, "team@Coding").await.unwrap_err().Code,
        "Recipe.NotFound"
    );
    assert_eq!(
        F.Host
            .Principal("reader")
            .await
            .unwrap()
            .Access
            .Grants
            .Recipes,
        serde_json::from_value(json!({"Kind":"Ids","Ids":["Agent"]})).unwrap()
    );
    // The exact revision stays readable, and the Session keeps running on it.
    assert_eq!(
        F.Host.Config("Recipes", "team@Coding", 1).await.unwrap()["Budget"]["MaxTurns"],
        3
    );
    F.Enqueue(&Session, "after", InputPriority::Later).await;
    assert_eq!(
        F.Host
            .DeleteConfig(&Owner, "RecipeFamilies", "team", 1)
            .await
            .unwrap_err()
            .Code,
        "Config.Missing"
    );
    // Publishing the name again continues its revisions.
    FamilyOf(&F, "team", json!({"Coding":{"Budget":{"MaxTurns":3}}}), 1).await;
    let Recipes = F.Host.Configs("Recipes").await.unwrap();
    assert!(Listed(&Recipes, "team@Coding"));
    assert_eq!(
        F.Host
            .Recipe(&Owner, "team@Coding")
            .await
            .unwrap()
            .Recipe
            .Revision,
        2
    );
    F.Host.Stop().await;
}

#[tokio::test]
async fn ABranchDroppedFromItsFamilyIsDeleted() {
    let F = Fixture::New().await;
    let Owner = ArmillaryServerCore::Caller::LocalOwner;
    FamilyOf(&F, "crew", json!({"A":{},"B":{"Budget":{"MaxTurns":2}}}), 0).await;
    let Session = SessionOn(&F, "crew@B").await.unwrap().Id;
    FamilyOf(&F, "crew", json!({"A":{}}), 1).await;
    assert!(!Listed(&F.Host.Configs("Recipes").await.unwrap(), "crew@B"));
    assert!(F.Host.Recipe(&Owner, "crew@B").await.is_err());
    F.Enqueue(&Session, "after", InputPriority::Later).await;
    FamilyOf(&F, "crew", json!({"A":{},"B":{"Budget":{"MaxTurns":2}}}), 2).await;
    assert_eq!(
        F.Host
            .Recipe(&Owner, "crew@B")
            .await
            .unwrap()
            .Recipe
            .Revision,
        2
    );
    F.Host.Stop().await;
}

#[tokio::test]
async fn BindingsAndInstancesAreDeletedOnlyWhenNothingNamesThem() {
    let F = Fixture::New().await;
    let Owner = ArmillaryServerCore::Caller::LocalOwner;
    let Refused = F
        .Host
        .DeleteConfig(&Owner, "Bindings", "brain", 1)
        .await
        .unwrap_err();
    assert_eq!(Refused.Code, "Config.InUse");
    assert_eq!(
        Refused.Params["References"],
        json!([{"Kind":"Routes","Id":"brain"}])
    );
    let mut Spare = F.Host.Config("Bindings", "brain", 1).await.unwrap();
    Spare["Id"] = json!("spare");
    F.Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Bindings",
            0,
            Spare.clone(),
        )
        .await
        .unwrap();
    F.Host
        .DeleteConfig(&Owner, "Bindings", "spare", 1)
        .await
        .unwrap();
    assert!(!Listed(&F.Host.Configs("Bindings").await.unwrap(), "spare"));
    assert!(F.Host.Config("Bindings", "spare", 1).await.is_ok());
    let Refused = F
        .Host
        .DeleteConfig(&Owner, "Instances", "local", 1)
        .await
        .unwrap_err();
    assert_eq!(
        Refused.Params["References"],
        json!([{"Kind":"Bindings","Id":"brain"}])
    );
    // An instance takes its gateway policy with it; the name can be published again.
    let mut Idle = F.Host.Config("Instances", "local", 1).await.unwrap();
    Idle["Id"] = json!("Idle");
    F.Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Instances",
            0,
            Idle.clone(),
        )
        .await
        .unwrap();
    F.Host
        .GatewayOperation(&ArmillaryServerCore::Caller::LocalOwner,
            "Configurations/Publish",
            json!({"OperationId":"idle-policy","ExpectedRevision":0,"Configuration":{"Kind":"InstancePolicies","Value":{
                "Id":"Idle","Revision":1,"Instance":{"Id":"Idle"},"Enabled":true}}}),
        )
        .await
        .unwrap();
    let Deletion = F
        .Host
        .DeleteConfig(&Owner, "Instances", "Idle", 1)
        .await
        .unwrap();
    let Removed: Vec<_> = Deletion
        .Deleted
        .iter()
        .map(|Item| (Item.Kind.as_str(), Item.Id.as_str()))
        .collect();
    assert_eq!(
        Removed,
        [("Instances", "Idle"), ("InstancePolicies", "Idle")]
    );
    assert!(!Listed(&F.Host.Configs("Instances").await.unwrap(), "Idle"));
    assert!(
        F.Host
            .Store
            .GatewayInstancePolicy("Idle")
            .await
            .unwrap()
            .is_none()
    );
    Idle["Revision"] = json!(2);
    F.Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Instances",
            1,
            Idle,
        )
        .await
        .unwrap();
    F.Host
        .GatewayOperation(&ArmillaryServerCore::Caller::LocalOwner,
            "Configurations/Publish",
            json!({"OperationId":"idle-policy-again","ExpectedRevision":1,"Configuration":{"Kind":"InstancePolicies","Value":{
                "Id":"Idle","Revision":2,"Instance":{"Id":"Idle"},"Enabled":true}}}),
        )
        .await
        .unwrap();
    Spare["Revision"] = json!(2);
    F.Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Bindings",
            1,
            Spare,
        )
        .await
        .unwrap();
    assert!(Listed(&F.Host.Configs("Bindings").await.unwrap(), "spare"));
    assert_eq!(
        F.Host
            .DeleteConfig(&Owner, "Workflows", "spare", 1)
            .await
            .unwrap_err()
            .Code,
        "Config.Kind"
    );
    F.Host.Stop().await;
}

#[tokio::test]
async fn ARouteIsDeletedAndPublishedAgain() {
    let F = Fixture::New().await;
    let Owner = ArmillaryServerCore::Caller::LocalOwner;
    let Publish = |Operation: &str, Expected: u64, Kind: &str, Value: Value| json!({"OperationId":Operation,"ExpectedRevision":Expected,"Configuration":{"Kind":Kind,"Value":Value}});
    F.Host
        .GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Configurations/Publish",
            Publish(
                "policy",
                0,
                "Policies",
                json!({"Id":"local","Revision":1,"Retry":{"MaxAttempts":1,"AllowFallback":false},"MaxQueueMs":30000,"MaxQueued":32}),
            ),
        )
        .await
        .unwrap();
    let Route = |Revision: u64| {
        json!({"Id":"Brain","Revision":Revision,"Enabled":true,"Aliases":[],"Strategy":"Priority",
            "Policy":{"Id":"local"},
            "Requirements":{"Capabilities":["Chat"],"Profiles":["Agent"],"ContinuationFormats":[]},
            "Candidates":[{"Id":"brain","Target":{"Kind":"Model","Reference":{"Id":"brain"}},"Priority":0,"Weight":1}]})
    };
    F.Host
        .GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Configurations/Publish",
            Publish("route", 0, "Routes", Route(1)),
        )
        .await
        .unwrap();
    let Refused = F
        .Host
        .DeleteConfig(&Owner, "Bindings", "brain", 1)
        .await
        .unwrap_err();
    assert_eq!(
        Refused.Params["References"],
        json!([{"Kind":"Routes","Id":"Brain"},{"Kind":"Routes","Id":"brain"}])
    );
    let Deletion = F
        .Host
        .DeleteConfig(&Owner, "Routes", "Brain", 1)
        .await
        .unwrap();
    assert_eq!(Deletion.Deleted.len(), 1);
    let Listed = F
        .Host
        .GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Configurations/List",
            json!({"Kind":"Routes","Limit":10}),
        )
        .await
        .unwrap();
    assert_eq!(Listed["Items"].as_array().unwrap().len(), 1);
    assert_eq!(Listed["Items"][0]["Value"]["Id"], "brain");
    assert_eq!(
        F.Host
            .DeleteConfig(&Owner, "Routes", "Brain", 1)
            .await
            .unwrap_err()
            .Code,
        "Config.Missing"
    );
    F.Host
        .GatewayOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Configurations/Publish",
            Publish("route-again", 1, "Routes", Route(2)),
        )
        .await
        .unwrap();
    F.Host.Stop().await;
}

#[tokio::test]
async fn RestartingDuringSecondApprovalKeepsOriginalRunAndBothDecisions() {
    let mut Fixture = Fixture::New().await;
    let Owner = ArmillaryServerCore::Caller::LocalOwner;
    let Session = Fixture.Session().await;
    let Run = Fixture.Run(&Session, "Tools").await;
    let First = Fixture.ApprovalIds(&Session).await.remove(0);
    Fixture
        .Host
        .DecideApproval(&Owner, &First, "Approve")
        .await
        .unwrap();
    let Second = Fixture.ApprovalIds(&Session).await.remove(0);
    Fixture.Reopen().await;
    assert_eq!(Fixture.ApprovalIds(&Session).await, vec![Second.clone()]);
    Fixture
        .Host
        .DecideApproval(&Owner, &Second, "Approve")
        .await
        .unwrap();
    let Result = Fixture.Completed(&Session, 1).await;
    assert_eq!(Result["Runs"].as_array().unwrap().len(), 1);
    assert_eq!(Result["Runs"][0]["Id"], Run.Id);
    assert_eq!(Result["Approvals"].as_array().unwrap().len(), 2);
    for Id in ["read-a", "read-b"] {
        let Receipt = Fixture.Host.RunEffect(&Owner, &Run.Id, Id).await.unwrap();
        assert_eq!(Receipt.Attempts.len(), 1);
        assert_eq!(Receipt.Attempts[0].State, EffectAttemptState::Settled);
    }
    assert_eq!(Fixture.Backend.Requests.lock().await.len(), 2);
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn ParkedApprovalExpiresAcrossRestartEvenWhenSessionIsPaused() {
    let mut Fixture = Fixture::New().await;
    let Owner = ArmillaryServerCore::Caller::LocalOwner;
    let Session = Fixture.Session().await;
    let Run = Fixture.Run(&Session, "Tools").await;
    let Approval = Fixture.ApprovalIds(&Session).await.remove(0);
    Fixture.Host.Stop().await;
    Fixture
        .Host
        .Store
        .SetSessionState(&Session, SessionState::Paused)
        .await
        .unwrap();
    let Db = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(Fixture.Host.Config.DataDir.join("armillarium.sqlite3")),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE AgentBudgetAccounts SET DeadlineAt='2000-01-01T00:00:00Z' WHERE Id=(SELECT AccountId FROM RunBudgetLinks WHERE RunId=?)")
        .bind(&Run.Id).execute(&Db).await.unwrap();
    Db.close().await;
    Fixture.Reopen().await;
    tokio::time::timeout(Duration::from_secs(6), async {
        while Fixture.Host.Store.Run(&Run.Id).await.unwrap().State != RunState::Failed {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        Fixture
            .Host
            .DecideApproval(&Owner, &Approval, "Approve")
            .await
            .unwrap_err()
            .Code,
        "Approval.Expired"
    );
    assert_eq!(Fixture.Backend.Requests.lock().await.len(), 1);
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn ConcurrentSubmissionsThroughBothEntryPointsShareOneQueue() {
    let Fixture = Fixture::New().await;
    let Session = Fixture.Session().await;
    let Owner = ArmillaryServerCore::Caller::LocalOwner;
    let Host = &Fixture.Host;
    Host.Lifecycle(&Owner, &Session, "pause").await.unwrap();
    let Request = SessionInputRequest {
        TimeZone: None,
        CompactionWindow: None,
        WhenOnline: None,
        Skill: None,
        Input: "once".into(),
        Priority: InputPriority::Later,
        Attachments: None,
    };
    let (First, Second) = tokio::join!(
        Host.EnqueueInput(&Owner, &Session, "same", Request.clone()),
        Host.Sessions
            .EnqueueInput(&Owner, &Session, "same", Request)
    );
    let Id = First.unwrap().Id;
    assert_eq!(Second.unwrap().Id, Id);
    let Queue = Host.Sessions.Inputs(&Owner, &Session).await.unwrap();
    assert_eq!(Queue.Pending.len(), 1);
    assert_eq!(Queue.Pending[0].Id, Id);
    Host.Sessions
        .WithdrawInput(&Owner, &Session, &Id)
        .await
        .unwrap();
    assert_eq!(
        Host.Input(&Owner, &Session, &Id).await.unwrap().State,
        InputState::Withdrawn
    );
    Host.Stop().await;
}

#[path = "Inputs/Voice.rs"]
mod Voice;
