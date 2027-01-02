#[path = "../../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryProtocol::*;
use ArmillaryServerCore::{Host, HostConfig};
use axum::{Json, Router, extract::State, http::header, routing::post};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::sync::Mutex;
struct Backend {
    Requests: Mutex<Vec<Value>>,
}
async fn Chat(
    State(Backend): State<Arc<Backend>>,
    Json(Body): Json<Value>,
) -> impl axum::response::IntoResponse {
    Backend.Requests.lock().await.push(Body.clone());
    let Last = Body["messages"].as_array().unwrap().last().unwrap();
    let Content = Last["content"].as_str().unwrap_or_default();
    let Call = if Last["role"] == "user" && Content == "schedule" {
        Some((
            "Create",
            "CronCreate",
            json!({"Cron":"* * * * *","Prompt":"reminder","Timezone":"UTC","Durable":true}),
        ))
    } else if Last["role"] == "tool" && Last["tool_call_id"] == "Create" {
        Some(("List", "CronList", json!({})))
    } else if Last["role"] == "user" && Content.starts_with("delete ") {
        Some(("delete", "CronDelete", json!({"Id":&Content[7..]})))
    } else {
        None
    };
    let Delta = if let Some((Id, Name, Args)) = &Call {
        json!({"tool_calls":[{"index":0,"id":Id,"type":"function","function":{"name":Name,"arguments":Args.to_string()}}]})
    } else {
        json!({"content":"Done"})
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":Delta,"finish_reason":if Call.is_some(){"tool_calls"}else{"stop"}}]}),
            json!({"choices":[],"usage":{"completion_tokens":4}})
        ),
    )
}
struct Fixture {
    _Dir: tempfile::TempDir,
    Host: Arc<Host>,
    Backend: Arc<Backend>,
    Server: tokio::task::JoinHandle<()>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.Server.abort();
    }
}
impl Fixture {
    async fn New() -> Self {
        let Dir = tempfile::tempdir().unwrap();
        let SharedBackend = Arc::new(Backend {
            Requests: Mutex::new(vec![]),
        });
        let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let Endpoint = format!("http://{}", Listener.local_addr().unwrap());
        let Backend = SharedBackend.clone();
        let Server = tokio::spawn(async move {
            axum::serve(
                Listener,
                Router::new()
                    .route("/v1/chat/completions", post(Chat))
                    .with_state(SharedBackend),
            )
            .await
            .unwrap()
        });
        let Config:HostConfig=serde_json::from_value(json!({"DataDir":Dir.path().join("data"),"Workspaces":{"work":Dir.path()},"ReadDescription":"Read text","SessionCron":{"Descriptions":{"CronCreate":"configured create description","CronList":"configured list description","CronDelete":"configured delete description"}}})).unwrap();
        let Host = Host::Open(
            Config,
            ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
        )
        .await
        .unwrap();
        for (Kind, Body) in [
            (
                "Instances",
                json!({"Id":"local","Revision":1,"Driver":"vLLM","Endpoint":Endpoint,"ResourceGroup":"g","MaxConcurrency":2,"Parameters":{"ContextMeter":"Utf8Estimate"}}),
            ),
            (
                "Bindings",
                json!({"Id":"brain","Revision":1,"Instance":{"Id":"local"},"ProviderModel":"Fixture","ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}}),
            ),
            (
                "Recipes",
                json!({"Id":"Agent","Revision":1,"ModelRoute":{"Id":"brain"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["CronCreate","CronList","CronDelete"],"RequireApproval":["CronCreate"]},"Budget":{"MaxTurns":5,"MaxOutputTokens":4096,"TimeoutSeconds":20}}),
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
            Server,
        }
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
    async fn Run(&self, Session: &str, Text: &str) -> RunView {
        self.Host
            .StartRun(
                &ArmillaryServerCore::Caller::LocalOwner,
                Session,
                Text,
                RunRequest {
                    TimeZone: None,
                    CompactionWindow: None,
                    Controls: None,
                    Compaction: None,
                    Skill: None,
                    Input: Text.into(),
                    Workflow: None,
                    AttemptOf: None,
                    Driven: None,
                    Attachments: None,
                },
            )
            .await
            .unwrap()
    }
    async fn Wait(&self, Session: &str, Condition: impl Fn(&Value) -> bool) -> Value {
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let Value = self
                    .Host
                    .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, Session)
                    .await
                    .unwrap();
                if Condition(&Value) {
                    break Value;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }
    async fn Approve(&self, Session: &str) {
        let Value = self
            .Wait(Session, |Value| {
                Value["Approvals"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|Approval| Approval["Status"] == "Pending")
            })
            .await;
        let Approval = Value["Approvals"]
            .as_array()
            .unwrap()
            .iter()
            .find(|Approval| Approval["Status"] == "Pending")
            .unwrap();
        assert!(
            self.Host
                .Crons(&ArmillaryServerCore::Caller::LocalOwner, Session)
                .await
                .unwrap()
                .Items
                .is_empty()
        );
        self.Host
            .DecideApproval(
                &ArmillaryServerCore::Caller::LocalOwner,
                Approval["Id"].as_str().unwrap(),
                "Approve",
            )
            .await
            .unwrap();
    }
    async fn Completed(&self, Session: &str, Count: usize) -> Value {
        self.Wait(Session, |Value| {
            Value["Runs"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|Run| Run["State"] == "Completed")
                .count()
                >= Count
        })
        .await
    }
}
#[tokio::test]
async fn ModelToolsRequireApprovalThenDeliverSameSessionAndDelete() {
    let Fixture = Fixture::New().await;
    let Session = Fixture.Session().await;
    let Run = Fixture.Run(&Session, "schedule").await;
    Fixture.Approve(&Session).await;
    let Snapshot = Fixture.Completed(&Session, 1).await;
    let Tools: Vec<_> = Snapshot["Messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|Message| Message["Blocks"].as_array().unwrap())
        .filter_map(|Block| Block.get("ToolResult"))
        .collect();
    assert_eq!(Tools.len(), 2);
    assert!(Tools.iter().all(|Tool| Tool["IsError"] == false));
    let Task = Fixture
        .Host
        .Crons(&ArmillaryServerCore::Caller::LocalOwner, &Session)
        .await
        .unwrap()
        .Items
        .remove(0);
    assert_eq!(Tools[0]["Content"]["Id"], Task.Id);
    {
        let Requests = Fixture.Backend.Requests.lock().await;
        let Create = Requests[0]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|Tool| &Tool["function"])
            .find(|Tool| Tool["name"] == "CronCreate")
            .expect("CronCreate must be offered");
        assert_eq!(Create["description"], "configured create description");
    }
    Fixture
        .Host
        .Store
        .TickCrons(Task.NextDueUnixMs.unwrap())
        .await
        .unwrap();
    let Value = Fixture.Completed(&Session, 2).await;
    assert_eq!(Value["Session"]["Id"], Session);
    assert_eq!(
        Value["Messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|Message| Message["Source"]["TaskId"] == Task.Id)
            .count(),
        1
    );
    let Receipts = Fixture
        .Host
        .Inputs(&ArmillaryServerCore::Caller::LocalOwner, &Session)
        .await
        .unwrap()
        .Recent;
    assert_eq!(Receipts.len(), 1);
    assert_ne!(Receipts[0].RunId.as_deref(), Some(Run.Id.as_str()));
    Fixture.Run(&Session, &format!("delete {}", Task.Id)).await;
    Fixture.Completed(&Session, 3).await;
    assert_eq!(
        Fixture
            .Host
            .Cron(&ArmillaryServerCore::Caller::LocalOwner, &Session, &Task.Id)
            .await
            .unwrap()
            .State,
        "Deleted"
    );
    assert!(
        Fixture
            .Host
            .Crons(&ArmillaryServerCore::Caller::LocalOwner, &Session)
            .await
            .unwrap()
            .Items
            .is_empty()
    );
    Fixture.Host.Stop().await;
}
#[tokio::test]
async fn CancelledApprovalDoesNotCreateASchedule() {
    let Fixture = Fixture::New().await;
    let Session = Fixture.Session().await;
    let Run = Fixture.Run(&Session, "schedule").await;
    Fixture
        .Wait(&Session, |Value| {
            Value["Runs"][0]["State"] == "AwaitingPermission"
        })
        .await;
    Fixture
        .Host
        .Cancel(&ArmillaryServerCore::Caller::LocalOwner, &Run.Id)
        .await
        .unwrap();
    Fixture
        .Wait(&Session, |Value| Value["Runs"][0]["State"] == "Cancelled")
        .await;
    assert!(
        Fixture
            .Host
            .Crons(&ArmillaryServerCore::Caller::LocalOwner, &Session)
            .await
            .unwrap()
            .Items
            .is_empty()
    );
    Fixture.Host.Stop().await;
}
#[tokio::test]
async fn ApprovalPolicyAndReservedIdentitiesAreEnforced() {
    let Fixture = Fixture::New().await;
    let mut Recipe = Fixture.Host.Config("Recipes", "Agent", 1).await.unwrap();
    Recipe["Revision"] = json!(2);
    Recipe["Permissions"]["RequireApproval"] = json!([]);
    Fixture
        .Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Recipes",
            1,
            Recipe,
        )
        .await
        .unwrap();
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
                        Id: "Agent".into(),
                        Revision: 2
                    }
                    .into(),
                    WorkspaceId: "work".into()
                }
            )
            .await
            .unwrap_err()
            .Code,
        "Permission.CronApproval"
    );
    let Session = Fixture.Session().await;
    let Request =
        serde_json::from_value(json!({"Cron":"* * * * *","Prompt":"reminder","Timezone":"UTC"}))
            .unwrap();
    assert_eq!(
        Fixture
            .Host
            .CreateCron(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session,
                "tool:reserved",
                Request
            )
            .await
            .unwrap_err()
            .Code,
        "Idempotency.Reserved"
    );
    assert_eq!(
        Fixture
            .Host
            .EnqueueInput(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session,
                "cron:reserved",
                SessionInputRequest {
                    TimeZone: None,
                    CompactionWindow: None,
                    WhenOnline: None,
                    Skill: None,
                    Input: "fake".into(),
                    Priority: InputPriority::Later,
                    Attachments: None,
                }
            )
            .await
            .unwrap_err()
            .Code,
        "Idempotency.Reserved"
    );
    Fixture.Host.Stop().await;
}
