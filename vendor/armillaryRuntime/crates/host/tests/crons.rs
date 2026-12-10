#[path = "support/modelRoutes.rs"]
mod modelRoutes;
use armillaryHost::{Host, HostConfig};
use armillaryProtocol::*;
use axum::{Json, Router, extract::State, http::header, routing::post};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::sync::Mutex;
struct Backend {
    requests: Mutex<Vec<Value>>,
}
async fn chat(
    State(backend): State<Arc<Backend>>,
    Json(body): Json<Value>,
) -> impl axum::response::IntoResponse {
    backend.requests.lock().await.push(body.clone());
    let last = body["messages"].as_array().unwrap().last().unwrap();
    let content = last["content"].as_str().unwrap_or_default();
    let call = if last["role"] == "user" && content == "schedule" {
        Some((
            "create",
            "CronCreate",
            json!({"cron":"* * * * *","prompt":"reminder","timezone":"UTC","durable":true}),
        ))
    } else if last["role"] == "tool" && last["tool_call_id"] == "create" {
        Some(("list", "CronList", json!({})))
    } else if last["role"] == "user" && content.starts_with("delete ") {
        Some(("delete", "CronDelete", json!({"id":&content[7..]})))
    } else {
        None
    };
    let delta = if let Some((id, name, args)) = &call {
        json!({"tool_calls":[{"index":0,"id":id,"type":"function","function":{"name":name,"arguments":args.to_string()}}]})
    } else {
        json!({"content":"done"})
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":delta,"finish_reason":if call.is_some(){"tool_calls"}else{"stop"}}]}),
            json!({"choices":[],"usage":{"completion_tokens":4}})
        ),
    )
}
struct Fixture {
    _dir: tempfile::TempDir,
    host: Arc<Host>,
    backend: Arc<Backend>,
    server: tokio::task::JoinHandle<()>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}
impl Fixture {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let sharedBackend = Arc::new(Backend {
            requests: Mutex::new(vec![]),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let backend = sharedBackend.clone();
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                Router::new()
                    .route("/v1/chat/completions", post(chat))
                    .with_state(sharedBackend),
            )
            .await
            .unwrap()
        });
        let config:HostConfig=serde_json::from_value(json!({"dataDir":dir.path().join("data"),"workspaces":{"work":dir.path()},"readDescription":"Read text","sessionCron":{"descriptions":{"CronCreate":"configured create description","CronList":"configured list description","CronDelete":"configured delete description"}}})).unwrap();
        let host = Host::open(config, armillaryHost::HostExtensions::default())
            .await
            .unwrap();
        for (kind, body) in [
            (
                "instances",
                json!({"id":"local","revision":1,"driver":"vLLM","endpoint":endpoint,"resourceGroup":"g","maxConcurrency":2,"parameters":{"contextMeter":"utf8Estimate"}}),
            ),
            (
                "bindings",
                json!({"id":"brain","revision":1,"instance":{"id":"local","revision":1},"providerModel":"fixture","contextTokens":32768,"maxOutputTokens":1024,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}}),
            ),
            (
                "recipes",
                json!({"id":"agent","revision":1,"modelRoute":{"id":"brain","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":["CronCreate","CronList","CronDelete"],"requireApproval":["CronCreate"]},"budget":{"maxTurns":5,"maxOutputTokens":4096,"timeoutSeconds":20}}),
            ),
        ] {
            if kind == "recipes" {
                crate::modelRoutes::single(&host.store, "brain", 1).await;
            }
            host.publishConfig(&armillaryHost::Caller::LocalOwner, kind, 0, body)
                .await
                .unwrap();
        }
        Self {
            _dir: dir,
            host,
            backend,
            server,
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
                        id: "agent".into(),
                        revision: 1,
                    }
                    .into(),
                    workspaceId: "work".into(),
                },
            )
            .await
            .unwrap()
            .id
    }
    async fn run(&self, session: &str, text: &str) -> RunView {
        self.host
            .startRun(
                &armillaryHost::Caller::LocalOwner,
                session,
                text,
                RunRequest {
                    compactionWindow: None,
                    controls: None,
                    compaction: None,
                    skill: None,
                    input: text.into(),
                    workflow: None,
                    attemptOf: None,
                    attachments: None,
                },
            )
            .await
            .unwrap()
    }
    async fn wait(&self, session: &str, condition: impl Fn(&Value) -> bool) -> Value {
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let value = self
                    .host
                    .snapshot(&armillaryHost::Caller::LocalOwner, session)
                    .await
                    .unwrap();
                if condition(&value) {
                    break value;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }
    async fn approve(&self, session: &str) {
        let value = self
            .wait(session, |value| {
                value["approvals"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|approval| approval["status"] == "pending")
            })
            .await;
        let approval = value["approvals"]
            .as_array()
            .unwrap()
            .iter()
            .find(|approval| approval["status"] == "pending")
            .unwrap();
        assert!(
            self.host
                .crons(&armillaryHost::Caller::LocalOwner, session)
                .await
                .unwrap()
                .items
                .is_empty()
        );
        self.host
            .decideApproval(
                &armillaryHost::Caller::LocalOwner,
                approval["id"].as_str().unwrap(),
                "approve",
            )
            .await
            .unwrap();
    }
    async fn completed(&self, session: &str, count: usize) -> Value {
        self.wait(session, |value| {
            value["runs"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|run| run["state"] == "completed")
                .count()
                >= count
        })
        .await
    }
}
#[tokio::test]
async fn modelToolsRequireApprovalThenDeliverSameSessionAndDelete() {
    let fixture = Fixture::new().await;
    let session = fixture.session().await;
    let run = fixture.run(&session, "schedule").await;
    fixture.approve(&session).await;
    let snapshot = fixture.completed(&session, 1).await;
    let tools: Vec<_> = snapshot["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| message["blocks"].as_array().unwrap())
        .filter_map(|block| block.get("toolResult"))
        .collect();
    assert_eq!(tools.len(), 2);
    assert!(tools.iter().all(|tool| tool["isError"] == false));
    let task = fixture
        .host
        .crons(&armillaryHost::Caller::LocalOwner, &session)
        .await
        .unwrap()
        .items
        .remove(0);
    assert_eq!(tools[0]["content"]["id"], task.id);
    {
        let requests = fixture.backend.requests.lock().await;
        assert_eq!(
            requests[0]["tools"][0]["function"]["description"],
            "configured create description"
        );
    }
    fixture
        .host
        .store
        .tickCrons(task.nextDueUnixMs.unwrap())
        .await
        .unwrap();
    let value = fixture.completed(&session, 2).await;
    assert_eq!(value["session"]["id"], session);
    assert_eq!(
        value["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|message| message["source"]["taskId"] == task.id)
            .count(),
        1
    );
    let receipts = fixture
        .host
        .inputs(&armillaryHost::Caller::LocalOwner, &session)
        .await
        .unwrap()
        .recent;
    assert_eq!(receipts.len(), 1);
    assert_ne!(receipts[0].runId.as_deref(), Some(run.id.as_str()));
    fixture.run(&session, &format!("delete {}", task.id)).await;
    fixture.completed(&session, 3).await;
    assert_eq!(
        fixture
            .host
            .cron(&armillaryHost::Caller::LocalOwner, &session, &task.id)
            .await
            .unwrap()
            .state,
        "deleted"
    );
    assert!(
        fixture
            .host
            .crons(&armillaryHost::Caller::LocalOwner, &session)
            .await
            .unwrap()
            .items
            .is_empty()
    );
    fixture.host.stop().await;
}
#[tokio::test]
async fn cancelledApprovalDoesNotCreateASchedule() {
    let fixture = Fixture::new().await;
    let session = fixture.session().await;
    let run = fixture.run(&session, "schedule").await;
    fixture
        .wait(&session, |value| {
            value["runs"][0]["state"] == "awaitingPermission"
        })
        .await;
    fixture
        .host
        .cancel(&armillaryHost::Caller::LocalOwner, &run.id)
        .await
        .unwrap();
    fixture
        .wait(&session, |value| value["runs"][0]["state"] == "cancelled")
        .await;
    assert!(
        fixture
            .host
            .crons(&armillaryHost::Caller::LocalOwner, &session)
            .await
            .unwrap()
            .items
            .is_empty()
    );
    fixture.host.stop().await;
}
#[tokio::test]
async fn approvalPolicyAndReservedIdentitiesAreEnforced() {
    let fixture = Fixture::new().await;
    let mut recipe = fixture.host.config("recipes", "agent", 1).await.unwrap();
    recipe["revision"] = json!(2);
    recipe["permissions"]["requireApproval"] = json!([]);
    fixture
        .host
        .publishConfig(&armillaryHost::Caller::LocalOwner, "recipes", 1, recipe)
        .await
        .unwrap();
    assert_eq!(
        fixture
            .host
            .createSession(
                &armillaryHost::Caller::LocalOwner,
                SessionCreate {
                    anonymous: None,
                    approvalMode: None,
                    worktree: None,
                    model: None,
                    controls: None,
                    recipe: VersionRef {
                        id: "agent".into(),
                        revision: 2
                    }
                    .into(),
                    workspaceId: "work".into()
                }
            )
            .await
            .unwrap_err()
            .code,
        "permission.cronApproval"
    );
    let session = fixture.session().await;
    let request =
        serde_json::from_value(json!({"cron":"* * * * *","prompt":"reminder","timezone":"UTC"}))
            .unwrap();
    assert_eq!(
        fixture
            .host
            .createCron(
                &armillaryHost::Caller::LocalOwner,
                &session,
                "tool:reserved",
                request
            )
            .await
            .unwrap_err()
            .code,
        "idempotency.reserved"
    );
    assert_eq!(
        fixture
            .host
            .enqueueInput(
                &armillaryHost::Caller::LocalOwner,
                &session,
                "cron:reserved",
                SessionInputRequest {
                    compactionWindow: None,
                    whenOnline: None,
                    skill: None,
                    input: "fake".into(),
                    priority: InputPriority::Later,
                    attachments: None,
                }
            )
            .await
            .unwrap_err()
            .code,
        "idempotency.reserved"
    );
    fixture.host.stop().await;
}
