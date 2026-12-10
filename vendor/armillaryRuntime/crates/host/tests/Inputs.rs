#[path = "Support/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryCore::Journal;
use ArmillaryCore::Gateway::GatewayConfigurationStore;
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
async fn chat(State(backend): State<Arc<Backend>>, Json(body): Json<Value>) -> impl IntoResponse {
    backend.requests.lock().await.push(body.clone());
    let messages = body["messages"].as_array().unwrap();
    let last = messages.last().unwrap();
    if last["content"] == "hold" {
        backend.gate.acquire().await.unwrap().forget();
    }
    let tools = last["content"] == "tools";
    let delta = if tools {
        json!({"tool_calls":[
            {"index":0,"id":"read-a","type":"function","function":{"name":"Read","arguments":"{\"path\":\"input.txt\"}"}},
            {"index":1,"id":"read-b","type":"function","function":{"name":"Read","arguments":"{\"path\":\"input.txt\"}"}}
        ]})
    } else {
        json!({"content":"done"})
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":delta,"finish_reason":if tools{"tool_calls"}else{"stop"}}]}),
            json!({"choices":[],"usage":{"completion_tokens":4}})
        ),
    )
}
struct Fixture {
    _dir: tempfile::TempDir,
    host: Arc<Host>,
    backend: Arc<Backend>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Fixture {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("input.txt"), "source").unwrap();
        let backend = Arc::new(Backend {
            requests: Mutex::new(vec![]),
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
            .unwrap();
        });
        let config:HostConfig=serde_json::from_value(json!({"dataDir":dir.path().join("data"),"workspaces":{"work":dir.path()},"readDescription":"Read text"})).unwrap();
        let host = Host::open(config, ArmillaryHost::HostExtensions::default())
            .await
            .unwrap();
        for (kind, body) in [
            (
                "instances",
                json!({"id":"local","revision":1,"driver":"vLLM","endpoint":endpoint,"resourceGroup":"g","maxConcurrency":4,"parameters":{"contextMeter":"utf8Estimate"}}),
            ),
            (
                "bindings",
                json!({"id":"brain","revision":1,"instance":{"id":"local","revision":1},"providerModel":"fixture","contextTokens":32768,"maxOutputTokens":1024,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}}),
            ),
            (
                "recipes",
                json!({"id":"agent","revision":1,"modelRoute":{"id":"brain","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":["Read"],"requireApproval":["Read"]},"budget":{"maxTurns":4,"maxOutputTokens":4096,"timeoutSeconds":20}}),
            ),
        ] {
            if kind == "recipes" {
                crate::ModelRoutes::single(&host.store, "brain", 1).await;
            }
            host.publishConfig(&ArmillaryHost::Caller::LocalOwner, kind, 0, body)
                .await
                .unwrap();
        }
        Self {
            _dir: dir,
            host,
            backend,
            task,
        }
    }
    async fn reopen(&mut self) {
        let config = self.host.config.clone();
        self.host.stop().await;
        self.host.store.close().await;
        // Release the old Host's data-directory lock before opening its successor.
        let replacement = Fixture::new().await;
        drop(std::mem::replace(&mut self.host, replacement.host.clone()));
        self.host = Host::open(config, Default::default()).await.unwrap();
    }
    async fn session(&self) -> String {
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
    async fn enqueue(&self, session: &str, key: &str, priority: InputPriority) -> SessionInput {
        self.host
            .enqueueInput(
                &ArmillaryHost::Caller::LocalOwner,
                session,
                key,
                SessionInputRequest {
                    compactionWindow: None,
                    whenOnline: None,
                    skill: None,
                    input: key.into(),
                    priority,
                    attachments: None,
                },
            )
            .await
            .unwrap()
    }
    async fn run(&self, session: &str, input: &str) -> RunView {
        self.host
            .startRun(
                &ArmillaryHost::Caller::LocalOwner,
                session,
                input,
                RunRequest {
                    compactionWindow: None,
                    controls: None,
                    compaction: None,
                    skill: None,
                    input: input.into(),
                    attemptOf: None,
                    workflow: None,
                    attachments: None,
                },
            )
            .await
            .unwrap()
    }
    async fn completed(&self, session: &str, count: usize) -> Value {
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let value = self
                    .host
                    .snapshot(&ArmillaryHost::Caller::LocalOwner, session)
                    .await
                    .unwrap();
                if value["runs"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|run| run["state"] == "completed")
                    .count()
                    >= count
                {
                    return value;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .unwrap()
    }
    async fn approvalIds(&self, session: &str) -> Vec<String> {
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let value = self
                    .host
                    .snapshot(&ArmillaryHost::Caller::LocalOwner, session)
                    .await
                    .unwrap();
                let ids: Vec<_> = value["approvals"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|approval| approval["status"] == "pending")
                    .map(|item| item["id"].as_str().unwrap().to_owned())
                    .collect();
                if !ids.is_empty() {
                    return ids;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .unwrap()
    }
}

#[tokio::test]
async fn pausedBatchIsFifoDistinctAtomicReplayableAndWithdrawable() {
    let fixture = Fixture::new().await;
    let session = fixture.session().await;
    fixture
        .host
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &session, "pause")
        .await
        .unwrap();
    let first = fixture
        .enqueue(&session, "first", InputPriority::Later)
        .await;
    let second = fixture
        .enqueue(&session, "second", InputPriority::Now)
        .await;
    let gone = fixture
        .enqueue(&session, "withdraw", InputPriority::Next)
        .await;
    assert_eq!(
        fixture
            .host
            .withdrawInput(&ArmillaryHost::Caller::LocalOwner, &session, &gone.id)
            .await
            .unwrap()
            .state,
        InputState::Withdrawn
    );
    assert_eq!(
        fixture
            .host
            .withdrawInput(&ArmillaryHost::Caller::LocalOwner, &session, &gone.id)
            .await
            .unwrap()
            .state,
        InputState::Withdrawn
    );
    assert_eq!(
        fixture
            .host
            .inputs(&ArmillaryHost::Caller::LocalOwner, &session)
            .await
            .unwrap()
            .blockedReason
            .as_deref(),
        Some("session.paused")
    );
    fixture
        .host
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &session, "resume")
        .await
        .unwrap();
    fixture.completed(&session, 1).await;
    let laterInput = fixture
        .enqueue(&session, "first", InputPriority::Later)
        .await;
    let nowInput = fixture
        .enqueue(&session, "second", InputPriority::Now)
        .await;
    assert_eq!(first.actor, Some(ArmillaryHost::Caller::LocalOwner.actor()));
    assert_eq!(laterInput.actor, first.actor);
    let run = fixture
        .host
        .run(
            &ArmillaryHost::Caller::LocalOwner,
            laterInput.runId.as_ref().unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        json!(run.actor),
        json!({"kind":"host","task":"sessionInputs"})
    );
    assert_eq!(laterInput.id, first.id);
    assert_eq!(nowInput.id, second.id);
    assert_eq!(laterInput.runId, nowInput.runId);
    assert_ne!(laterInput.messageId, nowInput.messageId);
    let request = &fixture.backend.requests.lock().await[0];
    assert_eq!(request["messages"][0]["content"], "first");
    assert_eq!(request["messages"][1]["content"], "second");
    assert_eq!(
        fixture
            .host
            .withdrawInput(&ArmillaryHost::Caller::LocalOwner, &session, &first.id)
            .await
            .unwrap_err()
            .code,
        "input.consumedConflict"
    );
    assert_eq!(
        fixture
            .host
            .enqueueInput(
                &ArmillaryHost::Caller::LocalOwner,
                &session,
                "first",
                SessionInputRequest {
                    compactionWindow: None,
                    whenOnline: None,
                    skill: None,
                    input: "changed".into(),
                    priority: InputPriority::Later,
                    attachments: None,
                }
            )
            .await
            .unwrap_err()
            .code,
        "idempotency.conflict"
    );
    fixture
        .host
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &session, "close")
        .await
        .unwrap();
    assert_eq!(
        fixture
            .enqueue(&session, "first", InputPriority::Later)
            .await
            .id,
        first.id
    );
    fixture.host.stop().await;
}

#[tokio::test]
async fn nextFollowsEntireToolBatchWhileLaterGetsNewRun() {
    let fixture = Fixture::new().await;
    let session = fixture.session().await;
    let run = fixture.run(&session, "tools").await;
    let approvals = fixture.approvalIds(&session).await;
    let next = fixture
        .enqueue(&session, "steering", InputPriority::Next)
        .await;
    let later = fixture
        .enqueue(&session, "follow-up", InputPriority::Later)
        .await;
    assert_eq!(
        fixture
            .host
            .input(&ArmillaryHost::Caller::LocalOwner, &session, &next.id)
            .await
            .unwrap()
            .state,
        InputState::Pending
    );
    for approval in approvals {
        fixture
            .host
            .decideApproval(&ArmillaryHost::Caller::LocalOwner, &approval, "approve")
            .await
            .unwrap();
    }
    let second = fixture.approvalIds(&session).await;
    assert_eq!(
        fixture
            .host
            .input(&ArmillaryHost::Caller::LocalOwner, &session, &next.id)
            .await
            .unwrap()
            .state,
        InputState::Pending
    );
    for approvalId in second {
        fixture
            .host
            .decideApproval(&ArmillaryHost::Caller::LocalOwner, &approvalId, "approve")
            .await
            .unwrap();
    }
    fixture.completed(&session, 2).await;
    assert_eq!(
        fixture
            .host
            .input(&ArmillaryHost::Caller::LocalOwner, &session, &next.id)
            .await
            .unwrap()
            .runId
            .as_deref(),
        Some(run.id.as_str())
    );
    assert_ne!(
        fixture
            .host
            .input(&ArmillaryHost::Caller::LocalOwner, &session, &later.id)
            .await
            .unwrap()
            .runId
            .as_deref(),
        Some(run.id.as_str())
    );
    let requests = fixture.backend.requests.lock().await;
    let messages = requests[1]["messages"].as_array().unwrap();
    let pos = messages
        .iter()
        .position(|message| message["content"] == "steering")
        .unwrap();
    assert_eq!(messages[pos - 1]["role"], "tool");
    assert_eq!(messages[pos - 2]["role"], "tool");
    assert!(
        !messages
            .iter()
            .any(|message| message["content"] == "follow-up")
    );
    assert_eq!(requests.len(), 3);
    drop(requests);
    fixture.host.stop().await;
}

#[tokio::test]
async fn nowCancelsActiveGenerationBeforeStartingReplacement() {
    let fixture = Fixture::new().await;
    let session = fixture.session().await;
    let run = fixture.run(&session, "hold").await;
    tokio::time::timeout(Duration::from_secs(4), async {
        while fixture.backend.requests.lock().await.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let now = fixture
        .enqueue(&session, "replacement", InputPriority::Now)
        .await;
    fixture.completed(&session, 1).await;
    assert_eq!(
        fixture
            .host
            .run(&ArmillaryHost::Caller::LocalOwner, &run.id)
            .await
            .unwrap()
            .state,
        RunState::Cancelled
    );
    assert_eq!(
        fixture
            .host
            .input(&ArmillaryHost::Caller::LocalOwner, &session, &now.id)
            .await
            .unwrap()
            .state,
        InputState::Consumed
    );
    fixture.host.stop().await;
}

#[tokio::test]
async fn queuedNowWhilePausedCancelsBeforeResumingOriginalToolChain() {
    let fixture = Fixture::new().await;
    let session = fixture.session().await;
    let run = fixture.run(&session, "tools").await;
    fixture.approvalIds(&session).await;
    fixture
        .host
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &session, "pause")
        .await
        .unwrap();
    let item = fixture
        .enqueue(&session, "replacement", InputPriority::Now)
        .await;
    assert_eq!(
        fixture
            .host
            .input(&ArmillaryHost::Caller::LocalOwner, &session, &item.id)
            .await
            .unwrap()
            .state,
        InputState::Pending
    );
    fixture
        .host
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &session, "resume")
        .await
        .unwrap();
    fixture.completed(&session, 1).await;
    assert_eq!(
        fixture
            .host
            .run(&ArmillaryHost::Caller::LocalOwner, &run.id)
            .await
            .unwrap()
            .state,
        RunState::Cancelled
    );
    assert_eq!(fixture.backend.requests.lock().await.len(), 2);
    assert!(
        fixture
            .host
            .snapshot(&ArmillaryHost::Caller::LocalOwner, &session)
            .await
            .unwrap()["approvals"]
            .as_array()
            .unwrap()
            .iter()
            .all(|approval| approval["status"] != "pending")
    );
    fixture.host.stop().await;
}

#[tokio::test]
async fn restartHoldsPendingInputsAndCloseWithdraws() {
    let mut fixture = Fixture::new().await;
    let session = fixture.session().await;
    fixture
        .host
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &session, "pause")
        .await
        .unwrap();
    let input = fixture
        .enqueue(&session, "restart", InputPriority::Later)
        .await;
    // Model a crash after active-state commit but before the dispatch tick.
    fixture.host.stop().await;
    fixture
        .host
        .store
        .setSessionState(&session, SessionState::Active)
        .await
        .unwrap();
    let config = fixture.host.config.clone();
    fixture.host.store.close().await;
    let replacement = Fixture::new().await;
    let old = std::mem::replace(&mut fixture.host, replacement.host.clone());
    drop(old);
    fixture.host = Host::open(config, ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    assert_eq!(
        fixture.host.store.session(&session).await.unwrap().state,
        SessionState::Paused
    );
    assert_eq!(
        fixture
            .host
            .input(&ArmillaryHost::Caller::LocalOwner, &session, &input.id)
            .await
            .unwrap()
            .state,
        InputState::Pending
    );
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(fixture.backend.requests.lock().await.is_empty());
    fixture
        .host
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &session, "resume")
        .await
        .unwrap();
    fixture.completed(&session, 1).await;
    fixture
        .host
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &session, "pause")
        .await
        .unwrap();
    let closed = fixture
        .enqueue(&session, "closed", InputPriority::Later)
        .await;
    fixture
        .host
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &session, "close")
        .await
        .unwrap();
    assert_eq!(
        fixture
            .host
            .input(&ArmillaryHost::Caller::LocalOwner, &session, &closed.id)
            .await
            .unwrap()
            .state,
        InputState::Withdrawn
    );
    fixture.host.stop().await;
    replacement.host.stop().await;
}

#[tokio::test]
async fn unknownEffectBlocksQueueAndWithdrawRaceCannotCreatePartialBatch() {
    let fixture = Fixture::new().await;
    let session = fixture.session().await;
    let (run, _) = fixture
        .host
        .store
        .acceptRun(
            &session,
            "unknown",
            &RunRequest {
                compactionWindow: None,
                controls: None,
                compaction: None,
                skill: None,
                input: "unknown".into(),
                attemptOf: None,
                workflow: None,
                attachments: None,
            },
        )
        .await
        .unwrap();
    let journal = fixture.host.store.journal(&session, &run.id);
    journal
        .beginCall(
            &ToolCall {
                id: "effect".into(),
                name: "Write".into(),
                arguments: json!({}),
            },
            &SideEffect::Reconcile,
            &ArmillaryCore::ToolAttributePolicy::plain("tool"),
        )
        .await
        .unwrap();
    journal.transition(RunState::Cancelled, None).await.unwrap();
    assert_eq!(
        fixture
            .host
            .run(&ArmillaryHost::Caller::LocalOwner, &run.id)
            .await
            .unwrap()
            .state,
        RunState::ReconcileRequired
    );
    let item = fixture
        .enqueue(&session, "do not bypass", InputPriority::Now)
        .await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while fixture
            .host
            .inputs(&ArmillaryHost::Caller::LocalOwner, &session)
            .await
            .unwrap()
            .blockedReason
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("input worker records the unresolved effect");

    assert_eq!(
        fixture
            .host
            .input(&ArmillaryHost::Caller::LocalOwner, &session, &item.id)
            .await
            .unwrap()
            .state,
        InputState::Pending
    );
    assert!(fixture.backend.requests.lock().await.is_empty());
    assert_eq!(
        fixture
            .host
            .inputs(&ArmillaryHost::Caller::LocalOwner, &session)
            .await
            .unwrap()
            .blockedReason
            .as_deref(),
        Some("run.active")
    );
    let secondSession = fixture.session().await;
    fixture
        .host
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &secondSession, "pause")
        .await
        .unwrap();
    let first = fixture
        .enqueue(&secondSession, "a", InputPriority::Later)
        .await;
    let second = fixture
        .enqueue(&secondSession, "b", InputPriority::Later)
        .await;
    fixture
        .host
        .withdrawInput(
            &ArmillaryHost::Caller::LocalOwner,
            &secondSession,
            &second.id,
        )
        .await
        .unwrap();
    fixture.host.stop().await;
    fixture
        .host
        .store
        .setSessionState(&secondSession, SessionState::Active)
        .await
        .unwrap();
    let error = fixture
        .host
        .store
        .acceptInputBatch(&secondSession, &[first.clone(), second])
        .await
        .unwrap_err();
    assert_eq!(error.code, "input.changedConflict");
    // Check atomically before the autonomous dispatcher can accept the remaining input.
    let events = fixture
        .host
        .events(&ArmillaryHost::Caller::LocalOwner, &secondSession, 0, 256)
        .await
        .unwrap();
    assert!(
        !events
            .iter()
            .any(|event| event.r#type == "extension.input.state"
                && event.payload["inputId"] == first.id
                && event.payload["state"] == "consumed")
    );
    fixture.host.stop().await;
}

#[tokio::test]
async fn capacityValidationAndSessionIdentityDoNotBypassReplay() {
    let fixture = Fixture::new().await;
    let session = fixture.session().await;
    let other = fixture.session().await;
    fixture
        .host
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &session, "pause")
        .await
        .unwrap();
    let first = fixture
        .enqueue(&session, "first", InputPriority::Next)
        .await;
    for index in 1..100 {
        fixture
            .enqueue(&session, &format!("item-{index}"), InputPriority::Later)
            .await;
    }
    assert_eq!(
        fixture
            .enqueue(&session, "first", InputPriority::Next)
            .await
            .id,
        first.id
    );
    assert_eq!(
        fixture
            .host
            .enqueueInput(
                &ArmillaryHost::Caller::LocalOwner,
                &session,
                "overflow",
                SessionInputRequest {
                    compactionWindow: None,
                    whenOnline: None,
                    skill: None,
                    input: "overflow".into(),
                    priority: InputPriority::Next,
                    attachments: None,
                }
            )
            .await
            .unwrap_err()
            .code,
        "input.capacity"
    );
    assert_eq!(
        fixture
            .host
            .withdrawInput(&ArmillaryHost::Caller::LocalOwner, &other, &first.id)
            .await
            .unwrap_err()
            .code,
        "input.notFound"
    );
    for input in ["   ".to_string(), "中".repeat(30000)] {
        assert_eq!(
            fixture
                .host
                .enqueueInput(
                    &ArmillaryHost::Caller::LocalOwner,
                    &other,
                    "invalid",
                    SessionInputRequest {
                        compactionWindow: None,
                        whenOnline: None,
                        skill: None,
                        input,
                        priority: InputPriority::Next,
                        attachments: None,
                    }
                )
                .await
                .unwrap_err()
                .code,
            "input.invalid"
        );
    }
    assert!(
        fixture
            .host
            .inputs(&ArmillaryHost::Caller::LocalOwner, &other)
            .await
            .unwrap()
            .pending
            .is_empty()
    );
    fixture
        .host
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &session, "close")
        .await
        .unwrap();
    assert_eq!(
        fixture
            .enqueue(&session, "first", InputPriority::Next)
            .await
            .state,
        InputState::Withdrawn
    );
    fixture.host.stop().await;
}

#[tokio::test]
async fn interruptedRunRequiresExplicitAttemptBeforeQueueContinues() {
    let fixture = Fixture::new().await;
    let session = fixture.session().await;
    let request = RunRequest {
        compactionWindow: None,
        controls: None,
        compaction: None,
        skill: None,
        input: "original".into(),
        attemptOf: None,
        workflow: None,
        attachments: None,
    };
    let (run, _) = fixture
        .host
        .store
        .acceptRun(&session, "crashed", &request)
        .await
        .unwrap();
    fixture
        .host
        .store
        .journal(&session, &run.id)
        .transition(RunState::Interrupted, None)
        .await
        .unwrap();
    let input = fixture
        .enqueue(&session, "held", InputPriority::Later)
        .await;
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(
        fixture
            .host
            .inputs(&ArmillaryHost::Caller::LocalOwner, &session)
            .await
            .unwrap()
            .blockedReason
            .as_deref(),
        Some("run.attemptRequired")
    );
    assert_eq!(
        fixture
            .host
            .input(&ArmillaryHost::Caller::LocalOwner, &session, &input.id)
            .await
            .unwrap()
            .state,
        InputState::Pending
    );
    assert!(fixture.backend.requests.lock().await.is_empty());
    fixture
        .host
        .startRun(
            &ArmillaryHost::Caller::LocalOwner,
            &session,
            "explicit",
            RunRequest {
                compactionWindow: None,
                controls: None,
                compaction: None,
                skill: None,
                input: "continue".into(),
                attemptOf: Some(run.id),
                workflow: None,
                attachments: None,
            },
        )
        .await
        .unwrap();
    fixture.completed(&session, 1).await;
    fixture
        .host
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &session, "resume")
        .await
        .unwrap();
    fixture.completed(&session, 2).await;
    fixture.host.stop().await;
}

#[tokio::test]
async fn anUnreadableQueueDoesNotKeepOtherSessionsWaiting() {
    let fixture = Fixture::new().await;
    let broken = fixture.session().await;
    let healthy = fixture.session().await;
    fixture
        .host
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &broken, "pause")
        .await
        .unwrap();
    fixture
        .enqueue(&broken, "first", InputPriority::Later)
        .await;
    // The earlier Session is scanned first and its queue cannot be read.
    let database = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(fixture.host.config.dataDir.join("armillarium.sqlite3")),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE SessionInputs SET Request='{' WHERE SessionId=?")
        .bind(&broken)
        .execute(&database)
        .await
        .unwrap();
    sqlx::query("UPDATE Sessions SET State='active' WHERE Id=?")
        .bind(&broken)
        .execute(&database)
        .await
        .unwrap();
    database.close().await;
    fixture
        .enqueue(&healthy, "second", InputPriority::Later)
        .await;
    fixture.completed(&healthy, 1).await;
    fixture.host.stop().await;
}

#[tokio::test]
async fn sessionEventsCompleteASubscriptionAndAnIdleSessionDoesNot() {
    let fixture = Fixture::new().await;
    let session = fixture.session().await;
    let mut events = fixture
        .host
        .eventsChanged(&ArmillaryHost::Caller::LocalOwner, &session)
        .await
        .unwrap();
    // Nothing is appended: the subscription stays pending.
    assert!(
        tokio::time::timeout(Duration::from_millis(300), events.changed())
            .await
            .is_err()
    );
    fixture
        .enqueue(&session, "first", InputPriority::Later)
        .await;
    tokio::time::timeout(Duration::from_secs(2), events.changed())
        .await
        .expect("an appended event must complete the subscription");
    fixture.completed(&session, 1).await;
    assert_eq!(
        fixture
            .host
            .eventsChanged(&ArmillaryHost::Caller::LocalOwner, "missing")
            .await
            .err()
            .unwrap()
            .code,
        "session.notFound"
    );
    fixture.host.stop().await;
}
#[tokio::test]
async fn dispatchersWaitOnSubscriptionsAndWaitersReleaseTheirs() {
    let fixture = Fixture::new().await;
    // Idle dispatchers hold one subscription per global topic they read: inputs,
    // Jobs, Agent executions, Runs, gateway configuration, memory queries and
    // memory work. No per-Session topic is held while idle.
    tokio::time::timeout(Duration::from_secs(2), async {
        while fixture.host.store.subscribedTopics() != 7 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the dispatchers must be subscribed");
    let session = fixture.session().await;
    let queued = std::time::Instant::now();
    fixture
        .enqueue(&session, "first", InputPriority::Later)
        .await;
    fixture.completed(&session, 1).await;
    assert!(queued.elapsed() < Duration::from_secs(2));
    assert_eq!(fixture.host.store.subscribedTopics(), 7);
    fixture.host.stop().await;
}

#[tokio::test]
async fn namedRecipeBranchesFollowAtAdmissionAndKeepAcceptedSnapshots() {
    let f = Fixture::new().await;
    let owner = ArmillaryHost::Caller::LocalOwner;
    let session = f.session().await;
    let oldRun = f.run(&session, "hold").await;
    let oldSnapshot = f.host.runSnapshot(&owner, &oldRun.id).await.unwrap();
    let mut root = f.host.config("recipes", "agent", 1).await.unwrap();
    let fields = root.as_object_mut().unwrap();
    fields.remove("id");
    fields.remove("revision");
    let permissions = fields
        .insert(
            "permissions".into(),
            json!({"allowedTools":[],"requireApproval":[]}),
        )
        .unwrap();
    let mut family = json!({"id":"agent","revision":1,"root":root,"branches":{"Coding":{"permissions":permissions}},"legacyBranches":{"1":"Coding"}});
    f.host
        .publishConfig(
            &ArmillaryHost::Caller::LocalOwner,
            "recipeFamilies",
            0,
            family.clone(),
        )
        .await
        .unwrap();
    assert!(
        f.host
            .recipe(&owner, "agent")
            .await
            .unwrap()
            .tools
            .is_empty()
    );
    assert_eq!(
        f.host.recipe(&owner, "agent@Coding").await.unwrap().tools,
        ["Read"]
    );
    let root = f.host.recipe(&owner, "agent@root").await.unwrap();
    assert_eq!(root, f.host.recipe(&owner, "agent").await.unwrap());
    assert_eq!(root.recipe.id, "agent@root");
    let firstPage = f.host.recipes(&owner, None).await.unwrap();
    assert_eq!(firstPage.items[0], root);
    let page = f.host.recipes(&owner, Some("agent@root")).await.unwrap();
    assert_eq!(
        page.items,
        [f.host.recipe(&owner, "agent@Coding").await.unwrap()]
    );
    assert_eq!(page, f.host.recipes(&owner, Some("agent")).await.unwrap());
    let mut reserved = family.clone();
    reserved["revision"] = json!(2);
    reserved["branches"]["root"] = json!({});
    assert_eq!(
        f.host
            .publishConfig(
                &ArmillaryHost::Caller::LocalOwner,
                "recipeFamilies",
                1,
                reserved
            )
            .await
            .unwrap_err()
            .code,
        "config.invalid"
    );
    assert_eq!(f.host.recipes(&owner, None).await.unwrap().items.len(), 2);
    assert_eq!(
        f.host.runSnapshot(&owner, &oldRun.id).await.unwrap(),
        oldSnapshot
    );
    assert_eq!(f.run(&session, "hold").await.id, oldRun.id);
    f.backend.gate.add_permits(1);
    f.completed(&session, 1).await;
    f.enqueue(&session, "next", InputPriority::Next).await;
    let resumed = f.completed(&session, 2).await;
    assert_eq!(resumed["session"]["recipe"]["id"], "agent@Coding");
    family["revision"] = json!(2);
    family["root"]["budget"]["maxTurns"] = json!(6);
    f.host
        .publishConfig(
            &ArmillaryHost::Caller::LocalOwner,
            "recipeFamilies",
            1,
            family.clone(),
        )
        .await
        .unwrap();
    let next = f.run(&session, "after edit").await;
    let snapshot = f.host.runSnapshot(&owner, &next.id).await.unwrap();
    assert_eq!(snapshot.recipe.budget.maxTurns, 6);
    assert_eq!(snapshot.recipe.permissions.allowedTools, ["Read"]);
    assert_eq!(
        f.host.runSnapshot(&owner, &oldRun.id).await.unwrap(),
        oldSnapshot
    );
    assert!(
        f.host
            .publishConfig(
                &ArmillaryHost::Caller::LocalOwner,
                "recipeFamilies",
                1,
                family.clone()
            )
            .await
            .is_err()
    );
    family["revision"] = json!(3);
    family["branches"]["Broken"] = json!({"budget":null});
    assert!(
        f.host
            .publishConfig(
                &ArmillaryHost::Caller::LocalOwner,
                "recipeFamilies",
                2,
                family
            )
            .await
            .is_err()
    );
    assert_eq!(f.host.recipes(&owner, None).await.unwrap().items.len(), 2);
    f.completed(&session, 3).await;
    f.host.stop().await;
}

#[tokio::test]
async fn explicitRootUsesTheFamilyGrantAndPreservesLegacyLiteralNames() {
    let f = Fixture::new().await;
    let owner = ArmillaryHost::Caller::LocalOwner;
    let mut root = f.host.config("recipes", "agent", 1).await.unwrap();
    root.as_object_mut().unwrap().remove("id");
    root.as_object_mut().unwrap().remove("revision");
    let family = json!({"id":"agent","revision":1,"root":root,"branches":{"Coding":{}},"legacyBranches":{"1":""}});
    f.host
        .publishConfig(
            &ArmillaryHost::Caller::LocalOwner,
            "recipeFamilies",
            0,
            family,
        )
        .await
        .unwrap();
    let reader = ArmillaryHost::Caller::Principal {
        keyId: None, id: "reader".into(),
        access: serde_json::from_value(json!({"scopes":[],"grants":{"models":{"kind":"all"},"recipes":{"kind":"ids","ids":["agent"]},"workspaces":{"kind":"all"}}})).unwrap()
    };
    let catalog = f.host.recipes(&reader, None).await.unwrap();
    assert_eq!(
        catalog.items,
        [f.host.recipe(&reader, "agent@root").await.unwrap()]
    );
    assert_eq!(
        f.host
            .recipe(&reader, "agent@Coding")
            .await
            .unwrap_err()
            .code,
        "recipe.notFound"
    );
    let mut literal = root;
    literal["id"] = json!("agent@root");
    literal["revision"] = json!(1);
    assert_eq!(
        f.host
            .publishConfig(
                &ArmillaryHost::Caller::LocalOwner,
                "recipes",
                0,
                literal.clone()
            )
            .await
            .unwrap_err()
            .code,
        "config.invalid"
    );

    // Schema 11 originally permitted a literal recipe with this name.
    let database = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(f.host.config.dataDir.join("armillarium.sqlite3")),
    )
    .await
    .unwrap();
    sqlx::query("INSERT INTO Configs(Kind,Id,Revision,Body) VALUES('recipes','agent@root',1,?)")
        .bind(literal.to_string())
        .execute(&database)
        .await
        .unwrap();
    assert_eq!(
        f.host.recipe(&owner, "agent@root").await.unwrap().recipe.id,
        "agent@root"
    );
    assert_eq!(
        f.host.recipe(&reader, "agent@root").await.unwrap_err().code,
        "recipe.notFound"
    );
    assert_eq!(
        f.host.recipes(&reader, None).await.unwrap().items[0]
            .recipe
            .id,
        "agent"
    );
    database.close().await;
    f.host.stop().await;
}

#[tokio::test]
async fn renamingKeepsHistoryAndMovesGrants() {
    let f = Fixture::new().await;
    let owner = ArmillaryHost::Caller::LocalOwner;
    let mut root = f.host.config("recipes", "agent", 1).await.unwrap();
    root.as_object_mut().unwrap().remove("id");
    root.as_object_mut().unwrap().remove("revision");
    let family = json!({"id":"agent","revision":1,"root":root,"branches":{"Coding":{"budget":{"maxTurns":3}},"Other":{}},"legacyBranches":{"1":"Coding"}});
    f.host
        .publishConfig(
            &ArmillaryHost::Caller::LocalOwner,
            "recipeFamilies",
            0,
            family,
        )
        .await
        .unwrap();
    let access = json!({"scopes":["sessions:read"],"grants":{"models":{"kind":"all"},"recipes":{"kind":"ids","ids":["agent@Coding","agent@Other"]},"workspaces":{"kind":"all"}}});
    f.host
        .createPrincipal(
            &owner,
            serde_json::from_value(json!({"id":"reader","name":"reader","access":access})).unwrap(),
        )
        .await
        .unwrap();
    let rename = |family: &str, branch: Option<&str>, name: &str, expected: u64| {
        serde_json::from_value::<ArmillaryProtocol::RecipeRename>(json!({
            "family": family, "branch": branch, "name": name, "expectedRevision": expected
        }))
        .unwrap()
    };
    assert_eq!(
        f.host
            .renameRecipe(rename("agent", Some("Coding"), "Other", 1))
            .await
            .unwrap_err()
            .code,
        "config.nameConflict"
    );
    assert_eq!(
        f.host
            .renameRecipe(rename("agent", Some("Coding"), "Code", 2))
            .await
            .unwrap_err()
            .code,
        "config.revisionConflict"
    );
    let renamed = f
        .host
        .renameRecipe(rename("agent", Some("Coding"), "Code", 1))
        .await
        .unwrap();
    assert_eq!(renamed["revision"], 2);
    assert_eq!(renamed["branches"]["Code"]["budget"]["maxTurns"], 3);
    assert!(renamed["branches"].get("Coding").is_none());
    assert_eq!(renamed["legacyBranches"]["1"], "Code");
    let code = f.host.recipe(&owner, "agent@Code").await.unwrap();
    assert_eq!(code.recipe.revision, 1);
    assert_eq!(
        f.host.config("recipes", "agent@Code", 1).await.unwrap()["budget"]["maxTurns"],
        3
    );
    assert!(f.host.recipe(&owner, "agent@Coding").await.is_err());
    assert_eq!(
        f.host
            .principal("reader")
            .await
            .unwrap()
            .access
            .grants
            .recipes,
        serde_json::from_value(json!({"kind":"ids","ids":["agent@Code","agent@Other"]})).unwrap()
    );

    let renamed = f
        .host
        .renameRecipe(rename("agent", None, "bot", 2))
        .await
        .unwrap();
    assert_eq!(renamed["id"], "bot");
    assert_eq!(
        f.host.config("recipeFamilies", "bot", 1).await.unwrap()["id"],
        "bot"
    );
    assert!(f.host.config("recipeFamilies", "agent", 1).await.is_err());
    assert_eq!(
        f.host.config("recipes", "bot", 1).await.unwrap()["id"],
        "bot"
    );
    assert_eq!(
        f.host.recipe(&owner, "bot@Code").await.unwrap().recipe.id,
        "bot@Code"
    );
    assert!(f.host.recipe(&owner, "agent@Other").await.is_err());
    assert_eq!(
        f.host
            .principal("reader")
            .await
            .unwrap()
            .access
            .grants
            .recipes,
        serde_json::from_value(json!({"kind":"ids","ids":["bot@Code","bot@Other"]})).unwrap()
    );
    let mut next = renamed.clone();
    next["revision"] = json!(3);
    next["branches"]["Code"]["budget"]["maxTurns"] = json!(4);
    f.host
        .publishConfig(
            &ArmillaryHost::Caller::LocalOwner,
            "recipeFamilies",
            2,
            next,
        )
        .await
        .unwrap();
    assert_eq!(
        f.host
            .recipe(&owner, "bot@Code")
            .await
            .unwrap()
            .recipe
            .revision,
        2
    );
    f.host.stop().await;
}

async fn familyOf(f: &Fixture, id: &str, branches: Value, expected: u64) -> Value {
    let mut root = f.host.config("recipes", "agent", 1).await.unwrap();
    root.as_object_mut().unwrap().remove("id");
    root.as_object_mut().unwrap().remove("revision");
    f.host
        .publishConfig(
            &ArmillaryHost::Caller::LocalOwner,
            "recipeFamilies",
            expected,
            json!({"id":id,"revision":expected + 1,"root":root,"branches":branches}),
        )
        .await
        .unwrap()
}

async fn sessionOn(f: &Fixture, recipe: &str) -> Result<SessionView, ArmillaryCore::Fault> {
    f.host
        .createSession(
            &ArmillaryHost::Caller::LocalOwner,
            serde_json::from_value(json!({"recipe":{"id":recipe},"workspaceId":"work"})).unwrap(),
        )
        .await
}

fn listed(configs: &[Value], id: &str) -> bool {
    configs.iter().any(|config| config["id"] == id)
}

#[tokio::test]
async fn deletingAFamilyRemovesItsMembersAndKeepsPinnedSessions() {
    let f = Fixture::new().await;
    let owner = ArmillaryHost::Caller::LocalOwner;
    familyOf(&f, "team", json!({"Coding":{"budget":{"maxTurns":3}}}), 0).await;
    let access = json!({"scopes":["sessions:read"],"grants":{"models":{"kind":"all"},"recipes":{"kind":"ids","ids":["team@Coding","agent"]},"workspaces":{"kind":"all"}}});
    f.host
        .createPrincipal(
            &owner,
            serde_json::from_value(json!({"id":"reader","name":"reader","access":access})).unwrap(),
        )
        .await
        .unwrap();
    let session = sessionOn(&f, "team@Coding").await.unwrap().id;
    assert_eq!(
        f.host
            .deleteConfig(&owner, "recipeFamilies", "team", 2)
            .await
            .unwrap_err()
            .code,
        "config.revisionConflict"
    );
    assert_eq!(
        f.host
            .deleteConfig(&owner, "recipes", "team@Coding", 1)
            .await
            .unwrap_err()
            .code,
        "config.invalid"
    );
    let deletion = f
        .host
        .deleteConfig(&owner, "recipeFamilies", "team", 1)
        .await
        .unwrap();
    let removed: Vec<_> = deletion
        .deleted
        .iter()
        .map(|item| (item.kind.as_str(), item.id.as_str(), item.revision))
        .collect();
    assert_eq!(
        removed,
        [
            ("recipeFamilies", "team", 1),
            ("recipes", "team", 1),
            ("recipes", "team@Coding", 1)
        ]
    );
    let recipes = f.host.configs("recipes").await.unwrap();
    assert!(!listed(&recipes, "team") && !listed(&recipes, "team@Coding"));
    assert!(listed(&recipes, "agent"));
    assert!(!listed(
        &f.host.configs("recipeFamilies").await.unwrap(),
        "team"
    ));
    assert!(f.host.recipe(&owner, "team@Coding").await.is_err());
    assert_eq!(
        sessionOn(&f, "team@Coding").await.unwrap_err().code,
        "recipe.notFound"
    );
    assert_eq!(
        f.host
            .principal("reader")
            .await
            .unwrap()
            .access
            .grants
            .recipes,
        serde_json::from_value(json!({"kind":"ids","ids":["agent"]})).unwrap()
    );
    // The exact revision stays readable, and the Session keeps running on it.
    assert_eq!(
        f.host.config("recipes", "team@Coding", 1).await.unwrap()["budget"]["maxTurns"],
        3
    );
    f.enqueue(&session, "after", InputPriority::Later).await;
    assert_eq!(
        f.host
            .deleteConfig(&owner, "recipeFamilies", "team", 1)
            .await
            .unwrap_err()
            .code,
        "config.missing"
    );
    // Publishing the name again continues its revisions.
    familyOf(&f, "team", json!({"Coding":{"budget":{"maxTurns":3}}}), 1).await;
    let recipes = f.host.configs("recipes").await.unwrap();
    assert!(listed(&recipes, "team@Coding"));
    assert_eq!(
        f.host
            .recipe(&owner, "team@Coding")
            .await
            .unwrap()
            .recipe
            .revision,
        2
    );
    f.host.stop().await;
}

#[tokio::test]
async fn aBranchDroppedFromItsFamilyIsDeleted() {
    let f = Fixture::new().await;
    let owner = ArmillaryHost::Caller::LocalOwner;
    familyOf(&f, "crew", json!({"A":{},"B":{"budget":{"maxTurns":2}}}), 0).await;
    let session = sessionOn(&f, "crew@B").await.unwrap().id;
    familyOf(&f, "crew", json!({"A":{}}), 1).await;
    assert!(!listed(&f.host.configs("recipes").await.unwrap(), "crew@B"));
    assert!(f.host.recipe(&owner, "crew@B").await.is_err());
    f.enqueue(&session, "after", InputPriority::Later).await;
    familyOf(&f, "crew", json!({"A":{},"B":{"budget":{"maxTurns":2}}}), 2).await;
    assert_eq!(
        f.host
            .recipe(&owner, "crew@B")
            .await
            .unwrap()
            .recipe
            .revision,
        2
    );
    f.host.stop().await;
}

#[tokio::test]
async fn bindingsAndInstancesAreDeletedOnlyWhenNothingNamesThem() {
    let f = Fixture::new().await;
    let owner = ArmillaryHost::Caller::LocalOwner;
    let refused = f
        .host
        .deleteConfig(&owner, "bindings", "brain", 1)
        .await
        .unwrap_err();
    assert_eq!(refused.code, "config.inUse");
    assert_eq!(
        refused.params["references"],
        json!([{"kind":"routes","id":"brain"}])
    );
    let mut spare = f.host.config("bindings", "brain", 1).await.unwrap();
    spare["id"] = json!("spare");
    f.host
        .publishConfig(
            &ArmillaryHost::Caller::LocalOwner,
            "bindings",
            0,
            spare.clone(),
        )
        .await
        .unwrap();
    f.host
        .deleteConfig(&owner, "bindings", "spare", 1)
        .await
        .unwrap();
    assert!(!listed(&f.host.configs("bindings").await.unwrap(), "spare"));
    assert!(f.host.config("bindings", "spare", 1).await.is_ok());
    let refused = f
        .host
        .deleteConfig(&owner, "instances", "local", 1)
        .await
        .unwrap_err();
    assert_eq!(
        refused.params["references"],
        json!([{"kind":"bindings","id":"brain"}])
    );
    // An instance takes its gateway policy with it; the name can be published again.
    let mut idle = f.host.config("instances", "local", 1).await.unwrap();
    idle["id"] = json!("idle");
    f.host
        .publishConfig(
            &ArmillaryHost::Caller::LocalOwner,
            "instances",
            0,
            idle.clone(),
        )
        .await
        .unwrap();
    f.host
        .gatewayOperation(&ArmillaryHost::Caller::LocalOwner,
            "configurations/publish",
            json!({"operationId":"idle-policy","expectedRevision":0,"configuration":{"kind":"instancePolicies","value":{
                "id":"idle","revision":1,"instance":{"id":"idle","revision":1},"enabled":true}}}),
        )
        .await
        .unwrap();
    let deletion = f
        .host
        .deleteConfig(&owner, "instances", "idle", 1)
        .await
        .unwrap();
    let removed: Vec<_> = deletion
        .deleted
        .iter()
        .map(|item| (item.kind.as_str(), item.id.as_str()))
        .collect();
    assert_eq!(
        removed,
        [("instances", "idle"), ("instancePolicies", "idle")]
    );
    assert!(!listed(&f.host.configs("instances").await.unwrap(), "idle"));
    assert!(
        f.host
            .store
            .gatewayInstancePolicy(&VersionRef {
                id: "idle".into(),
                revision: 1
            })
            .await
            .unwrap()
            .is_none()
    );
    idle["revision"] = json!(2);
    f.host
        .publishConfig(&ArmillaryHost::Caller::LocalOwner, "instances", 1, idle)
        .await
        .unwrap();
    f.host
        .gatewayOperation(&ArmillaryHost::Caller::LocalOwner,
            "configurations/publish",
            json!({"operationId":"idle-policy-again","expectedRevision":1,"configuration":{"kind":"instancePolicies","value":{
                "id":"idle","revision":2,"instance":{"id":"idle","revision":2},"enabled":true}}}),
        )
        .await
        .unwrap();
    spare["revision"] = json!(2);
    f.host
        .publishConfig(&ArmillaryHost::Caller::LocalOwner, "bindings", 1, spare)
        .await
        .unwrap();
    assert!(listed(&f.host.configs("bindings").await.unwrap(), "spare"));
    assert_eq!(
        f.host
            .deleteConfig(&owner, "prompts", "spare", 1)
            .await
            .unwrap_err()
            .code,
        "config.kind"
    );
    f.host.stop().await;
}

#[tokio::test]
async fn aRouteIsDeletedAndPublishedAgain() {
    let f = Fixture::new().await;
    let owner = ArmillaryHost::Caller::LocalOwner;
    let publish = |operation: &str, expected: u64, kind: &str, value: Value| json!({"operationId":operation,"expectedRevision":expected,"configuration":{"kind":kind,"value":value}});
    f.host
        .gatewayOperation(
            &ArmillaryHost::Caller::LocalOwner,
            "configurations/publish",
            publish(
                "policy",
                0,
                "policies",
                json!({"id":"local","revision":1,"retry":{"maxAttempts":1,"allowFallback":false},"maxQueueMs":30000,"maxQueued":32}),
            ),
        )
        .await
        .unwrap();
    let route = |revision: u64| {
        json!({"id":"Brain","revision":revision,"enabled":true,"aliases":[],"strategy":"priority",
            "policy":{"id":"local","revision":1},
            "requirements":{"capabilities":["chat"],"profiles":["agent"],"continuationFormats":[]},
            "candidates":[{"id":"brain","target":{"kind":"model","reference":{"id":"brain","revision":1}},"priority":0,"weight":1}]})
    };
    f.host
        .gatewayOperation(
            &ArmillaryHost::Caller::LocalOwner,
            "configurations/publish",
            publish("route", 0, "routes", route(1)),
        )
        .await
        .unwrap();
    let refused = f
        .host
        .deleteConfig(&owner, "bindings", "brain", 1)
        .await
        .unwrap_err();
    assert_eq!(
        refused.params["references"],
        json!([{"kind":"routes","id":"Brain"},{"kind":"routes","id":"brain"}])
    );
    let deletion = f
        .host
        .deleteConfig(&owner, "routes", "Brain", 1)
        .await
        .unwrap();
    assert_eq!(deletion.deleted.len(), 1);
    let listed = f
        .host
        .gatewayOperation(
            &ArmillaryHost::Caller::LocalOwner,
            "configurations/list",
            json!({"kind":"routes","limit":10}),
        )
        .await
        .unwrap();
    assert_eq!(listed["items"].as_array().unwrap().len(), 1);
    assert_eq!(listed["items"][0]["value"]["id"], "brain");
    assert_eq!(
        f.host
            .deleteConfig(&owner, "routes", "Brain", 1)
            .await
            .unwrap_err()
            .code,
        "config.missing"
    );
    f.host
        .gatewayOperation(
            &ArmillaryHost::Caller::LocalOwner,
            "configurations/publish",
            publish("route-again", 1, "routes", route(2)),
        )
        .await
        .unwrap();
    f.host.stop().await;
}

#[tokio::test]
async fn restartingDuringSecondApprovalKeepsOriginalRunAndBothDecisions() {
    let mut fixture = Fixture::new().await;
    let owner = ArmillaryHost::Caller::LocalOwner;
    let session = fixture.session().await;
    let run = fixture.run(&session, "tools").await;
    let first = fixture.approvalIds(&session).await.remove(0);
    fixture
        .host
        .decideApproval(&owner, &first, "approve")
        .await
        .unwrap();
    let second = fixture.approvalIds(&session).await.remove(0);
    fixture.reopen().await;
    assert_eq!(fixture.approvalIds(&session).await, vec![second.clone()]);
    fixture
        .host
        .decideApproval(&owner, &second, "approve")
        .await
        .unwrap();
    let result = fixture.completed(&session, 1).await;
    assert_eq!(result["runs"].as_array().unwrap().len(), 1);
    assert_eq!(result["runs"][0]["id"], run.id);
    assert_eq!(result["approvals"].as_array().unwrap().len(), 2);
    for id in ["read-a", "read-b"] {
        let receipt = fixture.host.runEffect(&owner, &run.id, id).await.unwrap();
        assert_eq!(receipt.attempts.len(), 1);
        assert_eq!(receipt.attempts[0].state, EffectAttemptState::Settled);
    }
    assert_eq!(fixture.backend.requests.lock().await.len(), 2);
    fixture.host.stop().await;
}

#[tokio::test]
async fn parkedApprovalExpiresAcrossRestartEvenWhenSessionIsPaused() {
    let mut fixture = Fixture::new().await;
    let owner = ArmillaryHost::Caller::LocalOwner;
    let session = fixture.session().await;
    let run = fixture.run(&session, "tools").await;
    let approval = fixture.approvalIds(&session).await.remove(0);
    fixture.host.stop().await;
    fixture
        .host
        .store
        .setSessionState(&session, SessionState::Paused)
        .await
        .unwrap();
    let db = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(fixture.host.config.dataDir.join("armillarium.sqlite3")),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE AgentBudgetAccounts SET DeadlineAt='2000-01-01T00:00:00Z' WHERE Id=(SELECT AccountId FROM RunBudgetLinks WHERE RunId=?)")
        .bind(&run.id).execute(&db).await.unwrap();
    db.close().await;
    fixture.reopen().await;
    tokio::time::timeout(Duration::from_secs(6), async {
        while fixture.host.store.run(&run.id).await.unwrap().state != RunState::Failed {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        fixture
            .host
            .decideApproval(&owner, &approval, "approve")
            .await
            .unwrap_err()
            .code,
        "approval.expired"
    );
    assert_eq!(fixture.backend.requests.lock().await.len(), 1);
    fixture.host.stop().await;
}
