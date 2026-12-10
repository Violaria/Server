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
    let text = last["content"].as_str().unwrap_or("");
    let calls = if last["role"] == "user" && text == "save" {
        vec![
            (
                "index",
                "MemoryWrite",
                json!({"memory":"project","path":"MEMORY.md","expectedRevision":0,"content":"Project preferences: read preferences.md"}),
            ),
            (
                "topic",
                "MemoryWrite",
                json!({"memory":"project","path":"preferences.md","expectedRevision":0,"content":"Clock color is celadon."}),
            ),
        ]
    } else if last["role"] == "user" && text == "recall" {
        vec![(
            "read",
            "MemoryRead",
            json!({"memory":"project","path":"preferences.md"}),
        )]
    } else {
        vec![]
    };
    let delta = if calls.is_empty() {
        json!({"content":"done"})
    } else {
        json!({"tool_calls":calls.iter().enumerate().map(|(index,(id,name,args))|json!({"index":index,"id":id,"type":"function","function":{"name":name,"arguments":args.to_string()}})).collect::<Vec<_>>()})
    };
    let finish = if calls.is_empty() {
        "stop"
    } else {
        "tool_calls"
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"delta":delta,"index":0,"finish_reason":null}]}),
            json!({"choices":[{"delta":{},"index":0,"finish_reason":finish}],"usage":{"completion_tokens":16}})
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
    async fn new(approval: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let backend = Arc::new(Backend {
            requests: Mutex::new(vec![]),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let serverState = backend.clone();
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                Router::new()
                    .route("/v1/chat/completions", post(chat))
                    .with_state(serverState),
            )
            .await
            .unwrap()
        });
        let config:HostConfig=serde_json::from_value(json!({"dataDir":dir.path().join("data"),"workspaces":{"work":dir.path()},"readDescription":"Read file","toolDescriptions":{"MemoryRead":"Read an explicitly bound Markdown memory document.","MemoryWrite":"Conditionally save a memory document."}})).unwrap();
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
                "memorySpaces",
                json!({"id":"notes","revision":1,"store":"sqliteMemory","retriever":"textMemory","namespace":"project","workspaceIds":["work"],"maxDocumentBytes":131072,"maxTotalBytes":16777216,"maxDocuments":1024}),
            ),
            (
                "prompts",
                json!({"id":"memory","revision":1,"content":"External memory behavior. Verify source documents before answering.","variables":[]}),
            ),
            (
                "recipes",
                json!({"id":"agent","revision":1,"modelRoute":{"id":"brain","revision":1},"prompts":{"system":{"mode":"none"},"memory":{"mode":"reference","reference":{"id":"memory","revision":1}}},"memory":{"bindings":{"project":{"space":{"id":"notes","revision":1},"writable":true}},"indexMaxLines":200,"indexMaxBytes":25000},"permissions":{"allowedTools":["MemoryRead","MemoryWrite"],"requireApproval":if approval{vec!["MemoryWrite"]}else{vec![]}},"budget":{"maxTurns":4,"maxOutputTokens":2048,"timeoutSeconds":20}}),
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
    async fn run(&self, session: &str, text: &str) {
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
                    attemptOf: None,
                    workflow: None,
                    attachments: None,
                },
            )
            .await
            .unwrap();
    }
    async fn wait(&self, session: &str, predicate: impl Fn(&Value) -> bool) -> Value {
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let value = self
                    .host
                    .snapshot(&armillaryHost::Caller::LocalOwner, session)
                    .await
                    .unwrap();
                if predicate(&value) {
                    return value;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }
    async fn done(&self, session: &str) -> Value {
        self.wait(session, |value| {
            value["runs"]
                .as_array()
                .unwrap()
                .iter()
                .any(|run| run["state"] == "completed")
        })
        .await
    }
}

#[tokio::test]
async fn newSessionLoadsPersistedIndexAndReadsTopicWithoutOldChat() {
    let fixture = Fixture::new(false).await;
    let saveSession = fixture.session().await;
    fixture.run(&saveSession, "save").await;
    let saved = fixture.done(&saveSession).await;
    assert_eq!(saved["memoryContext"]["indexes"][0]["exists"], false);
    let recallSession = fixture.session().await;
    fixture.run(&recallSession, "recall").await;
    let recalled = fixture.done(&recallSession).await;
    assert_eq!(recalled["memoryContext"]["indexes"][0]["revision"], 1);
    assert_eq!(recalled["memoryContext"]["sessionId"], recallSession);
    let requests = fixture.backend.requests.lock().await;
    let body = requests
        .iter()
        .find(|request| {
            request["messages"].as_array().unwrap().last().unwrap()["content"] == "recall"
        })
        .unwrap();
    assert!(
        body["messages"][0]["content"]
            .as_str()
            .unwrap()
            .contains("External memory behavior")
    );
    let loaded: Value =
        serde_json::from_str(body["messages"][1]["content"].as_str().unwrap()).unwrap();
    assert_eq!(loaded["memoryContext"], recalled["memoryContext"]);
    assert_eq!(body["messages"].as_array().unwrap().len(), 3);
    assert!(recalled["messages"].to_string().contains("celadon"));
    let results: Vec<_> = recalled["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| message["blocks"].as_array().unwrap())
        .filter_map(|block| block.get("toolResult"))
        .collect();
    assert_eq!(
        results[0]["content"]["document"]["source"]["sessionId"],
        saveSession
    );
    assert_eq!(results[0]["isError"], false);
    drop(requests);
    fixture.host.stop().await;
}
#[tokio::test]
async fn unknownProviderAndDisallowedWorkspaceFailBeforeInference() {
    let fixture = Fixture::new(false).await;
    let mut space = fixture
        .host
        .config("memorySpaces", "notes", 1)
        .await
        .unwrap();
    space["id"] = json!("bad");
    space["store"] = json!("missing");
    assert_eq!(
        fixture
            .host
            .publishConfig(
                &armillaryHost::Caller::LocalOwner,
                "memorySpaces",
                0,
                space.clone()
            )
            .await
            .unwrap_err()
            .code,
        "memory.store"
    );
    space["store"] = json!("sqliteMemory");
    space["workspaceIds"] = json!(["other"]);
    fixture
        .host
        .publishConfig(&armillaryHost::Caller::LocalOwner, "memorySpaces", 0, space)
        .await
        .unwrap();
    let mut recipe = fixture.host.config("recipes", "agent", 1).await.unwrap();
    recipe["id"] = json!("bad");
    recipe["memory"]["bindings"]["project"]["space"]["id"] = json!("bad");
    fixture
        .host
        .publishConfig(&armillaryHost::Caller::LocalOwner, "recipes", 0, recipe)
        .await
        .unwrap();
    let request = SessionCreate {
        anonymous: None,
        approvalMode: None,
        worktree: None,
        model: None,
        controls: None,
        recipe: VersionRef {
            id: "bad".into(),
            revision: 1,
        }
        .into(),
        workspaceId: "work".into(),
    };
    assert_eq!(
        fixture
            .host
            .createSession(&armillaryHost::Caller::LocalOwner, request)
            .await
            .unwrap_err()
            .code,
        "memory.workspace"
    );
    assert!(fixture.backend.requests.lock().await.is_empty());
    fixture.host.stop().await;
}
