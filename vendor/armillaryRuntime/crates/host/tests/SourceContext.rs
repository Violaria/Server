#[path = "SourceContext/Federation.rs"]
mod Federation;
#[path = "Support/ModelRoutes.rs"]
mod ModelRoutes;
#[path = "SourceContext/Roles.rs"]
mod Roles;
use ArmillaryCore::MemoryChunks::Chunking;
use ArmillaryHost::{Host, HostConfig};
use ArmillaryProtocol::*;
use axum::{Json, Router, extract::State, http::header, response::IntoResponse, routing::post};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Mutex, Notify};

#[derive(Default)]
struct Backend {
    requests: Mutex<Vec<Value>>,
    hold: AtomicBool,
    started: Notify,
    release: Notify,
}
async fn chat(State(backend): State<Arc<Backend>>, Json(body): Json<Value>) -> impl IntoResponse {
    backend.requests.lock().await.push(body.clone());
    let messages = body["messages"].as_array().unwrap();
    let last = messages.last().unwrap();
    let evidence: Value = messages
        .iter()
        .filter_map(|message| message["content"].as_str())
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|text| text.get("sourceMemory").is_some())
        .unwrap_or(Value::Null);
    let (delta, reason) = if last["role"] == "user"
        && last["content"].as_str().unwrap_or("").ends_with("two-turn")
    {
        if backend.hold.load(Ordering::SeqCst) {
            backend.started.notify_one();
            backend.release.notified().await;
        }
        (
            json!({"tool_calls":[{"index":0,"id":"read-source-test","type":"function","function":{"name":"Read","arguments":"{\"path\":\"probe.txt\"}"}}]}),
            "tool_calls",
        )
    } else {
        let has = evidence["sourceMemory"]["items"]
            .as_array()
            .is_some_and(|items| {
                items.iter().any(|index| {
                    index["evidence"]["content"]
                        .as_str()
                        .unwrap_or("")
                        .contains("7315")
                })
            });
        // `provider_state` is a field only the exact native continuation retains;
        // its ordinal names the request that produced the answer.
        let ordinal = backend.requests.lock().await.len();
        (
            json!({"content":if has{"port 7315"}else{"absent"},"provider_state":{"answer":ordinal}}),
            "stop",
        )
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":delta,"finish_reason":reason}]})
        ),
    )
}
struct Fixture {
    _dir: tempfile::TempDir,
    host: Arc<Host>,
    backend: Arc<Backend>,
    server: tokio::task::JoinHandle<()>,
    archive: VersionRef,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}
impl Fixture {
    /// `window` narrows the model context so that history overflows it.
    async fn new(window: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("probe.txt"), "file observation").unwrap();
        let backend = Arc::new(Backend::default());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new()
            .route("/v1/chat/completions", post(chat))
            .with_state(backend.clone());
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let config:HostConfig=serde_json::from_value(json!({"dataDir":dir.path().join("data"),"workspaces":{"w":dir.path(),"other":dir.path()},"readDescription":"Read selected workspace text.","jobs":{"workflowDescription":"Run a configured workflow.","maxConcurrent":2,"maxActivePerSession":4,"descriptions":{"StartJob":"Submit a workflow.","GetJob":"Inspect a workflow.","CancelJob":"Cancel a workflow."}}})).unwrap();
        let host = Host::open(config, ArmillaryHost::HostExtensions::default())
            .await
            .unwrap();
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "instances",0,json!({"id":"local","revision":1,"driver":"vLLM","endpoint":endpoint,"resourceGroup":"cpu","maxConcurrency":1,"parameters":{"contextMeter":"utf8Estimate"}})).await.unwrap();
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "bindings",0,json!({"id":"brain","revision":1,"instance":{"id":"local","revision":1},"providerModel":"fixture","contextTokens":if window{8000}else{32768},"maxOutputTokens":256,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}})).await.unwrap();
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "memoryArchives",0,json!({"id":"archive","identity":{"authority":host.hostId,"spaceId":"project"},"revision":1,"scope":{"kind":"project","key":"p"},"workspaceIds":["w"],"maxSourceBytes":4096,"maxTotalBytes":65536,"maxVersions":100})).await.unwrap();
        let archive = VersionRef {
            id: "archive".into(),
            revision: 1,
        };
        host.importMemorySource(&archive,"w",serde_json::from_value(json!({"operationId":"import","sourceId":"relay","expectedRevision":0,"actor":"user","provenance":{"kind":"document","recordId":"original"},"mediaType":"text/plain","content":"The relay listens at port 7315. 原文事实。"})).unwrap()).await.unwrap();
        let build = host
            .rebuildMemoryIndex(&archive, "w", "index", Some(Chunking::default()), None)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let builds = host.memoryIndexBuilds(&archive, "w").await.unwrap();
                let current = builds
                    .iter()
                    .find(|candidate| candidate.target.generation == build.target.generation)
                    .unwrap();
                assert_ne!(current.state, "failed", "{:?}", current.errorCode);
                if current.state == "ready" {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        crate::ModelRoutes::single(&host.store, "brain", 1).await;
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "recipes",0,json!({"id":"agent","revision":1,"modelRoute":{"id":"brain","revision":1},"prompts":{"system":{"mode":"none"},"sourceMemory":{"mode":"none"}},"permissions":{"allowedTools":["Read"],"requireApproval":[]},"budget":{"maxTurns":4,"maxOutputTokens":2048,"timeoutSeconds":30},"sourceMemory":{"bindings":{"project":{"archive":archive,"policy":{"revision":1,"visibleMessages":false,"toolResults":false,"assistantText":false,"maxRecordBytes":4096},"recall":{"plan":{"lexicalCandidates":10,"denseCandidates":0,"resultLimit":5,"rankConstant":60,"lexicalWeight":1,"denseWeight":0,"vectorFailure":"error","rerankFailure":"error","rerankCandidates":0,"expandParent":true,"neighborChunks":0,"maxEvidenceBytes":4096},"onUnavailable":"error"}}},"context":{"maxBytes":8192,"historyMode":if window{"window"}else{"full"},"keepRecentRounds":1,"preserveInitialUser":true,"pinnedMessageIds":[]}}})).await.unwrap();
        Self {
            _dir: dir,
            host,
            backend,
            server,
            archive,
        }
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
                    workspaceId: "w".into(),
                },
            )
            .await
            .unwrap()
            .id
    }
    async fn start(&self, session: &str, text: &str) {
        self.host
            .startRun(
                &ArmillaryHost::Caller::LocalOwner,
                session,
                &ArmillaryCore::id(),
                RunRequest {
                    compactionWindow: None,
                    input: text.into(),
                    attemptOf: None,
                    workflow: None,
                    compaction: None,
                    skill: None,
                    controls: None,
                    attachments: None,
                },
            )
            .await
            .unwrap();
    }
    async fn done(&self, session: &str) -> Value {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let snapshot = self
                    .host
                    .snapshot(&ArmillaryHost::Caller::LocalOwner, session)
                    .await
                    .unwrap();
                let run = snapshot["runs"].as_array().unwrap().last().unwrap();
                assert_ne!(run["state"], "failed", "{run}");
                if run["state"] == "completed" {
                    break snapshot;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }
}
fn evidence(body: &Value) -> Value {
    body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|message| message["content"].as_str())
        .filter_map(|text| serde_json::from_str::<Value>(text).ok())
        .find(|text| text.get("sourceMemory").is_some())
        .unwrap()["sourceMemory"]
        .clone()
}

#[tokio::test]
async fn newSessionUsesOriginalEvidenceWithoutSummariesOrModelMemoryWrite() {
    let fixture = Fixture::new(false).await;
    for _ in 0..2 {
        let session = fixture.session().await;
        fixture
            .start(&session, "What is the relay port 7315?")
            .await;
        let snapshot = fixture.done(&session).await;
        assert_eq!(snapshot["messages"].as_array().unwrap().len(), 2);
        let run = snapshot["runs"].as_array().unwrap().last().unwrap()["id"]
            .as_str()
            .unwrap();
        let pinned = fixture.host.store.runSnapshot(run).await.unwrap();
        assert!(pinned.recipe.compaction.is_none());
        assert!(pinned.recipe.memory.is_none());
        assert!(pinned.memoryContext.is_none());
        assert!(pinned.sourceMemoryContext.is_some());
        assert!(
            snapshot["messages"]
                .as_array()
                .unwrap()
                .iter()
                .all(|item| !item["id"].as_str().unwrap().starts_with("sourceMemory:"))
        );
    }
    let requests = fixture.backend.requests.lock().await;
    assert_eq!(requests.len(), 2);
    for body in requests.iter() {
        let frame = evidence(body);
        assert!(
            frame["items"][0]["evidence"]["content"]
                .as_str()
                .unwrap()
                .contains("7315")
        );
        assert_eq!(frame["items"][0]["evidence"]["actor"], "user");
        assert_eq!(
            frame["context"]["recalls"][0]["sourceWatermark"],
            frame["context"]["recalls"][0]["indexWatermark"]
        );
        assert!(
            body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .all(|message| message["role"] != "system")
        );
    }
    drop(requests);
    fixture.host.stop().await;
}
#[tokio::test]
async fn overflowWindowsCompleteRoundsAndKeepsInitialTaskWithoutMutatingHistory() {
    let fixture = Fixture::new(true).await;
    let session = fixture.session().await;
    let mut first = String::new();
    for index in 0..7 {
        let text = format!("Port 7315 request {index} {}", "x".repeat(1500));
        if index == 0 {
            first = text.clone();
        }
        fixture.start(&session, &text).await;
        fixture.done(&session).await;
    }
    let snapshot = fixture
        .host
        .snapshot(&ArmillaryHost::Caller::LocalOwner, &session)
        .await
        .unwrap();
    assert_eq!(snapshot["messages"].as_array().unwrap().len(), 14);
    let requests = fixture.backend.requests.lock().await;
    let last = requests.last().unwrap();
    let messages = last["messages"].as_array().unwrap();
    assert!(messages.len() < 15);
    assert!(messages.iter().any(|message| message["content"] == first));
    assert!(
        messages.last().unwrap()["content"]
            .as_str()
            .unwrap()
            .contains("request 6")
    );
    assert!(!evidence(last)["items"].as_array().unwrap().is_empty());
    drop(requests);
    fixture.host.stop().await;
}
/// Ordinals of the native continuations a request replays, in wire order.
fn nativeAnswers(body: &Value) -> Vec<u64> {
    body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| item["provider_state"]["answer"].as_u64())
        .collect()
}
#[tokio::test]
async fn overflowSendsNativeContinuationsOfWindowRoundsOnly() {
    let fixture = Fixture::new(true).await;
    let session = fixture.session().await;
    for index in 0..7 {
        fixture
            .start(
                &session,
                // About 1500 estimated tokens at three bytes each.
                &format!("Port 7315 request {index} {}", "x".repeat(4500)),
            )
            .await;
        fixture.done(&session).await;
    }
    let snapshot = fixture
        .host
        .snapshot(&ArmillaryHost::Caller::LocalOwner, &session)
        .await
        .unwrap();
    let stored: Vec<_> = snapshot["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "assistant")
        .collect();
    assert_eq!(stored.len(), 7);
    assert!(
        stored
            .iter()
            .all(|message| message["native"]["replay"] == "exact")
    );
    let requests = fixture.backend.requests.lock().await;
    assert_eq!(requests.len(), 7);
    // History that fits replays every native continuation.
    assert_eq!(nativeAnswers(&requests[2]), [1, 2]);
    // After overflow the one retained round replays its own continuation and
    // the six dropped rounds contribute none.
    let last = requests.last().unwrap();
    assert_eq!(nativeAnswers(last), [6]);
    let assistants: Vec<_> = last["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "assistant")
        .collect();
    assert_eq!(assistants.len(), 1);
    assert_eq!(assistants[0]["content"], "port 7315");
    drop(requests);
    fixture.host.stop().await;
}
#[tokio::test]
async fn withdrawnSourceIsRemovedBeforeTheNextModelTurn() {
    let fixture = Fixture::new(false).await;
    fixture.backend.hold.store(true, Ordering::SeqCst);
    let session = fixture.session().await;
    fixture.start(&session, "Port 7315 two-turn").await;
    tokio::time::timeout(Duration::from_secs(10), fixture.backend.started.notified())
        .await
        .unwrap();
    fixture
        .host
        .deleteMemorySource(
            &fixture.archive,
            "w",
            MemorySourceDelete {
                operationId: "withdraw".into(),
                sourceId: "relay".into(),
                expectedRevision: 1,
            },
        )
        .await
        .unwrap();
    fixture.backend.release.notify_one();
    let snapshot = fixture.done(&session).await;
    assert_eq!(
        snapshot["messages"].as_array().unwrap().last().unwrap()["blocks"][0]["text"],
        "absent"
    );
    let requests = fixture.backend.requests.lock().await;
    assert_eq!(requests.len(), 2);
    assert!(
        !evidence(&requests[0])["items"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let after = evidence(&requests[1]);
    assert!(after["items"].as_array().unwrap().is_empty());
    assert!(after["withheld"].as_u64().unwrap() > 0);
    assert!(
        after["context"]["recalls"][0]["selections"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    drop(requests);
    fixture.host.stop().await;
}

async fn failed(host: &Host, session: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let snapshot = host
                .snapshot(&ArmillaryHost::Caller::LocalOwner, session)
                .await
                .unwrap();
            let run = snapshot["runs"].as_array().unwrap().last().unwrap();
            assert_ne!(run["state"], "completed", "{run}");
            if run["state"] == "failed" {
                break run.clone();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}
#[tokio::test]
async fn unavailableArchiveObeysExplicitErrorOrOmitWithoutFabricatingEvidence() {
    let fixture = Fixture::new(false).await;
    let build = fixture
        .host
        .inspectMemoryIndex(&fixture.archive, "w")
        .await
        .unwrap()
        .unwrap();
    fixture
        .host
        .store
        .invalidateMemoryIndex(build.snapshot.as_ref().unwrap())
        .await
        .unwrap();
    let strict = fixture.session().await;
    fixture.start(&strict, "Port 7315").await;
    let error = failed(&fixture.host, &strict).await;
    assert_eq!(error["error"]["code"], "memory.indexUnavailable");
    assert!(fixture.backend.requests.lock().await.is_empty());
    let mut recipe = fixture.host.config("recipes", "agent", 1).await.unwrap();
    recipe["revision"] = json!(2);
    recipe["sourceMemory"]["bindings"]["project"]["recall"]["onUnavailable"] = json!("omit");
    fixture
        .host
        .publishConfig(&ArmillaryHost::Caller::LocalOwner, "recipes", 1, recipe)
        .await
        .unwrap();
    let session = fixture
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
                    id: "agent".into(),
                    revision: 2,
                }
                .into(),
                workspaceId: "w".into(),
            },
        )
        .await
        .unwrap()
        .id;
    fixture.start(&session, "Port 7315").await;
    fixture.done(&session).await;
    let requests = fixture.backend.requests.lock().await;
    assert_eq!(requests.len(), 1);
    let frame = evidence(&requests[0]);
    assert!(frame["items"].as_array().unwrap().is_empty());
    assert_eq!(frame["context"]["recalls"][0]["state"], "unavailable");
    assert_eq!(
        frame["context"]["recalls"][0]["reason"],
        "memory.indexUnavailable"
    );
    drop(requests);
    fixture.host.stop().await;
}
#[tokio::test]
async fn revokedAclDiscardsPreviouslySelectedContextBeforeNextTurn() {
    let fixture = Fixture::new(false).await;
    let mut recipe = fixture.host.config("recipes", "agent", 1).await.unwrap();
    recipe["revision"] = json!(2);
    recipe["sourceMemory"]["bindings"]["project"]["recall"]["onUnavailable"] = json!("omit");
    fixture
        .host
        .publishConfig(&ArmillaryHost::Caller::LocalOwner, "recipes", 1, recipe)
        .await
        .unwrap();
    let session = fixture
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
                    id: "agent".into(),
                    revision: 2,
                }
                .into(),
                workspaceId: "w".into(),
            },
        )
        .await
        .unwrap()
        .id;
    fixture.backend.hold.store(true, Ordering::SeqCst);
    fixture.start(&session, "Port 7315 two-turn").await;
    tokio::time::timeout(Duration::from_secs(10), fixture.backend.started.notified())
        .await
        .unwrap();
    let mut archive = fixture
        .host
        .config("memoryArchives", "archive", 1)
        .await
        .unwrap();
    archive["revision"] = json!(2);
    archive["workspaceIds"] = json!(["other"]);
    fixture
        .host
        .publishConfig(
            &ArmillaryHost::Caller::LocalOwner,
            "memoryArchives",
            1,
            archive,
        )
        .await
        .unwrap();
    fixture.backend.release.notify_one();
    fixture.done(&session).await;
    let requests = fixture.backend.requests.lock().await;
    assert_eq!(requests.len(), 2);
    let after = evidence(&requests[1]);
    assert!(after["items"].as_array().unwrap().is_empty());
    assert_eq!(after["context"]["recalls"][0]["state"], "unavailable");
    assert!(after["withheld"].as_u64().unwrap() > 0);
    drop(requests);
    fixture.host.stop().await;
}
#[tokio::test]
async fn requiredInputOverflowFailsBeforeAnyModelSampling() {
    let fixture = Fixture::new(true).await;
    let mut binding = fixture.host.config("bindings", "brain", 1).await.unwrap();
    binding["revision"] = json!(2);
    binding["contextTokens"] = json!(1024);
    fixture
        .host
        .publishConfig(&ArmillaryHost::Caller::LocalOwner, "bindings", 1, binding)
        .await
        .unwrap();
    let mut recipe = fixture.host.config("recipes", "agent", 1).await.unwrap();
    recipe["revision"] = json!(2);
    crate::ModelRoutes::single(&fixture.host.store, "brain", 2).await;
    recipe["modelRoute"]["revision"] = json!(2);
    fixture
        .host
        .publishConfig(&ArmillaryHost::Caller::LocalOwner, "recipes", 1, recipe)
        .await
        .unwrap();
    let session = fixture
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
                    id: "agent".into(),
                    revision: 2,
                }
                .into(),
                workspaceId: "w".into(),
            },
        )
        .await
        .unwrap()
        .id;
    fixture.start(&session, "Port 7315").await;
    let error = failed(&fixture.host, &session).await;
    assert_eq!(error["error"]["code"], "model.contextLimit");
    assert!(fixture.backend.requests.lock().await.is_empty());
    fixture.host.stop().await;
}
