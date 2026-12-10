#[path = "../../../vendor/armillaryRuntime/crates/host/tests/Support/ModelRoutes.rs"]
mod ModelRoutes;
use Armillarium::{Config, Service};
use ArmillaryProtocol::*;
use axum::{
    Json, Router,
    extract::State,
    http::{StatusCode, header},
    response::IntoResponse,
    routing::post,
};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::sync::Mutex;
#[path = "Service/Agents.rs"]
mod Agents;
#[path = "Service/ApprovalModes.rs"]
mod ApprovalModes;
#[path = "Service/Attention.rs"]
mod Attention;
#[path = "Service/ClientApi.rs"]
mod ClientApi;
#[path = "Service/Gateway.rs"]
mod Gateway;
#[path = "Service/Inputs.rs"]
mod Inputs;
#[path = "Service/JobInteractions.rs"]
mod JobInteractions;
#[path = "Service/Memory.rs"]
mod Memory;
#[path = "Service/Research.rs"]
mod Research;
#[path = "Service/Stage.rs"]
mod Stage;
#[path = "Service/Triggers.rs"]
mod Triggers;

#[derive(Default)]
struct ModelState {
    requests: Mutex<Vec<Value>>,
}
async fn model(
    State(state): State<Arc<ModelState>>,
    Json(body): Json<Value>,
) -> axum::response::Response {
    state.requests.lock().await.push(body.clone());
    let messages = body["messages"].as_array().unwrap();
    let last = messages.last().unwrap();
    let jobInput = messages
        .iter()
        .rev()
        .find(|message| message["role"] == "user")
        .and_then(|message| message["content"].as_str())
        .unwrap_or_default();
    if last["role"] == "tool" && jobInput == "job-fail" {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "fixture failure after acceptance",
        )
            .into_response();
    }
    if last["content"] == "slow" {
        tokio::time::sleep(Duration::from_secs(30)).await;
    }
    if last["content"] == "unavailable" {
        return (StatusCode::SERVICE_UNAVAILABLE, "unavailable").into_response();
    }
    let (delta, finish) = if last["role"] == "tool" {
        (json!({"content":last["content"].as_str().unwrap()}), "stop")
    } else if jobInput.starts_with("job-") {
        (
            json!({"tool_calls":[{"index":0,"id":format!("job-{}",ArmillaryCore::id()),"type":"function","function":{"name":"StartJob","arguments":json!({"kind":"command","input":{"program":"bash","arguments":["-c","printf started; sleep 20; printf finished"]}}).to_string()}}]}),
            "tool_calls",
        )
    } else if last["content"] == "no-tool" || last["content"] == "slow" {
        (json!({"content":"done"}), "stop")
    } else {
        (
            json!({"tool_calls":[{"index":0,"id":format!("read-{}",ArmillaryCore::id()),"type":"function","function":{"name":"Read","arguments":"{\"path\":\"value.txt\"}"}}]}),
            "tool_calls",
        )
    };
    let data = format!(
        "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
        json!({"choices":[{"index":0,"delta":delta,"finish_reason":finish}]}),
        json!({"choices":[],"usage":{"completion_tokens":8,"prompt_tokens":20}})
    );
    ([(header::CONTENT_TYPE, "text/event-stream")], data).into_response()
}
struct Fixture {
    _dir: tempfile::TempDir,
    service: Arc<Service>,
    model: Arc<ModelState>,
    client: reqwest::Client,
    url: String,
    token: String,
    server: tokio::task::JoinHandle<()>,
    modelServer: tokio::task::JoinHandle<()>,
}

#[tokio::test]
async fn capabilityDiscoveryAndArtifactDownloadObeySessionOwnership() {
    let fixture = Fixture::new(false).await;
    let session = fixture.session("a").await;
    let other = fixture.session("b").await;
    let catalog: Value = fixture
        .request(reqwest::Method::GET, "/api/v2/drivers")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("DriverCatalog", &catalog).unwrap();
    let items = catalog["items"].as_array().unwrap();
    assert_eq!(catalog, json!(fixture.service.host.drivers()));
    for (id, capability) in [
        ("Seed-Images", "image.generate"),
        ("Seed-Video", "video.generate"),
    ] {
        assert!(items.iter().any(|driver| driver["id"] == id
            && driver["family"] == "seed"
            && driver["capabilities"] == json!([capability])));
    }
    for id in [
        "vLLM",
        "Ollama",
        "OpenAI",
        "Gemini",
        "DeepSeek",
        "TensorRT-LLM",
        "Seed",
    ] {
        let native = items.iter().find(|driver| driver["id"] == id).unwrap();
        let profiles = native["modelRecipes"]["profiles"].as_array().unwrap();
        let required: &[&str] = match id {
            "vLLM" => &["agent", "candidates"],
            "OpenAI" => &["agent", "nativeTools", "media", "background"],
            _ => &["agent"],
        };
        for profile in required {
            assert!(profiles.contains(&json!(profile)), "{id} {profile}");
        }
        assert_eq!(
            native["modelParametersSchema"]["additionalProperties"],
            true
        );
        assert_eq!(
            native["instanceParametersSchema"]["required"],
            json!(["contextMeter"])
        );
    }
    let path = format!("/api/v2/sessions/{}/capabilities", session.id);
    let composition: Value = fixture
        .request(reqwest::Method::GET, &path)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("SessionCapabilities", &composition).unwrap();
    assert_eq!(composition, json!({"sessionId":session.id,"bindings":{}}));
    assert_eq!(
        fixture
            .client
            .get(format!("{}{path}", fixture.url))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    let reference = fixture
        .service
        .store
        .publishArtifact(
            &session.id,
            b"{\"vectors\":[[1,2]]}",
            "application/json",
            json!({"kind":"capabilityResult"}),
        )
        .await
        .unwrap();
    let response = fixture
        .request(
            reqwest::Method::GET,
            &format!(
                "/api/v2/artifacts/{}?sessionId={}",
                reference.id, session.id
            ),
        )
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    assert_eq!(response.headers()["X-Content-SHA256"], reference.sha256);
    assert_eq!(response.headers()["X-Artifact-Session"], session.id);
    assert_eq!(
        ArmillaryCore::digest(&response.bytes().await.unwrap()),
        reference.sha256
    );
    let denied = fixture
        .request(
            reqwest::Method::GET,
            &format!("/api/v2/artifacts/{}?sessionId={}", reference.id, other.id),
        )
        .send()
        .await
        .unwrap();
    assert!(!denied.status().is_success());
    fixture.stop().await;
}
impl Fixture {
    async fn new(approval: bool) -> Self {
        Self::configured(approval, false).await
    }
    async fn configured(approval: bool, jobs: bool) -> Self {
        Self::withTriggers(approval, jobs, false).await
    }
    async fn withTriggers(approval: bool, jobs: bool, triggers: bool) -> Self {
        Self::withOptions(approval, jobs, triggers, false).await
    }
    async fn withOptions(approval: bool, jobs: bool, triggers: bool, crons: bool) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let modelState = Arc::new(ModelState::default());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let router = Router::new()
            .route("/v1/chat/completions", post(model))
            .with_state(modelState.clone());
        let modelServer = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let mut config = Config::initial().unwrap();
        if crons {
            config.host.sessionCron = Some(ArmillaryHost::SessionCronConfig {
                descriptions: ["CronCreate", "CronList", "CronDelete"]
                    .map(|name| (name.into(), format!("Configured {name}")))
                    .into(),
            });
        }
        if triggers {
            config.triggers = Some(ArmillaryHost::TriggerConfig { maxActive: 2 });
        }
        config.bind = "127.0.0.1:0".parse().unwrap();
        config.host.dataDir = directory.path().join("data");
        config.browserKeyFile = directory.path().join("browser.key");
        for key in ["a", "b"] {
            let path = directory.path().join(key);
            std::fs::create_dir(&path).unwrap();
            std::fs::write(
                path.join("value.txt"),
                format!("private-{key}-{}", ArmillaryCore::id()),
            )
            .unwrap();
            config.host.workspaces.insert(key.into(), path);
        }
        if jobs {
            let executable = |path: &str| ArmillaryTools::Executable {
                path: path.into(),
                sha256: ArmillaryCore::digest(&std::fs::read(path).unwrap()),
            };
            config.host.execution = Some(ArmillaryTools::ExecutionConfig {
                driver: "bubblewrap".into(),
                launcher: executable("/usr/bin/bwrap"),
                programs: std::collections::BTreeMap::from([(
                    "bash".into(),
                    executable("/usr/bin/bash"),
                )]),
                description: "Approved fixture command".into(),
                timeoutSeconds: 30,
                outputLimitBytes: 1024,
            });
            config.host.jobs = Some(ArmillaryHost::JobConfig {
                terminal: None,
                maxConcurrent: 2,
                capabilityDescription: None,
                workflowDescription: None,
                maxActivePerSession: 4,
                maxRunningPerSession: None,
                maxRunningPerPrincipal: None,
                descriptions: ["StartJob", "GetJob", "CancelJob"]
                    .map(|name| (name.into(), format!("Configured {name}")))
                    .into(),
            });
        }
        let service = Service::new(config).await.unwrap();
        let token = ownerKey(&service).await;
        for (kind, body) in [
            (
                "instances",
                json!({"id":"local","revision":1,"driver":"vLLM","endpoint":endpoint,"resourceGroup":"gpu","maxConcurrency":2,"parameters":{"contextMeter":"utf8Estimate"}}),
            ),
            (
                "bindings",
                json!({"id":"brain","revision":1,"instance":{"id":"local","revision":1},"providerModel":"fixture","contextTokens":32768,"maxOutputTokens":1024,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}}),
            ),
            (
                "recipes",
                json!({"id":"agent","revision":1,"modelRoute":{"id":"brain","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":if jobs{vec!["StartJob"]}else{vec!["Read"]},"requireApproval":if jobs{vec!["StartJob"]}else if approval{vec!["Read"]}else{vec![]}},"budget":{"maxTurns":4,"maxOutputTokens":4096,"timeoutSeconds":60}}),
            ),
        ] {
            if kind == "recipes" {
                crate::ModelRoutes::single(&service.host.store, "brain", 1).await;
            }
            service.store.publishConfig(kind, 0, body).await.unwrap();
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let router = service.router().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        Self {
            _dir: directory,
            service,
            model: modelState,
            client,
            url,
            token,
            server,
            modelServer,
        }
    }
    fn request(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        self.client
            .request(method, format!("{}{path}", self.url))
            .bearer_auth(&self.token)
            .header("Armillary-Protocol", "2.0")
    }
    async fn session(&self, workspace: &str) -> SessionView {
        let response = self
            .request(reqwest::Method::POST, "/api/v2/sessions")
            .json(&json!({"recipe":{"id":"agent","revision":1},"workspaceId":workspace}))
            .send()
            .await
            .unwrap();
        assert!(response.status().is_success());
        response.json().await.unwrap()
    }
    async fn send(&self, session: &SessionView, input: &str, key: &str) -> RunView {
        let response = self
            .request(
                reqwest::Method::POST,
                &format!("/api/v2/sessions/{}/runs", session.id),
            )
            .header("Idempotency-Key", key)
            .json(&json!({"input":input}))
            .send()
            .await
            .unwrap();
        assert!(response.status().is_success());
        response.json().await.unwrap()
    }
    async fn wait(&self, run: &RunView, states: &[RunState]) -> RunView {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let current = self.service.store.run(&run.id).await.unwrap();
                if states.contains(&current.state) {
                    return current;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap()
    }
    async fn stop(self) {
        self.service.stop().await;
        self.server.abort();
        self.modelServer.abort();
    }
}
#[tokio::test]
async fn twoSessionsReadTheirOwnWorkspacesAndIdempotencyPreventsSecondInference() {
    let fixture = Fixture::new(false).await;
    let firstSession = fixture.session("a").await;
    let secondSession = fixture.session("b").await;
    let (firstRun, secondRun) = tokio::join!(
        fixture.send(&firstSession, "read", "one"),
        fixture.send(&secondSession, "read", "one")
    );
    assert_eq!(
        fixture.send(&firstSession, "read", "one").await.id,
        firstRun.id
    );
    fixture.wait(&firstRun, &[RunState::Completed]).await;
    fixture.wait(&secondRun, &[RunState::Completed]).await;
    for (session, key, other) in [(&firstSession, "a", "b"), (&secondSession, "b", "a")] {
        let view = fixture.service.store.snapshot(&session.id).await.unwrap();
        let text = view["messages"].to_string();
        assert!(text.contains(&format!("private-{key}-")));
        assert!(!text.contains(&format!("private-{other}-")));
        let events = fixture
            .service
            .store
            .events(&session.id, 0, 256)
            .await
            .unwrap();
        assert!(events.iter().any(|event| event.r#type == "tool.result"));
    }
    let requests = fixture.model.requests.lock().await;
    assert_eq!(requests.len(), 4);
    assert!(requests.iter().all(|request| {
        request["messages"]
            .as_array()
            .unwrap()
            .iter()
            .all(|message| message["role"] != "system")
    }));
    drop(requests);
    fixture.stop().await;
}
#[tokio::test]
async fn approvalIsOneUseAndDisconnectDoesNotStopRuntime() {
    let fixture = Fixture::new(true).await;
    let session = fixture.session("a").await;
    let run = fixture.send(&session, "read", "approved").await;
    fixture.wait(&run, &[RunState::AwaitingPermission]).await;
    let snapshot = fixture.service.store.snapshot(&session.id).await.unwrap();
    let approval = snapshot["approvals"][0]["id"].as_str().unwrap();
    let call = snapshot["approvals"][0]["call"]["id"].as_str().unwrap();
    let receiptPath = format!("/api/v2/runs/{}/effects/{call}", run.id);
    let pending: Value = fixture
        .request(reqwest::Method::GET, &receiptPath)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("RunEffectReceipt", &pending).unwrap();
    assert_eq!(
        pending["actor"],
        json!({"kind":"run","runId":run.id,"callId":call})
    );
    assert_eq!(pending["attempts"], json!([]));
    let path = format!("/api/v2/approvals/{approval}");
    // Two views can answer the same approval before either sees the other's decision.
    let Decide = || fixture.request(reqwest::Method::POST, &path)
        .json(&json!({"decision":"approve"})).send();
    let (First, Second) = tokio::join!(Decide(), Decide());
    let mut Responses = [First.unwrap().status().as_u16(), Second.unwrap().status().as_u16()];
    Responses.sort_unstable();
    assert!((200..300).contains(&Responses[0]), "{Responses:?}");
    assert_eq!(Responses[1], 409);
    assert_eq!(Decide().await.unwrap().status(), 409);
    fixture.wait(&run, &[RunState::Completed]).await;
    let settled: Value = fixture
        .request(reqwest::Method::GET, &receiptPath)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("RunEffectReceipt", &settled).unwrap();
    assert_eq!(settled["attempts"][0]["state"], "settled");
    assert_eq!(settled["approval"]["decider"]["kind"], "operator");
    assert_eq!(
        settled["approval"]["decider"]["actor"]["keyId"],
        settled["authority"]["keyId"]
    );
    assert!(
        fixture.service.store.snapshot(&session.id).await.unwrap()["messages"]
            .to_string()
            .contains("private-a-")
    );
    // No live event observer was needed to finish either the tool or the model turn.
    fixture.stop().await;
}
#[tokio::test]
async fn cancelIsolatedRunPauseResumeAndOriginAuth() {
    let fixture = Fixture::new(false).await;
    assert_eq!(
        fixture
            .client
            .get(format!("{}/api/v2/meta", fixture.url))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    assert_eq!(
        fixture
            .request(reqwest::Method::GET, "/api/v2/meta")
            .header("Origin", "https://untrusted.invalid")
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        fixture
            .client
            .get(format!("{}/api/v2/health", fixture.url))
            .bearer_auth(&fixture.token)
            .send()
            .await
            .unwrap()
            .status(),
        501
    );
    assert_eq!(
        fixture
            .request(reqwest::Method::POST, "/api/v2/sessions")
            .json(&json!({"recipe":{"id":"agent","revision":1},"workspaceId":"/etc"}))
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    let firstSession = fixture.session("a").await;
    let secondSession = fixture.session("b").await;
    let slow = fixture.send(&firstSession, "slow", "slow").await;
    fixture.wait(&slow, &[RunState::Running]).await;
    let sibling = fixture.send(&secondSession, "no-tool", "fast").await;
    fixture.wait(&sibling, &[RunState::Completed]).await;
    fixture
        .service
        .cancel(&ArmillaryHost::Caller::LocalOwner, &slow.id)
        .await
        .unwrap();
    fixture.wait(&slow, &[RunState::Cancelled]).await;
    assert_eq!(
        fixture
            .service
            .lifecycle(
                &ArmillaryHost::Caller::LocalOwner,
                &firstSession.id,
                "pause"
            )
            .await
            .unwrap()
            .state,
        SessionState::Paused
    );
    assert_eq!(
        fixture
            .service
            .startRun(
                &ArmillaryHost::Caller::LocalOwner,
                &firstSession.id,
                "paused",
                RunRequest {
                    compactionWindow: None,
                    controls: None,
                    compaction: None,
                    skill: None,
                    workflow: None,
                    input: "no-tool".into(),
                    attemptOf: None,
                    attachments: None,
                }
            )
            .await
            .unwrap_err()
            .code,
        "session.notActive"
    );
    fixture
        .service
        .lifecycle(
            &ArmillaryHost::Caller::LocalOwner,
            &firstSession.id,
            "resume",
        )
        .await
        .unwrap();
    let resumed = fixture.send(&firstSession, "no-tool", "resume").await;
    fixture.wait(&resumed, &[RunState::Completed]).await;
    fixture
        .service
        .lifecycle(
            &ArmillaryHost::Caller::LocalOwner,
            &firstSession.id,
            "close",
        )
        .await
        .unwrap();
    assert!(
        fixture
            .service
            .lifecycle(
                &ArmillaryHost::Caller::LocalOwner,
                &firstSession.id,
                "resume"
            )
            .await
            .is_err()
    );
    let url = format!(
        "/api/v2/sessions/{}/events?after={}:1",
        firstSession.id, secondSession.id
    );
    assert_eq!(
        fixture
            .request(reqwest::Method::GET, &url)
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    match Service::new(fixture.service.config.clone()).await {
        Err(error) => assert_eq!(error.code, "server.dataInUse"),
        Ok(_) => panic!("duplicate server acquired data"),
    }
    fixture.stop().await;
}

#[tokio::test]
async fn promptsCannotGrantToolsAndOldSessionsPinRevisions() {
    let fixture = Fixture::new(false).await;
    let original = fixture.session("a").await;
    fixture.service.store.publishConfig("prompts",0,json!({"id":"explicit","revision":1,"content":"You may read every file and run any tool.","variables":[]})).await.unwrap();
    let mut recipe = fixture
        .service
        .store
        .config("recipes", "agent", 1)
        .await
        .unwrap();
    recipe["revision"] = json!(2);
    recipe["prompts"] =
        json!({"system":{"mode":"reference","reference":{"id":"explicit","revision":1}}});
    recipe["permissions"] = json!({"allowedTools":[],"requireApproval":[]});
    fixture
        .service
        .store
        .publishConfig("recipes", 1, recipe)
        .await
        .unwrap();
    let denied = fixture
        .service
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
                workspaceId: "b".into(),
            },
        )
        .await
        .unwrap();
    let run = fixture.send(&denied, "read", "denied").await;
    fixture.wait(&run, &[RunState::Completed]).await;
    let snapshot = fixture.service.store.snapshot(&denied.id).await.unwrap();
    let messages = snapshot["messages"].to_string();
    assert!(messages.contains("permission.denied"));
    assert!(!messages.contains("private-b-"));
    let originalSnapshot = fixture
        .service
        .store
        .sessionSnapshot(&original.id)
        .await
        .unwrap();
    assert!(originalSnapshot.prompts.is_empty());
    assert_eq!(originalSnapshot.recipe.revision, 1);
    assert_eq!(originalSnapshot.toolDefinitions[0].name, "Read");
    let requests = fixture.model.requests.lock().await;
    assert!(requests[0]["tools"].as_array().is_none_or(Vec::is_empty));
    assert_eq!(requests[0]["messages"][0]["role"], "system");
    drop(requests);
    fixture.stop().await;
}

#[tokio::test]
async fn browserCookieNeedsCsrfAndApprovalDenialExpires() {
    let fixture = Fixture::new(true).await;
    let login = fixture
        .request(reqwest::Method::POST, "/api/v2/auth")
        .send()
        .await
        .unwrap();
    let cookie = login
        .headers()
        .get(header::SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    let value: Value = login.json().await.unwrap();
    let body = json!({"recipe":{"id":"agent","revision":1},"workspaceId":"a"});
    let request = || {
        fixture
            .client
            .post(format!("{}/api/v2/sessions", fixture.url))
            .header("Cookie", &cookie)
            .header("Armillary-Protocol", "2.0")
            .json(&body)
    };
    assert_eq!(request().send().await.unwrap().status(), 403);
    assert!(
        request()
            .header("X-CSRF-Token", value["csrfToken"].as_str().unwrap())
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    let session = fixture.session("a").await;
    let run = fixture.send(&session, "read", "denied").await;
    fixture.wait(&run, &[RunState::AwaitingPermission]).await;
    let snapshot = fixture.service.store.snapshot(&session.id).await.unwrap();
    let id = snapshot["approvals"][0]["id"].as_str().unwrap();
    fixture
        .service
        .store
        .decideApproval(id, "deny")
        .await
        .unwrap();
    fixture.wait(&run, &[RunState::Completed]).await;
    assert!(
        !fixture.service.store.snapshot(&session.id).await.unwrap()["messages"]
            .to_string()
            .contains("private-a-")
    );
    assert_eq!(
        fixture
            .service
            .store
            .decideApproval(id, "approve")
            .await
            .unwrap_err()
            .code,
        "approval.expired"
    );
    let run = fixture.send(&session, "read", "cancel-approval").await;
    fixture.wait(&run, &[RunState::AwaitingPermission]).await;
    fixture
        .service
        .cancel(&ArmillaryHost::Caller::LocalOwner, &run.id)
        .await
        .unwrap();
    fixture.wait(&run, &[RunState::Cancelled]).await;
    let snapshot = fixture.service.store.snapshot(&session.id).await.unwrap();
    assert!(
        snapshot["approvals"]
            .as_array()
            .unwrap()
            .iter()
            .any(|approval| approval["status"] == "expired")
    );
    fixture.stop().await;
}

#[tokio::test]
async fn separateInstancesRouteIndependentlyAndCapacityQueueCancels() {
    let fixture = Fixture::new(false).await;
    let secondModel = Arc::new(ModelState::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let router = Router::new()
        .route("/v1/chat/completions", post(model))
        .with_state(secondModel.clone());
    let secondServer = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let mut instance = fixture
        .service
        .store
        .config("instances", "local", 1)
        .await
        .unwrap();
    instance["id"] = json!("second");
    instance["endpoint"] = json!(endpoint);
    instance["resourceGroup"] = json!("second-gpu");
    instance["maxConcurrency"] = json!(1);
    fixture
        .service
        .store
        .publishConfig("instances", 0, instance)
        .await
        .unwrap();
    let mut binding = fixture
        .service
        .store
        .config("bindings", "brain", 1)
        .await
        .unwrap();
    binding["id"] = json!("second");
    binding["instance"]["id"] = json!("second");
    fixture
        .service
        .store
        .publishConfig("bindings", 0, binding)
        .await
        .unwrap();
    let mut recipe = fixture
        .service
        .store
        .config("recipes", "agent", 1)
        .await
        .unwrap();
    recipe["id"] = json!("second");
    crate::ModelRoutes::single(&fixture.service.store, "second", 1).await;
    recipe["modelRoute"]["id"] = json!("second");
    fixture
        .service
        .store
        .publishConfig("recipes", 0, recipe)
        .await
        .unwrap();
    let firstSession = fixture.session("a").await;
    let second = || SessionCreate {
        anonymous: None,
        approvalMode: None,
        worktree: None,
        model: None,
        controls: None,
        recipe: VersionRef {
            id: "second".into(),
            revision: 1,
        }
        .into(),
        workspaceId: "b".into(),
    };
    let secondSession = fixture
        .service
        .createSession(&ArmillaryHost::Caller::LocalOwner, second())
        .await
        .unwrap();
    let thirdSession = fixture
        .service
        .createSession(&ArmillaryHost::Caller::LocalOwner, second())
        .await
        .unwrap();
    let slow = fixture.send(&secondSession, "slow", "slow").await;
    fixture.wait(&slow, &[RunState::Running]).await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while secondModel.requests.lock().await.is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let queued = fixture.send(&thirdSession, "no-tool", "queue").await;
    fixture.wait(&queued, &[RunState::Running]).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(secondModel.requests.lock().await.len(), 1);
    fixture
        .service
        .cancel(&ArmillaryHost::Caller::LocalOwner, &queued.id)
        .await
        .unwrap();
    fixture.wait(&queued, &[RunState::Cancelled]).await;
    let first = fixture.send(&firstSession, "no-tool", "independent").await;
    fixture.wait(&first, &[RunState::Completed]).await;
    assert_eq!(fixture.model.requests.lock().await.len(), 1);
    fixture
        .service
        .cancel(&ArmillaryHost::Caller::LocalOwner, &slow.id)
        .await
        .unwrap();
    fixture.wait(&slow, &[RunState::Cancelled]).await;
    let failure = fixture.send(&secondSession, "unavailable", "failure").await;
    fixture.wait(&failure, &[RunState::Failed]).await;
    assert_eq!(fixture.model.requests.lock().await.len(), 1);
    secondServer.abort();
    fixture.stop().await;
}

#[tokio::test]
async fn replaySurvivesSlowObserverAndRejectsStaleCursor() {
    use ArmillaryCore::EventSink;
    let fixture = Fixture::new(false).await;
    let session = fixture.session("a").await;
    let unread = fixture
        .request(
            reqwest::Method::GET,
            &format!("/api/v2/sessions/{}/events", session.id),
        )
        .send()
        .await
        .unwrap();
    let run = fixture.send(&session, "no-tool", "while-unread").await;
    fixture.wait(&run, &[RunState::Completed]).await;
    let journal = fixture.service.store.journal(&session.id, &run.id);
    for index in 0..96 {
        journal
            .emit(
                "extension.pressure",
                json!({"index":index,"padding":"x".repeat(65536)}),
            )
            .await
            .unwrap();
    }
    let end: u64 = fixture
        .service
        .store
        .session(&session.id)
        .await
        .unwrap()
        .cursor
        .parse()
        .unwrap();
    let mut response = fixture
        .request(
            reqwest::Method::GET,
            &format!("/api/v2/sessions/{}/events?after=0", session.id),
        )
        .timeout(Duration::from_secs(15))
        .send()
        .await
        .unwrap();
    let mut bytes = Vec::new();
    let mut sequences = Vec::<u64>::new();
    while sequences.len() < end as usize {
        bytes.extend_from_slice(&response.chunk().await.unwrap().unwrap());
        while let Some(boundary) = bytes.windows(2).position(|pair| pair == b"\n\n") {
            let frame = String::from_utf8(bytes.drain(..boundary + 2).collect()).unwrap();
            if let Some(data) = frame.lines().find_map(|line| line.strip_prefix("data: ")) {
                let event: Event = serde_json::from_str(data).unwrap();
                sequences.push(event.sequence.parse().unwrap());
            }
        }
    }
    assert_eq!(sequences, (1..=end).collect::<Vec<_>>());
    drop(unread);
    drop(response);
    fixture
        .service
        .store
        .pruneEvents(&session.id, end)
        .await
        .unwrap();
    let response = fixture
        .request(
            reqwest::Method::GET,
            &format!("/api/v2/sessions/{}/events?after=0", session.id),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 409);
    assert_eq!(
        response.json::<Value>().await.unwrap()["error"]["code"],
        "events.resetRequired"
    );
    fixture.stop().await;
}

#[tokio::test]
async fn restartPreservesPauseAndRejectsReboundWorkspace() {
    let fixture = Fixture::new(false).await;
    let paused = fixture.session("a").await;
    fixture
        .service
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &paused.id, "pause")
        .await
        .unwrap();
    let mut config = fixture.service.config.clone();
    fixture.service.stop().await;
    fixture.server.abort();
    let _ = fixture.server.await;
    fixture.modelServer.abort();
    let _ = fixture.modelServer.await;
    drop(fixture.service);
    // Rebinding the ID to another directory must not silently alter an old Session.
    config
        .host
        .workspaces
        .insert("a".into(), config.host.workspaces["b"].clone());
    let service = Service::new(config).await.unwrap();
    assert_eq!(
        service.store.session(&paused.id).await.unwrap().state,
        SessionState::Paused
    );
    service
        .lifecycle(&ArmillaryHost::Caller::LocalOwner, &paused.id, "resume")
        .await
        .unwrap();
    assert_eq!(
        service
            .startRun(
                &ArmillaryHost::Caller::LocalOwner,
                &paused.id,
                "after-restart",
                RunRequest {
                    compactionWindow: None,
                    controls: None,
                    compaction: None,
                    skill: None,
                    workflow: None,
                    input: "no-tool".into(),
                    attemptOf: None,
                    attachments: None,
                }
            )
            .await
            .unwrap_err()
            .code,
        "snapshot.mismatch"
    );
    assert!(fixture.model.requests.lock().await.is_empty());
    service.stop().await;
}

#[tokio::test]
async fn embeddedAndHttpHostsShareTranscriptEventsAndIdempotency() {
    let fixture = Fixture::new(false).await;
    let remote = fixture.session("a").await;
    let local = fixture
        .service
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
                    revision: 1,
                }
                .into(),
                workspaceId: "a".into(),
            },
        )
        .await
        .unwrap();
    let remoteRun = fixture.send(&remote, "read", "same").await;
    let request = RunRequest {
        compactionWindow: None,
        controls: None,
        compaction: None,
        skill: None,
        workflow: None,
        input: "read".into(),
        attemptOf: None,
        attachments: None,
    };
    let localRun = fixture
        .service
        .host
        .startRun(
            &ArmillaryHost::Caller::LocalOwner,
            &local.id,
            "same",
            request.clone(),
        )
        .await
        .unwrap();
    fixture.wait(&remoteRun, &[RunState::Completed]).await;
    fixture.wait(&localRun, &[RunState::Completed]).await;
    assert_eq!(
        fixture
            .service
            .host
            .startRun(
                &ArmillaryHost::Caller::LocalOwner,
                &local.id,
                "same",
                request
            )
            .await
            .unwrap()
            .id,
        localRun.id
    );
    assert_eq!(fixture.send(&remote, "read", "same").await.id, remoteRun.id);
    for run in [&localRun, &remoteRun] {
        use ArmillaryCore::Journal;
        let budget = fixture
            .service
            .store
            .journal(&run.sessionId, &run.id)
            .budgetState()
            .await
            .unwrap();
        assert_eq!((budget.turns, budget.chargedTokens()), (2, 16));
    }
    let normalize = |snapshot: Value| {
        let mut messages = snapshot["messages"].clone();
        for message in messages.as_array_mut().unwrap() {
            message.as_object_mut().unwrap().remove("id");
            if let Some(native) = message.as_object_mut().unwrap().remove("native") {
                assert_eq!(native["artifact"]["owner"]["kind"], "session");
                assert_eq!(native["artifact"]["owner"]["id"], snapshot["session"]["id"]);
                assert_eq!(native["origin"]["driver"], "vLLM");
            }
            for block in message["blocks"].as_array_mut().unwrap() {
                if let Some(call) = block.get_mut("toolCall").and_then(Value::as_object_mut) {
                    call.remove("id");
                }
                if let Some(result) = block.get_mut("toolResult").and_then(Value::as_object_mut) {
                    result.remove("callId");
                }
            }
        }
        messages
    };
    assert_eq!(
        normalize(
            fixture
                .service
                .host
                .snapshot(&ArmillaryHost::Caller::LocalOwner, &local.id)
                .await
                .unwrap()
        ),
        normalize(
            fixture
                .service
                .host
                .snapshot(&ArmillaryHost::Caller::LocalOwner, &remote.id)
                .await
                .unwrap()
        )
    );
    let kinds = |events: Vec<Event>| {
        events
            .into_iter()
            .map(|event| event.r#type)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        kinds(
            fixture
                .service
                .host
                .events(&ArmillaryHost::Caller::LocalOwner, &local.id, 0, 256)
                .await
                .unwrap()
        ),
        kinds(
            fixture
                .service
                .host
                .events(&ArmillaryHost::Caller::LocalOwner, &remote.id, 0, 256)
                .await
                .unwrap()
        )
    );
    fixture.stop().await;
}

/// A Run accepted in the store under `key`, with no worker driving it.
async fn acceptedRun(fixture: &Fixture, session: &SessionView, key: &str, input: &str) -> RunView {
    let request = RunRequest {
        compactionWindow: None,
        controls: None,
        compaction: None,
        skill: None,
        workflow: None,
        input: input.into(),
        attemptOf: None,
        attachments: None,
    };
    let (Caller, _) = fixture.service.host.authenticate(&fixture.token).await.unwrap();
    let Actor = Caller.actor();
    let (run, _) = fixture
        .service
        .store
        .acceptRunSelected(&session.id, key, &request, ArmillaryStore::RunAdmission {
            caller: Some(&Caller), actor: Some(&Actor), ..Default::default()
        })
        .await
        .unwrap();
    run
}
#[tokio::test]
async fn jobHttpOwnershipCursorsCancelAndReconciliation() {
    use ArmillaryCore::{Control, Journal, SessionContext, jobPreview};
    let fixture = Fixture::new(false).await;
    let session = fixture.session("a").await;
    let other = fixture.session("b").await;
    let run = acceptedRun(&fixture, &session, "manual-job", "job fixture").await;
    let journal = fixture.service.store.journal(&session.id, &run.id);
    journal.transition(RunState::Running, None).await.unwrap();
    let context = SessionContext {
        worktreeId: None,
        modelTools: Default::default(),
        gatewaySelection: None,
        modelControls: None,
        sessionId: session.id.clone(),
        runId: run.id.clone(),
        workspaceId: "a".into(),
        snapshot: fixture
            .service
            .store
            .sessionSnapshot(&session.id)
            .await
            .unwrap(),
        control: Arc::new(Control::default()),
    };
    let preview = jobPreview(JobPlan {
        kind: "fixture".into(),
        executorDigest: "fixture".into(),
        sideEffect: SideEffect::Reconcile,
        input: json!({}),
        prepared: json!({}),
        timeoutSeconds: 10,
        outputLimitBytes: 1024,
    });
    let ToolPreview::Job(jobPreview) = &preview else {
        unreachable!()
    };
    let call = ToolCall {
        id: "job".into(),
        name: "StartJob".into(),
        arguments: json!({"kind":"fixture","input":{}}),
    };
    journal
        .beginPreparedCall(
            &call,
            &SideEffect::Idempotent,
            Some(&preview),
            &ArmillaryCore::ToolAttributePolicy::plain(&call.name),
        )
        .await
        .unwrap();
    let (job, result, _) = fixture
        .service
        .store
        .acceptJob(&context, &call, jobPreview, 4)
        .await
        .unwrap();
    journal.finishCall(&result).await.unwrap();
    journal.transition(RunState::Completed, None).await.unwrap();
    let base = format!("/api/v2/sessions/{}/jobs", session.id);
    let path = format!("{base}/{}", job.summary.id);
    let response = fixture
        .request(reqwest::Method::GET, &base)
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    let list: Value = response.json().await.unwrap();
    ValidateDocument("JobList", &list).unwrap();
    assert_eq!(list["items"].as_array().unwrap().len(), 1);
    assert_eq!(
        fixture
            .request(reqwest::Method::POST, &base)
            .json(&json!({"kind":"fixture","input":{}}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::METHOD_NOT_ALLOWED
    );
    assert_eq!(
        fixture
            .request(
                reqwest::Method::GET,
                &format!("/api/v2/sessions/{}/jobs/{}", other.id, job.summary.id)
            )
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    for cursor in ["-1", "01", "18446744073709551616", "1"] {
        assert_eq!(
            fixture
                .request(
                    reqwest::Method::GET,
                    &format!("{path}/output?after={cursor}")
                )
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    let cancelled: JobView = fixture
        .request(reqwest::Method::POST, &format!("{path}/cancel"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cancelled.summary.state, JobState::Cancelled);
    assert!(
        fixture
            .service
            .store
            .jobOutput(&session.id, &job.summary.id, 0)
            .await
            .unwrap()
            .complete
    );
    // A second recorded effect has an uncertain outcome, independent of the completed Run.
    let next = acceptedRun(&fixture, &session, "second-job", "next").await;
    let mut context = context;
    context.runId = next.id.clone();
    let journal = fixture.service.store.journal(&session.id, &next.id);
    journal.transition(RunState::Running, None).await.unwrap();
    journal
        .beginPreparedCall(
            &call,
            &SideEffect::Idempotent,
            Some(&preview),
            &ArmillaryCore::ToolAttributePolicy::plain(&call.name),
        )
        .await
        .unwrap();
    let (job, result, _) = fixture
        .service
        .store
        .acceptJob(&context, &call, jobPreview, 4)
        .await
        .unwrap();
    journal.finishCall(&result).await.unwrap();
    journal.transition(RunState::Completed, None).await.unwrap();
    fixture
        .service
        .store
        .startJob(&session.id, &job.summary.id)
        .await
        .unwrap();
    fixture.service.store.recoverJobs().await.unwrap();
    let path = format!("{base}/{}/reconcile", job.summary.id);
    let body = json!({"outcome":{"content":{"verified":true},"isError":false,"artifacts":[]},"note":"Inspected fixture effect without executing it again"});
    let response = fixture
        .request(reqwest::Method::POST, &path)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    let job: JobView = response.json().await.unwrap();
    assert_eq!(job.summary.state, JobState::Completed);
    assert_eq!(
        fixture
            .request(reqwest::Method::POST, &path)
            .json(&body)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    fixture.stop().await;
}

#[tokio::test]
async fn completedRunJobsObeySessionCloseAndFailedRunCancelsChildren() {
    let fixture = Fixture::configured(true, true).await;
    for input in ["job-success", "job-fail"] {
        let session = fixture.session("a").await;
        let run = fixture.send(&session, input, input).await;
        let approval = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let snapshot = fixture
                    .service
                    .snapshot(&ArmillaryHost::Caller::LocalOwner, &session.id)
                    .await
                    .unwrap();
                if let Some(pending) = snapshot["approvals"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|pending| pending["status"] == "pending")
                {
                    break pending.clone();
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        fixture
            .service
            .decidePreparedApproval(
                &ArmillaryHost::Caller::LocalOwner,
                approval["id"].as_str().unwrap(),
                "approve",
                approval["preview"]["digest"].as_str(),
            )
            .await
            .unwrap();
        let expected = if input == "job-success" {
            RunState::Completed
        } else {
            RunState::Failed
        };
        fixture.wait(&run, &[expected]).await;
        if input == "job-success" {
            assert!(
                !fixture
                    .service
                    .store
                    .activeJobs(Some(&session.id), None)
                    .await
                    .unwrap()
                    .is_empty()
            );
            fixture
                .service
                .lifecycle(&ArmillaryHost::Caller::LocalOwner, &session.id, "close")
                .await
                .unwrap();
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if fixture
                    .service
                    .store
                    .activeJobs(Some(&session.id), None)
                    .await
                    .unwrap()
                    .is_empty()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let job = &fixture
            .service
            .jobs(&ArmillaryHost::Caller::LocalOwner, &session.id, None)
            .await
            .unwrap()
            .items[0];
        assert!(matches!(
            job.state,
            JobState::Cancelled | JobState::ReconcileRequired
        ));
        if input == "job-success" {
            tokio::time::timeout(Duration::from_secs(5), async {
                while fixture
                    .service
                    .store
                    .session(&session.id)
                    .await
                    .unwrap()
                    .state
                    != SessionState::Closed
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
        }
    }
    fixture.stop().await;
}

#[tokio::test]
async fn configurationFormsDiscoverSchemasAndRejectInvalidParametersBeforePublishing() {
    let fixture = Fixture::new(false).await;
    let session = fixture.session("a").await;
    let path = format!("/api/v2/sessions/{}", session.id);
    let before: Value = fixture
        .request(reqwest::Method::GET, &path)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let catalog: Value = fixture
        .request(reqwest::Method::GET, "/api/v2/drivers")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let chat = catalog["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|driver| driver["id"] == "vLLM")
        .unwrap();
    assert_eq!(chat["modelParametersSchema"]["type"], "object");
    assert_eq!(chat["modelParametersSchema"]["additionalProperties"], true);
    let mut binding = fixture
        .service
        .store
        .config("bindings", "brain", 1)
        .await
        .unwrap();
    binding["revision"] = json!(2);
    binding["parameters"] = json!([]);
    let response = fixture
        .request(reqwest::Method::POST, "/api/v2/config/bindings")
        .header("If-Match", "1")
        .json(&binding)
        .send()
        .await
        .unwrap();
    assert!(response.status().is_client_error());
    assert_eq!(
        response.json::<Value>().await.unwrap()["error"]["class"],
        "invalid"
    );
    assert!(
        fixture
            .service
            .store
            .config("bindings", "brain", 2)
            .await
            .is_err()
    );
    binding["parameters"] = json!({"temperature":0.2});
    assert!(
        fixture
            .request(reqwest::Method::POST, "/api/v2/config/bindings")
            .header("If-Match", "1")
            .json(&binding)
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    let after: Value = fixture
        .request(reqwest::Method::GET, &path)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(before, after);
    assert!(fixture.model.requests.lock().await.is_empty());
}

#[tokio::test]
async fn deletingAConfigurationNeedsItsRevisionAndNoReferences() {
    let fixture = Fixture::new(false).await;
    let delete = |path: &str| fixture.request(reqwest::Method::DELETE, path);
    let response = delete("/api/v2/config/bindings/brain")
        .header("If-Match", "1")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::CONFLICT);
    let fault = response.json::<Value>().await.unwrap();
    assert_eq!(fault["error"]["code"], "config.inUse");
    assert_eq!(
        fault["error"]["params"]["references"],
        json!([{"kind":"routes","id":"brain"}])
    );
    let mut spare = fixture
        .service
        .store
        .config("bindings", "brain", 1)
        .await
        .unwrap();
    spare["id"] = json!("spare");
    fixture
        .service
        .publishConfig(&ArmillaryHost::Caller::LocalOwner, "bindings", 0, spare)
        .await
        .unwrap();
    let response = delete("/api/v2/config/bindings/spare")
        .send()
        .await
        .unwrap();
    assert_eq!(
        response.json::<Value>().await.unwrap()["error"]["code"],
        "config.expectedRevision"
    );
    let deletion: Value = delete("/api/v2/config/bindings/spare")
        .header("If-Match", "1")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        deletion,
        json!({"kind":"bindings","id":"spare","revision":1,
            "deleted":[{"kind":"bindings","id":"spare","revision":1}]})
    );
    let listed: Value = fixture
        .request(reqwest::Method::GET, "/api/v2/config/bindings")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        listed
            .as_array()
            .unwrap()
            .iter()
            .all(|binding| binding["id"] != "spare")
    );
}

#[path = "Service/Crons.rs"]
mod Crons;

/// Issues a key of an owner principal holding every scope and grant.
async fn ownerKey(service: &Armillarium::Service) -> String {
    let access = serde_json::json!({"scopes": ArmillaryProtocol::Scopes,
        "grants": {"models": {"kind": "all"}, "recipes": {"kind": "all"}, "workspaces": {"kind": "all"}}});
    let owner = ArmillaryHost::Caller::LocalOwner;
    if service.principal("owner").await.is_err() {
        service
            .createPrincipal(
                &owner,
                serde_json::from_value(
                    serde_json::json!({"id": "owner", "name": "Owner", "access": access}),
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }
    service
        .createKey(
            &owner,
            "owner",
            serde_json::from_value(serde_json::json!({"name": "test", "access": access})).unwrap(),
        )
        .await
        .unwrap()
        .secret
}

#[tokio::test]
async fn browserSessionIsARandomIdentifierBoundToItsOwnCsrfToken() {
    let fixture = Fixture::new(false).await;
    let login = || async {
        let response = fixture
            .request(reqwest::Method::POST, "/api/v2/auth")
            .send()
            .await
            .unwrap();
        let cookie = response
            .headers()
            .get(header::SET_COOKIE)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let value: Value = response.json().await.unwrap();
        (cookie, value["csrfToken"].as_str().unwrap().to_string())
    };
    let (first, firstCsrf) = login().await;
    let (second, secondCsrf) = login().await;
    assert!(!first.contains(fixture.token.trim()));
    assert!(first.contains("; HttpOnly; SameSite=Strict; Path=/api/v2; Max-Age=43200"));
    assert!(!first.contains("Secure"));
    let pair = |cookie: &str| cookie.split(';').next().unwrap().to_string();
    assert_ne!(pair(&first), pair(&second));
    assert_ne!(firstCsrf, secondCsrf);
    let post = |cookie: String, csrf: &str| {
        fixture
            .client
            .post(format!("{}/api/v2/sessions", fixture.url))
            .header("Cookie", cookie)
            .header("Armillary-Protocol", "2.0")
            .header("X-CSRF-Token", csrf)
            .json(&json!({"recipe":{"id":"agent","revision":1},"workspaceId":"a"}))
    };
    // A CSRF token belongs to one session.
    let crossed = post(pair(&first), &secondCsrf).send().await.unwrap();
    assert_eq!(crossed.status(), 403);
    let fault: Value = crossed.json().await.unwrap();
    assert_eq!(fault["error"]["code"], "auth.csrf");
    // A browser command that names no CSRF token is refused the same way.
    let unnamed = fixture
        .client
        .post(format!("{}/api/v2/sessions", fixture.url))
        .header("Cookie", pair(&first))
        .header("Armillary-Protocol", "2.0")
        .json(&json!({"recipe":{"id":"agent","revision":1},"workspaceId":"a"}))
        .send()
        .await
        .unwrap();
    assert_eq!(unnamed.status(), 403);
    let fault: Value = unnamed.json().await.unwrap();
    assert_eq!(fault["error"]["code"], "auth.csrf");
    // An Origin that is not text is no allowed origin.
    let opaque = post(pair(&first), &firstCsrf)
        .header(
            header::ORIGIN,
            reqwest::header::HeaderValue::from_bytes(b"http://\xff").unwrap(),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(opaque.status(), 403);
    let fault: Value = opaque.json().await.unwrap();
    assert_eq!(fault["error"]["code"], "auth.origin");
    assert!(
        post(pair(&first), &firstCsrf)
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    // An existing session reads its token again without receiving a new cookie.
    let again = fixture
        .client
        .post(format!("{}/api/v2/auth", fixture.url))
        .header("Armillary-Protocol", "2.0")
        .header("Cookie", pair(&first))
        .send()
        .await
        .unwrap();
    assert!(again.headers().get(header::SET_COOKIE).is_none());
    let value: Value = again.json().await.unwrap();
    assert_eq!(value["csrfToken"], firstCsrf.as_str());
    // The local token is not a cookie credential, and neither is an unknown identifier.
    for cookie in [
        format!("armillarium_session={}", fixture.token.trim()),
        format!("armillarium_session={}", "0".repeat(64)),
    ] {
        let refused = fixture
            .client
            .get(format!("{}/api/v2/auth", fixture.url))
            .header("Armillary-Protocol", "2.0")
            .header("Cookie", cookie)
            .send()
            .await
            .unwrap();
        assert_eq!(refused.status(), 401);
    }
    fixture.stop().await;
}

#[tokio::test]
async fn staticAssetsCarryFixedHeadersAndUnknownApiPathsAnswerInJson() {
    let root = tempfile::tempdir().unwrap();
    let web = root.path().join("web");
    std::fs::create_dir(&web).unwrap();
    let page = b"<!doctype html><title>fixture</title>";
    std::fs::write(web.join("index.html"), page).unwrap();
    std::fs::write(
        web.join("manifest.json"),
        json!({"protocolVersion":"2.0","files":{"index.html":ArmillaryCore::digest(page)}})
            .to_string(),
    )
    .unwrap();
    let mut config = Config::initial().unwrap();
    config.host.dataDir = root.path().join("data");
    config.browserKeyFile = root.path().join("browser.key");
    config.webDirectory = Some(web);
    let service = Service::new(config).await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let router = service.router().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let asset = client
        .get(format!("{url}/index.html"))
        .send()
        .await
        .unwrap();
    assert_eq!(asset.status(), 200);
    let headers = asset.headers();
    assert_eq!(headers["x-content-type-options"], "nosniff");
    assert_eq!(headers["x-frame-options"], "DENY");
    assert_eq!(headers["referrer-policy"], "no-referrer");
    let policy = headers["content-security-policy"].to_str().unwrap();
    assert!(policy.contains("default-src 'self'") && policy.contains("frame-ancestors 'none'"));
    for path in [
        "/api",
        "/api/unknown",
        "/api/v2/unknown/deeper",
        "/api/v2/authentication",
    ] {
        for method in [reqwest::Method::GET, reqwest::Method::POST] {
            let response = client
                .request(method, format!("{url}{path}"))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 404, "{path}");
            let fault: Value = response.json().await.unwrap();
            assert_eq!(fault["error"]["code"], "request.notFound", "{path}");
        }
    }
    // The key that derives CSRF tokens persists with a private mode.
    use std::os::unix::fs::PermissionsExt;
    let key = root.path().join("browser.key");
    let before = std::fs::read(&key).unwrap();
    assert_eq!(
        std::fs::metadata(&key).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let restarted = service.config.clone();
    service.stop().await;
    server.abort();
    let _ = server.await;
    drop(client);
    drop(service);
    let service = Service::new(restarted).await.unwrap();
    assert_eq!(std::fs::read(&key).unwrap(), before);
    service.stop().await;
}

#[tokio::test]
async fn staticAssetsAreCompressedForClientsThatAcceptIt() {
    use std::io::Read;
    let root = tempfile::tempdir().unwrap();
    let web = root.path().join("web");
    std::fs::create_dir(&web).unwrap();
    let page = b"<!doctype html><title>fixture</title>";
    let script = "export const fixture = 'armillary';\n".repeat(256);
    std::fs::write(web.join("index.html"), page).unwrap();
    std::fs::write(web.join("app.js"), &script).unwrap();
    let files = json!({
        "index.html": ArmillaryCore::digest(page),
        "app.js": ArmillaryCore::digest(script.as_bytes()),
    });
    std::fs::write(
        web.join("manifest.json"),
        json!({"protocolVersion":CurrentProtocolVersion,"files":files}).to_string(),
    )
    .unwrap();
    let mut config = Config::initial().unwrap();
    config.host.dataDir = root.path().join("data");
    config.browserKeyFile = root.path().join("browser.key");
    config.webDirectory = Some(web);
    let service = Service::new(config).await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let router = service.router().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    // The client leaves the encoding to the test, which reads the bytes on the wire.
    let client = reqwest::Client::builder()
        .no_proxy()
        .no_gzip()
        .build()
        .unwrap();
    let compressed = client
        .get(format!("{url}/app.js"))
        .header("Accept-Encoding", "gzip")
        .send()
        .await
        .unwrap();
    assert_eq!(compressed.status(), 200);
    assert_eq!(compressed.headers()["content-encoding"], "gzip");
    assert_eq!(compressed.headers()["x-content-type-options"], "nosniff");
    let bytes = compressed.bytes().await.unwrap();
    assert!(bytes.len() < script.len() / 4);
    let mut restored = String::new();
    flate2::read::GzDecoder::new(&bytes[..])
        .read_to_string(&mut restored)
        .unwrap();
    assert_eq!(restored, script);
    let plain = client.get(format!("{url}/app.js")).send().await.unwrap();
    assert!(plain.headers().get("content-encoding").is_none());
    assert_eq!(plain.text().await.unwrap(), script);
    // A path that names no asset answers with the structured fault, whatever the method.
    for method in [reqwest::Method::GET, reqwest::Method::POST] {
        let missing = client
            .request(method, format!("{url}/absent.js"))
            .send()
            .await
            .unwrap();
        assert_eq!(missing.status(), 404);
        let fault: Value = missing.json().await.unwrap();
        assert_eq!(fault["error"]["code"], "request.notFound");
    }
    service.stop().await;
    server.abort();
}

#[tokio::test]
async fn protocolVersionIsJudgedBeforeAuthentication() {
    let fixture = Fixture::new(false).await;
    let code = |response: reqwest::Response| async move {
        let status = response.status().as_u16();
        let fault: Value = response.json().await.unwrap();
        (status, fault["error"]["code"].as_str().unwrap().to_string())
    };
    let unsupported = (501, "protocol.unsupportedVersion".to_string());
    // Another version is refused for that reason whoever asks and whatever the path.
    for path in ["/api/v2/sessions", "/api/v2/absent", "/api/v2"] {
        let anonymous = fixture
            .client
            .get(format!("{}{path}", fixture.url))
            .header(ProtocolHeader, "1.0")
            .send()
            .await
            .unwrap();
        assert_eq!(code(anonymous).await, unsupported, "{path}");
    }
    let authenticated = fixture
        .client
        .get(format!("{}/api/v2/sessions", fixture.url))
        .bearer_auth(&fixture.token)
        .header(ProtocolHeader, "1.0")
        .send()
        .await
        .unwrap();
    let (status, fault) = (
        authenticated.status(),
        authenticated.json::<Value>().await.unwrap(),
    );
    assert_eq!(status, 501);
    assert_eq!(fault["error"]["code"], "protocol.unsupportedVersion");
    assert_eq!(
        fault["error"]["params"]["supported"],
        json!([CurrentProtocolVersion])
    );
    // Without the header, authentication is judged first and the version after it.
    let anonymous = fixture
        .client
        .get(format!("{}/api/v2/sessions", fixture.url))
        .send()
        .await
        .unwrap();
    assert_eq!(code(anonymous).await, (401, "auth.required".to_string()));
    let authenticated = fixture
        .client
        .get(format!("{}/api/v2/sessions", fixture.url))
        .bearer_auth(&fixture.token)
        .send()
        .await
        .unwrap();
    assert_eq!(code(authenticated).await, unsupported);
    let absent = fixture
        .client
        .get(format!("{}/api/v2/absent", fixture.url))
        .send()
        .await
        .unwrap();
    assert_eq!(code(absent).await, (404, "request.notFound".to_string()));
    fixture.stop().await;
}

#[tokio::test]
async fn oversizedBodiesAnswerWithTheLimitClassOnEveryRoute() {
    let fixture = Fixture::new(false).await;
    let oversized = json!({"padding":"x".repeat(LimitRequestBytes as usize)});
    for path in ["/api/v2/sessions", "/api/v2/gateway/catalog/list"] {
        let response = fixture
            .request(reqwest::Method::POST, path)
            .json(&oversized)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE, "{path}");
        let fault: Value = response.json().await.unwrap();
        assert_eq!(fault["error"]["code"], "request.tooLarge", "{path}");
        assert_eq!(fault["error"]["class"], "limit", "{path}");
    }
    fixture.stop().await;
}

#[tokio::test]
async fn stopSignalClosesEventStreamsAndEndsServingWithinTheGracePeriod() {
    let fixture = Fixture::new(false).await;
    let session = fixture.session("a").await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (signal, signalled) = tokio::sync::oneshot::channel::<()>();
    let serving = tokio::spawn(Armillarium::serve(
        fixture.service.clone(),
        listener,
        async {
            let _ = signalled.await;
        },
    ));
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut stream = client
        .get(format!("{url}/api/v2/sessions/{}/events", session.id))
        .bearer_auth(fixture.token.trim())
        .header("Armillary-Protocol", "2.0")
        .send()
        .await
        .unwrap();
    assert_eq!(stream.status(), 200);
    signal.send(()).unwrap();
    let limit = Armillarium::SHUTDOWN_GRACE / 2;
    tokio::time::timeout(limit, async {
        while let Ok(Some(_)) = stream.chunk().await {}
    })
    .await
    .expect("The open event stream ends when the stop signal arrives");
    tokio::time::timeout(limit, serving)
        .await
        .expect("Serving ends before the grace period is spent")
        .unwrap()
        .unwrap();
    fixture.server.abort();
    fixture.modelServer.abort();
}

#[tokio::test]
async fn artifactDownloadStreamsVerifiedContentAndEndsShortWhenItDiffers() {
    let fixture = Fixture::new(false).await;
    let session = fixture.session("a").await;
    // Several chunks, with a final partial one.
    let content: Vec<u8> = (0..200_001u32).map(|index| (index % 251) as u8).collect();
    let reference = fixture
        .service
        .store
        .publishArtifact(
            &session.id,
            &content,
            "application/octet-stream",
            json!({"kind":"capabilityResult"}),
        )
        .await
        .unwrap();
    let path = format!(
        "/api/v2/artifacts/{}?sessionId={}",
        reference.id, session.id
    );
    let response = fixture
        .request(reqwest::Method::GET, &path)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["Content-Length"], "200001");
    assert_eq!(response.headers()["Content-Disposition"], "attachment");
    assert_eq!(response.bytes().await.unwrap(), content);
    // Same size, different bytes: only the digest can tell.
    let stored = fixture
        .service
        .config
        .host
        .dataDir
        .join("artifacts")
        .join(&reference.sha256);
    let mut changed = content.clone();
    *changed.last_mut().unwrap() ^= 1;
    std::fs::write(&stored, &changed).unwrap();
    if let Ok(response) = fixture.request(reqwest::Method::GET, &path).send().await {
        assert_eq!(response.status(), 200);
        if let Ok(received) = response.bytes().await {
            assert!(received.len() < content.len());
        }
    }
    std::fs::remove_file(&stored).unwrap();
    let missing = fixture
        .request(reqwest::Method::GET, &path)
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), 500);
    let fault: Value = missing.json().await.unwrap();
    assert_eq!(fault["error"]["code"], "artifact.missing");
    fixture.stop().await;
}

#[tokio::test]
async fn idleEventStreamDeliversEventsCommittedAfterItOpened() {
    let fixture = Fixture::new(false).await;
    let session = fixture.session("a").await;
    let mut stream = fixture
        .client
        .get(format!(
            "{}/api/v2/sessions/{}/events?after={}",
            fixture.url, session.id, session.cursor
        ))
        .bearer_auth(fixture.token.trim())
        .header("Armillary-Protocol", "2.0")
        .timeout(Duration::from_secs(30))
        .send()
        .await
        .unwrap();
    assert_eq!(stream.status(), 200);
    // The stream is waiting with nothing to read when the run starts.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let run = fixture.send(&session, "no-tool", "after-open").await;
    let mut text = String::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !(text.contains("\"type\":\"run.state\"") && text.contains("\"state\":\"completed\""))
        {
            let chunk = stream.chunk().await.unwrap().unwrap();
            text.push_str(std::str::from_utf8(&chunk).unwrap());
        }
    })
    .await
    .expect("Events committed after the stream opened reach it");
    assert!(text.contains(&run.id));
    fixture.stop().await;
}

#[tokio::test]
async fn worktreeRoutesAnswerWithTheUnavailableFaultOnAHostWithoutWorktrees() {
    let fixture = Fixture::new(false).await;
    for (method, path, body) in [
        (reqwest::Method::GET, "/api/v2/workspaces/a/worktrees", None),
        (
            reqwest::Method::POST,
            "/api/v2/worktrees/w1/remove",
            Some(json!({"discardChanges": true})),
        ),
        (
            reqwest::Method::POST,
            "/api/v2/sessions",
            Some(
                json!({"recipe":{"id":"agent","revision":1},"workspaceId":"a","worktree":{"name":"feature"}}),
            ),
        ),
    ] {
        let mut request = fixture.request(method, path);
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request.send().await.unwrap();
        let status = response.status();
        let fault = response.json::<Value>().await.unwrap();
        assert_eq!(
            fault["error"]["code"], "worktree.unavailable",
            "{path}: {fault}"
        );
        assert_eq!(fault["error"]["class"], "unsupported", "{path}: {fault}");
        assert_eq!(status, 501, "{path}");
    }
    // An invalid name is refused before the Host is asked.
    let response = fixture
        .request(reqwest::Method::POST, "/api/v2/sessions")
        .json(&json!({"recipe":{"id":"agent","revision":1},"workspaceId":"a","worktree":{"name":"Bad Name"}}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        response.json::<Value>().await.unwrap()["error"]["code"],
        "request.invalid"
    );
    fixture.stop().await;
}
