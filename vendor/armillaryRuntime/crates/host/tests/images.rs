#[path = "support/modelRoutes.rs"]
mod modelRoutes;
use armillaryCore::gateway::{GatewayConfigurationStore, ledger::GatewayLedger};
use armillaryCore::{Control, Journal, Result, SessionContext, id};
use armillaryHost::{Host, HostConfig};
use armillaryProtocol::*;
use axum::{
    Json, Router,
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::post,
};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::Mutex;

/// A 16×16 PNG, as bytes and as the base64 the providers return.
const PNG: &[u8] = &[
    0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
    0x00, 0x00, 0x00, 0x10, 0x00, 0x00, 0x00, 0x10, 0x08, 0x02, 0x00, 0x00, 0x00, 0x90, 0x91, 0x68,
    0x36, 0x00, 0x00, 0x00, 0x16, 0x49, 0x44, 0x41, 0x54, 0x78, 0x9c, 0x63, 0x90, 0xb3, 0x39, 0x41,
    0x12, 0x62, 0x18, 0xd5, 0x30, 0xaa, 0x61, 0xf8, 0x6a, 0x00, 0x00, 0x83, 0x05, 0x22, 0x10, 0xf6,
    0x3c, 0x33, 0x29, 0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4e, 0x44, 0xae, 0x42, 0x60, 0x82,
];
const PNG_BASE64: &str = "iVBORw0KGgoAAAANSUhEUgAAABAAAAAQCAIAAACQkWg2AAAAFklEQVR4nGOQszlBEmIY1TCqYfhqAACDBSIQ9jwzKQAAAABJRU5ErkJggg==";

#[derive(Default)]
struct Backend {
    requests: Mutex<Vec<Value>>,
}

async fn generations(
    State(state): State<Arc<Backend>>,
    Json(body): Json<Value>,
) -> axum::response::Response {
    state
        .requests
        .lock()
        .await
        .push(json!({"path":"generations","body":body}));
    if body["prompt"] == "forbidden" {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":{"code":"moderation_blocked","message":"Your request was rejected by the safety system.","type":"image_generation_user_error"}})),
        )
            .into_response();
    }
    let count = body["n"].as_u64().unwrap();
    let data: Vec<_> = (0..count).map(|_| json!({"b64_json":PNG_BASE64})).collect();
    Json(json!({"created":1,"data":data,"usage":{
        "input_tokens":20,"input_tokens_details":{"text_tokens":20,"image_tokens":0},
        "output_tokens":4160*count,"output_tokens_details":{"image_tokens":4160*count,"text_tokens":0}}}))
    .into_response()
}

async fn edits(State(state): State<Arc<Backend>>, headers: HeaderMap, body: Bytes) -> Json<Value> {
    let text = String::from_utf8_lossy(&body);
    state.requests.lock().await.push(json!({
        "path":"edits",
        "multipart":headers["content-type"].to_str().unwrap().starts_with("multipart/form-data"),
        "images":text.matches("name=\"image[]\"").count(),
        "png":text.contains("Content-Type: image/png"),
        "prompt":text.contains("a red door"),
    }));
    Json(
        json!({"created":1,"data":[{"b64_json":PNG_BASE64}],"usage":{
        "input_tokens":330,"input_tokens_details":{"text_tokens":30,"image_tokens":300},
        "output_tokens":1056,"output_tokens_details":{"image_tokens":1056,"text_tokens":0}}}),
    )
}

async fn gemini(
    Path(action): Path<String>,
    State(state): State<Arc<Backend>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Json<Value> {
    state
        .requests
        .lock()
        .await
        .push(json!({"path":action,"key":headers.contains_key("x-goog-api-key"),"body":body}));
    if body["contents"][0]["parts"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()["text"]
        == "forbidden"
    {
        return Json(
            json!({"promptFeedback":{"blockReason":"PROHIBITED_CONTENT"},"usageMetadata":{"promptTokenCount":3,"totalTokenCount":3}}),
        );
    }
    Json(json!({
        "candidates":[{"content":{"role":"model","parts":[
            {"text":"Composing the scene.","thought":true},
            {"inlineData":{"mimeType":"image/png","data":PNG_BASE64}}]},"finishReason":"STOP"}],
        "usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":1120,"thoughtsTokenCount":40,
            "promptTokensDetails":[{"modality":"TEXT","tokenCount":10}],
            "candidatesTokensDetails":[{"modality":"IMAGE","tokenCount":1120}]}
    }))
}

fn definition() -> Value {
    let size = json!({"type":"string","pattern":"^(auto|[1-9][0-9]{2,3}x[1-9][0-9]{2,3})$"});
    let quality = json!({"enum":["auto","low","medium","high"]});
    let format = json!({"enum":["png","jpeg"]});
    let artifact = json!({"type":"string","minLength":1,"maxLength":128});
    json!({"id":"image.generate","revision":1,"version":"1.0.0","streaming":false,"sideEffect":"none",
        "inputSchema":{"type":"object","properties":{"prompt":{"type":"string","minLength":1,"maxLength":32000},
            "size":size,"quality":quality,"count":{"type":"integer","minimum":1,"maximum":4},
            "references":{"type":"array","items":artifact,"minItems":1,"maxItems":14,"uniqueItems":true},
            "background":{"enum":["auto","opaque","transparent"]},"format":format},
            "required":["prompt"],"additionalProperties":false},
        "parametersSchema":{"type":"object","properties":{"size":size,"quality":quality,"format":format},"required":[],"additionalProperties":false},
        "outputSchema":{"type":"object","properties":{"images":{"type":"array","items":artifact,"minItems":1,"maxItems":4},
            "revisedPrompt":{"type":"string","maxLength":32000}},"required":["images"],"additionalProperties":false}})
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

fn publish(kind: &str, value: Value) -> GatewayPublishRequest {
    serde_json::from_value(json!({"operationId":format!("{kind}-{}",value["id"].as_str().unwrap()),"expectedRevision":0,"configuration":{"kind":kind,"value":value}})).unwrap()
}

impl Fixture {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let backend = Arc::new(Backend::default());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let router = Router::new()
            .route("/v1/images/generations", post(generations))
            .route("/v1/images/edits", post(edits))
            .route("/v1beta/models/{action}", post(gemini))
            .with_state(backend.clone());
        let task = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let config: HostConfig = serde_json::from_value(json!({"dataDir":dir.path().join("data"),"workspaces":{"work":dir.path()},"capabilityDescription":"Call a configured capability by alias and typed input."})).unwrap();
        let host = Host::open(config, Default::default()).await.unwrap();
        let cloud = json!({"contextMeter":"utf8Estimate","idleTimeoutSeconds":120});
        for (name, driver, parameters) in [
            ("chat", "vLLM", json!({"contextMeter":"utf8Estimate"})),
            ("openai", "OpenAI", cloud.clone()),
            ("gemini", "Gemini", cloud),
        ] {
            host.publishConfig(&armillaryHost::Caller::LocalOwner, "instances",0,json!({"id":name,"revision":1,"driver":driver,"endpoint":endpoint,"resourceGroup":name,"maxConcurrency":2,"parameters":parameters})).await.unwrap();
        }
        host.publishConfig(&armillaryHost::Caller::LocalOwner, "bindings",0,json!({"id":"brain","revision":1,"instance":{"id":"chat","revision":1},"providerModel":"brain","contextTokens":65536,"maxOutputTokens":1024,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}})).await.unwrap();
        host.publishConfig(
            &armillaryHost::Caller::LocalOwner,
            "capabilities",
            0,
            definition(),
        )
        .await
        .unwrap();
        for (name, instance, driver, model, parameters) in [
            (
                "draw",
                "openai",
                "OpenAI-Images",
                "gpt-image-test",
                json!({"quality":"high"}),
            ),
            (
                "paint",
                "gemini",
                "Gemini-Images",
                "models/gemini-image",
                json!({}),
            ),
        ] {
            host.publishConfig(&armillaryHost::Caller::LocalOwner, "capabilityBindings",0,json!({"id":name,"revision":1,"capability":{"id":"image.generate","revision":1},"instance":{"id":instance,"revision":1},"driver":driver,"model":model,"parameters":parameters,"timeoutSeconds":30,"maxOutputBytes":1048576})).await.unwrap();
        }
        crate::modelRoutes::single(&host.store, "brain", 1).await;
        host.publishConfig(&armillaryHost::Caller::LocalOwner, "recipes",0,json!({"id":"agent","revision":1,"modelRoute":{"id":"brain","revision":1},"capabilityBindings":{"draw":{"id":"draw","revision":1},"paint":{"id":"paint","revision":1}},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":["CallCapability"],"requireApproval":[]},"budget":{"maxTurns":4,"maxOutputTokens":4096,"timeoutSeconds":10}})).await.unwrap();
        let store = &host.store;
        store.publishGatewayConfiguration(&publish("quotas", json!({"id":"budget","revision":1,"enabled":true,"limits":[{"id":"monthlyCost","metric":"cost","unit":"currency","limit":"3","periodSeconds":2678400,"periodAnchorUnixMs":0,"timeZone":"UTC","currency":"USD","calendar":"month"}]}))).await.unwrap();
        store.publishGatewayConfiguration(&publish("instancePolicies", json!({"id":"openai","revision":1,"instance":{"id":"openai","revision":1},"enabled":true,"quotaGroup":{"id":"budget","revision":1}}))).await.unwrap();
        for (id, metric, rate, exclude) in [
            (
                "ImageTestInput",
                "input",
                "0.000005",
                Some("imageInputTokens"),
            ),
            ("ImageTestImageInput", "imageInputTokens", "0.000008", None),
            (
                "ImageTestOutput",
                "output",
                "0.00003",
                Some("imageOutputTokens"),
            ),
            ("ImageTestImageOutput", "imageOutputTokens", "0.00003", None),
        ] {
            let mut price = json!({"id":id,"revision":1,"instance":{"id":"openai","revision":1},"model":"gpt-image-test","metric":metric,"unit":"token","currency":"USD","pricePerUnit":rate,"effectiveFromUnixMs":0});
            if let Some(exclude) = exclude {
                price["excludeMetrics"] = json!([exclude]);
            }
            store
                .publishGatewayConfiguration(&publish("prices", price))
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
    async fn session(&self) -> SessionContext {
        let session = self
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
                        revision: 1,
                    }
                    .into(),
                    workspaceId: "work".into(),
                },
            )
            .await
            .unwrap();
        let context = SessionContext {
            worktreeId: None,
            modelTools: Default::default(),
            gatewaySelection: None,
            modelControls: None,
            snapshot: self.host.store.sessionSnapshot(&session.id).await.unwrap(),
            sessionId: session.id,
            runId: id(),
            workspaceId: "work".into(),
            control: Arc::new(Control::default()),
        };
        let (run, _) = self
            .host
            .store
            .acceptRun(
                &context.sessionId,
                &context.runId,
                &serde_json::from_value(json!({"input":"image fixture"})).unwrap(),
            )
            .await
            .unwrap();
        self.host
            .store
            .journal(&context.sessionId, &run.id)
            .transition(RunState::Running, None)
            .await
            .unwrap();
        SessionContext {
            runId: run.id,
            ..context
        }
    }
    async fn call(
        &self,
        context: &SessionContext,
        binding: &str,
        input: Value,
    ) -> Result<CapabilityResult> {
        self.host
            .capabilities
            .call(
                context,
                &id(),
                &CapabilityCall {
                    binding: binding.into(),
                    input,
                },
            )
            .await
    }
    async fn output(&self, result: &CapabilityResult) -> Value {
        serde_json::from_slice(
            &self
                .host
                .artifact(
                    &armillaryHost::Caller::LocalOwner,
                    &result.output.owner.id,
                    &result.output.id,
                )
                .await
                .unwrap()
                .1,
        )
        .unwrap()
    }
}

fn amount(value: &str) -> f64 {
    value.parse().unwrap()
}

#[tokio::test]
async fn openAiImagesAreSessionArtifactsReservedByCountAndPricedByImageTokens() {
    let fixture = Fixture::new().await;
    let session = fixture.session().await;
    let result = fixture
        .call(
            &session,
            "draw",
            json!({"prompt":"a lighthouse at dusk","count":2}),
        )
        .await
        .unwrap();
    let images = result.artifacts.clone().unwrap();
    assert_eq!(images.len(), 2);
    for image in &images {
        assert_eq!(image.mediaType, "image/png");
        assert_eq!(image.metadata["kind"], "mediaResult");
        assert_eq!(image.metadata["provider"], "OpenAI-Images");
    }
    let output = fixture.output(&result).await;
    assert_eq!(
        output["images"],
        json!(
            images
                .iter()
                .map(|image| image.id.clone())
                .collect::<Vec<_>>()
        )
    );
    let request = fixture.backend.requests.lock().await[0].clone();
    assert_eq!(
        request,
        json!({"path":"generations","body":{"model":"gpt-image-test","prompt":"a lighthouse at dusk","n":2,"size":"auto","quality":"high","output_format":"png"}})
    );
    // Four high-quality images reserve more than the remaining budget; one fits.
    assert_eq!(
        fixture
            .call(
                &session,
                "draw",
                json!({"prompt":"a lighthouse at dusk","count":4})
            )
            .await
            .unwrap_err()
            .code,
        "gateway.quotaExceeded"
    );
    assert_eq!(fixture.backend.requests.lock().await.len(), 1);
    fixture
        .call(&session, "draw", json!({"prompt":"a lighthouse at dusk"}))
        .await
        .unwrap();
    let ledger = fixture
        .host
        .store
        .gatewayUsage(
            &serde_json::from_value(
                json!({"fromUnixMs":0,"untilUnixMs":9007199254740991_u64,"limit":100}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let mut settled: Vec<_> = ledger
        .items
        .iter()
        .filter(|entry| entry.attempt.state == GatewayAttemptState::Settled)
        .collect();
    settled.sort_by_key(|entry| entry.attempt.reservations[0].quantity.len());
    assert_eq!(settled.len(), 2);
    let first = settled
        .iter()
        .find(|entry| entry.attempt.reservations[0].quantity.starts_with("1.99"))
        .expect("two images reserve 20 input and 2 × 33280 output tokens");
    // 20 input tokens at the image rate and 66560 output tokens at $30/M.
    assert!((amount(&first.attempt.reservations[0].quantity) - 1.99696).abs() < 1e-9);
    let usage = first.attempt.usage.as_ref().unwrap();
    let quantity = |metric: &str| {
        usage
            .quantities
            .iter()
            .find(|quantity| quantity.metric == metric)
            .unwrap()
            .quantity
            .clone()
            .unwrap()
    };
    assert_eq!(quantity("imageOutputTokens"), "8320");
    assert_eq!(quantity("imageInputTokens"), "0");
    let cost = &first.attempt.costs.as_ref().unwrap()[0];
    // 20 text input tokens at $5/M and 8320 image output tokens at $30/M.
    assert!((amount(cost.amount.as_deref().unwrap()) - 0.2497).abs() < 1e-9);
}

#[tokio::test]
async fn openAiReferencesGoToEditsAndModerationIsARefusal() {
    let fixture = Fixture::new().await;
    let session = fixture.session().await;
    let reference = fixture
        .host
        .importSessionAttachment(
            &armillaryHost::Caller::LocalOwner,
            &session.sessionId,
            PNG.to_vec(),
        )
        .await
        .unwrap();
    let result = fixture
        .call(
            &session,
            "draw",
            json!({"prompt":"a red door","references":[reference.id],"quality":"medium"}),
        )
        .await
        .unwrap();
    assert_eq!(result.artifacts.as_ref().unwrap().len(), 1);
    assert_ne!(result.artifacts.as_ref().unwrap()[0].id, reference.id);
    assert_eq!(
        fixture.backend.requests.lock().await[0],
        json!({"path":"edits","multipart":true,"images":1,"png":true,"prompt":true})
    );
    let refusal = fixture
        .call(&session, "draw", json!({"prompt":"forbidden"}))
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "image.refused");
    assert_eq!(refusal.params["reason"], "moderation_blocked");
    let size = fixture
        .call(
            &session,
            "draw",
            json!({"prompt":"wide","size":"1000x1000"}),
        )
        .await
        .unwrap_err();
    assert_eq!(size.code, "gateway.candidateRejected");
    assert_eq!(size.params["cause"], "capability.input");
    assert_eq!(fixture.backend.requests.lock().await.len(), 2);
}

#[tokio::test]
async fn geminiMakesOneRequestPerImageWithAspectAndResolution() {
    let fixture = Fixture::new().await;
    let session = fixture.session().await;
    let result = fixture
        .call(
            &session,
            "paint",
            json!({"prompt":"a harbour","count":2,"size":"1920x1080"}),
        )
        .await
        .unwrap();
    assert_eq!(result.artifacts.as_ref().unwrap().len(), 2);
    let requests = fixture.backend.requests.lock().await.clone();
    assert_eq!(requests.len(), 2);
    for request in &requests {
        assert_eq!(request["path"], "gemini-image:generateContent");
        assert_eq!(
            request["body"]["generationConfig"],
            json!({"responseModalities":["IMAGE"],"imageConfig":{"aspectRatio":"16:9","imageSize":"2K"}})
        );
    }
    assert_eq!(result.usage["promptTokenCount"], 20);
    assert_eq!(
        result.usage["candidatesTokensDetails"],
        json!([{"modality":"IMAGE","tokenCount":2240}])
    );
    let refusal = fixture
        .call(&session, "paint", json!({"prompt":"forbidden"}))
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "image.refused");
    assert_eq!(refusal.params["reason"], "PROHIBITED_CONTENT");
}
