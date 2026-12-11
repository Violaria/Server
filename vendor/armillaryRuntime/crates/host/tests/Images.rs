#[path = "Support/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryCore::Gateway::{GatewayConfigurationStore, Ledger::GatewayLedger};
use ArmillaryCore::{Control, Id, Journal, Result, SessionContext};
use ArmillaryHost::{Host, HostConfig};
use ArmillaryProtocol::*;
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
const Png: &[u8] = &[
    0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
    0x00, 0x00, 0x00, 0x10, 0x00, 0x00, 0x00, 0x10, 0x08, 0x02, 0x00, 0x00, 0x00, 0x90, 0x91, 0x68,
    0x36, 0x00, 0x00, 0x00, 0x16, 0x49, 0x44, 0x41, 0x54, 0x78, 0x9c, 0x63, 0x90, 0xb3, 0x39, 0x41,
    0x12, 0x62, 0x18, 0xd5, 0x30, 0xaa, 0x61, 0xf8, 0x6a, 0x00, 0x00, 0x83, 0x05, 0x22, 0x10, 0xf6,
    0x3c, 0x33, 0x29, 0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4e, 0x44, 0xae, 0x42, 0x60, 0x82,
];
const PngBase64: &str = "iVBORw0KGgoAAAANSUhEUgAAABAAAAAQCAIAAACQkWg2AAAAFklEQVR4nGOQszlBEmIY1TCqYfhqAACDBSIQ9jwzKQAAAABJRU5ErkJggg==";

#[derive(Default)]
struct Backend {
    Requests: Mutex<Vec<Value>>,
}

async fn Generations(
    State(Shared): State<Arc<Backend>>,
    Json(Body): Json<Value>,
) -> axum::response::Response {
    Shared
        .Requests
        .lock()
        .await
        .push(json!({"Path":"generations","Body":Body}));
    if Body["Prompt"] == "Forbidden" {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"Error":{"Code":"moderation_blocked","Message":"Your request was rejected by the safety system.","type":"image_generation_user_error"}})),
        )
            .into_response();
    }
    let Count = Body["n"].as_u64().unwrap();
    let Data: Vec<_> = (0..Count).map(|_| json!({"b64_json":PngBase64})).collect();
    Json(json!({"created":1,"Data":Data,"Usage":{
        "input_tokens":20,"input_tokens_details":{"text_tokens":20,"image_tokens":0},
        "output_tokens":4160*Count,"output_tokens_details":{"image_tokens":4160*Count,"text_tokens":0}}}))
    .into_response()
}

async fn Edits(State(Shared): State<Arc<Backend>>, Headers: HeaderMap, Body: Bytes) -> Json<Value> {
    let Text = String::from_utf8_lossy(&Body);
    Shared.Requests.lock().await.push(json!({
        "Path":"edits",
        "multipart":Headers["content-type"].to_str().unwrap().starts_with("multipart/form-data"),
        "Images":Text.matches("name=\"image[]\"").count(),
        "png":Text.contains("Content-Type: image/png"),
        "Prompt":Text.contains("a red door"),
    }));
    Json(json!({"created":1,"Data":[{"b64_json":PngBase64}],"Usage":{
        "input_tokens":330,"input_tokens_details":{"text_tokens":30,"image_tokens":300},
        "output_tokens":1056,"output_tokens_details":{"image_tokens":1056,"text_tokens":0}}}))
}

async fn Gemini(
    Path(Action): Path<String>,
    State(Shared): State<Arc<Backend>>,
    Headers: HeaderMap,
    Json(Body): Json<Value>,
) -> Json<Value> {
    Shared
        .Requests
        .lock()
        .await
        .push(json!({"Path":Action,"Key":Headers.contains_key("x-goog-api-key"),"Body":Body}));
    if Body["contents"][0]["parts"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()["Text"]
        == "Forbidden"
    {
        return Json(
            json!({"promptFeedback":{"blockReason":"PROHIBITED_CONTENT"},"usageMetadata":{"promptTokenCount":3,"totalTokenCount":3}}),
        );
    }
    Json(json!({
        "candidates":[{"content":{"role":"model","parts":[
            {"text":"Composing the scene.","thought":true},
            {"inlineData":{"mimeType":"image/png","data":PngBase64}}]},"finishReason":"STOP"}],
        "usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":1120,"thoughtsTokenCount":40,
            "promptTokensDetails":[{"modality":"TEXT","tokenCount":10}],
            "candidatesTokensDetails":[{"modality":"IMAGE","tokenCount":1120}]}
    }))
}

fn Definition() -> Value {
    let Size = json!({"type":"string","pattern":"^(auto|[1-9][0-9]{2,3}x[1-9][0-9]{2,3})$"});
    let Quality = json!({"enum":["Auto","low","medium","high"]});
    let Format = json!({"enum":["png","jpeg"]});
    let Artifact = json!({"type":"string","minLength":1,"maxLength":128});
    json!({"Id":"Image.Generate","Revision":1,"Version":"1.0.0","Streaming":false,"SideEffect":"None",
        "InputSchema":{"type":"object","properties":{"Prompt":{"type":"string","minLength":1,"maxLength":32000},
            "Size":Size,"quality":Quality,"Count":{"type":"integer","minimum":1,"maximum":4},
            "references":{"type":"array","items":Artifact,"minItems":1,"maxItems":14,"uniqueItems":true},
            "background":{"enum":["Auto","opaque","transparent"]},"Format":Format},
            "required":["Prompt"],"additionalProperties":false},
        "ParametersSchema":{"type":"object","properties":{"Size":Size,"quality":Quality,"Format":Format},"required":[],"additionalProperties":false},
        "OutputSchema":{"type":"object","properties":{"Images":{"type":"array","items":Artifact,"minItems":1,"maxItems":4},
            "revisedPrompt":{"type":"string","maxLength":32000}},"required":["Images"],"additionalProperties":false}})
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

fn Publish(Kind: &str, Value: Value) -> GatewayPublishRequest {
    serde_json::from_value(json!({"OperationId":format!("{Kind}-{}",Value["Id"].as_str().unwrap()),"ExpectedRevision":0,"Configuration":{"Kind":Kind,"Value":Value}})).unwrap()
}

impl Fixture {
    async fn New() -> Self {
        let Dir = tempfile::tempdir().unwrap();
        let Backend = Arc::new(Backend::default());
        let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let Endpoint = format!("http://{}", Listener.local_addr().unwrap());
        let Router = Router::new()
            .route("/v1/images/generations", post(Generations))
            .route("/v1/images/edits", post(Edits))
            .route("/v1beta/models/{action}", post(Gemini))
            .with_state(Backend.clone());
        let Task = tokio::spawn(async move {
            axum::serve(Listener, Router).await.unwrap();
        });
        let Config: HostConfig = serde_json::from_value(json!({"DataDir":Dir.path().join("data"),"Workspaces":{"work":Dir.path()},"capabilityDescription":"Call a configured capability by alias and typed input."})).unwrap();
        let Host = Host::Open(Config, Default::default()).await.unwrap();
        let Cloud = json!({"contextMeter":"Utf8Estimate","idleTimeoutSeconds":120});
        for (Name, Driver, Parameters) in [
            ("Chat", "vLLM", json!({"contextMeter":"Utf8Estimate"})),
            ("openai", "OpenAI", Cloud.clone()),
            ("gemini", "Gemini", Cloud),
        ] {
            Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, "Instances",0,json!({"Id":Name,"Revision":1,"Driver":Driver,"Endpoint":Endpoint,"ResourceGroup":Name,"MaxConcurrency":2,"Parameters":Parameters})).await.unwrap();
        }
        Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, "Bindings",0,json!({"Id":"brain","Revision":1,"Instance":{"Id":"Chat","Revision":1},"ProviderModel":"brain","ContextTokens":65536,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}})).await.unwrap();
        Host.PublishConfig(
            &ArmillaryHost::Caller::LocalOwner,
            "Capabilities",
            0,
            Definition(),
        )
        .await
        .unwrap();
        for (Name, Instance, Driver, Model, Parameters) in [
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
            Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, "CapabilityBindings",0,json!({"Id":Name,"Revision":1,"Capability":{"Id":"Image.Generate","Revision":1},"Instance":{"Id":Instance,"Revision":1},"Driver":Driver,"Model":Model,"Parameters":Parameters,"TimeoutSeconds":30,"MaxOutputBytes":1048576})).await.unwrap();
        }
        crate::ModelRoutes::Single(&Host.Store, "brain", 1).await;
        Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, "Recipes",0,json!({"Id":"Agent","Revision":1,"ModelRoute":{"Id":"brain","Revision":1},"CapabilityBindings":{"draw":{"Id":"draw","Revision":1},"paint":{"Id":"paint","Revision":1}},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["CallCapability"],"RequireApproval":[]},"Budget":{"MaxTurns":4,"MaxOutputTokens":4096,"TimeoutSeconds":10}})).await.unwrap();
        let Store = &Host.Store;
        Store.PublishGatewayConfiguration(&Publish("Quotas", json!({"Id":"budget","Revision":1,"Enabled":true,"Limits":[{"Id":"monthlyCost","Metric":"Cost","Unit":"Currency","Limit":"3","PeriodSeconds":2678400,"PeriodAnchorUnixMs":0,"TimeZone":"UTC","Currency":"USD","Calendar":"Month"}]}))).await.unwrap();
        Store.PublishGatewayConfiguration(&Publish("InstancePolicies", json!({"Id":"openai","Revision":1,"Instance":{"Id":"openai","Revision":1},"Enabled":true,"QuotaGroup":{"Id":"budget","Revision":1}}))).await.unwrap();
        for (Id, Metric, Rate, Exclude) in [
            (
                "ImageTestInput",
                "Input",
                "0.000005",
                Some("imageInputTokens"),
            ),
            ("ImageTestImageInput", "imageInputTokens", "0.000008", None),
            (
                "ImageTestOutput",
                "Output",
                "0.00003",
                Some("imageOutputTokens"),
            ),
            ("ImageTestImageOutput", "imageOutputTokens", "0.00003", None),
        ] {
            let mut Price = json!({"Id":Id,"Revision":1,"Instance":{"Id":"openai","Revision":1},"Model":"gpt-image-test","Metric":Metric,"Unit":"Token","Currency":"USD","PricePerUnit":Rate,"EffectiveFromUnixMs":0});
            if let Some(Exclude) = Exclude {
                Price["ExcludeMetrics"] = json!([Exclude]);
            }
            Store
                .PublishGatewayConfiguration(&Publish("Prices", Price))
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
    async fn Session(&self) -> SessionContext {
        let Session = self
            .Host
            .CreateSession(
                &ArmillaryHost::Caller::LocalOwner,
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
            .unwrap();
        let Context = SessionContext {
            WorktreeId: None,
            ModelTools: Default::default(),
            GatewaySelection: None,
            ModelControls: None,
            Snapshot: self.Host.Store.SessionSnapshot(&Session.Id).await.unwrap(),
            SessionId: Session.Id,
            RunId: Id(),
            WorkspaceId: "work".into(),
            Control: Arc::new(Control::default()),
        };
        let (Run, _) = self
            .Host
            .Store
            .AcceptRun(
                &Context.SessionId,
                &Context.RunId,
                &serde_json::from_value(json!({"Input":"image fixture"})).unwrap(),
            )
            .await
            .unwrap();
        self.Host
            .Store
            .Journal(&Context.SessionId, &Run.Id)
            .Transition(RunState::Running, None)
            .await
            .unwrap();
        SessionContext {
            RunId: Run.Id,
            ..Context
        }
    }
    async fn Call(
        &self,
        Context: &SessionContext,
        Binding: &str,
        Input: Value,
    ) -> Result<CapabilityResult> {
        self.Host
            .Capabilities
            .Call(
                Context,
                &Id(),
                &CapabilityCall {
                    Binding: Binding.into(),
                    Input,
                },
            )
            .await
    }
    async fn Output(&self, Result: &CapabilityResult) -> Value {
        serde_json::from_slice(
            &self
                .Host
                .Artifact(
                    &ArmillaryHost::Caller::LocalOwner,
                    &Result.Output.Owner.Id,
                    &Result.Output.Id,
                )
                .await
                .unwrap()
                .1,
        )
        .unwrap()
    }
}

fn Amount(Value: &str) -> f64 {
    Value.parse().unwrap()
}

#[tokio::test]
async fn OpenAiImagesAreSessionArtifactsReservedByCountAndPricedByImageTokens() {
    let Fixture = Fixture::New().await;
    let Session = Fixture.Session().await;
    let Result = Fixture
        .Call(
            &Session,
            "draw",
            json!({"Prompt":"a lighthouse at dusk","Count":2}),
        )
        .await
        .unwrap();
    let Images = Result.Artifacts.clone().unwrap();
    assert_eq!(Images.len(), 2);
    for Image in &Images {
        assert_eq!(Image.MediaType, "image/png");
        assert_eq!(Image.Metadata["Kind"], "MediaResult");
        assert_eq!(Image.Metadata["Provider"], "OpenAI-Images");
    }
    let Output = Fixture.Output(&Result).await;
    assert_eq!(
        Output["Images"],
        json!(
            Images
                .iter()
                .map(|Image| Image.Id.clone())
                .collect::<Vec<_>>()
        )
    );
    let Request = Fixture.Backend.Requests.lock().await[0].clone();
    assert_eq!(
        Request,
        json!({"Path":"generations","Body":{"model":"gpt-image-test","prompt":"a lighthouse at dusk","n":2,"size":"auto","quality":"high","output_format":"png"}})
    );
    // Four high-quality images reserve more than the remaining budget; one fits.
    assert_eq!(
        Fixture
            .Call(
                &Session,
                "draw",
                json!({"Prompt":"a lighthouse at dusk","Count":4})
            )
            .await
            .unwrap_err()
            .Code,
        "Gateway.QuotaExceeded"
    );
    assert_eq!(Fixture.Backend.Requests.lock().await.len(), 1);
    Fixture
        .Call(&Session, "draw", json!({"Prompt":"a lighthouse at dusk"}))
        .await
        .unwrap();
    let Ledger = Fixture
        .Host
        .Store
        .GatewayUsage(
            &serde_json::from_value(
                json!({"FromUnixMs":0,"UntilUnixMs":9007199254740991_u64,"Limit":100}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let mut Settled: Vec<_> = Ledger
        .Items
        .iter()
        .filter(|Entry| Entry.Attempt.State == GatewayAttemptState::Settled)
        .collect();
    Settled.sort_by_key(|Entry| Entry.Attempt.Reservations[0].Quantity.len());
    assert_eq!(Settled.len(), 2);
    let First = Settled
        .iter()
        .find(|Entry| Entry.Attempt.Reservations[0].Quantity.starts_with("1.99"))
        .expect("two images reserve 20 input and 2 × 33280 output tokens");
    // 20 input tokens at the image rate and 66560 output tokens at $30/M.
    assert!((Amount(&First.Attempt.Reservations[0].Quantity) - 1.99696).abs() < 1e-9);
    let Usage = First.Attempt.Usage.as_ref().unwrap();
    let Quantity = |Metric: &str| {
        Usage
            .Quantities
            .iter()
            .find(|Quantity| Quantity.Metric == Metric)
            .unwrap()
            .Quantity
            .clone()
            .unwrap()
    };
    assert_eq!(Quantity("imageOutputTokens"), "8320");
    assert_eq!(Quantity("imageInputTokens"), "0");
    let Cost = &First.Attempt.Costs.as_ref().unwrap()[0];
    // 20 text input tokens at $5/M and 8320 image output tokens at $30/M.
    assert!((Amount(Cost.Amount.as_deref().unwrap()) - 0.2497).abs() < 1e-9);
}

#[tokio::test]
async fn OpenAiReferencesGoToEditsAndModerationIsARefusal() {
    let Fixture = Fixture::New().await;
    let Session = Fixture.Session().await;
    let Reference = Fixture
        .Host
        .ImportSessionAttachment(
            &ArmillaryHost::Caller::LocalOwner,
            &Session.SessionId,
            Png.to_vec(),
        )
        .await
        .unwrap();
    let Result = Fixture
        .Call(
            &Session,
            "draw",
            json!({"Prompt":"a red door","references":[Reference.Id],"quality":"medium"}),
        )
        .await
        .unwrap();
    assert_eq!(Result.Artifacts.as_ref().unwrap().len(), 1);
    assert_ne!(Result.Artifacts.as_ref().unwrap()[0].Id, Reference.Id);
    assert_eq!(
        Fixture.Backend.Requests.lock().await[0],
        json!({"Path":"edits","multipart":true,"Images":1,"png":true,"Prompt":true})
    );
    let Refusal = Fixture
        .Call(&Session, "draw", json!({"Prompt":"Forbidden"}))
        .await
        .unwrap_err();
    assert_eq!(Refusal.Code, "Image.Refused");
    assert_eq!(Refusal.Params["Reason"], "moderation_blocked");
    let Size = Fixture
        .Call(
            &Session,
            "draw",
            json!({"Prompt":"wide","Size":"1000x1000"}),
        )
        .await
        .unwrap_err();
    assert_eq!(Size.Code, "Gateway.CandidateRejected");
    assert_eq!(Size.Params["cause"], "Capability.Input");
    assert_eq!(Fixture.Backend.Requests.lock().await.len(), 2);
}

#[tokio::test]
async fn GeminiMakesOneRequestPerImageWithAspectAndResolution() {
    let Fixture = Fixture::New().await;
    let Session = Fixture.Session().await;
    let Result = Fixture
        .Call(
            &Session,
            "paint",
            json!({"Prompt":"a harbour","Count":2,"Size":"1920x1080"}),
        )
        .await
        .unwrap();
    assert_eq!(Result.Artifacts.as_ref().unwrap().len(), 2);
    let Requests = Fixture.Backend.Requests.lock().await.clone();
    assert_eq!(Requests.len(), 2);
    for Request in &Requests {
        assert_eq!(Request["Path"], "gemini-image:generateContent");
        assert_eq!(
            Request["Body"]["generationConfig"],
            json!({"responseModalities":["IMAGE"],"imageConfig":{"aspectRatio":"16:9","imageSize":"2K"}})
        );
    }
    assert_eq!(Result.Usage["promptTokenCount"], 20);
    assert_eq!(
        Result.Usage["candidatesTokensDetails"],
        json!([{"modality":"IMAGE","tokenCount":2240}])
    );
    let Refusal = Fixture
        .Call(&Session, "paint", json!({"Prompt":"Forbidden"}))
        .await
        .unwrap_err();
    assert_eq!(Refusal.Code, "Image.Refused");
    assert_eq!(Refusal.Params["Reason"], "PROHIBITED_CONTENT");
}
