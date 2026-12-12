mod NativeSupport;
use ArmillaryDrivers::{ModelDriver, Native::GeminiDriver};
use ArmillaryServerPorts::TextMessage;
use NativeSupport::*;
use serde_json::{Value, json};
fn Parts() -> Value {
    json!([{"text":"check","thought":true,"thoughtSignature":"thinking-signature"},{"functionCall":{"id":"native1","name":"Read","args":{"path":"evidence.txt"}},"thoughtSignature":"function-signature","future":false}])
}
fn Response(Parts: Value) -> Value {
    json!({"candidates":[{"index":0,"content":{"role":"model","parts":Parts},"finishReason":"STOP","safetyRatings":[]}],"usageMetadata":{"promptTokenCount":50,"candidatesTokenCount":5,"thoughtsTokenCount":3,"cachedContentTokenCount":20},"modelVersion":"opaque","future":null})
}
async fn Fixture() -> (Fixture, GeminiDriver) {
    let mut Fixture = Fixture::New().await;
    Fixture.Context.Snapshot.Instance.Driver = "Gemini".into();
    Fixture.Context.Snapshot.Instance.Endpoint = Fixture
        .Context
        .Snapshot
        .Instance
        .Endpoint
        .replace("/v1", "/v1beta");
    Fixture.Context.Snapshot.Instance.Parameters =
        json!({"ContextMeter":"Utf8Estimate","Stream":false,"IdleTimeoutSeconds":1});
    Fixture.Context.Snapshot.Binding.ContextTokens = 16384;
    Fixture.Context.Snapshot.Binding.Parameters = json!({});
    *Fixture.Backend.Chat.lock().await = (200, Response(Parts()).to_string());
    let Driver = GeminiDriver {
        Transport: Fixture.Driver.Transport.clone(),
        Responses: Fixture.Driver.Responses.clone(),
    };
    (Fixture, Driver)
}
#[tokio::test]
async fn NativeGenerationConfigPartsSignaturesAndFunctionIdsSurviveRoundtrip() {
    let (mut Fixture, Driver) = Fixture().await;
    Fixture.Context.Snapshot.Binding.Parameters = json!({"generationConfig":{"temperature":0.2,"thinkingConfig":{"thinkingBudget":16},"responseMimeType":"application/json","future":null},"safetySettings":[{"category":"HARM_CATEGORY_HARASSMENT","threshold":"BLOCK_ONLY_HIGH"}],"future":{"false":false,"empty":[]}});
    let Recorder = Sink::default();
    let Out = Driver
        .InferMeasured(
            &Fixture.Context.Inference(),
            &[TextMessage("User", "question")],
            &[Tool()],
            64,
            &Recorder,
        )
        .await
        .unwrap();
    assert_eq!(Out.OutputTokens, 8);
    let Payload = Driver
        .Responses
        .Replay(
            &Fixture.Context.Inference(),
            &Out.Message,
            "gemini.generateContent",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Payload.Continuation["content"]["parts"], Parts());
    assert_eq!(Fixture.Artifacts.0.lock().await.len(), 1);
    let Result=serde_json::from_value(json!({"Id":"result","Role":"Tool","Blocks":[{"Kind":"ToolResult","ToolResult":{"CallId":"native1","Name":"Read","IsError":false,"Artifacts":[],"Content":{"text":"evidence"}}}]})).unwrap();
    Driver
        .InferMeasured(
            &Fixture.Context.Inference(),
            &[Out.Message, Result],
            &[Tool()],
            64,
            &Recorder,
        )
        .await
        .unwrap();
    let Requests = Fixture.Backend.Requests.lock().await;
    assert_eq!(
        Requests[0]["path"],
        "/prefix/v1beta/models/opaque:generateContent"
    );
    assert!(Requests[0]["body"].get("model").is_none());
    assert!(Requests[0]["body"].get("stream").is_none());
    assert_eq!(
        Requests[0]["body"]["generationConfig"]["maxOutputTokens"],
        64
    );
    assert_eq!(
        Requests[0]["body"]["tools"][0]["functionDeclarations"][0]["parametersJsonSchema"],
        Tool().InputSchema
    );
    assert_eq!(
        Requests[1]["body"]["contents"][0],
        json!({"role":"model","parts":Parts()})
    );
    let Result = &Requests[1]["body"]["contents"][1]["parts"][0]["functionResponse"];
    assert_eq!(Result["id"], "native1");
    assert_eq!(Result["response"], json!({"text":"evidence"}));
    let Events = Recorder.0.lock().await;
    let Usage = &Events.iter().find(|(Key, _)| Key == "usage").unwrap().1;
    assert_eq!(Usage["Quantities"][1]["Quantity"], "8");
    assert_eq!(Usage["Quantities"][3]["IncludedIn"], "Output");
}
#[tokio::test]
async fn StreamingPartsKeepSignaturesAndGeneratedCallIdsAreStableInContinuation() {
    let (mut Fixture, Driver) = Fixture().await;
    Fixture.Context.Snapshot.Instance.Parameters["Stream"] = json!(true);
    let Chunks = [
        json!({"candidates":[{"index":0,"content":{"role":"model","parts":[{"text":"check","thought":true,"thoughtSignature":"thinking-signature"}]}}]}),
        json!({"candidates":[{"index":0,"content":{"role":"model","parts":[{"functionCall":{"name":"Read","args":{"path":"evidence.txt"}},"thoughtSignature":"opaque"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":50,"candidatesTokenCount":2,"thoughtsTokenCount":3}}),
    ];
    *Fixture.Backend.Chat.lock().await = (
        200,
        Chunks
            .iter()
            .map(|Value| format!("data: {Value}\n\n"))
            .collect(),
    );
    let Out = Driver
        .InferMeasured(
            &Fixture.Context.Inference(),
            &[],
            &[Tool()],
            64,
            &Sink::default(),
        )
        .await
        .unwrap();
    assert_eq!(Out.OutputTokens, 5);
    let Call = Out
        .Message
        .Blocks
        .iter()
        .find_map(|Block| Block.ToolCall.as_ref())
        .unwrap()
        .clone();
    let Payload = Driver
        .Responses
        .Replay(
            &Fixture.Context.Inference(),
            &Out.Message,
            "gemini.generateContent",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Payload.Continuation["toolCalls"][0]["callId"], Call.Id);
    assert!(Payload.Continuation["toolCalls"][0]["nativeId"].is_null());
    assert_eq!(Payload.Events.len(), 2);
    let Result=serde_json::from_value(json!({"Id":"result","Role":"Tool","Blocks":[{"Kind":"ToolResult","ToolResult":{"CallId":Call.Id,"Name":"Read","IsError":false,"Artifacts":[],"Content":{"text":"ok"}}}]})).unwrap();
    Driver
        .InferMeasured(
            &Fixture.Context.Inference(),
            &[Out.Message, Result],
            &[Tool()],
            64,
            &Sink::default(),
        )
        .await
        .unwrap();
    let Requests = Fixture.Backend.Requests.lock().await;
    assert_eq!(Requests[0]["query"], "alt=sse");
    assert_eq!(
        Requests[0]["path"],
        "/prefix/v1beta/models/opaque:streamGenerateContent"
    );
    assert!(
        Requests[1]["body"]["contents"][1]["parts"][0]["functionResponse"]
            .get("id")
            .is_none()
    );
}
#[tokio::test]
async fn SafetyFormsAndRawJsonRemainDistinctFromProviderReadiness() {
    let (mut Fixture, Driver) = Fixture().await;
    let Recipe = Fixture.Context.Snapshot.Binding.Recipe.as_mut().unwrap();
    Recipe.CatalogRevision = Some("tabulariumBf1caa2@1".into());
    Recipe.Aliases =
        Some(serde_json::from_value(json!({"safety_harassment":"only_high"})).unwrap());
    Driver
        .InferMeasured(
            &Fixture.Context.Inference(),
            &[],
            &[Tool()],
            64,
            &Sink::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        Fixture.Backend.Requests.lock().await[0]["body"]["safetySettings"],
        json!([{"category":"HARM_CATEGORY_HARASSMENT","threshold":"BLOCK_ONLY_HIGH"}])
    );
    Fixture.Context.Snapshot.Binding.Parameters["safetySettings"] = json!([]);
    Driver
        .InferMeasured(
            &Fixture.Context.Inference(),
            &[],
            &[Tool()],
            64,
            &Sink::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        Fixture.Backend.Requests.lock().await[1]["body"]["safetySettings"],
        json!([])
    );
}
#[tokio::test]
async fn SafetyBlocksMultipleCandidatesAndPartialFunctionsCannotExecute() {
    let (mut Fixture, Driver) = Fixture().await;
    for Parameters in [
        json!({"generationConfig":{"candidateCount":2}}),
        json!({"generationConfig":{"responseModalities":["IMAGE"]}}),
        json!({"tools":[]}),
        json!({"cachedContent":"foreign"}),
        json!({"toolConfig":{"functionCallingConfig":{"allowedFunctionNames":["Shell"]}}}),
        json!({"generationConfig":{"maxOutputTokens":128}}),
    ] {
        Fixture.Context.Snapshot.Binding.Parameters = Parameters;
        assert!(
            Driver
                .Preflight(&Fixture.Context.Inference(), &[], &[Tool()], 64)
                .is_err()
        );
    }
    assert!(Fixture.Backend.Requests.lock().await.is_empty());
    Fixture.Context.Snapshot.Binding.Parameters = json!({});
    let mut Truncated = Response(Parts());
    Truncated["candidates"][0]["finishReason"] = json!("MAX_TOKENS");
    let mut Multi = Response(Parts());
    Multi["candidates"]
        .as_array_mut()
        .unwrap()
        .push(json!({"index":1}));
    let mut Partial = Parts();
    Partial[1]["functionCall"]["partialArgs"] = json!([]);
    for Value in [
        Truncated,
        Multi,
        Response(Partial),
        json!({"promptFeedback":{"blockReason":"SAFETY"}}),
        Response(json!([{"inlineData":{"mimeType":"image/png","data":"ignored"}}])),
    ] {
        *Fixture.Backend.Chat.lock().await = (200, Value.to_string());
        assert!(
            Driver
                .InferMeasured(
                    &Fixture.Context.Inference(),
                    &[],
                    &[Tool()],
                    64,
                    &Sink::default()
                )
                .await
                .is_err()
        );
    }
    assert!(Fixture.Artifacts.0.lock().await.is_empty());
    Fixture.Context.Control.Cancel.cancel();
    assert_eq!(
        Driver
            .InferMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
            .await
            .unwrap_err()
            .Code,
        "Run.Cancelled"
    );
}

#[tokio::test]
async fn TruncatedFrameAfterTerminalCandidateCannotCommitTools() {
    let (mut Fixture, Driver) = Fixture().await;
    Fixture.Context.Snapshot.Instance.Parameters["Stream"] = json!(true);
    *Fixture.Backend.Chat.lock().await = (
        200,
        format!("data: {}\n\ndata: {{\"candidates\":", Response(Parts())),
    );
    assert!(
        Driver
            .InferMeasured(
                &Fixture.Context.Inference(),
                &[],
                &[Tool()],
                64,
                &Sink::default()
            )
            .await
            .is_err()
    );
    assert!(Fixture.Artifacts.0.lock().await.is_empty());
}
