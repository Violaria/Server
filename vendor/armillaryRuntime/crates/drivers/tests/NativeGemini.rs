mod NativeSupport;
use ArmillaryCore::textMessage;
use ArmillaryDrivers::{ModelDriver, Native::GeminiDriver};
use NativeSupport::*;
use serde_json::{Value, json};
fn parts() -> Value {
    json!([{"text":"check","thought":true,"thoughtSignature":"thinking-signature"},{"functionCall":{"id":"native1","name":"Read","args":{"path":"evidence.txt"}},"thoughtSignature":"function-signature","future":false}])
}
fn response(parts: Value) -> Value {
    json!({"candidates":[{"index":0,"content":{"role":"model","parts":parts},"finishReason":"STOP","safetyRatings":[]}],"usageMetadata":{"promptTokenCount":50,"candidatesTokenCount":5,"thoughtsTokenCount":3,"cachedContentTokenCount":20},"modelVersion":"opaque","future":null})
}
async fn fixture() -> (Fixture, GeminiDriver) {
    let mut fixture = Fixture::new().await;
    fixture.context.snapshot.instance.driver = "Gemini".into();
    fixture.context.snapshot.instance.endpoint = fixture
        .context
        .snapshot
        .instance
        .endpoint
        .replace("/v1", "/v1beta");
    fixture.context.snapshot.instance.parameters =
        json!({"contextMeter":"utf8Estimate","stream":false,"idleTimeoutSeconds":1});
    fixture.context.snapshot.binding.contextTokens = 16384;
    fixture.context.snapshot.binding.parameters = json!({});
    *fixture.backend.chat.lock().await = (200, response(parts()).to_string());
    let driver = GeminiDriver {
        transport: fixture.driver.transport.clone(),
        responses: fixture.driver.responses.clone(),
    };
    (fixture, driver)
}
#[tokio::test]
async fn nativeGenerationConfigPartsSignaturesAndFunctionIdsSurviveRoundtrip() {
    let (mut fixture, driver) = fixture().await;
    fixture.context.snapshot.binding.parameters = json!({"generationConfig":{"temperature":0.2,"thinkingConfig":{"thinkingBudget":16},"responseMimeType":"application/json","future":null},"safetySettings":[{"category":"HARM_CATEGORY_HARASSMENT","threshold":"BLOCK_ONLY_HIGH"}],"future":{"false":false,"empty":[]}});
    let sink = Sink::default();
    let out = driver
        .inferMeasured(
            &fixture.context.inference(),
            &[textMessage("user", "question")],
            &[tool()],
            64,
            &sink,
        )
        .await
        .unwrap();
    assert_eq!(out.outputTokens, 8);
    let payload = driver
        .responses
        .replay(
            &fixture.context.inference(),
            &out.message,
            "gemini.generateContent",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(payload.continuation["content"]["parts"], parts());
    assert_eq!(fixture.artifacts.0.lock().await.len(), 1);
    let result=serde_json::from_value(json!({"id":"result","role":"tool","blocks":[{"kind":"toolResult","toolResult":{"callId":"native1","name":"Read","isError":false,"artifacts":[],"content":{"text":"evidence"}}}]})).unwrap();
    driver
        .inferMeasured(
            &fixture.context.inference(),
            &[out.message, result],
            &[tool()],
            64,
            &sink,
        )
        .await
        .unwrap();
    let requests = fixture.backend.requests.lock().await;
    assert_eq!(
        requests[0]["path"],
        "/prefix/v1beta/models/opaque:generateContent"
    );
    assert!(requests[0]["body"].get("model").is_none());
    assert!(requests[0]["body"].get("stream").is_none());
    assert_eq!(
        requests[0]["body"]["generationConfig"]["maxOutputTokens"],
        64
    );
    assert_eq!(
        requests[0]["body"]["tools"][0]["functionDeclarations"][0]["parametersJsonSchema"],
        tool().inputSchema
    );
    assert_eq!(
        requests[1]["body"]["contents"][0],
        json!({"role":"model","parts":parts()})
    );
    let result = &requests[1]["body"]["contents"][1]["parts"][0]["functionResponse"];
    assert_eq!(result["id"], "native1");
    assert_eq!(result["response"], json!({"text":"evidence"}));
    let events = sink.0.lock().await;
    let usage = &events.iter().find(|(key, _)| key == "usage").unwrap().1;
    assert_eq!(usage["quantities"][1]["quantity"], "8");
    assert_eq!(usage["quantities"][3]["includedIn"], "output");
}
#[tokio::test]
async fn streamingPartsKeepSignaturesAndGeneratedCallIdsAreStableInContinuation() {
    let (mut fixture, driver) = fixture().await;
    fixture.context.snapshot.instance.parameters["stream"] = json!(true);
    let chunks = [
        json!({"candidates":[{"index":0,"content":{"role":"model","parts":[{"text":"check","thought":true,"thoughtSignature":"thinking-signature"}]}}]}),
        json!({"candidates":[{"index":0,"content":{"role":"model","parts":[{"functionCall":{"name":"Read","args":{"path":"evidence.txt"}},"thoughtSignature":"opaque"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":50,"candidatesTokenCount":2,"thoughtsTokenCount":3}}),
    ];
    *fixture.backend.chat.lock().await = (
        200,
        chunks
            .iter()
            .map(|value| format!("data: {value}\n\n"))
            .collect(),
    );
    let out = driver
        .inferMeasured(
            &fixture.context.inference(),
            &[],
            &[tool()],
            64,
            &Sink::default(),
        )
        .await
        .unwrap();
    assert_eq!(out.outputTokens, 5);
    let call = out
        .message
        .blocks
        .iter()
        .find_map(|block| block.toolCall.as_ref())
        .unwrap()
        .clone();
    let payload = driver
        .responses
        .replay(
            &fixture.context.inference(),
            &out.message,
            "gemini.generateContent",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(payload.continuation["toolCalls"][0]["callId"], call.id);
    assert!(payload.continuation["toolCalls"][0]["nativeId"].is_null());
    assert_eq!(payload.events.len(), 2);
    let result=serde_json::from_value(json!({"id":"result","role":"tool","blocks":[{"kind":"toolResult","toolResult":{"callId":call.id,"name":"Read","isError":false,"artifacts":[],"content":{"text":"ok"}}}]})).unwrap();
    driver
        .inferMeasured(
            &fixture.context.inference(),
            &[out.message, result],
            &[tool()],
            64,
            &Sink::default(),
        )
        .await
        .unwrap();
    let requests = fixture.backend.requests.lock().await;
    assert_eq!(requests[0]["query"], "alt=sse");
    assert_eq!(
        requests[0]["path"],
        "/prefix/v1beta/models/opaque:streamGenerateContent"
    );
    assert!(
        requests[1]["body"]["contents"][1]["parts"][0]["functionResponse"]
            .get("id")
            .is_none()
    );
}
#[tokio::test]
async fn safetyFormsAndRawJsonRemainDistinctFromProviderReadiness() {
    let (mut fixture, driver) = fixture().await;
    let recipe = fixture.context.snapshot.binding.recipe.as_mut().unwrap();
    recipe.catalogRevision = Some("tabulariumBf1caa2@1".into());
    recipe.aliases =
        Some(serde_json::from_value(json!({"safety_harassment":"only_high"})).unwrap());
    driver
        .inferMeasured(
            &fixture.context.inference(),
            &[],
            &[tool()],
            64,
            &Sink::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        fixture.backend.requests.lock().await[0]["body"]["safetySettings"],
        json!([{"category":"HARM_CATEGORY_HARASSMENT","threshold":"BLOCK_ONLY_HIGH"}])
    );
    fixture.context.snapshot.binding.parameters["safetySettings"] = json!([]);
    driver
        .inferMeasured(
            &fixture.context.inference(),
            &[],
            &[tool()],
            64,
            &Sink::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        fixture.backend.requests.lock().await[1]["body"]["safetySettings"],
        json!([])
    );
}
#[tokio::test]
async fn safetyBlocksMultipleCandidatesAndPartialFunctionsCannotExecute() {
    let (mut fixture, driver) = fixture().await;
    for parameters in [
        json!({"generationConfig":{"candidateCount":2}}),
        json!({"generationConfig":{"responseModalities":["IMAGE"]}}),
        json!({"tools":[]}),
        json!({"cachedContent":"foreign"}),
        json!({"toolConfig":{"functionCallingConfig":{"allowedFunctionNames":["Shell"]}}}),
        json!({"generationConfig":{"maxOutputTokens":128}}),
    ] {
        fixture.context.snapshot.binding.parameters = parameters;
        assert!(
            driver
                .preflight(&fixture.context.inference(), &[], &[tool()], 64)
                .is_err()
        );
    }
    assert!(fixture.backend.requests.lock().await.is_empty());
    fixture.context.snapshot.binding.parameters = json!({});
    let mut truncated = response(parts());
    truncated["candidates"][0]["finishReason"] = json!("MAX_TOKENS");
    let mut multi = response(parts());
    multi["candidates"]
        .as_array_mut()
        .unwrap()
        .push(json!({"index":1}));
    let mut partial = parts();
    partial[1]["functionCall"]["partialArgs"] = json!([]);
    for value in [
        truncated,
        multi,
        response(partial),
        json!({"promptFeedback":{"blockReason":"SAFETY"}}),
        response(json!([{"inlineData":{"mimeType":"image/png","data":"ignored"}}])),
    ] {
        *fixture.backend.chat.lock().await = (200, value.to_string());
        assert!(
            driver
                .inferMeasured(
                    &fixture.context.inference(),
                    &[],
                    &[tool()],
                    64,
                    &Sink::default()
                )
                .await
                .is_err()
        );
    }
    assert!(fixture.artifacts.0.lock().await.is_empty());
    fixture.context.control.cancel.cancel();
    assert_eq!(
        driver
            .inferMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
            .await
            .unwrap_err()
            .code,
        "run.cancelled"
    );
}

#[tokio::test]
async fn truncatedFrameAfterTerminalCandidateCannotCommitTools() {
    let (mut fixture, driver) = fixture().await;
    fixture.context.snapshot.instance.parameters["stream"] = json!(true);
    *fixture.backend.chat.lock().await = (
        200,
        format!("data: {}\n\ndata: {{\"candidates\":", response(parts())),
    );
    assert!(
        driver
            .inferMeasured(
                &fixture.context.inference(),
                &[],
                &[tool()],
                64,
                &Sink::default()
            )
            .await
            .is_err()
    );
    assert!(fixture.artifacts.0.lock().await.is_empty());
}
