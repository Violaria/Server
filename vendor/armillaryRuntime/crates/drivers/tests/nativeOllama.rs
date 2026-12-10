mod nativeSupport;
use armillaryCore::textMessage;
use armillaryDrivers::{ModelDriver, native::OllamaDriver};
use armillaryProtocol::Message;
use nativeSupport::*;
use serde_json::{Value, json};
use std::time::Duration;

async fn fixture() -> (Fixture, OllamaDriver) {
    let mut fixture = Fixture::new().await;
    fixture.context.snapshot.instance.driver = "Ollama".into();
    fixture.context.snapshot.instance.endpoint = fixture
        .context
        .snapshot
        .instance
        .endpoint
        .replace("/v1", "/api");
    fixture.context.snapshot.instance.parameters["contextMeter"] = json!("utf8Estimate");
    fixture.context.snapshot.binding.contextTokens = 8192;
    *fixture.backend.chat.lock().await=(200,json!({"model":"opaque:latest","message":{"role":"assistant","content":"done"},"done":true,"done_reason":"stop","prompt_eval_count":50,"eval_count":4}).to_string());
    let driver = OllamaDriver {
        transport: fixture.driver.transport.clone(),
        responses: fixture.driver.responses.clone(),
    };
    (fixture, driver)
}

#[tokio::test]
async fn nativeOptionsThinkFormatAndUnknownParametersKeepTheirApiShape() {
    let (mut fixture, driver) = fixture().await;
    fixture.context.snapshot.binding.parameters = json!({"stream":false,"think":"model-defined-future-level","format":{"type":"object","properties":{"answer":{"type":"string"}}},"keep_alive":"5m","options":{"num_predict":12,"num_ctx":4096,"temperature":0,"future":{"x":false}},"unknown":{"array":[],"null":null}});
    let input = [textMessage("user", "hello")];
    let check = driver
        .preflight(&fixture.context.inference(), &input, &[tool()], 64)
        .unwrap();
    assert_eq!(check.outputTokens, 12);
    let measurement = driver
        .measure(&fixture.context.inference(), &input, &[tool()], 64)
        .await
        .unwrap();
    assert_eq!(measurement.source, "utf8Estimate");
    assert_eq!(measurement.effectiveContextTokens, 4096);
    assert_eq!(measurement.configuredContextTokens, 8192);
    assert_eq!(measurement.reservedOutputTokens, 12);
    assert!(fixture.backend.requests.lock().await.is_empty());
    let out = driver
        .infer(
            &fixture.context.inference(),
            &input,
            &[tool()],
            64,
            &Sink::default(),
        )
        .await
        .unwrap();
    assert_eq!(out.outputTokens, 4);
    let requests = fixture.backend.requests.lock().await;
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0]["path"], "/prefix/api/chat");
    for key in ["options", "think", "format", "keep_alive", "unknown"] {
        assert_eq!(
            requests[0]["body"][key],
            fixture.context.snapshot.binding.parameters[key]
        );
    }
    assert_eq!(requests[0]["body"]["truncate"], false);
    assert_eq!(requests[0]["body"]["shift"], false);
}

#[tokio::test]
async fn ndjsonThinkingToolsUsageAndExactReplayUseOllamaSemantics() {
    let (mut fixture, driver) = fixture().await;
    fixture.context.snapshot.binding.parameters = json!({"stream":true,"think":false});
    let lines = [
        json!({"model":"opaque:latest","message":{"role":"assistant","thinking":"hidden thought","content":""},"done":false}),
        json!({"model":"opaque:latest","message":{"role":"assistant","content":"星","tool_calls":[{"function":{"index":0,"name":"Read","arguments":{"path":"proof"}}}],"extension":{"x":true}},"done":false}),
        json!({"model":"opaque:latest","message":{"role":"assistant","content":""},"done":true,"done_reason":"stop","prompt_eval_count":50,"prompt_eval_cached_count":20,"eval_count":8,"total_duration":1000,"eval_duration":700,"load_duration":100}),
    ];
    *fixture.backend.chat.lock().await = (
        200,
        lines
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n"),
    );
    let sink = Sink::default();
    let out = driver
        .inferMeasured(&fixture.context.inference(), &[], &[tool()], 64, &sink)
        .await
        .unwrap();
    assert_eq!(out.outputTokens, 8);
    let payload = driver
        .responses
        .replay(&fixture.context.inference(), &out.message, "ollama.chat")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(payload.events.len(), 3);
    assert_eq!(payload.events[0].data, lines[0].to_string());
    assert_eq!(
        payload.continuation["message"]["thinking"],
        "hidden thought"
    );
    assert_eq!(
        payload.continuation["message"]["tool_calls"][0]["function"]["arguments"],
        json!({"path":"proof"})
    );
    let call = out
        .message
        .blocks
        .iter()
        .find_map(|block| block.toolCall.as_ref())
        .unwrap();
    let result:Message=serde_json::from_value(json!({"id":"t","role":"tool","blocks":[{"kind":"toolResult","toolResult":{"callId":call.id,"name":"Read","isError":false,"artifacts":[],"content":{"text":"proof"}}}]})).unwrap();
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
    assert_eq!(
        requests[1]["body"]["messages"][0],
        payload.continuation["message"]
    );
    assert_eq!(requests[1]["body"]["messages"][1]["tool_name"], "Read");
    assert!(
        requests[1]["body"]["messages"][1]
            .get("tool_call_id")
            .is_none()
    );
    let usages = sink.0.lock().await;
    let ledger = &usages.iter().find(|(key, _)| key == "usage").unwrap().1;
    assert!(!ledger.to_string().contains("hidden thought"));
    assert!(ledger["raw"]["native"].get("message").is_none());
    assert!(
        ledger["quantities"]
            .as_array()
            .unwrap()
            .iter()
            .any(|quantity| quantity["metric"] == "cacheRead"
                && quantity["quantity"] == "20"
                && quantity["includedIn"] == "input")
    );
}

#[tokio::test]
async fn invalidBudgetsOwnedInputsAndRenderOnlyModesFailBeforeDispatch() {
    let (mut fixture, driver) = fixture().await;
    for parameters in [
        json!({"options":{"num_predict":-1}}),
        json!({"options":{"num_predict":65}}),
        json!({"options":{"num_ctx":0}}),
        json!({"think":1}),
        json!({"model":"other"}),
        json!({"messages":[]}),
        json!({"tools":[]}),
        json!({"_debug_render_only":true}),
    ] {
        fixture.context.snapshot.binding.parameters = parameters;
        assert!(
            driver
                .preflight(&fixture.context.inference(), &[], &[], 64)
                .is_err()
        );
    }
    assert!(fixture.backend.requests.lock().await.is_empty());
}

#[tokio::test]
async fn incompleteBadFramesAndMissingTerminalAreNotSuccessfulResponses() {
    let (mut fixture, driver) = fixture().await;
    fixture.context.snapshot.binding.parameters = json!({"stream":true});
    for raw in [json!({"model":"opaque","message":{"role":"assistant","content":"partial"},"done":false}).to_string(),"{\"error\":\"private upstream text\"}".into(),json!({"model":"other","message":{"role":"assistant","content":"x"},"done":true,"done_reason":"stop"}).to_string(),json!({"model":"opaque","message":{"role":"assistant","tool_calls":[{"function":{"name":"Read","arguments":"incomplete"}}]},"done":true,"done_reason":"stop"}).to_string(),"{\"done\":true".into()] {
  *fixture.backend.chat.lock().await=(200,raw);assert!(driver.inferMeasured(&fixture.context.inference(),&[],&[],64,&Sink::default()).await.is_err());
 }
    assert!(fixture.artifacts.0.lock().await.is_empty());
    *fixture.backend.chat.lock().await=(200,json!({"model":"opaque","message":{"role":"assistant","tool_calls":[{"function":{"name":"Read","arguments":{"path":"proof"}}}]},"done":true,"done_reason":"length"}).to_string());
    assert!(
        driver
            .inferMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
            .await
            .is_err()
    );
    assert!(fixture.artifacts.0.lock().await.is_empty());
}

#[tokio::test]
async fn cancellationAndDeclaredContextLimitAreEnforced() {
    let (mut fixture, driver) = fixture().await;
    fixture.context.snapshot.binding.parameters = json!({"stream":false,"options":{"num_ctx":100}});
    assert!(
        !driver
            .measure(
                &fixture.context.inference(),
                &[textMessage("user", "a".repeat(300))],
                &[],
                64
            )
            .await
            .unwrap()
            .fits
    );
    assert!(
        driver
            .infer(
                &fixture.context.inference(),
                &[textMessage("user", "a".repeat(300))],
                &[],
                64,
                &Sink::default()
            )
            .await
            .is_err()
    );
    assert!(fixture.backend.requests.lock().await.is_empty());
    *fixture.backend.delay.lock().await = Duration::from_secs(3);
    let cancel = fixture.context.control.cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        cancel.cancel();
    });
    assert_eq!(
        driver
            .inferMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
            .await
            .unwrap_err()
            .code,
        "run.cancelled"
    );
    assert!(fixture.artifacts.0.lock().await.is_empty());
}
