mod nativeSupport;
#[path = "nativeChatApis/outputSchema.rs"]
mod outputSchema;
use armillaryCore::textMessage;
use armillaryDrivers::{
    ModelDriver,
    native::{DeepSeekDriver, TensorRtDriver},
};
use nativeSupport::*;
use serde_json::{Value, json};

async fn fixture(deepseek: bool) -> (Fixture, Box<dyn ModelDriver>) {
    let mut fixture = Fixture::new().await;
    fixture.context.snapshot.instance.driver =
        if deepseek { "DeepSeek" } else { "TensorRT-LLM" }.into();
    fixture.context.snapshot.instance.parameters["contextMeter"] = json!("utf8Estimate");
    fixture.context.snapshot.binding.contextTokens = 16384;
    let driver: Box<dyn ModelDriver> = if deepseek {
        Box::new(DeepSeekDriver {
            transport: fixture.driver.transport.clone(),
            responses: fixture.driver.responses.clone(),
        })
    } else {
        Box::new(TensorRtDriver {
            transport: fixture.driver.transport.clone(),
            responses: fixture.driver.responses.clone(),
        })
    };
    (fixture, driver)
}
#[tokio::test]
async fn independentNativeParametersRemainLosslessInActualRequests() {
    for deepseek in [true, false] {
        let (mut fixture, driver) = fixture(deepseek).await;
        fixture.context.snapshot.binding.parameters = if deepseek {
            json!({"stream":false,"thinking":{"type":"enabled"},"reasoning_effort":"high","temperature":0.3,"response_format":{"type":"json_object"},"future":{"a":null,"b":false}})
        } else {
            json!({"stream":false,"top_k":16,"min_p":0.03,"repetition_penalty":1.1,"chat_template_kwargs":{"enable_thinking":true},"guided_decoding":{"regex":"[a-z]+"},"future":{"a":null,"b":false}})
        };
        let recipe = fixture.context.snapshot.binding.recipe.as_mut().unwrap();
        recipe.requestOptions=Some(serde_json::from_value(json!({"headers":{"x-fixture":{"value":"native"}},"query":[{"name":"engine","value":{"value":"test"}}]})).unwrap());
        let out = driver
            .inferMeasured(
                &fixture.context.inference(),
                &[textMessage("user", "read")],
                &[tool()],
                64,
                &Sink::default(),
            )
            .await
            .unwrap();
        assert_eq!(fixture.artifacts.0.lock().await.len(), 1);
        assert_eq!(
            out.message.native.as_ref().unwrap().origin.driver,
            fixture.context.snapshot.instance.driver
        );
        let requests = fixture.backend.requests.lock().await;
        let body = &requests[0]["body"];
        for (key, value) in fixture
            .context
            .snapshot
            .binding
            .parameters
            .as_object()
            .unwrap()
        {
            assert_eq!(&body[key], value);
        }
        assert_eq!(requests[0]["header"], "native");
        assert_eq!(requests[0]["query"], "engine=test");
        assert_eq!(body["max_tokens"], 64);
        assert!(body.get("beam_width").is_none());
        assert!(body.get("best_of").is_none());
        assert_eq!(
            driver.manifest().id,
            fixture.context.snapshot.instance.driver
        );
    }
}
#[tokio::test]
async fn deepseekReasoningAndCacheCountersSurviveNativeToolRoundtrip() {
    let (secondFixture, driver) = fixture(true).await;
    let native = json!({"role":"assistant","content":"","reasoning_content":"private reasoning","tool_calls":[{"id":"call1","type":"function","function":{"name":"Read","arguments":"{\"path\":\"evidence.txt\"}"}}],"future":{"opaque":true}});
    let mut value: Value = serde_json::from_str(&response(native.clone(), "tool_calls")).unwrap();
    value["usage"]["prompt_cache_hit_tokens"] = json!(60);
    value["usage"]["prompt_cache_miss_tokens"] = json!(40);
    *secondFixture.backend.chat.lock().await = (200, value.to_string());
    let sink = Sink::default();
    let out = driver
        .inferMeasured(
            &secondFixture.context.inference(),
            &[],
            &[tool()],
            64,
            &sink,
        )
        .await
        .unwrap();
    let result=serde_json::from_value(json!({"id":"result","role":"tool","blocks":[{"kind":"toolResult","toolResult":{"callId":"call1","name":"Read","isError":false,"artifacts":[],"content":{"text":"evidence"}}}]})).unwrap();
    driver
        .inferMeasured(
            &secondFixture.context.inference(),
            &[out.message.clone(), result],
            &[tool()],
            64,
            &sink,
        )
        .await
        .unwrap();
    assert_eq!(
        secondFixture.backend.requests.lock().await[1]["body"]["messages"][0],
        native
    );
    let events = sink.0.lock().await;
    let usage = &events.iter().find(|(key, _)| key == "usage").unwrap().1;
    let quantities = usage["quantities"].as_array().unwrap();
    assert!(
        quantities
            .iter()
            .any(|quantity| quantity["metric"] == "cacheRead"
                && quantity["quantity"] == "60"
                && quantity["includedIn"] == "input")
    );
    assert!(
        quantities
            .iter()
            .any(|quantity| quantity["metric"] == "cacheMiss" && quantity["quantity"] == "40")
    );
    let (mut other, trt) = fixture(false).await;
    other.context.sessionId = secondFixture.context.sessionId.clone();
    assert!(
        trt.preflight(&other.context.inference(), &[out.message], &[tool()], 64)
            .is_err()
    );
}
#[tokio::test]
async fn eachApiSupportsStreamedReasoningToolsAndUsageWithoutLosingExtensions() {
    for deepseek in [true, false] {
        let (mut fixture, driver) = fixture(deepseek).await;
        fixture.context.snapshot.binding.parameters = json!({"stream":true});
        let values = [
            json!({"model":"opaque","choices":[{"index":0,"delta":{"role":"assistant","reasoning_content":"thought","tool_calls":[{"index":0,"id":"c","type":"function","function":{"name":"Read","arguments":"{"}}]},"finish_reason":null}],"native_extra":null}),
            json!({"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"path\":\"evidence.txt\"}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":30,"completion_tokens":4}}),
        ];
        *fixture.backend.chat.lock().await = (
            200,
            values
                .iter()
                .map(|value| format!("data: {value}\n\n"))
                .collect::<String>()
                + "data: [DONE]\n\n",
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
        assert_eq!(out.outputTokens, 4);
        assert!(
            out.message
                .blocks
                .iter()
                .any(|block| block.kind == "reasoning")
        );
        let payload = fixture
            .driver
            .responses
            .replay(
                &fixture.context.inference(),
                &out.message,
                driver.nativeFormats()[0],
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            payload.continuation["message"]["reasoning_content"],
            "thought"
        );
        assert_eq!(payload.events.len(), 3);
    }
}
#[tokio::test]
async fn profilesAuthorityAndBudgetsRejectBeforeDispatchForBothApis() {
    for deepseek in [true, false] {
        let (mut fixture, driver) = fixture(deepseek).await;
        for params in [
            json!({"n":2}),
            json!({"tools":[]}),
            json!({"messages":[]}),
            json!({"tool_choice":{"type":"function","function":{"name":"Shell"}}}),
            json!({"max_tokens":1000}),
        ] {
            fixture.context.snapshot.binding.parameters = params;
            assert!(
                driver
                    .preflight(&fixture.context.inference(), &[], &[tool()], 64)
                    .is_err()
            );
        }
        if !deepseek {
            for params in [
                json!({"beam_width":2}),
                json!({"best_of":2}),
                json!({"chat_template_kwargs":{"tools":[]}}),
            ] {
                fixture.context.snapshot.binding.parameters = params;
                assert!(
                    driver
                        .preflight(&fixture.context.inference(), &[], &[tool()], 64)
                        .is_err()
                );
            }
        }
        fixture.context.snapshot.binding.parameters = json!({"stream":false});
        fixture.context.control.cancel.cancel();
        assert_eq!(
            driver
                .inferMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
                .await
                .unwrap_err()
                .code,
            "run.cancelled"
        );
        assert!(fixture.backend.requests.lock().await.is_empty());
    }
}

#[tokio::test]
async fn deepseekStreamsRequestUsageUnlessTheRecipeDecides() {
    for (parameters, expected) in [
        (json!({}), json!({"include_usage":true})),
        (json!({"stream":true}), json!({"include_usage":true})),
        (
            json!({"stream_options":{"include_usage":false}}),
            json!({"include_usage":false}),
        ),
        (json!({"stream":false}), Value::Null),
    ] {
        let (mut fixture, driver) = fixture(true).await;
        fixture.context.snapshot.binding.parameters = parameters;
        // Only the dispatched body matters here; the fixture reply is not a stream.
        let _ = driver
            .inferMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
            .await;
        let requests = fixture.backend.requests.lock().await;
        assert_eq!(requests[0]["body"]["stream_options"], expected);
    }
}
#[tokio::test]
async fn deepseekBalanceAndRateRefusalsAreRejectedBeforeExecution() {
    use armillaryCore::gateway::health::FailureKind;
    for (status, kind) in [
        (402, FailureKind::RejectedBeforeExecution),
        (429, FailureKind::RejectedBeforeExecution),
        (400, FailureKind::Unknown),
        (422, FailureKind::Unknown),
        (503, FailureKind::Unknown),
    ] {
        let (fixture, driver) = fixture(true).await;
        *fixture.backend.chat.lock().await = (status, "{}".into());
        let fault = driver
            .inferMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
            .await
            .unwrap_err();
        assert_eq!(fault.inference.unwrap().kind, kind, "{status}");
    }
}

#[tokio::test]
async fn anEndpointWithoutAnErrorContractNeverProvesNonExecution() {
    for status in [401, 404, 429, 500] {
        let (fixture, driver) = fixture(false).await;
        *fixture.backend.chat.lock().await = (status, "{}".into());
        let fault = driver
            .inferMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
            .await
            .unwrap_err();
        assert_eq!(
            fault.inference.unwrap().kind,
            armillaryCore::gateway::health::FailureKind::Unknown,
            "{status}"
        );
    }
}
