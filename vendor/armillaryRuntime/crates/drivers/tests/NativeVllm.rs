mod NativeSupport;
use ArmillaryCore::textMessage;
use ArmillaryDrivers::ModelDriver;
use ArmillaryProtocol::Message;
use NativeSupport::*;
use serde_json::json;
use std::time::Duration;

#[tokio::test]
async fn streamingRequestsDefaultToReportedUsageWithoutRewritingExplicitOptions() {
    let mut fixture = Fixture::new().await;
    for (params, expected) in [
        (json!({}), json!({"include_usage":true})),
        (
            json!({"stream_options":{"continuous_usage_stats":true}}),
            json!({"continuous_usage_stats":true,"include_usage":true}),
        ),
        (
            json!({"stream_options":{"include_usage":false}}),
            json!({"include_usage":false}),
        ),
        (json!({"stream_options":null}), json!(null)),
    ] {
        fixture.context.snapshot.binding.parameters = params;
        fixture
            .driver
            .measure(&fixture.context.inference(), &[], &[], 64)
            .await
            .unwrap();
        let requests = fixture.backend.requests.lock().await;
        assert_eq!(requests.last().unwrap()["body"]["stream_options"], expected);
        assert!(requests.last().unwrap()["body"].get("tools").is_none());
    }
}

#[tokio::test]
async fn refusalIsVisibleAndRetainsTheNativeResponse() {
    let mut fixture = Fixture::new().await;
    for streaming in [false, true] {
        fixture.context.snapshot.binding.parameters = json!({"stream":streaming});
        let native =
            json!({"role":"assistant","content":null,"refusal":"Request cannot be fulfilled."});
        let raw = if streaming {
            format!(
                "data: {}\n\ndata: [DONE]\n\n",
                json!({"choices":[{"index":0,"delta":native,"finish_reason":"stop"}]})
            )
        } else {
            response(native, "stop")
        };
        *fixture.backend.chat.lock().await = (200, raw);
        let sink = Sink::default();
        let out = fixture
            .driver
            .inferMeasured(&fixture.context.inference(), &[], &[], 64, &sink)
            .await
            .unwrap();
        assert!(
            fixture.backend.requests.lock().await.last().unwrap()["body"]
                .get("tools")
                .is_none()
        );
        assert!(out.message.blocks.iter().any(|block| block.kind == "text"
            && block.text.as_deref() == Some("Request cannot be fulfilled.")));
        assert!(
            sink.0
                .lock()
                .await
                .iter()
                .any(|(kind, value)| kind == "model.text"
                    && value["text"] == "Request cannot be fulfilled.")
        );
        let payload = fixture
            .driver
            .responses
            .replay(&fixture.context.inference(), &out.message, "vllm.chat")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            payload.continuation["message"]["refusal"],
            "Request cannot be fulfilled."
        );
    }
}

#[tokio::test]
async fn completeNativeRequestIsSharedByRenderAndGenerationWithExplicitBudget() {
    let mut fixture = Fixture::new().await;
    fixture.context.snapshot.binding.parameters = json!({"stream":false,"max_completion_tokens":17,"min_p":0.03,"chat_template_kwargs":{"enable_thinking":false,"future":null},"documents":[{"text":"retained"}],"response_format":{"type":"json_object"},"structured_outputs":{"regex":"[a-z]+"},"future_extension":{"zero":0,"empty":[],"false":false},"logprobs":true});
    fixture.context.snapshot.binding.recipe.as_mut().unwrap().requestOptions=Some(serde_json::from_value(json!({"headers":{"x-fixture":{"value":"exact"}},"query":[{"name":"tag","value":{"value":"a"}},{"name":"tag","value":{"value":"b"}}]})).unwrap());
    let history = [textMessage("user", "question")];
    let sink = Sink::default();
    let check = fixture
        .driver
        .preflight(&fixture.context.inference(), &history, &[tool()], 64)
        .unwrap();
    assert_eq!(check.outputTokens, 17);
    let measurement = fixture
        .driver
        .measure(&fixture.context.inference(), &history, &[tool()], 64)
        .await
        .unwrap();
    assert_eq!(measurement.reservedOutputTokens, 17);
    assert_eq!(measurement.inputTokens, 100);
    assert_eq!(measurement.source, "vllmRender");
    fixture
        .driver
        .inferMeasured(&fixture.context.inference(), &history, &[tool()], 64, &sink)
        .await
        .unwrap();
    let requests = fixture.backend.requests.lock().await;
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0]["body"], requests[1]["body"]);
    assert_eq!(
        requests[0]["body"]["future_extension"],
        fixture.context.snapshot.binding.parameters["future_extension"]
    );
    assert_eq!(requests[0]["header"], "exact");
    assert_eq!(requests[0]["query"], "tag=a&tag=b");
    assert_eq!(fixture.artifacts.0.lock().await.len(), 1);
}

#[tokio::test]
async fn nativeResponseAndToolContinuationSurviveExactlyAndTamperingFails() {
    let fixture = Fixture::new().await;
    let native = json!({"role":"assistant","content":null,"reasoning":"private trace","unknown_message":{"x":false},"tool_calls":[{"id":"call1","type":"function","function":{"name":"Read","arguments":"{\"path\":\"evidence.txt\"}"}}]});
    let raw = response(native.clone(), "tool_calls");
    *fixture.backend.chat.lock().await = (200, raw.clone());
    let sink = Sink::default();
    let out = fixture
        .driver
        .inferMeasured(&fixture.context.inference(), &[], &[tool()], 64, &sink)
        .await
        .unwrap();
    let payload = fixture
        .driver
        .responses
        .replay(&fixture.context.inference(), &out.message, "vllm.chat")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(payload.response.as_deref(), Some(raw.as_str()));
    assert_eq!(payload.continuation["message"], native);
    let toolResult:Message=serde_json::from_value(json!({"id":"t","role":"tool","blocks":[{"kind":"toolResult","toolResult":{"callId":"call1","name":"Read","isError":false,"artifacts":[],"content":{"text":"evidence"}}}]})).unwrap();
    let history = [out.message.clone(), toolResult];
    fixture
        .driver
        .measure(&fixture.context.inference(), &history, &[tool()], 64)
        .await
        .unwrap();
    assert_eq!(
        fixture.backend.requests.lock().await[1]["body"]["messages"][0],
        native
    );
    let mut changed = out.message;
    changed.blocks[0].text = Some("changed".into());
    assert!(
        fixture
            .driver
            .preflight(&fixture.context.inference(), &[changed], &[tool()], 64)
            .is_err()
    );
    assert_eq!(fixture.backend.requests.lock().await.len(), 2);
}

#[tokio::test]
async fn streamKeepsOrderUnknownFieldsReasoningAndToolFragments() {
    let mut fixture = Fixture::new().await;
    fixture.context.snapshot.binding.parameters = json!({"stream":true});
    let values = [
        json!({"model":"opaque","choices":[{"index":0,"delta":{"role":"assistant","reasoning":"thought","tool_calls":[{"index":0,"id":"call1","type":"function","function":{"name":"Read","arguments":"{\"path\":"}}]},"finish_reason":null}],"unknown":1}),
        json!({"choices":[{"index":0,"delta":{"content":"星","tool_calls":[{"index":0,"function":{"arguments":"\"file\"}"}}]},"finish_reason":"tool_calls"}]}),
        json!({"choices":[],"usage":{"prompt_tokens":100,"completion_tokens":8,"future_units":3}}),
    ];
    let raw = values
        .iter()
        .enumerate()
        .map(|(index, value)| format!("id: {index}\nevent: chunk\ndata: {value}\n\n"))
        .collect::<String>()
        + "data: [DONE]\n\n";
    *fixture.backend.chat.lock().await = (200, raw);
    let sink = Sink::default();
    let out = fixture
        .driver
        .inferMeasured(&fixture.context.inference(), &[], &[tool()], 64, &sink)
        .await
        .unwrap();
    assert_eq!(out.outputTokens, 8);
    let payload = fixture
        .driver
        .responses
        .replay(&fixture.context.inference(), &out.message, "vllm.chat")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(payload.events.len(), 4);
    assert_eq!(payload.events[0].id.as_deref(), Some("0"));
    assert_eq!(payload.events[0].data, values[0].to_string());
    assert_eq!(
        payload.continuation["message"]["tool_calls"][0]["function"]["arguments"],
        "{\"path\":\"file\"}"
    );
    assert!(
        sink.0
            .lock()
            .await
            .iter()
            .any(|(key, value)| key == "model.reasoning" && value["text"] == "thought")
    );
}

#[tokio::test]
async fn outputProfileAndAuthorityConflictsFailWithoutHttp() {
    let mut fixture = Fixture::new().await;
    for parameters in [
        json!({"n":2}),
        json!({"use_beam_search":true}),
        json!({"max_tokens":65}),
        json!({"messages":[]}),
        json!({"tools":[]}),
        json!({"model":"other"}),
        json!({"best_of":2}),
        json!({"chat_template_kwargs":{"tools":[]}}),
        json!({"tool_choice":{"type":"function","function":{"name":"Unauthorized"}}}),
    ] {
        fixture.context.snapshot.binding.parameters = parameters;
        assert!(
            fixture
                .driver
                .preflight(&fixture.context.inference(), &[], &[tool()], 64)
                .is_err()
        );
    }
    assert!(fixture.backend.requests.lock().await.is_empty());
}

#[tokio::test]
async fn rendererOverflowIsALabeledBoundAndBackendOutputClampingCannotFit() {
    let fixture = Fixture::new().await;
    *fixture.backend.render.lock().await = (
        400,
        json!({"error":{"param":"input_tokens","message":"This model's maximum context length is 256 tokens. However, your prompt contains at least 257 input tokens, which exceeds this limit even without any output tokens. Please reduce the length of the input prompt."}}),
    );
    let measurement = fixture
        .driver
        .measure(&fixture.context.inference(), &[], &[], 64)
        .await
        .unwrap();
    assert!(!measurement.fits);
    assert_eq!(measurement.source, "vllmRenderLowerBound");
    assert_eq!(measurement.inputTokens, 257);
    *fixture.backend.render.lock().await = (
        200,
        json!({"token_ids":vec![1;240],"sampling_params":{"max_tokens":16}}),
    );
    let measurement = fixture
        .driver
        .measure(&fixture.context.inference(), &[], &[], 64)
        .await
        .unwrap();
    assert!(!measurement.fits);
    assert_eq!(measurement.effectiveContextTokens, 256);
    assert_eq!(measurement.reservedOutputTokens, 64);
    *fixture.backend.render.lock().await = (
        200,
        json!({"token_ids":vec![1;192],"sampling_params":{"max_tokens":64}}),
    );
    assert!(
        fixture
            .driver
            .measure(&fixture.context.inference(), &[], &[], 64)
            .await
            .unwrap()
            .fits
    );
}

#[tokio::test]
async fn disabledOrInvalidRendererNeverFallsBackToEstimate() {
    let fixture = Fixture::new().await;
    for (status, value) in [
        (403, json!({"error":{"message":"disabled"}})),
        (
            400,
            json!({"error":{"param":"temperature","message":"invalid"}}),
        ),
        (200, json!({"token_ids":[1],"sampling_params":{}})),
    ] {
        *fixture.backend.render.lock().await = (status, value);
        assert!(
            fixture
                .driver
                .measure(&fixture.context.inference(), &[], &[], 64)
                .await
                .is_err()
        );
    }
    assert!(
        fixture
            .backend
            .requests
            .lock()
            .await
            .iter()
            .all(|request| request["path"].as_str().unwrap().ends_with("/render"))
    );
}

#[tokio::test]
async fn malformedTerminalOrForeignResponsesCannotPublishOrExecuteTools() {
    let mut fixture = Fixture::new().await;
    fixture.context.snapshot.binding.parameters = json!({"stream":true});
    for raw in [
        "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"},\"finish_reason\":null}]}\n\n",
        "data: [DONE]\n\n",
        "data: {\"choices\":[{\"index\":1,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n",
        "data: {\"error\":{\"message\":\"private body\"}}\n\n",
    ] {
        *fixture.backend.chat.lock().await = (200, raw.into());
        assert!(
            fixture
                .driver
                .inferMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
                .await
                .is_err()
        );
    }
    fixture.context.snapshot.binding.parameters = json!({"stream":false});
    for raw in [
        response(
            json!({"role":"assistant","content":[{"image":"x"}]}),
            "stop",
        ),
        response(
            json!({"role":"assistant","tool_calls":[{"id":"a","type":"function","function":{"name":"Read","arguments":"{"}}]}),
            "tool_calls",
        ),
        response(json!({"role":"assistant","content":"x"}), "stop")
            .replace("opaque", "other-model"),
    ] {
        *fixture.backend.chat.lock().await = (200, raw);
        assert!(
            fixture
                .driver
                .inferMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
                .await
                .is_err()
        );
    }
    assert!(fixture.artifacts.0.lock().await.is_empty());
}

#[tokio::test]
async fn cancellationAndTimeoutLeaveNoNativeSuccess() {
    let fixture = Fixture::new().await;
    *fixture.backend.delay.lock().await = Duration::from_secs(3);
    let cancel = fixture.context.control.cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        cancel.cancel();
    });
    assert_eq!(
        fixture
            .driver
            .inferMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
            .await
            .unwrap_err()
            .code,
        "run.cancelled"
    );
    assert!(fixture.artifacts.0.lock().await.is_empty());
    // A non-streaming generation answers only when it is complete: it outlasts
    // the one-second stream idle limit and settles once under the generation limit.
    let fixture = Fixture::new().await;
    *fixture.backend.delay.lock().await = Duration::from_millis(1500);
    fixture
        .driver
        .inferMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
        .await
        .unwrap();
    assert_eq!(fixture.backend.requests.lock().await.len(), 1);
    assert_eq!(fixture.artifacts.0.lock().await.len(), 1);
    // A stream sends headers before output, so silence is an idle failure.
    let mut fixture = Fixture::new().await;
    fixture.context.snapshot.binding.parameters = json!({"stream":true});
    *fixture.backend.delay.lock().await = Duration::from_secs(3);
    assert_eq!(
        fixture
            .driver
            .inferMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
            .await
            .unwrap_err()
            .code,
        "model.idleTimeout"
    );
    assert!(fixture.artifacts.0.lock().await.is_empty());
}
#[tokio::test]
async fn onlyRefusalsThatStateNonExecutionAreRejectedBeforeExecution() {
    use ArmillaryCore::Gateway::Health::FailureKind;
    for (status, kind) in [
        (401, FailureKind::RejectedBeforeExecution),
        (404, FailureKind::RejectedBeforeExecution),
        (400, FailureKind::Unknown),
        (429, FailureKind::Unknown),
        (500, FailureKind::Unknown),
        (503, FailureKind::Unknown),
    ] {
        let fixture = Fixture::new().await;
        *fixture.backend.chat.lock().await = (status, "{}".into());
        let fault = fixture
            .driver
            .inferMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
            .await
            .unwrap_err();
        assert_eq!(fault.code, "model.http");
        assert_eq!(fault.inference.unwrap().kind, kind, "{status}");
        assert_eq!(fixture.backend.requests.lock().await.len(), 1);
    }
}

/// A forced call in the shape vLLM 0.32.0 sends: one `tool_calls` delta naming
/// the function, argument fragments, then `finish_reason: "stop"`.
fn forcedStream(calls: &[(&str, &str)], reason: &str) -> String {
    let mut values = vec![
        json!({"model":"opaque","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}),
    ];
    for (index, (name, arguments)) in calls.iter().enumerate() {
        let (head, tail) = arguments.split_at(arguments.len() / 2);
        values.push(json!({"choices":[{"index":0,"delta":{"tool_calls":[{"index":index,"id":format!("chatcmpl-tool-{index}"),"type":"function","function":{"name":name,"arguments":head}}]},"finish_reason":null}]}));
        values.push(json!({"choices":[{"index":0,"delta":{"tool_calls":[{"index":index,"function":{"arguments":tail}}]},"finish_reason":null}]}));
    }
    values.push(
        json!({"choices":[{"index":0,"delta":{},"finish_reason":reason,"stop_reason":248046}]}),
    );
    values.push(json!({"choices":[],"usage":{"prompt_tokens":100,"completion_tokens":9}}));
    values
        .iter()
        .map(|value| format!("data: {value}\n\n"))
        .collect::<String>()
        + "data: [DONE]\n\n"
}

fn forcedResponse(calls: &[(&str, &str)], reason: &str) -> String {
    let calls: Vec<_> = calls
        .iter()
        .enumerate()
        .map(|(index, (name, arguments))| json!({"id":format!("chatcmpl-tool-{index}"),"type":"function","function":{"name":name,"arguments":arguments}}))
        .collect();
    response(
        json!({"role":"assistant","content":"","tool_calls":calls}),
        reason,
    )
}

#[tokio::test]
async fn forcedNamedCallCompletesWithStopAndKeepsTheNativeReason() {
    let mut fixture = Fixture::new().await;
    let calls = [("Read", "{\"path\":\"forced.txt\"}")];
    for streaming in [false, true] {
        fixture.context.snapshot.binding.parameters = json!({"stream":streaming,"tool_choice":{"type":"function","function":{"name":"Read"}}});
        let raw = if streaming {
            forcedStream(&calls, "stop")
        } else {
            forcedResponse(&calls, "stop")
        };
        *fixture.backend.chat.lock().await = (200, raw.clone());
        let out = fixture
            .driver
            .inferMeasured(
                &fixture.context.inference(),
                &[],
                &[tool()],
                64,
                &Sink::default(),
            )
            .await
            .unwrap();
        let call = out
            .message
            .blocks
            .iter()
            .find(|block| block.kind == "toolCall")
            .and_then(|block| block.toolCall.as_ref())
            .expect("forced call executes");
        assert_eq!(call.name, "Read");
        assert_eq!(call.arguments, json!({"path":"forced.txt"}));
        let payload = fixture
            .driver
            .responses
            .replay(&fixture.context.inference(), &out.message, "vllm.chat")
            .await
            .unwrap()
            .unwrap();
        if streaming {
            assert!(
                payload
                    .events
                    .iter()
                    .any(|event| event.data.contains("\"finish_reason\":\"stop\""))
            );
        } else {
            assert_eq!(payload.response.as_deref(), Some(raw.as_str()));
        }
    }
}

#[tokio::test]
async fn stopCompletesOnlyTheSingleForcedCall() {
    let mut fixture = Fixture::new().await;
    let forced = json!({"type":"function","function":{"name":"Read"}});
    let read = ("Read", "{\"path\":\"a\"}");
    for (choice, calls, reason) in [
        (forced.clone(), vec![("Write", "{\"path\":\"a\"}")], "stop"),
        (forced.clone(), vec![read, read], "stop"),
        (forced.clone(), vec![read], "length"),
        (json!("auto"), vec![read], "stop"),
        (json!("required"), vec![read], "stop"),
    ] {
        for streaming in [false, true] {
            fixture.context.snapshot.binding.parameters =
                json!({"stream":streaming,"tool_choice":choice});
            *fixture.backend.chat.lock().await = (
                200,
                if streaming {
                    forcedStream(&calls, reason)
                } else {
                    forcedResponse(&calls, reason)
                },
            );
            let fault = fixture
                .driver
                .inferMeasured(
                    &fixture.context.inference(),
                    &[],
                    &[tool()],
                    64,
                    &Sink::default(),
                )
                .await
                .unwrap_err();
            assert_eq!(
                fault.code, "model.nativeResponse",
                "{choice} {calls:?} {reason} {streaming}"
            );
        }
    }
}
