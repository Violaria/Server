mod NativeSupport;
use ArmillaryDrivers::ModelDriver;
use ArmillaryProtocol::Message;
use ArmillaryServerPorts::TextMessage;
use NativeSupport::*;
use serde_json::json;
use std::time::Duration;

#[tokio::test]
async fn StreamingRequestsDefaultToReportedUsageWithoutRewritingExplicitOptions() {
    let mut Fixture = Fixture::New().await;
    for (Params, Expected) in [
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
        Fixture.Context.Snapshot.Binding.Parameters = Params;
        Fixture
            .Driver
            .Measure(&Fixture.Context.Inference(), &[], &[], 64)
            .await
            .unwrap();
        let Requests = Fixture.Backend.Requests.lock().await;
        assert_eq!(Requests.last().unwrap()["body"]["stream_options"], Expected);
        assert!(Requests.last().unwrap()["body"].get("tools").is_none());
    }
}

#[tokio::test]
async fn RefusalIsVisibleAndRetainsTheNativeResponse() {
    let mut Fixture = Fixture::New().await;
    for Streaming in [false, true] {
        Fixture.Context.Snapshot.Binding.Parameters = json!({"stream":Streaming});
        let Native =
            json!({"role":"assistant","content":null,"refusal":"Request cannot be fulfilled."});
        let Raw = if Streaming {
            format!(
                "data: {}\n\ndata: [DONE]\n\n",
                json!({"choices":[{"index":0,"delta":Native,"finish_reason":"stop"}]})
            )
        } else {
            Response(Native, "stop")
        };
        *Fixture.Backend.Chat.lock().await = (200, Raw);
        let Recorder = Sink::default();
        let Out = Fixture
            .Driver
            .InferMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Recorder)
            .await
            .unwrap();
        assert!(
            Fixture.Backend.Requests.lock().await.last().unwrap()["body"]
                .get("tools")
                .is_none()
        );
        assert!(Out.Message.Blocks.iter().any(|Block| Block.Kind == "Text"
            && Block.Text.as_deref() == Some("Request cannot be fulfilled.")));
        assert!(
            Recorder
                .0
                .lock()
                .await
                .iter()
                .any(|(Kind, Value)| Kind == "Model.Text"
                    && Value["Text"] == "Request cannot be fulfilled.")
        );
        let Payload = Fixture
            .Driver
            .Responses
            .Replay(&Fixture.Context.Inference(), &Out.Message, "vllm.chat")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            Payload.Continuation["message"]["refusal"],
            "Request cannot be fulfilled."
        );
    }
}

#[tokio::test]
async fn CompleteNativeRequestIsSharedByRenderAndGenerationWithExplicitBudget() {
    let mut Fixture = Fixture::New().await;
    Fixture.Context.Snapshot.Binding.Parameters = json!({"stream":false,"max_completion_tokens":17,"min_p":0.03,"chat_template_kwargs":{"enable_thinking":false,"future":null},"documents":[{"text":"retained"}],"response_format":{"type":"json_object"},"structured_outputs":{"regex":"[a-z]+"},"future_extension":{"zero":0,"empty":[],"false":false},"logprobs":true});
    Fixture.Context.Snapshot.Binding.Recipe.as_mut().unwrap().RequestOptions=Some(serde_json::from_value(json!({"Headers":{"x-fixture":{"Value":"exact"}},"Query":[{"Name":"tag","Value":{"Value":"a"}},{"Name":"tag","Value":{"Value":"b"}}]})).unwrap());
    let History = [TextMessage("User", "question")];
    let Recorder = Sink::default();
    let Check = Fixture
        .Driver
        .Preflight(&Fixture.Context.Inference(), &History, &[Tool()], 64)
        .unwrap();
    assert_eq!(Check.OutputTokens, 17);
    let Measurement = Fixture
        .Driver
        .Measure(&Fixture.Context.Inference(), &History, &[Tool()], 64)
        .await
        .unwrap();
    assert_eq!(Measurement.ReservedOutputTokens, 17);
    assert_eq!(Measurement.InputTokens, 100);
    assert_eq!(Measurement.Source, "VllmRender");
    Fixture
        .Driver
        .InferMeasured(
            &Fixture.Context.Inference(),
            &History,
            &[Tool()],
            64,
            &Recorder,
        )
        .await
        .unwrap();
    let Requests = Fixture.Backend.Requests.lock().await;
    assert_eq!(Requests.len(), 2);
    assert_eq!(Requests[0]["body"], Requests[1]["body"]);
    assert_eq!(
        Requests[0]["body"]["future_extension"],
        Fixture.Context.Snapshot.Binding.Parameters["future_extension"]
    );
    assert_eq!(Requests[0]["header"], "exact");
    assert_eq!(Requests[0]["query"], "tag=a&tag=b");
    assert_eq!(Fixture.Artifacts.0.lock().await.len(), 1);
}

#[tokio::test]
async fn NativeResponseAndToolContinuationSurviveExactlyAndTamperingFails() {
    let Fixture = Fixture::New().await;
    let Native = json!({"role":"assistant","content":null,"reasoning":"private trace","unknown_message":{"x":false},"tool_calls":[{"id":"call1","type":"function","function":{"name":"Read","arguments":"{\"path\":\"evidence.txt\"}"}}]});
    let Raw = Response(Native.clone(), "tool_calls");
    *Fixture.Backend.Chat.lock().await = (200, Raw.clone());
    let Recorder = Sink::default();
    let Out = Fixture
        .Driver
        .InferMeasured(&Fixture.Context.Inference(), &[], &[Tool()], 64, &Recorder)
        .await
        .unwrap();
    let Payload = Fixture
        .Driver
        .Responses
        .Replay(&Fixture.Context.Inference(), &Out.Message, "vllm.chat")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Payload.Response.as_deref(), Some(Raw.as_str()));
    assert_eq!(Payload.Continuation["message"], Native);
    let ToolResult:Message=serde_json::from_value(json!({"Id":"t","Role":"Tool","Blocks":[{"Kind":"ToolResult","ToolResult":{"CallId":"call1","Name":"Read","IsError":false,"Artifacts":[],"Content":{"Text":"evidence"}}}]})).unwrap();
    let History = [Out.Message.clone(), ToolResult];
    Fixture
        .Driver
        .Measure(&Fixture.Context.Inference(), &History, &[Tool()], 64)
        .await
        .unwrap();
    assert_eq!(
        Fixture.Backend.Requests.lock().await[1]["body"]["messages"][0],
        Native
    );
    let mut Changed = Out.Message;
    Changed.Blocks[0].Text = Some("changed".into());
    assert!(
        Fixture
            .Driver
            .Preflight(&Fixture.Context.Inference(), &[Changed], &[Tool()], 64)
            .is_err()
    );
    assert_eq!(Fixture.Backend.Requests.lock().await.len(), 2);
}

#[tokio::test]
async fn StreamKeepsOrderUnknownFieldsReasoningAndToolFragments() {
    let mut Fixture = Fixture::New().await;
    Fixture.Context.Snapshot.Binding.Parameters = json!({"stream":true});
    let Values = [
        json!({"model":"opaque","choices":[{"index":0,"delta":{"role":"assistant","reasoning":"thought","tool_calls":[{"index":0,"id":"call1","type":"function","function":{"name":"Read","arguments":"{\"path\":"}}]},"finish_reason":null}],"unknown":1}),
        json!({"choices":[{"index":0,"delta":{"content":"星","tool_calls":[{"index":0,"function":{"arguments":"\"file\"}"}}]},"finish_reason":"tool_calls"}]}),
        json!({"choices":[],"usage":{"prompt_tokens":100,"completion_tokens":8,"future_units":3}}),
    ];
    let Raw = Values
        .iter()
        .enumerate()
        .map(|(Index, Value)| format!("id: {Index}\nevent: chunk\ndata: {Value}\n\n"))
        .collect::<String>()
        + "data: [DONE]\n\n";
    *Fixture.Backend.Chat.lock().await = (200, Raw);
    let Recorder = Sink::default();
    let Out = Fixture
        .Driver
        .InferMeasured(&Fixture.Context.Inference(), &[], &[Tool()], 64, &Recorder)
        .await
        .unwrap();
    assert_eq!(Out.OutputTokens, 8);
    let Payload = Fixture
        .Driver
        .Responses
        .Replay(&Fixture.Context.Inference(), &Out.Message, "vllm.chat")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Payload.Events.len(), 4);
    assert_eq!(Payload.Events[0].Id.as_deref(), Some("0"));
    assert_eq!(Payload.Events[0].Data, Values[0].to_string());
    assert_eq!(
        Payload.Continuation["message"]["tool_calls"][0]["function"]["arguments"],
        "{\"path\":\"file\"}"
    );
    assert!(
        Recorder
            .0
            .lock()
            .await
            .iter()
            .any(|(Key, Value)| Key == "Model.Reasoning" && Value["Text"] == "thought")
    );
}

#[tokio::test]
async fn OutputProfileAndAuthorityConflictsFailWithoutHttp() {
    let mut Fixture = Fixture::New().await;
    for Parameters in [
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
        Fixture.Context.Snapshot.Binding.Parameters = Parameters;
        assert!(
            Fixture
                .Driver
                .Preflight(&Fixture.Context.Inference(), &[], &[Tool()], 64)
                .is_err()
        );
    }
    assert!(Fixture.Backend.Requests.lock().await.is_empty());
}

#[tokio::test]
async fn RendererOverflowIsALabeledBoundAndBackendOutputClampingCannotFit() {
    let Fixture = Fixture::New().await;
    *Fixture.Backend.Render.lock().await = (
        400,
        json!({"error":{"param":"input_tokens","message":"This model's maximum context length is 256 tokens. However, your prompt contains at least 257 input tokens, which exceeds this limit even without any output tokens. Please reduce the length of the input prompt."}}),
    );
    let Measurement = Fixture
        .Driver
        .Measure(&Fixture.Context.Inference(), &[], &[], 64)
        .await
        .unwrap();
    assert!(!Measurement.Fits);
    assert_eq!(Measurement.Source, "VllmRenderLowerBound");
    assert_eq!(Measurement.InputTokens, 257);
    *Fixture.Backend.Render.lock().await = (
        200,
        json!({"token_ids":vec![1;240],"sampling_params":{"max_tokens":16}}),
    );
    let Measurement = Fixture
        .Driver
        .Measure(&Fixture.Context.Inference(), &[], &[], 64)
        .await
        .unwrap();
    assert!(!Measurement.Fits);
    assert_eq!(Measurement.EffectiveContextTokens, 256);
    assert_eq!(Measurement.ReservedOutputTokens, 64);
    *Fixture.Backend.Render.lock().await = (
        200,
        json!({"token_ids":vec![1;192],"sampling_params":{"max_tokens":64}}),
    );
    assert!(
        Fixture
            .Driver
            .Measure(&Fixture.Context.Inference(), &[], &[], 64)
            .await
            .unwrap()
            .Fits
    );
}

#[tokio::test]
async fn DisabledOrInvalidRendererNeverFallsBackToEstimate() {
    let Fixture = Fixture::New().await;
    for (Status, Value) in [
        (403, json!({"error":{"message":"disabled"}})),
        (
            400,
            json!({"error":{"param":"temperature","message":"invalid"}}),
        ),
        (200, json!({"token_ids":[1],"sampling_params":{}})),
    ] {
        *Fixture.Backend.Render.lock().await = (Status, Value);
        assert!(
            Fixture
                .Driver
                .Measure(&Fixture.Context.Inference(), &[], &[], 64)
                .await
                .is_err()
        );
    }
    assert!(
        Fixture
            .Backend
            .Requests
            .lock()
            .await
            .iter()
            .all(|Request| Request["path"].as_str().unwrap().ends_with("/render"))
    );
}

#[tokio::test]
async fn MalformedTerminalOrForeignResponsesCannotPublishOrExecuteTools() {
    let mut Fixture = Fixture::New().await;
    Fixture.Context.Snapshot.Binding.Parameters = json!({"stream":true});
    for Raw in [
        "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"},\"finish_reason\":null}]}\n\n",
        "data: [DONE]\n\n",
        "data: {\"choices\":[{\"index\":1,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n",
        "data: {\"error\":{\"message\":\"private body\"}}\n\n",
    ] {
        *Fixture.Backend.Chat.lock().await = (200, Raw.into());
        assert!(
            Fixture
                .Driver
                .InferMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
                .await
                .is_err()
        );
    }
    Fixture.Context.Snapshot.Binding.Parameters = json!({"stream":false});
    for Raw in [
        Response(
            json!({"role":"assistant","content":[{"image":"x"}]}),
            "stop",
        ),
        Response(
            json!({"role":"assistant","tool_calls":[{"id":"a","type":"function","function":{"name":"Read","arguments":"{"}}]}),
            "tool_calls",
        ),
        Response(json!({"role":"assistant","content":"x"}), "stop")
            .replace("opaque", "other-model"),
    ] {
        *Fixture.Backend.Chat.lock().await = (200, Raw);
        assert!(
            Fixture
                .Driver
                .InferMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
                .await
                .is_err()
        );
    }
    assert!(Fixture.Artifacts.0.lock().await.is_empty());
}

#[tokio::test]
async fn CancellationAndTimeoutLeaveNoNativeSuccess() {
    let Fixture = Fixture::New().await;
    *Fixture.Backend.Delay.lock().await = Duration::from_secs(3);
    let Cancel = Fixture.Context.Control.Cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        Cancel.cancel();
    });
    assert_eq!(
        Fixture
            .Driver
            .InferMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
            .await
            .unwrap_err()
            .Code,
        "Run.Cancelled"
    );
    assert!(Fixture.Artifacts.0.lock().await.is_empty());
    // A non-streaming generation answers only when it is complete: it outlasts
    // the one-second stream idle limit and settles once under the generation limit.
    let Fixture = Fixture::New().await;
    *Fixture.Backend.Delay.lock().await = Duration::from_millis(1500);
    Fixture
        .Driver
        .InferMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
        .await
        .unwrap();
    assert_eq!(Fixture.Backend.Requests.lock().await.len(), 1);
    assert_eq!(Fixture.Artifacts.0.lock().await.len(), 1);
    // A stream sends headers before output, so silence is an idle failure.
    let mut Fixture = Fixture::New().await;
    Fixture.Context.Snapshot.Binding.Parameters = json!({"stream":true});
    *Fixture.Backend.Delay.lock().await = Duration::from_secs(3);
    assert_eq!(
        Fixture
            .Driver
            .InferMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
            .await
            .unwrap_err()
            .Code,
        "Model.IdleTimeout"
    );
    assert!(Fixture.Artifacts.0.lock().await.is_empty());
}
#[tokio::test]
async fn OnlyRefusalsThatStateNonExecutionAreRejectedBeforeExecution() {
    use ArmillaryServerPorts::Gateway::Health::FailureKind;
    for (Status, Kind) in [
        (401, FailureKind::RejectedBeforeExecution),
        (404, FailureKind::RejectedBeforeExecution),
        (400, FailureKind::Unknown),
        (429, FailureKind::Unknown),
        (500, FailureKind::Unknown),
        (503, FailureKind::Unknown),
    ] {
        let Fixture = Fixture::New().await;
        *Fixture.Backend.Chat.lock().await = (Status, "{}".into());
        let Fault = Fixture
            .Driver
            .InferMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
            .await
            .unwrap_err();
        assert_eq!(Fault.Code, "Model.Http");
        assert_eq!(Fault.Inference.unwrap().Kind, Kind, "{Status}");
        assert_eq!(Fixture.Backend.Requests.lock().await.len(), 1);
    }
}

/// A forced call in the shape vLLM 0.32.0 sends: one `tool_calls` delta naming
/// the function, argument fragments, then `finish_reason: "stop"`.
fn ForcedStream(Calls: &[(&str, &str)], Reason: &str) -> String {
    let mut Values = vec![
        json!({"model":"opaque","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}),
    ];
    for (Index, (Name, Arguments)) in Calls.iter().enumerate() {
        let (Head, Tail) = Arguments.split_at(Arguments.len() / 2);
        Values.push(json!({"choices":[{"index":0,"delta":{"tool_calls":[{"index":Index,"id":format!("chatcmpl-tool-{Index}"),"type":"function","function":{"name":Name,"arguments":Head}}]},"finish_reason":null}]}));
        Values.push(json!({"choices":[{"index":0,"delta":{"tool_calls":[{"index":Index,"function":{"arguments":Tail}}]},"finish_reason":null}]}));
    }
    Values.push(
        json!({"choices":[{"index":0,"delta":{},"finish_reason":Reason,"stop_reason":248046}]}),
    );
    Values.push(json!({"choices":[],"usage":{"prompt_tokens":100,"completion_tokens":9}}));
    Values
        .iter()
        .map(|Value| format!("data: {Value}\n\n"))
        .collect::<String>()
        + "data: [DONE]\n\n"
}

fn ForcedResponse(Calls: &[(&str, &str)], Reason: &str) -> String {
    let Calls: Vec<_> = Calls
        .iter()
        .enumerate()
        .map(|(Index, (Name, Arguments))| json!({"id":format!("chatcmpl-tool-{Index}"),"type":"function","function":{"name":Name,"arguments":Arguments}}))
        .collect();
    Response(
        json!({"role":"assistant","content":"","tool_calls":Calls}),
        Reason,
    )
}

#[tokio::test]
async fn ForcedNamedCallCompletesWithStopAndKeepsTheNativeReason() {
    let mut Fixture = Fixture::New().await;
    let Calls = [("Read", "{\"path\":\"forced.txt\"}")];
    for Streaming in [false, true] {
        Fixture.Context.Snapshot.Binding.Parameters = json!({"stream":Streaming,"tool_choice":{"type":"function","function":{"name":"Read"}}});
        let Raw = if Streaming {
            ForcedStream(&Calls, "stop")
        } else {
            ForcedResponse(&Calls, "stop")
        };
        *Fixture.Backend.Chat.lock().await = (200, Raw.clone());
        let Out = Fixture
            .Driver
            .InferMeasured(
                &Fixture.Context.Inference(),
                &[],
                &[Tool()],
                64,
                &Sink::default(),
            )
            .await
            .unwrap();
        let Call = Out
            .Message
            .Blocks
            .iter()
            .find(|Block| Block.Kind == "ToolCall")
            .and_then(|Block| Block.ToolCall.as_ref())
            .expect("forced call executes");
        assert_eq!(Call.Name, "Read");
        assert_eq!(Call.Arguments, json!({"path":"forced.txt"}));
        let Payload = Fixture
            .Driver
            .Responses
            .Replay(&Fixture.Context.Inference(), &Out.Message, "vllm.chat")
            .await
            .unwrap()
            .unwrap();
        if Streaming {
            assert!(
                Payload
                    .Events
                    .iter()
                    .any(|Event| Event.Data.contains("\"finish_reason\":\"stop\""))
            );
        } else {
            assert_eq!(Payload.Response.as_deref(), Some(Raw.as_str()));
        }
    }
}

#[tokio::test]
async fn StopCompletesOnlyTheSingleForcedCall() {
    let mut Fixture = Fixture::New().await;
    let Forced = json!({"type":"function","function":{"name":"Read"}});
    let Read = ("Read", "{\"path\":\"a\"}");
    for (Choice, Calls, Reason) in [
        (Forced.clone(), vec![("Write", "{\"path\":\"a\"}")], "stop"),
        (Forced.clone(), vec![Read, Read], "stop"),
        (Forced.clone(), vec![Read], "length"),
        (json!("auto"), vec![Read], "stop"),
        (json!("required"), vec![Read], "stop"),
    ] {
        for Streaming in [false, true] {
            Fixture.Context.Snapshot.Binding.Parameters =
                json!({"stream":Streaming,"tool_choice":Choice});
            *Fixture.Backend.Chat.lock().await = (
                200,
                if Streaming {
                    ForcedStream(&Calls, Reason)
                } else {
                    ForcedResponse(&Calls, Reason)
                },
            );
            let Fault = Fixture
                .Driver
                .InferMeasured(
                    &Fixture.Context.Inference(),
                    &[],
                    &[Tool()],
                    64,
                    &Sink::default(),
                )
                .await
                .unwrap_err();
            assert_eq!(
                Fault.Code, "Model.NativeResponse",
                "{Choice} {Calls:?} {Reason} {Streaming}"
            );
        }
    }
}
