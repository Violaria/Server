mod NativeSupport;
#[path = "NativeChatApis/OutputSchema.rs"]
mod OutputSchema;
use ArmillaryDrivers::{
    ModelDriver,
    Native::{DeepSeekDriver, TensorRtDriver},
};
use ArmillaryServerPorts::TextMessage;
use NativeSupport::*;
use serde_json::{Value, json};

async fn Fixture(Deepseek: bool) -> (Fixture, Box<dyn ModelDriver>) {
    let mut Fixture = Fixture::New().await;
    Fixture.Context.Snapshot.Instance.Driver =
        if Deepseek { "DeepSeek" } else { "TensorRT-LLM" }.into();
    Fixture.Context.Snapshot.Instance.Parameters["ContextMeter"] = json!("Utf8Estimate");
    Fixture.Context.Snapshot.Binding.ContextTokens = 16384;
    let Driver: Box<dyn ModelDriver> = if Deepseek {
        Box::new(DeepSeekDriver {
            Transport: Fixture.Driver.Transport.clone(),
            Responses: Fixture.Driver.Responses.clone(),
        })
    } else {
        Box::new(TensorRtDriver {
            Transport: Fixture.Driver.Transport.clone(),
            Responses: Fixture.Driver.Responses.clone(),
        })
    };
    (Fixture, Driver)
}
#[tokio::test]
async fn IndependentNativeParametersRemainLosslessInActualRequests() {
    for Deepseek in [true, false] {
        let (mut Fixture, Driver) = Fixture(Deepseek).await;
        Fixture.Context.Snapshot.Binding.Parameters = if Deepseek {
            json!({"stream":false,"thinking":{"type":"enabled"},"reasoning_effort":"high","temperature":0.3,"response_format":{"type":"json_object"},"future":{"a":null,"b":false}})
        } else {
            json!({"stream":false,"top_k":16,"min_p":0.03,"repetition_penalty":1.1,"chat_template_kwargs":{"enable_thinking":true},"guided_decoding":{"regex":"[a-z]+"},"future":{"a":null,"b":false}})
        };
        let Recipe = Fixture.Context.Snapshot.Binding.Recipe.as_mut().unwrap();
        Recipe.RequestOptions=Some(serde_json::from_value(json!({"Headers":{"x-fixture":{"Value":"native"}},"Query":[{"Name":"engine","Value":{"Value":"test"}}]})).unwrap());
        let Out = Driver
            .InferMeasured(
                &Fixture.Context.Inference(),
                &[TextMessage("User", "read")],
                &[Tool()],
                64,
                &Sink::default(),
            )
            .await
            .unwrap();
        assert_eq!(Fixture.Artifacts.0.lock().await.len(), 1);
        assert_eq!(
            Out.Message.Native.as_ref().unwrap().Origin.Driver,
            Fixture.Context.Snapshot.Instance.Driver
        );
        let Requests = Fixture.Backend.Requests.lock().await;
        let Body = &Requests[0]["body"];
        for (Key, Value) in Fixture
            .Context
            .Snapshot
            .Binding
            .Parameters
            .as_object()
            .unwrap()
        {
            assert_eq!(&Body[Key], Value);
        }
        assert_eq!(Requests[0]["header"], "native");
        assert_eq!(Requests[0]["query"], "engine=test");
        assert_eq!(Body["max_tokens"], 64);
        assert!(Body.get("beam_width").is_none());
        assert!(Body.get("best_of").is_none());
        assert_eq!(
            Driver.Manifest().Id,
            Fixture.Context.Snapshot.Instance.Driver
        );
    }
}
#[tokio::test]
async fn DeepseekReasoningAndCacheCountersSurviveNativeToolRoundtrip() {
    let (SecondFixture, Driver) = Fixture(true).await;
    let Native = json!({"role":"assistant","content":"","reasoning_content":"private reasoning","tool_calls":[{"id":"call1","type":"function","function":{"name":"Read","arguments":"{\"path\":\"evidence.txt\"}"}}],"future":{"opaque":true}});
    let mut Value: Value = serde_json::from_str(&Response(Native.clone(), "tool_calls")).unwrap();
    Value["usage"]["prompt_cache_hit_tokens"] = json!(60);
    Value["usage"]["prompt_cache_miss_tokens"] = json!(40);
    *SecondFixture.Backend.Chat.lock().await = (200, Value.to_string());
    let Recorder = Sink::default();
    let Out = Driver
        .InferMeasured(
            &SecondFixture.Context.Inference(),
            &[],
            &[Tool()],
            64,
            &Recorder,
        )
        .await
        .unwrap();
    let Result=serde_json::from_value(json!({"Id":"result","Role":"Tool","Blocks":[{"Kind":"ToolResult","ToolResult":{"CallId":"call1","Name":"Read","IsError":false,"Artifacts":[],"Content":{"Text":"evidence"}}}]})).unwrap();
    Driver
        .InferMeasured(
            &SecondFixture.Context.Inference(),
            &[Out.Message.clone(), Result],
            &[Tool()],
            64,
            &Recorder,
        )
        .await
        .unwrap();
    assert_eq!(
        SecondFixture.Backend.Requests.lock().await[1]["body"]["messages"][0],
        Native
    );
    let Events = Recorder.0.lock().await;
    let Usage = &Events.iter().find(|(Key, _)| Key == "usage").unwrap().1;
    let Quantities = Usage["Quantities"].as_array().unwrap();
    assert!(
        Quantities
            .iter()
            .any(|Quantity| Quantity["Metric"] == "CacheRead"
                && Quantity["Quantity"] == "60"
                && Quantity["IncludedIn"] == "Input")
    );
    assert!(
        Quantities
            .iter()
            .any(|Quantity| Quantity["Metric"] == "CacheMiss" && Quantity["Quantity"] == "40")
    );
    let (mut Other, Trt) = Fixture(false).await;
    Other.Context.SessionId = SecondFixture.Context.SessionId.clone();
    assert!(
        Trt.Preflight(&Other.Context.Inference(), &[Out.Message], &[Tool()], 64)
            .is_err()
    );
}
#[tokio::test]
async fn EachApiSupportsStreamedReasoningToolsAndUsageWithoutLosingExtensions() {
    for Deepseek in [true, false] {
        let (mut Fixture, Driver) = Fixture(Deepseek).await;
        Fixture.Context.Snapshot.Binding.Parameters = json!({"stream":true});
        let Values = [
            json!({"model":"opaque","choices":[{"index":0,"delta":{"role":"assistant","reasoning_content":"thought","tool_calls":[{"index":0,"id":"c","type":"function","function":{"name":"Read","arguments":"{"}}]},"finish_reason":null}],"native_extra":null}),
            json!({"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"path\":\"evidence.txt\"}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":30,"completion_tokens":4}}),
        ];
        *Fixture.Backend.Chat.lock().await = (
            200,
            Values
                .iter()
                .map(|Value| format!("data: {Value}\n\n"))
                .collect::<String>()
                + "data: [DONE]\n\n",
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
        assert_eq!(Out.OutputTokens, 4);
        assert!(
            Out.Message
                .Blocks
                .iter()
                .any(|Block| Block.Kind == "Reasoning")
        );
        let Payload = Fixture
            .Driver
            .Responses
            .Replay(
                &Fixture.Context.Inference(),
                &Out.Message,
                Driver.NativeFormats()[0],
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            Payload.Continuation["message"]["reasoning_content"],
            "thought"
        );
        assert_eq!(Payload.Events.len(), 3);
    }
}
#[tokio::test]
async fn ProfilesAuthorityAndBudgetsRejectBeforeDispatchForBothApis() {
    for Deepseek in [true, false] {
        let (mut Fixture, Driver) = Fixture(Deepseek).await;
        for Params in [
            json!({"n":2}),
            json!({"tools":[]}),
            json!({"messages":[]}),
            json!({"tool_choice":{"type":"function","function":{"name":"Shell"}}}),
            json!({"max_tokens":1000}),
        ] {
            Fixture.Context.Snapshot.Binding.Parameters = Params;
            assert!(
                Driver
                    .Preflight(&Fixture.Context.Inference(), &[], &[Tool()], 64)
                    .is_err()
            );
        }
        if !Deepseek {
            for Params in [
                json!({"beam_width":2}),
                json!({"best_of":2}),
                json!({"chat_template_kwargs":{"tools":[]}}),
            ] {
                Fixture.Context.Snapshot.Binding.Parameters = Params;
                assert!(
                    Driver
                        .Preflight(&Fixture.Context.Inference(), &[], &[Tool()], 64)
                        .is_err()
                );
            }
        }
        Fixture.Context.Snapshot.Binding.Parameters = json!({"stream":false});
        Fixture.Context.Control.Cancel.cancel();
        assert_eq!(
            Driver
                .InferMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
                .await
                .unwrap_err()
                .Code,
            "Run.Cancelled"
        );
        assert!(Fixture.Backend.Requests.lock().await.is_empty());
    }
}

#[tokio::test]
async fn DeepseekStreamsRequestUsageUnlessTheRecipeDecides() {
    for (Parameters, Expected) in [
        (json!({}), json!({"include_usage":true})),
        (json!({"stream":true}), json!({"include_usage":true})),
        (
            json!({"stream_options":{"include_usage":false}}),
            json!({"include_usage":false}),
        ),
        (json!({"stream":false}), Value::Null),
    ] {
        let (mut Fixture, Driver) = Fixture(true).await;
        Fixture.Context.Snapshot.Binding.Parameters = Parameters;
        // Only the dispatched body matters here; the fixture reply is not a stream.
        let _ = Driver
            .InferMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
            .await;
        let Requests = Fixture.Backend.Requests.lock().await;
        assert_eq!(Requests[0]["body"]["stream_options"], Expected);
    }
}
#[tokio::test]
async fn DeepseekBalanceAndRateRefusalsAreRejectedBeforeExecution() {
    use ArmillaryServerPorts::Gateway::Health::FailureKind;
    for (Status, Kind) in [
        (402, FailureKind::RejectedBeforeExecution),
        (429, FailureKind::RejectedBeforeExecution),
        (400, FailureKind::Unknown),
        (422, FailureKind::Unknown),
        (503, FailureKind::Unknown),
    ] {
        let (Fixture, Driver) = Fixture(true).await;
        *Fixture.Backend.Chat.lock().await = (Status, "{}".into());
        let Fault = Driver
            .InferMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
            .await
            .unwrap_err();
        assert_eq!(Fault.Inference.unwrap().Kind, Kind, "{Status}");
    }
}

#[tokio::test]
async fn AnEndpointWithoutAnErrorContractNeverProvesNonExecution() {
    for Status in [401, 404, 429, 500] {
        let (Fixture, Driver) = Fixture(false).await;
        *Fixture.Backend.Chat.lock().await = (Status, "{}".into());
        let Fault = Driver
            .InferMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
            .await
            .unwrap_err();
        assert_eq!(
            Fault.Inference.unwrap().Kind,
            ArmillaryServerPorts::Gateway::Health::FailureKind::Unknown,
            "{Status}"
        );
    }
}

#[tokio::test]
async fn LocalServersDiscoverAndStreamBelowTheConfiguredPrefix() {
    let mut Formats = std::collections::BTreeSet::new();
    for Id in ["llama.cpp", "MLX", "SGLang", "LMStudio"] {
        let mut F = Fixture::New().await;
        let Driver = ArmillaryDrivers::Native::BuiltIn(&F.Driver.Transport, &F.Driver.Responses)
            .into_iter()
            .find(|D| D.Manifest().Id == Id)
            .unwrap();
        assert!(Formats.insert(Driver.NativeFormats()[0]));
        F.Context.Snapshot.Instance.Driver = Id.into();
        F.Context.Snapshot.Instance.Parameters = json!({"ContextMeter":"Utf8Estimate"});
        F.Context.Snapshot.Binding.ContextTokens = 32768;
        F.Context.Snapshot.Instance.Endpoint = F
            .Context
            .Snapshot
            .Instance
            .Endpoint
            .trim_end_matches("/v1")
            .into();
        for P in [
            json!({"n":2}),
            json!({"tools":[]}),
            json!({"messages":[]}),
            json!({"model":"other"}),
            json!({"n_predict":-1}),
            json!({"max_tokens":2,"max_completion_tokens":4}),
            json!({"max_completion_tokens":128}),
            json!({"chat_template_kwargs":{"tools":[]}}),
        ] {
            F.Context.Snapshot.Binding.Parameters = P;
            assert!(
                Driver
                    .Preflight(&F.Context.Inference(), &[], &[Tool()], 64)
                    .is_err(),
                "{Id}"
            );
        }
        assert!(F.Backend.Requests.lock().await.is_empty());
        *F.Backend.Chat.lock().await = (200, json!({"data":[{"id":"opaque"}]}).to_string());
        assert_eq!(
            Driver.Probe(&F.Context.Snapshot.Instance).await.unwrap()["Models"],
            json!(["opaque"])
        );
        F.Context.Snapshot.Instance.Endpoint.push_str("/v1/");
        F.Context.Snapshot.Binding.Parameters =
            json!({"stream":true,"top_p":0.95,"max_completion_tokens":32});
        let Reason = if Id == "MLX" {
            "reasoning"
        } else {
            "reasoning_content"
        };
        let Events = [
            json!({"model":"opaque","choices":[{"index":0,"delta":{"role":"assistant",(Reason):"fragment"}}]}),
            json!({"model":"opaque","choices":[{"index":0,"delta":{"content":"result"},"finish_reason":"stop"}]}),
            json!({"choices":[],"usage":{"prompt_tokens":20,"completion_tokens":4}}),
        ];
        *F.Backend.Chat.lock().await = (
            200,
            Events
                .iter()
                .map(|V| format!("data: {V}\n\n"))
                .collect::<String>()
                + "data: [DONE]\n\n",
        );
        let Out = Driver
            .InferMeasured(
                &F.Context.Inference(),
                &[TextMessage("User", "input")],
                &[Tool()],
                64,
                &Sink::default(),
            )
            .await
            .unwrap();
        assert_eq!(Out.OutputTokens, 4);
        assert_eq!(
            Out.Message
                .Blocks
                .iter()
                .filter(|B| B.Kind == "Reasoning")
                .count(),
            1
        );
        let Calls = F.Backend.Requests.lock().await;
        assert_eq!(Calls[0]["path"], "/prefix/v1/models");
        assert_eq!(Calls[1]["path"], "/prefix/v1/chat/completions");
        let P = &Calls[1]["body"];
        assert_eq!(P["model"], "opaque");
        assert_eq!(P["top_p"], 0.95);
        assert_eq!(P["max_tokens"], 32);
        assert_eq!(P["stream_options"]["include_usage"], true);
    }
}

#[tokio::test]
async fn DeepInferOnlyAcceptsLocalTextAndReportsRealCounters() {
    let mut F = Fixture::New().await;
    let Driver = ArmillaryDrivers::Native::BuiltIn(&F.Driver.Transport, &F.Driver.Responses)
        .into_iter()
        .find(|D| D.Manifest().Id == "DeepInfer")
        .unwrap();
    assert_eq!(Driver.Manifest().Capabilities, ["Chat"]);
    F.Context.Snapshot.Instance.Driver = "DeepInfer".into();
    F.Context.Snapshot.Instance.Parameters = json!({"ContextMeter":"Utf8Estimate"});
    F.Context.Snapshot.Binding.Capabilities = vec!["Chat".into()];
    F.Context.Snapshot.Binding.ContextTokens = 32768;
    for P in [
        json!({"stream":true}),
        json!({"model":"remote"}),
        json!({"adapter":"other"}),
        json!({"max_tokens":512}),
    ] {
        F.Context.Snapshot.Binding.Parameters = P;
        assert!(
            Driver
                .Preflight(&F.Context.Inference(), &[], &[], 64)
                .is_err()
        );
    }
    F.Context.Snapshot.Binding.Parameters = json!({"temperature":0.0});
    assert!(
        Driver
            .Preflight(&F.Context.Inference(), &[], &[Tool()], 64)
            .is_err()
    );
    assert!(F.Backend.Requests.lock().await.is_empty());
    *F.Backend.Chat.lock().await = (
        200,
        Response(json!({"role":"assistant","content":"ok"}), "stop"),
    );
    let Output = Driver
        .InferMeasured(
            &F.Context.Inference(),
            &[TextMessage("User", "input")],
            &[],
            64,
            &Sink::default(),
        )
        .await
        .unwrap();
    assert_eq!(Output.OutputTokens, 7);
    let Calls = F.Backend.Requests.lock().await;
    let Body = &Calls[0]["body"];
    assert_eq!(Body["stream"], false);
    assert_eq!(Body["max_tokens"], 64);
    assert!(Body.get("stream_options").is_none());
}
