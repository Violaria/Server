mod NativeSupport;
use ArmillaryDrivers::{ModelDriver, Native::OllamaDriver};
use ArmillaryProtocol::Message;
use ArmillaryServerPorts::TextMessage;
use NativeSupport::*;
use serde_json::{Value, json};
use std::time::Duration;

async fn Fixture() -> (Fixture, OllamaDriver) {
    let mut Fixture = Fixture::New().await;
    Fixture.Context.Snapshot.Instance.Driver = "Ollama".into();
    Fixture.Context.Snapshot.Instance.Endpoint = Fixture
        .Context
        .Snapshot
        .Instance
        .Endpoint
        .replace("/v1", "/api");
    Fixture.Context.Snapshot.Instance.Parameters["ContextMeter"] = json!("Utf8Estimate");
    Fixture.Context.Snapshot.Binding.ContextTokens = 8192;
    *Fixture.Backend.Chat.lock().await=(200,json!({"model":"opaque:latest","message":{"role":"assistant","content":"done"},"done":true,"done_reason":"stop","prompt_eval_count":50,"eval_count":4}).to_string());
    let Driver = OllamaDriver {
        Transport: Fixture.Driver.Transport.clone(),
        Responses: Fixture.Driver.Responses.clone(),
    };
    (Fixture, Driver)
}

#[tokio::test]
async fn NativeOptionsThinkFormatAndUnknownParametersKeepTheirApiShape() {
    let (mut Fixture, Driver) = Fixture().await;
    Fixture.Context.Snapshot.Binding.Parameters = json!({"stream":false,"think":"model-defined-future-level","format":{"type":"object","properties":{"answer":{"type":"string"}}},"keep_alive":"5m","options":{"num_predict":12,"num_ctx":4096,"temperature":0,"future":{"x":false}},"unknown":{"array":[],"null":null}});
    let Input = [TextMessage("User", "hello")];
    let Check = Driver
        .Preflight(&Fixture.Context.Inference(), &Input, &[Tool()], 64)
        .unwrap();
    assert_eq!(Check.OutputTokens, 12);
    let Measurement = Driver
        .Measure(&Fixture.Context.Inference(), &Input, &[Tool()], 64)
        .await
        .unwrap();
    assert_eq!(Measurement.Source, "Utf8Estimate");
    assert_eq!(Measurement.EffectiveContextTokens, 4096);
    assert_eq!(Measurement.ConfiguredContextTokens, 8192);
    assert_eq!(Measurement.ReservedOutputTokens, 12);
    assert!(Fixture.Backend.Requests.lock().await.is_empty());
    let Out = Driver
        .Infer(
            &Fixture.Context.Inference(),
            &Input,
            &[Tool()],
            64,
            &Sink::default(),
        )
        .await
        .unwrap();
    assert_eq!(Out.OutputTokens, 4);
    let Requests = Fixture.Backend.Requests.lock().await;
    assert_eq!(Requests.len(), 1);
    assert_eq!(Requests[0]["path"], "/prefix/api/chat");
    for Key in ["options", "think", "format", "keep_alive", "unknown"] {
        assert_eq!(
            Requests[0]["body"][Key],
            Fixture.Context.Snapshot.Binding.Parameters[Key]
        );
    }
    assert_eq!(Requests[0]["body"]["truncate"], false);
    assert_eq!(Requests[0]["body"]["shift"], false);
}

#[tokio::test]
async fn NdjsonThinkingToolsUsageAndExactReplayUseOllamaSemantics() {
    let (mut Fixture, Driver) = Fixture().await;
    Fixture.Context.Snapshot.Binding.Parameters = json!({"stream":true,"think":false});
    let Lines = [
        json!({"model":"opaque:latest","message":{"role":"assistant","thinking":"hidden thought","content":""},"done":false}),
        json!({"model":"opaque:latest","message":{"role":"assistant","content":"星","tool_calls":[{"function":{"index":0,"name":"Read","arguments":{"path":"proof"}}}],"extension":{"x":true}},"done":false}),
        json!({"model":"opaque:latest","message":{"role":"assistant","content":""},"done":true,"done_reason":"stop","prompt_eval_count":50,"prompt_eval_cached_count":20,"eval_count":8,"total_duration":1000,"eval_duration":700,"load_duration":100}),
    ];
    *Fixture.Backend.Chat.lock().await = (
        200,
        Lines
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n"),
    );
    let Recorder = Sink::default();
    let Out = Driver
        .InferMeasured(&Fixture.Context.Inference(), &[], &[Tool()], 64, &Recorder)
        .await
        .unwrap();
    assert_eq!(Out.OutputTokens, 8);
    let Payload = Driver
        .Responses
        .Replay(&Fixture.Context.Inference(), &Out.Message, "ollama.chat")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Payload.Events.len(), 3);
    assert_eq!(Payload.Events[0].Data, Lines[0].to_string());
    assert_eq!(
        Payload.Continuation["message"]["thinking"],
        "hidden thought"
    );
    assert_eq!(
        Payload.Continuation["message"]["tool_calls"][0]["function"]["arguments"],
        json!({"path":"proof"})
    );
    let Call = Out
        .Message
        .Blocks
        .iter()
        .find_map(|Block| Block.ToolCall.as_ref())
        .unwrap();
    let Result:Message=serde_json::from_value(json!({"Id":"t","Role":"Tool","Blocks":[{"Kind":"ToolResult","ToolResult":{"CallId":Call.Id,"Name":"Read","IsError":false,"Artifacts":[],"Content":{"Text":"proof"}}}]})).unwrap();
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
    assert_eq!(
        Requests[1]["body"]["messages"][0],
        Payload.Continuation["message"]
    );
    assert_eq!(Requests[1]["body"]["messages"][1]["tool_name"], "Read");
    assert!(
        Requests[1]["body"]["messages"][1]
            .get("tool_call_id")
            .is_none()
    );
    let Usages = Recorder.0.lock().await;
    let Ledger = &Usages.iter().find(|(Key, _)| Key == "usage").unwrap().1;
    assert!(!Ledger.to_string().contains("hidden thought"));
    assert!(Ledger["Raw"]["Native"].get("message").is_none());
    assert!(
        Ledger["Quantities"]
            .as_array()
            .unwrap()
            .iter()
            .any(|Quantity| Quantity["Metric"] == "CacheRead"
                && Quantity["Quantity"] == "20"
                && Quantity["IncludedIn"] == "Input")
    );
}

#[tokio::test]
async fn InvalidBudgetsOwnedInputsAndRenderOnlyModesFailBeforeDispatch() {
    let (mut Fixture, Driver) = Fixture().await;
    for Parameters in [
        json!({"options":{"num_predict":-1}}),
        json!({"options":{"num_predict":65}}),
        json!({"options":{"num_ctx":0}}),
        json!({"think":1}),
        json!({"model":"other"}),
        json!({"messages":[]}),
        json!({"tools":[]}),
        json!({"_debug_render_only":true}),
    ] {
        Fixture.Context.Snapshot.Binding.Parameters = Parameters;
        assert!(
            Driver
                .Preflight(&Fixture.Context.Inference(), &[], &[], 64)
                .is_err()
        );
    }
    assert!(Fixture.Backend.Requests.lock().await.is_empty());
}

#[tokio::test]
async fn IncompleteBadFramesAndMissingTerminalAreNotSuccessfulResponses() {
    let (mut Fixture, Driver) = Fixture().await;
    Fixture.Context.Snapshot.Binding.Parameters = json!({"stream":true});
    for Raw in [json!({"model":"opaque","message":{"role":"assistant","content":"partial"},"done":false}).to_string(),"{\"error\":\"private upstream text\"}".into(),json!({"model":"other","message":{"role":"assistant","content":"x"},"done":true,"done_reason":"stop"}).to_string(),json!({"model":"opaque","message":{"role":"assistant","tool_calls":[{"function":{"name":"Read","arguments":"incomplete"}}]},"done":true,"done_reason":"stop"}).to_string(),"{\"done\":true".into()] {
  *Fixture.Backend.Chat.lock().await=(200,Raw);assert!(Driver.InferMeasured(&Fixture.Context.Inference(),&[],&[],64,&Sink::default()).await.is_err());
 }
    assert!(Fixture.Artifacts.0.lock().await.is_empty());
    *Fixture.Backend.Chat.lock().await=(200,json!({"model":"opaque","message":{"role":"assistant","tool_calls":[{"function":{"name":"Read","arguments":{"path":"proof"}}}]},"done":true,"done_reason":"length"}).to_string());
    assert!(
        Driver
            .InferMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
            .await
            .is_err()
    );
    assert!(Fixture.Artifacts.0.lock().await.is_empty());
}

#[tokio::test]
async fn CancellationAndDeclaredContextLimitAreEnforced() {
    let (mut Fixture, Driver) = Fixture().await;
    Fixture.Context.Snapshot.Binding.Parameters = json!({"stream":false,"options":{"num_ctx":100}});
    assert!(
        !Driver
            .Measure(
                &Fixture.Context.Inference(),
                &[TextMessage("User", "a".repeat(300))],
                &[],
                64
            )
            .await
            .unwrap()
            .Fits
    );
    assert!(
        Driver
            .Infer(
                &Fixture.Context.Inference(),
                &[TextMessage("User", "a".repeat(300))],
                &[],
                64,
                &Sink::default()
            )
            .await
            .is_err()
    );
    assert!(Fixture.Backend.Requests.lock().await.is_empty());
    *Fixture.Backend.Delay.lock().await = Duration::from_secs(3);
    let Cancel = Fixture.Context.Control.Cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        Cancel.cancel();
    });
    assert_eq!(
        Driver
            .InferMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
            .await
            .unwrap_err()
            .Code,
        "Run.Cancelled"
    );
    assert!(Fixture.Artifacts.0.lock().await.is_empty());
}
