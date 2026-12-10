mod NativeSupport;
use ArmillaryCore::textMessage;
use ArmillaryDrivers::{ModelDriver, Native::ResponsesDriver};
use ArmillaryProtocol::Message;
use NativeSupport::*;
use serde_json::{Value, json};
use std::time::Duration;

fn response(output: Value) -> Value {
    json!({"object":"response","id":"resp_fixture","model":"opaque-snapshot","status":"completed","output":output,"usage":{"input_tokens":30,"output_tokens":7,"input_tokens_details":{"cached_tokens":20},"output_tokens_details":{"reasoning_tokens":3}},"future":{"zero":0,"null":null}})
}
fn message() -> Value {
    json!({"type":"message","id":"msg1","status":"completed","role":"assistant","phase":"final_answer","content":[{"type":"output_text","text":"星月","annotations":[{"type":"url_citation","url":"https://example.org","title":"source"}],"logprobs":[]}],"future":false})
}
fn calls() -> Value {
    json!([
     {"type":"reasoning","id":"reason1","summary":[{"type":"summary_text","text":"checking"}],"encrypted_content":"opaque-signature","future":{"a":null}},
     {"type":"function_call","id":"fc1","status":"completed","call_id":"call1","name":"Read","arguments":"{\"path\":\"evidence.txt\"}"},
     {"type":"function_call","id":"fc2","status":"completed","call_id":"call2","name":"Read","arguments":"{\"path\":\"other.txt\"}"}
    ])
}
async fn fixture() -> (Fixture, ResponsesDriver) {
    let mut fixture = Fixture::new().await;
    fixture.context.snapshot.instance.driver = "OpenAI".into();
    fixture.context.snapshot.instance.parameters["contextMeter"] = json!("utf8Estimate");
    fixture.context.snapshot.binding.contextTokens = 32768;
    *fixture.backend.chat.lock().await = (200, response(json!([message()])).to_string());
    let driver = ResponsesDriver {
        transport: fixture.driver.transport.clone(),
        responses: fixture.driver.responses.clone(),
    };
    (fixture, driver)
}
fn stream(events: &[Value]) -> String {
    events
        .iter()
        .map(|event| {
            format!(
                "event: {}\ndata: {}\n\n",
                event["type"].as_str().unwrap(),
                event
            )
        })
        .collect()
}

fn pendingOperation(fixture: &Fixture) -> ArmillaryProtocol::ModelOperationResult {
    ArmillaryProtocol::ModelOperationResult {
        kind: "operation".into(),
        origin: ArmillaryCore::Native::origin(&fixture.context.inference(), "openai.responses")
            .unwrap(),
        remoteId: "resp_fixture".into(),
        state: "queued".into(),
        cursor: None,
    }
}

#[tokio::test]
async fn failedOperationWithoutUsageKeepsCostUnknownAndRejectsRegressedProgress() {
    use ArmillaryCore::Gateway::Operations::RemoteOperationResult;
    let (fixture, driver) = fixture().await;
    let mut operation = pendingOperation(&fixture);
    operation.state = "running".into();
    *fixture.backend.chat.lock().await = (
        200,
        json!({"object":"response","id":"resp_fixture","status":"queued"}).to_string(),
    );
    assert!(
        driver
            .retrieveOperation(
                &fixture.context.inference(),
                &operation,
                &[tool()],
                64,
                &Sink::default()
            )
            .await
            .is_err()
    );
    let raw = json!({"object":"response","id":"resp_fixture","status":"failed","error":{"code":"provider_fault","future":null},"usage":null}).to_string();
    *fixture.backend.chat.lock().await = (200, raw.clone());
    let sink = Sink::default();
    let RemoteOperationResult::Terminated {
        state, response, ..
    } = driver
        .retrieveOperation(
            &fixture.context.inference(),
            &operation,
            &[tool()],
            64,
            &sink,
        )
        .await
        .unwrap()
    else {
        panic!("expected terminal error")
    };
    assert_eq!(state, "failed");
    assert_eq!(response, raw);
    let events = sink.0.lock().await;
    assert_eq!(events.len(), 1);
    let output = events[0].1["quantities"]
        .as_array()
        .unwrap()
        .iter()
        .find(|quantity| quantity["metric"] == "output")
        .unwrap();
    assert!(output.get("quantity").is_none_or(Value::is_null));
    assert!(fixture.artifacts.0.lock().await.is_empty());
}

#[tokio::test]
async fn operationLookupKeepsOriginalIdentityNativeOptionsAndExactTerminalResult() {
    use ArmillaryCore::Gateway::Operations::RemoteOperationResult;
    let (mut fixture, driver) = fixture().await;
    fixture.context.snapshot.binding.recipe.as_mut().unwrap().requestOptions = Some(
        serde_json::from_value(json!({"headers":{"x-fixture":{"value":"lookup-options"}},"query":[{"name":"api-version","value":{"value":"fixture-version"}}]})).unwrap());
    let operation = pendingOperation(&fixture);
    let mut progress = response(json!([]));
    progress["status"] = json!("in_progress");
    progress["usage"] = Value::Null;
    let raw = progress.to_string();
    *fixture.backend.chat.lock().await = (200, raw.clone());
    let sink = Sink::default();
    let RemoteOperationResult::Pending {
        operation: next,
        response: saved,
    } = driver
        .retrieveOperation(
            &fixture.context.inference(),
            &operation,
            &[tool()],
            64,
            &sink,
        )
        .await
        .unwrap()
    else {
        panic!("expected pending")
    };
    assert_eq!(next.remoteId, operation.remoteId);
    assert_eq!(next.state, "running");
    assert_eq!(saved, raw);
    assert!(sink.0.lock().await.is_empty());
    assert!(fixture.artifacts.0.lock().await.is_empty());
    *fixture.backend.chat.lock().await = (200, response(calls()).to_string());
    let RemoteOperationResult::Completed(output) = driver
        .retrieveOperation(&fixture.context.inference(), &next, &[tool()], 64, &sink)
        .await
        .unwrap()
    else {
        panic!("expected completion")
    };
    assert_eq!(output.output.outputTokens, 7);
    assert_eq!(output.receipt.remoteId, operation.remoteId);
    assert_eq!(output.receipt.state, "completed");
    assert_eq!(
        serde_json::from_str::<Value>(&output.receipt.response).unwrap(),
        response(calls())
    );
    let payload = driver
        .responses
        .replay(
            &fixture.context.inference(),
            &output.output.message,
            "openai.responses",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(payload.continuation["output"], calls());
    let requests = fixture.backend.requests.lock().await;
    assert_eq!(requests.len(), 2);
    for request in requests.iter() {
        assert_eq!(request["method"], "GET");
        assert_eq!(request["path"], "/prefix/v1/responses/resp_fixture");
        assert_eq!(request["query"], "api-version=fixture-version");
        assert_eq!(request["header"], "lookup-options");
        assert_eq!(request["body"], Value::Null);
    }
}

#[tokio::test]
async fn nativeCancelUsesOriginalJobAndKeepsTerminalCostWithoutAssistantArtifacts() {
    use ArmillaryCore::Gateway::Operations::RemoteOperationResult;
    let (fixture, driver) = fixture().await;
    let operation = pendingOperation(&fixture);
    let mut cancelled = response(json!([]));
    cancelled["status"] = json!("cancelled");
    let raw = cancelled.to_string();
    *fixture.backend.chat.lock().await = (200, raw.clone());
    let sink = Sink::default();
    for _ in 0..2 {
        let RemoteOperationResult::Terminated {
            origin,
            remoteId,
            state,
            response,
            usage,
        } = driver
            .cancelOperation(
                &fixture.context.inference(),
                &operation,
                &[tool()],
                64,
                &sink,
            )
            .await
            .unwrap()
        else {
            panic!("expected terminal cancellation")
        };
        assert_eq!(origin, operation.origin);
        assert_eq!(remoteId, operation.remoteId);
        assert_eq!(state, "cancelled");
        assert_eq!(response, raw);
        assert!(usage.quantities.iter().any(
            |quantity| quantity.metric == "output" && quantity.quantity.as_deref() == Some("7")
        ));
    }
    assert!(fixture.artifacts.0.lock().await.is_empty());
    let events = sink.0.lock().await;
    assert_eq!(events.len(), 2);
    assert!(events.iter().all(|(kind, _)| kind == "usage"));
    assert!(
        events[0].1["quantities"]
            .as_array()
            .unwrap()
            .iter()
            .any(|quantity| quantity["metric"] == "output" && quantity["quantity"] == "7")
    );
    for request in fixture.backend.requests.lock().await.iter() {
        assert_eq!(request["method"], "POST");
        assert_eq!(request["path"], "/prefix/v1/responses/resp_fixture/cancel");
        assert_eq!(request["body"], json!({}));
    }
}

#[tokio::test]
async fn operationPortsRejectForeignOriginChangedResponseAndCancelledLocalTransport() {
    let (fixture, driver) = fixture().await;
    let operation = pendingOperation(&fixture);
    let mut foreign = operation.clone();
    foreign.origin.instance.id = "foreign".into();
    assert!(
        driver
            .retrieveOperation(
                &fixture.context.inference(),
                &foreign,
                &[tool()],
                64,
                &Sink::default()
            )
            .await
            .is_err()
    );
    assert!(fixture.backend.requests.lock().await.is_empty());
    let mut changed = response(json!([]));
    changed["id"] = json!("another-job");
    *fixture.backend.chat.lock().await = (200, changed.to_string());
    assert!(
        driver
            .retrieveOperation(
                &fixture.context.inference(),
                &operation,
                &[tool()],
                64,
                &Sink::default()
            )
            .await
            .is_err()
    );
    assert!(fixture.artifacts.0.lock().await.is_empty());
    fixture.context.control.cancel.cancel();
    assert_eq!(
        driver
            .cancelOperation(
                &fixture.context.inference(),
                &operation,
                &[tool()],
                64,
                &Sink::default()
            )
            .await
            .unwrap_err()
            .code,
        "run.cancelled"
    );
    assert_eq!(fixture.backend.requests.lock().await.len(), 1);
}

#[tokio::test]
async fn nativeRequestsPreserveFullParametersOptionsAndExternalPrompts() {
    let (mut fixture, driver) = fixture().await;
    fixture.context.snapshot.binding.parameters = json!({"stream":false,"max_output_tokens":17,"reasoning":{"effort":"high","future":null},"text":{"format":{"type":"json_object"}},"store":false,"include":["reasoning.encrypted_content"],"future":{"zero":0,"empty":[],"disabled":false}});
    fixture.context.snapshot.prompts.insert("system".into(),serde_json::from_value(json!({"reference":{"id":"system","revision":1},"variables":{},"sha256":"0".repeat(64),"content":"External system prompt."})).unwrap());
    fixture.context.snapshot.binding.recipe.as_mut().unwrap().requestOptions=Some(serde_json::from_value(json!({"headers":{"x-fixture":{"value":"native-options"}},"query":[{"name":"tag","value":{"value":"one"}},{"name":"tag","value":{"value":"two"}}]})).unwrap());
    let input = [textMessage("user", "question")];
    let check = driver
        .preflight(&fixture.context.inference(), &input, &[tool()], 64)
        .unwrap();
    assert_eq!(check.outputTokens, 17);
    let measurement = driver
        .measure(&fixture.context.inference(), &input, &[tool()], 64)
        .await
        .unwrap();
    assert_eq!(measurement.reservedOutputTokens, 17);
    assert!(fixture.backend.requests.lock().await.is_empty());
    let sink = Sink::default();
    let result = driver
        .infer(&fixture.context.inference(), &input, &[tool()], 64, &sink)
        .await
        .unwrap();
    assert_eq!(result.outputTokens, 7);
    let requests = fixture.backend.requests.lock().await;
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0]["path"], "/prefix/v1/responses");
    assert_eq!(requests[0]["query"], "tag=one&tag=two");
    assert_eq!(requests[0]["header"], "native-options");
    let body = &requests[0]["body"];
    assert!(body.get("messages").is_none());
    assert_eq!(body["input"][0]["content"], "External system prompt.");
    assert_eq!(body["input"][1]["content"], "question");
    assert_eq!(body["tools"][0]["name"], "Read");
    assert_eq!(body["tools"][0]["strict"], false);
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
    let events = sink.0.lock().await;
    let usage = events.iter().find(|(key, _)| key == "usage").unwrap();
    assert_eq!(usage.1["quantities"][2]["includedIn"], "input");
    assert_eq!(usage.1["quantities"][3]["quantity"], "3");
    assert!(
        !events
            .iter()
            .filter(|(key, _)| key == "extension.model.request")
            .any(|(_, value)| value.to_string().contains("native-options"))
    );
}
#[tokio::test]
async fn exactOutputItemsAndParallelResultsSurviveANewRun() {
    let (mut fixture, driver) = fixture().await;
    let raw = response(calls()).to_string();
    *fixture.backend.chat.lock().await = (200, raw.clone());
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
    let payload = driver
        .responses
        .replay(
            &fixture.context.inference(),
            &out.message,
            "openai.responses",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(payload.response.as_deref(), Some(raw.as_str()));
    assert_eq!(payload.continuation["output"], calls());
    assert_eq!(fixture.artifacts.0.lock().await.len(), 1);
    let result:Message=serde_json::from_value(json!({"id":"results","role":"tool","blocks":[
 {"kind":"toolResult","toolResult":{"callId":"call1","name":"Read","isError":false,"artifacts":[],"content":{"text":"one"}}},
 {"kind":"toolResult","toolResult":{"callId":"call2","name":"Read","isError":true,"artifacts":[],"content":{"error":"missing"}}}]})).unwrap();
    fixture.context.runId = "next-run".into();
    *fixture.backend.chat.lock().await = (200, response(json!([message()])).to_string());
    driver
        .inferMeasured(
            &fixture.context.inference(),
            &[out.message.clone(), result],
            &[tool()],
            64,
            &Sink::default(),
        )
        .await
        .unwrap();
    let requests = fixture.backend.requests.lock().await;
    let input = requests[1]["body"]["input"].as_array().unwrap();
    assert_eq!(&input[..3], calls().as_array().unwrap());
    assert_eq!(input[3]["type"], "function_call_output");
    assert_eq!(input[4]["call_id"], "call2");
    assert_eq!(input[4]["output"], "{\"error\":\"missing\"}");
    drop(requests);
    let mut tampered = out.message.clone();
    tampered.blocks[0].text = Some("changed".into());
    assert!(
        driver
            .preflight(&fixture.context.inference(), &[tampered], &[tool()], 64)
            .is_err()
    );
    fixture.context.snapshot.binding.providerModel = "different".into();
    assert!(
        driver
            .preflight(&fixture.context.inference(), &[out.message], &[tool()], 64)
            .is_err()
    );
    assert_eq!(fixture.backend.requests.lock().await.len(), 2);
}
#[tokio::test]
async fn streamingRetainsOrderExtensionsAndCompleteSignedItems() {
    let (mut fixture, driver) = fixture().await;
    fixture.context.snapshot.binding.parameters = json!({"stream":true});
    let output = calls();
    let terminal = response(output);
    let events = vec![
        json!({"type":"response.created","sequence_number":0,"response":{"id":"resp_fixture"}}),
        json!({"type":"response.reasoning_summary_text.delta","sequence_number":1,"output_index":0,"summary_index":0,"delta":"checking"}),
        json!({"type":"response.function_call_arguments.delta","sequence_number":2,"output_index":1,"delta":"{\"path\":"}),
        json!({"type":"response.function_call_arguments.delta","sequence_number":3,"output_index":1,"delta":"\"evidence.txt\"}"}),
        json!({"type":"response.future_metadata","sequence_number":4,"unknown":false}),
        json!({"type":"response.completed","sequence_number":5,"response":terminal}),
    ];
    *fixture.backend.chat.lock().await = (200, stream(&events));
    let sink = Sink::default();
    let out = driver
        .inferMeasured(&fixture.context.inference(), &[], &[tool()], 64, &sink)
        .await
        .unwrap();
    assert_eq!(
        out.message
            .blocks
            .iter()
            .filter(|block| block.kind == "toolCall")
            .count(),
        2
    );
    let payload = driver
        .responses
        .replay(
            &fixture.context.inference(),
            &out.message,
            "openai.responses",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        payload
            .events
            .iter()
            .map(|event| serde_json::from_str::<Value>(&event.data).unwrap())
            .collect::<Vec<_>>(),
        events
    );
    assert_eq!(payload.continuation["output"], calls());
    assert!(
        sink.0
            .lock()
            .await
            .iter()
            .any(|(key, value)| key == "model.reasoning" && value["text"] == "checking")
    );
}
#[tokio::test]
async fn interruptedInconsistentAndFailedStreamsCannotProduceExecutableTools() {
    let (mut fixture, driver) = fixture().await;
    fixture.context.snapshot.binding.parameters = json!({"stream":true});
    let done =
        json!({"type":"response.completed","sequence_number":3,"response":response(calls())});
    for events in [
        vec![json!({"type":"response.function_call_arguments.delta","output_index":1,"delta":"{"})],
        vec![
            json!({"type":"response.function_call_arguments.delta","output_index":1,"delta":"{}"}),
            done.clone(),
        ],
        vec![
            json!({"type":"response.created","response":{"id":"other"}}),
            done.clone(),
        ],
        vec![
            json!({"type":"response.future","sequence_number":4}),
            done.clone(),
        ],
        vec![json!({"type":"error","message":"private provider error"})],
        vec![done.clone(), done],
    ] {
        *fixture.backend.chat.lock().await = (200, stream(&events));
        let error = driver
            .inferMeasured(
                &fixture.context.inference(),
                &[],
                &[tool()],
                64,
                &Sink::default(),
            )
            .await
            .unwrap_err();
        assert!(!error.to_string().contains("private provider"));
    }
    assert!(fixture.artifacts.0.lock().await.is_empty());
}
#[tokio::test]
async fn unsupportedModesAndAuthorityConflictsFailWithoutNetworkIo() {
    let (mut fixture, driver) = fixture().await;
    for parameters in [
        json!({"background":true}),
        json!({"stream":null}),
        json!({"input":[]}),
        json!({"model":"foreign"}),
        json!({"instructions":"override"}),
        json!({"previous_response_id":"foreign"}),
        json!({"tools":[{"type":"web_search"}]}),
        json!({"tool_choice":{"type":"function","name":"Shell"}}),
        json!({"max_output_tokens":65}),
    ] {
        fixture.context.snapshot.binding.parameters = parameters;
        assert!(
            driver
                .preflight(&fixture.context.inference(), &[], &[tool()], 64)
                .is_err()
        );
    }
    fixture.context.snapshot.binding.parameters = json!({});
    fixture
        .context
        .snapshot
        .binding
        .recipe
        .as_mut()
        .unwrap()
        .candidateSelection = Some(serde_json::from_value(json!({"kind":"manual"})).unwrap());
    assert!(
        driver
            .preflight(&fixture.context.inference(), &[], &[], 64)
            .is_err()
    );
    assert!(fixture.backend.requests.lock().await.is_empty());
}
#[tokio::test]
async fn malformedPartialAndHostedToolOutputsNeverExecute() {
    let (fixture, driver) = fixture().await;
    let mut partial = response(calls());
    partial["status"] = json!("incomplete");
    partial["incomplete_details"] = json!({"reason":"max_output_tokens"});
    let mut badargs = response(calls());
    badargs["output"][1]["arguments"] = json!("{");
    let mut duplicate = response(calls());
    duplicate["output"][2]["call_id"] = json!("call1");
    for value in [
        partial,
        badargs,
        duplicate,
        response(json!([{"type":"web_search_call","id":"search1","status":"completed"}])),
        json!({"object":"response","id":"resp_fixture","status":"failed","error":{"message":"private"},"output":[]}),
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
}
#[tokio::test]
async fn refusalAndBoundedTextTruncationArePreserved() {
    let (fixture, driver) = fixture().await;
    for content in [
        json!([{"type":"refusal","refusal":"Cannot comply."}]),
        json!([{"type":"output_text","text":"Partial answer"}]),
    ] {
        let mut message = message();
        message["content"] = content;
        let mut value = response(json!([message]));
        if value["output"][0]["content"][0]["type"] == "output_text" {
            value["status"] = json!("incomplete");
            value["incomplete_details"] = json!({"reason":"max_output_tokens"});
        }
        *fixture.backend.chat.lock().await = (200, value.to_string());
        let out = driver
            .inferMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
            .await
            .unwrap();
        assert_eq!(out.message.blocks.len(), 1);
        assert_eq!(out.message.blocks[0].kind, "text");
    }
}
#[tokio::test]
async fn catalogAssembliesKeepExplicitNativeOverrides() {
    let (mut fixture, driver) = fixture().await;
    let recipe = fixture.context.snapshot.binding.recipe.as_mut().unwrap();
    recipe.catalogRevision = Some("tabulariumBf1caa2@1".into());
    recipe.aliases=Some(serde_json::from_value(json!({"compact_threshold":2000,"include":["message.output_text.logprobs"],"reasoning_effort":"high"})).unwrap());
    fixture.context.snapshot.binding.parameters =
        json!({"stream":false,"include":[],"reasoning":{"effort":"low","future":false}});
    driver
        .inferMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
        .await
        .unwrap();
    let requests = fixture.backend.requests.lock().await;
    let body = &requests[0]["body"];
    assert_eq!(
        body["context_management"],
        json!([{"type":"compaction","compact_threshold":2000}])
    );
    assert_eq!(body["include"], json!([]));
    assert_eq!(body["reasoning"]["effort"], "low");
}
#[tokio::test]
async fn cancellationTimeoutsAndHttpErrorsDoNotRetry() {
    let (mut secondFixture, driver) = fixture().await;
    // Only a stream is held to the idle limit while it waits for headers.
    secondFixture.context.snapshot.binding.parameters = json!({"stream":true});
    *secondFixture.backend.delay.lock().await = Duration::from_secs(2);
    assert_eq!(
        driver
            .inferMeasured(
                &secondFixture.context.inference(),
                &[],
                &[],
                64,
                &Sink::default()
            )
            .await
            .unwrap_err()
            .code,
        "model.idleTimeout"
    );
    assert_eq!(secondFixture.backend.requests.lock().await.len(), 1);
    secondFixture.context.control.cancel.cancel();
    assert_eq!(
        driver
            .inferMeasured(
                &secondFixture.context.inference(),
                &[],
                &[],
                64,
                &Sink::default()
            )
            .await
            .unwrap_err()
            .code,
        "run.cancelled"
    );
    assert_eq!(secondFixture.backend.requests.lock().await.len(), 1);
    let (secondFixture, driver) = fixture().await;
    *secondFixture.backend.chat.lock().await = (429, "private diagnostic".into());
    let error = driver
        .inferMeasured(
            &secondFixture.context.inference(),
            &[],
            &[],
            64,
            &Sink::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "model.http");
    assert!(!error.to_string().contains("private diagnostic"));
    assert_eq!(
        error.inference.unwrap().kind,
        ArmillaryCore::Gateway::Health::FailureKind::RejectedBeforeExecution
    );
    assert_eq!(secondFixture.backend.requests.lock().await.len(), 1);
    // A non-streaming response is complete before its headers: it outlasts the
    // one-second idle limit and is accepted once.
    let (fixture, driver) = fixture().await;
    *fixture.backend.delay.lock().await = Duration::from_millis(1500);
    driver
        .inferMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
        .await
        .unwrap();
    assert_eq!(fixture.backend.requests.lock().await.len(), 1);
}

fn hosted(fixture: &mut Fixture, profile: &str, tools: Value) {
    fixture
        .context
        .snapshot
        .binding
        .recipe
        .as_mut()
        .unwrap()
        .profile = profile.into();
    fixture.context.snapshot.recipe.permissions.nativeTools = Some(
        tools
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| {
                serde_json::from_value(json!({"driver":"OpenAI","tool":tool["type"]})).unwrap()
            })
            .collect(),
    );
    fixture.context.snapshot.binding.parameters = json!({"stream":false,"tools":tools});
}

#[tokio::test]
async fn mediaStreamAcceptsBoundedLargeItemsWithoutBroadcastingBytes() {
    use base64::Engine;
    let (mut fixture, driver) = fixture().await;
    hosted(&mut fixture, "media", json!([{"type":"image_generation"}]));
    fixture.context.snapshot.binding.parameters["stream"] = json!(true);
    let mut bytes = vec![0_u8; 900_000];
    bytes[..8].copy_from_slice(b"\x89PNG\r\n\x1a\n");
    let encoded = base64::engine::general_purpose::STANDARD.encode(&bytes);
    let item =
        json!({"type":"image_generation_call","id":"img1","status":"completed","result":encoded});
    *fixture.backend.chat.lock().await = (
        200,
        stream(&[
            json!({"type":"response.created","sequence_number":0,"response":{"id":"resp_fixture"}}),
            json!({"type":"response.image_generation_call.in_progress","sequence_number":1,"item_id":"img1","output_index":0}),
            json!({"type":"response.completed","sequence_number":2,"response":response(json!([item]))}),
        ]),
    );
    let sink = Sink::default();
    let output = driver
        .inferMeasured(&fixture.context.inference(), &[], &[], 64, &sink)
        .await
        .unwrap();
    assert_eq!(output.message.blocks.len(), 1);
    let artifact = output.message.blocks[0].artifact.as_ref().unwrap();
    assert_eq!(fixture.artifacts.0.lock().await[&artifact.id], bytes);
    assert!(!json!(*sink.0.lock().await).to_string().contains(&encoded));
}

#[tokio::test]
async fn undeclaredDuplicateAndCorruptNativeResultsNeverPublishMedia() {
    let (mut fixture, driver) = fixture().await;
    hosted(&mut fixture, "media", json!([{"type":"image_generation"}]));
    for output in [
        json!([{"type":"web_search_call","id":"ws1","status":"completed"}]),
        json!([{"type":"image_generation_call","id":"img1","status":"completed","result":"https://untrusted.invalid/image"}]),
        json!([{"type":"image_generation_call","id":"img1","status":"completed","result":"bm90IGEgcG5n"}]),
        json!([{"type":"image_generation_call","id":"img1","status":"generating"}]),
        json!([{"type":"image_generation_call","id":"img1","status":"failed"},{"type":"image_generation_call","id":"img1","status":"failed"}]),
    ] {
        *fixture.backend.chat.lock().await = (200, response(output).to_string());
        assert!(
            driver
                .inferMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
                .await
                .is_err()
        );
    }
    assert!(fixture.artifacts.0.lock().await.is_empty());
}

#[tokio::test]
async fn hostedSearchPreservesParametersEvidenceAndExactContinuation() {
    let (mut fixture, driver) = fixture().await;
    let tools = json!([{"type":"web_search","filters":{"allowed_domains":["example.org"]},"future":{"false":false,"zero":0}},
        {"type":"file_search","vector_store_ids":["vs_private"],"ranking_options":{"score_threshold":0.5}}]);
    hosted(&mut fixture, "nativeTools", tools.clone());
    let mut output = calls().as_array().unwrap().clone();
    output.extend([json!({"type":"web_search_call","id":"ws1","status":"completed","action":{"type":"search","query":"opaque"}}),
        json!({"type":"file_search_call","id":"fs1","status":"completed","queries":["q"],"results":[{"text":"private document","score":0.9}]}), message()]);
    let raw = response(json!(output));
    *fixture.backend.chat.lock().await = (200, raw.to_string());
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
    assert_eq!(
        out.message
            .blocks
            .iter()
            .filter(|block| block.kind == "toolCall")
            .count(),
        2
    );
    let payload = fixture
        .driver
        .responses
        .replay(
            &fixture.context.inference(),
            &out.message,
            "openai.responses",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(payload.response.as_ref().unwrap()).unwrap(),
        raw
    );
    driver
        .inferMeasured(
            &fixture.context.inference(),
            &[out.message],
            &[tool()],
            64,
            &Sink::default(),
        )
        .await
        .unwrap();
    let requests = fixture.backend.requests.lock().await;
    assert_eq!(
        &requests[0]["body"]["tools"].as_array().unwrap()[1..],
        tools.as_array().unwrap()
    );
    assert_eq!(requests[1]["body"]["input"], json!(output));
}

#[tokio::test]
async fn nativeToolsFailBeforeDispatchWithoutExactAuthorityOrSupportedProfile() {
    let (mut fixture, driver) = fixture().await;
    hosted(&mut fixture, "nativeTools", json!([{"type":"web_search"}]));
    fixture.context.snapshot.recipe.permissions.nativeTools = None;
    assert_eq!(
        driver
            .inferMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
            .await
            .unwrap_err()
            .code,
        "model.toolAuthority"
    );
    fixture.context.snapshot.recipe.permissions.nativeTools = Some(vec![
        serde_json::from_value(json!({"driver":"other","tool":"web_search"})).unwrap(),
    ]);
    assert!(
        driver
            .preflight(&fixture.context.inference(), &[], &[], 64)
            .is_err()
    );
    for (profile, kind) in [
        ("agent", "web_search"),
        ("nativeTools", "image_generation"),
        ("media", "computer_use_preview"),
        ("media", "mcp"),
    ] {
        hosted(&mut fixture, profile, json!([{"type":kind}]));
        assert!(
            driver
                .inferMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
                .await
                .is_err()
        );
    }
    assert!(fixture.backend.requests.lock().await.is_empty());
}

#[tokio::test]
async fn auxiliaryCallsDisableHostedToolsAndRunOverridesCannotExpandThem() {
    let (mut fixture, driver) = fixture().await;
    hosted(&mut fixture, "nativeTools", json!([{"type":"web_search"}]));
    fixture.context.snapshot.binding.parameters["tool_choice"] = json!({"type":"web_search"});
    fixture.context.modelTools = ArmillaryCore::NativeTools::ModelToolMode::Disabled;
    fixture.context.snapshot.recipe.permissions.nativeTools = None;
    driver
        .inferMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
        .await
        .unwrap();
    let requests = fixture.backend.requests.lock().await;
    assert_eq!(requests[0]["body"]["tools"], json!([]));
    assert_eq!(requests[0]["body"]["tool_choice"], "none");
    drop(requests);
    fixture
        .context
        .snapshot
        .binding
        .recipe
        .as_mut()
        .unwrap()
        .controls = Some(
        serde_json::from_value(json!({"clearTools":{"kind":"boolean","default":false,
            "whenTrue":{"tools":[]},"whenFalse":{}}}))
        .unwrap(),
    );
    fixture.context.modelControls =
        Some(serde_json::from_value(json!({"clearTools":true})).unwrap());
    assert_eq!(
        driver
            .inferMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
            .await
            .unwrap_err()
            .code,
        "model.toolAuthority"
    );
    assert_eq!(fixture.backend.requests.lock().await.len(), 1);
}

#[tokio::test]
async fn generatedImagesAreOwnedArtifactsWithVerbatimNativeReplay() {
    use base64::Engine;
    let (mut fixture, driver) = fixture().await;
    hosted(
        &mut fixture,
        "media",
        json!([{"type":"image_generation","output_format":"png","quality":"high"}]),
    );
    // Valid 1x1 PNG; the adapter checks the bounded media envelope, not image rendering.
    let data = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";
    let item = json!({"type":"image_generation_call","id":"img1","status":"completed","result":data,"output_format":"png","revised_prompt":"private"});
    *fixture.backend.chat.lock().await =
        (200, response(json!([item.clone(), message()])).to_string());
    let out = driver
        .inferMeasured(&fixture.context.inference(), &[], &[], 64, &Sink::default())
        .await
        .unwrap();
    assert_eq!(out.message.blocks[0].kind, "artifact");
    let artifact = out
        .message
        .blocks
        .iter()
        .find_map(|block| block.artifact.as_ref())
        .unwrap()
        .clone();
    assert_eq!(artifact.owner.id, fixture.context.sessionId);
    assert_eq!(artifact.mediaType, "image/png");
    assert_eq!(
        fixture.artifacts.0.lock().await[&artifact.id],
        base64::engine::general_purpose::STANDARD
            .decode(data)
            .unwrap()
    );
    let raw = fixture
        .driver
        .responses
        .replay(
            &fixture.context.inference(),
            &out.message,
            "openai.responses",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(raw.continuation["output"][0], item);
    driver
        .inferMeasured(
            &fixture.context.inference(),
            std::slice::from_ref(&out.message),
            &[],
            64,
            &Sink::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        fixture.backend.requests.lock().await[1]["body"]["input"][0],
        item
    );
    let projected = ArmillaryCore::Native::project(&[out.message], "summary").unwrap();
    fixture.context.modelTools = ArmillaryCore::NativeTools::ModelToolMode::Disabled;
    *fixture.backend.chat.lock().await = (200, response(json!([message()])).to_string());
    driver
        .inferMeasured(
            &fixture.context.inference(),
            &projected,
            &[],
            64,
            &Sink::default(),
        )
        .await
        .unwrap();
    let requests = fixture.backend.requests.lock().await;
    assert!(!requests[2]["body"]["input"].to_string().contains(data));
    assert!(
        requests[2]["body"]["input"]
            .to_string()
            .contains(&artifact.id)
    );
}

#[tokio::test]
async fn cancellationRacingCompletionDoesNotPublishToolsOrMedia() {
    use ArmillaryCore::Gateway::Operations::RemoteOperationResult;
    let (fixture, driver) = fixture().await;
    let operation = pendingOperation(&fixture);
    let raw = response(json!([
        {"type":"function_call","id":"fc_late","call_id":"call_late","name":"Read","arguments":"{\"path\":\"file\"}"},
        {"type":"image_generation_call","id":"img_late","status":"completed","result":"opaque"}
    ])).to_string();
    *fixture.backend.chat.lock().await = (200, raw.clone());
    let sink = Sink::default();
    let RemoteOperationResult::Terminated {
        state,
        response,
        usage,
        ..
    } = driver
        .cancelOperation(
            &fixture.context.inference(),
            &operation,
            &[tool()],
            64,
            &sink,
        )
        .await
        .unwrap()
    else {
        panic!("cleanup must remain non-executable")
    };
    assert_eq!(state, "completed");
    assert_eq!(response, raw);
    assert!(
        usage.quantities.iter().any(
            |quantity| quantity.metric == "output" && quantity.quantity.as_deref() == Some("7")
        )
    );
    assert!(fixture.artifacts.0.lock().await.is_empty());
    assert!(sink.0.lock().await.iter().all(|(kind, _)| kind == "usage"));
}

#[path = "NativeSupport/ResponsesResume.rs"]
mod Resume;

#[tokio::test]
async fn backgroundProfilePreservesStreamStorageAndExtensionsButOwnsCursor() {
    let (mut fixture, driver) = fixture().await;
    fixture
        .context
        .snapshot
        .binding
        .recipe
        .as_mut()
        .unwrap()
        .profile = "background".into();
    for stream in [false, true] {
        fixture.context.snapshot.binding.parameters =
            json!({"stream":stream,"store":false,"future":{"x":[null,false,0]}});
        let request = driver
            .preflight(&fixture.context.inference(), &[], &[tool()], 64)
            .unwrap();
        assert_eq!(request.outputTokens, 64);
    }
    fixture.context.snapshot.binding.parameters = json!({"background":false});
    assert!(
        driver
            .preflight(&fixture.context.inference(), &[], &[tool()], 64)
            .is_err()
    );
    fixture.context.snapshot.binding.parameters = json!({});
    fixture
        .context
        .snapshot
        .binding
        .recipe
        .as_mut()
        .unwrap()
        .requestOptions = Some(
        serde_json::from_value(
            json!({"query":[{"name":"starting_after","value":{"value":"forged"}}]}),
        )
        .unwrap(),
    );
    assert!(
        driver
            .preflight(&fixture.context.inference(), &[], &[tool()], 64)
            .is_err()
    );
    assert!(fixture.backend.requests.lock().await.is_empty());
}

#[tokio::test]
async fn seedRegionalKeysDiscoveryAndStatelessToolReplay() {
    use ArmillaryDrivers::{HttpTransport, Native::SeedDriver};
    use std::{collections::BTreeMap, sync::Arc};
    let secretDir = tempfile::tempdir().unwrap();
    let mut secrets = BTreeMap::new();
    for name in ["first", "second"] {
        let path = secretDir.path().join(name);
        std::fs::write(&path, format!("fixture-{name}")).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        secrets.insert(name.to_owned(), path);
    }
    let transport = Arc::new(HttpTransport::new(secrets).unwrap());
    let mut instances = Vec::new();
    for name in ["first", "second"] {
        let (mut f, _) = fixture().await;
        let instance = &mut f.context.snapshot.instance;
        instance.id = name.into();
        instance.driver = "Seed".into();
        instance.secretRef = Some(name.into());
        instance.endpoint = instance.endpoint.replace("/prefix/v1", "/prefix/api/v3");
        f.context.snapshot.binding.instance.id = name.into();
        f.context.snapshot.binding.providerModel = format!("dola-seed-2-1-turbo-{name}");
        let driver = SeedDriver {
            transport: transport.clone(),
            responses: f.driver.responses.clone(),
        };
        *f.backend.chat.lock().await=(200,json!({"object":"list","data":[{"api_supported":{"responses":true},"domain":"LLM","id":f.context.snapshot.binding.providerModel},{"api_supported":{"images/generations":true},"domain":"ImageGeneration","id":"dola-seedream-5-5-261028"},{"api_supported":{"contents/generations":true},"domain":"VideoGeneration","id":"dreamina-seedance-2-5-260628"}]}).to_string());
        let roster = driver.probe(instance).await.unwrap();
        assert_eq!(
            roster["modelDetails"]["dola-seedream-5-5-261028"]["capabilities"],
            json!(["image.generate"])
        );
        assert_eq!(
            roster["modelDetails"]["dreamina-seedance-2-5-260628"]["capabilities"],
            json!(["video.generate"])
        );
        *f.backend.chat.lock().await = (
            404,
            json!({"error":{"code":"ModelNotOpen","message":"account-specific details"}})
                .to_string(),
        );
        let denied = driver.probe(instance).await.unwrap_err();
        assert_eq!(denied.params["providerCode"], "ModelNotOpen");
        assert!(!denied.message.contains("account-specific"));
        *f.backend.chat.lock().await = (403, "{}".into());
        assert!(driver.probe(instance).await.is_err());
        {
            let reqs = f.backend.requests.lock().await;
            assert_eq!(reqs.len(), 3);
            assert!(reqs.iter().all(|req| req["path"] == "/prefix/api/v3/models"
                && req["authorization"] == format!("Bearer fixture-{name}")));
        }
        instances.push((f, driver));
    }
    let (mut first, driver) = instances.remove(0);
    first.context.snapshot.binding.parameters = json!({"stream":true});
    *first.backend.chat.lock().await = (
        200,
        stream(&[
            json!({"type":"response.completed","sequence_number":0,"response":response(calls())}),
        ]),
    );
    let sink = Sink::default();
    let turn = driver
        .inferMeasured(&first.context.inference(), &[], &[tool()], 64, &sink)
        .await
        .unwrap();
    let (second, other) = instances.remove(0);
    assert!(
        other
            .preflight(
                &second.context.inference(),
                std::slice::from_ref(&turn.message),
                &[tool()],
                64
            )
            .is_err()
    );
    first.context.snapshot.binding.parameters = json!({"stream":false});
    let results:Message=serde_json::from_value(json!({"id":"tools","role":"tool","blocks":(["call1","call2"].map(|id|json!({"kind":"toolResult","toolResult":{"callId":id,"name":"Read","artifacts":[],"isError":false,"content":"read"}})))})).unwrap();
    *first.backend.chat.lock().await = (200, response(json!([message()])).to_string());
    driver
        .inferMeasured(
            &first.context.inference(),
            &[turn.message, results],
            &[tool()],
            64,
            &sink,
        )
        .await
        .unwrap();
    let requests = first.backend.requests.lock().await;
    for request in &requests[3..] {
        assert_eq!(request["path"], "/prefix/api/v3/responses");
        assert_eq!(request["body"]["store"], false);
        assert_eq!(
            request["body"]["include"],
            json!(["reasoning.encrypted_content"])
        );
        assert_eq!(request["authorization"], "Bearer fixture-first");
    }
    assert_eq!(
        requests[4]["body"]["input"][0]["encrypted_content"],
        "opaque-signature"
    );
    assert_eq!(requests[4]["body"]["input"][3]["call_id"], "call1");
    assert_eq!(
        requests[4]["body"]["input"][4]["type"],
        "function_call_output"
    );
    assert_eq!(
        sink.0
            .lock()
            .await
            .iter()
            .filter(|(kind, _)| kind == "usage")
            .count(),
        2
    );
}
