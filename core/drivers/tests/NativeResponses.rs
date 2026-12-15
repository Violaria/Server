mod NativeSupport;
use ArmillaryDrivers::{ModelDriver, Native::ResponsesDriver};
use ArmillaryProtocol::Message;
use ArmillaryServerPorts::TextMessage;
use NativeSupport::*;
use serde_json::{Value, json};
use std::time::Duration;

fn Response(Output: Value) -> Value {
    json!({"object":"response","id":"resp_fixture","model":"opaque-snapshot","status":"completed","output":Output,"usage":{"input_tokens":30,"output_tokens":7,"input_tokens_details":{"cached_tokens":20},"output_tokens_details":{"reasoning_tokens":3}},"future":{"zero":0,"null":null}})
}
fn Message() -> Value {
    json!({"type":"message","id":"msg1","status":"completed","role":"assistant","phase":"final_answer","content":[{"type":"output_text","text":"星月","annotations":[{"type":"url_citation","url":"https://example.org","title":"source"}],"logprobs":[]}],"future":false})
}
fn Calls() -> Value {
    json!([
     {"type":"reasoning","id":"reason1","summary":[{"type":"summary_text","text":"checking"}],"encrypted_content":"opaque-signature","future":{"a":null}},
     {"type":"function_call","id":"fc1","status":"completed","call_id":"call1","name":"Read","arguments":"{\"path\":\"evidence.txt\"}"},
     {"type":"function_call","id":"fc2","status":"completed","call_id":"call2","name":"Read","arguments":"{\"path\":\"other.txt\"}"}
    ])
}
async fn Fixture() -> (Fixture, ResponsesDriver) {
    let mut Fixture = Fixture::New().await;
    Fixture.Context.Snapshot.Instance.Driver = "OpenAI".into();
    Fixture.Context.Snapshot.Instance.Parameters["ContextMeter"] = json!("Utf8Estimate");
    Fixture.Context.Snapshot.Binding.ContextTokens = 32768;
    *Fixture.Backend.Chat.lock().await = (200, Response(json!([Message()])).to_string());
    let Driver = ResponsesDriver {
        Transport: Fixture.Driver.Transport.clone(),
        Responses: Fixture.Driver.Responses.clone(),
    };
    (Fixture, Driver)
}
fn Stream(Events: &[Value]) -> String {
    Events
        .iter()
        .map(|Event| {
            format!(
                "event: {}\ndata: {}\n\n",
                Event["type"].as_str().unwrap(),
                Event
            )
        })
        .collect()
}

fn PendingOperation(Fixture: &Fixture) -> ArmillaryProtocol::ModelOperationResult {
    ArmillaryProtocol::ModelOperationResult {
        Kind: "Operation".into(),
        Origin: ArmillaryServerPorts::Native::Origin(
            &Fixture.Context.Inference(),
            "openai.responses",
        )
        .unwrap(),
        RemoteId: "resp_fixture".into(),
        State: "Queued".into(),
        Cursor: None,
    }
}

#[tokio::test]
async fn FailedOperationWithoutUsageKeepsCostUnknownAndRejectsRegressedProgress() {
    use ArmillaryServerPorts::Gateway::Operations::RemoteOperationResult;
    let (Fixture, Driver) = Fixture().await;
    let mut Operation = PendingOperation(&Fixture);
    Operation.State = "Running".into();
    *Fixture.Backend.Chat.lock().await = (
        200,
        json!({"object":"response","id":"resp_fixture","status":"queued"}).to_string(),
    );
    assert!(
        Driver
            .RetrieveOperation(
                &Fixture.Context.Inference(),
                &Operation,
                &[Tool()],
                64,
                &Sink::default()
            )
            .await
            .is_err()
    );
    let Raw = json!({"object":"response","id":"resp_fixture","status":"failed","error":{"code":"provider_fault","future":null},"usage":null}).to_string();
    *Fixture.Backend.Chat.lock().await = (200, Raw.clone());
    let Recorder = Sink::default();
    let RemoteOperationResult::Terminated {
        State, Response, ..
    } = Driver
        .RetrieveOperation(
            &Fixture.Context.Inference(),
            &Operation,
            &[Tool()],
            64,
            &Recorder,
        )
        .await
        .unwrap()
    else {
        panic!("expected terminal error")
    };
    assert_eq!(State, "Failed");
    assert_eq!(Response, Raw);
    let Events = Recorder.0.lock().await;
    assert_eq!(Events.len(), 1);
    let Output = Events[0].1["Quantities"]
        .as_array()
        .unwrap()
        .iter()
        .find(|Quantity| Quantity["Metric"] == "Output")
        .unwrap();
    assert!(Output.get("Quantity").is_none_or(Value::is_null));
    assert!(Fixture.Artifacts.0.lock().await.is_empty());
}

#[tokio::test]
async fn OperationLookupKeepsOriginalIdentityNativeOptionsAndExactTerminalResult() {
    use ArmillaryServerPorts::Gateway::Operations::RemoteOperationResult;
    let (mut Fixture, Driver) = Fixture().await;
    Fixture.Context.Snapshot.Binding.Recipe.as_mut().unwrap().RequestOptions = Some(
        serde_json::from_value(json!({"Headers":{"x-fixture":{"Value":"lookup-options"}},"Query":[{"Name":"api-version","Value":{"Value":"fixture-version"}}]})).unwrap());
    let Operation = PendingOperation(&Fixture);
    let mut Progress = Response(json!([]));
    Progress["status"] = json!("in_progress");
    Progress["usage"] = Value::Null;
    let Raw = Progress.to_string();
    *Fixture.Backend.Chat.lock().await = (200, Raw.clone());
    let Recorder = Sink::default();
    let RemoteOperationResult::Pending {
        Operation: Next,
        Response: Saved,
    } = Driver
        .RetrieveOperation(
            &Fixture.Context.Inference(),
            &Operation,
            &[Tool()],
            64,
            &Recorder,
        )
        .await
        .unwrap()
    else {
        panic!("expected pending")
    };
    assert_eq!(Next.RemoteId, Operation.RemoteId);
    assert_eq!(Next.State, "Running");
    assert_eq!(Saved, Raw);
    assert!(Recorder.0.lock().await.is_empty());
    assert!(Fixture.Artifacts.0.lock().await.is_empty());
    *Fixture.Backend.Chat.lock().await = (200, Response(Calls()).to_string());
    let RemoteOperationResult::Completed(Output) = Driver
        .RetrieveOperation(
            &Fixture.Context.Inference(),
            &Next,
            &[Tool()],
            64,
            &Recorder,
        )
        .await
        .unwrap()
    else {
        panic!("expected completion")
    };
    assert_eq!(Output.Output.OutputTokens, 7);
    assert_eq!(Output.Receipt.RemoteId, Operation.RemoteId);
    assert_eq!(Output.Receipt.State, "Completed");
    assert_eq!(
        serde_json::from_str::<Value>(&Output.Receipt.Response).unwrap(),
        Response(Calls())
    );
    let Payload = Driver
        .Responses
        .Replay(
            &Fixture.Context.Inference(),
            &Output.Output.Message,
            "openai.responses",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Payload.Continuation["output"], Calls());
    let Requests = Fixture.Backend.Requests.lock().await;
    assert_eq!(Requests.len(), 2);
    for Request in Requests.iter() {
        assert_eq!(Request["method"], "GET");
        assert_eq!(Request["path"], "/prefix/v1/responses/resp_fixture");
        assert_eq!(Request["query"], "api-version=fixture-version");
        assert_eq!(Request["header"], "lookup-options");
        assert_eq!(Request["body"], Value::Null);
    }
}

#[tokio::test]
async fn NativeCancelUsesOriginalJobAndKeepsTerminalCostWithoutAssistantArtifacts() {
    use ArmillaryServerPorts::Gateway::Operations::RemoteOperationResult;
    let (Fixture, Driver) = Fixture().await;
    let Operation = PendingOperation(&Fixture);
    let mut Cancelled = Response(json!([]));
    Cancelled["status"] = json!("cancelled");
    let Raw = Cancelled.to_string();
    *Fixture.Backend.Chat.lock().await = (200, Raw.clone());
    let Recorder = Sink::default();
    for _ in 0..2 {
        let RemoteOperationResult::Terminated {
            Origin,
            RemoteId,
            State,
            Response,
            Usage,
        } = Driver
            .CancelOperation(
                &Fixture.Context.Inference(),
                &Operation,
                &[Tool()],
                64,
                &Recorder,
            )
            .await
            .unwrap()
        else {
            panic!("expected terminal cancellation")
        };
        assert_eq!(Origin, Operation.Origin);
        assert_eq!(RemoteId, Operation.RemoteId);
        assert_eq!(State, "Cancelled");
        assert_eq!(Response, Raw);
        assert!(Usage.Quantities.iter().any(
            |Quantity| Quantity.Metric == "Output" && Quantity.Quantity.as_deref() == Some("7")
        ));
    }
    assert!(Fixture.Artifacts.0.lock().await.is_empty());
    let Events = Recorder.0.lock().await;
    assert_eq!(Events.len(), 2);
    assert!(Events.iter().all(|(Kind, _)| Kind == "usage"));
    assert!(
        Events[0].1["Quantities"]
            .as_array()
            .unwrap()
            .iter()
            .any(|Quantity| Quantity["Metric"] == "Output" && Quantity["Quantity"] == "7")
    );
    for Request in Fixture.Backend.Requests.lock().await.iter() {
        assert_eq!(Request["method"], "POST");
        assert_eq!(Request["path"], "/prefix/v1/responses/resp_fixture/cancel");
        assert_eq!(Request["body"], json!({}));
    }
}

#[tokio::test]
async fn OperationPortsRejectForeignOriginChangedResponseAndCancelledLocalTransport() {
    let (Fixture, Driver) = Fixture().await;
    let Operation = PendingOperation(&Fixture);
    let mut Foreign = Operation.clone();
    Foreign.Origin.Instance.Id = "foreign".into();
    assert!(
        Driver
            .RetrieveOperation(
                &Fixture.Context.Inference(),
                &Foreign,
                &[Tool()],
                64,
                &Sink::default()
            )
            .await
            .is_err()
    );
    assert!(Fixture.Backend.Requests.lock().await.is_empty());
    let mut Changed = Response(json!([]));
    Changed["id"] = json!("another-job");
    *Fixture.Backend.Chat.lock().await = (200, Changed.to_string());
    assert!(
        Driver
            .RetrieveOperation(
                &Fixture.Context.Inference(),
                &Operation,
                &[Tool()],
                64,
                &Sink::default()
            )
            .await
            .is_err()
    );
    assert!(Fixture.Artifacts.0.lock().await.is_empty());
    Fixture.Context.Control.Cancel.cancel();
    assert_eq!(
        Driver
            .CancelOperation(
                &Fixture.Context.Inference(),
                &Operation,
                &[Tool()],
                64,
                &Sink::default()
            )
            .await
            .unwrap_err()
            .Code,
        "Run.Cancelled"
    );
    assert_eq!(Fixture.Backend.Requests.lock().await.len(), 1);
}

#[tokio::test]
async fn NativeRequestsPreserveFullParametersOptionsAndExternalPrompts() {
    let (mut Fixture, Driver) = Fixture().await;
    Fixture.Context.Snapshot.Binding.Parameters = json!({"stream":false,"max_output_tokens":17,"reasoning":{"effort":"high","future":null},"text":{"format":{"type":"json_object"}},"store":false,"include":["reasoning.encrypted_content"],"future":{"zero":0,"empty":[],"disabled":false}});
    Fixture.Context.Snapshot.Prompts.insert("System".into(),serde_json::from_value(json!({"Reference":{"Id":"system","Revision":1},"Variables":{},"Sha256":"0".repeat(64),"Content":"External system prompt."})).unwrap());
    Fixture.Context.Snapshot.Binding.Recipe.as_mut().unwrap().RequestOptions=Some(serde_json::from_value(json!({"Headers":{"x-fixture":{"Value":"native-options"}},"Query":[{"Name":"tag","Value":{"Value":"one"}},{"Name":"tag","Value":{"Value":"two"}}]})).unwrap());
    let Input = [TextMessage("User", "question")];
    let Check = Driver
        .Preflight(&Fixture.Context.Inference(), &Input, &[Tool()], 64)
        .unwrap();
    assert_eq!(Check.OutputTokens, 17);
    let Measurement = Driver
        .Measure(&Fixture.Context.Inference(), &Input, &[Tool()], 64)
        .await
        .unwrap();
    assert_eq!(Measurement.ReservedOutputTokens, 17);
    assert!(Fixture.Backend.Requests.lock().await.is_empty());
    let Recorder = Sink::default();
    let Result = Driver
        .Infer(
            &Fixture.Context.Inference(),
            &Input,
            &[Tool()],
            64,
            &Recorder,
        )
        .await
        .unwrap();
    assert_eq!(Result.OutputTokens, 7);
    let Requests = Fixture.Backend.Requests.lock().await;
    assert_eq!(Requests.len(), 1);
    assert_eq!(Requests[0]["path"], "/prefix/v1/responses");
    assert_eq!(Requests[0]["query"], "tag=one&tag=two");
    assert_eq!(Requests[0]["header"], "native-options");
    let Body = &Requests[0]["body"];
    assert!(Body.get("messages").is_none());
    assert_eq!(Body["input"][0]["content"], "External system prompt.");
    assert_eq!(Body["input"][1]["content"], "question");
    assert_eq!(Body["tools"][0]["name"], "Read");
    assert_eq!(Body["tools"][0]["strict"], false);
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
    let Events = Recorder.0.lock().await;
    let Usage = Events.iter().find(|(Key, _)| Key == "usage").unwrap();
    assert_eq!(Usage.1["Quantities"][2]["IncludedIn"], "Input");
    assert_eq!(Usage.1["Quantities"][3]["Quantity"], "3");
    assert!(
        !Events
            .iter()
            .filter(|(Key, _)| Key == "Extension.Model.Request")
            .any(|(_, Value)| Value.to_string().contains("native-options"))
    );
}
#[tokio::test]
async fn ExactOutputItemsAndParallelResultsSurviveANewRun() {
    let (mut Fixture, Driver) = Fixture().await;
    let Raw = Response(Calls()).to_string();
    *Fixture.Backend.Chat.lock().await = (200, Raw.clone());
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
    let Payload = Driver
        .Responses
        .Replay(
            &Fixture.Context.Inference(),
            &Out.Message,
            "openai.responses",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Payload.Response.as_deref(), Some(Raw.as_str()));
    assert_eq!(Payload.Continuation["output"], Calls());
    assert_eq!(Fixture.Artifacts.0.lock().await.len(), 1);
    let Result:Message=serde_json::from_value(json!({"Id":"results","Role":"Tool","Blocks":[
 {"Kind":"ToolResult","ToolResult":{"CallId":"call1","Name":"Read","IsError":false,"Artifacts":[],"Content":{"text":"one"}}},
 {"Kind":"ToolResult","ToolResult":{"CallId":"call2","Name":"Read","IsError":true,"Artifacts":[],"Content":{"error":"missing"}}}]})).unwrap();
    Fixture.Context.RunId = "next-run".into();
    *Fixture.Backend.Chat.lock().await = (200, Response(json!([Message()])).to_string());
    Driver
        .InferMeasured(
            &Fixture.Context.Inference(),
            &[Out.Message.clone(), Result],
            &[Tool()],
            64,
            &Sink::default(),
        )
        .await
        .unwrap();
    let Requests = Fixture.Backend.Requests.lock().await;
    let Input = Requests[1]["body"]["input"].as_array().unwrap();
    assert_eq!(&Input[..3], Calls().as_array().unwrap());
    assert_eq!(Input[3]["type"], "function_call_output");
    assert_eq!(Input[4]["call_id"], "call2");
    assert_eq!(Input[4]["output"], "{\"error\":\"missing\"}");
    drop(Requests);
    let mut Tampered = Out.Message.clone();
    Tampered.Blocks[0].Text = Some("changed".into());
    assert!(
        Driver
            .Preflight(&Fixture.Context.Inference(), &[Tampered], &[Tool()], 64)
            .is_err()
    );
    Fixture.Context.Snapshot.Binding.ProviderModel = "different".into();
    assert!(
        Driver
            .Preflight(&Fixture.Context.Inference(), &[Out.Message], &[Tool()], 64)
            .is_err()
    );
    assert_eq!(Fixture.Backend.Requests.lock().await.len(), 2);
}
#[tokio::test]
async fn StreamingRetainsOrderExtensionsAndCompleteSignedItems() {
    let (mut Fixture, Driver) = Fixture().await;
    Fixture.Context.Snapshot.Binding.Parameters = json!({"stream":true});
    let Output = Calls();
    let Terminal = Response(Output);
    let Events = vec![
        json!({"type":"response.created","sequence_number":0,"response":{"id":"resp_fixture"}}),
        json!({"type":"response.reasoning_summary_text.delta","sequence_number":1,"output_index":0,"summary_index":0,"delta":"checking"}),
        json!({"type":"response.function_call_arguments.delta","sequence_number":2,"output_index":1,"delta":"{\"path\":"}),
        json!({"type":"response.function_call_arguments.delta","sequence_number":3,"output_index":1,"delta":"\"evidence.txt\"}"}),
        json!({"type":"response.future_metadata","sequence_number":4,"unknown":false}),
        json!({"type":"response.completed","sequence_number":5,"response":Terminal}),
    ];
    *Fixture.Backend.Chat.lock().await = (200, Stream(&Events));
    let Recorder = Sink::default();
    let Out = Driver
        .InferMeasured(&Fixture.Context.Inference(), &[], &[Tool()], 64, &Recorder)
        .await
        .unwrap();
    assert_eq!(
        Out.Message
            .Blocks
            .iter()
            .filter(|Block| Block.Kind == "ToolCall")
            .count(),
        2
    );
    let Payload = Driver
        .Responses
        .Replay(
            &Fixture.Context.Inference(),
            &Out.Message,
            "openai.responses",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        Payload
            .Events
            .iter()
            .map(|Event| serde_json::from_str::<Value>(&Event.Data).unwrap())
            .collect::<Vec<_>>(),
        Events
    );
    assert_eq!(Payload.Continuation["output"], Calls());
    assert!(
        Recorder
            .0
            .lock()
            .await
            .iter()
            .any(|(Key, Value)| Key == "Model.Reasoning" && Value["Text"] == "checking")
    );
}
#[tokio::test]
async fn InterruptedInconsistentAndFailedStreamsCannotProduceExecutableTools() {
    let (mut Fixture, Driver) = Fixture().await;
    Fixture.Context.Snapshot.Binding.Parameters = json!({"stream":true});
    let Done =
        json!({"type":"response.completed","sequence_number":3,"response":Response(Calls())});
    for Events in [
        vec![json!({"type":"response.function_call_arguments.delta","output_index":1,"delta":"{"})],
        vec![
            json!({"type":"response.function_call_arguments.delta","output_index":1,"delta":"{}"}),
            Done.clone(),
        ],
        vec![
            json!({"type":"response.created","response":{"id":"other"}}),
            Done.clone(),
        ],
        vec![
            json!({"type":"response.future","sequence_number":4}),
            Done.clone(),
        ],
        vec![json!({"type":"error","message":"private provider error"})],
        vec![Done.clone(), Done],
    ] {
        *Fixture.Backend.Chat.lock().await = (200, Stream(&Events));
        let Error = Driver
            .InferMeasured(
                &Fixture.Context.Inference(),
                &[],
                &[Tool()],
                64,
                &Sink::default(),
            )
            .await
            .unwrap_err();
        assert!(!Error.to_string().contains("private provider"));
    }
    assert!(Fixture.Artifacts.0.lock().await.is_empty());
}
#[tokio::test]
async fn UnsupportedModesAndAuthorityConflictsFailWithoutNetworkIo() {
    let (mut Fixture, Driver) = Fixture().await;
    for Parameters in [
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
        Fixture.Context.Snapshot.Binding.Parameters = Parameters;
        assert!(
            Driver
                .Preflight(&Fixture.Context.Inference(), &[], &[Tool()], 64)
                .is_err()
        );
    }
    Fixture.Context.Snapshot.Binding.Parameters = json!({});
    Fixture
        .Context
        .Snapshot
        .Binding
        .Recipe
        .as_mut()
        .unwrap()
        .CandidateSelection = Some(serde_json::from_value(json!({"Kind":"Manual"})).unwrap());
    assert!(
        Driver
            .Preflight(&Fixture.Context.Inference(), &[], &[], 64)
            .is_err()
    );
    assert!(Fixture.Backend.Requests.lock().await.is_empty());
}
#[tokio::test]
async fn MalformedPartialAndHostedToolOutputsNeverExecute() {
    let (Fixture, Driver) = Fixture().await;
    let mut Partial = Response(Calls());
    Partial["status"] = json!("incomplete");
    Partial["incomplete_details"] = json!({"reason":"max_output_tokens"});
    let mut Badargs = Response(Calls());
    Badargs["output"][1]["arguments"] = json!("{");
    let mut Duplicate = Response(Calls());
    Duplicate["output"][2]["call_id"] = json!("call1");
    for Value in [
        Partial,
        Badargs,
        Duplicate,
        Response(json!([{"type":"web_search_call","id":"search1","status":"completed"}])),
        json!({"object":"response","id":"resp_fixture","status":"failed","error":{"message":"private"},"output":[]}),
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
}
#[tokio::test]
async fn RefusalAndBoundedTextTruncationArePreserved() {
    let (Fixture, Driver) = Fixture().await;
    for Content in [
        json!([{"type":"refusal","refusal":"Cannot comply."}]),
        json!([{"type":"output_text","text":"Partial answer"}]),
    ] {
        let mut Message = Message();
        Message["content"] = Content;
        let mut Value = Response(json!([Message]));
        if Value["output"][0]["content"][0]["type"] == "output_text" {
            Value["status"] = json!("incomplete");
            Value["incomplete_details"] = json!({"reason":"max_output_tokens"});
        }
        *Fixture.Backend.Chat.lock().await = (200, Value.to_string());
        let Out = Driver
            .InferMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
            .await
            .unwrap();
        assert_eq!(Out.Message.Blocks.len(), 1);
        assert_eq!(Out.Message.Blocks[0].Kind, "Text");
    }
}
#[tokio::test]
async fn CatalogAssembliesKeepExplicitNativeOverrides() {
    let (mut Fixture, Driver) = Fixture().await;
    let Recipe = Fixture.Context.Snapshot.Binding.Recipe.as_mut().unwrap();
    Recipe.CatalogRevision = Some("tabulariumBf1caa2@1".into());
    Recipe.Aliases=Some(serde_json::from_value(json!({"compact_threshold":2000,"include":["message.output_text.logprobs"],"reasoning_effort":"high"})).unwrap());
    Fixture.Context.Snapshot.Binding.Parameters =
        json!({"stream":false,"include":[],"reasoning":{"effort":"low","future":false}});
    Driver
        .InferMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
        .await
        .unwrap();
    let Requests = Fixture.Backend.Requests.lock().await;
    let Body = &Requests[0]["body"];
    assert_eq!(
        Body["context_management"],
        json!([{"type":"compaction","compact_threshold":2000}])
    );
    assert_eq!(Body["include"], json!([]));
    assert_eq!(Body["reasoning"]["effort"], "low");
}
#[tokio::test]
async fn CancellationTimeoutsAndHttpErrorsDoNotRetry() {
    let (mut SecondFixture, Driver) = Fixture().await;
    // Only a stream is held to the idle limit while it waits for headers.
    SecondFixture.Context.Snapshot.Binding.Parameters = json!({"stream":true});
    *SecondFixture.Backend.Delay.lock().await = Duration::from_secs(2);
    assert_eq!(
        Driver
            .InferMeasured(
                &SecondFixture.Context.Inference(),
                &[],
                &[],
                64,
                &Sink::default()
            )
            .await
            .unwrap_err()
            .Code,
        "Model.IdleTimeout"
    );
    assert_eq!(SecondFixture.Backend.Requests.lock().await.len(), 1);
    SecondFixture.Context.Control.Cancel.cancel();
    assert_eq!(
        Driver
            .InferMeasured(
                &SecondFixture.Context.Inference(),
                &[],
                &[],
                64,
                &Sink::default()
            )
            .await
            .unwrap_err()
            .Code,
        "Run.Cancelled"
    );
    assert_eq!(SecondFixture.Backend.Requests.lock().await.len(), 1);
    let (SecondFixture, Driver) = Fixture().await;
    *SecondFixture.Backend.Chat.lock().await = (429, "private diagnostic".into());
    let Error = Driver
        .InferMeasured(
            &SecondFixture.Context.Inference(),
            &[],
            &[],
            64,
            &Sink::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(Error.Code, "Model.Http");
    assert!(!Error.to_string().contains("private diagnostic"));
    assert_eq!(
        Error.Inference.unwrap().Kind,
        ArmillaryServerPorts::Gateway::Health::FailureKind::RejectedBeforeExecution
    );
    assert_eq!(SecondFixture.Backend.Requests.lock().await.len(), 1);
    // A non-streaming response is complete before its headers: it outlasts the
    // one-second idle limit and is accepted once.
    let (Fixture, Driver) = Fixture().await;
    *Fixture.Backend.Delay.lock().await = Duration::from_millis(1500);
    Driver
        .InferMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
        .await
        .unwrap();
    assert_eq!(Fixture.Backend.Requests.lock().await.len(), 1);
}

fn Hosted(Fixture: &mut Fixture, Profile: &str, Tools: Value) {
    Fixture
        .Context
        .Snapshot
        .Binding
        .Recipe
        .as_mut()
        .unwrap()
        .Profile = Profile.into();
    Fixture.Context.Snapshot.Recipe.Permissions.NativeTools = Some(
        Tools
            .as_array()
            .unwrap()
            .iter()
            .map(|Tool| {
                serde_json::from_value(json!({"Driver":"OpenAI","Tool":Tool["type"]})).unwrap()
            })
            .collect(),
    );
    Fixture.Context.Snapshot.Binding.Parameters = json!({"stream":false,"tools":Tools});
}

#[tokio::test]
async fn MediaStreamAcceptsBoundedLargeItemsWithoutBroadcastingBytes() {
    use base64::Engine;
    let (mut Fixture, Driver) = Fixture().await;
    Hosted(&mut Fixture, "Media", json!([{"type":"image_generation"}]));
    Fixture.Context.Snapshot.Binding.Parameters["stream"] = json!(true);
    let mut Bytes = vec![0_u8; 900_000];
    Bytes[..8].copy_from_slice(b"\x89PNG\r\n\x1a\n");
    let Encoded = base64::engine::general_purpose::STANDARD.encode(&Bytes);
    let Item =
        json!({"type":"image_generation_call","id":"img1","status":"completed","result":Encoded});
    *Fixture.Backend.Chat.lock().await = (
        200,
        Stream(&[
            json!({"type":"response.created","sequence_number":0,"response":{"id":"resp_fixture"}}),
            json!({"type":"response.image_generation_call.in_progress","sequence_number":1,"item_id":"img1","output_index":0}),
            json!({"type":"response.completed","sequence_number":2,"response":Response(json!([Item]))}),
        ]),
    );
    let Recorder = Sink::default();
    let Output = Driver
        .InferMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Recorder)
        .await
        .unwrap();
    assert_eq!(Output.Message.Blocks.len(), 1);
    let Artifact = Output.Message.Blocks[0].Artifact.as_ref().unwrap();
    assert_eq!(Fixture.Artifacts.0.lock().await[&Artifact.Id], Bytes);
    assert!(
        !json!(*Recorder.0.lock().await)
            .to_string()
            .contains(&Encoded)
    );
}

#[tokio::test]
async fn UndeclaredDuplicateAndCorruptNativeResultsNeverPublishMedia() {
    let (mut Fixture, Driver) = Fixture().await;
    Hosted(&mut Fixture, "Media", json!([{"type":"image_generation"}]));
    for Output in [
        json!([{"type":"web_search_call","id":"ws1","status":"completed"}]),
        json!([{"type":"image_generation_call","id":"img1","status":"completed","result":"https://untrusted.invalid/image"}]),
        json!([{"type":"image_generation_call","id":"img1","status":"completed","result":"bm90IGEgcG5n"}]),
        json!([{"type":"image_generation_call","id":"img1","status":"generating"}]),
        json!([{"type":"image_generation_call","id":"img1","status":"failed"},{"type":"image_generation_call","id":"img1","status":"failed"}]),
    ] {
        *Fixture.Backend.Chat.lock().await = (200, Response(Output).to_string());
        assert!(
            Driver
                .InferMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
                .await
                .is_err()
        );
    }
    assert!(Fixture.Artifacts.0.lock().await.is_empty());
}

#[tokio::test]
async fn HostedSearchPreservesParametersEvidenceAndExactContinuation() {
    let (mut Fixture, Driver) = Fixture().await;
    let Tools = json!([{"type":"web_search","filters":{"allowed_domains":["example.org"]},"future":{"false":false,"zero":0}},
        {"type":"file_search","vector_store_ids":["vs_private"],"ranking_options":{"score_threshold":0.5}}]);
    Hosted(&mut Fixture, "NativeTools", Tools.clone());
    let mut Output = Calls().as_array().unwrap().clone();
    Output.extend([json!({"type":"web_search_call","id":"ws1","status":"completed","action":{"type":"search","query":"opaque"}}),
        json!({"type":"file_search_call","id":"fs1","status":"completed","queries":["q"],"results":[{"text":"private document","score":0.9}]}), Message()]);
    let Raw = Response(json!(Output));
    *Fixture.Backend.Chat.lock().await = (200, Raw.to_string());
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
    assert_eq!(
        Out.Message
            .Blocks
            .iter()
            .filter(|Block| Block.Kind == "ToolCall")
            .count(),
        2
    );
    let Payload = Fixture
        .Driver
        .Responses
        .Replay(
            &Fixture.Context.Inference(),
            &Out.Message,
            "openai.responses",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(Payload.Response.as_ref().unwrap()).unwrap(),
        Raw
    );
    Driver
        .InferMeasured(
            &Fixture.Context.Inference(),
            &[Out.Message],
            &[Tool()],
            64,
            &Sink::default(),
        )
        .await
        .unwrap();
    let Requests = Fixture.Backend.Requests.lock().await;
    assert_eq!(
        &Requests[0]["body"]["tools"].as_array().unwrap()[1..],
        Tools.as_array().unwrap()
    );
    assert_eq!(Requests[1]["body"]["input"], json!(Output));
}

#[tokio::test]
async fn NativeToolsFailBeforeDispatchWithoutExactAuthorityOrSupportedProfile() {
    let (mut Fixture, Driver) = Fixture().await;
    Hosted(&mut Fixture, "NativeTools", json!([{"type":"web_search"}]));
    Fixture.Context.Snapshot.Recipe.Permissions.NativeTools = None;
    assert_eq!(
        Driver
            .InferMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
            .await
            .unwrap_err()
            .Code,
        "Model.ToolAuthority"
    );
    Fixture.Context.Snapshot.Recipe.Permissions.NativeTools = Some(vec![
        serde_json::from_value(json!({"Driver":"other","Tool":"web_search"})).unwrap(),
    ]);
    assert!(
        Driver
            .Preflight(&Fixture.Context.Inference(), &[], &[], 64)
            .is_err()
    );
    for (Profile, Kind) in [
        ("Agent", "web_search"),
        ("NativeTools", "image_generation"),
        ("Media", "computer_use_preview"),
        ("Media", "mcp"),
    ] {
        Hosted(&mut Fixture, Profile, json!([{"type":Kind}]));
        assert!(
            Driver
                .InferMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
                .await
                .is_err()
        );
    }
    assert!(Fixture.Backend.Requests.lock().await.is_empty());
}

#[tokio::test]
async fn AuxiliaryCallsDisableHostedToolsAndRunOverridesCannotExpandThem() {
    let (mut Fixture, Driver) = Fixture().await;
    Hosted(&mut Fixture, "NativeTools", json!([{"type":"web_search"}]));
    Fixture.Context.Snapshot.Binding.Parameters["tool_choice"] = json!({"type":"web_search"});
    Fixture.Context.ModelTools = ArmillaryServerPorts::NativeTools::ModelToolMode::Disabled;
    Fixture.Context.Snapshot.Recipe.Permissions.NativeTools = None;
    Driver
        .InferMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
        .await
        .unwrap();
    let Requests = Fixture.Backend.Requests.lock().await;
    assert_eq!(Requests[0]["body"]["tools"], json!([]));
    assert_eq!(Requests[0]["body"]["tool_choice"], "none");
    drop(Requests);
    Fixture
        .Context
        .Snapshot
        .Binding
        .Recipe
        .as_mut()
        .unwrap()
        .Controls = Some(
        serde_json::from_value(json!({"clearTools":{"Kind":"Boolean","Default":false,
            "WhenTrue":{"tools":[]},"WhenFalse":{}}}))
        .unwrap(),
    );
    Fixture.Context.ModelControls =
        Some(serde_json::from_value(json!({"clearTools":true})).unwrap());
    assert_eq!(
        Driver
            .InferMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
            .await
            .unwrap_err()
            .Code,
        "Model.ToolAuthority"
    );
    assert_eq!(Fixture.Backend.Requests.lock().await.len(), 1);
}

#[tokio::test]
async fn GeneratedImagesAreOwnedArtifactsWithVerbatimNativeReplay() {
    use base64::Engine;
    let (mut Fixture, Driver) = Fixture().await;
    Hosted(
        &mut Fixture,
        "Media",
        json!([{"type":"image_generation","output_format":"png","quality":"high"}]),
    );
    // Valid 1x1 PNG; the adapter checks the bounded media envelope, not image rendering.
    let Data = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";
    let Item = json!({"type":"image_generation_call","id":"img1","status":"completed","result":Data,"output_format":"png","revised_prompt":"private"});
    *Fixture.Backend.Chat.lock().await =
        (200, Response(json!([Item.clone(), Message()])).to_string());
    let Out = Driver
        .InferMeasured(&Fixture.Context.Inference(), &[], &[], 64, &Sink::default())
        .await
        .unwrap();
    assert_eq!(Out.Message.Blocks[0].Kind, "Artifact");
    let Artifact = Out
        .Message
        .Blocks
        .iter()
        .find_map(|Block| Block.Artifact.as_ref())
        .unwrap()
        .clone();
    assert_eq!(Artifact.Owner.Id, Fixture.Context.SessionId);
    assert_eq!(Artifact.MediaType, "image/png");
    assert_eq!(
        Fixture.Artifacts.0.lock().await[&Artifact.Id],
        base64::engine::general_purpose::STANDARD
            .decode(Data)
            .unwrap()
    );
    let Raw = Fixture
        .Driver
        .Responses
        .Replay(
            &Fixture.Context.Inference(),
            &Out.Message,
            "openai.responses",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Raw.Continuation["output"][0], Item);
    Driver
        .InferMeasured(
            &Fixture.Context.Inference(),
            std::slice::from_ref(&Out.Message),
            &[],
            64,
            &Sink::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        Fixture.Backend.Requests.lock().await[1]["body"]["input"][0],
        Item
    );
    let Projected = ArmillaryServerPorts::Native::Project(&[Out.Message], "Summary").unwrap();
    Fixture.Context.ModelTools = ArmillaryServerPorts::NativeTools::ModelToolMode::Disabled;
    *Fixture.Backend.Chat.lock().await = (200, Response(json!([Message()])).to_string());
    Driver
        .InferMeasured(
            &Fixture.Context.Inference(),
            &Projected,
            &[],
            64,
            &Sink::default(),
        )
        .await
        .unwrap();
    let Requests = Fixture.Backend.Requests.lock().await;
    assert!(!Requests[2]["body"]["input"].to_string().contains(Data));
    assert!(
        Requests[2]["body"]["input"]
            .to_string()
            .contains(&Artifact.Id)
    );
}

#[tokio::test]
async fn CancellationRacingCompletionDoesNotPublishToolsOrMedia() {
    use ArmillaryServerPorts::Gateway::Operations::RemoteOperationResult;
    let (Fixture, Driver) = Fixture().await;
    let Operation = PendingOperation(&Fixture);
    let Raw = Response(json!([
        {"type":"function_call","id":"fc_late","call_id":"call_late","name":"Read","arguments":"{\"path\":\"file\"}"},
        {"type":"image_generation_call","id":"img_late","status":"completed","result":"opaque"}
    ])).to_string();
    *Fixture.Backend.Chat.lock().await = (200, Raw.clone());
    let Recorder = Sink::default();
    let RemoteOperationResult::Terminated {
        State,
        Response,
        Usage,
        ..
    } = Driver
        .CancelOperation(
            &Fixture.Context.Inference(),
            &Operation,
            &[Tool()],
            64,
            &Recorder,
        )
        .await
        .unwrap()
    else {
        panic!("cleanup must remain non-executable")
    };
    assert_eq!(State, "Completed");
    assert_eq!(Response, Raw);
    assert!(
        Usage.Quantities.iter().any(
            |Quantity| Quantity.Metric == "Output" && Quantity.Quantity.as_deref() == Some("7")
        )
    );
    assert!(Fixture.Artifacts.0.lock().await.is_empty());
    assert!(
        Recorder
            .0
            .lock()
            .await
            .iter()
            .all(|(Kind, _)| Kind == "usage")
    );
}

#[path = "NativeSupport/ResponsesResume.rs"]
mod Resume;

#[tokio::test]
async fn BackgroundProfilePreservesStreamStorageAndExtensionsButOwnsCursor() {
    let (mut Fixture, Driver) = Fixture().await;
    Fixture
        .Context
        .Snapshot
        .Binding
        .Recipe
        .as_mut()
        .unwrap()
        .Profile = "Background".into();
    for Stream in [false, true] {
        Fixture.Context.Snapshot.Binding.Parameters =
            json!({"stream":Stream,"store":false,"future":{"x":[null,false,0]}});
        let Request = Driver
            .Preflight(&Fixture.Context.Inference(), &[], &[Tool()], 64)
            .unwrap();
        assert_eq!(Request.OutputTokens, 64);
    }
    Fixture.Context.Snapshot.Binding.Parameters = json!({"background":false});
    assert!(
        Driver
            .Preflight(&Fixture.Context.Inference(), &[], &[Tool()], 64)
            .is_err()
    );
    Fixture.Context.Snapshot.Binding.Parameters = json!({});
    Fixture
        .Context
        .Snapshot
        .Binding
        .Recipe
        .as_mut()
        .unwrap()
        .RequestOptions = Some(
        serde_json::from_value(
            json!({"Query":[{"Name":"starting_after","Value":{"Value":"forged"}}]}),
        )
        .unwrap(),
    );
    assert!(
        Driver
            .Preflight(&Fixture.Context.Inference(), &[], &[Tool()], 64)
            .is_err()
    );
    assert!(Fixture.Backend.Requests.lock().await.is_empty());
}

#[tokio::test]
async fn SeedRegionalKeysDiscoveryAndStatelessToolReplay() {
    use ArmillaryDrivers::{HttpTransport, Native::SeedDriver};
    use std::{collections::BTreeMap, sync::Arc};
    let SecretDir = tempfile::tempdir().unwrap();
    let mut Secrets = BTreeMap::new();
    for Name in ["first", "second"] {
        let Path = SecretDir.path().join(Name);
        std::fs::write(&Path, format!("fixture-{Name}")).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&Path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        Secrets.insert(Name.to_owned(), Path);
    }
    let Transport = Arc::new(HttpTransport::New(Secrets).unwrap());
    let mut Instances = Vec::new();
    for Name in ["first", "second"] {
        let (mut F, _) = Fixture().await;
        let Instance = &mut F.Context.Snapshot.Instance;
        Instance.Id = Name.into();
        Instance.Driver = "Seed".into();
        Instance.SecretRef = Some(Name.into());
        Instance.Endpoint = Instance.Endpoint.replace("/prefix/v1", "/prefix/api/v3");
        F.Context.Snapshot.Binding.Instance.Id = Name.into();
        F.Context.Snapshot.Binding.ProviderModel = format!("dola-seed-2-1-turbo-{Name}");
        let Driver = SeedDriver {
            Transport: Transport.clone(),
            Responses: F.Driver.Responses.clone(),
        };
        *F.Backend.Chat.lock().await=(200,json!({"object":"list","data":[{"api_supported":{"responses":true},"domain":"LLM","id":F.Context.Snapshot.Binding.ProviderModel},{"api_supported":{"images/generations":true},"domain":"ImageGeneration","id":"dola-seedream-5-5-261028"},{"api_supported":{"contents/generations":true},"domain":"VideoGeneration","id":"dreamina-seedance-2-5-260628"}]}).to_string());
        let Roster = Driver.Probe(Instance).await.unwrap();
        assert_eq!(
            Roster["ModelDetails"]["dola-seedream-5-5-261028"]["Capabilities"],
            json!(["Image.Generate"])
        );
        assert_eq!(
            Roster["ModelDetails"]["dreamina-seedance-2-5-260628"]["Capabilities"],
            json!(["Video.Generate"])
        );
        *F.Backend.Chat.lock().await = (
            404,
            json!({"error":{"code":"ModelNotOpen","message":"account-specific details"}})
                .to_string(),
        );
        let Denied = Driver.Probe(Instance).await.unwrap_err();
        assert_eq!(Denied.Params["ProviderCode"], "ModelNotOpen");
        assert!(!Denied.Message.contains("account-specific"));
        *F.Backend.Chat.lock().await = (403, "{}".into());
        assert!(Driver.Probe(Instance).await.is_err());
        {
            let Reqs = F.Backend.Requests.lock().await;
            assert_eq!(Reqs.len(), 3);
            assert!(Reqs.iter().all(|Req| Req["path"] == "/prefix/api/v3/models"
                && Req["authorization"] == format!("Bearer fixture-{Name}")));
        }
        Instances.push((F, Driver));
    }
    let (mut First, Driver) = Instances.remove(0);
    First.Context.Snapshot.Binding.Parameters = json!({"stream":true});
    *First.Backend.Chat.lock().await = (
        200,
        Stream(&[
            json!({"type":"response.completed","sequence_number":0,"response":Response(Calls())}),
        ]),
    );
    let Recorder = Sink::default();
    let Turn = Driver
        .InferMeasured(&First.Context.Inference(), &[], &[Tool()], 64, &Recorder)
        .await
        .unwrap();
    let (Second, Other) = Instances.remove(0);
    assert!(
        Other
            .Preflight(
                &Second.Context.Inference(),
                std::slice::from_ref(&Turn.Message),
                &[Tool()],
                64
            )
            .is_err()
    );
    First.Context.Snapshot.Binding.Parameters = json!({"stream":false});
    let Results:Message=serde_json::from_value(json!({"Id":"tools","Role":"Tool","Blocks":(["call1","call2"].map(|Id|json!({"Kind":"ToolResult","ToolResult":{"CallId":Id,"Name":"Read","Artifacts":[],"IsError":false,"Content":"read"}})))})).unwrap();
    *First.Backend.Chat.lock().await = (200, Response(json!([Message()])).to_string());
    Driver
        .InferMeasured(
            &First.Context.Inference(),
            &[Turn.Message, Results],
            &[Tool()],
            64,
            &Recorder,
        )
        .await
        .unwrap();
    let Requests = First.Backend.Requests.lock().await;
    for Request in &Requests[3..] {
        assert_eq!(Request["path"], "/prefix/api/v3/responses");
        assert_eq!(Request["body"]["store"], false);
        assert_eq!(
            Request["body"]["include"],
            json!(["reasoning.encrypted_content"])
        );
        assert_eq!(Request["authorization"], "Bearer fixture-first");
    }
    assert_eq!(
        Requests[4]["body"]["input"][0]["encrypted_content"],
        "opaque-signature"
    );
    assert_eq!(Requests[4]["body"]["input"][3]["call_id"], "call1");
    assert_eq!(
        Requests[4]["body"]["input"][4]["type"],
        "function_call_output"
    );
    assert_eq!(
        Recorder
            .0
            .lock()
            .await
            .iter()
            .filter(|(Kind, _)| Kind == "usage")
            .count(),
        2
    );
}

#[tokio::test]
async fn GrokStatelessReplayAndFetchedItemsAreDistinctFromSearchCalls() {
    use ArmillaryDrivers::Native::GrokDriver;
    let (mut F, _) = Fixture().await;
    let G = GrokDriver {
        Transport: F.Driver.Transport.clone(),
        Responses: F.Driver.Responses.clone(),
    };
    F.Context.Snapshot.Instance.Driver = "Grok".into();
    F.Context.Snapshot.Binding.ProviderModel = "grok-4.7".into();
    F.Context.Snapshot.Binding.Parameters =
        json!({"stream":true,"temperature":1.6,"reasoning":{"effort":"xhigh"}});
    *F.Backend.Chat.lock().await = (
        200,
        Stream(&[json!({"type":"response.completed","response":Response(Calls())})]),
    );
    let Recorder = Sink::default();
    let First = G
        .InferMeasured(&F.Context.Inference(), &[], &[Tool()], 64, &Recorder)
        .await
        .unwrap();
    let Results:Message=serde_json::from_value(json!({"Id":"tools","Role":"Tool","Blocks":(["call1","call2"].map(|Id|json!({"Kind":"ToolResult","ToolResult":{"CallId":Id,"Name":"Read","Artifacts":[],"IsError":false,"Content":"read"}})))})).unwrap();
    Hosted(
        &mut F,
        "NativeTools",
        json!([{"type":"x_search"},{"type":"web_search"},{"type":"code_execution"}]),
    );
    for Grant in F
        .Context
        .Snapshot
        .Recipe
        .Permissions
        .NativeTools
        .as_mut()
        .unwrap()
    {
        Grant.Driver = "Grok".into();
    }
    let mut Raw =
        Response(json!([{"type":"x_search_call","id":"x1","status":"completed"},Message()]));
    Raw["usage"]["server_side_tool_usage_details"] = json!({"x_search_calls":1,"web_search_calls":2,"x_posts_fetched":44,"x_users_fetched":3,"code_interpreter_calls":1});
    Raw["usage"]["cost_in_usd_ticks"] = json!(123456);
    *F.Backend.Chat.lock().await = (200, Raw.to_string());
    G.InferMeasured(
        &F.Context.Inference(),
        &[First.Message, Results],
        &[Tool()],
        64,
        &Recorder,
    )
    .await
    .unwrap();
    let Requests = F.Backend.Requests.lock().await;
    assert_eq!(Requests[0]["body"]["temperature"], 1.0);
    assert_eq!(Requests[0]["body"]["store"], false);
    assert!(
        Requests[1]["body"]["input"]
            .as_array()
            .unwrap()
            .iter()
            .any(|V| V["encrypted_content"] == "opaque-signature")
    );
    let Events = Recorder.0.lock().await;
    let Usage = &Events.iter().rev().find(|(K, _)| K == "usage").unwrap().1;
    for (Metric, N) in [
        ("XPostsFetched", "44"),
        ("XUsersFetched", "3"),
        ("WebSearch", "2"),
        ("CodeExecution", "1"),
    ] {
        assert!(
            Usage["Quantities"]
                .as_array()
                .unwrap()
                .iter()
                .any(|Q| Q["Metric"] == Metric && Q["Quantity"] == N)
        );
    }
    assert!(Usage["Raw"].to_string().contains("123456"));
}
#[tokio::test]
async fn MetaContributorRequiresConsentAtDiscoveryAndDispatchAndCountsQueries() {
    use ArmillaryDrivers::Native::MetaDriver;
    let (mut F, _) = Fixture().await;
    let G = MetaDriver {
        Transport: F.Driver.Transport.clone(),
        Responses: F.Driver.Responses.clone(),
    };
    F.Context.Snapshot.Instance.Driver = "Meta".into();
    let Model = "muse-spark-1.3-contributor";
    F.Context.Snapshot.Binding.ProviderModel = Model.into();
    let List = json!({"data":[{"id":"muse-ember-1.0"},{"id":Model},{"id":"future"}]});
    *F.Backend.Chat.lock().await = (200, List.to_string());
    let R = G.Probe(&F.Context.Snapshot.Instance).await.unwrap();
    assert_eq!(R["Models"], json!(["muse-ember-1.0", "future"]));
    assert_eq!(
        R["ModelDetails"]["muse-ember-1.0"]["ContextTokens"],
        1048576
    );
    assert!(G.Preflight(&F.Context.Inference(), &[], &[], 64).is_err());
    F.Context.Snapshot.Instance.Parameters["Contributor"] = json!(true);
    assert_eq!(
        G.Probe(&F.Context.Snapshot.Instance).await.unwrap()["Models"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    Hosted(&mut F, "NativeTools", json!([{"type":"web_search"}]));
    F.Context
        .Snapshot
        .Recipe
        .Permissions
        .NativeTools
        .as_mut()
        .unwrap()[0]
        .Driver = "Meta".into();
    let Recorder = Sink::default();
    *F.Backend.Chat.lock().await=(200,Response(json!([{"type":"web_search_call","id":"w","status":"completed","action":{"type":"search","queries":["a","b"]}},Message()])).to_string());
    G.InferMeasured(&F.Context.Inference(), &[], &[], 64, &Recorder)
        .await
        .unwrap();
    let Requests = F.Backend.Requests.lock().await;
    assert_eq!(
        Requests[2]["body"]["include"],
        json!(["reasoning.encrypted_content"])
    );
    let Events = Recorder.0.lock().await;
    let Usage = &Events.iter().find(|(K, _)| K == "usage").unwrap().1;
    assert!(
        Usage["Quantities"]
            .as_array()
            .unwrap()
            .iter()
            .any(|Q| Q["Metric"] == "WebSearch" && Q["Quantity"] == "2")
    );
}

#[tokio::test]
async fn MetaMeasuresReconstructedInputAndGrokRejectsUnsupportedEffortBeforeSending() {
    use ArmillaryDrivers::Native::{GrokDriver, MetaDriver};
    let (mut F, _) = Fixture().await;
    F.Context.Snapshot.Instance.Endpoint = F
        .Context
        .Snapshot
        .Instance
        .Endpoint
        .replace("/prefix/v1", "/meta/v1");
    let G = MetaDriver {
        Transport: F.Driver.Transport.clone(),
        Responses: F.Driver.Responses.clone(),
    };
    F.Context.Snapshot.Instance.Driver = "Meta".into();
    F.Context.Snapshot.Instance.Parameters["ContextMeter"] = json!("ProviderCount");
    F.Context.Snapshot.Binding.ProviderModel = "muse-spark-1.3".into();
    F.Context.Snapshot.Binding.Parameters = json!({"stream":false,"reasoning":{"effort":"max"}});
    *F.Backend.Render.lock().await = (200, json!({"input_tokens":133}));
    let M = G
        .Measure(
            &F.Context.Inference(),
            &[TextMessage("User", "measure")],
            &[],
            64,
        )
        .await
        .unwrap();
    assert_eq!(json!(M)["InputTokens"], 133);
    let Requests = F.Backend.Requests.lock().await;
    assert_eq!(Requests[0]["path"], "/meta/v1/responses/input_tokens");
    assert_eq!(Requests[0]["body"]["input"][0]["content"], "measure");
    let Grok = GrokDriver {
        Transport: F.Driver.Transport.clone(),
        Responses: F.Driver.Responses.clone(),
    };
    F.Context.Snapshot.Instance.Driver = "Grok".into();
    F.Context.Snapshot.Instance.Parameters["ContextMeter"] = json!("Utf8Estimate");
    F.Context.Snapshot.Binding.ProviderModel = "grok-4.5".into();
    F.Context.Snapshot.Binding.Parameters = json!({"reasoning":{"effort":"xhigh"}});
    assert!(
        Grok.Preflight(&F.Context.Inference(), &[], &[], 64)
            .is_err()
    );
    F.Context.Snapshot.Binding.Parameters = json!({"frequency_penalty":1});
    assert!(
        Grok.Preflight(&F.Context.Inference(), &[], &[], 64)
            .is_err()
    );
    F.Context.Snapshot.Binding.Parameters = json!({});
    F.Context.Snapshot.Instance.Parameters["Region"] = json!("us");
    assert!(
        Grok.Preflight(&F.Context.Inference(), &[], &[], 64)
            .is_err()
    );
}
