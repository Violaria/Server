use super::*;
use ArmillaryProtocol::{ModelOperationResult, NativeStreamEvent};
use ArmillaryServerPorts::{
    EventSink,
    Gateway::Operations::{RemoteOperationResult, RemoteStreamFrame},
    Result,
};
use tokio::sync::Mutex;
#[derive(Default)]
struct FrameSink {
    Saved: Mutex<Vec<RemoteStreamFrame>>,
    Visible: Sink,
}
#[async_trait::async_trait]
impl EventSink for FrameSink {
    fn SupportsRemoteStream(&self) -> bool {
        true
    }
    async fn RemoteFrames(
        &self,
        Operation: &ModelOperationResult,
    ) -> Result<Vec<NativeStreamEvent>> {
        let Saved = self.Saved.lock().await;
        assert_eq!(Saved.last().unwrap().Operation.Cursor, Operation.Cursor);
        Ok(Saved.iter().map(|Frame| Frame.Event.clone()).collect())
    }
    async fn RemoteFrame(&self, Frame: &RemoteStreamFrame) -> Result<()> {
        let mut Saved = self.Saved.lock().await;
        assert_eq!(
            Saved
                .last()
                .and_then(|Frame| Frame.Operation.Cursor.clone()),
            Frame.PreviousCursor
        );
        Saved.push(Frame.clone());
        Ok(())
    }
    async fn Emit(&self, Kind: &str, Value: Value) -> Result<()> {
        self.Visible.Emit(Kind, Value).await
    }
    async fn Usage(&self, Usage: &ArmillaryProtocol::GatewayUsage) -> Result<()> {
        self.Visible.Usage(Usage).await
    }
}
fn Event(Value: Value) -> NativeStreamEvent {
    NativeStreamEvent {
        Event: Value["type"].as_str().map(str::to_owned),
        Data: Value.to_string(),
        Id: None,
    }
}
async fn Prefix(Fixture: &Fixture) -> (ModelOperationResult, FrameSink) {
    let mut Operation = PendingOperation(Fixture);
    Operation.State = "Running".into();
    let Recorder = FrameSink::default();
    for Value in [
        json!({"type":"response.created","sequence_number":0,"response":{"object":"response","id":"resp_fixture","status":"in_progress"}}),
        json!({"type":"response.function_call_arguments.delta","sequence_number":1,"output_index":0,"delta":"{\"path\":"}),
    ] {
        let PreviousCursor = Operation
            .Cursor
            .replace(Value["sequence_number"].to_string());
        Recorder
            .RemoteFrame(&RemoteStreamFrame {
                Operation: Operation.clone(),
                PreviousCursor,
                Event: Event(Value),
            })
            .await
            .unwrap();
    }
    (Operation, Recorder)
}
fn Completed(Arguments: &str) -> Value {
    json!({"type":"response.completed","sequence_number":3,"response":Response(json!([
        {"type":"function_call","id":"fc1","call_id":"call1","name":"Read","arguments":Arguments,"status":"completed","future":null}
    ]))})
}
#[tokio::test]
async fn ResumedStreamRetainsPartialArgumentsAcrossLossAndReplaysTerminalWithoutNetwork() {
    let (mut Fixture, Driver) = Fixture().await;
    Fixture.Context.Snapshot.Binding.Parameters["stream"] = json!(true);
    let (Operation, Recorder) = Prefix(&Fixture).await;
    let Second = json!({"type":"response.function_call_arguments.delta","sequence_number":2,"output_index":0,"delta":"\"evidence.txt\"}"});
    *Fixture.Backend.Chat.lock().await = (200, Stream(&[Second]));
    assert_eq!(
        Driver
            .RetrieveOperation(
                &Fixture.Context.Inference(),
                &Operation,
                &[Tool()],
                64,
                &Recorder
            )
            .await
            .unwrap_err()
            .Code,
        "Model.Transport"
    );
    let Operation = Recorder
        .Saved
        .lock()
        .await
        .last()
        .unwrap()
        .Operation
        .clone();
    assert_eq!(Operation.Cursor.as_deref(), Some("2"));
    *Fixture.Backend.Chat.lock().await = (200, Stream(&[Completed("{\"path\":\"evidence.txt\"}")]));
    let RemoteOperationResult::Completed(Output) = Driver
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
        panic!()
    };
    assert_eq!(
        Output.Output.Message.Blocks[0]
            .ToolCall
            .as_ref()
            .unwrap()
            .Arguments,
        json!({"path":"evidence.txt"})
    );
    let Payload = Fixture
        .Driver
        .Responses
        .Replay(
            &Fixture.Context.Inference(),
            &Output.Output.Message,
            "openai.responses",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Payload.Events.len(), 4);
    assert!(
        Payload.Continuation["output"][0]
            .get("future")
            .unwrap()
            .is_null()
    );
    let Operation = Recorder
        .Saved
        .lock()
        .await
        .last()
        .unwrap()
        .Operation
        .clone();
    assert!(matches!(
        Driver
            .RetrieveOperation(
                &Fixture.Context.Inference(),
                &Operation,
                &[Tool()],
                64,
                &Recorder
            )
            .await
            .unwrap(),
        RemoteOperationResult::Completed(_)
    ));
    let Requests = Fixture.Backend.Requests.lock().await;
    assert_eq!(Requests.len(), 2);
    for (Index, Request) in Requests.iter().enumerate() {
        assert_eq!(Request["method"], "GET");
        assert_eq!(Request["path"], "/prefix/v1/responses/resp_fixture");
        assert_eq!(
            Request["query"],
            format!("stream=true&starting_after={}", Index + 1)
        );
    }
    assert!(
        Recorder
            .Visible
            .0
            .lock()
            .await
            .iter()
            .all(|(Kind, _)| Kind == "usage")
    );
}
#[tokio::test]
async fn ResumedStreamRejectsMissingJournalForeignIdConflictingQueryAndChangedArguments() {
    for Mode in ["journal", "query", "identity", "arguments"] {
        let (mut Fixture, Driver) = Fixture().await;
        Fixture.Context.Snapshot.Binding.Parameters["stream"] = json!(true);
        let (Operation, Recorder) = Prefix(&Fixture).await;
        if Mode == "query" {
            Fixture
                .Context
                .Snapshot
                .Binding
                .Recipe
                .as_mut()
                .unwrap()
                .RequestOptions = Some(
                serde_json::from_value(
                    json!({"Query":[{"Name":"starting_after","Value":{"Value":"999"}}]}),
                )
                .unwrap(),
            );
        }
        let mut Terminal = Completed("{\"path\":\"changed.txt\"}");
        if Mode == "identity" {
            Terminal["response"]["id"] = json!("foreign");
        }
        *Fixture.Backend.Chat.lock().await = (200, Stream(&[Terminal]));
        let Ordinary = Sink::default();
        let Target: &dyn EventSink = if Mode == "journal" {
            &Ordinary
        } else {
            &Recorder
        };
        assert!(
            Driver
                .RetrieveOperation(
                    &Fixture.Context.Inference(),
                    &Operation,
                    &[Tool()],
                    64,
                    Target
                )
                .await
                .is_err(),
            "{Mode}"
        );
        assert_eq!(
            Fixture.Backend.Requests.lock().await.len(),
            usize::from(!matches!(Mode, "journal" | "query"))
        );
        assert_eq!(Recorder.Saved.lock().await.len(), 2);
        assert!(Fixture.Artifacts.0.lock().await.is_empty());
    }
}
#[tokio::test]
async fn FailedStreamPreservesTerminalFrameAndUsageWithoutExecutableOutput() {
    let (mut Fixture, Driver) = Fixture().await;
    Fixture.Context.Snapshot.Binding.Parameters["stream"] = json!(true);
    let (Operation, Recorder) = Prefix(&Fixture).await;
    let Failure = json!({"type":"response.failed","sequence_number":2,"response":{"object":"response","id":"resp_fixture","status":"failed","usage":{"output_tokens":4},"error":{"code":"fixture"}}});
    *Fixture.Backend.Chat.lock().await = (200, Stream(&[Failure]));
    let RemoteOperationResult::Terminated { State, Usage, .. } = Driver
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
        panic!()
    };
    assert_eq!(State, "Failed");
    assert!(
        Usage.Quantities.iter().any(
            |Quantity| Quantity.Metric == "Output" && Quantity.Quantity.as_deref() == Some("4")
        )
    );
    assert_eq!(Recorder.Saved.lock().await.len(), 3);
    assert!(Fixture.Artifacts.0.lock().await.is_empty());
}
