use super::*;
use armillaryCore::{
    EventSink, Result,
    gateway::operations::{RemoteOperationResult, RemoteStreamFrame},
};
use armillaryProtocol::{ModelOperationResult, NativeStreamEvent};
use tokio::sync::Mutex;
#[derive(Default)]
struct FrameSink {
    saved: Mutex<Vec<RemoteStreamFrame>>,
    visible: Sink,
}
#[async_trait::async_trait]
impl EventSink for FrameSink {
    fn supportsRemoteStream(&self) -> bool {
        true
    }
    async fn remoteFrames(
        &self,
        operation: &ModelOperationResult,
    ) -> Result<Vec<NativeStreamEvent>> {
        let saved = self.saved.lock().await;
        assert_eq!(saved.last().unwrap().operation.cursor, operation.cursor);
        Ok(saved.iter().map(|frame| frame.event.clone()).collect())
    }
    async fn remoteFrame(&self, frame: &RemoteStreamFrame) -> Result<()> {
        let mut saved = self.saved.lock().await;
        assert_eq!(
            saved
                .last()
                .and_then(|frame| frame.operation.cursor.clone()),
            frame.previousCursor
        );
        saved.push(frame.clone());
        Ok(())
    }
    async fn emit(&self, kind: &str, value: Value) -> Result<()> {
        self.visible.emit(kind, value).await
    }
    async fn usage(&self, usage: &armillaryProtocol::GatewayUsage) -> Result<()> {
        self.visible.usage(usage).await
    }
}
fn event(value: Value) -> NativeStreamEvent {
    NativeStreamEvent {
        event: value["type"].as_str().map(str::to_owned),
        data: value.to_string(),
        id: None,
    }
}
async fn prefix(fixture: &Fixture) -> (ModelOperationResult, FrameSink) {
    let mut operation = pendingOperation(fixture);
    operation.state = "running".into();
    let sink = FrameSink::default();
    for value in [
        json!({"type":"response.created","sequence_number":0,"response":{"object":"response","id":"resp_fixture","status":"in_progress"}}),
        json!({"type":"response.function_call_arguments.delta","sequence_number":1,"output_index":0,"delta":"{\"path\":"}),
    ] {
        let previousCursor = operation
            .cursor
            .replace(value["sequence_number"].to_string());
        sink.remoteFrame(&RemoteStreamFrame {
            operation: operation.clone(),
            previousCursor,
            event: event(value),
        })
        .await
        .unwrap();
    }
    (operation, sink)
}
fn completed(arguments: &str) -> Value {
    json!({"type":"response.completed","sequence_number":3,"response":response(json!([
        {"type":"function_call","id":"fc1","call_id":"call1","name":"Read","arguments":arguments,"status":"completed","future":null}
    ]))})
}
#[tokio::test]
async fn resumedStreamRetainsPartialArgumentsAcrossLossAndReplaysTerminalWithoutNetwork() {
    let (mut fixture, driver) = fixture().await;
    fixture.context.snapshot.binding.parameters["stream"] = json!(true);
    let (operation, sink) = prefix(&fixture).await;
    let second = json!({"type":"response.function_call_arguments.delta","sequence_number":2,"output_index":0,"delta":"\"evidence.txt\"}"});
    *fixture.backend.chat.lock().await = (200, stream(&[second]));
    assert_eq!(
        driver
            .retrieveOperation(
                &fixture.context.inference(),
                &operation,
                &[tool()],
                64,
                &sink
            )
            .await
            .unwrap_err()
            .code,
        "model.transport"
    );
    let operation = sink.saved.lock().await.last().unwrap().operation.clone();
    assert_eq!(operation.cursor.as_deref(), Some("2"));
    *fixture.backend.chat.lock().await = (200, stream(&[completed("{\"path\":\"evidence.txt\"}")]));
    let RemoteOperationResult::Completed(output) = driver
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
        panic!()
    };
    assert_eq!(
        output.output.message.blocks[0]
            .toolCall
            .as_ref()
            .unwrap()
            .arguments,
        json!({"path":"evidence.txt"})
    );
    let payload = fixture
        .driver
        .responses
        .replay(
            &fixture.context.inference(),
            &output.output.message,
            "openai.responses",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(payload.events.len(), 4);
    assert!(
        payload.continuation["output"][0]
            .get("future")
            .unwrap()
            .is_null()
    );
    let operation = sink.saved.lock().await.last().unwrap().operation.clone();
    assert!(matches!(
        driver
            .retrieveOperation(
                &fixture.context.inference(),
                &operation,
                &[tool()],
                64,
                &sink
            )
            .await
            .unwrap(),
        RemoteOperationResult::Completed(_)
    ));
    let requests = fixture.backend.requests.lock().await;
    assert_eq!(requests.len(), 2);
    for (index, request) in requests.iter().enumerate() {
        assert_eq!(request["method"], "GET");
        assert_eq!(request["path"], "/prefix/v1/responses/resp_fixture");
        assert_eq!(
            request["query"],
            format!("stream=true&starting_after={}", index + 1)
        );
    }
    assert!(
        sink.visible
            .0
            .lock()
            .await
            .iter()
            .all(|(kind, _)| kind == "usage")
    );
}
#[tokio::test]
async fn resumedStreamRejectsMissingJournalForeignIdConflictingQueryAndChangedArguments() {
    for mode in ["journal", "query", "identity", "arguments"] {
        let (mut fixture, driver) = fixture().await;
        fixture.context.snapshot.binding.parameters["stream"] = json!(true);
        let (operation, sink) = prefix(&fixture).await;
        if mode == "query" {
            fixture
                .context
                .snapshot
                .binding
                .recipe
                .as_mut()
                .unwrap()
                .requestOptions = Some(
                serde_json::from_value(
                    json!({"query":[{"name":"starting_after","value":{"value":"999"}}]}),
                )
                .unwrap(),
            );
        }
        let mut terminal = completed("{\"path\":\"changed.txt\"}");
        if mode == "identity" {
            terminal["response"]["id"] = json!("foreign");
        }
        *fixture.backend.chat.lock().await = (200, stream(&[terminal]));
        let ordinary = Sink::default();
        let target: &dyn EventSink = if mode == "journal" { &ordinary } else { &sink };
        assert!(
            driver
                .retrieveOperation(
                    &fixture.context.inference(),
                    &operation,
                    &[tool()],
                    64,
                    target
                )
                .await
                .is_err(),
            "{mode}"
        );
        assert_eq!(
            fixture.backend.requests.lock().await.len(),
            usize::from(!matches!(mode, "journal" | "query"))
        );
        assert_eq!(sink.saved.lock().await.len(), 2);
        assert!(fixture.artifacts.0.lock().await.is_empty());
    }
}
#[tokio::test]
async fn failedStreamPreservesTerminalFrameAndUsageWithoutExecutableOutput() {
    let (mut fixture, driver) = fixture().await;
    fixture.context.snapshot.binding.parameters["stream"] = json!(true);
    let (operation, sink) = prefix(&fixture).await;
    let failure = json!({"type":"response.failed","sequence_number":2,"response":{"object":"response","id":"resp_fixture","status":"failed","usage":{"output_tokens":4},"error":{"code":"fixture"}}});
    *fixture.backend.chat.lock().await = (200, stream(&[failure]));
    let RemoteOperationResult::Terminated { state, usage, .. } = driver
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
        panic!()
    };
    assert_eq!(state, "failed");
    assert!(
        usage.quantities.iter().any(
            |quantity| quantity.metric == "output" && quantity.quantity.as_deref() == Some("4")
        )
    );
    assert_eq!(sink.saved.lock().await.len(), 3);
    assert!(fixture.artifacts.0.lock().await.is_empty());
}
