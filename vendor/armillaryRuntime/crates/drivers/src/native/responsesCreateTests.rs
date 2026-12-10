use super::*;
use armillaryCore::{
    EventSink,
    gateway::operations::{RemoteInitialResponse, RemoteOperationResult, RemoteStreamFrame},
};
use armillaryProtocol::{ModelInferenceResult, ModelOperationResult, NativeStreamEvent};
use tokio::sync::Mutex;
#[path = "../../tests/nativeSupport/mod.rs"]
mod support;
#[derive(Default)]
struct Journal {
    initial: Mutex<Option<RemoteInitialResponse>>,
    frames: Mutex<Vec<RemoteStreamFrame>>,
}
#[async_trait::async_trait]
impl EventSink for Journal {
    fn supportsRemoteStream(&self) -> bool {
        true
    }
    async fn emit(&self, _: &str, _: Value) -> Result<()> {
        Ok(())
    }
    async fn remoteInitial(&self, value: &RemoteInitialResponse) -> Result<()> {
        *self.initial.lock().await = Some(value.clone());
        Ok(())
    }
    async fn remoteInitialResponse(&self, _: &ModelOperationResult) -> Result<Option<String>> {
        Ok(self
            .initial
            .lock()
            .await
            .as_ref()
            .map(|initial| initial.response.clone()))
    }
    async fn remoteFrame(&self, frame: &RemoteStreamFrame) -> Result<()> {
        self.frames.lock().await.push(frame.clone());
        Ok(())
    }
    async fn remoteFrames(&self, _: &ModelOperationResult) -> Result<Vec<NativeStreamEvent>> {
        Ok(self
            .frames
            .lock()
            .await
            .iter()
            .map(|frame| frame.event.clone())
            .collect())
    }
}
fn response(status: &str) -> Value {
    json!({"object":"response","id":"resp_fixture","status":status,"output":[{"type":"message","id":"m","role":"assistant","content":[{"type":"output_text","text":"done"}]}],"usage":{"output_tokens":7},"future":null})
}
async fn setup(stream: bool) -> (support::Fixture, ResponsesDriver, EffectiveRequest) {
    let mut fixture = support::Fixture::new().await;
    fixture.context.snapshot.instance.driver = "OpenAI".into();
    fixture.context.snapshot.instance.parameters["contextMeter"] = json!("utf8Estimate");
    fixture.context.snapshot.binding.parameters["stream"] = json!(stream);
    fixture.context.snapshot.binding.parameters["store"] = json!(false);
    fixture.context.snapshot.binding.parameters["future"] = json!([null, false, 0]);
    let driver = ResponsesDriver {
        transport: fixture.driver.transport.clone(),
        responses: fixture.driver.responses.clone(),
    };
    fixture
        .context
        .snapshot
        .binding
        .recipe
        .as_mut()
        .unwrap()
        .profile = "background".into();
    let request = driver
        .prepare(
            &fixture.context.snapshot.instance,
            &fixture.context.snapshot.binding,
            None,
            &[support::tool()],
            64,
            Some(&fixture.context.inference()),
        )
        .unwrap();
    assert_eq!(request.body["background"], true);
    assert_eq!(request.body["stream"], stream);
    assert_eq!(request.body["store"], false);
    assert_eq!(request.body["future"], json!([null, false, 0]));
    (fixture, driver, request)
}
#[tokio::test]
async fn nonstreamCreationPersistsImmediateCompletionAndRecoversWithoutGet() {
    for status in ["completed", "failed", "cancelled"] {
        let (fixture, driver, request) = setup(false).await;
        let raw = response(status).to_string();
        *fixture.backend.chat.lock().await = (200, raw.clone());
        let sink = Journal::default();
        let output = driver
            .createBackground(&fixture.context.inference(), request, &sink)
            .await
            .unwrap();
        let ModelInferenceResult::Operation(operation) = output.result else {
            panic!()
        };
        assert_eq!(sink.initial.lock().await.as_ref().unwrap().response, raw);
        assert_eq!(output.outputTokens, 0);
        assert!(fixture.artifacts.0.lock().await.is_empty());
        let result = driver
            .operationRequest(
                &fixture.context.inference(),
                &operation,
                &[],
                64,
                &sink,
                false,
            )
            .await
            .unwrap();
        assert_eq!(
            matches!(result, RemoteOperationResult::Completed(_)),
            status == "completed"
        );
        assert_eq!(fixture.backend.requests.lock().await.len(), 1);
        let cancel = driver
            .operationRequest(
                &fixture.context.inference(),
                &operation,
                &[],
                64,
                &sink,
                true,
            )
            .await
            .unwrap();
        assert!(matches!(cancel, RemoteOperationResult::Terminated { .. }));
        assert_eq!(fixture.backend.requests.lock().await.len(), 1);
    }
}
#[tokio::test]
async fn streamingCreationPersistsIdentityAndAllCompleteFramesBeforeReturning() {
    let (fixture, driver, request) = setup(true).await;
    let values = [
        json!({"type":"response.created","sequence_number":0,"response":response("in_progress")}),
        json!({"type":"response.completed","sequence_number":1,"response":response("completed")}),
    ];
    *fixture.backend.chat.lock().await = (
        200,
        values
            .iter()
            .map(|value| {
                format!(
                    "event: {}\ndata: {}\n\n",
                    value["type"].as_str().unwrap(),
                    value
                )
            })
            .collect(),
    );
    let sink = Journal::default();
    let ModelInferenceResult::Operation(operation) = driver
        .createBackground(&fixture.context.inference(), request, &sink)
        .await
        .unwrap()
        .result
    else {
        panic!()
    };
    assert_eq!(operation.cursor.as_deref(), Some("1"));
    assert_eq!(sink.frames.lock().await.len(), 2);
    assert!(matches!(
        driver
            .operationRequest(
                &fixture.context.inference(),
                &operation,
                &[],
                64,
                &sink,
                false
            )
            .await
            .unwrap(),
        RemoteOperationResult::Completed(_)
    ));
    assert!(matches!(
        driver
            .operationRequest(
                &fixture.context.inference(),
                &operation,
                &[],
                64,
                &sink,
                true
            )
            .await
            .unwrap(),
        RemoteOperationResult::Terminated { .. }
    ));
    let requests = fixture.backend.requests.lock().await;
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0]["body"]["stream"], true);
    assert_eq!(requests[0]["body"]["background"], true);
}
#[tokio::test]
async fn unsupportedCreationIsRejectedBeforePostAndUnknownCreationIsNotRetried() {
    let (fixture, driver, request) = setup(false).await;
    assert_eq!(
        driver
            .createBackground(
                &fixture.context.inference(),
                request,
                &support::Sink::default()
            )
            .await
            .unwrap_err()
            .code,
        "model.operationUnsupported"
    );
    assert!(fixture.backend.requests.lock().await.is_empty());
    let (fixture, driver, request) = setup(true).await;
    *fixture.backend.chat.lock().await = (200, String::new());
    let sink = Journal::default();
    assert_eq!(
        driver
            .createBackground(&fixture.context.inference(), request, &sink)
            .await
            .unwrap_err()
            .code,
        "model.transport"
    );
    assert_eq!(fixture.backend.requests.lock().await.len(), 1);
    assert!(sink.initial.lock().await.is_none());
    assert!(sink.frames.lock().await.is_empty());
}

#[tokio::test]
async fn idleLimitRejectsAMistypedInstanceParameterInsteadOfDefaulting() {
    let mut fixture = support::Fixture::new().await;
    assert_eq!(
        idle(&fixture.context.inference()).unwrap(),
        Duration::from_secs(1)
    );
    fixture
        .context
        .snapshot
        .instance
        .parameters
        .as_object_mut()
        .unwrap()
        .remove("idleTimeoutSeconds");
    assert_eq!(
        idle(&fixture.context.inference()).unwrap(),
        Duration::from_secs(60)
    );
    fixture.context.snapshot.instance.parameters["idleTimeoutSeconds"] = json!("soon");
    assert_eq!(
        idle(&fixture.context.inference()).unwrap_err().code,
        "instance.parameters"
    );
}
