use super::*;
use ArmillaryProtocol::{ModelInferenceResult, ModelOperationResult, NativeStreamEvent};
use ArmillaryServerPorts::{
    EventSink,
    Gateway::Operations::{RemoteInitialResponse, RemoteOperationResult, RemoteStreamFrame},
};
use tokio::sync::Mutex;
#[path = "../../tests/NativeSupport/mod.rs"]
mod Support;
#[derive(Default)]
struct Journal {
    Initial: Mutex<Option<RemoteInitialResponse>>,
    Frames: Mutex<Vec<RemoteStreamFrame>>,
}
#[async_trait::async_trait]
impl EventSink for Journal {
    fn SupportsRemoteStream(&self) -> bool {
        true
    }
    async fn Emit(&self, _: &str, _: Value) -> Result<()> {
        Ok(())
    }
    async fn RemoteInitial(&self, Value: &RemoteInitialResponse) -> Result<()> {
        *self.Initial.lock().await = Some(Value.clone());
        Ok(())
    }
    async fn RemoteInitialResponse(&self, _: &ModelOperationResult) -> Result<Option<String>> {
        Ok(self
            .Initial
            .lock()
            .await
            .as_ref()
            .map(|Initial| Initial.Response.clone()))
    }
    async fn RemoteFrame(&self, Frame: &RemoteStreamFrame) -> Result<()> {
        self.Frames.lock().await.push(Frame.clone());
        Ok(())
    }
    async fn RemoteFrames(&self, _: &ModelOperationResult) -> Result<Vec<NativeStreamEvent>> {
        Ok(self
            .Frames
            .lock()
            .await
            .iter()
            .map(|Frame| Frame.Event.clone())
            .collect())
    }
}
fn Response(Status: &str) -> Value {
    json!({"object":"response","id":"resp_fixture","status":Status,"output":[{"type":"message","id":"m","role":"assistant","content":[{"type":"output_text","text":"done"}]}],"usage":{"output_tokens":7},"future":null})
}
async fn Setup(Stream: bool) -> (Support::Fixture, ResponsesDriver, EffectiveRequest) {
    let mut Fixture = Support::Fixture::New().await;
    Fixture.Context.Snapshot.Instance.Driver = "OpenAI".into();
    Fixture.Context.Snapshot.Instance.Parameters["ContextMeter"] = json!("Utf8Estimate");
    Fixture.Context.Snapshot.Binding.Parameters["stream"] = json!(Stream);
    Fixture.Context.Snapshot.Binding.Parameters["store"] = json!(false);
    Fixture.Context.Snapshot.Binding.Parameters["future"] = json!([null, false, 0]);
    let Driver = ResponsesDriver {
        Transport: Fixture.Driver.Transport.clone(),
        Responses: Fixture.Driver.Responses.clone(),
    };
    Fixture
        .Context
        .Snapshot
        .Binding
        .Recipe
        .as_mut()
        .unwrap()
        .Profile = "Background".into();
    let Request = Driver
        .Prepare(
            &Fixture.Context.Snapshot.Instance,
            &Fixture.Context.Snapshot.Binding,
            None,
            &[Support::Tool()],
            64,
            Some(&Fixture.Context.Inference()),
        )
        .unwrap();
    assert_eq!(Request.Body["background"], true);
    assert_eq!(Request.Body["stream"], Stream);
    assert_eq!(Request.Body["store"], false);
    assert_eq!(Request.Body["future"], json!([null, false, 0]));
    (Fixture, Driver, Request)
}
#[tokio::test]
async fn NonstreamCreationPersistsImmediateCompletionAndRecoversWithoutGet() {
    for Status in ["completed", "failed", "cancelled"] {
        let (Fixture, Driver, Request) = Setup(false).await;
        let Raw = Response(Status).to_string();
        *Fixture.Backend.Chat.lock().await = (200, Raw.clone());
        let Sink = Journal::default();
        let Output = Driver
            .CreateBackground(&Fixture.Context.Inference(), Request, &Sink)
            .await
            .unwrap();
        let ModelInferenceResult::Operation(Operation) = Output.Result else {
            panic!()
        };
        assert_eq!(Sink.Initial.lock().await.as_ref().unwrap().Response, Raw);
        assert_eq!(Output.OutputTokens, 0);
        assert!(Fixture.Artifacts.0.lock().await.is_empty());
        let Result = Driver
            .OperationRequest(
                &Fixture.Context.Inference(),
                &Operation,
                &[],
                64,
                &Sink,
                false,
            )
            .await
            .unwrap();
        assert_eq!(
            matches!(Result, RemoteOperationResult::Completed(_)),
            Status == "completed"
        );
        assert_eq!(Fixture.Backend.Requests.lock().await.len(), 1);
        let Cancel = Driver
            .OperationRequest(
                &Fixture.Context.Inference(),
                &Operation,
                &[],
                64,
                &Sink,
                true,
            )
            .await
            .unwrap();
        assert!(matches!(Cancel, RemoteOperationResult::Terminated { .. }));
        assert_eq!(Fixture.Backend.Requests.lock().await.len(), 1);
    }
}
#[tokio::test]
async fn StreamingCreationPersistsIdentityAndAllCompleteFramesBeforeReturning() {
    let (Fixture, Driver, Request) = Setup(true).await;
    let Values = [
        json!({"type":"response.created","sequence_number":0,"response":Response("in_progress")}),
        json!({"type":"response.completed","sequence_number":1,"response":Response("completed")}),
    ];
    *Fixture.Backend.Chat.lock().await = (
        200,
        Values
            .iter()
            .map(|Value| {
                format!(
                    "event: {}\ndata: {}\n\n",
                    Value["type"].as_str().unwrap(),
                    Value
                )
            })
            .collect(),
    );
    let Sink = Journal::default();
    let ModelInferenceResult::Operation(Operation) = Driver
        .CreateBackground(&Fixture.Context.Inference(), Request, &Sink)
        .await
        .unwrap()
        .Result
    else {
        panic!()
    };
    assert_eq!(Operation.Cursor.as_deref(), Some("1"));
    assert_eq!(Sink.Frames.lock().await.len(), 2);
    assert!(matches!(
        Driver
            .OperationRequest(
                &Fixture.Context.Inference(),
                &Operation,
                &[],
                64,
                &Sink,
                false
            )
            .await
            .unwrap(),
        RemoteOperationResult::Completed(_)
    ));
    assert!(matches!(
        Driver
            .OperationRequest(
                &Fixture.Context.Inference(),
                &Operation,
                &[],
                64,
                &Sink,
                true
            )
            .await
            .unwrap(),
        RemoteOperationResult::Terminated { .. }
    ));
    let Requests = Fixture.Backend.Requests.lock().await;
    assert_eq!(Requests.len(), 1);
    assert_eq!(Requests[0]["body"]["stream"], true);
    assert_eq!(Requests[0]["body"]["background"], true);
}
#[tokio::test]
async fn UnsupportedCreationIsRejectedBeforePostAndUnknownCreationIsNotRetried() {
    let (Fixture, Driver, Request) = Setup(false).await;
    assert_eq!(
        Driver
            .CreateBackground(
                &Fixture.Context.Inference(),
                Request,
                &Support::Sink::default()
            )
            .await
            .unwrap_err()
            .Code,
        "Model.OperationUnsupported"
    );
    assert!(Fixture.Backend.Requests.lock().await.is_empty());
    let (Fixture, Driver, Request) = Setup(true).await;
    *Fixture.Backend.Chat.lock().await = (200, String::new());
    let Sink = Journal::default();
    assert_eq!(
        Driver
            .CreateBackground(&Fixture.Context.Inference(), Request, &Sink)
            .await
            .unwrap_err()
            .Code,
        "Model.Transport"
    );
    assert_eq!(Fixture.Backend.Requests.lock().await.len(), 1);
    assert!(Sink.Initial.lock().await.is_none());
    assert!(Sink.Frames.lock().await.is_empty());
}

#[tokio::test]
async fn IdleLimitRejectsAMistypedInstanceParameterInsteadOfDefaulting() {
    let mut Fixture = Support::Fixture::New().await;
    assert_eq!(
        Idle(&Fixture.Context.Inference()).unwrap(),
        Duration::from_secs(1)
    );
    Fixture
        .Context
        .Snapshot
        .Instance
        .Parameters
        .as_object_mut()
        .unwrap()
        .remove("IdleTimeoutSeconds");
    assert_eq!(
        Idle(&Fixture.Context.Inference()).unwrap(),
        Duration::from_secs(60)
    );
    Fixture.Context.Snapshot.Instance.Parameters["IdleTimeoutSeconds"] = json!("soon");
    assert_eq!(
        Idle(&Fixture.Context.Inference()).unwrap_err().Code,
        "Instance.Parameters"
    );
}
