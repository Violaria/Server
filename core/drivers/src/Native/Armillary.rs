//! A remote route is a single local candidate. No compatibility translation.
use super::{EffectiveRequest, Error, HttpTransport, Idle, MaxBytes, Stream};
use crate::ModelDriver;
use ArmillaryProtocol::{
    BackendInstance, ContextMeasurement, DriverManifest, GatewayUsage, Message, ModelBinding,
    ModelCall, ModelCallEvent, ModelCallMedia, ModelCallMessage, ModelCallRequest, ModelCallTool,
    ModelContract, ModelList, ModelOperationResult, NativeResponsePayload,
};
use ArmillaryServerPorts::{
    EventSink, Fault,
    Gateway::{
        Dispatch::ModelRequestCheck,
        Operations::{RemoteCompletion, RemoteOperationResult, RemoteTermination},
    },
    InferenceContext, InferenceOwner, ModelOutput,
    Native::{NativeResponses, Origin},
    Result, StableJson, ToolSpec,
};
use serde_json::{Value, json};
use std::sync::Arc;
mod Calls;
mod Messages;
mod Wire;

const Format: &str = "armillary.calls";
pub struct ArmillaryDriver {
    pub Transport: Arc<HttpTransport>,
    pub Responses: Arc<NativeResponses>,
    pub HostId: String,
}
fn Contract(B: &ModelBinding) -> Result<ModelContract> {
    let Invalid = || Fault::New("Model.Contract", "Import the current remote route contract");
    let Value = &B.Parameters["Contract"];
    ArmillaryProtocol::ValidateDocument("ModelContract", Value).map_err(|_| Invalid())?;
    let M: ModelContract = serde_json::from_value(Value.clone()).map_err(|_| Invalid())?;
    if M.Model != B.ProviderModel
        || !M.Enabled
        || M.ContextTokens != B.ContextTokens
        || M.MaxOutputTokens != B.MaxOutputTokens
        || M.Capabilities != B.Capabilities
    {
        return Err(Invalid());
    }
    Ok(M)
}
#[async_trait::async_trait]
impl ModelDriver for ArmillaryDriver {
    fn Manifest(&self) -> DriverManifest {
        let mut M = super::Manifest(
            "Armillary",
            "Armillary",
            "Armillary.V3",
            "1",
            &["Utf8Estimate"],
            &[],
            &[
                "ImageInput",
                "AudioInput",
                "DocumentInput",
                "ImageOutput",
                "AudioOutput",
            ],
        );
        M.RemoteCancellation = true;
        M.InstanceParametersSchema = Some(crate::Configuration::InstanceParameters(&[
            "IdleTimeoutSeconds",
        ]));
        M.ModelParametersSchema = Some(
            json!({"type":"object","required":["Contract"],"properties":{"Contract":{"type":"object"}},"additionalProperties":false}),
        );
        M
    }
    fn ImplementationDigest(&self) -> String {
        ArmillaryServerPorts::Digest(b"Armillary.V3.calls.1")
    }
    fn NativeFormats(&self) -> &'static [&'static str] {
        &[Format]
    }
    fn AcceptsOutputSchema(&self) -> bool {
        true
    }
    fn ValidateInstance(&self, I: &BackendInstance) -> Result<()> {
        self.Transport
            .ValidateInstance(I, &["IdleTimeoutSeconds"])?;
        Wire::Endpoint(I, &[])?;
        Ok(())
    }
    fn ValidateBinding(&self, I: &BackendInstance, B: &ModelBinding) -> Result<()> {
        self.ValidateInstance(I)?;
        Contract(B)?;
        Ok(())
    }
    async fn Probe(&self, I: &BackendInstance) -> Result<Value> {
        self.Discover(I).await
    }
    fn PreviewRequest(
        &self,
        C: &InferenceContext<'_>,
        Tools: &[ToolSpec],
        Remaining: u64,
    ) -> Result<EffectiveRequest> {
        let mut Body = json!(Messages::Base(C, Tools, Remaining)?);
        Body.as_object_mut().unwrap().remove("Messages");
        Ok(EffectiveRequest {
            Body,
            Headers: Default::default(),
            Query: vec![],
            Betas: Default::default(),
            Evidence: json!({}),
            Sources: Default::default(),
        })
    }
    fn Preflight(
        &self,
        C: &InferenceContext<'_>,
        M: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
    ) -> Result<ModelRequestCheck> {
        let Body = Messages::Base(C, Tools, Remaining)?;
        Ok(ModelRequestCheck {
            RequestedTier: None,
            Digest: StableJson::Digest(&json!([C.Binding, Body, M])),
            OutputTokens: Remaining.min(C.Binding.MaxOutputTokens),
            SequenceOutputTokens: None,
        })
    }
    async fn Measure(
        &self,
        C: &InferenceContext<'_>,
        M: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
    ) -> Result<ContextMeasurement> {
        let Input = super::EstimatedTokens(&json!([Messages::Base(C, Tools, Remaining)?, M]))?;
        ArmillaryServerPorts::Context::Measurement(
            C.Binding,
            "Utf8Estimate",
            Input,
            None,
            Remaining.min(C.Binding.MaxOutputTokens),
        )
    }
    async fn Infer(
        &self,
        C: &InferenceContext<'_>,
        M: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
        E: &dyn EventSink,
    ) -> Result<ModelOutput> {
        self.Create(C, M, Tools, Remaining, E).await?.IntoMessage()
    }
    async fn InferResultMeasured(
        &self,
        C: &InferenceContext<'_>,
        M: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
        E: &dyn EventSink,
    ) -> Result<ArmillaryServerPorts::ModelOutcome> {
        self.Create(C, M, Tools, Remaining, E).await
    }
    async fn RetrieveOperation(
        &self,
        C: &InferenceContext<'_>,
        O: &ModelOperationResult,
        _: &[ToolSpec],
        _: u64,
        _: &dyn EventSink,
    ) -> Result<RemoteOperationResult> {
        self.Reconcile(C, O, false).await
    }
    async fn CancelOperation(
        &self,
        C: &InferenceContext<'_>,
        O: &ModelOperationResult,
        _: &[ToolSpec],
        _: u64,
        _: &dyn EventSink,
    ) -> Result<RemoteOperationResult> {
        self.Reconcile(C, O, true).await
    }
}
