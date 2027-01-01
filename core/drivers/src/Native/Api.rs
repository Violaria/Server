//! One provider API is one `NativeApi`. Everything a provider does not decide
//! is written once here: preflight, measurement, the inference sequence, usage
//! of a measurement, and how response bytes are read off the wire.
use super::*;
use crate::ModelDriver;
use ArmillaryProtocol::{
    ContextMeasurement, GatewayUsage, Message, ModelBinding, ModelOperationResult,
    NativeStreamEvent,
};
use ArmillaryServerPorts::ModelControls::ControlValues;
use ArmillaryServerPorts::{
    Gateway::{Dispatch::ModelRequestCheck, Operations::RemoteOperationResult},
    ModelOutcome, ModelOutput,
    Native::NativeResponses,
    ToolSpec,
};
use async_trait::async_trait;

/// What one provider decides about its own API. Native parameters stay in
/// `Prepare`; nothing here is an intersection of protocols.
#[async_trait]
pub trait NativeApi: Send + Sync + 'static {
    const Id: &'static str;
    /// Server family: drivers of one family share the instance's endpoint and credential.
    const Family: &'static str;
    /// A provider advances this identity when its request semantics change.
    const ImplementationDigest: &'static str;
    const Version: &'static str = "1.0.0";
    /// Continuation format this API writes and can replay exactly.
    const Format: &'static str;
    const Protocol: &'static str;
    /// Statuses with which this provider documents that it did not run the request.
    const Refusals: &'static [u16];
    /// Context meters an instance of this API may select.
    const Meters: &'static [&'static str] = &["Utf8Estimate"];
    /// Execution profiles implemented beyond `agent`.
    const Profiles: &'static [&'static str] = &[];
    /// Media this API sends to a model whose binding declares them.
    const Media: &'static [&'static str] = &[];
    /// How long the provider keeps an unused prompt cache, when it publishes one.
    const PromptCacheSeconds: Option<u64> = None;
    /// Instance parameters of this API that select one of fixed values.
    const Choices: &'static [Choice] = &[];
    /// Whether the API accepts the Responses `prompt_cache_key` and
    /// `prompt_cache_retention` fields.
    const PromptCacheKey: bool = true;
    /// Whether the API takes tools whose input is text in a grammar, as
    /// Responses `custom` tools; other APIs receive their function form.
    const GrammarTools: bool = false;

    fn Transport(&self) -> &HttpTransport;
    fn Responses(&self) -> &NativeResponses;

    fn Manifest(&self) -> DriverManifest {
        let mut Manifest = Manifest(
            Self::Id,
            Self::Family,
            Self::Protocol,
            Self::Version,
            Self::Meters,
            Self::Profiles,
            Self::Media,
        );
        Manifest.PromptCacheSeconds = Self::PromptCacheSeconds;
        DeclareChoices(&mut Manifest, Self::Choices);
        Manifest
    }
    fn ValidateInstance(&self, Instance: &BackendInstance) -> Result<()> {
        ValidateInstance(
            self.Transport(),
            &WithoutChoices(Instance, Self::Choices)?,
            Self::Id,
            Self::Meters,
        )
    }
    /// The native fields that require output to satisfy `schema`, written as
    /// Runtime constraints; nothing when this API has no structured output.
    fn OutputSchema(&self, _Schema: &Value) -> Option<Vec<(&'static str, Value)>> {
        None
    }
    /// Tools a binding's own tool choice names; they must exist for it to be valid.
    fn NamedTools(
        &self,
        _Instance: &BackendInstance,
        _Binding: &ModelBinding,
    ) -> Result<Vec<String>> {
        Ok(vec![])
    }
    /// Compile the native request without history. `context` is absent when a
    /// binding is validated outside any Session.
    fn Prepare(
        &self,
        Instance: &BackendInstance,
        Binding: &ModelBinding,
        Controls: Option<&ControlValues>,
        Tools: &[ToolSpec],
        Remaining: u64,
        Context: Option<&InferenceContext<'_>>,
    ) -> Result<EffectiveRequest>;
    /// Pure check that every message can be written in this API's history form.
    fn ValidateHistory(&self, Context: &InferenceContext<'_>, Messages: &[Message]) -> Result<()>;
    /// Write validated history into the prepared request.
    async fn Encode(
        &self,
        Context: &InferenceContext<'_>,
        Messages: &[Message],
        Request: &mut EffectiveRequest,
    ) -> Result<()>;
    async fn Measure(
        &self,
        Context: &InferenceContext<'_>,
        Request: &EffectiveRequest,
    ) -> Result<ContextMeasurement> {
        Estimate(Context, Request, Output(Request))
    }
    /// Whether this request can end in the single-message result.
    fn SingleMessage(&self, _Context: &InferenceContext<'_>) -> Result<()> {
        Ok(())
    }
    async fn Send(
        &self,
        Context: &InferenceContext<'_>,
        Request: EffectiveRequest,
        Sink: &dyn EventSink,
    ) -> Result<ModelOutcome>;
    async fn ResponseError(&self, Response: reqwest::Response) -> Fault {
        crate::Transport::ResponseFailure(
            &Response,
            Self::Refusals,
            "Model.Http",
            "Responses endpoint rejected the request",
        )
    }
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value>;
    /// Retrieve or cancel a remote operation this API created.
    async fn Operation(
        &self,
        _Context: &InferenceContext<'_>,
        _Operation: &ModelOperationResult,
        _Tools: &[ToolSpec],
        _Remaining: u64,
        _Events: &dyn EventSink,
        _Cancel: bool,
    ) -> Result<RemoteOperationResult> {
        Err(Fault::New(
            "Model.OperationUnsupported",
            "Driver has no remote inference operations",
        ))
    }
}

/// Output tokens the prepared request may produce in total.
pub(super) fn Output(Request: &EffectiveRequest) -> u64 {
    Request.Evidence["OutputBudget"]["Effective"]
        .as_u64()
        .expect("resolved output budget")
}

fn NamedTool(Name: String) -> ToolSpec {
    ToolSpec {
        Freeform: None,
        Attributes: ArmillaryServerPorts::ToolAttributePolicy::Plain(&Name),
        Name,
        Description: String::new(),
        InputSchema: json!({}),
        OutputSchema: json!({}),
        SideEffect: ArmillaryProtocol::SideEffect::None,
        ImplementationDigest: String::new(),
    }
}

async fn Encoded<T: NativeApi>(
    Api: &T,
    Context: &InferenceContext<'_>,
    Messages: &[Message],
    Tools: &[ToolSpec],
    Remaining: u64,
) -> Result<EffectiveRequest> {
    Api.ValidateHistory(Context, Messages)?;
    SchemaConstraints(Api, Some(Context))?;
    let mut Request = Api.Prepare(
        Context.Instance,
        Context.Binding,
        Context.Controls,
        Tools,
        Remaining,
        Some(Context),
    )?;
    Api.Encode(Context, Messages, &mut Request).await?;
    Ok(Request)
}

#[async_trait]
impl<T: NativeApi> ModelDriver for T {
    fn AcceptsOutputSchema(&self) -> bool {
        NativeApi::OutputSchema(self, &json!({})).is_some()
    }
    fn Manifest(&self) -> DriverManifest {
        NativeApi::Manifest(self)
    }
    fn ImplementationDigest(&self) -> String {
        T::ImplementationDigest.to_owned()
    }
    fn NativeFormats(&self) -> &'static [&'static str] {
        std::slice::from_ref(&T::Format)
    }
    fn ValidateInstance(&self, Instance: &BackendInstance) -> Result<()> {
        NativeApi::ValidateInstance(self, Instance)
    }
    fn ValidateBinding(&self, Instance: &BackendInstance, Binding: &ModelBinding) -> Result<()> {
        super::Media::ValidateBinding(Binding, T::Media)?;
        let Tools: Vec<_> = self
            .NamedTools(Instance, Binding)?
            .into_iter()
            .map(NamedTool)
            .collect();
        // Every value a control can take must compile into a request the
        // driver accepts; the defaults are the first value set.
        let Declarations = Binding
            .Recipe
            .as_ref()
            .and_then(|Recipe| Recipe.Controls.as_ref());
        let Variants = match Declarations {
            Some(Declarations) => ArmillaryServerPorts::ModelControls::Variants(Declarations),
            None => vec![ControlValues::new()],
        };
        for Values in &Variants {
            self.Prepare(
                Instance,
                Binding,
                Some(Values),
                &Tools,
                Binding.MaxOutputTokens,
                None,
            )
            .map_err(|Fault| Fault.Param("Controls", serde_json::json!(Values)))?;
        }
        Ok(())
    }
    fn PreviewRequest(
        &self,
        Context: &InferenceContext<'_>,
        Tools: &[ToolSpec],
        Remaining: u64,
    ) -> Result<EffectiveRequest> {
        SchemaConstraints(self, Some(Context))?;
        self.Prepare(
            Context.Instance,
            Context.Binding,
            Context.Controls,
            Tools,
            Remaining,
            Some(Context),
        )
    }
    fn Preflight(
        &self,
        Context: &InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
    ) -> Result<ModelRequestCheck> {
        self.ValidateHistory(Context, Messages)?;
        SchemaConstraints(self, Some(Context))?;
        let Request = self.Prepare(
            Context.Instance,
            Context.Binding,
            Context.Controls,
            Tools,
            Remaining,
            Some(Context),
        )?;
        // Exact envelopes are content-addressed; their verified hashes form part of
        // the preparation identity without performing storage I/O under admission.
        Ok(ModelRequestCheck {
            RequestedTier: crate::Usage::Tier(&Request.Body),
            SequenceOutputTokens: Request.Evidence["OutputBudget"]["Sequence"].as_u64(),
            Digest: ArmillaryServerPorts::StableJson::Digest(
                &json!({"body":Request.Body,"history":Messages,"prefix":History::Prefix(Context, Messages)?,"options":{"headers":Request.Headers,"query":Request.Query}}),
            ),
            OutputTokens: Output(&Request),
        })
    }
    /// A measurement is not an inference request and consumes no tokens.
    fn MeasurementUsage(&self) -> GatewayUsage {
        serde_json::from_value(json!({"Quantities":[{"Metric":"Input","Unit":"Token","Quantity":"0","Provenance":"Reported"},{"Metric":"Output","Unit":"Token","Quantity":"0","Provenance":"Reported"}],"Raw":{"Source":"Driver","Operation":"ContextMeasurement","InferenceRequests":0}})).expect("measurement usage")
    }
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
        NativeApi::ValidateInstance(self, Instance)?;
        NativeApi::Probe(self, Instance).await
    }
    async fn Measure(
        &self,
        Context: &InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
    ) -> Result<ContextMeasurement> {
        let Sizing = InferenceContext {
            Measuring: true,
            ..*Context
        };
        let Request = Encoded(self, &Sizing, Messages, Tools, Remaining).await?;
        NativeApi::Measure(self, &Sizing, &Request).await
    }
    async fn InferResult(
        &self,
        Context: &InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
        Sink: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        let Request = Encoded(self, Context, Messages, Tools, Remaining).await?;
        let Measured = NativeApi::Measure(self, Context, &Request).await?;
        Sink.Emit("Extension.Context.Measured", json!(Measured))
            .await?;
        ArmillaryServerPorts::Context::RequireFit(&Measured)?;
        self.Send(Context, Request, Sink).await
    }
    async fn InferResultMeasured(
        &self,
        Context: &InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
        Sink: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        let Request = Encoded(self, Context, Messages, Tools, Remaining).await?;
        self.Send(Context, Request, Sink).await
    }
    async fn Infer(
        &self,
        Context: &InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
        Sink: &dyn EventSink,
    ) -> Result<ModelOutput> {
        self.SingleMessage(Context)?;
        self.InferResult(Context, Messages, Tools, Remaining, Sink)
            .await?
            .IntoMessage()
    }
    async fn InferMeasured(
        &self,
        Context: &InferenceContext<'_>,
        Messages: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
        Sink: &dyn EventSink,
    ) -> Result<ModelOutput> {
        self.SingleMessage(Context)?;
        self.InferResultMeasured(Context, Messages, Tools, Remaining, Sink)
            .await?
            .IntoMessage()
    }
    async fn RetrieveOperation(
        &self,
        Context: &InferenceContext<'_>,
        Operation: &ModelOperationResult,
        Tools: &[ToolSpec],
        Remaining: u64,
        Events: &dyn EventSink,
    ) -> Result<RemoteOperationResult> {
        self.Operation(Context, Operation, Tools, Remaining, Events, false)
            .await
    }
    async fn CancelOperation(
        &self,
        Context: &InferenceContext<'_>,
        Operation: &ModelOperationResult,
        Tools: &[ToolSpec],
        Remaining: u64,
        Events: &dyn EventSink,
    ) -> Result<RemoteOperationResult> {
        self.Operation(Context, Operation, Tools, Remaining, Events, true)
            .await
    }
}

/// The body of one response as it arrives. Every wait is cancellable and
/// bounded by the idle limit, the total is bounded by `MaxBytes`, and a
/// broken connection is always `model.transport`.
pub(super) struct Wire<'a> {
    Context: &'a InferenceContext<'a>,
    Response: reqwest::Response,
    Read: usize,
}
impl<'a> Wire<'a> {
    pub fn New(Context: &'a InferenceContext<'a>, Response: reqwest::Response) -> Self {
        Self {
            Context,
            Response,
            Read: 0,
        }
    }
    /// The next piece, or `None` when the peer has ended the body.
    pub async fn Next(&mut self) -> Result<Option<impl AsRef<[u8]> + use<>>> {
        let Idle = Idle(self.Context)?;
        let Piece = tokio::select! {
            biased;
            _ = self.Context.Control.Cancel.cancelled() => return Err(Fault::Cancelled()),
            Next = tokio::time::timeout(Idle, self.Response.chunk()) => Next
                .map_err(|_| Fault::New("Model.IdleTimeout", "Native response stopped producing data"))?
                .map_err(|_| Fault::New("Model.Transport", "Native response was interrupted"))?,
        };
        if let Some(Piece) = &Piece {
            self.Read += Piece.len();
            if self.Read > MaxBytes {
                return Err(Error("Native response exceeds its byte limit"));
            }
        }
        Ok(Piece)
    }
    /// A complete body that is not a stream.
    pub async fn Text(mut self) -> Result<String> {
        let mut Bytes = Vec::new();
        while let Some(Piece) = self.Next().await? {
            Bytes.extend_from_slice(Piece.as_ref());
        }
        String::from_utf8(Bytes).map_err(|_| Error("Native response is not UTF-8"))
    }
}

/// Server-sent events of one response, read through `Wire`.
pub(super) struct Frames<'a> {
    Wire: Wire<'a>,
    Framing: Stream::Sse,
}
impl<'a> Frames<'a> {
    pub fn New(
        Context: &'a InferenceContext<'a>,
        Response: reqwest::Response,
        FrameLimit: usize,
    ) -> Self {
        Self {
            Wire: Wire::New(Context, Response),
            Framing: Stream::Sse::WithLimit(FrameLimit),
        }
    }
    /// Complete events of the next piece, or `None` at the end of the body.
    pub async fn Next(&mut self) -> Result<Option<Vec<NativeStreamEvent>>> {
        match self.Wire.Next().await? {
            Some(Piece) => self.Framing.Push(Piece.as_ref()).map(Some),
            None => Ok(None),
        }
    }
    /// The body ended between events, not inside one.
    pub fn Finish(&self) -> Result<()> {
        self.Framing.Finish()
    }
}

/// The output-schema constraints of an inference, or a refusal when the
/// inference states a schema this API cannot express.
pub(super) fn SchemaConstraints<T: NativeApi + ?Sized>(
    Api: &T,
    Context: Option<&InferenceContext<'_>>,
) -> Result<Vec<(&'static str, Value)>> {
    let Some(Schema) = Context.and_then(|Context| Context.OutputSchema()) else {
        return Ok(Vec::new());
    };
    Api.OutputSchema(Schema).ok_or_else(|| {
        Fault::New(
            "Call.InputUnsupported",
            "The model does not accept an output schema",
        )
        .Param("Input", "OutputSchema")
    })
}
