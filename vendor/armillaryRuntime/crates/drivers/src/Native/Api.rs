//! One provider API is one `NativeApi`. Everything a provider does not decide
//! is written once here: preflight, measurement, the inference sequence, usage
//! of a measurement, and how response bytes are read off the wire.
use super::*;
use crate::ModelDriver;
use ArmillaryCore::ModelControls::ControlValues;
use ArmillaryCore::{
    ModelOutcome, ModelOutput, ToolSpec,
    Gateway::{Dispatch::ModelRequestCheck, Operations::RemoteOperationResult},
    Native::NativeResponses,
};
use ArmillaryProtocol::{
    ContextMeasurement, GatewayUsage, Message, ModelBinding, ModelOperationResult,
    NativeStreamEvent,
};
use async_trait::async_trait;

/// What one provider decides about its own API. Native parameters stay in
/// `prepare`; nothing here is an intersection of protocols.
#[async_trait]
pub trait NativeApi: Send + Sync + 'static {
    const ID: &'static str;
    /// Server family: drivers of one family share the instance's endpoint and credential.
    const FAMILY: &'static str;
    /// A provider advances this identity when its request semantics change.
    const IMPLEMENTATION_DIGEST: &'static str;
    const VERSION: &'static str = "1.0.0";
    /// Continuation format this API writes and can replay exactly.
    const FORMAT: &'static str;
    const PROTOCOL: &'static str;
    /// Statuses with which this provider documents that it did not run the request.
    const REFUSALS: &'static [u16];
    /// Context meters an instance of this API may select.
    const METERS: &'static [&'static str] = &["utf8Estimate"];
    /// Execution profiles implemented beyond `agent`.
    const PROFILES: &'static [&'static str] = &[];
    /// Media this API sends to a model whose binding declares them.
    const MEDIA: &'static [&'static str] = &[];
    /// How long the provider keeps an unused prompt cache, when it publishes one.
    const PROMPT_CACHE_SECONDS: Option<u64> = None;

    fn transport(&self) -> &HttpTransport;
    fn responses(&self) -> &NativeResponses;

    fn manifest(&self) -> DriverManifest {
        let mut manifest = manifest(
            Self::ID,
            Self::FAMILY,
            Self::PROTOCOL,
            Self::VERSION,
            Self::METERS,
            Self::PROFILES,
            Self::MEDIA,
        );
        manifest.promptCacheSeconds = Self::PROMPT_CACHE_SECONDS;
        manifest
    }
    fn validateInstance(&self, instance: &BackendInstance) -> Result<()> {
        validateInstance(self.transport(), instance, Self::ID, Self::METERS)
    }
    /// The native fields that require output to satisfy `schema`, written as
    /// Runtime constraints; nothing when this API has no structured output.
    fn outputSchema(&self, _schema: &Value) -> Option<Vec<(&'static str, Value)>> {
        None
    }
    /// Tools a binding's own tool choice names; they must exist for it to be valid.
    fn namedTools(
        &self,
        _instance: &BackendInstance,
        _binding: &ModelBinding,
    ) -> Result<Vec<String>> {
        Ok(vec![])
    }
    /// Compile the native request without history. `context` is absent when a
    /// binding is validated outside any Session.
    fn prepare(
        &self,
        instance: &BackendInstance,
        binding: &ModelBinding,
        controls: Option<&ControlValues>,
        tools: &[ToolSpec],
        remaining: u64,
        context: Option<&InferenceContext<'_>>,
    ) -> Result<EffectiveRequest>;
    /// Pure check that every message can be written in this API's history form.
    fn validateHistory(&self, context: &InferenceContext<'_>, messages: &[Message]) -> Result<()>;
    /// Write validated history into the prepared request.
    async fn encode(
        &self,
        context: &InferenceContext<'_>,
        messages: &[Message],
        request: &mut EffectiveRequest,
    ) -> Result<()>;
    async fn measure(
        &self,
        context: &InferenceContext<'_>,
        request: &EffectiveRequest,
    ) -> Result<ContextMeasurement> {
        estimate(context, request, output(request))
    }
    /// Whether this request can end in the single-message result.
    fn singleMessage(&self, _context: &InferenceContext<'_>) -> Result<()> {
        Ok(())
    }
    async fn send(
        &self,
        context: &InferenceContext<'_>,
        request: EffectiveRequest,
        sink: &dyn EventSink,
    ) -> Result<ModelOutcome>;
    async fn responseError(&self, response: reqwest::Response) -> Fault {
        crate::Transport::responseFailure(
            &response,
            Self::REFUSALS,
            "model.http",
            "Responses endpoint rejected the request",
        )
    }
    async fn probe(&self, instance: &BackendInstance) -> Result<Value>;
    /// Retrieve or cancel a remote operation this API created.
    async fn operation(
        &self,
        _context: &InferenceContext<'_>,
        _operation: &ModelOperationResult,
        _tools: &[ToolSpec],
        _remaining: u64,
        _events: &dyn EventSink,
        _cancel: bool,
    ) -> Result<RemoteOperationResult> {
        Err(Fault::new(
            "model.operationUnsupported",
            "Driver has no remote inference operations",
        ))
    }
}

/// Output tokens the prepared request may produce in total.
pub(super) fn output(request: &EffectiveRequest) -> u64 {
    request.evidence["outputBudget"]["effective"]
        .as_u64()
        .expect("resolved output budget")
}

fn namedTool(name: String) -> ToolSpec {
    ToolSpec {
        attributes: ArmillaryCore::ToolAttributePolicy::plain(&name),
        name,
        description: String::new(),
        inputSchema: json!({}),
        outputSchema: json!({}),
        sideEffect: ArmillaryProtocol::SideEffect::None,
        implementationDigest: String::new(),
    }
}

async fn encoded<T: NativeApi>(
    api: &T,
    context: &InferenceContext<'_>,
    messages: &[Message],
    tools: &[ToolSpec],
    remaining: u64,
) -> Result<EffectiveRequest> {
    api.validateHistory(context, messages)?;
    schemaConstraints(api, Some(context))?;
    let mut request = api.prepare(
        context.instance,
        context.binding,
        context.controls,
        tools,
        remaining,
        Some(context),
    )?;
    api.encode(context, messages, &mut request).await?;
    Ok(request)
}

#[async_trait]
impl<T: NativeApi> ModelDriver for T {
    fn acceptsOutputSchema(&self) -> bool {
        NativeApi::outputSchema(self, &json!({})).is_some()
    }
    fn manifest(&self) -> DriverManifest {
        NativeApi::manifest(self)
    }
    fn implementationDigest(&self) -> String {
        T::IMPLEMENTATION_DIGEST.to_owned()
    }
    fn nativeFormats(&self) -> &'static [&'static str] {
        std::slice::from_ref(&T::FORMAT)
    }
    fn validateInstance(&self, instance: &BackendInstance) -> Result<()> {
        NativeApi::validateInstance(self, instance)
    }
    fn validateBinding(&self, instance: &BackendInstance, binding: &ModelBinding) -> Result<()> {
        super::Media::validateBinding(binding, T::MEDIA)?;
        let tools: Vec<_> = self
            .namedTools(instance, binding)?
            .into_iter()
            .map(namedTool)
            .collect();
        // Every value a control can take must compile into a request the
        // driver accepts; the defaults are the first value set.
        let declarations = binding
            .recipe
            .as_ref()
            .and_then(|recipe| recipe.controls.as_ref());
        let variants = match declarations {
            Some(declarations) => ArmillaryCore::ModelControls::variants(declarations),
            None => vec![ControlValues::new()],
        };
        for values in &variants {
            self.prepare(
                instance,
                binding,
                Some(values),
                &tools,
                binding.maxOutputTokens,
                None,
            )
            .map_err(|fault| fault.param("controls", serde_json::json!(values)))?;
        }
        Ok(())
    }
    fn previewRequest(
        &self,
        context: &InferenceContext<'_>,
        tools: &[ToolSpec],
        remaining: u64,
    ) -> Result<EffectiveRequest> {
        schemaConstraints(self, Some(context))?;
        self.prepare(
            context.instance,
            context.binding,
            context.controls,
            tools,
            remaining,
            Some(context),
        )
    }
    fn preflight(
        &self,
        context: &InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
    ) -> Result<ModelRequestCheck> {
        self.validateHistory(context, messages)?;
        schemaConstraints(self, Some(context))?;
        let request = self.prepare(
            context.instance,
            context.binding,
            context.controls,
            tools,
            remaining,
            Some(context),
        )?;
        // Exact envelopes are content-addressed; their verified hashes form part of
        // the preparation identity without performing storage I/O under admission.
        Ok(ModelRequestCheck {
            sequenceOutputTokens: request.evidence["outputBudget"]["sequence"].as_u64(),
            digest: ArmillaryCore::StableJson::digest(
                &json!({"body":request.body,"history":messages,"prefix":History::prefix(context)?,"options":{"headers":request.headers,"query":request.query}}),
            ),
            outputTokens: output(&request),
        })
    }
    /// A measurement is not an inference request and consumes no tokens.
    fn measurementUsage(&self) -> GatewayUsage {
        serde_json::from_value(json!({"quantities":[{"metric":"input","unit":"token","quantity":"0","provenance":"reported"},{"metric":"output","unit":"token","quantity":"0","provenance":"reported"}],"raw":{"source":"driver","operation":"contextMeasurement","inferenceRequests":0}})).expect("measurement usage")
    }
    async fn probe(&self, instance: &BackendInstance) -> Result<Value> {
        NativeApi::validateInstance(self, instance)?;
        NativeApi::probe(self, instance).await
    }
    async fn measure(
        &self,
        context: &InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
    ) -> Result<ContextMeasurement> {
        let request = encoded(self, context, messages, tools, remaining).await?;
        NativeApi::measure(self, context, &request).await
    }
    async fn inferResult(
        &self,
        context: &InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
        sink: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        let request = encoded(self, context, messages, tools, remaining).await?;
        let measured = NativeApi::measure(self, context, &request).await?;
        sink.emit("extension.context.measured", json!(measured))
            .await?;
        ArmillaryCore::Context::requireFit(&measured)?;
        self.send(context, request, sink).await
    }
    async fn inferResultMeasured(
        &self,
        context: &InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
        sink: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        let request = encoded(self, context, messages, tools, remaining).await?;
        self.send(context, request, sink).await
    }
    async fn infer(
        &self,
        context: &InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
        sink: &dyn EventSink,
    ) -> Result<ModelOutput> {
        self.singleMessage(context)?;
        self.inferResult(context, messages, tools, remaining, sink)
            .await?
            .intoMessage()
    }
    async fn inferMeasured(
        &self,
        context: &InferenceContext<'_>,
        messages: &[Message],
        tools: &[ToolSpec],
        remaining: u64,
        sink: &dyn EventSink,
    ) -> Result<ModelOutput> {
        self.singleMessage(context)?;
        self.inferResultMeasured(context, messages, tools, remaining, sink)
            .await?
            .intoMessage()
    }
    async fn retrieveOperation(
        &self,
        context: &InferenceContext<'_>,
        operation: &ModelOperationResult,
        tools: &[ToolSpec],
        remaining: u64,
        events: &dyn EventSink,
    ) -> Result<RemoteOperationResult> {
        self.operation(context, operation, tools, remaining, events, false)
            .await
    }
    async fn cancelOperation(
        &self,
        context: &InferenceContext<'_>,
        operation: &ModelOperationResult,
        tools: &[ToolSpec],
        remaining: u64,
        events: &dyn EventSink,
    ) -> Result<RemoteOperationResult> {
        self.operation(context, operation, tools, remaining, events, true)
            .await
    }
}

/// The body of one response as it arrives. Every wait is cancellable and
/// bounded by the idle limit, the total is bounded by `MAX_BYTES`, and a
/// broken connection is always `model.transport`.
pub(super) struct Wire<'a> {
    context: &'a InferenceContext<'a>,
    response: reqwest::Response,
    read: usize,
}
impl<'a> Wire<'a> {
    pub fn new(context: &'a InferenceContext<'a>, response: reqwest::Response) -> Self {
        Self {
            context,
            response,
            read: 0,
        }
    }
    /// The next piece, or `None` when the peer has ended the body.
    pub async fn next(&mut self) -> Result<Option<impl AsRef<[u8]> + use<>>> {
        let idle = idle(self.context)?;
        let piece = tokio::select! {
            biased;
            _ = self.context.control.cancel.cancelled() => return Err(Fault::cancelled()),
            next = tokio::time::timeout(idle, self.response.chunk()) => next
                .map_err(|_| Fault::new("model.idleTimeout", "Native response stopped producing data"))?
                .map_err(|_| Fault::new("model.transport", "Native response was interrupted"))?,
        };
        if let Some(piece) = &piece {
            self.read += piece.len();
            if self.read > MAX_BYTES {
                return Err(error("Native response exceeds its byte limit"));
            }
        }
        Ok(piece)
    }
    /// A complete body that is not a stream.
    pub async fn text(mut self) -> Result<String> {
        let mut bytes = Vec::new();
        while let Some(piece) = self.next().await? {
            bytes.extend_from_slice(piece.as_ref());
        }
        String::from_utf8(bytes).map_err(|_| error("Native response is not UTF-8"))
    }
}

/// Server-sent events of one response, read through `Wire`.
pub(super) struct Frames<'a> {
    wire: Wire<'a>,
    framing: Stream::Sse,
}
impl<'a> Frames<'a> {
    pub fn new(
        context: &'a InferenceContext<'a>,
        response: reqwest::Response,
        frameLimit: usize,
    ) -> Self {
        Self {
            wire: Wire::new(context, response),
            framing: Stream::Sse::withLimit(frameLimit),
        }
    }
    /// Complete events of the next piece, or `None` at the end of the body.
    pub async fn next(&mut self) -> Result<Option<Vec<NativeStreamEvent>>> {
        match self.wire.next().await? {
            Some(piece) => self.framing.push(piece.as_ref()).map(Some),
            None => Ok(None),
        }
    }
    /// The body ended between events, not inside one.
    pub fn finish(&self) -> Result<()> {
        self.framing.finish()
    }
}

/// The output-schema constraints of an inference, or a refusal when the
/// inference states a schema this API cannot express.
pub(super) fn schemaConstraints<T: NativeApi + ?Sized>(
    api: &T,
    context: Option<&InferenceContext<'_>>,
) -> Result<Vec<(&'static str, Value)>> {
    let Some(schema) = context.and_then(|context| context.outputSchema()) else {
        return Ok(Vec::new());
    };
    api.outputSchema(schema).ok_or_else(|| {
        Fault::new(
            "call.inputUnsupported",
            "The model does not accept an output schema",
        )
        .param("input", "outputSchema")
    })
}
