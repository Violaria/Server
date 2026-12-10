//! Responses owns input/output items; Chat Completions is not its wire model.
use super::*;
use crate::{
    parameters::ParameterPlan,
    recipes::{FieldConstraint, OutputBudget},
};
use armillaryCore::modelControls::ControlValues;
use armillaryCore::{
    ModelOutcome, ModelOutput, ToolSpec, gateway::operations::RemoteOperationResult,
    native::NativeResponses,
};
use armillaryProtocol::{Message, ModelBinding, ModelOperationResult};
use async_trait::async_trait;
use std::{collections::BTreeSet, sync::Arc};

pub(super) const FORMAT: &str = "openai.responses";
/// The Responses API follows the OpenAI error codes guide.
pub(super) const REFUSALS: &[u16] = crate::transport::OPENAI_REFUSALS;

pub struct ResponsesDriver {
    pub transport: Arc<HttpTransport>,
    pub responses: Arc<NativeResponses>,
}
pub(super) fn assemble(parameterPlan: ParameterPlan) -> Result<crate::parameters::ParameterLayer> {
    let mut fields = json!({});
    let mut consumed = BTreeSet::new();
    for (name, value) in &parameterPlan.adapterParameters {
        match name.as_str() {
            "include" => fields["include"] = value.clone(),
            "compact_threshold" => {
                fields["context_management"] =
                    json!([{"type":"compaction","compact_threshold":value}])
            }
            _ => continue,
        }
        consumed.insert(name.clone());
    }
    parameterPlan.finish(&consumed, fields, vec![])
}
fn toolDefinitions(tools: &[ToolSpec]) -> Value {
    // Responses defaults to strict schemas. Existing Runtime tools intentionally
    // allow optional arguments; declare non-strict instead of rewriting schemas.
    json!(tools.iter().map(|tool| json!({"type":"function","name":tool.name,"description":tool.description,"parameters":tool.inputSchema,"strict":false})).collect::<Vec<_>>())
}
/// A message as Responses input items. Media a user attached go first, in one
/// user item; a medium this request does not send, and provider activity from
/// another model, become text.
fn neutral(message: &Message, media: &media::Media) -> Result<Vec<Value>> {
    let (mut attached, mut items) = (vec![], vec![]);
    for block in &message.blocks {
        match block.kind.as_str() {
            "text" => {
                if !["user", "assistant", "system", "developer"].contains(&message.role.as_str()) {
                    return Err(error("Text is not valid in this Responses role"));
                }
                items.push(json!({"role":message.role,"content":block.text.as_deref().ok_or_else(||error("Missing text"))?}));
            }
            "artifact"
                if message
                    .native
                    .as_ref()
                    .is_some_and(|native| native.replay == "projection") =>
            {
                // Summaries receive a descriptor, never base64 or invented visual content.
                let artifact = block
                    .artifact
                    .as_ref()
                    .ok_or_else(|| error("Missing artifact descriptor"))?;
                items.push(json!({"role":message.role,"content":armillaryCore::stableJson::toString(&json!({"artifact":artifact})).expect("JSON")}));
            }
            "artifact" if message.role == "user" => {
                let reference = block
                    .artifact
                    .as_ref()
                    .ok_or_else(|| error("Missing artifact"))?;
                match inputPart(reference, media) {
                    Some(part) => attached.push(part),
                    None => {
                        items.push(json!({"role":"user","content":media::descriptor(reference)}))
                    }
                }
            }
            "nativeTool" if message.role == "assistant" => {
                let activity = block
                    .nativeTool
                    .as_ref()
                    .ok_or_else(|| error("Missing provider tool activity"))?;
                items.push(json!({"role":"assistant","content":media::activityText(activity)}));
            }
            // Neutral projections must never fabricate signed reasoning items.
            "reasoning" => {}
            "toolCall" if message.role == "assistant" => {
                let call = block
                    .toolCall
                    .as_ref()
                    .ok_or_else(|| error("Missing function call"))?;
                items.push(json!({"type":"function_call","call_id":call.id,"name":call.name,"arguments":armillaryCore::stableJson::toString(&call.arguments).expect("JSON")}));
            }
            "toolResult" if message.role == "tool" => {
                let result = block
                    .toolResult
                    .as_ref()
                    .ok_or_else(|| error("Missing function result"))?;
                let text = armillaryCore::stableJson::toString(&result.content).expect("JSON");
                let images = media.toolImages(&result.artifacts);
                let output = if images.is_empty() {
                    json!(text)
                } else {
                    let mut parts = vec![json!({"type":"input_text","text":text})];
                    parts.extend(
                        images
                            .into_iter()
                            .filter_map(|reference| inputPart(reference, media)),
                    );
                    json!(parts)
                };
                items.push(
                    json!({"type":"function_call_output","call_id":result.callId,"output":output}),
                );
            }
            _ => {
                return Err(Fault::new(
                    "model.profileUnsupported",
                    "Content requires another Responses profile",
                ));
            }
        }
    }
    if !attached.is_empty() {
        items.insert(0, json!({"role":"user","content":attached}));
    }
    Ok(items)
}
/// An image or PDF input part, when this request sends the medium.
fn inputPart(reference: &armillaryProtocol::ArtifactRef, media: &media::Media) -> Option<Value> {
    let url = media.dataUrl(reference)?;
    Some(if reference.mediaType == "application/pdf" {
        json!({"type":"input_file","filename":format!("{}.pdf", reference.id),"file_data":url})
    } else {
        json!({"type":"input_image","image_url":url})
    })
}
pub(super) fn validateResponsesHistory(
    format: &str,
    context: &InferenceContext<'_>,
    messages: &[Message],
) -> Result<()> {
    for message in messages {
        if !armillaryCore::native::validateReplay(context, message, format)? {
            neutral(message, &media::Media::default())?;
        }
    }
    Ok(())
}
#[async_trait]
impl NativeApi for ResponsesDriver {
    fn outputSchema(&self, schema: &Value) -> Option<Vec<(&'static str, Value)>> {
        Some(vec![(
            "/text/format",
            json!({"type":"json_schema","name":"output","schema":schema}),
        )])
    }
    const ID: &'static str = "OpenAI";
    const FAMILY: &'static str = "openai";
    /// Cached prefixes are evicted after five to ten idle minutes.
    const PROMPT_CACHE_SECONDS: Option<u64> = Some(300);
    const IMPLEMENTATION_DIGEST: &'static str =
        "8dada8a0fe6d3d2d70b3734ed51057b2f315d97e38b578ae53f4fde20bfdda4c";
    const FORMAT: &'static str = FORMAT;
    const PROTOCOL: &'static str = "responses";
    const REFUSALS: &'static [u16] = REFUSALS;
    const PROFILES: &'static [&'static str] = &["nativeTools", "media", "background"];
    const MEDIA: &'static [&'static str] = &["imageInput", "documentInput"];
    fn transport(&self) -> &HttpTransport {
        &self.transport
    }
    fn responses(&self) -> &NativeResponses {
        &self.responses
    }
    fn namedTools(
        &self,
        instance: &BackendInstance,
        binding: &ModelBinding,
    ) -> Result<Vec<String>> {
        let resolved =
            crate::recipes::resolve(&self.manifest(), instance, binding, None, assemble)?;
        Ok(resolved.parameters["tool_choice"]["name"]
            .as_str()
            .map(str::to_owned)
            .into_iter()
            .collect())
    }
    fn prepare(
        &self,
        instance: &BackendInstance,
        binding: &ModelBinding,
        controls: Option<&ControlValues>,
        tools: &[ToolSpec],
        remaining: u64,
        context: Option<&InferenceContext<'_>>,
    ) -> Result<EffectiveRequest> {
        prepare(
            self,
            instance,
            binding,
            controls,
            tools,
            remaining,
            context,
            vec![],
        )
    }
    fn validateHistory(&self, context: &InferenceContext<'_>, messages: &[Message]) -> Result<()> {
        validateResponsesHistory(FORMAT, context, messages)
    }
    async fn encode(
        &self,
        context: &InferenceContext<'_>,
        messages: &[Message],
        request: &mut EffectiveRequest,
    ) -> Result<()> {
        encode(self, context, messages, request).await
    }
    /// `responses/input_tokens` with the fields it accepts.
    async fn measure(
        &self,
        context: &InferenceContext<'_>,
        request: &EffectiveRequest,
    ) -> Result<armillaryProtocol::ContextMeasurement> {
        let body = fields(
            &request.body,
            &[
                "model",
                "input",
                "instructions",
                "tools",
                "tool_choice",
                "reasoning",
                "text",
                "truncation",
                "previous_response_id",
                "conversation",
            ],
        );
        let endpoint = crate::apiUrl(&context.instance.endpoint, "responses/input_tokens");
        let count = providerCount(
            &self.transport,
            context,
            &endpoint,
            request,
            Value::Object(body),
            None,
            "/input_tokens",
        )
        .await;
        counted(context, request, count)
    }
    async fn send(
        &self,
        context: &InferenceContext<'_>,
        request: EffectiveRequest,
        sink: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        if request.body["background"] == true {
            return self.createBackground(context, request, sink).await;
        }
        send(
            self,
            context,
            &crate::apiUrl(&context.instance.endpoint, "responses"),
            request,
            sink,
        )
        .await
    }
    async fn probe(&self, instance: &BackendInstance) -> Result<Value> {
        self.transport.probe(instance).await
    }
    async fn operation(
        &self,
        context: &InferenceContext<'_>,
        operation: &ModelOperationResult,
        tools: &[ToolSpec],
        remaining: u64,
        events: &dyn EventSink,
        cancel: bool,
    ) -> Result<RemoteOperationResult> {
        self.operationRequest(context, operation, tools, remaining, events, cancel)
            .await
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn prepare<T: NativeApi>(
    api: &T,
    instance: &BackendInstance,
    binding: &ModelBinding,
    controls: Option<&ControlValues>,
    tools: &[ToolSpec],
    remaining: u64,
    context: Option<&InferenceContext<'_>>,
    extraConstraints: Vec<FieldConstraint<'_>>,
) -> Result<EffectiveRequest> {
    api.validateInstance(instance)?;
    let mut resolved =
        crate::recipes::resolve(&api.manifest(), instance, binding, controls, assemble)?;
    let hosted =
        super::responsesTools::declarations(binding, controls, &mut resolved.parameters, context)?;
    let background = binding
        .recipe
        .as_ref()
        .is_some_and(|recipe| recipe.profile == "background");
    if background
        && resolved
            .query
            .iter()
            .any(|query| matches!(query.name.as_str(), "stream" | "starting_after"))
    {
        return Err(Fault::new(
            "model.parameterOwned",
            "Background stream cursor and mode belong to the Runtime",
        ));
    }
    let parameters = &resolved.parameters;
    for field in [
        "model",
        "input",
        "tools",
        "instructions",
        "prompt",
        "conversation",
        "previous_response_id",
    ] {
        if parameters.get(field).is_some() {
            return Err(Fault::new(
                "model.parameterOwned",
                "Responses history, prompts, identity and tools belong to the Runtime",
            )
            .param("path", field));
        }
    }
    if parameters
        .get("stream")
        .is_some_and(|value| !value.is_boolean())
    {
        return Err(Fault::new("model.parameter", "stream must be boolean"));
    }
    if let Some(choice) = parameters.get("tool_choice") {
        let valid = match choice {
            Value::String(value) => ["auto", "none", "required"].contains(&value.as_str()),
            Value::Object(_) if choice["type"] == "function" => choice["name"]
                .as_str()
                .is_some_and(|name| tools.iter().any(|tool| tool.name == name)),
            Value::Object(_) => choice["type"]
                .as_str()
                .is_some_and(|kind| hosted.iter().any(|tool| tool["type"] == kind)),
            _ => false,
        };
        if !valid {
            return Err(Fault::new(
                "model.toolAuthority",
                "Responses tool choice is outside the supplied tools",
            ));
        }
    }
    let stream = streamParameter(parameters);
    let mut definitions = toolDefinitions(tools).as_array().expect("array").clone();
    definitions.extend(hosted);
    let mut constraints = vec![FieldConstraint {
        pointer: "/stream",
        value: stream,
    }];
    if T::PROFILES.contains(&"background") {
        constraints.push(FieldConstraint {
            pointer: "/background",
            value: json!(background),
        });
    } else if parameters.get("background").is_some() {
        return Err(Fault::new(
            "model.profileUnsupported",
            "Background execution is unsupported",
        ));
    }
    constraints.extend(extraConstraints);
    let schema = schemaConstraints(api, context)?;
    for (pointer, value) in &schema {
        constraints.push(FieldConstraint {
            pointer,
            value: value.clone(),
        });
    }
    let request = resolved.finish(
        json!({"model":binding.providerModel,"input":[],"tools":definitions}),
        &constraints,
        OutputBudget {
            pointer: "/max_output_tokens",
            maximum: binding.maxOutputTokens,
            remaining,
        },
    )?;
    if !request.betas.is_empty() {
        return Err(Fault::new(
            "model.parameter",
            "Unexpected Responses beta requirements",
        ));
    }
    Ok(request)
}
pub(super) async fn encode<T: NativeApi>(
    api: &T,
    context: &InferenceContext<'_>,
    messages: &[Message],
    request: &mut EffectiveRequest,
) -> Result<()> {
    let media = media::Media::load(context, api.responses(), messages, T::MEDIA, true).await?;
    let mut items = history::prefix(context)?;
    for message in messages {
        if let Some(payload) = api.responses().replay(context, message, T::FORMAT).await? {
            let output = payload.continuation["output"]
                .as_array()
                .ok_or_else(|| error("Responses continuation has no output items"))?;
            items.extend(output.iter().cloned());
        } else {
            items.extend(neutral(message, &media)?);
        }
    }
    request.body["input"] = json!(items);
    Ok(())
}
pub(super) async fn send<T: NativeApi>(
    api: &T,
    context: &InferenceContext<'_>,
    endpoint: &str,
    request: EffectiveRequest,
    sink: &dyn EventSink,
) -> Result<ModelOutcome> {
    sink.emit("extension.model.request", request.evidence.clone())
        .await?;
    let streaming = request.body["stream"] == true;
    let wait = inferenceWait(streaming, &request);
    let response = super::request(api.transport(), context, endpoint, &request, wait).await?;
    if !response.status().is_success() {
        return Err(api.responseError(response).await);
    }
    let mut parser = super::responsesStream::Responses::new(&request.body["tools"]);
    if streaming {
        let mut frames = Frames::new(context, response, parser.frameLimit());
        while !parser.done() {
            let Some(events) = frames.next().await? else {
                break;
            };
            for event in events {
                // Some providers (ModelArk) close the stream with `data: [DONE]`
                // after `response.completed`; it can share a frame with the terminal event.
                if parser.done() && event.data == "[DONE]" {
                    continue;
                }
                parser.event(event, sink).await?;
            }
        }
    } else {
        parser
            .response(Wire::new(context, response).text().await?, sink)
            .await?;
    }
    let (mut message, outputTokens, payload) = parser.finish()?;
    super::responsesTools::publishMedia(api.responses(), context, &mut message, &payload).await?;
    let message = api
        .responses()
        .capture(context, message, T::FORMAT, &payload)
        .await?;
    Ok(ModelOutput {
        message,
        outputTokens,
    }
    .into())
}
