//! The Chat Completions wire that several APIs speak. Each API still owns its
//! parameters, endpoint, usage fields and refusals; this is only the exchange.
use super::*;
use ArmillaryCore::{ModelOutcome, ModelOutput, ToolSpec};
use ArmillaryProtocol::{GatewayUsage, Message};

pub(super) fn authority(parameters: &Value, tools: &[ToolSpec]) -> Result<()> {
    for field in ["model", "messages", "tools"] {
        if parameters.get(field).is_some() {
            return Err(Fault::new(
                "model.parameterOwned",
                "Identity, history and tools belong to the Runtime",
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
            Value::Object(_) if choice["type"] == "function" => choice["function"]["name"]
                .as_str()
                .is_some_and(|name| tools.iter().any(|tool| tool.name == name)),
            _ => false,
        };
        if !valid {
            return Err(Fault::new(
                "model.toolAuthority",
                "Named tool choice is outside supplied tools",
            ));
        }
    }
    Ok(())
}
/// Tool a binding's own `tool_choice` names in the Chat Completions form.
pub(super) fn namedTools<T: NativeApi>(
    api: &T,
    instance: &BackendInstance,
    binding: &ArmillaryProtocol::ModelBinding,
) -> Result<Vec<String>> {
    let resolved = crate::Recipes::resolve(&api.manifest(), instance, binding, None, |plan| {
        plan.finish(&Default::default(), json!({}), vec![])
    })?;
    Ok(resolved.parameters["tool_choice"]["function"]["name"]
        .as_str()
        .map(str::to_owned)
        .into_iter()
        .collect())
}

/// Resolve a Recipe whose identity, history and tools stay with the Runtime.
pub(super) fn resolved<T: NativeApi>(
    api: &T,
    instance: &BackendInstance,
    binding: &ArmillaryProtocol::ModelBinding,
    controls: Option<&ArmillaryCore::ModelControls::ControlValues>,
    tools: &[ToolSpec],
) -> Result<crate::Recipes::ResolvedRecipe> {
    Ok(resolvedHosted(api, instance, binding, controls, tools, None)?.0)
}

/// Resolve a Recipe that may declare provider tools: they are taken out of the
/// parameters and returned for the request, after their grants are checked.
pub(super) fn resolvedHosted<T: NativeApi>(
    api: &T,
    instance: &BackendInstance,
    binding: &ArmillaryProtocol::ModelBinding,
    controls: Option<&ArmillaryCore::ModelControls::ControlValues>,
    tools: &[ToolSpec],
    hosted: Option<(Option<&InferenceContext<'_>>, fn(&Value) -> Option<String>)>,
) -> Result<(crate::Recipes::ResolvedRecipe, Vec<Value>)> {
    api.validateInstance(instance)?;
    let mut resolved =
        crate::Recipes::resolve(&api.manifest(), instance, binding, controls, |plan| {
            plan.finish(&Default::default(), json!({}), vec![])
        })?;
    let declared = match hosted {
        Some((context, name)) => HostedTools::declarations(
            &mut resolved.parameters,
            binding,
            controls,
            context,
            T::ID,
            name,
        )?,
        None => vec![],
    };
    authority(&resolved.parameters, tools)?;
    if !resolved.betas.is_empty() {
        return Err(Fault::new(
            "model.parameter",
            "Unexpected native beta requirements",
        ));
    }
    Ok((resolved, declared))
}

/// Write history into `messages`.
pub(super) async fn encode<T: NativeApi>(
    api: &T,
    context: &InferenceContext<'_>,
    messages: &[Message],
    wire: &History::ChatWire,
    request: &mut EffectiveRequest,
) -> Result<()> {
    request.body["messages"] = json!(
        History::encode(
            context,
            messages,
            api.responses(),
            T::FORMAT,
            wire,
            T::MEDIA
        )
        .await?
    );
    Ok(())
}

/// Read one accepted response, streamed or complete, into `parser`.
pub(super) async fn read(
    context: &InferenceContext<'_>,
    response: reqwest::Response,
    streaming: bool,
    parser: &mut Stream::Chat,
    sink: &dyn EventSink,
) -> Result<()> {
    if !streaming {
        return parser
            .response(Wire::new(context, response).text().await?, sink)
            .await;
    }
    let mut frames = Frames::new(context, response, MAX_FRAME);
    while !parser.done {
        let Some(events) = frames.next().await? else {
            break;
        };
        for event in events {
            parser.event(event, sink).await?;
        }
    }
    if !parser.done {
        return Err(error("Native stream ended without its completion marker"));
    }
    Ok(())
}

/// Dispatch a prepared request and return its single assistant message.
pub(super) async fn send<T: NativeApi>(
    api: &T,
    context: &InferenceContext<'_>,
    url: &str,
    request: &EffectiveRequest,
    usage: fn(&Value) -> GatewayUsage,
    wire: &'static History::ChatWire,
    sink: &dyn EventSink,
) -> Result<ModelOutcome> {
    let response = dispatch(api, context, url, request, sink).await?;
    let mut parser =
        Stream::Chat::new(context.binding, wire).forcing(Stream::namedChoice(&request.body));
    parser.usageMapper = usage;
    read(
        context,
        response,
        request.body["stream"] == true,
        &mut parser,
        sink,
    )
    .await?;
    let (message, outputTokens, payload) = parser.finish()?;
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

/// Publish the request evidence, send it and accept only a success status.
pub(super) async fn dispatch<T: NativeApi>(
    api: &T,
    context: &InferenceContext<'_>,
    url: &str,
    request: &EffectiveRequest,
    sink: &dyn EventSink,
) -> Result<reqwest::Response> {
    sink.emit("extension.model.request", request.evidence.clone())
        .await?;
    let wait = inferenceWait(request.body["stream"] == true, request);
    let response = super::request(api.transport(), context, url, request, wait).await?;
    if !response.status().is_success() {
        return Err(crate::Transport::responseFailure(
            &response,
            T::REFUSALS,
            "model.http",
            "Native chat endpoint rejected the request",
        ));
    }
    Ok(response)
}
