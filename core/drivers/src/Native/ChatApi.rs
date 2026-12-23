//! The Chat Completions wire that several APIs speak. Each API still owns its
//! parameters, endpoint, usage fields and refusals; this is only the exchange.
use super::*;
use ArmillaryProtocol::{GatewayUsage, Message};
use ArmillaryServerPorts::{ModelOutcome, ModelOutput, ToolSpec};

pub(super) fn Authority(Parameters: &Value, Tools: &[ToolSpec]) -> Result<()> {
    for Field in ["model", "messages", "tools"] {
        if Parameters.get(Field).is_some() {
            return Err(Fault::New(
                "Model.ParameterOwned",
                "Identity, history and tools belong to the Runtime",
            )
            .Param("Path", Field));
        }
    }
    if Parameters
        .get("stream")
        .is_some_and(|Value| !Value.is_boolean())
    {
        return Err(Fault::New("Model.Parameter", "stream must be boolean"));
    }
    if let Some(Choice) = Parameters.get("tool_choice") {
        let Valid = match Choice {
            Value::String(Value) => ["auto", "none", "required"].contains(&Value.as_str()),
            Value::Object(_) if Choice["type"] == "function" => Choice["function"]["name"]
                .as_str()
                .is_some_and(|Name| Tools.iter().any(|Tool| Tool.Name == Name)),
            _ => false,
        };
        if !Valid {
            return Err(Fault::New(
                "Model.ToolAuthority",
                "Named tool choice is outside supplied tools",
            ));
        }
    }
    Ok(())
}
/// Tool a binding's own `tool_choice` names in the Chat Completions form.
pub(super) fn NamedTools<T: NativeApi>(
    Api: &T,
    Instance: &BackendInstance,
    Binding: &ArmillaryProtocol::ModelBinding,
) -> Result<Vec<String>> {
    let Resolved = crate::Recipes::Resolve(&Api.Manifest(), Instance, Binding, None, |Plan| {
        Plan.Finish(&Default::default(), json!({}), vec![])
    })?;
    Ok(Resolved.Parameters["tool_choice"]["function"]["name"]
        .as_str()
        .map(str::to_owned)
        .into_iter()
        .collect())
}

/// Resolve a Recipe whose identity, history and tools stay with the Runtime.
pub(super) fn Resolved<T: NativeApi>(
    Api: &T,
    Instance: &BackendInstance,
    Binding: &ArmillaryProtocol::ModelBinding,
    Controls: Option<&ArmillaryServerPorts::ModelControls::ControlValues>,
    Tools: &[ToolSpec],
) -> Result<crate::Recipes::ResolvedRecipe> {
    Ok(ResolvedHosted(Api, Instance, Binding, Controls, Tools, None)?.0)
}

/// The context of a turn and the reader of its hosted tool results.
type HostedTurn<'a, 'b> = (
    Option<&'a InferenceContext<'b>>,
    fn(&Value) -> Option<String>,
);

/// Resolve a Recipe that may declare provider tools: they are taken out of the
/// parameters and returned for the request, after their grants are checked.
pub(super) fn ResolvedHosted<T: NativeApi>(
    Api: &T,
    Instance: &BackendInstance,
    Binding: &ArmillaryProtocol::ModelBinding,
    Controls: Option<&ArmillaryServerPorts::ModelControls::ControlValues>,
    Tools: &[ToolSpec],
    Hosted: Option<HostedTurn<'_, '_>>,
) -> Result<(crate::Recipes::ResolvedRecipe, Vec<Value>)> {
    Api.ValidateInstance(Instance)?;
    let mut Resolved =
        crate::Recipes::Resolve(&Api.Manifest(), Instance, Binding, Controls, |Plan| {
            Plan.Finish(&Default::default(), json!({}), vec![])
        })?;
    let Declared = match Hosted {
        Some((Context, Name)) => HostedTools::Declarations(
            &mut Resolved.Parameters,
            Binding,
            Controls,
            Context,
            T::Id,
            Name,
        )?,
        None => vec![],
    };
    Authority(&Resolved.Parameters, Tools)?;
    if !Resolved.Betas.is_empty() {
        return Err(Fault::New(
            "Model.Parameter",
            "Unexpected native beta requirements",
        ));
    }
    Ok((Resolved, Declared))
}

/// Write history into `messages`.
pub(super) async fn Encode<T: NativeApi>(
    Api: &T,
    Context: &InferenceContext<'_>,
    Messages: &[Message],
    Wire: &History::ChatWire,
    Request: &mut EffectiveRequest,
) -> Result<()> {
    Request.Body["messages"] = json!(
        History::Encode(
            Context,
            Messages,
            Api.Responses(),
            T::Format,
            Wire,
            T::Media
        )
        .await?
    );
    Ok(())
}

/// Read one accepted response, streamed or complete, into `parser`.
pub(super) async fn Read(
    Context: &InferenceContext<'_>,
    Response: reqwest::Response,
    Streaming: bool,
    Parser: &mut Stream::Chat,
    Sink: &dyn EventSink,
) -> Result<()> {
    if !Streaming {
        return Parser
            .Response(Wire::New(Context, Response).Text().await?, Sink)
            .await;
    }
    let mut Frames = Frames::New(Context, Response, MaxFrame);
    while !Parser.Done {
        let Some(Events) = Frames.Next().await? else {
            break;
        };
        for Event in Events {
            Parser.Event(Event, Sink).await?;
        }
    }
    if !Parser.Done {
        return Err(Error("Native stream ended without its completion marker"));
    }
    Ok(())
}

/// Dispatch a prepared request and return its single assistant message.
pub(super) async fn Send<T: NativeApi>(
    Api: &T,
    Context: &InferenceContext<'_>,
    Url: &str,
    Request: &EffectiveRequest,
    Usage: fn(&Value) -> GatewayUsage,
    Wire: &'static History::ChatWire,
    Sink: &dyn EventSink,
) -> Result<ModelOutcome> {
    let Response = Dispatch(Api, Context, Url, Request, Sink).await?;
    let mut Parser =
        Stream::Chat::New(Context.Binding, Wire).Forcing(Stream::NamedChoice(&Request.Body));
    Parser.UsageMapper = Usage;
    Read(
        Context,
        Response,
        Request.Body["stream"] == true,
        &mut Parser,
        Sink,
    )
    .await?;
    let (Message, OutputTokens, Payload) = Parser.Finish()?;
    let Message = Api
        .Responses()
        .Capture(Context, Message, T::Format, &Payload)
        .await?;
    Ok(ModelOutput {
        Message,
        OutputTokens,
    }
    .into())
}

/// Publish the request evidence, send it and accept only a success status.
pub(super) async fn Dispatch<T: NativeApi>(
    Api: &T,
    Context: &InferenceContext<'_>,
    Url: &str,
    Request: &EffectiveRequest,
    Sink: &dyn EventSink,
) -> Result<reqwest::Response> {
    Sink.Emit("Extension.Model.Request", Request.Evidence.clone())
        .await?;
    let Wait = InferenceWait(Request.Body["stream"] == true, Request);
    let Response = super::Request(Api.Transport(), Context, Url, Request, Wait).await?;
    if !Response.status().is_success() {
        let Failure = crate::Transport::ResponseFailure(
            &Response,
            T::Refusals,
            "Model.Http",
            "Native chat endpoint rejected the request",
        );
        return Err(crate::Transport::Rejected(Failure, Response).await);
    }
    Ok(Response)
}
