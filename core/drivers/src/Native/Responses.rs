//! Responses owns input/output items; Chat Completions is not its wire model.
use super::*;
use crate::{
    Parameters::ParameterPlan,
    Recipes::{FieldConstraint, OutputBudget},
};
use ArmillaryProtocol::{Message, ModelBinding, ModelOperationResult};
use ArmillaryServerPorts::ModelControls::ControlValues;
use ArmillaryServerPorts::{
    Gateway::Operations::RemoteOperationResult, ModelOutcome, ModelOutput, Native::NativeResponses,
    ToolSpec,
};
use async_trait::async_trait;
use std::{collections::BTreeSet, sync::Arc};

pub(super) const ResponseFormat: &str = "openai.responses";
/// The Responses API follows the OpenAI error codes guide.
pub(super) const Refusals: &[u16] = crate::Transport::OpenaiRefusals;

/// How long the provider keeps a Responses prompt cache: `in_memory` or `24h`;
/// left out, the provider decides.
pub(super) const RetentionChoices: &[Choice] = &[Choice {
    Name: "PromptCacheRetention",
    Values: &["in_memory", "24h"],
    Default: None,
}];
/// The cache key of the requests one Session sends through one binding. It routes
/// them to the same cache and names neither.
fn CacheKey(Session: &str, Binding: &ModelBinding) -> String {
    ArmillaryServerPorts::Digest(
        format!("{Session}\n{}@{}", Binding.Id, Binding.Revision).as_bytes(),
    )
}

pub struct ResponsesDriver {
    pub Transport: Arc<HttpTransport>,
    pub Responses: Arc<NativeResponses>,
}
pub(super) fn Assemble(ParameterPlan: ParameterPlan) -> Result<crate::Parameters::ParameterLayer> {
    let mut Fields = json!({});
    let mut Consumed = BTreeSet::new();
    for (Name, Value) in &ParameterPlan.AdapterParameters {
        match Name.as_str() {
            "include" => Fields["include"] = Value.clone(),
            "compact_threshold" => {
                Fields["context_management"] =
                    json!([{"type":"compaction","compact_threshold":Value}])
            }
            _ => continue,
        }
        Consumed.insert(Name.clone());
    }
    ParameterPlan.Finish(&Consumed, Fields, vec![])
}
fn ToolDefinitions(Tools: &[ToolSpec], Grammar: bool) -> Value {
    // Responses defaults to strict schemas. Existing Runtime tools intentionally
    // allow optional arguments; declare non-strict instead of rewriting schemas.
    json!(Tools.iter().map(|Tool| match (&Tool.Freeform, Grammar) {
        (Some(Format), true) => json!({"type":"custom","name":Tool.Name,"description":Tool.Description,
            "format":{"type":"grammar","syntax":Format.Syntax.to_lowercase(),"definition":Format.Definition}}),
        _ => json!({"type":"function","name":Tool.Name,"description":Tool.Description,"parameters":Tool.InputSchema,"strict":false}),
    }).collect::<Vec<_>>())
}
/// The names of the tools a request sends as grammar tools.
fn GrammarNames(Body: &Value) -> BTreeSet<String> {
    Body["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|Tool| Tool["type"] == "custom")
        .filter_map(|Tool| Tool["name"].as_str().map(str::to_owned))
        .collect()
}
/// A terminal status of a background response, as the state of its operation.
pub(super) fn RemoteState(Status: &str) -> &'static str {
    match Status {
        "completed" => "Completed",
        "cancelled" => "Cancelled",
        "incomplete" => "Incomplete",
        _ => "Failed",
    }
}
/// The role of a message as the providers write it.
pub(super) fn WireRole(Message: &Message) -> String {
    Message.Role.to_ascii_lowercase()
}
/// A message as Responses input items. Media a user attached go first, in one
/// user item; a medium this request does not send, and provider activity from
/// another model, become text.
fn Neutral(
    Message: &Message,
    Media: &Media::Media,
    Grammar: &BTreeSet<String>,
) -> Result<Vec<Value>> {
    let (mut Attached, mut Items) = (vec![], vec![]);
    for Block in &Message.Blocks {
        match Block.Kind.as_str() {
            "Text" => {
                if !["User", "Assistant", "System", "Developer"].contains(&Message.Role.as_str()) {
                    return Err(Error("Text is not valid in this Responses role"));
                }
                Items.push(json!({"role":WireRole(Message),"content":Block.Text.as_deref().ok_or_else(||Error("Missing text"))?}));
            }
            "Artifact"
                if Message
                    .Native
                    .as_ref()
                    .is_some_and(|Native| Native.Replay == "Projection") =>
            {
                // Summaries receive a descriptor, never base64 or invented visual content.
                let Artifact = Block
                    .Artifact
                    .as_ref()
                    .ok_or_else(|| Error("Missing artifact descriptor"))?;
                Items.push(json!({"role":WireRole(Message),"content":ArmillaryServerPorts::StableJson::ToString(&json!({"Artifact":Artifact})).expect("JSON")}));
            }
            "Artifact" if Message.Role == "User" => {
                let Reference = Block
                    .Artifact
                    .as_ref()
                    .ok_or_else(|| Error("Missing artifact"))?;
                match InputPart(Reference, Media) {
                    Some(Part) => Attached.push(Part),
                    None => {
                        Items.push(json!({"role":"user","content":Media::Descriptor(Reference)}))
                    }
                }
            }
            "NativeTool" if Message.Role == "Assistant" => {
                let Activity = Block
                    .NativeTool
                    .as_ref()
                    .ok_or_else(|| Error("Missing provider tool activity"))?;
                Items.push(json!({"role":"assistant","content":Media::ActivityText(Activity)}));
            }
            // Neutral projections must never fabricate signed reasoning items.
            "Reasoning" => {}
            "ToolCall" if Message.Role == "Assistant" => {
                let Call = Block
                    .ToolCall
                    .as_ref()
                    .ok_or_else(|| Error("Missing function call"))?;
                if Grammar.contains(&Call.Name) {
                    let Input = Call.Arguments["Input"]
                        .as_str()
                        .ok_or_else(|| Error("Missing custom tool input"))?;
                    Items.push(
                        json!({"type":"custom_tool_call","call_id":Call.Id,"name":Call.Name,"input":Input}),
                    );
                } else {
                    Items.push(json!({"type":"function_call","call_id":Call.Id,"name":Call.Name,"arguments":ArmillaryServerPorts::StableJson::ToString(&Call.Arguments).expect("JSON")}));
                }
            }
            "ToolResult" if Message.Role == "Tool" => {
                let Result = Block
                    .ToolResult
                    .as_ref()
                    .ok_or_else(|| Error("Missing function result"))?;
                let Text =
                    ArmillaryServerPorts::StableJson::ToString(&Result.Content).expect("JSON");
                let Images = Media.ToolImages(&Result.Artifacts);
                let Output = if Images.is_empty() {
                    json!(Text)
                } else {
                    let mut Parts = vec![json!({"type":"input_text","text":Text})];
                    Parts.extend(
                        Images
                            .into_iter()
                            .filter_map(|Reference| InputPart(Reference, Media)),
                    );
                    json!(Parts)
                };
                let Kind = if Grammar.contains(&Result.Name) {
                    "custom_tool_call_output"
                } else {
                    "function_call_output"
                };
                Items.push(json!({"type":Kind,"call_id":Result.CallId,"output":Output}));
            }
            _ => {
                return Err(Fault::New(
                    "Model.ProfileUnsupported",
                    "Content requires another Responses profile",
                ));
            }
        }
    }
    if !Attached.is_empty() {
        Items.insert(0, json!({"role":"user","content":Attached}));
    }
    Ok(Items)
}
/// An image or PDF input part, when this request sends the medium.
fn InputPart(Reference: &ArmillaryProtocol::ArtifactRef, Media: &Media::Media) -> Option<Value> {
    let Url = Media.DataUrl(Reference)?;
    Some(if Reference.MediaType == "application/pdf" {
        json!({"type":"input_file","filename":format!("{}.pdf", Reference.Id),"file_data":Url})
    } else {
        json!({"type":"input_image","image_url":Url})
    })
}
pub(super) fn ValidateResponsesHistory(
    Format: &str,
    Context: &InferenceContext<'_>,
    Messages: &[Message],
) -> Result<()> {
    for Message in Messages {
        if !ArmillaryServerPorts::Native::ValidateReplay(Context, Message, Format)? {
            Neutral(Message, &Media::Media::default(), &BTreeSet::new())?;
        }
    }
    Ok(())
}
#[async_trait]
impl NativeApi for ResponsesDriver {
    fn OutputSchema(&self, Schema: &Value) -> Option<Vec<(&'static str, Value)>> {
        Some(vec![(
            "/text/format",
            json!({"type":"json_schema","name":"output","schema":Schema}),
        )])
    }
    const Id: &'static str = "OpenAI";
    const Family: &'static str = "OpenAI";
    /// Cached prefixes are evicted after five to ten idle minutes.
    const PromptCacheSeconds: Option<u64> = Some(300);
    const Choices: &'static [Choice] = RetentionChoices;
    const ImplementationDigest: &'static str =
        "8dada8a0fe6d3d2d70b3734ed51057b2f315d97e38b578ae53f4fde20bfdda4c";
    const Format: &'static str = ResponseFormat;
    const Protocol: &'static str = "responses";
    const GrammarTools: bool = true;
    const Refusals: &'static [u16] = Refusals;
    const Profiles: &'static [&'static str] = &["NativeTools", "Media", "Background"];
    const Media: &'static [&'static str] = &["ImageInput", "DocumentInput"];
    fn Transport(&self) -> &HttpTransport {
        &self.Transport
    }
    fn Responses(&self) -> &NativeResponses {
        &self.Responses
    }
    fn NamedTools(
        &self,
        Instance: &BackendInstance,
        Binding: &ModelBinding,
    ) -> Result<Vec<String>> {
        let Resolved =
            crate::Recipes::Resolve(&self.Manifest(), Instance, Binding, None, Assemble)?;
        Ok(Resolved.Parameters["tool_choice"]["name"]
            .as_str()
            .map(str::to_owned)
            .into_iter()
            .collect())
    }
    fn Prepare(
        &self,
        Instance: &BackendInstance,
        Binding: &ModelBinding,
        Controls: Option<&ControlValues>,
        Tools: &[ToolSpec],
        Remaining: u64,
        Context: Option<&InferenceContext<'_>>,
    ) -> Result<EffectiveRequest> {
        Prepare(
            self,
            Instance,
            Binding,
            Controls,
            Tools,
            Remaining,
            Options {
                Context,
                Constraints: vec![],
            },
        )
    }
    fn ValidateHistory(&self, Context: &InferenceContext<'_>, Messages: &[Message]) -> Result<()> {
        ValidateResponsesHistory(ResponseFormat, Context, Messages)
    }
    async fn Encode(
        &self,
        Context: &InferenceContext<'_>,
        Messages: &[Message],
        Request: &mut EffectiveRequest,
    ) -> Result<()> {
        Encode(self, Context, Messages, Request).await
    }
    /// `responses/input_tokens` with the fields it accepts.
    async fn Measure(
        &self,
        Context: &InferenceContext<'_>,
        Request: &EffectiveRequest,
    ) -> Result<ArmillaryProtocol::ContextMeasurement> {
        let Body = Fields(
            &Request.Body,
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
        let Endpoint = crate::ApiUrl(&Context.Instance.Endpoint, "responses/input_tokens");
        let Count = ProviderCount(
            &self.Transport,
            Context,
            &Endpoint,
            Request,
            Value::Object(Body),
            None,
            "/input_tokens",
        )
        .await;
        Counted(Context, Request, Count)
    }
    async fn Send(
        &self,
        Context: &InferenceContext<'_>,
        Request: EffectiveRequest,
        Sink: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        if Request.Body["background"] == true {
            return self.CreateBackground(Context, Request, Sink).await;
        }
        Send(
            self,
            Context,
            &crate::ApiUrl(&Context.Instance.Endpoint, "responses"),
            Request,
            Sink,
        )
        .await
    }
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
        self.Transport.Probe(Instance).await
    }
    async fn Operation(
        &self,
        Context: &InferenceContext<'_>,
        Operation: &ModelOperationResult,
        Tools: &[ToolSpec],
        Remaining: u64,
        Events: &dyn EventSink,
        Cancel: bool,
    ) -> Result<RemoteOperationResult> {
        self.OperationRequest(Context, Operation, Tools, Remaining, Events, Cancel)
            .await
    }
}

pub(super) struct Options<'a> {
    pub Context: Option<&'a InferenceContext<'a>>,
    pub Constraints: Vec<FieldConstraint<'a>>,
}

pub(super) fn Prepare<T: NativeApi>(
    Api: &T,
    Instance: &BackendInstance,
    Binding: &ModelBinding,
    Controls: Option<&ControlValues>,
    Tools: &[ToolSpec],
    Remaining: u64,
    Options {
        Context,
        Constraints: ExtraConstraints,
    }: Options<'_>,
) -> Result<EffectiveRequest> {
    Api.ValidateInstance(Instance)?;
    let mut Resolved =
        crate::Recipes::Resolve(&Api.Manifest(), Instance, Binding, Controls, Assemble)?;
    let Hosted = super::ResponsesTools::Declarations(
        T::Id,
        Binding,
        Controls,
        &mut Resolved.Parameters,
        Context,
    )?;
    super::ResponsesDialect::Controls(T::Id, &Binding.ProviderModel, &mut Resolved.Parameters)?;
    let Background = Binding
        .Recipe
        .as_ref()
        .is_some_and(|Recipe| Recipe.Profile == "Background");
    if Background
        && Resolved
            .Query
            .iter()
            .any(|Query| matches!(Query.Name.as_str(), "stream" | "starting_after"))
    {
        return Err(Fault::New(
            "Model.ParameterOwned",
            "Background stream cursor and mode belong to the Runtime",
        ));
    }
    let Parameters = &Resolved.Parameters;
    for Field in [
        "model",
        "input",
        "tools",
        "instructions",
        "prompt",
        "conversation",
        "previous_response_id",
        "prompt_cache_key",
        "prompt_cache_retention",
    ] {
        if Parameters.get(Field).is_some() {
            return Err(Fault::New(
                "Model.ParameterOwned",
                "Responses history, prompts, caching, identity and tools belong to the Runtime",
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
            Value::Object(_) if Choice["type"] == "function" => Choice["name"]
                .as_str()
                .is_some_and(|Name| Tools.iter().any(|Tool| Tool.Name == Name)),
            Value::Object(_) => Choice["type"]
                .as_str()
                .is_some_and(|Kind| Hosted.iter().any(|Tool| Tool["type"] == Kind)),
            _ => false,
        };
        if !Valid {
            return Err(Fault::New(
                "Model.ToolAuthority",
                "Responses tool choice is outside the supplied tools",
            ));
        }
    }
    let Stream = StreamParameter(Parameters);
    let mut Definitions = ToolDefinitions(Tools, T::GrammarTools)
        .as_array()
        .expect("array")
        .clone();
    Definitions.extend(Hosted);
    let mut Constraints = vec![FieldConstraint {
        Pointer: "/stream",
        Value: Stream,
    }];
    if T::Profiles.contains(&"Background") {
        Constraints.push(FieldConstraint {
            Pointer: "/background",
            Value: json!(Background),
        });
    } else if Parameters.get("background").is_some() {
        return Err(Fault::New(
            "Model.ProfileUnsupported",
            "Background execution is unsupported",
        ));
    }
    Constraints.extend(ExtraConstraints);
    let Schema = SchemaConstraints(Api, Context)?;
    for (Pointer, Value) in &Schema {
        Constraints.push(FieldConstraint {
            Pointer,
            Value: Value.clone(),
        });
    }
    let mut Owned = json!({"model":Binding.ProviderModel,"input":[],"tools":Definitions});
    if T::PromptCacheKey
        && let Some(Session) = Context.and_then(InferenceContext::Session)
    {
        Owned["prompt_cache_key"] = json!(CacheKey(&Session.SessionId, Binding));
    }
    if T::PromptCacheKey
        && let Some(Retention) = Instance.Parameters["PromptCacheRetention"].as_str()
    {
        Owned["prompt_cache_retention"] = json!(Retention);
    }
    let Request = Resolved.Finish(
        Owned,
        &Constraints,
        OutputBudget {
            Pointer: "/max_output_tokens",
            Maximum: Binding.MaxOutputTokens,
            Remaining,
        },
    )?;
    if !Request.Betas.is_empty() {
        return Err(Fault::New(
            "Model.Parameter",
            "Unexpected Responses beta requirements",
        ));
    }
    Ok(Request)
}
pub(super) async fn Encode<T: NativeApi>(
    Api: &T,
    Context: &InferenceContext<'_>,
    Messages: &[Message],
    Request: &mut EffectiveRequest,
) -> Result<()> {
    let Media = Media::Media::Load(Context, Api.Responses(), Messages, T::Media, true).await?;
    let mut Items = History::Prefix(Context, Messages)?;
    let Grammar = GrammarNames(&Request.Body);
    for Message in Messages {
        if let Some(Payload) = Api.Responses().Replay(Context, Message, T::Format).await? {
            let Output = Payload.Continuation["output"]
                .as_array()
                .ok_or_else(|| Error("Responses continuation has no output items"))?;
            Items.extend(Output.iter().cloned());
        } else {
            Items.extend(Neutral(Message, &Media, &Grammar)?);
        }
    }
    Request.Body["input"] = json!(Items);
    Ok(())
}
pub(super) async fn Send<T: NativeApi>(
    Api: &T,
    Context: &InferenceContext<'_>,
    Endpoint: &str,
    Request: EffectiveRequest,
    Sink: &dyn EventSink,
) -> Result<ModelOutcome> {
    Sink.Emit("Extension.Model.Request", Request.Evidence.clone())
        .await?;
    let Streaming = Request.Body["stream"] == true;
    let Wait = InferenceWait(Streaming, &Request);
    let Response = super::Request(Api.Transport(), Context, Endpoint, &Request, Wait).await?;
    if !Response.status().is_success() {
        return Err(Api.ResponseError(Response).await);
    }
    let mut Parser = super::ResponsesStream::Responses::New(&Request.Body["tools"]);
    Parser.Dialect = super::ResponsesDialect::ResponsesDialect::For(T::Id);
    if Streaming {
        let mut Frames = Frames::New(Context, Response, Parser.FrameLimit());
        while !Parser.Done() {
            let Some(Events) = Frames.Next().await? else {
                break;
            };
            for Event in Events {
                // Some providers (ModelArk) close the stream with `data: [DONE]`
                // after `response.completed`; it can share a frame with the terminal event.
                if Parser.Done() && Event.Data == "[DONE]" {
                    continue;
                }
                Parser.Event(Event, Sink).await?;
            }
        }
    } else {
        Parser
            .Response(Wire::New(Context, Response).Text().await?, Sink)
            .await?;
    }
    let (mut Message, OutputTokens, Payload) = Parser.Finish()?;
    super::ResponsesTools::PublishMedia(Api.Responses(), Context, &mut Message, &Payload).await?;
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
