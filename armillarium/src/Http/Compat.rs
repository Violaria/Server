//! The OpenAI-compatible subset: `GET /v1/models` and `POST /v1/chat/completions`
//! for bearer keys. Each request becomes a native model call, under the same
//! grants, ledger and budgets. The native protocol is the design source: this
//! entry maps native features down, adds `reasoning_content` and an `armillary`
//! object, and refuses inputs the native model call cannot carry yet.
use super::*;
use ArmillaryServerCore::Caller;
use axum::routing::{get, post};

type Frame = std::result::Result<sse::Event, Infallible>;
const KeepAlive: Duration =
    Duration::from_millis(ArmillaryProtocol::LimitEventKeepAliveMilliseconds);
const FrameTimeout: Duration = Duration::from_secs(5);

/// The routes of the compatible subset, each behind bearer authentication.
pub(crate) fn CompatRouter(Service: Arc<Service>) -> Router {
    Router::new()
        .route(CompatibilityRoutes[0].0, get(ListModels))
        .route(CompatibilityRoutes[1].0, post(ChatCompletion))
        .layer(axum::extract::DefaultBodyLimit::max(
            LimitMemoryRequestBytes as usize,
        ))
        .layer(middleware::from_fn_with_state(Service.clone(), Bearer))
        .with_state(Service)
}

/// A fault in OpenAI's error shape, with the Armillary code in `code`.
struct CompatError(Fault);
impl From<Fault> for CompatError {
    fn from(Value: Fault) -> Self {
        Self(Value)
    }
}
impl IntoResponse for CompatError {
    fn into_response(self) -> Response {
        let RequestId = Id();
        let Fault = WithholdInternal(self.0, &RequestId);
        let Error = Fault.ErrorInfo(RequestId);
        let Status = StatusCode::from_u16(FaultHttpStatus(&Error.Class))
            .expect("Protocol fault registry has valid HTTP statuses");
        (Status, Json(ErrorBody(&Error))).into_response()
    }
}
fn ErrorBody(Error: &ErrorInfo) -> Value {
    json!({"error":{
        "message": Error.Message,
        "type": Error.Class,
        "code": Error.Code,
        "param": Error.Params.get("Pointer"),
        "armillary": {"RequestId": Error.RequestId, "Params": Error.Params},
    }})
}
type Compat<T> = std::result::Result<T, CompatError>;

/// Admits a bearer key alone: no browser session, no Protocol header.
async fn Bearer(State(Service): State<Arc<Service>>, mut Request: Request, Next: Next) -> Response {
    if let Some(Origin) = Request.headers().get(header::ORIGIN)
        && !Origin
            .to_str()
            .is_ok_and(|Origin| OriginAllowed(&Service, Origin))
    {
        return CompatError(Fault::New("Auth.Origin", "Browser origin is not allowed"))
            .into_response();
    }
    let Some(Key) = Request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|Value| Value.to_str().ok())
        .and_then(|Value| Value.strip_prefix("Bearer "))
        .map(str::to_owned)
    else {
        return CompatError(Fault::New("Auth.Required", "A bearer key is required"))
            .into_response();
    };
    let (Caller, Identity) = match Service.Identity.Authenticate(&Key).await {
        Ok(Found) => Found,
        Err(Fault) => return CompatError(Fault).into_response(),
    };
    Request.extensions_mut().insert(Caller);
    Request.extensions_mut().insert(Identity);
    let mut Response = Next.run(Request).await;
    Response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    Response
}
fn Require(Caller: &Caller, Scope: &str) -> Compat<()> {
    let Scope: Scope = serde_json::from_value(json!(Scope))
        .map_err(|_| Fault::New("Auth.ScopeMissing", "Unknown scope"))?;
    if Caller.HasScope(&Scope) {
        return Ok(());
    }
    Err(Fault::New(
        "Auth.ScopeMissing",
        "The caller lacks the scope this operation requires",
    )
    .Param("Scope", json!(Scope))
    .into())
}
fn UnixSeconds() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |Elapsed| Elapsed.as_secs())
}

async fn ListModels(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
) -> Compat<Json<Value>> {
    Require(&Caller, "Models:Read")?;
    let mut Data = Vec::new();
    let mut After: Option<String> = None;
    loop {
        let Page = Service.Gateway.Models(&Caller, After.as_deref()).await?;
        for Model in Page.Items.iter().filter(|Model| Model.Enabled) {
            Data.push(json!({
                "id": Model.Model,
                "object": "model",
                "created": 0,
                "owned_by": "armillary",
                "armillary": {
                    "Revision": Model.Revision,
                    "Aliases": Model.Aliases,
                    "Capabilities": Model.Capabilities,
                    "ContextTokens": Model.ContextTokens,
                    "MaxOutputTokens": Model.MaxOutputTokens,
                    "Inputs": Model.Inputs,
                    "Controls": Model.Controls,
                },
            }));
        }
        match Page.Next {
            Some(Next) => After = Some(Next),
            None => break,
        }
    }
    Ok(Json(json!({"object":"list","data":Data})))
}

fn Invalid(Pointer: &str, Message: impl Into<String>) -> Fault {
    Fault::New("Request.Invalid", Message).Param("Pointer", json!(Pointer))
}
/// System, assistant and tool content is text only.
fn ContentText(Content: &Value, Pointer: &str) -> Result<Option<String>> {
    match Content {
        Value::Null => Ok(None),
        Value::String(Text) => Ok(Some(Text.clone())),
        Value::Array(Parts) => {
            let mut Text = String::new();
            for (Index, Part) in Parts.iter().enumerate() {
                match Part["type"].as_str() {
                    Some("text") => Text.push_str(Part["text"].as_str().ok_or_else(|| {
                        Invalid(&format!("{Pointer}/{Index}/text"), "Expected text")
                    })?),
                    Some(Other) => {
                        return Err(Invalid(
                            &format!("{Pointer}/{Index}"),
                            format!("Content part {Other} is not supported by this entry"),
                        ));
                    }
                    None => {
                        return Err(Invalid(
                            &format!("{Pointer}/{Index}"),
                            "Content part needs a type",
                        ));
                    }
                }
            }
            Ok(Some(Text))
        }
        _ => Err(Invalid(
            Pointer,
            "Content must be a string or an array of parts",
        )),
    }
}
fn TextBlock(Kind: &str, Text: String) -> ContentBlock {
    ContentBlock {
        Kind: Kind.into(),
        Text: Some(Text),
        ToolCall: None,
        ToolResult: None,
        Artifact: None,
        NativeTool: None,
    }
}
fn UserMessage(Content: &Value, Pointer: &str) -> Result<ModelCallMessage> {
    let mut Blocks = Vec::new();
    let mut Images = Vec::new();
    if let Some(Parts) = Content.as_array() {
        for (Index, Part) in Parts.iter().enumerate() {
            let At = format!("{Pointer}/{Index}");
            let Text = match Part["type"].as_str() {
                Some("text") => Part["text"]
                    .as_str()
                    .ok_or_else(|| Invalid(&At, "Expected text"))?,
                Some("image_url") => {
                    let Url = Part["image_url"]["url"]
                        .as_str()
                        .ok_or_else(|| Invalid(&At, "Missing image URL"))?;
                    Images.push(ModelCallImage {
                        Block: Blocks.len() as u64,
                        Url: Url.into(),
                    });
                    ""
                }
                _ => return Err(Invalid(&At, "Unsupported user content part")),
            };
            Blocks.push(TextBlock("Text", Text.into()));
        }
    } else if let Some(Text) = Content.as_str() {
        Blocks.push(TextBlock("Text", Text.to_owned()));
    }
    if Blocks.is_empty() {
        return Err(Invalid(Pointer, "User content is required"));
    }
    Ok(ModelCallMessage {
        Media: None,
        Role: "User".into(),
        Blocks,
        Images: (!Images.is_empty()).then_some(Images),
    })
}

const StandardFields: &[(&str, &str)] = &[
    ("temperature", "temperature"),
    ("top_p", "topP"),
    ("seed", "seed"),
    ("stop", "stop"),
    ("presence_penalty", "presencePenalty"),
    ("frequency_penalty", "frequencyPenalty"),
    ("reasoning_effort", "reasoningEffort"),
];

struct Delivery {
    IncludeUsage: bool,
    NotApplied: Vec<&'static str>,
}

/// Standard SDK parameters apply only when offered by the route. Native
/// controls remain explicit and go through full contract validation.
fn Controls(
    Body: &Value,
    Offered: impl Fn(&str) -> bool,
) -> Result<Option<BTreeMap<String, Value>>> {
    let mut Controls = BTreeMap::new();
    for &(Field, Name) in StandardFields {
        if !Body[Field].is_null() && Offered(Name) {
            let Value = if Field == "stop" && Body[Field].is_string() {
                json!([Body[Field]])
            } else {
                Body[Field].clone()
            };
            Controls.insert(Name.to_owned(), Value);
        }
    }
    if let Some(Native) = Body["armillary"].get("controls") {
        let Map = Native
            .as_object()
            .ok_or_else(|| Invalid("/armillary/controls", "Expected a control object"))?;
        Controls.extend(Map.clone());
    }
    Ok((!Controls.is_empty()).then_some(Controls))
}

/// A chat completion request as a native model call and the model it names.
fn NativeRequest(
    Body: &Value,
    Offered: impl Fn(&str) -> bool,
) -> Result<(String, ModelCallRequest)> {
    let Model = Body["model"]
        .as_str()
        .filter(|Model| !Model.is_empty())
        .ok_or_else(|| Invalid("/model", "model is required"))?
        .to_owned();
    let mut System: Vec<String> = Vec::new();
    let mut Messages: Vec<ModelCallMessage> = Vec::new();
    let mut ToolNames: BTreeMap<String, String> = BTreeMap::new();
    let List = Body["messages"]
        .as_array()
        .ok_or_else(|| Invalid("/messages", "messages must be an array"))?;
    for (Index, Message) in List.iter().enumerate() {
        let Pointer = format!("/messages/{Index}");
        if Message["role"] == "user" {
            Messages.push(UserMessage(
                &Message["content"],
                &format!("{Pointer}/content"),
            )?);
            continue;
        }
        let Content = ContentText(&Message["content"], &format!("{Pointer}/content"))?;
        match Message["role"].as_str() {
            Some("system" | "developer") => System.extend(Content),
            Some("assistant") => {
                let mut Blocks = Vec::new();
                if let Some(Reasoning) = Message["reasoning_content"]
                    .as_str()
                    .filter(|Text| !Text.is_empty())
                {
                    Blocks.push(TextBlock("Reasoning", Reasoning.into()));
                }
                if let Some(Text) = Content.filter(|Text| !Text.is_empty()) {
                    Blocks.push(TextBlock("Text", Text));
                }
                for (Number, Call) in Message["tool_calls"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .enumerate()
                {
                    let At = format!("{Pointer}/tool_calls/{Number}");
                    let Id = Call["id"]
                        .as_str()
                        .ok_or_else(|| Invalid(&format!("{At}/id"), "Tool call needs an id"))?;
                    let Name = Call["function"]["name"].as_str().ok_or_else(|| {
                        Invalid(&format!("{At}/function/name"), "Tool call needs a name")
                    })?;
                    let Arguments = match &Call["function"]["arguments"] {
                        Value::String(Text) => {
                            serde_json::from_str(Text).unwrap_or_else(|_| json!(Text))
                        }
                        Value::Null => json!({}),
                        Other => Other.clone(),
                    };
                    ToolNames.insert(Id.into(), Name.into());
                    Blocks.push(ContentBlock {
                        Kind: "ToolCall".into(),
                        Text: None,
                        ToolCall: Some(ToolCall {
                            Id: Id.into(),
                            Name: Name.into(),
                            Arguments,
                        }),
                        ToolResult: None,
                        Artifact: None,
                        NativeTool: None,
                    });
                }
                if !Blocks.is_empty() {
                    Messages.push(ModelCallMessage {
                        Media: None,
                        Images: None,
                        Role: "Assistant".into(),
                        Blocks,
                    });
                }
            }
            Some("tool") => {
                let CallId = Message["tool_call_id"].as_str().ok_or_else(|| {
                    Invalid(
                        &format!("{Pointer}/tool_call_id"),
                        "Tool message needs tool_call_id",
                    )
                })?;
                let Name = ToolNames
                    .get(CallId)
                    .cloned()
                    .or_else(|| Message["name"].as_str().map(str::to_owned))
                    .ok_or_else(|| Invalid(&Pointer, "Tool result has no matching name"))?;
                let Block = ContentBlock {
                    Kind: "ToolResult".into(),
                    Text: None,
                    ToolCall: None,
                    ToolResult: Some(ToolResult {
                        CallId: CallId.into(),
                        Name,
                        Content: Value::String(
                            Content
                                .ok_or_else(|| Invalid(&Pointer, "Tool result needs content"))?,
                        ),
                        IsError: false,
                        Artifacts: Vec::new(),
                        Receipt: None,
                        Skill: None,
                    }),
                    Artifact: None,
                    NativeTool: None,
                };
                // Results answering one assistant turn travel together.
                match Messages.last_mut() {
                    Some(Last) if Last.Role == "Tool" => Last.Blocks.push(Block),
                    _ => Messages.push(ModelCallMessage {
                        Media: None,
                        Images: None,
                        Role: "Tool".into(),
                        Blocks: vec![Block],
                    }),
                }
            }
            _ => return Err(Invalid(&format!("{Pointer}/role"), "Unknown message role")),
        }
    }
    let Tools: Vec<ModelCallTool> = Body["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
        .map(|(Index, Tool)| {
            if Tool["type"] != "function" {
                return Err(Invalid(
                    &format!("/tools/{Index}/type"),
                    "Expected a function tool",
                ));
            }
            let Function = &Tool["function"];
            let Name = Function["name"].as_str().ok_or_else(|| {
                Invalid(
                    &format!("/tools/{Index}/function/name"),
                    "Tool needs a name",
                )
            })?;
            Ok(ModelCallTool {
                Name: Name.into(),
                Description: match &Function["description"] {
                    Value::Null => String::new(),
                    Value::String(Text) => Text.clone(),
                    _ => {
                        return Err(Invalid(
                            &format!("/tools/{Index}/function/description"),
                            "Expected text",
                        ));
                    }
                },
                InputSchema: match &Function["parameters"] {
                    Value::Null => json!({"type":"object","properties":{}}),
                    Schema => Schema.clone(),
                },
            })
        })
        .collect::<Result<_>>()?;
    let OutputSchema = match Body["response_format"]["type"].as_str() {
        Some("json_schema") => Some(
            Body["response_format"]["json_schema"]["schema"]
                .as_object()
                .cloned()
                .map(Value::Object)
                .ok_or_else(|| Invalid("/response_format/json_schema/schema", "Missing schema"))?,
        ),
        Some("json_object") => Some(json!({"type":"object"})),
        _ => None,
    };
    let MaxOutputTokens = Body["max_completion_tokens"]
        .as_u64()
        .or_else(|| Body["max_tokens"].as_u64());
    let Controls = Controls(Body, Offered)?;
    let Request = json!(ModelCallRequest {
        Via: None,
        ExpectedRevision: None,
        AllowedNativeTools: None,
        System: (!System.is_empty()).then(|| System.join("\n\n")),
        Messages,
        After: None,
        Tools: (!Tools.is_empty()).then_some(Tools),
        OutputSchema,
        MaxOutputTokens,
        Controls,
    });
    ValidateDocument("ModelCallRequest", &Request)
        .map_err(|Error| Fault::New("Request.Invalid", Error))?;
    let Request = serde_json::from_value(Request)
        .map_err(|Error| Fault::New("Request.Invalid", Error.to_string()))?;
    Ok((Model, Request))
}

fn TerminalStatus(Status: &ModelCallStatus) -> bool {
    !matches!(Status, ModelCallStatus::Queued | ModelCallStatus::Running)
}
fn Quantity(Call: &ModelCall, Metric: &str) -> u64 {
    match Call
        .Usage
        .iter()
        .flat_map(|Usage| &Usage.Quantities)
        .filter(|Entry| Entry.Metric == Metric && Entry.Unit == "Token")
        .find_map(|Entry| Entry.Quantity.as_deref()?.parse::<u64>().ok())
    {
        Some(Count) => Count,
        // The compatibility response requires a count even for an unreported metric.
        None => 0,
    }
}
fn Usage(Call: &ModelCall) -> Value {
    let Prompt = Call
        .Usage
        .iter()
        .flat_map(|Usage| &Usage.Quantities)
        .filter(|Q| {
            matches!(Q.Metric.as_str(), "Input" | "CacheRead" | "CacheWrite")
                && Q.Unit == "Token"
                && Q.IncludedIn.is_none()
        })
        .filter_map(|Q| Q.Quantity.as_deref()?.parse::<u64>().ok())
        .sum::<u64>();
    let Completion = Quantity(Call, "Output");
    let Reasoning = Quantity(Call, "Reasoning");
    // Reasoning is part of the completion unless the provider counted it inside output.
    let ReasoningSeparate = Call.Usage.as_ref().is_some_and(|Usage| {
        Usage
            .Quantities
            .iter()
            .any(|Quantity| Quantity.Metric == "Reasoning" && Quantity.IncludedIn.is_none())
    });
    let Completion = Completion + if ReasoningSeparate { Reasoning } else { 0 };
    json!({
        "prompt_tokens": Prompt,
        "completion_tokens": Completion,
        "total_tokens": Prompt + Completion,
        "prompt_tokens_details": {"cached_tokens": Quantity(Call, "CacheRead")},
        "completion_tokens_details": {"reasoning_tokens": Reasoning},
    })
}
fn ArmillaryExtension(Call: &ModelCall, NotApplied: &[&str]) -> Value {
    json!({
        "NotApplied":NotApplied,
        "CallId": Call.Id,
        "Route": Call.Model.Route,
        "Candidate": Call.Model.Candidate,
        "ProviderModel": Call.Model.ProviderModel,
        "StopReason": Call.StopReason,
        "Cost": Call.Cost,
        "ProviderTools":Call.Output.iter().flat_map(|Output| &Output.Blocks).filter_map(|Block|Block.NativeTool.as_ref()).collect::<Vec<_>>(),
    })
}
/// The joined text and reasoning of a call's output, and its tool calls.
fn Output(Call: &ModelCall) -> (String, String, Vec<Value>) {
    let (mut Text, mut Reasoning, mut Tools) = (String::new(), String::new(), Vec::new());
    for Block in Call.Output.iter().flat_map(|Output| &Output.Blocks) {
        match Block.Kind.as_str() {
            "Text" => Text.extend(Block.Text.as_deref()),
            "Reasoning" => Reasoning.extend(Block.Text.as_deref()),
            "ToolCall" => {
                if let Some(Call) = &Block.ToolCall {
                    let Arguments = match &Call.Arguments {
                        Value::String(Text) => Text.clone(),
                        Other => Other.to_string(),
                    };
                    Tools.push(json!({
                        "id": Call.Id,
                        "type": "function",
                        "function": {"name": Call.Name, "arguments": Arguments},
                    }));
                }
            }
            _ => {}
        }
    }
    (Text, Reasoning, Tools)
}
fn FinishReason(Call: &ModelCall, HasTools: bool) -> &'static str {
    if HasTools {
        return "tool_calls";
    }
    let Some(Reason) = &Call.StopReason else {
        return "stop";
    };
    let Reason = Reason.to_ascii_lowercase();
    if Reason.contains("max") || Reason.contains("length") {
        "length"
    } else if Reason.contains("refus") || Reason.contains("safety") || Reason.contains("filter") {
        "content_filter"
    } else {
        "stop"
    }
}
fn CallError(Call: &ModelCall) -> CompatError {
    let Fault = match &Call.Error {
        Some(Error) => {
            let mut Fault = Fault::New(&Error.Code, Error.Message.clone());
            *Fault.Params = Error.Params.clone();
            Fault
        }
        None => Fault::New(
            "Call.InvalidTransition",
            format!("Call ended {:?}", Call.Status),
        ),
    };
    CompatError(Fault)
}

async fn ChatCompletion(
    Extension(Caller): Extension<Caller>,
    Extension(Identity): Extension<AuthIdentity>,
    State(Service): State<Arc<Service>>,
    Headers: HeaderMap,
    Body: Body,
) -> Compat<Response> {
    Require(&Caller, "Calls:Write")?;
    let Body = Document(Body)?;
    let Name = Body["model"]
        .as_str()
        .ok_or_else(|| Invalid("/model", "model is required"))?;
    let Contract = Service.Gateway.Model(&Caller, Name).await?;
    let NotApplied: Vec<_> = StandardFields
        .iter()
        .filter_map(|&(Field, Name)| {
            (!Body[Field].is_null() && !Contract.Controls.contains_key(Name)).then_some(Field)
        })
        .collect();
    let (Model, Request) = NativeRequest(&Body, |Name| Contract.Controls.contains_key(Name))?;
    let Key = match Headers.get(HeaderIdempotencyKey) {
        Some(Header) => Header
            .to_str()
            .map_err(|_| Invalid(HeaderIdempotencyKey, "Invalid idempotency key"))?
            .to_owned(),
        None => Id(),
    };
    let Call = Service
        .Gateway
        .CreateModelCall(&Caller, &Model, &Key, Request)
        .await?;
    if Body["stream"].as_bool() == Some(true) {
        let Usage = Body["stream_options"]["include_usage"].as_bool() == Some(true);
        return Ok(Stream(
            Service,
            Caller,
            Identity,
            Call.Id,
            Model,
            Delivery {
                IncludeUsage: Usage,
                NotApplied,
            },
        )
        .await?
        .into_response());
    }
    let mut Changed = Service.Gateway.SubscribeModelCall(&Call.Id).await?;
    let Call = loop {
        let Current = Service.Gateway.ModelCall(&Caller, &Call.Id).await?;
        if TerminalStatus(&Current.Status) {
            break Current;
        }
        tokio::select! {
            _ = Changed.Changed() => {}
            _ = Service.Shutdown.cancelled() => {
                return Err(Fault::New("Server.ShuttingDown", "The server is stopping").into());
            }
        }
    };
    if Call.Status != ModelCallStatus::Completed {
        return Err(CallError(&Call));
    }
    let (Text, Reasoning, Tools) = Output(&Call);
    let mut Message = json!({"role":"assistant","content": (!Text.is_empty()).then_some(&Text)});
    if !Reasoning.is_empty() {
        Message["reasoning_content"] = json!(Reasoning);
    }
    if !Tools.is_empty() {
        Message["tool_calls"] = json!(Tools);
    }
    Ok(Json(json!({
        "id": Call.Id,
        "object": "chat.completion",
        "created": UnixSeconds(),
        "model": Model,
        "choices": [{"index":0,"message":Message,"finish_reason":FinishReason(&Call, !Tools.is_empty())}],
        "usage": Usage(&Call),
        "armillary": ArmillaryExtension(&Call,&NotApplied),
    }))
    .into_response())
}

/// One chunk of the stream.
fn Chunk(Call: &str, Model: &str, Created: u64, Choices: Value) -> Value {
    json!({"id":Call,"object":"chat.completion.chunk","created":Created,"model":Model,"choices":Choices})
}
fn Data(Value: &Value) -> sse::Event {
    sse::Event::default().data(Value.to_string())
}
async fn Deliver(Sender: &mpsc::Sender<Frame>, Frame: sse::Event) -> bool {
    matches!(
        tokio::time::timeout(FrameTimeout, Sender.send(Ok(Frame))).await,
        Ok(Ok(()))
    )
}
/// The rest of `full` after what was already streamed, when the stream was a prefix.
fn Remainder<'a>(Full: &'a str, Streamed: &str) -> &'a str {
    Full.strip_prefix(Streamed).unwrap_or_default()
}

async fn Stream(
    Service: Arc<Service>,
    Caller: Caller,
    Identity: AuthIdentity,
    Call: String,
    Model: String,
    Delivery: Delivery,
) -> Result<impl IntoResponse> {
    let mut Changed = Service.Gateway.SubscribeModelCall(&Call).await?;
    let mut Deltas = Service.Gateway.ModelCallDeltas(&Caller, &Call).await?;
    let mut Revocations = Service.RevocationWatch();
    let Created = UnixSeconds();
    let (Sender, Receiver) = mpsc::channel::<Frame>(64);
    tokio::spawn(async move {
        let First = Chunk(
            &Call,
            &Model,
            Created,
            json!([{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]),
        );
        if !Deliver(&Sender, Data(&First)).await {
            return;
        }
        let (mut Text, mut Reasoning) = (String::new(), String::new());
        loop {
            let Current = match Service.Gateway.ModelCall(&Caller, &Call).await {
                Ok(Current) => Current,
                Err(Fault) => {
                    let Error = WithholdInternal(Fault, &Call).ErrorInfo(Id());
                    Deliver(&Sender, Data(&ErrorBody(&Error))).await;
                    return;
                }
            };
            if TerminalStatus(&Current.Status) {
                // Drain the deltas the worker sent before it finished.
                if let Some(Receiver) = Deltas.as_mut() {
                    while let Ok(Event) = Receiver.try_recv() {
                        if let Some(Delta) = &Event.Delta {
                            let Some(Piece) = Delta.Text.as_deref() else {
                                continue;
                            };
                            match Delta.Kind.as_str() {
                                "Reasoning" => Reasoning.push_str(Piece),
                                _ => Text.push_str(Piece),
                            }
                            let Field = if Delta.Kind == "Reasoning" {
                                "reasoning_content"
                            } else {
                                "content"
                            };
                            let Value = Chunk(
                                &Call,
                                &Model,
                                Created,
                                json!([{"index":0,"delta":{Field:Piece},"finish_reason":null}]),
                            );
                            if !Deliver(&Sender, Data(&Value)).await {
                                return;
                            }
                        }
                    }
                }
                Finish(
                    &Sender, &Current, &Model, Created, &Text, &Reasoning, &Delivery,
                )
                .await;
                return;
            }
            let Delta = async {
                match Deltas.as_mut() {
                    Some(Receiver) => Receiver.recv().await.ok(),
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                _ = Sender.closed() => return,
                _ = Service.Shutdown.cancelled() => return,
                _ = Changed.Changed() => {}
                Received = Delta => match Received {
                    Some(Event) => {
                        let Some(Delta) = &Event.Delta else { continue };
                        let Some(Piece) = Delta.Text.as_deref() else { continue };
                        let Field = match Delta.Kind.as_str() {
                            "Reasoning" => { Reasoning.push_str(Piece); "reasoning_content" }
                            "Text" => { Text.push_str(Piece); "content" }
                            _ => continue,
                        };
                        let Value = Chunk(&Call, &Model, Created, json!([{"index":0,"delta":{Field:Piece},"finish_reason":null}]));
                        if !Deliver(&Sender, Data(&Value)).await {
                            return;
                        }
                    }
                    None => Deltas = None,
                },
                _ = Revocations.changed() => {
                    if let Err(Fault) = StillAuthenticated(&Service, &Identity).await {
                        let Error = Fault.ErrorInfo(Id());
                        Deliver(&Sender, Data(&ErrorBody(&Error))).await;
                        return;
                    }
                }
            }
        }
    });
    Ok(
        Sse::new(tokio_stream::wrappers::ReceiverStream::new(Receiver))
            .keep_alive(sse::KeepAlive::new().interval(KeepAlive)),
    )
}

/// The end of a stream: what the live deltas missed, the tool calls, the
/// finish reason, the usage and the `armillary` object, then `[DONE]`.
async fn Finish(
    Sender: &mpsc::Sender<Frame>,
    Call: &ModelCall,
    Model: &str,
    Created: u64,
    Text: &str,
    Reasoning: &str,
    Delivery: &Delivery,
) {
    if Call.Status != ModelCallStatus::Completed {
        let CompatError(Fault) = CallError(Call);
        let Error = WithholdInternal(Fault, &Call.Id).ErrorInfo(Call.Id.clone());
        Deliver(Sender, Data(&ErrorBody(&Error))).await;
        Deliver(Sender, sse::Event::default().data("[DONE]")).await;
        return;
    }
    let (FullText, FullReasoning, Tools) = Output(Call);
    let mut Delta = serde_json::Map::new();
    let MissedReasoning = Remainder(&FullReasoning, Reasoning);
    if !MissedReasoning.is_empty() {
        Delta.insert("reasoning_content".into(), json!(MissedReasoning));
    }
    let MissedText = Remainder(&FullText, Text);
    if !MissedText.is_empty() {
        Delta.insert("content".into(), json!(MissedText));
    }
    if !Tools.is_empty() {
        let Indexed: Vec<Value> = Tools
            .iter()
            .enumerate()
            .map(|(Index, Tool)| {
                let mut Tool = Tool.clone();
                Tool["index"] = json!(Index);
                Tool
            })
            .collect();
        Delta.insert("tool_calls".into(), json!(Indexed));
    }
    if !Delta.is_empty() {
        let Value = Chunk(
            &Call.Id,
            Model,
            Created,
            json!([{"index":0,"delta":Delta,"finish_reason":null}]),
        );
        if !Deliver(Sender, Data(&Value)).await {
            return;
        }
    }
    let mut Last = Chunk(
        &Call.Id,
        Model,
        Created,
        json!([{"index":0,"delta":{},"finish_reason":FinishReason(Call, !Tools.is_empty())}]),
    );
    Last["armillary"] = ArmillaryExtension(Call, &Delivery.NotApplied);
    if !Deliver(Sender, Data(&Last)).await {
        return;
    }
    if Delivery.IncludeUsage {
        let mut Value = Chunk(&Call.Id, Model, Created, json!([]));
        Value["usage"] = Usage(Call);
        if !Deliver(Sender, Data(&Value)).await {
            return;
        }
    }
    Deliver(Sender, sse::Event::default().data("[DONE]")).await;
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn PythonSdkMapsToolsMixedContentAndControls() {
        let Body = json!({
            "model":"test","stream":true,"stream_options":{"include_usage":true},
            "messages":[{"role":"system","content":"First"},{"role":"developer","content":"Second"},
                {"role":"user","content":[{"type":"text","text":"Look"},{"type":"image_url","image_url":{"url":"https://example.org/a.png","detail":"auto"}},{"type":"text","text":"Then"},{"type":"image_url","image_url":{"url":"data:image/png;base64,AAAA"}}]},
                {"role":"assistant","content":null,"reasoning_content":"Inspect","tool_calls":[{"id":"call_1","type":"function","function":{"name":"lookup","arguments":"{\"key\":\"A\"}"}}]},
                {"role":"tool","tool_call_id":"call_1","content":"ok"}],
            "tools":[{"type":"function","function":{"name":"lookup","description":"Find","parameters":{"type":"object"}}}],
            "response_format":{"type":"json_schema","json_schema":{"name":"answer","schema":{"type":"object"}}},
            "top_p":0.75,"seed":1,"stop":"END","temperature":0.2,"reasoning_effort":"high","frequency_penalty":0.2,"presence_penalty":0.1,
            "armillary":{"controls":{"temperature":0.4}},"max_tokens":100,"max_completion_tokens":50,"user":"ignored"
        });
        let (_, Request) = NativeRequest(&Body, |Name| Name != "seed").unwrap();
        assert_eq!(Request.System.as_deref(), Some("First\n\nSecond"));
        assert_eq!(Request.Messages[0].Blocks[2].Text.as_deref(), Some("Then"));
        let Images = Request.Messages[0].Images.as_ref().unwrap();
        assert_eq!((Images[0].Block, Images[1].Block), (1, 3));
        assert_eq!(Request.Messages[1].Blocks[0].Kind, "Reasoning");
        assert_eq!(
            Request.Messages[1].Blocks[1]
                .ToolCall
                .as_ref()
                .unwrap()
                .Arguments,
            json!({"key":"A"})
        );
        assert_eq!(
            Request.Messages[2].Blocks[0]
                .ToolResult
                .as_ref()
                .unwrap()
                .Name,
            "lookup"
        );
        assert_eq!(Request.Tools.unwrap()[0].Name, "lookup");
        assert_eq!(Request.OutputSchema, Some(json!({"type":"object"})));
        assert_eq!(Request.MaxOutputTokens, Some(50));
        assert_eq!(
            json!(Request.Controls),
            json!({"temperature":0.4,"topP":0.75,"reasoningEffort":"high","frequencyPenalty":0.2,"presencePenalty":0.1,"stop":["END"]})
        );
    }

    #[test]
    fn MalformedTextAndToolMetadataAreNotTreatedAsEmpty() {
        let User = json!({"role":"user","content":"Hello"});
        for Body in [
            json!({"model":"test","messages":[{"role":"system","content":[{"type":"text","text":42}]},User]}),
            json!({"model":"test","messages":[User,{"role":"tool","tool_call_id":"unknown","content":"result"}]}),
            json!({"model":"test","messages":[User,{"role":"tool","tool_call_id":"call","name":"lookup","content":null}]}),
            json!({"model":"test","messages":[User],"tools":[{"type":"function","function":{"name":"lookup","description":false}}]}),
        ] {
            assert!(NativeRequest(&Body, |_| true).is_err());
        }
    }

    #[test]
    fn ImagesAreOnlyUserInputAndNeverInsecureUrls() {
        for (Role, Url) in [
            ("user", "http://example.org/img"),
            ("assistant", "https://example.org/img"),
            ("user", "file:///local"),
        ] {
            let Body = json!({"model":"test","messages":[{"role":Role,"content":[{"type":"image_url","image_url":{"url":Url}}]}]});
            assert!(NativeRequest(&Body, |_| true).is_err());
        }
    }
}
