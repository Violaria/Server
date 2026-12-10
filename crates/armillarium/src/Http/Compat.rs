//! The OpenAI-compatible subset: `GET /v1/models` and `POST /v1/chat/completions`
//! for bearer keys. Each request becomes a native model call, under the same
//! grants, ledger and budgets. The native protocol is the design source: this
//! entry maps native features down, adds `reasoning_content` and an `armillary`
//! object, and refuses inputs the native model call cannot carry yet.
use super::*;
use ArmillaryHost::Caller;
use axum::routing::{get, post};

type Frame = std::result::Result<sse::Event, Infallible>;
const KEEP_ALIVE: Duration =
    Duration::from_millis(ArmillaryProtocol::LimitEventKeepAliveMilliseconds);
const FRAME_TIMEOUT: Duration = Duration::from_secs(5);

/// The routes of the compatible subset, each behind bearer authentication.
pub(crate) fn compatRouter(service: Arc<Service>) -> Router {
    Router::new()
        .route("/v1/models", get(listModels))
        .route("/v1/chat/completions", post(chatCompletion))
        .layer(middleware::from_fn_with_state(service.clone(), bearer))
        .with_state(service)
}

/// A fault in OpenAI's error shape, with the Armillary code in `code`.
struct CompatError(Fault);
impl From<Fault> for CompatError {
    fn from(value: Fault) -> Self {
        Self(value)
    }
}
impl IntoResponse for CompatError {
    fn into_response(self) -> Response {
        let requestId = id();
        let fault = withholdInternal(self.0, &requestId);
        let error = fault.errorInfo(requestId);
        let status = StatusCode::from_u16(FaultHttpStatus(&error.class))
            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        (status, Json(errorBody(&error))).into_response()
    }
}
fn errorBody(error: &ErrorInfo) -> Value {
    json!({"error":{
        "message": error.message,
        "type": serde_json::to_value(&error.class).unwrap_or(Value::Null),
        "code": error.code,
        "param": error.params.get("pointer").cloned().unwrap_or(Value::Null),
        "armillary": {"requestId": error.requestId, "params": error.params},
    }})
}
type Compat<T> = std::result::Result<T, CompatError>;

/// Admits a bearer key alone: no browser session, no Protocol header.
async fn bearer(State(service): State<Arc<Service>>, mut request: Request, next: Next) -> Response {
    if let Some(origin) = request.headers().get(header::ORIGIN)
        && !origin
            .to_str()
            .is_ok_and(|origin| originAllowed(&service, origin))
    {
        return CompatError(Fault::new("auth.origin", "Browser origin is not allowed"))
            .into_response();
    }
    let Some(key) = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(str::to_owned)
    else {
        return CompatError(Fault::new("auth.required", "A bearer key is required"))
            .into_response();
    };
    let (caller, identity) = match service.authenticate(&key).await {
        Ok(found) => found,
        Err(fault) => return CompatError(fault).into_response(),
    };
    request.extensions_mut().insert(caller);
    request.extensions_mut().insert(identity);
    let mut response = next.run(request).await;
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    response
}
fn require(caller: &Caller, scope: &str) -> Compat<()> {
    let scope: Scope = serde_json::from_value(json!(scope))
        .map_err(|_| Fault::new("auth.scopeMissing", "Unknown scope"))?;
    if caller.hasScope(&scope) {
        return Ok(());
    }
    Err(Fault::new(
        "auth.scopeMissing",
        "The caller lacks the scope this operation requires",
    )
    .param("scope", json!(scope))
    .into())
}
fn unixSeconds() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}

async fn listModels(
    Extension(caller): Extension<Caller>,
    State(service): State<Arc<Service>>,
) -> Compat<Json<Value>> {
    require(&caller, "models:read")?;
    let mut data = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let page = service.models(&caller, after.as_deref()).await?;
        for model in page.items.iter().filter(|model| model.enabled) {
            data.push(json!({
                "id": model.model,
                "object": "model",
                "created": 0,
                "owned_by": "armillary",
                "armillary": {
                    "revision": model.revision,
                    "aliases": model.aliases,
                    "capabilities": model.capabilities,
                    "contextTokens": model.contextTokens,
                    "maxOutputTokens": model.maxOutputTokens,
                    "inputs": model.inputs,
                    "controls": model.controls,
                },
            }));
        }
        match page.next {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    Ok(Json(json!({"object":"list","data":data})))
}

fn invalid(pointer: &str, message: impl Into<String>) -> Fault {
    Fault::new("request.invalid", message).param("pointer", json!(pointer))
}
/// The text of an OpenAI content value: a string, or text parts. Image,
/// audio and file parts are refused until model calls carry media.
fn contentText(content: &Value, pointer: &str) -> Result<Option<String>> {
    match content {
        Value::Null => Ok(None),
        Value::String(text) => Ok(Some(text.clone())),
        Value::Array(parts) => {
            let mut text = String::new();
            for (index, part) in parts.iter().enumerate() {
                match part["type"].as_str() {
                    Some("text") => text.push_str(part["text"].as_str().unwrap_or_default()),
                    Some(other) => {
                        return Err(invalid(
                            &format!("{pointer}/{index}"),
                            format!("Content part {other} is not supported by this entry"),
                        ));
                    }
                    None => {
                        return Err(invalid(
                            &format!("{pointer}/{index}"),
                            "Content part needs a type",
                        ));
                    }
                }
            }
            Ok(Some(text))
        }
        _ => Err(invalid(
            pointer,
            "Content must be a string or an array of parts",
        )),
    }
}
fn textBlock(kind: &str, text: String) -> ContentBlock {
    ContentBlock {
        kind: kind.into(),
        text: Some(text),
        toolCall: None,
        toolResult: None,
        artifact: None,
        nativeTool: None,
    }
}
/// A chat completion request as a native model call and the model it names.
fn nativeRequest(body: &Value) -> Result<(String, ModelCallRequest)> {
    let model = body["model"]
        .as_str()
        .filter(|model| !model.is_empty())
        .ok_or_else(|| invalid("/model", "model is required"))?
        .to_owned();
    let mut system: Vec<String> = Vec::new();
    let mut messages: Vec<ModelCallMessage> = Vec::new();
    let mut toolNames: BTreeMap<String, String> = BTreeMap::new();
    let list = body["messages"]
        .as_array()
        .ok_or_else(|| invalid("/messages", "messages must be an array"))?;
    for (index, message) in list.iter().enumerate() {
        let pointer = format!("/messages/{index}");
        let content = contentText(&message["content"], &format!("{pointer}/content"))?;
        match message["role"].as_str() {
            Some("system" | "developer") => system.extend(content),
            Some("user") => {
                if let Some(text) = content.filter(|text| !text.is_empty()) {
                    messages.push(ModelCallMessage {
                        role: "user".into(),
                        blocks: vec![textBlock("text", text)],
                    });
                }
            }
            Some("assistant") => {
                let mut blocks = Vec::new();
                if let Some(reasoning) = message["reasoning_content"]
                    .as_str()
                    .filter(|text| !text.is_empty())
                {
                    blocks.push(textBlock("reasoning", reasoning.into()));
                }
                if let Some(text) = content.filter(|text| !text.is_empty()) {
                    blocks.push(textBlock("text", text));
                }
                for (number, call) in message["tool_calls"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .enumerate()
                {
                    let at = format!("{pointer}/tool_calls/{number}");
                    let id = call["id"]
                        .as_str()
                        .ok_or_else(|| invalid(&format!("{at}/id"), "Tool call needs an id"))?;
                    let name = call["function"]["name"].as_str().ok_or_else(|| {
                        invalid(&format!("{at}/function/name"), "Tool call needs a name")
                    })?;
                    let arguments = match &call["function"]["arguments"] {
                        Value::String(text) => {
                            serde_json::from_str(text).unwrap_or_else(|_| json!(text))
                        }
                        Value::Null => json!({}),
                        other => other.clone(),
                    };
                    toolNames.insert(id.into(), name.into());
                    blocks.push(ContentBlock {
                        kind: "toolCall".into(),
                        text: None,
                        toolCall: Some(ToolCall {
                            id: id.into(),
                            name: name.into(),
                            arguments,
                        }),
                        toolResult: None,
                        artifact: None,
                        nativeTool: None,
                    });
                }
                if !blocks.is_empty() {
                    messages.push(ModelCallMessage {
                        role: "assistant".into(),
                        blocks,
                    });
                }
            }
            Some("tool") => {
                let callId = message["tool_call_id"].as_str().ok_or_else(|| {
                    invalid(
                        &format!("{pointer}/tool_call_id"),
                        "Tool message needs tool_call_id",
                    )
                })?;
                let name = toolNames
                    .get(callId)
                    .cloned()
                    .or_else(|| message["name"].as_str().map(str::to_owned))
                    .unwrap_or_default();
                let block = ContentBlock {
                    kind: "toolResult".into(),
                    text: None,
                    toolCall: None,
                    toolResult: Some(ToolResult {
                        callId: callId.into(),
                        name,
                        content: json!(content.unwrap_or_default()),
                        isError: false,
                        artifacts: Vec::new(),
                        receipt: None,
                        skill: None,
                    }),
                    artifact: None,
                    nativeTool: None,
                };
                // Results answering one assistant turn travel together.
                match messages.last_mut() {
                    Some(last) if last.role == "tool" => last.blocks.push(block),
                    _ => messages.push(ModelCallMessage {
                        role: "tool".into(),
                        blocks: vec![block],
                    }),
                }
            }
            _ => return Err(invalid(&format!("{pointer}/role"), "Unknown message role")),
        }
    }
    let tools: Vec<ModelCallTool> = body["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
        .map(|(index, tool)| {
            let function = &tool["function"];
            let name = function["name"].as_str().ok_or_else(|| {
                invalid(
                    &format!("/tools/{index}/function/name"),
                    "Tool needs a name",
                )
            })?;
            Ok(ModelCallTool {
                name: name.into(),
                description: function["description"].as_str().unwrap_or_default().into(),
                inputSchema: match &function["parameters"] {
                    Value::Null => json!({"type":"object","properties":{}}),
                    schema => schema.clone(),
                },
            })
        })
        .collect::<Result<_>>()?;
    let outputSchema = match body["response_format"]["type"].as_str() {
        Some("json_schema") => Some(body["response_format"]["json_schema"]["schema"].clone())
            .filter(|schema| !schema.is_null()),
        Some("json_object") => Some(json!({"type":"object"})),
        _ => None,
    };
    let maxOutputTokens = body["max_completion_tokens"]
        .as_u64()
        .or_else(|| body["max_tokens"].as_u64());
    let controls = body["armillary"]["controls"]
        .as_object()
        .map(|controls| controls.clone().into_iter().collect::<BTreeMap<_, _>>());
    let request = json!(ModelCallRequest {
        system: (!system.is_empty()).then(|| system.join("\n\n")),
        messages,
        after: None,
        tools: (!tools.is_empty()).then_some(tools),
        outputSchema,
        maxOutputTokens,
        controls,
    });
    ValidateDocument("ModelCallRequest", &request).map_err(|error| Fault::new("request.invalid", error))?;
    let request = serde_json::from_value(request)
        .map_err(|error| Fault::new("request.invalid", error.to_string()))?;
    Ok((model, request))
}

fn terminalStatus(status: &ModelCallStatus) -> bool {
    !matches!(status, ModelCallStatus::Queued | ModelCallStatus::Running)
}
fn quantity(call: &ModelCall, metric: &str) -> Option<u64> {
    call.usage.as_ref()?.quantities.iter().find_map(|quantity| {
        (quantity.metric == metric && quantity.unit == "token")
            .then(|| quantity.quantity.as_deref()?.parse().ok())
            .flatten()
    })
}
fn usage(call: &ModelCall) -> Value {
    let prompt = ["input", "cacheRead", "cacheWrite"]
        .iter()
        .filter_map(|metric| quantity(call, metric))
        .sum::<u64>();
    let completion = quantity(call, "output").unwrap_or(0);
    let reasoning = quantity(call, "reasoning").unwrap_or(0);
    // Reasoning is part of the completion unless the provider counted it inside output.
    let reasoningSeparate = call.usage.as_ref().is_some_and(|usage| {
        usage
            .quantities
            .iter()
            .any(|quantity| quantity.metric == "reasoning" && quantity.includedIn.is_none())
    });
    let completion = completion + if reasoningSeparate { reasoning } else { 0 };
    json!({
        "prompt_tokens": prompt,
        "completion_tokens": completion,
        "total_tokens": prompt + completion,
        "prompt_tokens_details": {"cached_tokens": quantity(call, "cacheRead").unwrap_or(0)},
        "completion_tokens_details": {"reasoning_tokens": reasoning},
    })
}
fn extension(call: &ModelCall) -> Value {
    json!({
        "callId": call.id,
        "route": call.model.route,
        "candidate": call.model.candidate,
        "providerModel": call.model.providerModel,
        "stopReason": call.stopReason,
        "cost": call.cost,
    })
}
/// The joined text and reasoning of a call's output, and its tool calls.
fn output(call: &ModelCall) -> (String, String, Vec<Value>) {
    let (mut text, mut reasoning, mut tools) = (String::new(), String::new(), Vec::new());
    for block in call.output.iter().flat_map(|output| &output.blocks) {
        match block.kind.as_str() {
            "text" => text.push_str(block.text.as_deref().unwrap_or_default()),
            "reasoning" => reasoning.push_str(block.text.as_deref().unwrap_or_default()),
            "toolCall" => {
                if let Some(call) = &block.toolCall {
                    let arguments = match &call.arguments {
                        Value::String(text) => text.clone(),
                        other => other.to_string(),
                    };
                    tools.push(json!({
                        "id": call.id,
                        "type": "function",
                        "function": {"name": call.name, "arguments": arguments},
                    }));
                }
            }
            _ => {}
        }
    }
    (text, reasoning, tools)
}
fn finishReason(call: &ModelCall, hasTools: bool) -> &'static str {
    if hasTools {
        return "tool_calls";
    }
    let reason = call
        .stopReason
        .as_deref()
        .unwrap_or_default()
        .to_ascii_lowercase();
    if reason.contains("max") || reason.contains("length") {
        "length"
    } else if reason.contains("refus") || reason.contains("safety") || reason.contains("filter") {
        "content_filter"
    } else {
        "stop"
    }
}
fn callError(call: &ModelCall) -> CompatError {
    let fault = match &call.error {
        Some(error) => {
            let mut fault = Fault::new(&error.code, error.message.clone());
            *fault.params = error.params.clone();
            fault
        }
        None => Fault::new(
            "call.invalidTransition",
            format!("Call ended {:?}", call.status),
        ),
    };
    CompatError(fault)
}

async fn chatCompletion(
    Extension(caller): Extension<Caller>,
    Extension(identity): Extension<AuthIdentity>,
    State(service): State<Arc<Service>>,
    headers: HeaderMap,
    body: Body,
) -> Compat<Response> {
    require(&caller, "calls:write")?;
    let body = document(body)?;
    let (model, request) = nativeRequest(&body)?;
    let key = headers
        .get(HeaderIdempotencyKey)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
        .unwrap_or_else(id);
    let call = service
        .createModelCall(&caller, &model, &key, request)
        .await?;
    if body["stream"].as_bool() == Some(true) {
        let usage = body["stream_options"]["include_usage"].as_bool() == Some(true);
        return Ok(stream(service, caller, identity, call.id, model, usage)
            .await?
            .into_response());
    }
    let mut changed = service.subscribeModelCall(&call.id).await?;
    let call = loop {
        let current = service.modelCall(&caller, &call.id).await?;
        if terminalStatus(&current.status) {
            break current;
        }
        tokio::select! {
            _ = changed.changed() => {}
            _ = service.shutdown.cancelled() => {
                return Err(Fault::new("server.shuttingDown", "The server is stopping").into());
            }
        }
    };
    if call.status != ModelCallStatus::Completed {
        return Err(callError(&call));
    }
    let (text, reasoning, tools) = output(&call);
    let mut message = json!({"role":"assistant","content": (!text.is_empty()).then_some(&text)});
    if !reasoning.is_empty() {
        message["reasoning_content"] = json!(reasoning);
    }
    if !tools.is_empty() {
        message["tool_calls"] = json!(tools);
    }
    Ok(Json(json!({
        "id": call.id,
        "object": "chat.completion",
        "created": unixSeconds(),
        "model": model,
        "choices": [{"index":0,"message":message,"finish_reason":finishReason(&call, !tools.is_empty())}],
        "usage": usage(&call),
        "armillary": extension(&call),
    }))
    .into_response())
}

/// One chunk of the stream.
fn chunk(call: &str, model: &str, created: u64, choices: Value) -> Value {
    json!({"id":call,"object":"chat.completion.chunk","created":created,"model":model,"choices":choices})
}
fn data(value: &Value) -> sse::Event {
    sse::Event::default().data(value.to_string())
}
async fn deliver(sender: &mpsc::Sender<Frame>, frame: sse::Event) -> bool {
    matches!(
        tokio::time::timeout(FRAME_TIMEOUT, sender.send(Ok(frame))).await,
        Ok(Ok(()))
    )
}
/// The rest of `full` after what was already streamed, when the stream was a prefix.
fn remainder<'a>(full: &'a str, streamed: &str) -> &'a str {
    full.strip_prefix(streamed).unwrap_or_default()
}

async fn stream(
    service: Arc<Service>,
    caller: Caller,
    identity: AuthIdentity,
    call: String,
    model: String,
    includeUsage: bool,
) -> Result<impl IntoResponse> {
    let mut changed = service.subscribeModelCall(&call).await?;
    let mut deltas = service.modelCallDeltas(&caller, &call).await?;
    let mut revocations = service.revocationWatch();
    let created = unixSeconds();
    let (sender, receiver) = mpsc::channel::<Frame>(64);
    tokio::spawn(async move {
        let first = chunk(
            &call,
            &model,
            created,
            json!([{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]),
        );
        if !deliver(&sender, data(&first)).await {
            return;
        }
        let (mut text, mut reasoning) = (String::new(), String::new());
        loop {
            let current = match service.modelCall(&caller, &call).await {
                Ok(current) => current,
                Err(fault) => {
                    let error = withholdInternal(fault, &call).errorInfo(id());
                    deliver(&sender, data(&errorBody(&error))).await;
                    return;
                }
            };
            if terminalStatus(&current.status) {
                // Drain the deltas the worker sent before it finished.
                if let Some(receiver) = deltas.as_mut() {
                    while let Ok(event) = receiver.try_recv() {
                        if let Some(delta) = &event.delta {
                            let piece = delta.text.clone().unwrap_or_default();
                            match delta.kind.as_str() {
                                "reasoning" => reasoning.push_str(&piece),
                                _ => text.push_str(&piece),
                            }
                            let field = if delta.kind == "reasoning" {
                                "reasoning_content"
                            } else {
                                "content"
                            };
                            let value = chunk(
                                &call,
                                &model,
                                created,
                                json!([{"index":0,"delta":{field:piece},"finish_reason":null}]),
                            );
                            if !deliver(&sender, data(&value)).await {
                                return;
                            }
                        }
                    }
                }
                finish(
                    &sender,
                    &current,
                    &model,
                    created,
                    &text,
                    &reasoning,
                    includeUsage,
                )
                .await;
                return;
            }
            let delta = async {
                match deltas.as_mut() {
                    Some(receiver) => receiver.recv().await.ok(),
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                _ = sender.closed() => return,
                _ = service.shutdown.cancelled() => return,
                _ = changed.changed() => {}
                received = delta => match received {
                    Some(event) => {
                        let Some(delta) = &event.delta else { continue };
                        let piece = delta.text.clone().unwrap_or_default();
                        let field = match delta.kind.as_str() {
                            "reasoning" => { reasoning.push_str(&piece); "reasoning_content" }
                            "text" => { text.push_str(&piece); "content" }
                            _ => continue,
                        };
                        let value = chunk(&call, &model, created, json!([{"index":0,"delta":{field:piece},"finish_reason":null}]));
                        if !deliver(&sender, data(&value)).await {
                            return;
                        }
                    }
                    None => deltas = None,
                },
                _ = revocations.changed() => {
                    if let Err(fault) = stillAuthenticated(&service, &identity).await {
                        let error = fault.errorInfo(id());
                        deliver(&sender, data(&errorBody(&error))).await;
                        return;
                    }
                }
            }
        }
    });
    Ok(
        Sse::new(tokio_stream::wrappers::ReceiverStream::new(receiver))
            .keep_alive(sse::KeepAlive::new().interval(KEEP_ALIVE)),
    )
}

/// The end of a stream: what the live deltas missed, the tool calls, the
/// finish reason, the usage and the `armillary` object, then `[DONE]`.
async fn finish(
    sender: &mpsc::Sender<Frame>,
    call: &ModelCall,
    model: &str,
    created: u64,
    text: &str,
    reasoning: &str,
    includeUsage: bool,
) {
    if call.status != ModelCallStatus::Completed {
        let CompatError(fault) = callError(call);
        let error = withholdInternal(fault, &call.id).errorInfo(call.id.clone());
        deliver(sender, data(&errorBody(&error))).await;
        deliver(sender, sse::Event::default().data("[DONE]")).await;
        return;
    }
    let (fullText, fullReasoning, tools) = output(call);
    let mut delta = serde_json::Map::new();
    let missedReasoning = remainder(&fullReasoning, reasoning);
    if !missedReasoning.is_empty() {
        delta.insert("reasoning_content".into(), json!(missedReasoning));
    }
    let missedText = remainder(&fullText, text);
    if !missedText.is_empty() {
        delta.insert("content".into(), json!(missedText));
    }
    if !tools.is_empty() {
        let indexed: Vec<Value> = tools
            .iter()
            .enumerate()
            .map(|(index, tool)| {
                let mut tool = tool.clone();
                tool["index"] = json!(index);
                tool
            })
            .collect();
        delta.insert("tool_calls".into(), json!(indexed));
    }
    if !delta.is_empty() {
        let value = chunk(
            &call.id,
            model,
            created,
            json!([{"index":0,"delta":delta,"finish_reason":null}]),
        );
        if !deliver(sender, data(&value)).await {
            return;
        }
    }
    let mut last = chunk(
        &call.id,
        model,
        created,
        json!([{"index":0,"delta":{},"finish_reason":finishReason(call, !tools.is_empty())}]),
    );
    last["armillary"] = extension(call);
    if !deliver(sender, data(&last)).await {
        return;
    }
    if includeUsage {
        let mut value = chunk(&call.id, model, created, json!([]));
        value["usage"] = usage(call);
        if !deliver(sender, data(&value)).await {
            return;
        }
    }
    deliver(sender, sse::Event::default().data("[DONE]")).await;
}
