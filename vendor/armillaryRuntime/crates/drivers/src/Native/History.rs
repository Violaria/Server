use super::*;
use ArmillaryCore::{ToolSpec, Native::NativeResponses};
use ArmillaryProtocol::Message;
use std::collections::BTreeMap;

pub(super) fn prefix(context: &InferenceContext<'_>) -> Result<Vec<Value>> {
    let mut system: Vec<&str> = context.system().into_iter().collect();
    let memory = match context.session() {
        Some(session) => {
            let snapshot = &session.snapshot;
            if let Some(memory) = &snapshot.memoryContext {
                ArmillaryCore::Memory::validateContext(
                    memory,
                    snapshot,
                    &session.sessionId,
                    &session.runId,
                )?;
                system.push(&snapshot.prompts["memory"].content);
            }
            if snapshot.sourceMemoryContext.is_some()
                && let Some(prompt) = snapshot.prompts.get("sourceMemory")
            {
                system.push(&prompt.content);
            }
            snapshot.memoryContext.as_ref()
        }
        None => None,
    };
    let mut messages = Vec::new();
    if !system.is_empty() {
        messages.push(json!({"role":"system","content":system.join("\n\n")}));
    }
    if let Some(memory) = memory {
        messages.push(json!({"role":"user","content":ArmillaryCore::StableJson::toString(&json!({"memoryContext":memory})).expect("JSON")}));
    }
    Ok(messages)
}

/// How one chat wire format writes reasoning and tool calls. Each driver
/// declares the shape of its own API.
pub(super) struct ChatWire {
    /// Assistant field that carries reasoning text in request history.
    pub reasoning: &'static str,
    /// Assistant field a response delivers reasoning text in.
    pub responseReasoning: &'static str,
    pub calls: CallWire,
}
#[derive(PartialEq)]
pub(super) enum CallWire {
    /// Calls carry an identifier and JSON-text arguments; a result names its call.
    Identified,
    /// Calls carry only a function name and object arguments; a result names its function.
    Named,
}

/// A message in chat form. Media this request sends become content parts before
/// the text; any other medium, and provider activity from another model, become text.
pub(super) fn neutral(
    message: &Message,
    wire: &ChatWire,
    calls: &BTreeMap<String, String>,
    media: &Media::Media,
) -> Result<Value> {
    let named = wire.calls == CallWire::Named;
    let mut value = json!({"role":message.role,"content":""});
    let mut attached = vec![];
    let append = |value: &mut Value, text: &str| {
        let old = value["content"].as_str().unwrap_or_default();
        let joined = if old.is_empty() {
            text.to_owned()
        } else {
            format!("{old}\n{text}")
        };
        value["content"] = json!(joined);
    };
    for block in &message.blocks {
        match block.kind.as_str() {
            "text" | "reasoning" => {
                let field = if block.kind == "text" {
                    "content"
                } else {
                    wire.reasoning
                };
                let text = block
                    .text
                    .as_deref()
                    .ok_or_else(|| error("Text block has no content"))?;
                // The first text block finds the field absent and starts from the empty string.
                let old = value[field].as_str().unwrap_or_default().to_owned();
                value[field] = json!(old + text);
            }
            "toolCall" => {
                let call = block
                    .toolCall
                    .as_ref()
                    .ok_or_else(|| error("Invalid tool call"))?;
                if value.get("tool_calls").is_none() {
                    value["tool_calls"] = json!([]);
                }
                let encoded = if named {
                    json!({"function":{"name":call.name,"arguments":call.arguments}})
                } else {
                    json!({"id":call.id,"type":"function","function":{"name":call.name,"arguments":ArmillaryCore::StableJson::toString(&call.arguments).expect("JSON")}})
                };
                value["tool_calls"]
                    .as_array_mut()
                    .expect("array")
                    .push(encoded);
            }
            "toolResult" => {
                let result = block
                    .toolResult
                    .as_ref()
                    .ok_or_else(|| error("Invalid tool result"))?;
                if message.blocks.len() != 1 || message.role != "tool" {
                    return Err(error("Tool result requires its own message"));
                }
                value["content"] =
                    json!(ArmillaryCore::StableJson::toString(&result.content).expect("JSON"));
                if named {
                    value["tool_name"] = json!(
                        calls
                            .get(&result.callId)
                            .ok_or_else(|| error("Tool result has no matching call"))?
                    );
                } else {
                    value["tool_call_id"] = json!(result.callId);
                }
            }
            "artifact" if message.role == "user" => {
                let reference = block
                    .artifact
                    .as_ref()
                    .ok_or_else(|| error("Missing artifact"))?;
                match media.dataUrl(reference) {
                    Some(url) if reference.mediaType == "application/pdf" => attached.push(
                        json!({"type":"file","filename":format!("{}.pdf", reference.id),"file_data":url}),
                    ),
                    Some(url) => attached.push(json!({"type":"image_url","image_url":{"url":url}})),
                    None => append(&mut value, &Media::descriptor(reference)),
                }
            }
            "nativeTool" if message.role == "assistant" => {
                let activity = block
                    .nativeTool
                    .as_ref()
                    .ok_or_else(|| error("Missing provider tool activity"))?;
                append(&mut value, &Media::activityText(activity));
            }
            _ => {
                return Err(Fault::new(
                    "model.profileUnsupported",
                    "Content requires a different native execution profile",
                ));
            }
        }
    }
    if !attached.is_empty() {
        let text = value["content"].as_str().unwrap_or_default().to_owned();
        if !text.is_empty() {
            attached.push(json!({"type":"text","text":text}));
        }
        value["content"] = json!(attached);
    }
    Ok(value)
}
pub(super) fn tools(tools: &[ToolSpec]) -> Value {
    json!(tools.iter().map(|tool|json!({"type":"function","function":{"name":tool.name,"description":tool.description,"parameters":tool.inputSchema}})).collect::<Vec<_>>())
}
pub(super) fn neutralMessages(
    message: &Message,
    wire: &ChatWire,
    calls: &BTreeMap<String, String>,
    media: &Media::Media,
) -> Result<Vec<Value>> {
    // Runtime may group parallel tool results into one message; both native APIs
    // require one wire message per result, in the original block order.
    if message.role == "tool" {
        return message
            .blocks
            .iter()
            .map(|block| {
                if block.kind != "toolResult" {
                    return Err(error("Tool messages must contain tool results"));
                }
                let mut single = message.clone();
                single.blocks = vec![block.clone()];
                neutral(&single, wire, calls, media)
            })
            .collect();
    }
    Ok(vec![neutral(message, wire, calls, media)?])
}
pub(super) fn validate(
    context: &InferenceContext<'_>,
    messages: &[Message],
    format: &str,
    wire: &ChatWire,
) -> Result<()> {
    let mut calls = BTreeMap::new();
    for message in messages {
        ArmillaryCore::Native::validateReplay(context, message, format)?;
        for block in &message.blocks {
            if let Some(call) = &block.toolCall {
                calls.insert(call.id.clone(), call.name.clone());
            }
        }
        neutralMessages(message, wire, &calls, &Media::Media::default())?;
    }
    Ok(())
}
const SIGHT: &str = "Images that the user attaches are shown to you directly. You can see them.";

/// Tells a Session's model that it sees images, which open models do not know of themselves.
fn tellSight(context: &InferenceContext<'_>, encodes: &[&str], messages: &mut Vec<Value>) {
    let declared = &context.binding.capabilities;
    if context.session().is_none()
        || !encodes.contains(&"imageInput")
        || !declared.iter().any(|capability| capability == "imageInput")
    {
        return;
    }
    match messages.first_mut() {
        Some(first) if first["role"] == "system" => {
            let text = first["content"].as_str().unwrap_or_default();
            first["content"] = json!(format!("{text}\n\n{SIGHT}"));
        }
        _ => messages.insert(0, json!({"role":"system","content":SIGHT})),
    }
}

/// Validated history in one chat wire format, after the Session prefix.
pub(super) async fn encode(
    context: &InferenceContext<'_>,
    history: &[Message],
    native: &NativeResponses,
    format: &str,
    wire: &ChatWire,
    encodes: &[&str],
) -> Result<Vec<Value>> {
    let media = Media::Media::load(context, native, history, encodes, false).await?;
    let mut messages = prefix(context)?;
    tellSight(context, encodes, &mut messages);
    let mut calls = BTreeMap::new();
    for message in history {
        for block in &message.blocks {
            if let Some(call) = &block.toolCall {
                calls.insert(call.id.clone(), call.name.clone());
            }
        }
        if let Some(payload) = native.replay(context, message, format).await? {
            let message = payload
                .continuation
                .get("message")
                .filter(|message| message["role"] == "assistant")
                .ok_or_else(|| error("Native continuation is missing its assistant message"))?;
            // Citations describe the answer; provider tool calls are what the API reads back.
            let mut message = message.clone();
            if let Some(fields) = message.as_object_mut() {
                fields.remove("annotations");
            }
            messages.push(message);
        } else {
            messages.extend(neutralMessages(message, wire, &calls, &media)?);
        }
    }
    Ok(messages)
}
