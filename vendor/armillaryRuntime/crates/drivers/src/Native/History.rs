use super::*;
use ArmillaryCore::{Native::NativeResponses, ToolSpec};
use ArmillaryProtocol::Message;
use std::collections::BTreeMap;

/// The front of a request: the system texts and, when `messages` do not place
/// the recall frame themselves, the frame that goes before the conversation.
pub(super) struct Prefix<'a> {
    pub System: Vec<&'a str>,
    pub Recall: Option<String>,
}
pub(super) fn Parts<'a>(
    Context: &'a InferenceContext<'_>,
    Messages: &[Message],
) -> Result<Prefix<'a>> {
    let mut System: Vec<&str> = Context.System().into_iter().collect();
    let mut Recall = None;
    if let Some(Session) = Context.Session() {
        let Snapshot = &Session.Snapshot;
        if let Some(Memory) = &Snapshot.MemoryContext {
            ArmillaryCore::Memory::ValidateContext(
                Memory,
                Snapshot,
                &Session.SessionId,
                &Session.RunId,
            )?;
            System.push(&Snapshot.Prompts["Memory"].Content);
            let Placed = Messages
                .iter()
                .any(|Message| Message.Id.starts_with(ArmillaryCore::Memory::FramePrefix));
            if !Placed {
                Recall = Some(ArmillaryCore::Memory::FrameText(Memory));
            }
        }
        if Snapshot.SourceMemoryContext.is_some()
            && let Some(Prompt) = Snapshot.Prompts.get("SourceMemory")
        {
            System.push(&Prompt.Content);
        }
    }
    Ok(Prefix { System, Recall })
}
/// The front of a request in chat form: one system message, then the recall
/// frame when the messages do not place it.
pub(super) fn Prefix(Context: &InferenceContext<'_>, Messages: &[Message]) -> Result<Vec<Value>> {
    let Prefix { System, Recall } = Parts(Context, Messages)?;
    let mut Items = Vec::new();
    if !System.is_empty() {
        Items.push(json!({"role":"system","content":System.join("\n\n")}));
    }
    if let Some(Recall) = Recall {
        Items.push(json!({"role":"user","content":Recall}));
    }
    Ok(Items)
}

/// How one chat wire format writes reasoning and tool calls. Each driver
/// declares the shape of its own API.
pub(super) struct ChatWire {
    /// Assistant field that carries reasoning text in request history.
    pub Reasoning: &'static str,
    /// Assistant field a response delivers reasoning text in.
    pub ResponseReasoning: &'static str,
    pub Calls: CallWire,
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
pub(super) fn Neutral(
    Message: &Message,
    Wire: &ChatWire,
    Calls: &BTreeMap<String, String>,
    Media: &Media::Media,
) -> Result<Value> {
    let Named = Wire.Calls == CallWire::Named;
    let mut Value = json!({"role":super::Responses::WireRole(Message),"content":""});
    let mut Attached = vec![];
    let Append = |Value: &mut Value, Text: &str| {
        let Old = Value["content"].as_str().unwrap_or_default();
        let Joined = if Old.is_empty() {
            Text.to_owned()
        } else {
            format!("{Old}\n{Text}")
        };
        Value["content"] = json!(Joined);
    };
    for Block in &Message.Blocks {
        match Block.Kind.as_str() {
            "Text" | "Reasoning" => {
                let Field = if Block.Kind == "Text" {
                    "content"
                } else {
                    Wire.Reasoning
                };
                let Text = Block
                    .Text
                    .as_deref()
                    .ok_or_else(|| Error("Text block has no content"))?;
                // The first text block finds the field absent and starts from the empty string.
                let Old = Value[Field].as_str().unwrap_or_default().to_owned();
                Value[Field] = json!(Old + Text);
            }
            "ToolCall" => {
                let Call = Block
                    .ToolCall
                    .as_ref()
                    .ok_or_else(|| Error("Invalid tool call"))?;
                if Value.get("tool_calls").is_none() {
                    Value["tool_calls"] = json!([]);
                }
                let Encoded = if Named {
                    json!({"function":{"name":Call.Name,"arguments":Call.Arguments}})
                } else {
                    json!({"id":Call.Id,"type":"function","function":{"name":Call.Name,"arguments":ArmillaryCore::StableJson::ToString(&Call.Arguments).expect("JSON")}})
                };
                Value["tool_calls"]
                    .as_array_mut()
                    .expect("array")
                    .push(Encoded);
            }
            "ToolResult" => {
                let Result = Block
                    .ToolResult
                    .as_ref()
                    .ok_or_else(|| Error("Invalid tool result"))?;
                if Message.Blocks.len() != 1 || Message.Role != "Tool" {
                    return Err(Error("Tool result requires its own message"));
                }
                Value["content"] =
                    json!(ArmillaryCore::StableJson::ToString(&Result.Content).expect("JSON"));
                if Named {
                    Value["tool_name"] = json!(
                        Calls
                            .get(&Result.CallId)
                            .ok_or_else(|| Error("Tool result has no matching call"))?
                    );
                } else {
                    Value["tool_call_id"] = json!(Result.CallId);
                }
            }
            "Artifact" if Message.Role == "User" => {
                let Reference = Block
                    .Artifact
                    .as_ref()
                    .ok_or_else(|| Error("Missing artifact"))?;
                match Media.DataUrl(Reference) {
                    Some(Url) if Reference.MediaType == "application/pdf" => Attached.push(
                        json!({"type":"file","filename":format!("{}.pdf", Reference.Id),"file_data":Url}),
                    ),
                    Some(Url) => Attached.push(json!({"type":"image_url","image_url":{"url":Url}})),
                    None => Append(&mut Value, &Media::Descriptor(Reference)),
                }
            }
            "NativeTool" if Message.Role == "Assistant" => {
                let Activity = Block
                    .NativeTool
                    .as_ref()
                    .ok_or_else(|| Error("Missing provider tool activity"))?;
                Append(&mut Value, &Media::ActivityText(Activity));
            }
            _ => {
                return Err(Fault::New(
                    "Model.ProfileUnsupported",
                    "Content requires a different native execution profile",
                ));
            }
        }
    }
    if !Attached.is_empty() {
        let Text = Value["content"].as_str().unwrap_or_default().to_owned();
        if !Text.is_empty() {
            Attached.push(json!({"type":"text","text":Text}));
        }
        Value["content"] = json!(Attached);
    }
    Ok(Value)
}
pub(super) fn Tools(Tools: &[ToolSpec]) -> Value {
    json!(Tools.iter().map(|Tool|json!({"type":"function","function":{"name":Tool.Name,"description":Tool.Description,"parameters":Tool.InputSchema}})).collect::<Vec<_>>())
}
pub(super) fn NeutralMessages(
    Message: &Message,
    Wire: &ChatWire,
    Calls: &BTreeMap<String, String>,
    Media: &Media::Media,
) -> Result<Vec<Value>> {
    // Runtime may group parallel tool results into one message; both native APIs
    // require one wire message per result, in the original block order.
    if Message.Role == "Tool" {
        return Message
            .Blocks
            .iter()
            .map(|Block| {
                if Block.Kind != "ToolResult" {
                    return Err(Error("Tool messages must contain tool results"));
                }
                let mut Single = Message.clone();
                Single.Blocks = vec![Block.clone()];
                Neutral(&Single, Wire, Calls, Media)
            })
            .collect();
    }
    Ok(vec![Neutral(Message, Wire, Calls, Media)?])
}
pub(super) fn Validate(
    Context: &InferenceContext<'_>,
    Messages: &[Message],
    Format: &str,
    Wire: &ChatWire,
) -> Result<()> {
    let mut Calls = BTreeMap::new();
    for Message in Messages {
        ArmillaryCore::Native::ValidateReplay(Context, Message, Format)?;
        for Block in &Message.Blocks {
            if let Some(Call) = &Block.ToolCall {
                Calls.insert(Call.Id.clone(), Call.Name.clone());
            }
        }
        NeutralMessages(Message, Wire, &Calls, &Media::Media::default())?;
    }
    Ok(())
}
const Sight: &str = "Images that the user attaches are shown to you directly. You can see them.";

/// Tells a Session's model that it sees images, which open models do not know of themselves.
fn TellSight(Context: &InferenceContext<'_>, Encodes: &[&str], Messages: &mut Vec<Value>) {
    let Declared = &Context.Binding.Capabilities;
    if Context.Session().is_none()
        || !Encodes.contains(&"ImageInput")
        || !Declared.iter().any(|Capability| Capability == "ImageInput")
    {
        return;
    }
    match Messages.first_mut() {
        Some(First) if First["role"] == "system" => {
            let Text = First["content"].as_str().unwrap_or_default();
            First["content"] = json!(format!("{Text}\n\n{Sight}"));
        }
        _ => Messages.insert(0, json!({"role":"system","content":Sight})),
    }
}

/// Validated history in one chat wire format, after the Session prefix.
pub(super) async fn Encode(
    Context: &InferenceContext<'_>,
    History: &[Message],
    Native: &NativeResponses,
    Format: &str,
    Wire: &ChatWire,
    Encodes: &[&str],
) -> Result<Vec<Value>> {
    let Media = Media::Media::Load(Context, Native, History, Encodes, false).await?;
    let mut Messages = Prefix(Context, History)?;
    TellSight(Context, Encodes, &mut Messages);
    let mut Calls = BTreeMap::new();
    for Message in History {
        for Block in &Message.Blocks {
            if let Some(Call) = &Block.ToolCall {
                Calls.insert(Call.Id.clone(), Call.Name.clone());
            }
        }
        if let Some(Payload) = Native.Replay(Context, Message, Format).await? {
            let Message = Payload
                .Continuation
                .get("message")
                .filter(|Message| Message["role"] == "assistant")
                .ok_or_else(|| Error("Native continuation is missing its assistant message"))?;
            // Citations describe the answer; provider tool calls are what the API reads back.
            let mut Message = Message.clone();
            if let Some(Fields) = Message.as_object_mut() {
                Fields.remove("annotations");
            }
            Messages.push(Message);
        } else {
            Messages.extend(NeutralMessages(Message, Wire, &Calls, &Media)?);
        }
    }
    Ok(Messages)
}
