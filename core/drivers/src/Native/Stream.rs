use super::*;
use ArmillaryProtocol::{
    ContentBlock, Message, ModelBinding, NativeResponsePayload, NativeStreamEvent, ToolCall,
};
use std::collections::{BTreeMap, BTreeSet};

pub(super) struct Sse {
    Limit: usize,
    Pending: Vec<u8>,
    Data: Vec<String>,
    Event: Option<String>,
    Id: Option<String>,
}
impl Default for Sse {
    fn default() -> Self {
        Self::WithLimit(MaxFrame)
    }
}
impl Sse {
    pub fn WithLimit(Limit: usize) -> Self {
        Self {
            Limit: Limit.min(MaxBytes),
            Pending: vec![],
            Data: vec![],
            Event: None,
            Id: None,
        }
    }
    pub fn Finish(&self) -> Result<()> {
        if !self.Pending.is_empty() || !self.Data.is_empty() {
            return Err(Error("Native stream ended inside a frame"));
        }
        Ok(())
    }
    pub fn Push(&mut self, Bytes: &[u8]) -> Result<Vec<NativeStreamEvent>> {
        self.Pending.extend_from_slice(Bytes);
        let mut Result = Vec::new();
        while let Some(End) = self.Pending.iter().position(|Byte| *Byte == b'\n') {
            let Line: Vec<_> = self.Pending.drain(..=End).collect();
            let Line = std::str::from_utf8(&Line)
                .map_err(|_| Error("Invalid stream UTF-8"))?
                .trim_end_matches(['\r', '\n']);
            if Line.is_empty() {
                if !self.Data.is_empty() {
                    Result.push(NativeStreamEvent {
                        Data: std::mem::take(&mut self.Data).join("\n"),
                        Event: self.Event.take(),
                        Id: self.Id.take(),
                    });
                }
            } else if !Line.starts_with(':') {
                // SSE: a line without a colon is a field name with an empty value.
                let (Key, Value) = Line.split_once(':').unwrap_or((Line, ""));
                // SSE: one leading space is a separator, not part of the value.
                let Value = Value.strip_prefix(' ').unwrap_or(Value);
                match Key {
                    "data" => self.Data.push(Value.into()),
                    "event" => self.Event = Some(Value.into()),
                    "id" => self.Id = Some(Value.into()),
                    _ => {}
                }
            }
            if self.Data.iter().map(String::len).sum::<usize>() > self.Limit
                || self.Event.as_ref().is_some_and(|Event| Event.len() > 256)
                || self
                    .Id
                    .as_ref()
                    .is_some_and(|Identifier| Identifier.len() > 512)
            {
                return Err(Error("Stream frame exceeds its limit"));
            }
        }
        if self.Pending.len() > self.Limit {
            return Err(Error("Stream line exceeds its limit"));
        }
        Ok(Result)
    }
}

/// Fields of a message delta whose value is delivered in pieces.
const TextFields: &[&str] = &["content", "refusal", "reasoning", "reasoning_content"];

/// Append one piece of a text field. Absent and null targets start empty.
pub(super) fn Append(Target: &mut Value, Piece: &str) -> Result<()> {
    match Target {
        Value::String(Text) => Text.push_str(Piece),
        Value::Null => *Target = json!(Piece),
        _ => return Err(Error("Conflicting native stream fragments")),
    }
    Ok(())
}

/// Structural union of stream fragments. Scalars are stated once: a repeated
/// value must equal the first. Text delivered in pieces goes through `append`.
pub(super) fn Merge(Target: &mut Value, Fragment: &Value) -> Result<()> {
    match (Target, Fragment) {
        (Value::Object(TargetMap), Value::Object(FragmentMap)) => {
            for (Key, Value) in FragmentMap {
                if let Some(Old) = TargetMap.get_mut(Key) {
                    Merge(Old, Value)?;
                } else {
                    TargetMap.insert(Key.clone(), Value.clone());
                }
            }
        }
        (Value::Array(TargetItems), Value::Array(FragmentItems)) => {
            TargetItems.extend(FragmentItems.clone())
        }
        (_, Value::Null) => {}
        (Current, Incoming) if Current == Incoming => {}
        (Current, Incoming) if Current.is_null() => *Current = Incoming.clone(),
        _ => return Err(Error("Conflicting native stream fragments")),
    }
    Ok(())
}

/// One streamed tool-call fragment: `function.arguments` is the only field
/// delivered in pieces; identity, type and name follow `merge`.
fn MergeCall(Target: &mut Value, mut Fragment: Value) -> Result<()> {
    let Arguments = Fragment
        .get_mut("function")
        .and_then(Value::as_object_mut)
        .and_then(|Function| Function.remove("arguments"));
    Merge(Target, &Fragment)?;
    match Arguments {
        None | Some(Value::Null) => Ok(()),
        Some(Value::String(Piece)) => {
            if Target["function"].is_null() {
                Target["function"] = json!({});
            }
            let Function = Target["function"]
                .as_object_mut()
                .ok_or_else(|| Error("Invalid tool fragment"))?;
            Append(Function.entry("arguments").or_insert(Value::Null), &Piece)
        }
        Some(_) => Err(Error("Invalid tool fragment arguments")),
    }
}

pub(super) struct Chat {
    pub Done: bool,
    pub Message: Value,
    pub Usage: Value,
    pub Finish: Option<String>,
    pub Payload: NativeResponsePayload,
    Calls: BTreeMap<u64, Value>,
    Size: usize,
    Model: String,
    ReportedTier: Option<String>,
    pub UsageMapper: fn(&Value) -> ArmillaryProtocol::GatewayUsage,
    Wire: &'static History::ChatWire,
    NamedTool: Option<String>,
}

/// Function the sent request forces through a named `tool_choice`.
pub(super) fn NamedChoice(Body: &Value) -> Option<String> {
    let Choice = &Body["tool_choice"];
    if Choice["type"] != "function" {
        return None;
    }
    Choice["function"]["name"].as_str().map(str::to_owned)
}

impl Chat {
    pub fn New(Binding: &ModelBinding, Wire: &'static History::ChatWire) -> Self {
        Self {
            Wire,
            ReportedTier: None,
            UsageMapper: crate::Usage::Chat,
            Done: false,
            Message: json!({"role":"assistant","content":""}),
            Usage: Value::Null,
            Finish: None,
            Payload: NativeResponsePayload {
                Version: "1".into(),
                Response: None,
                Events: vec![],
                Continuation: Value::Null,
            },
            Calls: BTreeMap::new(),
            Size: 0,
            Model: Binding.ProviderModel.clone(),
            NamedTool: None,
        }
    }
    /// Expect the single call a named `tool_choice` forces. Providers following
    /// the Chat Completions contract end such a call with `stop`.
    pub fn Forcing(mut self, Name: Option<String>) -> Self {
        self.NamedTool = Name;
        self
    }
    fn ForcedCompletion(&self) -> bool {
        self.Finish.as_deref() == Some("stop")
            && self.NamedTool.as_deref().is_some_and(|Name| {
                self.Message["tool_calls"]
                    .as_array()
                    .is_some_and(|Calls| Calls.len() == 1 && Calls[0]["function"]["name"] == Name)
            })
    }
    pub async fn Event(&mut self, Event: NativeStreamEvent, Sink: &dyn EventSink) -> Result<()> {
        if self.Done {
            return Err(Error("Native data followed completion"));
        }
        self.Size += Event.Data.len();
        if self.Size > MaxBytes
            || self.Payload.Events.len() >= ArmillaryServerPorts::Limits::NativeStreamEvents
        {
            return Err(Error("Native event history exceeds its limit"));
        }
        let Data = Event.Data.clone();
        self.Payload.Events.push(Event);
        if Data == "[DONE]" {
            self.Done = true;
            return Ok(());
        }
        let Value: Value =
            serde_json::from_str(&Data).map_err(|_| Error("Invalid native JSON event"))?;
        self.Identity(&Value)?;
        if let Some(Tier) = crate::Usage::Tier(&Value) {
            self.ReportedTier = Some(Tier);
        }
        if Value["usage"].is_object() {
            self.Usage = Value["usage"].clone();
            let mut Usage = (self.UsageMapper)(&self.Usage);
            Usage.ReportedTier = self.ReportedTier.clone().or(Usage.ReportedTier);
            Sink.Usage(&Usage).await?;
        }
        let Choices = Value["choices"]
            .as_array()
            .ok_or_else(|| Error("Missing stream choices"))?;
        if Choices.len() > 1 {
            return Err(Error("Multiple candidates require a different profile"));
        }
        for Choice in Choices {
            if Choice["index"].as_u64() != Some(0) {
                return Err(Error("Unexpected candidate index"));
            }
            if self.Finish.is_some() {
                return Err(Error("Candidate data followed its finish reason"));
            }
            let Delta = Choice["delta"]
                .as_object()
                .ok_or_else(|| Error("Missing stream delta"))?;
            for (Key, Value) in Delta {
                match Key.as_str() {
                    "role" => {
                        if !Value.is_null() && Value != "assistant" {
                            return Err(Error("Unexpected response role"));
                        }
                    }
                    "tool_calls" => {
                        if !Value.is_null() {
                            for Call in Value
                                .as_array()
                                .ok_or_else(|| Error("Invalid tool fragments"))?
                            {
                                let Index = Call["index"]
                                    .as_u64()
                                    .filter(|Number| *Number < 32)
                                    .ok_or_else(|| Error("Invalid tool fragment index"))?;
                                let mut Fragment = Call.clone();
                                Fragment
                                    .as_object_mut()
                                    .ok_or_else(|| Error("Invalid tool fragment"))?
                                    .remove("index");
                                MergeCall(self.Calls.entry(Index).or_insert(json!({})), Fragment)?;
                            }
                        }
                    }
                    _ => {
                        if Value.is_null() {
                            continue;
                        }
                        let Slot = self
                            .Message
                            .as_object_mut()
                            .expect("message")
                            .entry(Key.clone())
                            .or_insert(Value::Null);
                        if TextFields.contains(&Key.as_str()) {
                            let Text = Value.as_str().ok_or_else(|| {
                                Error("Non-text delta requires a different profile")
                            })?;
                            Append(Slot, Text)?;
                            Sink.Emit(
                                if Key == "content" || Key == "refusal" {
                                    "Model.Text"
                                } else {
                                    "Model.Reasoning"
                                },
                                json!({"Text":Text}),
                            )
                            .await?;
                        } else {
                            Merge(Slot, Value)?;
                        }
                    }
                }
            }
            if let Some(Reason) = Choice.get("finish_reason").filter(|Value| !Value.is_null()) {
                self.Finish = Some(
                    Reason
                        .as_str()
                        .ok_or_else(|| Error("Invalid finish reason"))?
                        .into(),
                );
            }
        }
        Ok(())
    }
    fn Identity(&self, Value: &Value) -> Result<()> {
        if Value.get("error").is_some() {
            return Err(Fault::New(
                "Model.RemoteError",
                "Native endpoint reported an error",
            ));
        }
        if Value.get("model").is_some_and(|Model| Model != &self.Model) {
            return Err(Error("Response model differs from the selected model"));
        }
        Ok(())
    }
    pub async fn Response(&mut self, Raw: String, Sink: &dyn EventSink) -> Result<()> {
        let Value: Value =
            serde_json::from_str(&Raw).map_err(|_| Error("Invalid native response JSON"))?;
        self.Identity(&Value)?;
        let Choices = Value["choices"]
            .as_array()
            .filter(|Items| Items.len() == 1)
            .ok_or_else(|| Error("Response must have exactly one candidate"))?;
        let Choice = &Choices[0];
        if Choice["index"].as_u64() != Some(0) {
            return Err(Error("Unexpected candidate index"));
        }
        self.Message = Choice["message"].clone();
        self.Finish = Choice["finish_reason"].as_str().map(str::to_owned);
        self.Usage = Value["usage"].clone();
        let mut Usage = (self.UsageMapper)(&self.Usage);
        Usage.ReportedTier = crate::Usage::Tier(&Value).or(Usage.ReportedTier);
        Sink.Usage(&Usage).await?;
        for (Key, Kind) in [
            ("content", "Model.Text"),
            ("refusal", "Model.Text"),
            ("reasoning", "Model.Reasoning"),
            ("reasoning_content", "Model.Reasoning"),
        ] {
            if Key == "reasoning_content"
                && self
                    .Message
                    .get("reasoning")
                    .is_some_and(|Value| !Value.is_null())
            {
                continue;
            }
            if let Some(Text) = self.Message[Key].as_str() {
                Sink.Emit(Kind, json!({"Text":Text})).await?;
            }
        }
        self.Payload.Response = Some(Raw);
        self.Done = true;
        Ok(())
    }
    pub fn Finish(mut self) -> Result<(Message, u64, NativeResponsePayload)> {
        if !self.Done
            || !matches!(
                self.Finish.as_deref(),
                Some("stop" | "length" | "tool_calls")
            )
        {
            return Err(Error("Native response has no supported terminal outcome"));
        }
        if !self.Calls.is_empty() {
            self.Message["tool_calls"] = json!(
                std::mem::take(&mut self.Calls)
                    .into_values()
                    .collect::<Vec<_>>()
            );
        }
        let Message = Projection(&self.Message, self.Wire)?;
        if Message.Blocks.iter().any(|Block| Block.Kind == "ToolCall")
            && self.Finish.as_deref() != Some("tool_calls")
            && !self.ForcedCompletion()
        {
            return Err(Error("Incomplete native tool calls cannot execute"));
        }
        let Estimate = ArmillaryServerPorts::StableJson::ToVec(&self.Message)
            .expect("JSON")
            .len() as u64;
        let Output = self.Usage["completion_tokens"]
            .as_u64()
            // A response that reports no output count is charged the size estimate of what it returned.
            .unwrap_or(Estimate.div_ceil(4).max(1));
        self.Payload.Continuation = json!({"message":self.Message});
        Ok((Message, Output, self.Payload))
    }
}

/// DeepSeek web tool calls, before the answer they informed; citations become
/// the sources of a search that reported none.
fn ServerToolCalls(Value: &Value, Message: &mut Message) {
    let mut Found = Vec::new();
    for Step in Value["server_tool_calls"].as_array().into_iter().flatten() {
        for Call in Step["calls"].as_array().into_iter().flatten() {
            let Action = &Call["action"];
            let Queries: Vec<&str> = Action["queries"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .chain(Action["query"].as_str())
                .collect();
            let Input = if Queries.is_empty() {
                crate::OptionalText(&Action["url"]).to_owned()
            } else {
                Queries.join("\n")
            };
            // The call type names the declared tool; the action says whether it searched or read a page.
            let Tool = if Queries.is_empty() && Action["url"].is_string() {
                "deepseek_read_url"
            } else {
                "deepseek_web_search"
            };
            let mut Sources: Vec<(String, String)> = Call["sources"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|Source| {
                    Some((
                        Source["url"].as_str()?.to_owned(),
                        crate::OptionalText(&Source["title"]).to_owned(),
                    ))
                })
                .collect();
            if let Some(Url) = Call["page"]["url"].as_str() {
                Sources.push((
                    Url.to_owned(),
                    crate::OptionalText(&Call["page"]["title"]).to_owned(),
                ));
            }
            let Failed = Call.get("error").is_some_and(|Error| !Error.is_null())
                || Call["status"]
                    .as_str()
                    .is_some_and(|Status| Status != "completed");
            Found.push(HostedTools::Activity(
                Tool,
                crate::TextOr(&Call["id"], "server"),
                &Input,
                Failed,
                Sources,
                "",
            ));
        }
    }
    let Cited: Vec<(String, String)> = Value["annotations"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|Note| {
            let Citation = &Note["url_citation"];
            Some((
                Citation["url"].as_str()?.to_owned(),
                crate::OptionalText(&Citation["title"]).to_owned(),
            ))
        })
        .collect();
    if !Cited.is_empty()
        && let Some(Search) = Found
            .iter_mut()
            .filter_map(|Block| Block.NativeTool.as_mut())
            .find(|Activity| Activity.Sources.is_none())
    {
        Search.Sources = HostedTools::Activity("search", "search", "", false, Cited, "")
            .NativeTool
            .and_then(|Fresh| Fresh.Sources);
    }
    for (Index, Block) in Found.into_iter().enumerate() {
        Message.Blocks.insert(Index, Block);
    }
}
pub(super) fn Projection(Value: &Value, Wire: &History::ChatWire) -> Result<Message> {
    let Named = Wire.Calls == History::CallWire::Named;
    if Value["role"] != "assistant" {
        return Err(Error("Native response is not an assistant message"));
    }
    let mut Message = ArmillaryServerPorts::TextMessage("Assistant", "");
    Message.Blocks.clear();
    for (Key, Kind) in [
        ("content", "Text"),
        ("refusal", "Text"),
        (Wire.ResponseReasoning, "Reasoning"),
        ("reasoning_content", "Reasoning"),
    ] {
        if Key == "reasoning_content"
            && Value.get("reasoning").is_some_and(|Value| !Value.is_null())
        {
            continue;
        }
        if let Some(Text) = Value.get(Key).filter(|Value| !Value.is_null()) {
            let Text = Text
                .as_str()
                .ok_or_else(|| Error("Non-text content requires a different profile"))?;
            if !Text.is_empty() {
                Message.Blocks.push(ContentBlock {
                    Kind: Kind.into(),
                    Text: Some(Text.into()),
                    ToolCall: None,
                    ToolResult: None,
                    Artifact: None,
                    NativeTool: None,
                });
            }
        }
    }
    ServerToolCalls(Value, &mut Message);
    let mut Ids = BTreeSet::new();
    if let Some(Calls) = Value.get("tool_calls").filter(|Value| !Value.is_null()) {
        let Calls = Calls
            .as_array()
            .filter(|Items| Items.len() <= 32)
            .ok_or_else(|| Error("Invalid native tools"))?;
        for Call in Calls {
            if !Named && Call["type"] != "function" {
                return Err(Error("Native server tools require a different profile"));
            }
            let Name = Call["function"]["name"]
                .as_str()
                .filter(|Text| !Text.is_empty() && Text.len() <= 256)
                .ok_or_else(|| Error("Invalid native function name"))?;
            let Id = if Named {
                ArmillaryServerPorts::Id()
            } else {
                Call["id"]
                    .as_str()
                    .filter(|Text| !Text.is_empty() && Text.len() <= 256)
                    .ok_or_else(|| Error("Invalid native tool ID"))?
                    .to_owned()
            };
            if !Ids.insert(Id.clone()) {
                return Err(Error("Duplicate native tool ID"));
            }
            let Arguments = if Named {
                Call["function"]["arguments"].clone()
            } else {
                serde_json::from_str(
                    Call["function"]["arguments"]
                        .as_str()
                        .ok_or_else(|| Error("Invalid native tool arguments"))?,
                )
                .map_err(|_| Error("Incomplete native tool arguments"))?
            };
            if !Arguments.is_object() {
                return Err(Error("Function arguments must be an object"));
            }
            Message.Blocks.push(ContentBlock {
                Kind: "ToolCall".into(),
                Text: None,
                ToolCall: Some(ToolCall {
                    Id,
                    Name: Name.into(),
                    Arguments,
                }),
                ToolResult: None,
                Artifact: None,
                NativeTool: None,
            });
        }
    }
    Ok(Message)
}

#[cfg(test)]
mod FramingTests {
    use super::*;
    #[test]
    fn FragmentedUtf8MultilineCrlfFramesAndLimits() {
        let Wire = ": keepalive\r\nevent: delta\r\nid: 7\r\ndata: {\"text\":\"星\",\r\ndata: \"future\":true}\r\n\r\ndata: [DONE]\n\n";
        let mut Parser = Sse::default();
        let mut Events = Vec::new();
        for Byte in Wire.as_bytes() {
            Events.extend(Parser.Push(&[*Byte]).unwrap());
        }
        assert_eq!(Events.len(), 2);
        assert_eq!(Events[0].Event.as_deref(), Some("delta"));
        assert_eq!(Events[0].Id.as_deref(), Some("7"));
        assert_eq!(
            serde_json::from_str::<Value>(&Events[0].Data).unwrap(),
            json!({"text":"星","future":true})
        );
        assert_eq!(Events[1].Data, "[DONE]");
        assert!(Sse::default().Push(&vec![b'a'; MaxFrame + 1]).is_err());
        assert!(Sse::default().Push(&[255, b'\n']).is_err());
    }
    #[test]
    fn RepeatedCallIdentityIsStatedOnceAndOnlyArgumentsAppend() {
        let mut Call = json!({});
        for Fragment in [
            json!({"id":"call_1","type":"function","function":{"name":"Read","arguments":""}}),
            json!({"id":"call_1","type":"function","function":{"name":"Read","arguments":"{\"path\":"}}),
            json!({"type":"function","function":{"arguments":"\"a\"}"}}),
        ] {
            MergeCall(&mut Call, Fragment).unwrap();
        }
        assert_eq!(
            Call,
            json!({"id":"call_1","type":"function","function":{"name":"Read","arguments":"{\"path\":\"a\"}"}})
        );
        assert!(MergeCall(&mut Call, json!({"id":"call_2"})).is_err());
        assert!(MergeCall(&mut Call, json!({"function":{"name":"Write"}})).is_err());
        assert!(MergeCall(&mut Call, json!({"function":{"arguments":1}})).is_err());
        let mut Text = json!("");
        Append(&mut Text, "a").unwrap();
        Append(&mut Text, "a").unwrap();
        assert_eq!(Text, "aa");
    }
}
