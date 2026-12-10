use super::*;
use armillaryProtocol::{
    ContentBlock, Message, ModelBinding, NativeResponsePayload, NativeStreamEvent, ToolCall,
};
use std::collections::{BTreeMap, BTreeSet};

pub(super) struct Sse {
    limit: usize,
    pending: Vec<u8>,
    data: Vec<String>,
    event: Option<String>,
    id: Option<String>,
}
impl Default for Sse {
    fn default() -> Self {
        Self::withLimit(MAX_FRAME)
    }
}
impl Sse {
    pub fn withLimit(limit: usize) -> Self {
        Self {
            limit: limit.min(MAX_BYTES),
            pending: vec![],
            data: vec![],
            event: None,
            id: None,
        }
    }
    pub fn finish(&self) -> Result<()> {
        if !self.pending.is_empty() || !self.data.is_empty() {
            return Err(error("Native stream ended inside a frame"));
        }
        Ok(())
    }
    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<NativeStreamEvent>> {
        self.pending.extend_from_slice(bytes);
        let mut result = Vec::new();
        while let Some(end) = self.pending.iter().position(|byte| *byte == b'\n') {
            let line: Vec<_> = self.pending.drain(..=end).collect();
            let line = std::str::from_utf8(&line)
                .map_err(|_| error("Invalid stream UTF-8"))?
                .trim_end_matches(['\r', '\n']);
            if line.is_empty() {
                if !self.data.is_empty() {
                    result.push(NativeStreamEvent {
                        data: std::mem::take(&mut self.data).join("\n"),
                        event: self.event.take(),
                        id: self.id.take(),
                    });
                }
            } else if !line.starts_with(':') {
                // SSE: a line without a colon is a field name with an empty value.
                let (key, value) = line.split_once(':').unwrap_or((line, ""));
                // SSE: one leading space is a separator, not part of the value.
                let value = value.strip_prefix(' ').unwrap_or(value);
                match key {
                    "data" => self.data.push(value.into()),
                    "event" => self.event = Some(value.into()),
                    "id" => self.id = Some(value.into()),
                    _ => {}
                }
            }
            if self.data.iter().map(String::len).sum::<usize>() > self.limit
                || self.event.as_ref().is_some_and(|event| event.len() > 256)
                || self
                    .id
                    .as_ref()
                    .is_some_and(|identifier| identifier.len() > 512)
            {
                return Err(error("Stream frame exceeds its limit"));
            }
        }
        if self.pending.len() > self.limit {
            return Err(error("Stream line exceeds its limit"));
        }
        Ok(result)
    }
}

/// Fields of a message delta whose value is delivered in pieces.
const TEXT_FIELDS: &[&str] = &["content", "refusal", "reasoning", "reasoning_content"];

/// Append one piece of a text field. Absent and null targets start empty.
pub(super) fn append(target: &mut Value, piece: &str) -> Result<()> {
    match target {
        Value::String(text) => text.push_str(piece),
        Value::Null => *target = json!(piece),
        _ => return Err(error("Conflicting native stream fragments")),
    }
    Ok(())
}

/// Structural union of stream fragments. Scalars are stated once: a repeated
/// value must equal the first. Text delivered in pieces goes through `append`.
pub(super) fn merge(target: &mut Value, fragment: &Value) -> Result<()> {
    match (target, fragment) {
        (Value::Object(targetMap), Value::Object(fragmentMap)) => {
            for (key, value) in fragmentMap {
                if let Some(old) = targetMap.get_mut(key) {
                    merge(old, value)?;
                } else {
                    targetMap.insert(key.clone(), value.clone());
                }
            }
        }
        (Value::Array(targetItems), Value::Array(fragmentItems)) => {
            targetItems.extend(fragmentItems.clone())
        }
        (_, Value::Null) => {}
        (current, incoming) if current == incoming => {}
        (current, incoming) if current.is_null() => *current = incoming.clone(),
        _ => return Err(error("Conflicting native stream fragments")),
    }
    Ok(())
}

/// One streamed tool-call fragment: `function.arguments` is the only field
/// delivered in pieces; identity, type and name follow `merge`.
fn mergeCall(target: &mut Value, mut fragment: Value) -> Result<()> {
    let arguments = fragment
        .get_mut("function")
        .and_then(Value::as_object_mut)
        .and_then(|function| function.remove("arguments"));
    merge(target, &fragment)?;
    match arguments {
        None | Some(Value::Null) => Ok(()),
        Some(Value::String(piece)) => {
            if target["function"].is_null() {
                target["function"] = json!({});
            }
            let function = target["function"]
                .as_object_mut()
                .ok_or_else(|| error("Invalid tool fragment"))?;
            append(function.entry("arguments").or_insert(Value::Null), &piece)
        }
        Some(_) => Err(error("Invalid tool fragment arguments")),
    }
}

pub(super) struct Chat {
    pub done: bool,
    pub message: Value,
    pub usage: Value,
    pub finish: Option<String>,
    pub payload: NativeResponsePayload,
    calls: BTreeMap<u64, Value>,
    size: usize,
    model: String,
    pub usageMapper: fn(&Value) -> armillaryProtocol::GatewayUsage,
    wire: &'static history::ChatWire,
    namedTool: Option<String>,
}

/// Function the sent request forces through a named `tool_choice`.
pub(super) fn namedChoice(body: &Value) -> Option<String> {
    let choice = &body["tool_choice"];
    if choice["type"] != "function" {
        return None;
    }
    choice["function"]["name"].as_str().map(str::to_owned)
}

impl Chat {
    pub fn new(binding: &ModelBinding, wire: &'static history::ChatWire) -> Self {
        Self {
            wire,
            usageMapper: crate::usage::chat,
            done: false,
            message: json!({"role":"assistant","content":""}),
            usage: Value::Null,
            finish: None,
            payload: NativeResponsePayload {
                version: "1".into(),
                response: None,
                events: vec![],
                continuation: Value::Null,
            },
            calls: BTreeMap::new(),
            size: 0,
            model: binding.providerModel.clone(),
            namedTool: None,
        }
    }
    /// Expect the single call a named `tool_choice` forces. Providers following
    /// the Chat Completions contract end such a call with `stop`.
    pub fn forcing(mut self, name: Option<String>) -> Self {
        self.namedTool = name;
        self
    }
    fn forcedCompletion(&self) -> bool {
        self.finish.as_deref() == Some("stop")
            && self.namedTool.as_deref().is_some_and(|name| {
                self.message["tool_calls"]
                    .as_array()
                    .is_some_and(|calls| calls.len() == 1 && calls[0]["function"]["name"] == name)
            })
    }
    pub async fn event(&mut self, event: NativeStreamEvent, sink: &dyn EventSink) -> Result<()> {
        if self.done {
            return Err(error("Native data followed completion"));
        }
        self.size += event.data.len();
        if self.size > MAX_BYTES
            || self.payload.events.len() >= armillaryCore::limits::NATIVE_STREAM_EVENTS
        {
            return Err(error("Native event history exceeds its limit"));
        }
        let data = event.data.clone();
        self.payload.events.push(event);
        if data == "[DONE]" {
            self.done = true;
            return Ok(());
        }
        let value: Value =
            serde_json::from_str(&data).map_err(|_| error("Invalid native JSON event"))?;
        self.identity(&value)?;
        if value["usage"].is_object() {
            self.usage = value["usage"].clone();
            sink.usage(&(self.usageMapper)(&self.usage)).await?;
        }
        let choices = value["choices"]
            .as_array()
            .ok_or_else(|| error("Missing stream choices"))?;
        if choices.len() > 1 {
            return Err(error("Multiple candidates require a different profile"));
        }
        for choice in choices {
            if choice["index"].as_u64() != Some(0) {
                return Err(error("Unexpected candidate index"));
            }
            if self.finish.is_some() {
                return Err(error("Candidate data followed its finish reason"));
            }
            let delta = choice["delta"]
                .as_object()
                .ok_or_else(|| error("Missing stream delta"))?;
            for (key, value) in delta {
                match key.as_str() {
                    "role" => {
                        if !value.is_null() && value != "assistant" {
                            return Err(error("Unexpected response role"));
                        }
                    }
                    "tool_calls" => {
                        if !value.is_null() {
                            for call in value
                                .as_array()
                                .ok_or_else(|| error("Invalid tool fragments"))?
                            {
                                let index = call["index"]
                                    .as_u64()
                                    .filter(|number| *number < 32)
                                    .ok_or_else(|| error("Invalid tool fragment index"))?;
                                let mut fragment = call.clone();
                                fragment
                                    .as_object_mut()
                                    .ok_or_else(|| error("Invalid tool fragment"))?
                                    .remove("index");
                                mergeCall(self.calls.entry(index).or_insert(json!({})), fragment)?;
                            }
                        }
                    }
                    _ => {
                        if value.is_null() {
                            continue;
                        }
                        let slot = self
                            .message
                            .as_object_mut()
                            .expect("message")
                            .entry(key.clone())
                            .or_insert(Value::Null);
                        if TEXT_FIELDS.contains(&key.as_str()) {
                            let text = value.as_str().ok_or_else(|| {
                                error("Non-text delta requires a different profile")
                            })?;
                            append(slot, text)?;
                            sink.emit(
                                if key == "content" || key == "refusal" {
                                    "model.text"
                                } else {
                                    "model.reasoning"
                                },
                                json!({"text":text}),
                            )
                            .await?;
                        } else {
                            merge(slot, value)?;
                        }
                    }
                }
            }
            if let Some(reason) = choice.get("finish_reason").filter(|value| !value.is_null()) {
                self.finish = Some(
                    reason
                        .as_str()
                        .ok_or_else(|| error("Invalid finish reason"))?
                        .into(),
                );
            }
        }
        Ok(())
    }
    fn identity(&self, value: &Value) -> Result<()> {
        if value.get("error").is_some() {
            return Err(Fault::new(
                "model.remoteError",
                "Native endpoint reported an error",
            ));
        }
        if value.get("model").is_some_and(|model| model != &self.model) {
            return Err(error("Response model differs from the selected model"));
        }
        Ok(())
    }
    pub async fn response(&mut self, raw: String, sink: &dyn EventSink) -> Result<()> {
        let value: Value =
            serde_json::from_str(&raw).map_err(|_| error("Invalid native response JSON"))?;
        self.identity(&value)?;
        let choices = value["choices"]
            .as_array()
            .filter(|items| items.len() == 1)
            .ok_or_else(|| error("Response must have exactly one candidate"))?;
        let choice = &choices[0];
        if choice["index"].as_u64() != Some(0) {
            return Err(error("Unexpected candidate index"));
        }
        self.message = choice["message"].clone();
        self.finish = choice["finish_reason"].as_str().map(str::to_owned);
        self.usage = value["usage"].clone();
        sink.usage(&(self.usageMapper)(&self.usage)).await?;
        for (key, kind) in [
            ("content", "model.text"),
            ("refusal", "model.text"),
            ("reasoning", "model.reasoning"),
            ("reasoning_content", "model.reasoning"),
        ] {
            if key == "reasoning_content"
                && self
                    .message
                    .get("reasoning")
                    .is_some_and(|value| !value.is_null())
            {
                continue;
            }
            if let Some(text) = self.message[key].as_str() {
                sink.emit(kind, json!({"text":text})).await?;
            }
        }
        self.payload.response = Some(raw);
        self.done = true;
        Ok(())
    }
    pub fn finish(mut self) -> Result<(Message, u64, NativeResponsePayload)> {
        if !self.done
            || !matches!(
                self.finish.as_deref(),
                Some("stop" | "length" | "tool_calls")
            )
        {
            return Err(error("Native response has no supported terminal outcome"));
        }
        if !self.calls.is_empty() {
            self.message["tool_calls"] = json!(
                std::mem::take(&mut self.calls)
                    .into_values()
                    .collect::<Vec<_>>()
            );
        }
        let message = projection(&self.message, self.wire)?;
        if message.blocks.iter().any(|block| block.kind == "toolCall")
            && self.finish.as_deref() != Some("tool_calls")
            && !self.forcedCompletion()
        {
            return Err(error("Incomplete native tool calls cannot execute"));
        }
        let estimate = armillaryCore::stableJson::toVec(&self.message)
            .expect("JSON")
            .len() as u64;
        let output = self.usage["completion_tokens"]
            .as_u64()
            // A response that reports no output count is charged the size estimate of what it returned.
            .unwrap_or(estimate.div_ceil(4).max(1));
        self.payload.continuation = json!({"message":self.message});
        Ok((message, output, self.payload))
    }
}

/// DeepSeek web tool calls, before the answer they informed; citations become
/// the sources of a search that reported none.
fn serverToolCalls(value: &Value, message: &mut Message) {
    let mut found = Vec::new();
    for step in value["server_tool_calls"].as_array().into_iter().flatten() {
        for call in step["calls"].as_array().into_iter().flatten() {
            let action = &call["action"];
            let queries: Vec<&str> = action["queries"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .chain(action["query"].as_str())
                .collect();
            let input = if queries.is_empty() {
                action["url"].as_str().unwrap_or_default().to_owned()
            } else {
                queries.join("\n")
            };
            // The call type names the declared tool; the action says whether it searched or read a page.
            let tool = if queries.is_empty() && action["url"].is_string() {
                "deepseek_read_url"
            } else {
                "deepseek_web_search"
            };
            let mut sources: Vec<(String, String)> = call["sources"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|source| {
                    Some((
                        source["url"].as_str()?.to_owned(),
                        source["title"].as_str().unwrap_or_default().to_owned(),
                    ))
                })
                .collect();
            if let Some(url) = call["page"]["url"].as_str() {
                sources.push((
                    url.to_owned(),
                    call["page"]["title"]
                        .as_str()
                        .unwrap_or_default()
                        .to_owned(),
                ));
            }
            let failed = call.get("error").is_some_and(|error| !error.is_null())
                || call["status"]
                    .as_str()
                    .is_some_and(|status| status != "completed");
            found.push(hostedTools::activity(
                tool,
                call["id"].as_str().unwrap_or("server"),
                &input,
                failed,
                sources,
                "",
            ));
        }
    }
    let cited: Vec<(String, String)> = value["annotations"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|note| {
            let citation = &note["url_citation"];
            Some((
                citation["url"].as_str()?.to_owned(),
                citation["title"].as_str().unwrap_or_default().to_owned(),
            ))
        })
        .collect();
    if !cited.is_empty()
        && let Some(search) = found
            .iter_mut()
            .filter_map(|block| block.nativeTool.as_mut())
            .find(|activity| activity.sources.is_none())
    {
        search.sources = hostedTools::activity("search", "search", "", false, cited, "")
            .nativeTool
            .and_then(|fresh| fresh.sources);
    }
    for (index, block) in found.into_iter().enumerate() {
        message.blocks.insert(index, block);
    }
}
pub(super) fn projection(value: &Value, wire: &history::ChatWire) -> Result<Message> {
    let named = wire.calls == history::CallWire::Named;
    if value["role"] != "assistant" {
        return Err(error("Native response is not an assistant message"));
    }
    let mut message = armillaryCore::textMessage("assistant", "");
    message.blocks.clear();
    for (key, kind) in [
        ("content", "text"),
        ("refusal", "text"),
        (wire.responseReasoning, "reasoning"),
        ("reasoning_content", "reasoning"),
    ] {
        if key == "reasoning_content"
            && value.get("reasoning").is_some_and(|value| !value.is_null())
        {
            continue;
        }
        if let Some(text) = value.get(key).filter(|value| !value.is_null()) {
            let text = text
                .as_str()
                .ok_or_else(|| error("Non-text content requires a different profile"))?;
            if !text.is_empty() {
                message.blocks.push(ContentBlock {
                    kind: kind.into(),
                    text: Some(text.into()),
                    toolCall: None,
                    toolResult: None,
                    artifact: None,
                    nativeTool: None,
                });
            }
        }
    }
    serverToolCalls(value, &mut message);
    let mut ids = BTreeSet::new();
    if let Some(calls) = value.get("tool_calls").filter(|value| !value.is_null()) {
        let calls = calls
            .as_array()
            .filter(|items| items.len() <= 32)
            .ok_or_else(|| error("Invalid native tools"))?;
        for call in calls {
            if !named && call["type"] != "function" {
                return Err(error("Native server tools require a different profile"));
            }
            let name = call["function"]["name"]
                .as_str()
                .filter(|text| !text.is_empty() && text.len() <= 256)
                .ok_or_else(|| error("Invalid native function name"))?;
            let id = if named {
                armillaryCore::id()
            } else {
                call["id"]
                    .as_str()
                    .filter(|text| !text.is_empty() && text.len() <= 256)
                    .ok_or_else(|| error("Invalid native tool ID"))?
                    .to_owned()
            };
            if !ids.insert(id.clone()) {
                return Err(error("Duplicate native tool ID"));
            }
            let arguments = if named {
                call["function"]["arguments"].clone()
            } else {
                serde_json::from_str(
                    call["function"]["arguments"]
                        .as_str()
                        .ok_or_else(|| error("Invalid native tool arguments"))?,
                )
                .map_err(|_| error("Incomplete native tool arguments"))?
            };
            if !arguments.is_object() {
                return Err(error("Function arguments must be an object"));
            }
            message.blocks.push(ContentBlock {
                kind: "toolCall".into(),
                text: None,
                toolCall: Some(ToolCall {
                    id,
                    name: name.into(),
                    arguments,
                }),
                toolResult: None,
                artifact: None,
                nativeTool: None,
            });
        }
    }
    Ok(message)
}

#[cfg(test)]
mod framingTests {
    use super::*;
    #[test]
    fn fragmentedUtf8MultilineCrlfFramesAndLimits() {
        let wire = ": keepalive\r\nevent: delta\r\nid: 7\r\ndata: {\"text\":\"星\",\r\ndata: \"future\":true}\r\n\r\ndata: [DONE]\n\n";
        let mut parser = Sse::default();
        let mut events = Vec::new();
        for byte in wire.as_bytes() {
            events.extend(parser.push(&[*byte]).unwrap());
        }
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].event.as_deref(), Some("delta"));
        assert_eq!(events[0].id.as_deref(), Some("7"));
        assert_eq!(
            serde_json::from_str::<Value>(&events[0].data).unwrap(),
            json!({"text":"星","future":true})
        );
        assert_eq!(events[1].data, "[DONE]");
        assert!(Sse::default().push(&vec![b'a'; MAX_FRAME + 1]).is_err());
        assert!(Sse::default().push(&[255, b'\n']).is_err());
    }
    #[test]
    fn repeatedCallIdentityIsStatedOnceAndOnlyArgumentsAppend() {
        let mut call = json!({});
        for fragment in [
            json!({"id":"call_1","type":"function","function":{"name":"Read","arguments":""}}),
            json!({"id":"call_1","type":"function","function":{"name":"Read","arguments":"{\"path\":"}}),
            json!({"type":"function","function":{"arguments":"\"a\"}"}}),
        ] {
            mergeCall(&mut call, fragment).unwrap();
        }
        assert_eq!(
            call,
            json!({"id":"call_1","type":"function","function":{"name":"Read","arguments":"{\"path\":\"a\"}"}})
        );
        assert!(mergeCall(&mut call, json!({"id":"call_2"})).is_err());
        assert!(mergeCall(&mut call, json!({"function":{"name":"Write"}})).is_err());
        assert!(mergeCall(&mut call, json!({"function":{"arguments":1}})).is_err());
        let mut text = json!("");
        append(&mut text, "a").unwrap();
        append(&mut text, "a").unwrap();
        assert_eq!(text, "aa");
    }
}
