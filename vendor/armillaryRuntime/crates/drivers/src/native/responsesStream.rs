//! Ordered Responses events and authoritative output items, without chat conversion.
use super::*;
use armillaryProtocol::{
    ContentBlock, Message, NativeResponsePayload, NativeStreamEvent, ToolCall,
};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default)]
pub(super) struct Responses {
    tools: BTreeSet<String>,
    terminal: Option<Value>,
    response: Option<String>,
    events: Vec<NativeStreamEvent>,
    id: Option<String>,
    sequence: Option<u64>,
    // Only display deltas are emitted early. Tools come exclusively from a validated terminal response.
    deltas: BTreeMap<(usize, usize, String), String>,
    arguments: BTreeMap<usize, String>,
}
fn invalid(message: &str) -> Fault {
    error(message)
}
fn index(value: &Value, key: &str) -> Result<usize> {
    value[key]
        .as_u64()
        .filter(|number| *number < 65536)
        .map(|number| number as usize)
        .ok_or_else(|| invalid("Invalid Responses output index"))
}
fn text(value: &Value) -> Result<&str> {
    value
        .as_str()
        .ok_or_else(|| invalid("Invalid Responses text"))
}
fn block(message: &mut Message, kind: &str, value: &Value) -> Result<()> {
    let text = text(value)?;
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
    Ok(())
}
fn projection(response: &Value, tools: &BTreeSet<String>) -> Result<Message> {
    if response["object"] != "response" || response["id"].as_str().is_none_or(str::is_empty) {
        return Err(invalid("Invalid Responses identity"));
    }
    let complete = response["status"] == "completed";
    if !complete
        && !(response["status"] == "incomplete"
            && response["incomplete_details"]["reason"] == "max_output_tokens")
    {
        return Err(invalid("Responses operation did not complete successfully"));
    }
    if response.get("error").is_some_and(|value| !value.is_null()) {
        return Err(invalid("Responses operation failed"));
    }
    let output = response["output"]
        .as_array()
        .ok_or_else(|| invalid("Responses output items are missing"))?;
    let mut message = armillaryCore::textMessage("assistant", "");
    message.blocks.clear();
    let mut ids = BTreeSet::new();
    let mut itemIds = BTreeSet::new();
    let mut citations = vec![];
    for item in output {
        if let Some(id) = item.get("id") {
            let id = text(id)?;
            if id.is_empty() || id.len() > 256 || !itemIds.insert(id) {
                return Err(invalid("Invalid or duplicate native output item identity"));
            }
        }
        match item["type"].as_str() {
            Some("message") => {
                if item["role"] != "assistant" {
                    return Err(invalid("Responses message is not an assistant message"));
                }
                for part in item["content"]
                    .as_array()
                    .ok_or_else(|| invalid("Responses message content is missing"))?
                {
                    match part["type"].as_str() {
                        Some("output_text") => {
                            block(&mut message, "text", &part["text"])?;
                            citations.extend(
                                part["annotations"]
                                    .as_array()
                                    .into_iter()
                                    .flatten()
                                    .filter(|note| note["type"] == "url_citation")
                                    .cloned(),
                            );
                        }
                        Some("refusal") => block(&mut message, "text", &part["refusal"])?,
                        _ => {
                            return Err(invalid(
                                "Responses content requires an implemented media profile",
                            ));
                        }
                    }
                }
            }
            Some("reasoning") => {
                if let Some(summary) = item.get("summary") {
                    for part in summary
                        .as_array()
                        .ok_or_else(|| invalid("Invalid reasoning summary"))?
                    {
                        if part["type"] != "summary_text" {
                            return Err(invalid("Unsupported reasoning summary content"));
                        }
                        block(&mut message, "reasoning", &part["text"])?;
                    }
                }
                // Opaque encrypted_content and provider extensions are replayed verbatim.
            }
            Some("compaction") => {}
            Some(
                "web_search_call"
                | "file_search_call"
                | "code_interpreter_call"
                | "image_generation_call",
            ) => {
                super::responsesTools::validateItem(item, tools)?;
                message.blocks.extend(super::responsesTools::activity(item));
                if item["type"] == "image_generation_call" && item["status"] == "completed" {
                    // Filled through the Session artifact publisher before output is accepted.
                    message.blocks.push(ContentBlock {
                        kind: "artifact".into(),
                        text: None,
                        toolCall: None,
                        toolResult: None,
                        artifact: None,
                        nativeTool: None,
                    });
                }
            }
            Some("function_call") => {
                if !complete
                    || item
                        .get("status")
                        .is_some_and(|status| status != "completed")
                {
                    return Err(invalid("Incomplete Responses function call cannot execute"));
                }
                let id = text(&item["call_id"])?;
                let name = text(&item["name"])?;
                if id.is_empty()
                    || id.len() > 256
                    || name.is_empty()
                    || name.len() > 256
                    || !ids.insert(id.to_owned())
                    || ids.len() > 32
                {
                    return Err(invalid(
                        "Invalid or duplicate Responses function call identity",
                    ));
                }
                let arguments: Value = serde_json::from_str(text(&item["arguments"])?)
                    .map_err(|_| invalid("Incomplete Responses function arguments"))?;
                if !arguments.is_object() {
                    return Err(invalid("Responses function arguments must be an object"));
                }
                message.blocks.push(ContentBlock {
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
            _ => {
                return Err(invalid(
                    "Responses output requires an implemented native tool or media profile",
                ));
            }
        }
    }
    // Cited pages are the sources of a search that reported none of its own.
    if let Some(search) = message
        .blocks
        .iter_mut()
        .filter_map(|block| block.nativeTool.as_mut())
        .find(|activity| activity.tool == "web_search" && activity.sources.is_none())
    {
        let mut seen = BTreeSet::new();
        let cited = citations.iter().filter_map(|note| {
            let url = note["url"].as_str()?;
            seen.insert(url.to_owned()).then(|| {
                (
                    url.to_owned(),
                    note["title"].as_str().unwrap_or_default().to_owned(),
                )
            })
        });
        search.sources = super::hostedTools::activity("web_search", "search", "", false, cited, "")
            .nativeTool
            .and_then(|fresh| fresh.sources);
    }
    Ok(message)
}
impl Responses {
    pub fn new(definitions: &Value) -> Self {
        Self {
            tools: definitions
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|item| item["type"].as_str())
                .map(str::to_owned)
                .collect(),
            ..Self::default()
        }
    }
    pub fn frameLimit(&self) -> usize {
        if self.tools.contains("image_generation") {
            MAX_BYTES
        } else {
            MAX_FRAME
        }
    }
    pub fn done(&self) -> bool {
        self.terminal.is_some()
    }
    async fn accept(&mut self, value: Value, sink: &dyn EventSink, emit: bool) -> Result<()> {
        if self.done() {
            return Err(invalid("Duplicate Responses terminal event"));
        }
        // Usage remains observable even when a failed/incomplete operation cannot be executed.
        sink.usage(&crate::usage::responsesWithTools(&value))
            .await?;
        if let Some(id) = &self.id
            && value["id"].as_str() != Some(id)
        {
            return Err(invalid("Responses stream changed response identity"));
        }
        let message = projection(&value, &self.tools)?;
        for ((outputIndex, contentIndex, field), delta) in &self.deltas {
            let item = &value["output"][*outputIndex];
            let expected = match field.as_str() {
                "reasoning" => &item["summary"][*contentIndex]["text"],
                "refusal" => &item["content"][*contentIndex]["refusal"],
                _ => &item["content"][*contentIndex]["text"],
            };
            if expected.as_str() != Some(delta) {
                return Err(invalid(
                    "Responses terminal content differs from streamed content",
                ));
            }
        }
        for (outputIndex, delta) in &self.arguments {
            if value["output"][*outputIndex]["arguments"].as_str() != Some(delta) {
                return Err(invalid(
                    "Responses terminal arguments differ from streamed arguments",
                ));
            }
        }
        if emit {
            for block in &message.blocks {
                if let Some(text) = &block.text {
                    sink.emit(
                        if block.kind == "reasoning" {
                            "model.reasoning"
                        } else {
                            "model.text"
                        },
                        json!({"text":text}),
                    )
                    .await?;
                }
            }
        }
        self.terminal = Some(value);
        Ok(())
    }
    pub async fn response(&mut self, raw: String, sink: &dyn EventSink) -> Result<()> {
        let value = serde_json::from_str(&raw).map_err(|_| invalid("Invalid Responses JSON"))?;
        self.accept(value, sink, true).await?;
        self.response = Some(raw);
        Ok(())
    }
    pub async fn event(&mut self, event: NativeStreamEvent, sink: &dyn EventSink) -> Result<()> {
        if self.done() {
            return Err(invalid("Responses data follows its terminal event"));
        }
        if event.data.len() > self.frameLimit()
            || self.events.len() >= armillaryCore::limits::NATIVE_STREAM_EVENTS
        {
            return Err(invalid("Responses event limit exceeded"));
        }
        let value: Value = serde_json::from_str(&event.data)
            .map_err(|_| invalid("Invalid Responses event JSON"))?;
        let kind = text(&value["type"])?;
        if event.event.as_deref().is_some_and(|name| name != kind) {
            return Err(invalid("Responses SSE event type differs from data"));
        }
        if let Some(seq) = value.get("sequence_number")
            && kind.starts_with("response.")
        {
            let seq = seq
                .as_u64()
                .ok_or_else(|| invalid("Invalid Responses sequence number"))?;
            if self.sequence.is_some_and(|last| seq <= last) {
                return Err(invalid("Responses stream sequence did not advance"));
            }
            self.sequence = Some(seq);
        }
        match kind {
            "response.created" | "response.in_progress" => {
                let id = text(&value["response"]["id"])?;
                if id.is_empty() || self.id.as_ref().is_some_and(|old| old != id) {
                    return Err(invalid("Responses stream changed response identity"));
                }
                self.id = Some(id.into());
            }
            "response.output_text.delta"
            | "response.refusal.delta"
            | "response.reasoning_summary_text.delta" => {
                let outputIndex = index(&value, "output_index")?;
                let reasoning = kind == "response.reasoning_summary_text.delta";
                let contentIndex = index(
                    &value,
                    if reasoning {
                        "summary_index"
                    } else {
                        "content_index"
                    },
                )?;
                let field = if reasoning {
                    "reasoning"
                } else if kind == "response.refusal.delta" {
                    "refusal"
                } else {
                    "text"
                };
                let delta = text(&value["delta"])?;
                self.deltas
                    .entry((outputIndex, contentIndex, field.into()))
                    .or_default()
                    .push_str(delta);
                sink.emit(
                    if reasoning {
                        "model.reasoning"
                    } else {
                        "model.text"
                    },
                    json!({"text":delta}),
                )
                .await?;
            }
            "response.function_call_arguments.delta" => {
                let outputIndex = index(&value, "output_index")?;
                self.arguments
                    .entry(outputIndex)
                    .or_default()
                    .push_str(text(&value["delta"])?);
            }
            "response.completed" | "response.incomplete" | "response.failed" => {
                let expected = kind.strip_prefix("response.").expect("matched prefix");
                if value["response"]["status"] != expected {
                    return Err(invalid("Responses terminal event has conflicting status"));
                }
                self.accept(value["response"].clone(), sink, false).await?;
            }
            "error" => return Err(invalid("Responses stream returned an error")),
            _ => {} // Preserve future events, but never infer authority from an unknown event.
        }
        self.events.push(event);
        Ok(())
    }
    pub fn finish(self) -> Result<(Message, u64, NativeResponsePayload)> {
        let value = self
            .terminal
            .ok_or_else(|| invalid("Responses stream ended without a terminal response"))?;
        let message = projection(&value, &self.tools)?;
        // A response that reports no output count is charged the size estimate of what it returned.
        let output = value["usage"]["output_tokens"].as_u64().unwrap_or_else(|| {
            armillaryCore::stableJson::toVec(&value["output"])
                .expect("JSON")
                .len()
                .div_ceil(4)
                .max(1) as u64
        });
        let payload = NativeResponsePayload {
            version: "1".into(),
            response: self.response,
            events: self.events,
            continuation: json!({"id":value["id"],"output":value["output"]}),
        };
        Ok((message, output, payload))
    }
}
