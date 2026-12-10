use super::*;
use ArmillaryProtocol::{
    ContentBlock, Message, NativeResponsePayload, NativeStreamEvent, ToolCall,
};
use std::collections::BTreeSet;
#[derive(Default)]
pub(super) struct Gemini {
    parts: Vec<Value>,
    finish: Option<String>,
    usage: Value,
    raw: Option<String>,
    events: Vec<NativeStreamEvent>,
    /// The candidate's grounding and URL context metadata, as last reported.
    grounding: Value,
    urlContext: Value,
}
impl Gemini {
    async fn accept(&mut self, value: &Value, sink: &dyn EventSink) -> Result<()> {
        if value.get("error").is_some() || value["promptFeedback"].get("blockReason").is_some() {
            return Err(error("GenerateContent request was blocked or failed"));
        }
        let mut observed = false;
        // Frames repeat cumulative counts but may omit some of them: a later frame
        // without thoughtsTokenCount has not unspent the thinking reported earlier.
        if let Some(usage) = value.get("usageMetadata").and_then(Value::as_object) {
            if !self.usage.is_object() {
                self.usage = json!({});
            }
            let merged = self.usage.as_object_mut().expect("usage object");
            for (key, count) in usage {
                merged.insert(key.clone(), count.clone());
            }
            observed = true;
        }
        for candidate in value["candidates"].as_array().into_iter().flatten() {
            if let Some(grounding) = candidate.get("groundingMetadata") {
                self.grounding = grounding.clone();
                observed = true;
            }
            if let Some(urls) = candidate.get("urlContextMetadata") {
                self.urlContext = urls.clone();
            }
        }
        if observed && !self.usage.is_null() {
            // Each search query the model runs is billed, cited or not.
            let mut usage = crate::Usage::gemini(&self.usage);
            let searches = self.grounding["webSearchQueries"]
                .as_array()
                .map_or(0, Vec::len) as u64;
            super::HostedTools::meter(&mut usage, "webSearch", "request", searches);
            sink.usage(&usage).await?;
        }
        let candidates = value["candidates"]
            .as_array()
            .ok_or_else(|| error("GenerateContent candidates are missing"))?;
        if candidates.len() > 1 {
            return Err(error(
                "Multiple GenerateContent candidates require another profile",
            ));
        }
        if let Some(candidate) = candidates.first() {
            if candidate.get("index").is_some_and(|index| index != 0) {
                return Err(error("Unexpected GenerateContent candidate index"));
            }
            if let Some(parts) = candidate["content"].get("parts") {
                let parts = parts
                    .as_array()
                    .ok_or_else(|| error("Invalid GenerateContent parts"))?;
                if self.finish.is_some() && !parts.is_empty() {
                    return Err(error("GenerateContent content followed finishReason"));
                }
                if candidate["content"]
                    .get("role")
                    .is_some_and(|role| role != "model")
                {
                    return Err(error("GenerateContent response role is not model"));
                }
                for part in parts {
                    if let Some(text) = part.get("text") {
                        sink.emit(if part["thought"]==true{"model.reasoning"}else{"model.text"},json!({"text":text.as_str().ok_or_else(||error("Invalid GenerateContent text"))?})).await?;
                    }
                    self.parts.push(part.clone());
                }
            }
            if let Some(reason) = candidate.get("finishReason") {
                if self.finish.is_some() {
                    return Err(error("Duplicate GenerateContent finish reason"));
                }
                self.finish = Some(
                    reason
                        .as_str()
                        .ok_or_else(|| error("Invalid GenerateContent finish reason"))?
                        .into(),
                );
            }
        }
        Ok(())
    }
    pub async fn response(&mut self, raw: String, sink: &dyn EventSink) -> Result<()> {
        let value =
            serde_json::from_str(&raw).map_err(|_| error("Invalid GenerateContent JSON"))?;
        self.accept(&value, sink).await?;
        self.raw = Some(raw);
        Ok(())
    }
    pub async fn event(&mut self, event: NativeStreamEvent, sink: &dyn EventSink) -> Result<()> {
        if self.events.len() >= ArmillaryCore::Limits::NATIVE_STREAM_EVENTS {
            return Err(error("GenerateContent event limit exceeded"));
        }
        let value = serde_json::from_str(&event.data)
            .map_err(|_| error("Invalid GenerateContent stream JSON"))?;
        self.accept(&value, sink).await?;
        self.events.push(event);
        Ok(())
    }
    /// Search and URL context the candidate reports: sources go to the search
    /// the model made, or to a search block of their own before the answer.
    fn attachGrounding(&self, message: &mut Message) {
        let queries: Vec<&str> = self.grounding["webSearchQueries"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        let sources: Vec<(String, String)> = self.grounding["groundingChunks"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|chunk| {
                let web = &chunk["web"];
                Some((
                    web["uri"].as_str()?.to_owned(),
                    web["title"].as_str().unwrap_or_default().to_owned(),
                ))
            })
            .collect();
        let suggestions = self.grounding["searchEntryPoint"]["renderedContent"]
            .as_str()
            .filter(|html| html.len() <= 65536)
            .map(str::to_owned);
        if !queries.is_empty() || !sources.is_empty() {
            let existing = message.blocks.iter_mut().find_map(|block| {
                block
                    .nativeTool
                    .as_mut()
                    .filter(|activity| activity.tool == "googleSearch")
            });
            match existing {
                Some(activity) => {
                    let fresh = super::HostedTools::activity(
                        "googleSearch",
                        "search",
                        "",
                        false,
                        sources,
                        "",
                    );
                    activity.sources = fresh.nativeTool.and_then(|fresh| fresh.sources);
                    activity.suggestions = suggestions;
                }
                None => {
                    let mut block = super::HostedTools::activity(
                        "googleSearch",
                        "search",
                        &queries.join("; "),
                        false,
                        sources,
                        "",
                    );
                    if let Some(activity) = block.nativeTool.as_mut() {
                        activity.suggestions = suggestions;
                    }
                    message.blocks.insert(0, block);
                }
            }
        }
        let urls: Vec<&Value> = self.urlContext["urlMetadata"]
            .as_array()
            .into_iter()
            .flatten()
            .collect();
        if !urls.is_empty()
            && !message.blocks.iter().any(|block| {
                block
                    .nativeTool
                    .as_ref()
                    .is_some_and(|activity| activity.tool == "urlContext")
            })
        {
            let failed = urls
                .iter()
                .all(|url| url["urlRetrievalStatus"] != "URL_RETRIEVAL_STATUS_SUCCESS");
            let sources = urls
                .iter()
                .filter_map(|url| Some((url["retrievedUrl"].as_str()?.to_owned(), String::new())));
            message.blocks.insert(
                0,
                super::HostedTools::activity("urlContext", "urls", "", failed, sources, ""),
            );
        }
    }
    pub fn finish(self) -> Result<(Message, u64, NativeResponsePayload)> {
        if !matches!(self.finish.as_deref(), Some("STOP" | "MAX_TOKENS")) {
            return Err(error(
                "GenerateContent response has no successful terminal outcome",
            ));
        }
        let mut message = ArmillaryCore::textMessage("assistant", "");
        message.blocks.clear();
        let mut calls = vec![];
        let mut ids = BTreeSet::new();
        let mut pendingCode = String::new();
        let mut serverCalls = std::collections::BTreeMap::<String, Value>::new();
        for part in &self.parts {
            if let Some(text) = part.get("text") {
                let text = text
                    .as_str()
                    .ok_or_else(|| error("Invalid GenerateContent text"))?;
                if !text.is_empty() {
                    message.blocks.push(ContentBlock {
                        kind: if part["thought"] == true {
                            "reasoning"
                        } else {
                            "text"
                        }
                        .into(),
                        text: Some(text.into()),
                        toolCall: None,
                        toolResult: None,
                        artifact: None,
                        nativeTool: None,
                    });
                }
            } else if let Some(call) = part.get("functionCall") {
                if self.finish.as_deref() != Some("STOP") {
                    return Err(error(
                        "Incomplete GenerateContent function call cannot execute",
                    ));
                }
                let name = call["name"]
                    .as_str()
                    .filter(|name| !name.is_empty() && name.len() <= 256)
                    .ok_or_else(|| error("Invalid GenerateContent function name"))?;
                let nativeId = call
                    .get("id")
                    .map(|value| {
                        value
                            .as_str()
                            .filter(|text| !text.is_empty() && text.len() <= 256)
                            .ok_or_else(|| error("Invalid GenerateContent function ID"))
                    })
                    .transpose()?;
                let id = nativeId
                    .map(str::to_owned)
                    // Gemini may omit the function call ID; the call then gets a local one.
                    .unwrap_or_else(ArmillaryCore::id);
                if !call["args"].is_object()
                    || call.get("partialArgs").is_some()
                    || call.get("willContinue").is_some_and(|value| value != false)
                    || !ids.insert(id.clone())
                    || ids.len() > 32
                {
                    return Err(error(
                        "Invalid or incomplete GenerateContent function arguments",
                    ));
                }
                calls.push(json!({"callId":id,"nativeId":nativeId,"name":name}));
                message.blocks.push(ContentBlock {
                    kind: "toolCall".into(),
                    text: None,
                    toolCall: Some(ToolCall {
                        id,
                        name: name.into(),
                        arguments: call["args"].clone(),
                    }),
                    toolResult: None,
                    artifact: None,
                    nativeTool: None,
                });
            } else if let Some(code) = part.get("executableCode") {
                pendingCode = code["code"].as_str().unwrap_or_default().to_owned();
            } else if let Some(result) = part.get("codeExecutionResult") {
                let failed = result["outcome"] != "OUTCOME_OK";
                message.blocks.push(super::HostedTools::activity(
                    "codeExecution",
                    part["id"].as_str().unwrap_or("code"),
                    &std::mem::take(&mut pendingCode),
                    failed,
                    [],
                    result["output"].as_str().unwrap_or_default(),
                ));
            } else if let Some(call) = part.get("toolCall") {
                let id = call["id"].as_str().unwrap_or_default().to_owned();
                serverCalls.insert(id, call.clone());
            } else if let Some(response) = part.get("toolResponse") {
                let id = response["id"].as_str().unwrap_or_default();
                let call = serverCalls.get(id).cloned().unwrap_or(Value::Null);
                let tool = toolName(response["toolType"].as_str().or(call["toolType"].as_str()));
                let input = ["queries", "urls"]
                    .iter()
                    .find_map(|key| call["args"][*key].as_array())
                    .map(|items| {
                        items
                            .iter()
                            .filter_map(Value::as_str)
                            .collect::<Vec<_>>()
                            .join("; ")
                    })
                    .unwrap_or_default();
                let failed = response["response"].get("error").is_some();
                message.blocks.push(super::HostedTools::activity(
                    &tool,
                    if id.is_empty() { "tool" } else { id },
                    &input,
                    failed,
                    [],
                    "",
                ));
            } else if part.get("thoughtSignature").is_none() {
                return Err(error(
                    "GenerateContent part requires an implemented media or native-tool profile",
                ));
            }
            // Mixed content cannot hide an unhandled media/tool operation next to text.
            if ["inlineData", "fileData", "functionResponse"]
                .iter()
                .any(|key| part.get(*key).is_some())
                || (part.get("text").is_some() && part.get("functionCall").is_some())
            {
                return Err(error("GenerateContent part has unsupported mixed content"));
            }
        }
        self.attachGrounding(&mut message);
        let output = crate::Usage::geminiOutput(&self.usage)
            // A response that reports no output count is charged the size estimate of what it returned.
            .unwrap_or_else(|| {
                ArmillaryCore::StableJson::toVec(&self.parts)
                    .expect("JSON")
                    .len()
                    .div_ceil(4)
                    .max(1) as u64
            });
        Ok((
            message,
            output,
            NativeResponsePayload {
                version: "1".into(),
                response: self.raw,
                events: self.events,
                continuation: json!({"content":{"role":"model","parts":self.parts},"toolCalls":calls}),
            },
        ))
    }
}

/// The grant name of a server-side tool type Gemini reports.
fn toolName(kind: Option<&str>) -> String {
    match kind.unwrap_or_default() {
        kind if kind.starts_with("GOOGLE_SEARCH") => "googleSearch".into(),
        "URL_CONTEXT" => "urlContext".into(),
        "CODE_EXECUTION" => "codeExecution".into(),
        other => other.to_owned(),
    }
}
