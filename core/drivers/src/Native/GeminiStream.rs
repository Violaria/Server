use super::*;
use ArmillaryProtocol::{
    ContentBlock, Message, NativeResponsePayload, NativeStreamEvent, ToolCall,
};
use std::collections::BTreeSet;
#[derive(Default)]
pub(super) struct Gemini {
    Parts: Vec<Value>,
    Finish: Option<String>,
    Usage: Value,
    Raw: Option<String>,
    Events: Vec<NativeStreamEvent>,
    /// The candidate's grounding and URL context metadata, as last reported.
    Grounding: Value,
    UrlContext: Value,
    /// Tokens of a cached content created or extended for this request, and
    /// its lifetime in seconds, metered as storage.
    pub CacheStorage: Option<(u64, u64)>,
}
impl Gemini {
    async fn Accept(&mut self, Value: &Value, Sink: &dyn EventSink) -> Result<()> {
        if Value.get("error").is_some() || Value["promptFeedback"].get("blockReason").is_some() {
            return Err(Error("GenerateContent request was blocked or failed"));
        }
        let mut Observed = false;
        // Frames repeat cumulative counts but may omit some of them: a later frame
        // without thoughtsTokenCount has not unspent the thinking reported earlier.
        if let Some(Usage) = Value.get("usageMetadata").and_then(Value::as_object) {
            if !self.Usage.is_object() {
                self.Usage = json!({});
            }
            let Merged = self.Usage.as_object_mut().expect("usage object");
            if let Some(Tier) = crate::Usage::Tier(Value) {
                Merged.insert("serviceTier".into(), json!(Tier));
            }
            for (Key, Count) in Usage {
                Merged.insert(Key.clone(), Count.clone());
            }
            Observed = true;
        }
        for Candidate in Value["candidates"].as_array().into_iter().flatten() {
            if let Some(Grounding) = Candidate.get("groundingMetadata") {
                self.Grounding = Grounding.clone();
                Observed = true;
            }
            if let Some(Urls) = Candidate.get("urlContextMetadata") {
                self.UrlContext = Urls.clone();
            }
        }
        if Observed && !self.Usage.is_null() {
            // Each search query the model runs is billed, cited or not.
            let mut Usage = crate::Usage::Gemini(&self.Usage);
            let Searches = self.Grounding["webSearchQueries"]
                .as_array()
                .map_or(0, Vec::len) as u64;
            super::HostedTools::Meter(&mut Usage, "WebSearch", "Request", Searches);
            if let Some((Tokens, Seconds)) = self.CacheStorage {
                crate::Usage::CacheStorage(&mut Usage, Tokens, Seconds);
            }
            Sink.Usage(&Usage).await?;
        }
        let Candidates = Value["candidates"]
            .as_array()
            .ok_or_else(|| Error("GenerateContent candidates are missing"))?;
        if Candidates.len() > 1 {
            return Err(Error(
                "Multiple GenerateContent candidates require another profile",
            ));
        }
        if let Some(Candidate) = Candidates.first() {
            if Candidate.get("index").is_some_and(|Index| Index != 0) {
                return Err(Error("Unexpected GenerateContent candidate index"));
            }
            if let Some(Parts) = Candidate["content"].get("parts") {
                let Parts = Parts
                    .as_array()
                    .ok_or_else(|| Error("Invalid GenerateContent parts"))?;
                if self.Finish.is_some() && !Parts.is_empty() {
                    return Err(Error("GenerateContent content followed finishReason"));
                }
                if Candidate["content"]
                    .get("role")
                    .is_some_and(|Role| Role != "model")
                {
                    return Err(Error("GenerateContent response role is not model"));
                }
                for Part in Parts {
                    if let Some(Text) = Part.get("text") {
                        Sink.Emit(if Part["thought"]==true{"Model.Reasoning"}else{"Model.Text"},json!({"Text":Text.as_str().ok_or_else(||Error("Invalid GenerateContent text"))?})).await?;
                    }
                    self.Parts.push(Part.clone());
                }
            }
            if let Some(Reason) = Candidate.get("finishReason") {
                if self.Finish.is_some() {
                    return Err(Error("Duplicate GenerateContent finish reason"));
                }
                self.Finish = Some(
                    Reason
                        .as_str()
                        .ok_or_else(|| Error("Invalid GenerateContent finish reason"))?
                        .into(),
                );
            }
        }
        Ok(())
    }
    pub async fn Response(&mut self, Raw: String, Sink: &dyn EventSink) -> Result<()> {
        let Value =
            serde_json::from_str(&Raw).map_err(|_| Error("Invalid GenerateContent JSON"))?;
        self.Accept(&Value, Sink).await?;
        self.Raw = Some(Raw);
        Ok(())
    }
    pub async fn Event(&mut self, Event: NativeStreamEvent, Sink: &dyn EventSink) -> Result<()> {
        if self.Events.len() >= ArmillaryServerPorts::Limits::NativeStreamEvents {
            return Err(Error("GenerateContent event limit exceeded"));
        }
        let Value = serde_json::from_str(&Event.Data)
            .map_err(|_| Error("Invalid GenerateContent stream JSON"))?;
        self.Accept(&Value, Sink).await?;
        self.Events.push(Event);
        Ok(())
    }
    /// Search and URL context the candidate reports: sources go to the search
    /// the model made, or to a search block of their own before the answer.
    fn AttachGrounding(&self, Message: &mut Message) {
        let Queries: Vec<&str> = self.Grounding["webSearchQueries"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        let Sources: Vec<(String, String)> = self.Grounding["groundingChunks"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|Chunk| {
                let Web = &Chunk["web"];
                Some((
                    Web["uri"].as_str()?.to_owned(),
                    crate::OptionalText(&Web["title"]).to_owned(),
                ))
            })
            .collect();
        let Suggestions = self.Grounding["searchEntryPoint"]["renderedContent"]
            .as_str()
            .filter(|Html| Html.len() <= 65536)
            .map(str::to_owned);
        if !Queries.is_empty() || !Sources.is_empty() {
            let Existing = Message.Blocks.iter_mut().find_map(|Block| {
                Block
                    .NativeTool
                    .as_mut()
                    .filter(|Activity| Activity.Tool == "googleSearch")
            });
            match Existing {
                Some(Activity) => {
                    let Fresh = super::HostedTools::Activity(
                        "googleSearch",
                        "search",
                        "",
                        false,
                        Sources,
                        "",
                    );
                    Activity.Sources = Fresh.NativeTool.and_then(|Fresh| Fresh.Sources);
                    Activity.Suggestions = Suggestions;
                }
                None => {
                    let mut Block = super::HostedTools::Activity(
                        "googleSearch",
                        "search",
                        &Queries.join("; "),
                        false,
                        Sources,
                        "",
                    );
                    if let Some(Activity) = Block.NativeTool.as_mut() {
                        Activity.Suggestions = Suggestions;
                    }
                    Message.Blocks.insert(0, Block);
                }
            }
        }
        let Urls: Vec<&Value> = self.UrlContext["urlMetadata"]
            .as_array()
            .into_iter()
            .flatten()
            .collect();
        if !Urls.is_empty()
            && !Message.Blocks.iter().any(|Block| {
                Block
                    .NativeTool
                    .as_ref()
                    .is_some_and(|Activity| Activity.Tool == "urlContext")
            })
        {
            let Failed = Urls
                .iter()
                .all(|Url| Url["urlRetrievalStatus"] != "URL_RETRIEVAL_STATUS_SUCCESS");
            let Sources = Urls
                .iter()
                .filter_map(|Url| Some((Url["retrievedUrl"].as_str()?.to_owned(), String::new())));
            Message.Blocks.insert(
                0,
                super::HostedTools::Activity("urlContext", "urls", "", Failed, Sources, ""),
            );
        }
    }
    pub fn Finish(self) -> Result<(Message, u64, NativeResponsePayload)> {
        if !matches!(self.Finish.as_deref(), Some("STOP" | "MAX_TOKENS")) {
            return Err(Error(
                "GenerateContent response has no successful terminal outcome",
            ));
        }
        let mut Message = ArmillaryServerPorts::TextMessage("Assistant", "");
        Message.Blocks.clear();
        let mut Calls = vec![];
        let mut Ids = BTreeSet::new();
        let mut PendingCode = String::new();
        let mut ServerCalls = std::collections::BTreeMap::<String, Value>::new();
        for Part in &self.Parts {
            if let Some(Text) = Part.get("text") {
                let Text = Text
                    .as_str()
                    .ok_or_else(|| Error("Invalid GenerateContent text"))?;
                if !Text.is_empty() {
                    Message.Blocks.push(ContentBlock {
                        Kind: if Part["thought"] == true {
                            "Reasoning"
                        } else {
                            "Text"
                        }
                        .into(),
                        Text: Some(Text.into()),
                        ToolCall: None,
                        ToolResult: None,
                        Artifact: None,
                        NativeTool: None,
                    });
                }
            } else if let Some(Call) = Part.get("functionCall") {
                if self.Finish.as_deref() != Some("STOP") {
                    return Err(Error(
                        "Incomplete GenerateContent function call cannot execute",
                    ));
                }
                let Name = Call["name"]
                    .as_str()
                    .filter(|Name| !Name.is_empty() && Name.len() <= 256)
                    .ok_or_else(|| Error("Invalid GenerateContent function name"))?;
                let NativeId = Call
                    .get("id")
                    .map(|Value| {
                        Value
                            .as_str()
                            .filter(|Text| !Text.is_empty() && Text.len() <= 256)
                            .ok_or_else(|| Error("Invalid GenerateContent function ID"))
                    })
                    .transpose()?;
                let Id = // Gemini may omit the function call ID; the call then gets a local one.
NativeId.map_or_else(ArmillaryServerPorts::Id, str::to_owned);
                if !Call["args"].is_object()
                    || Call.get("partialArgs").is_some()
                    || Call.get("willContinue").is_some_and(|Value| Value != false)
                    || !Ids.insert(Id.clone())
                    || Ids.len() > 32
                {
                    return Err(Error(
                        "Invalid or incomplete GenerateContent function arguments",
                    ));
                }
                Calls.push(json!({"callId":Id,"nativeId":NativeId,"name":Name}));
                Message.Blocks.push(ContentBlock {
                    Kind: "ToolCall".into(),
                    Text: None,
                    ToolCall: Some(ToolCall {
                        Id,
                        Name: Name.into(),
                        Arguments: Call["args"].clone(),
                    }),
                    ToolResult: None,
                    Artifact: None,
                    NativeTool: None,
                });
            } else if let Some(Code) = Part.get("executableCode") {
                PendingCode = crate::OptionalText(&Code["code"]).to_owned();
            } else if let Some(Result) = Part.get("codeExecutionResult") {
                let Failed = Result["outcome"] != "OUTCOME_OK";
                Message.Blocks.push(super::HostedTools::Activity(
                    "codeExecution",
                    crate::TextOr(&Part["id"], "code"),
                    &std::mem::take(&mut PendingCode),
                    Failed,
                    [],
                    crate::OptionalText(&Result["output"]),
                ));
            } else if let Some(Call) = Part.get("toolCall") {
                let Id = crate::OptionalText(&Call["id"]).to_owned();
                ServerCalls.insert(Id, Call.clone());
            } else if let Some(Response) = Part.get("toolResponse") {
                let Id = crate::OptionalText(&Response["id"]);
                let Call = ServerCalls
                    .get(Id)
                    .map_or_else(|| Value::Null, Clone::clone);
                let Tool = ToolName(Response["toolType"].as_str().or(Call["toolType"].as_str()));
                let Input = ["queries", "urls"]
                    .iter()
                    .find_map(|Key| Call["args"][*Key].as_array())
                    .map_or_else(Default::default, |Items| {
                        Items
                            .iter()
                            .filter_map(Value::as_str)
                            .collect::<Vec<_>>()
                            .join("; ")
                    });
                let Failed = Response["response"].get("error").is_some();
                Message.Blocks.push(super::HostedTools::Activity(
                    &Tool,
                    if Id.is_empty() { "tool" } else { Id },
                    &Input,
                    Failed,
                    [],
                    "",
                ));
            } else if Part.get("thoughtSignature").is_none() {
                return Err(Error(
                    "GenerateContent part requires an implemented media or native-tool profile",
                ));
            }
            // Mixed content cannot hide an unhandled media/tool operation next to text.
            if ["inlineData", "fileData", "functionResponse"]
                .iter()
                .any(|Key| Part.get(*Key).is_some())
                || (Part.get("text").is_some() && Part.get("functionCall").is_some())
            {
                return Err(Error("GenerateContent part has unsupported mixed content"));
            }
        }
        self.AttachGrounding(&mut Message);
        let Output = crate::Usage::GeminiOutput(&self.Usage)
            // A response that reports no output count is charged the size estimate of what it returned.
            .unwrap_or_else(|| {
                ArmillaryServerPorts::StableJson::ToVec(&self.Parts)
                    .expect("JSON")
                    .len()
                    .div_ceil(4)
                    .max(1) as u64
            });
        Ok((
            Message,
            Output,
            NativeResponsePayload {
                Version: "1".into(),
                Response: self.Raw,
                Events: self.Events,
                Continuation: json!({"content":{"role":"model","parts":self.Parts},"toolCalls":Calls}),
            },
        ))
    }
}

/// The grant name of a server-side tool type Gemini reports.
fn ToolName(Kind: Option<&str>) -> String {
    match Kind.unwrap_or_default() {
        Kind if Kind.starts_with("GOOGLE_SEARCH") => "googleSearch".into(),
        "URL_CONTEXT" => "urlContext".into(),
        "CODE_EXECUTION" => "codeExecution".into(),
        Other => Other.to_owned(),
    }
}
