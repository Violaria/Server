//! Ordered Responses events and authoritative output items, without chat conversion.
use super::*;
use ArmillaryProtocol::{
    ContentBlock, Message, NativeResponsePayload, NativeStreamEvent, ToolCall,
};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default)]
pub(super) struct Responses {
    pub(super) Dialect: super::ResponsesDialect::ResponsesDialect,
    Tools: BTreeSet<String>,
    Terminal: Option<Value>,
    Response: Option<String>,
    Events: Vec<NativeStreamEvent>,
    Id: Option<String>,
    Sequence: Option<u64>,
    // Only display deltas are emitted early. Tools come exclusively from a validated terminal response.
    Deltas: BTreeMap<(usize, usize, String), String>,
    Arguments: BTreeMap<usize, String>,
}
fn Invalid(Message: &str) -> Fault {
    Error(Message)
}
fn Index(Value: &Value, Key: &str) -> Result<usize> {
    Value[Key]
        .as_u64()
        .filter(|Number| *Number < 65536)
        .map(|Number| Number as usize)
        .ok_or_else(|| Invalid("Invalid Responses output index"))
}
fn Text(Value: &Value) -> Result<&str> {
    Value
        .as_str()
        .ok_or_else(|| Invalid("Invalid Responses text"))
}
fn Block(Message: &mut Message, Kind: &str, Value: &Value) -> Result<()> {
    let Text = Text(Value)?;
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
    Ok(())
}
fn Projection(Response: &Value, Tools: &BTreeSet<String>) -> Result<Message> {
    if Response["object"] != "response" || Response["id"].as_str().is_none_or(str::is_empty) {
        return Err(Invalid("Invalid Responses identity"));
    }
    let Complete = Response["status"] == "completed";
    if !Complete
        && !(Response["status"] == "incomplete"
            && Response["incomplete_details"]["reason"] == "max_output_tokens")
    {
        return Err(Invalid("Responses operation did not complete successfully"));
    }
    if Response.get("error").is_some_and(|Value| !Value.is_null()) {
        return Err(Invalid("Responses operation failed"));
    }
    let Output = Response["output"]
        .as_array()
        .ok_or_else(|| Invalid("Responses output items are missing"))?;
    let mut Message = ArmillaryServerPorts::TextMessage("Assistant", "");
    Message.Blocks.clear();
    let mut Ids = BTreeSet::new();
    let mut ItemIds = BTreeSet::new();
    let mut Citations = vec![];
    for Item in Output {
        if let Some(Id) = Item.get("id") {
            let Id = Text(Id)?;
            if Id.is_empty() || Id.len() > 256 || !ItemIds.insert(Id) {
                return Err(Invalid("Invalid or duplicate native output item identity"));
            }
        }
        match Item["type"].as_str() {
            Some("message") => {
                if Item["role"] != "assistant" {
                    return Err(Invalid("Responses message is not an assistant message"));
                }
                for Part in Item["content"]
                    .as_array()
                    .ok_or_else(|| Invalid("Responses message content is missing"))?
                {
                    match Part["type"].as_str() {
                        Some("output_text") => {
                            Block(&mut Message, "Text", &Part["text"])?;
                            Citations.extend(
                                Part["annotations"]
                                    .as_array()
                                    .into_iter()
                                    .flatten()
                                    .filter(|Note| Note["type"] == "url_citation")
                                    .cloned(),
                            );
                        }
                        Some("refusal") => Block(&mut Message, "Text", &Part["refusal"])?,
                        _ => {
                            return Err(Invalid(
                                "Responses content requires an implemented media profile",
                            ));
                        }
                    }
                }
            }
            Some("reasoning") => {
                if let Some(Summary) = Item.get("summary") {
                    for Part in Summary
                        .as_array()
                        .ok_or_else(|| Invalid("Invalid reasoning summary"))?
                    {
                        if Part["type"] != "summary_text" {
                            return Err(Invalid("Unsupported reasoning summary content"));
                        }
                        Block(&mut Message, "Reasoning", &Part["text"])?;
                    }
                }
                // Opaque encrypted_content and provider extensions are replayed verbatim.
            }
            Some("compaction") => {}
            Some(
                "web_search_call"
                | "file_search_call"
                | "code_interpreter_call"
                | "code_execution_call"
                | "x_search_call"
                | "image_generation_call",
            ) => {
                super::ResponsesTools::ValidateItem(Item, Tools)?;
                Message.Blocks.extend(super::ResponsesTools::Activity(Item));
                if Item["type"] == "image_generation_call" && Item["status"] == "completed" {
                    // Filled through the Session artifact publisher before output is accepted.
                    Message.Blocks.push(ContentBlock {
                        Kind: "Artifact".into(),
                        Text: None,
                        ToolCall: None,
                        ToolResult: None,
                        Artifact: None,
                        NativeTool: None,
                    });
                }
            }
            Some("function_call") => {
                if !Complete
                    || Item
                        .get("status")
                        .is_some_and(|Status| Status != "completed")
                {
                    return Err(Invalid("Incomplete Responses function call cannot execute"));
                }
                let Id = Text(&Item["call_id"])?;
                let Name = Text(&Item["name"])?;
                if Id.is_empty()
                    || Id.len() > 256
                    || Name.is_empty()
                    || Name.len() > 256
                    || !Ids.insert(Id.to_owned())
                    || Ids.len() > 32
                {
                    return Err(Invalid(
                        "Invalid or duplicate Responses function call identity",
                    ));
                }
                let Arguments: Value = serde_json::from_str(Text(&Item["arguments"])?)
                    .map_err(|_| Invalid("Incomplete Responses function arguments"))?;
                if !Arguments.is_object() {
                    return Err(Invalid("Responses function arguments must be an object"));
                }
                Message.Blocks.push(ContentBlock {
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
            Some("custom_tool_call") => {
                if !Complete
                    || Item
                        .get("status")
                        .is_some_and(|Status| Status != "completed")
                {
                    return Err(Invalid(
                        "Incomplete Responses custom tool call cannot execute",
                    ));
                }
                let Id = Text(&Item["call_id"])?;
                let Name = Text(&Item["name"])?;
                if Id.is_empty()
                    || Id.len() > 256
                    || Name.is_empty()
                    || Name.len() > 256
                    || !Ids.insert(Id.to_owned())
                    || Ids.len() > 32
                {
                    return Err(Invalid(
                        "Invalid or duplicate Responses custom tool call identity",
                    ));
                }
                // A grammar tool's text is its single Input argument.
                Message.Blocks.push(ContentBlock {
                    Kind: "ToolCall".into(),
                    Text: None,
                    ToolCall: Some(ToolCall {
                        Id: Id.into(),
                        Name: Name.into(),
                        Arguments: json!({"Input": Text(&Item["input"])?}),
                    }),
                    ToolResult: None,
                    Artifact: None,
                    NativeTool: None,
                });
            }
            _ => {
                return Err(Invalid(
                    "Responses output requires an implemented native tool or media profile",
                ));
            }
        }
    }
    // Cited pages are the sources of a search that reported none of its own.
    if let Some(Search) = Message
        .Blocks
        .iter_mut()
        .filter_map(|Block| Block.NativeTool.as_mut())
        .find(|Activity| Activity.Tool == "web_search" && Activity.Sources.is_none())
    {
        let mut Seen = BTreeSet::new();
        let Cited = Citations.iter().filter_map(|Note| {
            let Url = Note["url"].as_str()?;
            Seen.insert(Url.to_owned()).then(|| {
                (
                    Url.to_owned(),
                    crate::OptionalText(&Note["title"]).to_owned(),
                )
            })
        });
        Search.Sources = super::HostedTools::Activity("web_search", "search", "", false, Cited, "")
            .NativeTool
            .and_then(|Fresh| Fresh.Sources);
    }
    Ok(Message)
}
impl Responses {
    pub fn New(Definitions: &Value) -> Self {
        Self {
            Tools: Definitions
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|Item| Item["type"].as_str())
                .map(str::to_owned)
                .collect(),
            ..Self::default()
        }
    }
    pub fn FrameLimit(&self) -> usize {
        if self.Tools.contains("image_generation") {
            MaxBytes
        } else {
            MaxFrame
        }
    }
    pub fn Done(&self) -> bool {
        self.Terminal.is_some()
    }
    async fn Accept(&mut self, Value: Value, Sink: &dyn EventSink, Emit: bool) -> Result<()> {
        if self.Done() {
            return Err(Invalid("Duplicate Responses terminal event"));
        }
        // Usage remains observable even when a failed/incomplete operation cannot be executed.
        Sink.Usage(&self.Dialect.Usage(&Value)).await?;
        if let Some(Id) = &self.Id
            && Value["id"].as_str() != Some(Id)
        {
            return Err(Invalid("Responses stream changed response identity"));
        }
        let Message = Projection(&Value, &self.Tools)?;
        for ((OutputIndex, ContentIndex, Field), Delta) in &self.Deltas {
            let Item = &Value["output"][*OutputIndex];
            let Expected = match Field.as_str() {
                "reasoning" => &Item["summary"][*ContentIndex]["text"],
                "refusal" => &Item["content"][*ContentIndex]["refusal"],
                _ => &Item["content"][*ContentIndex]["text"],
            };
            if Expected.as_str() != Some(Delta) {
                return Err(Invalid(
                    "Responses terminal content differs from streamed content",
                ));
            }
        }
        for (OutputIndex, Delta) in &self.Arguments {
            if Value["output"][*OutputIndex]["arguments"].as_str() != Some(Delta) {
                return Err(Invalid(
                    "Responses terminal arguments differ from streamed arguments",
                ));
            }
        }
        if Emit {
            for Block in &Message.Blocks {
                if let Some(Text) = &Block.Text {
                    Sink.Emit(
                        if Block.Kind == "Reasoning" {
                            "Model.Reasoning"
                        } else {
                            "Model.Text"
                        },
                        json!({"Text":Text}),
                    )
                    .await?;
                }
            }
        }
        self.Terminal = Some(Value);
        Ok(())
    }
    pub async fn Response(&mut self, Raw: String, Sink: &dyn EventSink) -> Result<()> {
        let Value = serde_json::from_str(&Raw).map_err(|_| Invalid("Invalid Responses JSON"))?;
        self.Accept(Value, Sink, true).await?;
        self.Response = Some(Raw);
        Ok(())
    }
    pub async fn Event(&mut self, Event: NativeStreamEvent, Sink: &dyn EventSink) -> Result<()> {
        if self.Done() {
            return Err(Invalid("Responses data follows its terminal event"));
        }
        if Event.Data.len() > self.FrameLimit()
            || self.Events.len() >= ArmillaryServerPorts::Limits::NativeStreamEvents
        {
            return Err(Invalid("Responses event limit exceeded"));
        }
        let Value: Value = serde_json::from_str(&Event.Data)
            .map_err(|_| Invalid("Invalid Responses event JSON"))?;
        let Kind = Text(&Value["type"])?;
        if Event.Event.as_deref().is_some_and(|Name| Name != Kind) {
            return Err(Invalid("Responses SSE event type differs from data"));
        }
        if let Some(Seq) = Value.get("sequence_number")
            && Kind.starts_with("response.")
        {
            let Seq = Seq
                .as_u64()
                .ok_or_else(|| Invalid("Invalid Responses sequence number"))?;
            if self.Sequence.is_some_and(|Last| Seq <= Last) {
                return Err(Invalid("Responses stream sequence did not advance"));
            }
            self.Sequence = Some(Seq);
        }
        match Kind {
            "response.created" | "response.in_progress" => {
                let Id = Text(&Value["response"]["id"])?;
                if Id.is_empty() || self.Id.as_ref().is_some_and(|Old| Old != Id) {
                    return Err(Invalid("Responses stream changed response identity"));
                }
                self.Id = Some(Id.into());
            }
            "response.output_text.delta"
            | "response.refusal.delta"
            | "response.reasoning_summary_text.delta" => {
                let OutputIndex = Index(&Value, "output_index")?;
                let Reasoning = Kind == "response.reasoning_summary_text.delta";
                let ContentIndex = Index(
                    &Value,
                    if Reasoning {
                        "summary_index"
                    } else {
                        "content_index"
                    },
                )?;
                let Field = if Reasoning {
                    "reasoning"
                } else if Kind == "response.refusal.delta" {
                    "refusal"
                } else {
                    "text"
                };
                let Delta = Text(&Value["delta"])?;
                self.Deltas
                    .entry((OutputIndex, ContentIndex, Field.into()))
                    .or_default()
                    .push_str(Delta);
                Sink.Emit(
                    if Reasoning {
                        "Model.Reasoning"
                    } else {
                        "Model.Text"
                    },
                    json!({"Text":Delta}),
                )
                .await?;
            }
            "response.function_call_arguments.delta" => {
                let OutputIndex = Index(&Value, "output_index")?;
                self.Arguments
                    .entry(OutputIndex)
                    .or_default()
                    .push_str(Text(&Value["delta"])?);
            }
            "response.completed" | "response.incomplete" | "response.failed" => {
                let Expected = Kind.strip_prefix("response.").expect("matched prefix");
                if Value["response"]["status"] != Expected {
                    return Err(Invalid("Responses terminal event has conflicting status"));
                }
                self.Accept(Value["response"].clone(), Sink, false).await?;
            }
            "error" => return Err(Invalid("Responses stream returned an error")),
            _ => {} // Preserve future events, but never infer authority from an unknown event.
        }
        self.Events.push(Event);
        Ok(())
    }
    pub fn Finish(self) -> Result<(Message, u64, NativeResponsePayload)> {
        let Value = self
            .Terminal
            .ok_or_else(|| Invalid("Responses stream ended without a terminal response"))?;
        let Message = Projection(&Value, &self.Tools)?;
        // A response that reports no output count is charged the size estimate of what it returned.
        let Output = Value["usage"]["output_tokens"].as_u64().unwrap_or_else(|| {
            ArmillaryServerPorts::StableJson::ToVec(&Value["output"])
                .expect("JSON")
                .len()
                .div_ceil(4)
                .max(1) as u64
        });
        let Payload = NativeResponsePayload {
            Version: "1".into(),
            Response: self.Response,
            Events: self.Events,
            Continuation: json!({"id":Value["id"],"output":Value["output"]}),
        };
        Ok((Message, Output, Payload))
    }
}
