//! vLLM choices retain separate continuations and never stream unselected text.
use super::*;
use ArmillaryProtocol::{
    ModelBinding, ModelCandidate, ModelCandidatesResult, ModelInferenceResult,
    NativeResponsePayload, NativeStreamEvent,
};
use ArmillaryServerPorts::{ModelOutcome, Native::NativeResponses};
use std::collections::{BTreeMap, BTreeSet};

struct Silent;
#[async_trait::async_trait]
impl EventSink for Silent {
    async fn Emit(&self, _: &str, _: Value) -> Result<()> {
        Ok(())
    }
}
const Format: &str = <VllmDriver as NativeApi>::Format;
pub(super) struct Candidates {
    Binding: ModelBinding,
    Count: u64,
    Branches: BTreeMap<u64, Stream::Chat>,
    Payload: NativeResponsePayload,
    Usage: Value,
    Size: usize,
    Done: bool,
    NamedTool: Option<String>,
}
impl Candidates {
    pub fn New(Binding: &ModelBinding, Count: u64, NamedTool: Option<String>) -> Self {
        Self {
            Binding: Binding.clone(),
            Count,
            NamedTool,
            Branches: BTreeMap::new(),
            Payload: NativeResponsePayload {
                Version: "1".into(),
                Response: None,
                Events: vec![],
                Continuation: Value::Null,
            },
            Usage: Value::Null,
            Size: 0,
            Done: false,
        }
    }
    fn Identity(&self, Value: &Value) -> Result<()> {
        if Value.get("error").is_some()
            || Value
                .get("model")
                .is_some_and(|Model| Model != &self.Binding.ProviderModel)
        {
            return Err(Error("Candidate response model or outcome changed"));
        }
        Ok(())
    }
    async fn Event(&mut self, Event: NativeStreamEvent, Sink: &dyn EventSink) -> Result<()> {
        if self.Done {
            return Err(Error("Candidate data followed completion"));
        }
        self.Size += Event.Data.len();
        if self.Size > MaxBytes
            || self.Payload.Events.len() >= ArmillaryServerPorts::Limits::NativeStreamEvents
        {
            return Err(Error("Candidate history exceeds its limit"));
        }
        let Raw = Event.Data.clone();
        self.Payload.Events.push(Event.clone());
        if Raw == "[DONE]" {
            for Branch in self.Branches.values_mut() {
                Branch.Event(Event.clone(), &Silent).await?;
            }
            self.Done = true;
            return Ok(());
        }
        let Value: Value =
            serde_json::from_str(&Raw).map_err(|_| Error("Invalid candidate event"))?;
        self.Identity(&Value)?;
        let Choices = Value["choices"]
            .as_array()
            .ok_or_else(|| Error("Missing candidate choices"))?;
        if Choices.is_empty() && Value["usage"].is_object() {
            // Continuous usage on a branch is per choice; only the empty-choice
            // final usage frame represents the complete vLLM request.
            self.Usage = Value["usage"].clone();
            Sink.Usage(&crate::Usage::Chat(&self.Usage)).await?;
        }
        let mut Seen = BTreeSet::new();
        for Choice in Choices {
            let Index = Choice["index"]
                .as_u64()
                .filter(|Index| *Index < self.Count)
                .ok_or_else(|| Error("Invalid candidate index"))?;
            if !Seen.insert(Index) {
                return Err(Error("Duplicate candidate in one frame"));
            }
            let mut Frame = Value.clone();
            let mut Choice = Choice.clone();
            Choice["index"] = json!(0);
            Frame["choices"] = json!([Choice]);
            Frame.as_object_mut().expect("frame").remove("usage");
            let Branch = self.Branches.entry(Index).or_insert_with(|| {
                Stream::Chat::New(&self.Binding, &Vllm::Wire).Forcing(self.NamedTool.clone())
            });
            Branch
                .Event(
                    NativeStreamEvent {
                        Data: Frame.to_string(),
                        Event: Event.Event.clone(),
                        Id: Event.Id.clone(),
                    },
                    &Silent,
                )
                .await?;
        }
        Ok(())
    }
    pub async fn Read(
        &mut self,
        Context: &InferenceContext<'_>,
        Response: reqwest::Response,
        Sink: &dyn EventSink,
    ) -> Result<()> {
        let mut Frames = Frames::New(Context, Response, MaxFrame);
        while !self.Done {
            let Some(Events) = Frames.Next().await? else {
                break;
            };
            for Event in Events {
                self.Event(Event, Sink).await?;
            }
        }
        if !self.Done {
            return Err(Error("Candidate stream ended without completion"));
        }
        Frames.Finish()?;
        Ok(())
    }
    pub async fn Response(&mut self, Raw: String, Sink: &dyn EventSink) -> Result<()> {
        let Value: Value =
            serde_json::from_str(&Raw).map_err(|_| Error("Invalid candidate response"))?;
        self.Identity(&Value)?;
        let Choices = Value["choices"]
            .as_array()
            .filter(|Items| Items.len() == self.Count as usize)
            .ok_or_else(|| Error("Incomplete candidate set"))?;
        for Choice in Choices {
            let Index = Choice["index"]
                .as_u64()
                .filter(|Index| *Index < self.Count)
                .ok_or_else(|| Error("Invalid candidate index"))?;
            if self.Branches.contains_key(&Index) {
                return Err(Error("Duplicate candidate index"));
            }
            let mut Frame = Value.clone();
            let mut Choice = Choice.clone();
            Choice["index"] = json!(0);
            Frame["choices"] = json!([Choice]);
            Frame.as_object_mut().expect("response").remove("usage");
            let mut Branch =
                Stream::Chat::New(&self.Binding, &Vllm::Wire).Forcing(self.NamedTool.clone());
            Branch.Response(Frame.to_string(), &Silent).await?;
            self.Branches.insert(Index, Branch);
        }
        self.Usage = Value["usage"].clone();
        Sink.Usage(&crate::Usage::Chat(&self.Usage)).await?;
        self.Payload.Response = Some(Raw);
        self.Done = true;
        Ok(())
    }
    pub async fn Finish(
        self,
        Context: &InferenceContext<'_>,
        Responses: &NativeResponses,
    ) -> Result<ModelOutcome> {
        if !self.Done || self.Branches.len() != self.Count as usize {
            return Err(Error("Incomplete candidate set"));
        }
        // The provider's verbatim stream is stored once. Each candidate keeps only
        // its own choice frames and names the shared artifact it was cut from.
        let Shared = serde_json::to_vec(&NativeResponsePayload {
            Continuation: json!({"Candidates":self.Count}),
            ..self.Payload
        })
        .map_err(|_| Error("Cannot encode the shared candidate stream"))?;
        let Stream = Responses
            .PublishMedia(
                Context,
                &Shared,
                ArmillaryServerPorts::Native::ModelResponseMediaType,
                Format,
                &json!("Candidates"),
            )
            .await?;
        let mut Outputs = vec![];
        let mut Estimate = 0;
        for (Index, Branch) in self.Branches {
            let (Message, Tokens, mut Payload) = Branch.Finish()?;
            Estimate += Tokens;
            Payload.Continuation["CandidateIndex"] = json!(Index);
            Payload.Continuation["Stream"] =
                json!({"ArtifactId":Stream.Id,"Sha256":Stream.Sha256,"Size":Stream.Size});
            Outputs.push((Index, Message, Payload));
        }
        let Tokens = match self.Usage.get("completion_tokens") {
            None | Some(Value::Null) => Estimate,
            Some(Value) => Value
                .as_u64()
                .ok_or_else(|| Error("Invalid aggregate candidate usage"))?,
        };
        let mut Candidates = vec![];
        for (Index, Message, Payload) in Outputs {
            Candidates.push(ModelCandidate {
                Id: format!("choice-{Index}"),
                Index,
                Message: Responses
                    .Capture(Context, Message, Format, &Payload)
                    .await?,
            });
        }
        Ok(ModelOutcome {
            Result: ModelInferenceResult::Candidates(ModelCandidatesResult {
                Kind: "Candidates".into(),
                Id: ArmillaryServerPorts::Id(),
                Candidates,
            }),
            OutputTokens: Tokens,
        })
    }
}
