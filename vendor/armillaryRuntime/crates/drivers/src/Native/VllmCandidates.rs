//! vLLM choices retain separate continuations and never stream unselected text.
use super::*;
use ArmillaryCore::{ModelOutcome, Native::NativeResponses};
use ArmillaryProtocol::{
    ModelBinding, ModelCandidate, ModelCandidatesResult, ModelInferenceResult,
    NativeResponsePayload, NativeStreamEvent,
};
use std::collections::{BTreeMap, BTreeSet};

struct Silent;
#[async_trait::async_trait]
impl EventSink for Silent {
    async fn emit(&self, _: &str, _: Value) -> Result<()> {
        Ok(())
    }
}
const FORMAT: &str = <VllmDriver as NativeApi>::FORMAT;
pub(super) struct Candidates {
    binding: ModelBinding,
    count: u64,
    branches: BTreeMap<u64, Stream::Chat>,
    payload: NativeResponsePayload,
    usage: Value,
    size: usize,
    done: bool,
    namedTool: Option<String>,
}
impl Candidates {
    pub fn new(binding: &ModelBinding, count: u64, namedTool: Option<String>) -> Self {
        Self {
            binding: binding.clone(),
            count,
            namedTool,
            branches: BTreeMap::new(),
            payload: NativeResponsePayload {
                version: "1".into(),
                response: None,
                events: vec![],
                continuation: Value::Null,
            },
            usage: Value::Null,
            size: 0,
            done: false,
        }
    }
    fn identity(&self, value: &Value) -> Result<()> {
        if value.get("error").is_some()
            || value
                .get("model")
                .is_some_and(|model| model != &self.binding.providerModel)
        {
            return Err(error("Candidate response model or outcome changed"));
        }
        Ok(())
    }
    async fn event(&mut self, event: NativeStreamEvent, sink: &dyn EventSink) -> Result<()> {
        if self.done {
            return Err(error("Candidate data followed completion"));
        }
        self.size += event.data.len();
        if self.size > MAX_BYTES
            || self.payload.events.len() >= ArmillaryCore::Limits::NATIVE_STREAM_EVENTS
        {
            return Err(error("Candidate history exceeds its limit"));
        }
        let raw = event.data.clone();
        self.payload.events.push(event.clone());
        if raw == "[DONE]" {
            for branch in self.branches.values_mut() {
                branch.event(event.clone(), &Silent).await?;
            }
            self.done = true;
            return Ok(());
        }
        let value: Value =
            serde_json::from_str(&raw).map_err(|_| error("Invalid candidate event"))?;
        self.identity(&value)?;
        let choices = value["choices"]
            .as_array()
            .ok_or_else(|| error("Missing candidate choices"))?;
        if choices.is_empty() && value["usage"].is_object() {
            // Continuous usage on a branch is per choice; only the empty-choice
            // final usage frame represents the complete vLLM request.
            self.usage = value["usage"].clone();
            sink.usage(&crate::Usage::chat(&self.usage)).await?;
        }
        let mut seen = BTreeSet::new();
        for choice in choices {
            let index = choice["index"]
                .as_u64()
                .filter(|index| *index < self.count)
                .ok_or_else(|| error("Invalid candidate index"))?;
            if !seen.insert(index) {
                return Err(error("Duplicate candidate in one frame"));
            }
            let mut frame = value.clone();
            let mut choice = choice.clone();
            choice["index"] = json!(0);
            frame["choices"] = json!([choice]);
            frame.as_object_mut().expect("frame").remove("usage");
            let branch = self.branches.entry(index).or_insert_with(|| {
                Stream::Chat::new(&self.binding, &Vllm::WIRE).forcing(self.namedTool.clone())
            });
            branch
                .event(
                    NativeStreamEvent {
                        data: frame.to_string(),
                        event: event.event.clone(),
                        id: event.id.clone(),
                    },
                    &Silent,
                )
                .await?;
        }
        Ok(())
    }
    pub async fn read(
        &mut self,
        context: &InferenceContext<'_>,
        response: reqwest::Response,
        sink: &dyn EventSink,
    ) -> Result<()> {
        let mut frames = Frames::new(context, response, MAX_FRAME);
        while !self.done {
            let Some(events) = frames.next().await? else {
                break;
            };
            for event in events {
                self.event(event, sink).await?;
            }
        }
        if !self.done {
            return Err(error("Candidate stream ended without completion"));
        }
        frames.finish()?;
        Ok(())
    }
    pub async fn response(&mut self, raw: String, sink: &dyn EventSink) -> Result<()> {
        let value: Value =
            serde_json::from_str(&raw).map_err(|_| error("Invalid candidate response"))?;
        self.identity(&value)?;
        let choices = value["choices"]
            .as_array()
            .filter(|items| items.len() == self.count as usize)
            .ok_or_else(|| error("Incomplete candidate set"))?;
        for choice in choices {
            let index = choice["index"]
                .as_u64()
                .filter(|index| *index < self.count)
                .ok_or_else(|| error("Invalid candidate index"))?;
            if self.branches.contains_key(&index) {
                return Err(error("Duplicate candidate index"));
            }
            let mut frame = value.clone();
            let mut choice = choice.clone();
            choice["index"] = json!(0);
            frame["choices"] = json!([choice]);
            frame.as_object_mut().expect("response").remove("usage");
            let mut branch =
                Stream::Chat::new(&self.binding, &Vllm::WIRE).forcing(self.namedTool.clone());
            branch.response(frame.to_string(), &Silent).await?;
            self.branches.insert(index, branch);
        }
        self.usage = value["usage"].clone();
        sink.usage(&crate::Usage::chat(&self.usage)).await?;
        self.payload.response = Some(raw);
        self.done = true;
        Ok(())
    }
    pub async fn finish(
        self,
        context: &InferenceContext<'_>,
        responses: &NativeResponses,
    ) -> Result<ModelOutcome> {
        if !self.done || self.branches.len() != self.count as usize {
            return Err(error("Incomplete candidate set"));
        }
        // The provider's verbatim stream is stored once. Each candidate keeps only
        // its own choice frames and names the shared artifact it was cut from.
        let shared = serde_json::to_vec(&NativeResponsePayload {
            continuation: json!({"candidates":self.count}),
            ..self.payload
        })
        .map_err(|_| error("Cannot encode the shared candidate stream"))?;
        let stream = responses
            .publishMedia(
                context,
                &shared,
                ArmillaryCore::Native::MEDIA_TYPE,
                FORMAT,
                &json!("candidates"),
            )
            .await?;
        let mut outputs = vec![];
        let mut estimate = 0;
        for (index, branch) in self.branches {
            let (message, tokens, mut payload) = branch.finish()?;
            estimate += tokens;
            payload.continuation["candidateIndex"] = json!(index);
            payload.continuation["stream"] =
                json!({"artifactId":stream.id,"sha256":stream.sha256,"size":stream.size});
            outputs.push((index, message, payload));
        }
        let tokens = match self.usage.get("completion_tokens") {
            None | Some(Value::Null) => estimate,
            Some(value) => value
                .as_u64()
                .ok_or_else(|| error("Invalid aggregate candidate usage"))?,
        };
        let mut candidates = vec![];
        for (index, message, payload) in outputs {
            candidates.push(ModelCandidate {
                id: format!("choice-{index}"),
                index,
                message: responses
                    .capture(context, message, FORMAT, &payload)
                    .await?,
            });
        }
        Ok(ModelOutcome {
            result: ModelInferenceResult::Candidates(ModelCandidatesResult {
                kind: "candidates".into(),
                id: ArmillaryCore::id(),
                candidates,
            }),
            outputTokens: tokens,
        })
    }
}
