//! Typed inference outcomes. Only an explicit message may enter the tool loop.
pub mod Selection;
pub mod Selectors;
use crate::{Fault, ModelOutput, Result, Native};
use ArmillaryProtocol::{Message, ModelInferenceResult, ModelMessageResult};
use serde_json::{Value, json};
use std::collections::BTreeSet;

#[derive(Debug)]
pub struct ModelOutcome {
    pub result: ModelInferenceResult,
    /// Total output consumed by the request, including all returned candidates.
    pub outputTokens: u64,
}
impl From<ModelOutput> for ModelOutcome {
    fn from(output: ModelOutput) -> Self {
        Self {
            result: ModelInferenceResult::Message(ModelMessageResult {
                kind: "message".into(),
                message: output.message,
            }),
            outputTokens: output.outputTokens,
        }
    }
}
impl ModelOutcome {
    pub fn intoMessage(self) -> Result<ModelOutput> {
        match self.result {
            ModelInferenceResult::Message(result) => Ok(ModelOutput {
                message: result.message,
                outputTokens: self.outputTokens,
            }),
            ModelInferenceResult::Candidates(_) => Err(Fault::new(
                "model.selectionRequired",
                "Candidate results require a durable selection before execution",
            )),
            ModelInferenceResult::Operation(_) => Err(Fault::new(
                "model.operationPending",
                "Remote inference requires its operation lifecycle",
            )),
        }
    }
    /// The private durable receipt of one accepted inference response.
    pub fn receipt(&self) -> Value {
        json!({"result":self.result,"outputTokens":self.outputTokens})
    }
    pub fn fromReceipt(value: &Value) -> Result<Self> {
        if let Some(terminal) = value.get("remoteTermination") {
            let terminal: crate::Gateway::Operations::RemoteTermination =
                serde_json::from_value(terminal.clone()).map_err(|_| {
                    Fault::new(
                        "gateway.result",
                        "Saved terminal inference evidence is invalid",
                    )
                })?;
            if let Some(code) = crate::Gateway::Operations::remoteTerminal(&terminal.state) {
                return Err(Fault::new(
                    code,
                    "Remote inference ended without an executable result",
                ));
            }
        }
        let invalid = || Fault::new("gateway.result", "Saved inference result is invalid");
        let result = serde_json::from_value(value.get("result").ok_or_else(invalid)?.clone())
            .map_err(|_| invalid())?;
        Ok(Self {
            result,
            outputTokens: value["outputTokens"].as_u64().ok_or_else(invalid)?,
        })
    }
    pub fn messages(&self) -> Vec<&Message> {
        match &self.result {
            ModelInferenceResult::Message(result) => vec![&result.message],
            ModelInferenceResult::Candidates(result) => result
                .candidates
                .iter()
                .map(|candidate| &candidate.message)
                .collect(),
            ModelInferenceResult::Operation(_) => vec![],
        }
    }
    pub fn validate(&self, context: &crate::InferenceContext<'_>, remaining: u64) -> Result<()> {
        if self.outputTokens > remaining.min(context.binding.maxOutputTokens) {
            return Err(Fault::new(
                "budget.output",
                "Model exceeded its admitted output allowance",
            ));
        }
        ArmillaryProtocol::ValidateDocument("ModelInferenceResult", &json!(self.result))
            .map_err(|_| Fault::new("model.result", "Invalid native inference result"))?;
        if crate::StableJson::toVec(&self.result)
            .map_err(|_| Fault::new("model.result", "Cannot encode inference result"))?
            .len()
            > Native::MAX_PAYLOAD
        {
            return Err(Fault::new(
                "model.resultLimit",
                "Inference result exceeds its byte limit",
            ));
        }
        for message in self.messages() {
            if message.role != "assistant" {
                return Err(Fault::new(
                    "model.result",
                    "Inference messages must have assistant role",
                ));
            }
            Native::validateOutput(context, message)?;
        }
        if !matches!(self.result, ModelInferenceResult::Message(_))
            && context
                .binding
                .recipe
                .as_ref()
                .is_none_or(|recipe| crate::singleMessageProfile(&recipe.profile))
        {
            return Err(Fault::new(
                "model.profileUnsupported",
                "Single-message execution cannot accept another result kind",
            ));
        }
        match &self.result {
            ModelInferenceResult::Candidates(result) => {
                if context
                    .binding
                    .recipe
                    .as_ref()
                    .and_then(|recipe| recipe.candidateSelection.as_ref())
                    .is_none()
                {
                    return Err(Fault::new(
                        "model.selectionRequired",
                        "Candidate results require an explicit Recipe selection policy",
                    ));
                }
                let mut ids = BTreeSet::new();
                let mut indices = BTreeSet::new();
                let mut messages = BTreeSet::new();
                let mut origin = None;
                for candidate in &result.candidates {
                    let reference = candidate.message.native.as_ref().ok_or_else(|| {
                        Fault::new(
                            "model.candidateOrigin",
                            "Every candidate must retain its native continuation",
                        )
                    })?;
                    if !ids.insert(&candidate.id)
                        || !indices.insert(candidate.index)
                        || !messages.insert(&candidate.message.id)
                    {
                        return Err(Fault::new(
                            "model.candidateIdentity",
                            "Candidate IDs, indices and message IDs must be unique",
                        ));
                    }
                    if origin.is_some_and(|previous| previous != &reference.origin) {
                        return Err(Fault::new(
                            "model.candidateOrigin",
                            "Candidate continuations belong to different native requests",
                        ));
                    }
                    origin = Some(&reference.origin);
                }
            }
            ModelInferenceResult::Operation(result) => {
                if result.origin != Native::origin(context, &result.origin.format)? {
                    return Err(Fault::new(
                        "model.operationOrigin",
                        "Remote operation belongs to a different model execution",
                    ));
                }
            }
            ModelInferenceResult::Message(_) => {}
        }
        Ok(())
    }
}
