//! Typed inference outcomes. Only an explicit message may enter the tool loop.
pub mod Selection;
pub mod Selectors;
use crate::{Fault, ModelOutput, Native, Result};
use ArmillaryProtocol::{Message, ModelInferenceResult, ModelMessageResult};
use serde_json::{Value, json};
use std::collections::BTreeSet;

#[derive(Debug)]
pub struct ModelOutcome {
    pub Result: ModelInferenceResult,
    /// Total output consumed by the request, including all returned candidates.
    pub OutputTokens: u64,
}
impl From<ModelOutput> for ModelOutcome {
    fn from(Output: ModelOutput) -> Self {
        Self {
            Result: ModelInferenceResult::Message(ModelMessageResult {
                Kind: "Message".into(),
                Message: Output.Message,
            }),
            OutputTokens: Output.OutputTokens,
        }
    }
}
impl ModelOutcome {
    pub fn IntoMessage(self) -> Result<ModelOutput> {
        match self.Result {
            ModelInferenceResult::Message(Result) => Ok(ModelOutput {
                Message: Result.Message,
                OutputTokens: self.OutputTokens,
            }),
            ModelInferenceResult::Candidates(_) => Err(Fault::New(
                "Model.SelectionRequired",
                "Candidate results require a durable selection before execution",
            )),
            ModelInferenceResult::Operation(_) => Err(Fault::New(
                "Model.OperationPending",
                "Remote inference requires its operation lifecycle",
            )),
        }
    }
    /// The private durable receipt of one accepted inference response.
    pub fn Receipt(&self) -> Value {
        json!({"Result":self.Result,"OutputTokens":self.OutputTokens})
    }
    pub fn FromReceipt(Value: &Value) -> Result<Self> {
        if let Some(Terminal) = Value.get("RemoteTermination") {
            let Terminal: crate::Gateway::Operations::RemoteTermination =
                serde_json::from_value(Terminal.clone()).map_err(|_| {
                    Fault::New(
                        "Gateway.Result",
                        "Saved terminal inference evidence is invalid",
                    )
                })?;
            if let Some(Code) = crate::Gateway::Operations::RemoteTerminal(&Terminal.State) {
                return Err(Fault::New(
                    Code,
                    "Remote inference ended without an executable result",
                ));
            }
        }
        let Invalid = || Fault::New("Gateway.Result", "Saved inference result is invalid");
        let Result = serde_json::from_value(Value.get("Result").ok_or_else(Invalid)?.clone())
            .map_err(|_| Invalid())?;
        Ok(Self {
            Result,
            OutputTokens: Value["OutputTokens"].as_u64().ok_or_else(Invalid)?,
        })
    }
    pub fn Messages(&self) -> Vec<&Message> {
        match &self.Result {
            ModelInferenceResult::Message(Result) => vec![&Result.Message],
            ModelInferenceResult::Candidates(Result) => Result
                .Candidates
                .iter()
                .map(|Candidate| &Candidate.Message)
                .collect(),
            ModelInferenceResult::Operation(_) => vec![],
        }
    }
    pub fn Validate(&self, Context: &crate::InferenceContext<'_>, Remaining: u64) -> Result<()> {
        if self.OutputTokens > Remaining.min(Context.Binding.MaxOutputTokens) {
            return Err(Fault::New(
                "Budget.Output",
                "Model exceeded its admitted output allowance",
            ));
        }
        ArmillaryProtocol::ValidateDocument("ModelInferenceResult", &json!(self.Result))
            .map_err(|_| Fault::New("Model.Result", "Invalid native inference result"))?;
        if crate::StableJson::ToVec(&self.Result)
            .map_err(|_| Fault::New("Model.Result", "Cannot encode inference result"))?
            .len()
            > Native::MaxPayload
        {
            return Err(Fault::New(
                "Model.ResultLimit",
                "Inference result exceeds its byte limit",
            ));
        }
        for Message in self.Messages() {
            if Message.Role != "Assistant" {
                return Err(Fault::New(
                    "Model.Result",
                    "Inference messages must have assistant role",
                ));
            }
            Native::ValidateOutput(Context, Message)?;
        }
        // An interrupted Host stream resumes as the same single assistant message.
        let RemoteResume = Context.Instance.Driver == "Armillary"
            && Context.Session().is_some()
            && matches!(self.Result, ModelInferenceResult::Operation(_));
        if !RemoteResume
            && !matches!(self.Result, ModelInferenceResult::Message(_))
            && Context
                .Binding
                .Recipe
                .as_ref()
                .is_none_or(|Recipe| crate::SingleMessageProfile(&Recipe.Profile))
        {
            return Err(Fault::New(
                "Model.ProfileUnsupported",
                "Single-message execution cannot accept another result kind",
            ));
        }
        match &self.Result {
            ModelInferenceResult::Candidates(Result) => {
                if Context
                    .Binding
                    .Recipe
                    .as_ref()
                    .and_then(|Recipe| Recipe.CandidateSelection.as_ref())
                    .is_none()
                {
                    return Err(Fault::New(
                        "Model.SelectionRequired",
                        "Candidate results require an explicit Recipe selection policy",
                    ));
                }
                let mut Ids = BTreeSet::new();
                let mut Indices = BTreeSet::new();
                let mut Messages = BTreeSet::new();
                let mut Origin = None;
                for Candidate in &Result.Candidates {
                    let Reference = Candidate.Message.Native.as_ref().ok_or_else(|| {
                        Fault::New(
                            "Model.CandidateOrigin",
                            "Every candidate must retain its native continuation",
                        )
                    })?;
                    if !Ids.insert(&Candidate.Id)
                        || !Indices.insert(Candidate.Index)
                        || !Messages.insert(&Candidate.Message.Id)
                    {
                        return Err(Fault::New(
                            "Model.CandidateIdentity",
                            "Candidate IDs, indices and message IDs must be unique",
                        ));
                    }
                    if Origin.is_some_and(|Previous| Previous != &Reference.Origin) {
                        return Err(Fault::New(
                            "Model.CandidateOrigin",
                            "Candidate continuations belong to different native requests",
                        ));
                    }
                    Origin = Some(&Reference.Origin);
                }
            }
            ModelInferenceResult::Operation(Result) => {
                if Result.Origin != Native::Origin(Context, &Result.Origin.Format)? {
                    return Err(Fault::New(
                        "Model.OperationOrigin",
                        "Remote operation belongs to a different model execution",
                    ));
                }
            }
            ModelInferenceResult::Message(_) => {}
        }
        Ok(())
    }
}
