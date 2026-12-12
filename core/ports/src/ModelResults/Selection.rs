//! Durable candidate decisions are separate from both route selection and receipts.
use crate::{Fault, ModelOutcome, ModelOutput, Result};
use ArmillaryProtocol::{ModelCandidateSelection, ModelInferenceResult};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CandidateSelection {
    pub AttemptId: String,
    pub ResultId: String,
    pub ResultDigest: String,
    pub Policy: ModelCandidateSelection,
    pub CandidateId: Option<String>,
}

impl CandidateSelection {
    /// Verify the entire accepted receipt, not just the selected display text.
    pub fn Output(&self, Outcome: &ModelOutcome) -> Result<ModelOutput> {
        let ModelInferenceResult::Candidates(Result) = &Outcome.Result else {
            return Err(Conflict());
        };
        if Result.Id != self.ResultId
            || crate::Gateway::Ledger::ResponseDigest(&Outcome.Receipt())? != self.ResultDigest
        {
            return Err(Conflict());
        }
        let Id = self.CandidateId.as_ref().ok_or_else(|| {
            Fault::New(
                "Model.SelectionRequired",
                "Candidate result is awaiting selection",
            )
        })?;
        let Candidate = Result
            .Candidates
            .iter()
            .find(|Candidate| &Candidate.Id == Id)
            .ok_or_else(Conflict)?;
        if let ModelCandidateSelection::Index(Policy) = &self.Policy
            && Candidate.Index != Policy.Index
        {
            return Err(Conflict());
        }
        Ok(ModelOutput {
            Message: Candidate.Message.clone(),
            // All candidates consumed output, including discarded branches.
            OutputTokens: Outcome.OutputTokens,
        })
    }
}

pub fn Conflict() -> Fault {
    Fault::New(
        "Model.SelectionConflict",
        "Candidate selection differs from the accepted result or policy",
    )
}
