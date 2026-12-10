//! Durable candidate decisions are separate from both route selection and receipts.
use crate::{Fault, ModelOutcome, ModelOutput, Result};
use armillaryProtocol::{ModelCandidateSelection, ModelInferenceResult};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CandidateSelection {
    pub attemptId: String,
    pub resultId: String,
    pub resultDigest: String,
    pub policy: ModelCandidateSelection,
    pub candidateId: Option<String>,
}

impl CandidateSelection {
    /// Verify the entire accepted receipt, not just the selected display text.
    pub fn output(&self, outcome: &ModelOutcome) -> Result<ModelOutput> {
        let ModelInferenceResult::Candidates(result) = &outcome.result else {
            return Err(conflict());
        };
        if result.id != self.resultId
            || crate::gateway::ledger::responseDigest(&outcome.receipt())? != self.resultDigest
        {
            return Err(conflict());
        }
        let id = self.candidateId.as_ref().ok_or_else(|| {
            Fault::new(
                "model.selectionRequired",
                "Candidate result is awaiting selection",
            )
        })?;
        let candidate = result
            .candidates
            .iter()
            .find(|candidate| &candidate.id == id)
            .ok_or_else(conflict)?;
        if let ModelCandidateSelection::Index(policy) = &self.policy
            && candidate.index != policy.index
        {
            return Err(conflict());
        }
        Ok(ModelOutput {
            message: candidate.message.clone(),
            // All candidates consumed output, including discarded branches.
            outputTokens: outcome.outputTokens,
        })
    }
}

pub fn conflict() -> Fault {
    Fault::new(
        "model.selectionConflict",
        "Candidate selection differs from the accepted result or policy",
    )
}
