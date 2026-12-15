//! Admission of a sampled turn and identity of a reviewed workflow.
use crate::{Fault, ModelOutput, Result, SessionContext};
use ArmillaryProtocol::{JobToolPreview, ToolCall};
use std::collections::HashSet;

/// Tool calls a Run may issue in one turn, and a node in its whole transcript.
const ToolCallLimit: usize = 32;
/// Time the tool calls of an ending execution get to stop and record what they
/// did.
pub const ToolSettlement: std::time::Duration = std::time::Duration::from_secs(5);
/// The call id of a Run's direct workflow submission. A retried Run finds the
/// receipt its ancestor accepted under this id.
pub const WorkflowSubmission: &str = "WorkflowSubmission";

/// Accepts one sampled assistant turn before it is committed: the output obeys
/// the driver contract and its reservation, and each tool call ID is new in
/// `seen`. `issued` counts earlier calls that share this turn's call limit.
pub fn AcceptTurn(
    Context: &SessionContext,
    Output: &ModelOutput,
    ReservedTokens: u64,
    Issued: usize,
    Seen: &mut HashSet<String>,
) -> Result<Vec<ToolCall>> {
    crate::Native::ValidateOutput(&Context.Inference(), &Output.Message)?;
    if Output.OutputTokens > ReservedTokens {
        return Err(Fault::New(
            "Budget.Output",
            "Model exceeded its reserved output budget",
        ));
    }
    let Calls: Vec<ToolCall> = Output
        .Message
        .Blocks
        .iter()
        .filter_map(|Block| Block.ToolCall.clone())
        .collect();
    if Issued + Calls.len() > ToolCallLimit {
        return Err(Fault::New(
            "Tool.Limit",
            "Model exceeded the tool call limit of this execution",
        ));
    }
    if Calls
        .iter()
        .any(|Call| Call.Id.is_empty() || !Seen.insert(Call.Id.clone()))
    {
        return Err(Fault::New(
            "Model.InvalidCalls",
            "Tool call IDs must be nonempty and unique within the execution",
        ));
    }
    Ok(Calls)
}

/// A turn that spent its whole output allowance and left nothing to show for it.
pub fn CheckAnswered(
    Context: &SessionContext,
    Output: &ModelOutput,
    ReservedTokens: u64,
) -> Result<()> {
    let Allowance = ReservedTokens.min(Context.Snapshot.Binding.MaxOutputTokens);
    let Silent = Output.Message.Blocks.iter().all(|Block| {
        Block.Kind == "Reasoning"
            || (Block.Kind == "Text"
                && Block
                    .Text
                    .as_ref()
                    .map_or("", String::as_str)
                    .trim()
                    .is_empty())
    });
    if Silent && Output.OutputTokens >= Allowance {
        return Err(Fault::New(
            "Model.OutputLimit",
            "The model spent its output allowance without an answer",
        ));
    }
    Ok(())
}

/// Confirmation identifies the plan in the exact Session and workspace reviewed.
pub fn WorkflowConfirmation(
    Session: &str,
    Workspace: &str,
    Fingerprint: Option<&str>,
    Plan: &JobToolPreview,
) -> String {
    crate::StableJson::Digest(&(Session, Workspace, Fingerprint, &Plan.Digest))
}
pub fn CheckWorkflowConfirmation(Expected: &str, Current: &str) -> Result<()> {
    if Expected == Current {
        Ok(())
    } else {
        Err(Fault::New(
            "Workflow.ConfirmationChanged",
            "The reviewed workflow plan or workspace changed",
        ))
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn WorkflowReviewBindsTheSessionWorkspaceFingerprintAndPlan() {
        let mut Plan: JobToolPreview = serde_json::from_value(json!({
            "Kind":"Job","Digest":"a".repeat(64),"Job":{
                "Kind":"workflow","ExecutorDigest":"e","SideEffect":"None","Input":{},
                "Prepared":{},"TimeoutSeconds":1,"OutputLimitBytes":1
            }
        }))
        .unwrap();
        let Expected = WorkflowConfirmation("s", "w", Some("fingerprint"), &Plan);
        assert_eq!(
            Expected,
            crate::StableJson::Digest(&json!(["s", "w", "fingerprint", "a".repeat(64)]))
        );
        CheckWorkflowConfirmation(&Expected, &Expected).unwrap();
        let OtherSession = WorkflowConfirmation("other", "w", Some("fingerprint"), &Plan);
        let OtherWorkspace = WorkflowConfirmation("s", "other", Some("fingerprint"), &Plan);
        let Missing = WorkflowConfirmation("s", "w", None, &Plan);
        Plan.Digest = "b".repeat(64);
        let OtherPlan = WorkflowConfirmation("s", "w", Some("fingerprint"), &Plan);
        for Current in [OtherSession, OtherWorkspace, Missing, OtherPlan] {
            assert_eq!(
                CheckWorkflowConfirmation(&Expected, &Current)
                    .unwrap_err()
                    .Code,
                "Workflow.ConfirmationChanged"
            );
        }
    }
}
