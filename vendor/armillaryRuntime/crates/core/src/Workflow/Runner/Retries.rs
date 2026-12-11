use super::*;
use std::time::Duration;

impl Runner {
    pub(super) async fn RetryFailure(
        &self,
        Session: &SessionContext,
        Node: &WorkflowNode,
        Path: &str,
        Attempt: u64,
        ParentDeadline: Instant,
        Failure: &Fault,
    ) -> Result<bool> {
        let Some(Policy) = &Node.FailurePolicy else {
            return Ok(false);
        };
        if Policy.Mode != "Retry"
            || Attempt >= Node.MaxAttempts
            || Session.Control.Cancel.is_cancelled()
        {
            return Ok(false);
        }
        let Info = Failure.ErrorInfo(format!("{}:{Path}:{Attempt}", self.WorkflowId));
        let Class = match Info.Class {
            FaultClass::Upstream => "Upstream",
            FaultClass::Unavailable => "Unavailable",
            FaultClass::Timeout => "Timeout",
            _ => return Ok(false),
        };
        if !Policy
            .RetryOn
            .as_ref()
            .is_some_and(|Classes| Classes.iter().any(|Value| Value == Class))
        {
            return Ok(false);
        }
        let Resolved = self.Registry.Resolve(Node)?;
        if Resolved.RetrySafety != WorkflowRetrySafety::ReadOnly {
            return Ok(false);
        }
        let Remaining = self.Journal.Remaining(Path, Node.TimeoutSeconds).await?;
        let Context = NodeContext {
            Session: Session.clone(),
            WorkflowId: self.WorkflowId.clone(),
            NodeId: Node.Id.clone(),
            StepPath: Path.into(),
            Attempt,
            Deadline: ParentDeadline.min(Instant::now() + Remaining),
        };
        let Certainty = self
            .Registry
            .Entry(&Node.Kind)?
            .Executor
            .FailureCertainty(&Context, Failure)
            .await?;
        if Certainty == WorkflowExecutionCertainty::Unknown {
            return Ok(false);
        }
        let Multiplier = 1u64
            .checked_shl((Attempt - 1) as u32)
            .ok_or_else(|| Fault::New("Workflow.RetryPolicy", "Retry exponent overflow"))?;
        let Delay =
            Policy
                .InitialDelayMilliseconds
                .ok_or_else(|| Fault::New("Workflow.RetryPolicy", "Missing retry delay"))?
                .checked_mul(Multiplier)
                .ok_or_else(|| Fault::New("Workflow.RetryPolicy", "Retry delay overflow"))?
                .min(Policy.MaxDelayMilliseconds.ok_or_else(|| {
                    Fault::New("Workflow.RetryPolicy", "Missing retry delay bound")
                })?);
        if Duration::from_millis(Delay)
            >= Context.Deadline.saturating_duration_since(Instant::now())
        {
            return Ok(false);
        }
        let Now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|Error| Fault::New("Workflow.Clock", Error.to_string()))?
            .as_millis() as u64;
        self.Journal
            .Retry(
                &Context,
                Failure,
                &WorkflowRetryObservation {
                    FailedAttempt: Attempt,
                    NextEligibleUnixMs: Now
                        .checked_add(Delay)
                        .ok_or_else(|| Fault::New("Workflow.Clock", "Retry timestamp overflow"))?,
                    Failure: Info,
                    Certainty,
                },
            )
            .await?;
        Ok(true)
    }
}
