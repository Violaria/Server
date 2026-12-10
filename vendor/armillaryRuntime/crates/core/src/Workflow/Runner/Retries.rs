use super::*;
use std::time::Duration;

impl Runner {
    pub(super) async fn retryFailure(
        &self,
        session: &SessionContext,
        node: &WorkflowNode,
        path: &str,
        attempt: u64,
        parentDeadline: Instant,
        failure: &Fault,
    ) -> Result<bool> {
        let Some(policy) = &node.failurePolicy else {
            return Ok(false);
        };
        if policy.mode != "retry"
            || attempt >= node.maxAttempts
            || session.control.cancel.is_cancelled()
        {
            return Ok(false);
        }
        let info = failure.errorInfo(format!("{}:{path}:{attempt}", self.workflowId));
        let class = match info.class {
            FaultClass::Upstream => "upstream",
            FaultClass::Unavailable => "unavailable",
            FaultClass::Timeout => "timeout",
            _ => return Ok(false),
        };
        if !policy
            .retryOn
            .as_ref()
            .is_some_and(|classes| classes.iter().any(|value| value == class))
        {
            return Ok(false);
        }
        let resolved = self.registry.resolve(node)?;
        if resolved.retrySafety != WorkflowRetrySafety::ReadOnly {
            return Ok(false);
        }
        let remaining = self.journal.remaining(path, node.timeoutSeconds).await?;
        let context = NodeContext {
            session: session.clone(),
            workflowId: self.workflowId.clone(),
            nodeId: node.id.clone(),
            stepPath: path.into(),
            attempt,
            deadline: parentDeadline.min(Instant::now() + remaining),
        };
        let certainty = self
            .registry
            .entry(&node.kind)?
            .executor
            .failureCertainty(&context, failure)
            .await?;
        if certainty == WorkflowExecutionCertainty::Unknown {
            return Ok(false);
        }
        let multiplier = 1u64
            .checked_shl((attempt - 1) as u32)
            .ok_or_else(|| Fault::new("workflow.retryPolicy", "Retry exponent overflow"))?;
        let delay =
            policy
                .initialDelayMilliseconds
                .ok_or_else(|| Fault::new("workflow.retryPolicy", "Missing retry delay"))?
                .checked_mul(multiplier)
                .ok_or_else(|| Fault::new("workflow.retryPolicy", "Retry delay overflow"))?
                .min(policy.maxDelayMilliseconds.ok_or_else(|| {
                    Fault::new("workflow.retryPolicy", "Missing retry delay bound")
                })?);
        if Duration::from_millis(delay)
            >= context.deadline.saturating_duration_since(Instant::now())
        {
            return Ok(false);
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|error| Fault::new("workflow.clock", error.to_string()))?
            .as_millis() as u64;
        self.journal
            .retry(
                &context,
                failure,
                &WorkflowRetryObservation {
                    failedAttempt: attempt,
                    nextEligibleUnixMs: now
                        .checked_add(delay)
                        .ok_or_else(|| Fault::new("workflow.clock", "Retry timestamp overflow"))?,
                    failure: info,
                    certainty,
                },
            )
            .await?;
        Ok(true)
    }
}
