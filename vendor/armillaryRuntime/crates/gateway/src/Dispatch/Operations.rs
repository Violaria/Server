//! Retrieval borrows the original sampling liability; it never issues a send marker.
use super::*;
use ArmillaryCore::Gateway::Operations::{
    DEADLINE_ELAPSED, OWNER_CANCELLED, RemoteOperationRequest, RemoteOperationResult,
    RemoteTermination, remoteTerminalCode,
};
use std::sync::{Mutex, atomic::Ordering};

#[derive(Default)]
struct DeferredEvents(Mutex<(usize, Vec<(String, Value)>)>);
#[async_trait]
impl EventSink for DeferredEvents {
    async fn emit(&self, kind: &str, value: Value) -> Result<()> {
        let size = kind.len()
            + serde_json::to_vec(&value)
                .map_err(|_| invalid("Invalid native event"))?
                .len();
        let mut events = self
            .0
            .lock()
            .map_err(|_| invalid("Native event buffer unavailable"))?;
        if size > ArmillaryCore::Limits::NATIVE_STREAM_BYTES - events.0 {
            return Err(Fault::new(
                "model.nativeLimit",
                "Remote result events exceed their byte bound",
            ));
        }
        events.0 += size;
        events.1.push((kind.into(), value));
        Ok(())
    }
}
impl DeferredEvents {
    async fn publish(self, downstream: &dyn EventSink) -> Result<()> {
        let (_, events) = self
            .0
            .into_inner()
            .map_err(|_| invalid("Native event buffer unavailable"))?;
        for (kind, value) in events {
            downstream.emit(&kind, value).await?;
        }
        Ok(())
    }
}
impl PreparedModel {
    /// One bounded lookup of the existing operation. None means it is still pending.
    /// The caller retains its journal lease and schedules the next lookup; no retry
    /// path here can measure, reserve another sample, or create a provider response.
    pub async fn retrieveOperation(
        &self,
        ledger: Arc<dyn GatewayLedger>,
        id: &str,
        authority: &DispatchAuthority,
        events: &dyn EventSink,
    ) -> Result<Option<ModelOutcome>> {
        self.recheck()?;
        let attempt = ledger.gatewayAttempt(id).await?;
        let call = ledger.gatewayCall(&attempt.callId).await?;
        if self.target.profile.as_deref() != Some("background")
            || attempt.decision.target != self.target
            || attempt.effectiveRequestDigest.as_deref() != Some(&self.check.digest)
            || call.spec.intent.requestDigest != self.inputDigest
            || !matches!(
                call.spec.intent.purpose,
                GatewayPurpose::Generate | GatewayPurpose::Summarize
            )
            || self.originalRequest.as_ref() != Some(&ledger.gatewayOperationRequest(id).await?)
        {
            return Err(invalid(
                "Remote lookup differs from the original frozen request",
            ));
        }
        let access = ledger.authorizeGatewayOperation(id, authority).await?;
        let deadline = access.deadlineUnixMs;
        let operation = async {
            let permit = self
                .backend
                .scheduler()
                .acquireBounded(
                    &self.scope.inference().instance.resourceGroup,
                    self.scope.inference().instance.maxConcurrency,
                    self.policy.maxQueued,
                    self.policy.maxQueueMs,
                    &self.scope.inference().control.cancel,
                )
                .await?;
            // Recheck after a possibly long resource wait. Authorization never uses
            // the historical worker epoch stored at original request creation.
            let access = ledger.authorizeGatewayOperation(id, authority).await?;
            self.recheck()?;
            let grant = DispatchGrant {
                ledger: ledger.clone(),
                attempt,
                permit,
                digest: self.check.digest.clone(),
                inputDigest: self.inputDigest.clone(),
                scope: scope(Some(self.scope.owner())),
                purpose: call.spec.intent.purpose,
            };
            let buffered = DeferredEvents::default();
            let sink = StreamEvents {
                grant: &grant,
                downstream: &buffered,
                started: tokio::sync::OnceCell::new(),
                usage: Mutex::new(None),
            };
            let result = self
                .backend
                .retrieveOperationGranted(
                    &grant.permit,
                    RemoteOperationRequest {
                        context: self.remoteSession()?,
                        operation: &access.operation.operation,
                        tools: &self.tools,
                        remainingTokens: self.check.outputTokens,
                    },
                    &sink,
                )
                .await?;
            match result {
                RemoteOperationResult::Pending { operation, .. } => {
                    ledger
                        .checkpointGatewayOperation(id, &operation, now())
                        .await?;
                    ledger.authorizeGatewayOperation(id, authority).await?;
                    Ok(None)
                }
                RemoteOperationResult::Terminated {
                    origin,
                    remoteId,
                    state,
                    response,
                    usage,
                } => {
                    ledger
                        .terminateGatewayOperation(
                            id,
                            &RemoteTermination {
                                origin,
                                remoteId,
                                state: state.clone(),
                                response,
                                usage,
                            },
                            now(),
                        )
                        .await?;
                    Err(Fault::new(
                        remoteTerminalCode(&state)?,
                        "Remote inference terminated without an executable result",
                    ))
                }
                RemoteOperationResult::Completed(completion) => {
                    let output: ModelOutcome = completion.output.into();
                    output.validate(&self.scope.inference(), self.check.outputTokens)?;
                    let response =
                        grant.response(output.receipt(), completion.receipt.usage.clone())?;
                    if let Err(error) = ledger.acceptGatewayOperation(&response, authority).await {
                        // Only a real cancellation/deadline permits cost-only use;
                        // an expired worker lease leaves the result for its successor.
                        if matches!(error.code.as_str(), "run.cancelled" | "budget.timeout") {
                            ledger
                                .cancelGatewayOperation(
                                    id,
                                    if error.code == "budget.timeout" {
                                        DEADLINE_ELAPSED
                                    } else {
                                        OWNER_CANCELLED
                                    },
                                    now(),
                                )
                                .await?;
                            ledger
                                .terminateGatewayOperation(id, &completion.receipt, now())
                                .await?;
                        }
                        return Err(error);
                    }
                    buffered.publish(events).await?;
                    Ok(Some(output))
                }
            }
        };
        let result = tokio::time::timeout(
            std::time::Duration::from_millis(deadline.saturating_sub(now())),
            operation,
        )
        .await;
        match result {
            Ok(Err(error))
                if error.code == "run.cancelled"
                    && !self
                        .scope
                        .inference()
                        .control
                        .stopping
                        .load(Ordering::SeqCst) =>
            {
                ledger
                    .cancelGatewayOperation(id, OWNER_CANCELLED, now())
                    .await?;
                Err(error)
            }
            Ok(value) => value,
            Err(_) => {
                ledger
                    .cancelGatewayOperation(id, DEADLINE_ELAPSED, now())
                    .await?;
                Err(Fault::new(
                    "budget.timeout",
                    "Original remote inference deadline expired",
                ))
            }
        }
    }
}
