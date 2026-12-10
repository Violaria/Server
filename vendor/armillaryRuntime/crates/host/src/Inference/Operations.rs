//! Both Hosts use the same original sampling request for remote inference.
use super::*;
use ArmillaryCore::Gateway::Operations::{DEADLINE_ELAPSED, OWNER_CANCELLED};
use std::sync::atomic::Ordering;
impl GovernedModel {
    pub(crate) async fn cleanupOperation(&self, id: &str) -> Result<bool> {
        if self
            .store
            .authorizeGatewayCleanup(id, now())
            .await?
            .is_none()
        {
            return Ok(true);
        }
        let attempt = self.store.gatewayAttempt(id).await?;
        let call = self.store.gatewayCall(&attempt.callId).await?;
        let saved = self.store.gatewayOperationRequest(id).await?;
        let prepared = PreparedModel::restoreRemote(
            self.drivers.clone(),
            &saved,
            &call,
            &attempt,
            Arc::new(Control::default()),
        )?;
        prepared
            .cleanupOperation(Arc::new(self.store.clone()), id)
            .await
    }

    pub(super) async fn resumeOperation(
        &self,
        current: &SessionContext,
        journal: &dyn Journal,
        execution: &ExecutionReservation,
        id: &str,
        events: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        let authority = journal.inferenceAuthority()?;
        let attempt = self.store.gatewayAttempt(id).await?;
        let call = self.store.gatewayCall(&attempt.callId).await?;
        let sameBudget = match execution {
            ExecutionReservation::Account(reservation) => {
                attempt.executionBudget.as_ref() == Some(reservation)
            }
            ExecutionReservation::Workflow(reservation) => {
                attempt.workflowBudget.as_ref() == Some(reservation)
            }
            _ => false,
        };
        if authority.owner != call.spec.intent.owner || !sameBudget {
            return Err(Fault::new(
                "gateway.owner",
                "Remote inference belongs to another sampling reservation",
            ));
        }
        let saved = self.store.gatewayOperationRequest(id).await?;
        if saved.sessionId != current.sessionId || saved.workspaceId != current.workspaceId {
            return Err(Fault::new(
                "gateway.owner",
                "Remote inference belongs to another Session",
            ));
        }
        let context = saved.context(current.control.clone());
        let prepared = PreparedModel::restoreRemote(
            self.drivers.clone(),
            &saved,
            &call,
            &attempt,
            current.control.clone(),
        )?;
        if let Some(response) = self.store.gatewayResponse(id).await? {
            self.store.authorizeRemoteReplay(id, &authority).await?;
            let output = ModelOutcome::fromReceipt(&response.payload)?;
            output.validate(&context.inference(), prepared.outputTokens())?;
            return Ok(output);
        }
        self.pollOperation(&prepared, &context, journal, id, events)
            .await
    }
    pub(super) async fn pollOperation(
        &self,
        prepared: &PreparedModel,
        context: &SessionContext,
        journal: &dyn Journal,
        id: &str,
        events: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        let result = async {
            let mut failures = 0_u32;
            loop {
                context.control.safePoint(journal).await?;
                let authority = journal.inferenceAuthority()?;
                let delay = match prepared
                    .retrieveOperation(Arc::new(self.store.clone()), id, &authority, events)
                    .await
                {
                    Ok(Some(output)) => return Ok(output),
                    Ok(None) => {
                        failures = 0;
                        500
                    }
                    Err(error) if retryableLookup(&error) => {
                        failures = failures.saturating_add(1);
                        let backoff = 500_u64 << failures.min(5);
                        let delay = error
                            .inference
                            .as_ref()
                            .and_then(|failure| failure.retryAfterMs)
                            // A lookup failure without a provider hint waits the local backoff alone.
                            .unwrap_or(0)
                            .max(backoff);
                        let access = self.store.authorizeGatewayOperation(id, &authority).await?;
                        delay.min(access.deadlineUnixMs.saturating_sub(now()))
                    }
                    Err(error) => return Err(error),
                };
                // Only idempotent lookup is repeated. No native creation, target
                // fallback, measurement or sampling admission occurs in this loop.
                tokio::select! {
                    biased;
                    _ = context.control.cancel.cancelled() => return Err(Fault::cancelled()),
                    _ = tokio::time::sleep(Duration::from_millis(delay)) => {}
                }
            }
        }
        .await;
        if let Err(error) = &result {
            if error.code == "budget.timeout" {
                self.store
                    .cancelGatewayOperation(id, DEADLINE_ELAPSED, now())
                    .await?;
            } else if error.code == "run.cancelled"
                && !context.control.stopping.load(Ordering::SeqCst)
            {
                self.store
                    .cancelGatewayOperation(id, OWNER_CANCELLED, now())
                    .await?;
            }
        }
        result
    }
}
fn retryableLookup(error: &Fault) -> bool {
    matches!(
        error.code.as_str(),
        "model.unavailable" | "model.idleTimeout" | "model.transport"
    ) || (error.code == "model.http"
        && error.params["status"]
            .as_u64()
            .is_some_and(|status| status == 408 || status == 429 || (500..=599).contains(&status)))
}
