//! Both Hosts use the same original sampling request for remote inference.
use super::*;
use ArmillaryServerPorts::Gateway::Operations::{DeadlineElapsed, OwnerCancelledReason};
use std::sync::atomic::Ordering;
impl GovernedModel {
    pub(crate) async fn CleanupOperation(&self, Id: &str) -> Result<bool> {
        if self
            .Store
            .AuthorizeGatewayCleanup(Id, Now())
            .await?
            .is_none()
        {
            return Ok(true);
        }
        let Attempt = self.Store.GatewayAttempt(Id).await?;
        let Call = self.Store.GatewayCall(&Attempt.CallId).await?;
        let Saved = self.Store.GatewayOperationRequest(Id).await?;
        let Prepared = PreparedModel::RestoreRemote(
            self.Drivers.clone(),
            &Saved,
            &Call,
            &Attempt,
            Arc::new(Control::default()),
        )?;
        Prepared
            .CleanupOperation(Arc::new(self.Store.clone()), Id)
            .await
    }

    pub(super) async fn ResumeOperation(
        &self,
        Current: &SessionContext,
        Journal: &dyn InferenceJournal,
        Execution: &ExecutionReservation,
        Id: &str,
        Events: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        let Authority = Journal.InferenceAuthority()?;
        let Attempt = self.Store.GatewayAttempt(Id).await?;
        let Call = self.Store.GatewayCall(&Attempt.CallId).await?;
        let SameBudget = match Execution {
            ExecutionReservation::Account(Reservation) => {
                Attempt.ExecutionBudget.as_ref() == Some(Reservation)
            }
            ExecutionReservation::Workflow(Reservation) => {
                Attempt.WorkflowBudget.as_ref() == Some(Reservation)
            }
            _ => false,
        };
        if Authority.Owner != Call.Spec.Intent.Owner || !SameBudget {
            return Err(Fault::New(
                "Gateway.Owner",
                "Remote inference belongs to another sampling reservation",
            ));
        }
        let Saved = self.Store.GatewayOperationRequest(Id).await?;
        if Saved.SessionId != Current.SessionId || Saved.WorkspaceId != Current.WorkspaceId {
            return Err(Fault::New(
                "Gateway.Owner",
                "Remote inference belongs to another Session",
            ));
        }
        let Context = Saved.Context(Current.Control.clone());
        let Prepared = PreparedModel::RestoreRemote(
            self.Drivers.clone(),
            &Saved,
            &Call,
            &Attempt,
            Current.Control.clone(),
        )?;
        if let Some(Response) = self.Store.GatewayResponse(Id).await? {
            self.Store.AuthorizeRemoteReplay(Id, &Authority).await?;
            let Output = ModelOutcome::FromReceipt(&Response.Payload)?;
            Output.Validate(&Context.Inference(), Prepared.OutputTokens())?;
            return Ok(Output);
        }
        self.PollOperation(&Prepared, &Context, Journal, Id, Events)
            .await
    }
    pub(super) async fn PollOperation(
        &self,
        Prepared: &PreparedModel,
        Context: &SessionContext,
        Journal: &dyn InferenceJournal,
        Id: &str,
        Events: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        let Result = async {
            let mut Failures = 0_u32;
            loop {
                Context.Control.SafePoint(Journal).await?;
                let Authority = Journal.InferenceAuthority()?;
                let Delay = match Prepared
                    .RetrieveOperation(Arc::new(self.Store.clone()), Id, &Authority, Events)
                    .await
                {
                    Ok(Some(Output)) => return Ok(Output),
                    Ok(None) => {
                        Failures = 0;
                        500
                    }
                    Err(Error) if RetryableLookup(&Error) => {
                        Failures = Failures.saturating_add(1);
                        let Backoff = 500_u64 << Failures.min(5);
                        let Delay = Error
                            .Inference
                            .as_ref()
                            .and_then(|Failure| Failure.RetryAfterMs)
                            // A lookup failure without a provider hint waits the local backoff alone.
                            .unwrap_or(0)
                            .max(Backoff);
                        let Access = self.Store.AuthorizeGatewayOperation(Id, &Authority).await?;
                        Delay.min(Access.DeadlineUnixMs.saturating_sub(Now()))
                    }
                    Err(Error) => return Err(Error),
                };
                // Only idempotent lookup is repeated. No native creation, target
                // fallback, measurement or sampling admission occurs in this loop.
                tokio::select! {
                    biased;
                    _ = Context.Control.Cancel.cancelled() => return Err(Fault::Cancelled()),
                    _ = tokio::time::sleep(Duration::from_millis(Delay)) => {}
                }
            }
        }
        .await;
        if let Err(Error) = &Result {
            if Error.Code == "Budget.Timeout" {
                self.Store
                    .CancelGatewayOperation(Id, DeadlineElapsed, Now())
                    .await?;
            } else if Error.Code == "Run.Cancelled"
                && !Context.Control.Stopping.load(Ordering::SeqCst)
            {
                self.Store
                    .CancelGatewayOperation(Id, OwnerCancelledReason, Now())
                    .await?;
            }
        }
        Result
    }
}
fn RetryableLookup(Error: &Fault) -> bool {
    matches!(
        Error.Code.as_str(),
        "Model.Unavailable" | "Model.IdleTimeout" | "Model.Transport"
    ) || (Error.Code == "Model.Http"
        && Error.Params["Status"]
            .as_u64()
            .is_some_and(|Status| Status == 408 || Status == 429 || (500..=599).contains(&Status)))
}
