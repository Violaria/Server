//! Retrieval borrows the original sampling liability; it never issues a send marker.
use super::*;
use ArmillaryServerPorts::Gateway::Operations::{
    DeadlineElapsed, OwnerCancelledReason, RemoteOperationRequest, RemoteOperationResult,
    RemoteTerminalCode, RemoteTermination,
};
use std::sync::{Mutex, atomic::Ordering};

#[derive(Default)]
struct DeferredEvents(Mutex<(usize, Vec<(String, Value)>)>);
#[async_trait]
impl EventSink for DeferredEvents {
    async fn Emit(&self, Kind: &str, Value: Value) -> Result<()> {
        let Size = Kind.len()
            + serde_json::to_vec(&Value)
                .map_err(|_| Invalid("Invalid native event"))?
                .len();
        let mut Events = self
            .0
            .lock()
            .map_err(|_| Invalid("Native event buffer unavailable"))?;
        if Size > ArmillaryServerPorts::Limits::NativeStreamBytes - Events.0 {
            return Err(Fault::New(
                "Model.NativeLimit",
                "Remote result events exceed their byte bound",
            ));
        }
        Events.0 += Size;
        Events.1.push((Kind.into(), Value));
        Ok(())
    }
}
impl DeferredEvents {
    async fn Publish(self, Downstream: &dyn EventSink) -> Result<()> {
        let (_, Events) = self
            .0
            .into_inner()
            .map_err(|_| Invalid("Native event buffer unavailable"))?;
        for (Kind, Value) in Events {
            Downstream.Emit(&Kind, Value).await?;
        }
        Ok(())
    }
}
impl PreparedModel {
    /// One bounded lookup of the existing operation. None means it is still pending.
    /// The caller retains its journal lease and schedules the next lookup; no retry
    /// path here can measure, reserve another sample, or create a provider response.
    pub async fn RetrieveOperation(
        &self,
        Ledger: Arc<dyn GatewayLedger>,
        Id: &str,
        Authority: &DispatchAuthority,
        Events: &dyn EventSink,
    ) -> Result<Option<ModelOutcome>> {
        self.Recheck()?;
        let Attempt = Ledger.GatewayAttempt(Id).await?;
        let Call = Ledger.GatewayCall(&Attempt.CallId).await?;
        if (self.Target.Profile.as_deref() != Some("Background")
            && self.Target.Driver != "Armillary")
            || Attempt.Decision.Target != self.Target
            || Attempt.EffectiveRequestDigest.as_deref() != Some(&self.Check.Digest)
            || Call.Spec.Intent.RequestDigest != self.InputDigest
            || !matches!(
                Call.Spec.Intent.Purpose,
                GatewayPurpose::Generate | GatewayPurpose::Summarize
            )
            || self.OriginalRequest.as_ref() != Some(&Ledger.GatewayOperationRequest(Id).await?)
        {
            return Err(Invalid(
                "Remote lookup differs from the original frozen request",
            ));
        }
        let Access = Ledger.AuthorizeGatewayOperation(Id, Authority).await?;
        let Deadline = Access.DeadlineUnixMs;
        let Operation = async {
            let Scheduler = self.Backend.Scheduler();
            let mut Permit = Scheduler
                .AcquireGateway(GatewayAdmission {
                    Group: &self.Scope.Inference().Instance.ResourceGroup,
                    Capacity: self.Scope.Inference().Instance.MaxConcurrency,
                    Job: None,
                    Policy: &self.Policy,
                    Instance: InstancePolicy(&self.Frozen),
                    Principal: Ledger.GatewayPrincipalRate(&Attempt.CallId).await?,
                    Charge: RateCharge::default(),
                    Interactive: false,
                    Cancel: &self.Scope.Inference().Control.Cancel,
                })
                .await?;
            // Recheck after a possibly long resource wait. Authorization never uses
            // the historical worker epoch stored at original request creation.
            let Access = Ledger.AuthorizeGatewayOperation(Id, Authority).await?;
            self.Recheck()?;
            Permit.CommitRate(Id);
            let Grant = DispatchGrant {
                Scheduler: Scheduler.clone(),
                Ledger: Ledger.clone(),
                Attempt,
                Permit,
                Digest: self.Check.Digest.clone(),
                InputDigest: self.InputDigest.clone(),
                Scope: Scope(Some(self.Scope.Owner())),
                Purpose: Call.Spec.Intent.Purpose,
            };
            let Buffered = DeferredEvents::default();
            let Sink = StreamEvents {
                Grant: &Grant,
                Downstream: &Buffered,
                Started: tokio::sync::OnceCell::new(),
                Usage: Mutex::new(None),
            };
            let Result = self
                .Backend
                .RetrieveOperationGranted(
                    &Grant.Permit,
                    RemoteOperationRequest {
                        Context: self.RemoteSession()?,
                        Operation: &Access.Operation.Operation,
                        Tools: &self.Tools,
                        RemainingTokens: self.Check.OutputTokens,
                    },
                    &Sink,
                )
                .await?;
            match Result {
                RemoteOperationResult::Pending { Operation, .. } => {
                    Ledger
                        .CheckpointGatewayOperation(Id, &Operation, Now())
                        .await?;
                    Ledger.AuthorizeGatewayOperation(Id, Authority).await?;
                    Ok(None)
                }
                RemoteOperationResult::Terminated {
                    Origin,
                    RemoteId,
                    State,
                    Response,
                    Usage,
                } => {
                    SettleRate(&Scheduler, Id, &Usage);
                    Ledger
                        .TerminateGatewayOperation(
                            Id,
                            &RemoteTermination {
                                Origin,
                                RemoteId,
                                State: State.clone(),
                                Response,
                                Usage,
                            },
                            Now(),
                        )
                        .await?;
                    Err(Fault::New(
                        RemoteTerminalCode(&State)?,
                        "Remote inference terminated without an executable result",
                    ))
                }
                RemoteOperationResult::Completed(Completion) => {
                    SettleRate(&Scheduler, Id, &Completion.Receipt.Usage);
                    let Output: ModelOutcome = Completion.Output.into();
                    Output.Validate(&self.Scope.Inference(), self.Check.OutputTokens)?;
                    let Response =
                        Grant.Response(Output.Receipt(), Completion.Receipt.Usage.clone())?;
                    if let Err(Error) = Ledger.AcceptGatewayOperation(&Response, Authority).await {
                        // Only a real cancellation/deadline permits cost-only use;
                        // an expired worker lease leaves the result for its successor.
                        if matches!(Error.Code.as_str(), "Run.Cancelled" | "Budget.Timeout") {
                            Ledger
                                .CancelGatewayOperation(
                                    Id,
                                    if Error.Code == "Budget.Timeout" {
                                        DeadlineElapsed
                                    } else {
                                        OwnerCancelledReason
                                    },
                                    Now(),
                                )
                                .await?;
                            Ledger
                                .TerminateGatewayOperation(Id, &Completion.Receipt, Now())
                                .await?;
                        }
                        return Err(Error);
                    }
                    Buffered.Publish(Events).await?;
                    Ok(Some(Output))
                }
            }
        };
        let Result = tokio::time::timeout(
            std::time::Duration::from_millis(Deadline.saturating_sub(Now())),
            Operation,
        )
        .await;
        match Result {
            Ok(Err(Error))
                if Error.Code == "Run.Cancelled"
                    && !self
                        .Scope
                        .Inference()
                        .Control
                        .Stopping
                        .load(Ordering::SeqCst) =>
            {
                Ledger
                    .CancelGatewayOperation(Id, OwnerCancelledReason, Now())
                    .await?;
                Err(Error)
            }
            Ok(Value) => Value,
            Err(_) => {
                Ledger
                    .CancelGatewayOperation(Id, DeadlineElapsed, Now())
                    .await?;
                Err(Fault::New(
                    "Budget.Timeout",
                    "Original remote inference deadline expired",
                ))
            }
        }
    }
}
