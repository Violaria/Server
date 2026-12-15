//! Cleanup borrows shared resources but never borrows a cancelled execution lease.
use super::*;
use ArmillaryServerPorts::Gateway::Operations::{
    RemoteOperationRequest, RemoteOperationResult, RemoteTermination,
};
struct Silent {
    Ledger: Arc<dyn GatewayLedger>,
    Id: String,
}
#[async_trait]
impl EventSink for Silent {
    fn SupportsRemoteStream(&self) -> bool {
        self.Ledger.SupportsRemoteStream()
    }
    async fn RemoteFrames(
        &self,
        Operation: &ModelOperationResult,
    ) -> Result<Vec<ArmillaryProtocol::NativeStreamEvent>> {
        self.Ledger
            .GatewayOperationFrames(&self.Id, Operation)
            .await
    }
    async fn RemoteInitialResponse(
        &self,
        Operation: &ModelOperationResult,
    ) -> Result<Option<String>> {
        self.Ledger
            .GatewayInitialResponse(&self.Id, Operation)
            .await
    }

    async fn Emit(&self, _: &str, _: Value) -> Result<()> {
        Ok(())
    }
}
impl PreparedModel {
    /// True means there is no remaining provider cancellation to attempt.
    pub async fn CleanupOperation(&self, Ledger: Arc<dyn GatewayLedger>, Id: &str) -> Result<bool> {
        self.Recheck()?;
        let Attempt = Ledger.GatewayAttempt(Id).await?;
        if Attempt.Decision.Target != self.Target
            || Attempt.EffectiveRequestDigest.as_deref() != Some(self.Check.Digest.as_str())
        {
            return Err(Invalid(
                "Cleanup target differs from its original admission",
            ));
        }
        if self.OriginalRequest.as_ref() != Some(&Ledger.GatewayOperationRequest(Id).await?) {
            return Err(Invalid(
                "Cleanup input differs from the original native request",
            ));
        }
        if Ledger.AuthorizeGatewayCleanup(Id, Now()).await?.is_none() {
            return Ok(true);
        }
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
        let Some(Operation) = Ledger.AuthorizeGatewayCleanup(Id, Now()).await? else {
            return Ok(true);
        };
        self.Recheck()?;
        Permit.CommitRate(Id);
        let Result = self
            .Backend
            .CancelOperationGranted(
                &Permit,
                RemoteOperationRequest {
                    Context: self.RemoteSession()?,
                    Operation: &Operation.Operation,
                    Tools: &self.Tools,
                    RemainingTokens: self.Check.OutputTokens,
                },
                &Silent {
                    Ledger: Ledger.clone(),
                    Id: Id.into(),
                },
            )
            .await?;
        match Result {
            RemoteOperationResult::Pending { Operation, .. } => {
                Ledger
                    .CheckpointGatewayOperation(Id, &Operation, Now())
                    .await?;
                Ok(false)
            }
            RemoteOperationResult::Completed(Completion) => {
                SettleRate(&Scheduler, Id, &Completion.Receipt.Usage);
                Ledger
                    .TerminateGatewayOperation(Id, &Completion.Receipt, Now())
                    .await?;
                Ok(true)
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
                            State,
                            Response,
                            Usage,
                        },
                        Now(),
                    )
                    .await?;
                Ok(true)
            }
        }
    }
}
