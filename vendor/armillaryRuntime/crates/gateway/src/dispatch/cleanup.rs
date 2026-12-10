//! Cleanup borrows shared resources but never borrows a cancelled execution lease.
use super::*;
use armillaryCore::gateway::operations::{
    RemoteOperationRequest, RemoteOperationResult, RemoteTermination,
};
struct Silent {
    ledger: Arc<dyn GatewayLedger>,
    id: String,
}
#[async_trait]
impl EventSink for Silent {
    fn supportsRemoteStream(&self) -> bool {
        self.ledger.supportsRemoteStream()
    }
    async fn remoteFrames(
        &self,
        operation: &ModelOperationResult,
    ) -> Result<Vec<armillaryProtocol::NativeStreamEvent>> {
        self.ledger
            .gatewayOperationFrames(&self.id, operation)
            .await
    }
    async fn remoteInitialResponse(
        &self,
        operation: &ModelOperationResult,
    ) -> Result<Option<String>> {
        self.ledger
            .gatewayInitialResponse(&self.id, operation)
            .await
    }

    async fn emit(&self, _: &str, _: Value) -> Result<()> {
        Ok(())
    }
}
impl PreparedModel {
    /// True means there is no remaining provider cancellation to attempt.
    pub async fn cleanupOperation(&self, ledger: Arc<dyn GatewayLedger>, id: &str) -> Result<bool> {
        self.recheck()?;
        let attempt = ledger.gatewayAttempt(id).await?;
        if attempt.decision.target != self.target
            || attempt.effectiveRequestDigest.as_deref() != Some(self.check.digest.as_str())
        {
            return Err(invalid(
                "Cleanup target differs from its original admission",
            ));
        }
        if self.originalRequest.as_ref() != Some(&ledger.gatewayOperationRequest(id).await?) {
            return Err(invalid(
                "Cleanup input differs from the original native request",
            ));
        }
        if ledger.authorizeGatewayCleanup(id, now()).await?.is_none() {
            return Ok(true);
        }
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
        let Some(operation) = ledger.authorizeGatewayCleanup(id, now()).await? else {
            return Ok(true);
        };
        self.recheck()?;
        let result = self
            .backend
            .cancelOperationGranted(
                &permit,
                RemoteOperationRequest {
                    context: self.remoteSession()?,
                    operation: &operation.operation,
                    tools: &self.tools,
                    remainingTokens: self.check.outputTokens,
                },
                &Silent {
                    ledger: ledger.clone(),
                    id: id.into(),
                },
            )
            .await?;
        match result {
            RemoteOperationResult::Pending { operation, .. } => {
                ledger
                    .checkpointGatewayOperation(id, &operation, now())
                    .await?;
                Ok(false)
            }
            RemoteOperationResult::Completed(completion) => {
                ledger
                    .terminateGatewayOperation(id, &completion.receipt, now())
                    .await?;
                Ok(true)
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
                            state,
                            response,
                            usage,
                        },
                        now(),
                    )
                    .await?;
                Ok(true)
            }
        }
    }
}
