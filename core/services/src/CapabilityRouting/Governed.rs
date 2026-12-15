//! Native capability calls share the gateway while retaining their real owner.
use super::*;
use ArmillaryGateway::RouteAdmission::{
    CapabilityInput, FixedAdmission, FixedQueue, PreparedCapability,
};
use ArmillaryServerPorts::{
    CapabilityOutput,
    Gateway::{GatewayConfigurationStore, Ledger::*},
};

pub(crate) struct CapabilityInvocation<'a> {
    pub Context: Option<&'a SessionContext>,
    pub Authority: &'a DispatchAuthority,
    pub Consumer: &'a str,
    pub Operation: &'a str,
    pub Fingerprint: Option<&'a str>,
}
impl Capabilities {
    pub(crate) async fn CallGoverned(
        &self,
        Call: CapabilityInvocation<'_>,
        Resolved: &ResolvedCapability,
        Input: &Value,
        Cancel: &CancellationToken,
    ) -> Result<CapabilityOutput> {
        // Keep the gateway state out of the nested session and timeout futures.
        // Poll it on this task so cancellation still drops the whole operation.
        let Execution = Box::pin(self.CallGovernedInner(Call, Resolved, Input, Cancel));
        tokio::select! {
            biased;
            _ = Cancel.cancelled() => Err(Fault::Cancelled()),
            Result = tokio::time::timeout(Duration::from_secs(Resolved.Binding.TimeoutSeconds), Execution) =>
                Result.map_err(|_| Fault::New("Capability.Timeout", "Capability queue or execution exceeded its deadline"))?,
        }
    }
    async fn CallGovernedInner(
        &self,
        Call: CapabilityInvocation<'_>,
        Resolved: &ResolvedCapability,
        Input: &Value,
        Cancel: &CancellationToken,
    ) -> Result<CapabilityOutput> {
        if Call.Operation.is_empty() || Call.Operation.len() > 256 {
            return Err(Fault::New(
                "Capability.InputLimit",
                "Invalid operation identity",
            ));
        }
        if Cancel.is_cancelled() {
            return Err(Fault::Cancelled());
        }
        self.Store.AuthorizeGatewayOwner(Call.Authority).await?;
        let Reference = VersionRef {
            Id: Resolved.Instance.Id.clone(),
            Revision: Resolved.Instance.Revision,
        };
        let Terms = FixedAdmission(
            &Reference,
            self.Store.GatewayInstancePolicy(&Reference.Id).await?,
            FixedQueue {
                MaxQueueMs: 30000,
                MaxQueued: 64,
            },
        );
        let PolicyRef = Terms.Published;
        let Frozen = GatewayFrozenCapabilityTarget {
            Kind: "Capability".into(),
            Id: Resolved.Binding.Id.clone(),
            Capability: Resolved.clone(),
            InstancePolicy: Terms.InstancePolicy,
        };
        let Requirements = GatewayNativeRequirements {
            Capabilities: vec![Resolved.Capability.Id.clone()],
            Profiles: vec![],
            ContinuationFormats: vec![],
            MinimumContextTokens: None,
            EmbeddingFingerprint: Call.Fingerprint.map(str::to_owned),
        };
        let Prepared = PreparedCapability::Admit(
            Arc::new(self.clone()),
            &Frozen,
            &Terms.Policy,
            &Requirements,
            CapabilityInput {
                Context: Call.Context,
                Cancel,
                Value: Input,
            },
        )?;
        self.Driver(&Resolved.Instance.Driver)?
            .ValidateSessionInput(Call.Context, Input)
            .await?;
        let Purpose = match Resolved.Capability.Id.as_str() {
            "Text.Embedding" => GatewayPurpose::Embed,
            "Text.Rerank" => GatewayPurpose::Rerank,
            _ => GatewayPurpose::Capability,
        };
        let Id = CapabilityCallId(&Call.Authority.Owner, Call.Operation);
        let AttemptId = format!("{Id}:1");
        if let Some(Response) = self.Store.GatewayResponse(&AttemptId).await? {
            let Old = self.Store.GatewayCall(&Id).await?;
            let Attempt = self.Store.GatewayAttempt(&AttemptId).await?;
            if Old.Spec.Intent.Owner != Call.Authority.Owner
                || Old.Spec.Intent.Consumer != Call.Consumer
                || Old.Spec.Intent.Purpose != Purpose
                || Old.Spec.Intent.RequestDigest != Prepared.RequestDigest()
                || Attempt.Decision.Target != *Prepared.Target()
                || Attempt.EffectiveRequestDigest.as_deref()
                    != Some(Prepared.EffectiveRequestDigest())
            {
                return Err(Fault::New(
                    "Gateway.ResultConflict",
                    "Accepted capability result belongs to another request",
                ));
            }
            let Output = CapabilityOutput {
                Data: Response.Payload["Data"].clone(),
                Summary: Response.Payload["Summary"].clone(),
                Usage: Response.Payload["Usage"].clone(),
                Artifacts: match Response.Payload.get("Artifacts") {
                    Some(Artifacts) => serde_json::from_value(Artifacts.clone()).map_err(|_| {
                        Fault::New("Capability.Output", "Stored media references are invalid")
                    })?,
                    None => vec![],
                },
            };
            self.ValidateDispatchOutput(Resolved, &Output)?;
            self.Store
                .SettleGatewayAttempt(&Response.Settlement)
                .await?;
            return Ok(Output);
        }
        let Now = crate::MemoryIndexMaintenance::Now();
        let mut Spec = CallSpec {
            SelectionId: None,
            Intent: GatewayCallIntent {
                CallId: Id.clone(),
                Owner: Call.Authority.Owner.clone(),
                Consumer: Call.Consumer.into(),
                Purpose,
                RequestDigest: Prepared.RequestDigest().into(),
                CreatedAtUnixMs: Now,
                ExecutionFence: Call.Authority.Fence.clone(),
            },
            Route: None,
            FixedTarget: Some(Prepared.Target().clone()),
        };
        match self.Store.GatewayCall(&Id).await {
            Ok(Prior) => {
                // A new worker cannot re-authorize an old send by replacing its fence.
                if Prior.Spec.Intent.ExecutionFence != Spec.Intent.ExecutionFence {
                    return Err(Fault::New(
                        "Gateway.ReconcileRequired",
                        "Previous capability execution requires reconciliation",
                    ));
                }
                Spec.Intent.CreatedAtUnixMs = Prior.Spec.Intent.CreatedAtUnixMs;
            }
            Err(Error) if Error.Code == "Gateway.CallMissing" => {}
            Err(Error) => return Err(Error),
        }
        self.Store.AcceptGatewayCall(&Spec).await?;
        let Attempt = match self.Store.LatestGatewayAttempt(&Id).await? {
            Some(Prior)
                if Prior.State == GatewayAttemptState::Prepared
                    || Prior.RemoteCapabilityId.is_some() =>
            {
                Prior
            }
            Some(_) => {
                return Err(Fault::New(
                    "Gateway.ReconcileRequired",
                    "Capability outcome requires reconciliation; do not resend",
                ));
            }
            None => {
                let Decision = GatewayRouteDecision {
                    SelectionId: None,
                    CallId: Id,
                    AttemptId,
                    Consumer: Call.Consumer.into(),
                    Route: None,
                    Policy: None,
                    Target: Prepared.Target().clone(),
                    InstancePolicy: PolicyRef,
                    SelectionOrdinal: 0,
                    Candidates: vec![GatewayCandidateDecision {
                        CandidateId: "fixed".into(),
                        State: GatewayCandidateState::Selected,
                        Reason: None,
                    }],
                    DecidedAtUnixMs: Now,
                };
                let Driver = self.Driver(&Resolved.Instance.Driver)?;
                let Bounds = Driver.QuotaBounds(Resolved, Input)?;
                let Bound = Driver.CostBound(Resolved, Input)?;
                let Estimates = QuotaEstimates(
                    &self.Store.GatewayQuotaRequirements(&Decision).await?,
                    &Bounds,
                )?;
                self.Store
                    .PrepareGatewayAttempt(&Admission {
                        Decision,
                        EffectiveRequestDigest: Some(Prepared.EffectiveRequestDigest().into()),
                        Estimates,
                        Bound,
                        Execution: None,
                    })
                    .await?
            }
        };
        let Grant = Prepared
            .GrantFor(
                Arc::new(self.Store.clone()),
                &Attempt.AttemptId,
                Call.Authority,
            )
            .await?;
        let Output = Prepared.Invoke(Grant).await?;
        if let Some(Remote) = self.Driver(&Resolved.Instance.Driver)?.Remote()
            && let Ok(Saved) = self.Store.GatewayAttempt(&Attempt.AttemptId).await
            && let Some(Id) = Saved.RemoteCapabilityId
        {
            if tokio::time::timeout(
                std::time::Duration::from_secs(5),
                Remote.Completed(Resolved, &Id),
            )
            .await
            .is_err()
            {
                eprintln!(
                    "Timed operation exceeded its settlement period at {}:{}",
                    file!(),
                    line!()
                );
            }
        }
        Ok(Output)
    }
}
