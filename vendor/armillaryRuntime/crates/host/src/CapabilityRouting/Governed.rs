//! Native capability calls share the gateway while retaining their real owner.
use super::*;
use ArmillaryCore::{
    CapabilityOutput,
    Gateway::{GatewayConfigurationStore, Ledger::*},
};
use ArmillaryGateway::RouteAdmission::{
    CapabilityInput, FixedQueue, PreparedCapability, fixedAdmission,
};

pub(crate) struct CapabilityInvocation<'a> {
    pub context: Option<&'a SessionContext>,
    pub authority: &'a DispatchAuthority,
    pub consumer: &'a str,
    pub operation: &'a str,
    pub fingerprint: Option<&'a str>,
}
impl Capabilities {
    pub(crate) async fn callGoverned(
        &self,
        call: CapabilityInvocation<'_>,
        resolved: &ResolvedCapability,
        input: &Value,
        cancel: &CancellationToken,
    ) -> Result<CapabilityOutput> {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(Fault::cancelled()),
            result = tokio::time::timeout(Duration::from_secs(resolved.binding.timeoutSeconds), self.callGovernedInner(call, resolved, input, cancel)) =>
                result.map_err(|_| Fault::new("capability.timeout", "Capability queue or execution exceeded its deadline"))?,
        }
    }
    async fn callGovernedInner(
        &self,
        call: CapabilityInvocation<'_>,
        resolved: &ResolvedCapability,
        input: &Value,
        cancel: &CancellationToken,
    ) -> Result<CapabilityOutput> {
        if call.operation.is_empty() || call.operation.len() > 256 {
            return Err(Fault::new(
                "capability.inputLimit",
                "Invalid operation identity",
            ));
        }
        if cancel.is_cancelled() {
            return Err(Fault::cancelled());
        }
        self.store.authorizeGatewayOwner(call.authority).await?;
        let reference = VersionRef {
            id: resolved.instance.id.clone(),
            revision: resolved.instance.revision,
        };
        let terms = fixedAdmission(
            &reference,
            self.store.gatewayInstancePolicy(&reference).await?,
            FixedQueue {
                maxQueueMs: 30000,
                maxQueued: 64,
            },
        );
        let policyRef = terms.published;
        let frozen = GatewayFrozenCapabilityTarget {
            kind: "capability".into(),
            id: resolved.binding.id.clone(),
            capability: resolved.clone(),
            instancePolicy: terms.instancePolicy,
        };
        let requirements = GatewayNativeRequirements {
            capabilities: vec![resolved.capability.id.clone()],
            profiles: vec![],
            continuationFormats: vec![],
            minimumContextTokens: None,
            embeddingFingerprint: call.fingerprint.map(str::to_owned),
        };
        let prepared = PreparedCapability::admit(
            Arc::new(self.clone()),
            &frozen,
            &terms.policy,
            &requirements,
            CapabilityInput {
                context: call.context,
                cancel,
                value: input,
            },
        )?;
        self.driver(&resolved.instance.driver)?
            .validateSessionInput(call.context, input)
            .await?;
        let purpose = match resolved.capability.id.as_str() {
            "text.embedding" => GatewayPurpose::Embed,
            "text.rerank" => GatewayPurpose::Rerank,
            _ => GatewayPurpose::Capability,
        };
        let id = capabilityCallId(&call.authority.owner, call.operation);
        let attemptId = format!("{id}:1");
        if let Some(response) = self.store.gatewayResponse(&attemptId).await? {
            let old = self.store.gatewayCall(&id).await?;
            let attempt = self.store.gatewayAttempt(&attemptId).await?;
            if old.spec.intent.owner != call.authority.owner
                || old.spec.intent.consumer != call.consumer
                || old.spec.intent.purpose != purpose
                || old.spec.intent.requestDigest != prepared.requestDigest()
                || attempt.decision.target != *prepared.target()
                || attempt.effectiveRequestDigest.as_deref()
                    != Some(prepared.effectiveRequestDigest())
            {
                return Err(Fault::new(
                    "gateway.resultConflict",
                    "Accepted capability result belongs to another request",
                ));
            }
            let output = CapabilityOutput {
                data: response.payload["data"].clone(),
                summary: response.payload["summary"].clone(),
                usage: response.payload["usage"].clone(),
                artifacts: match response.payload.get("artifacts") {
                    Some(artifacts) => serde_json::from_value(artifacts.clone()).map_err(|_| {
                        Fault::new("capability.output", "Stored media references are invalid")
                    })?,
                    None => vec![],
                },
            };
            self.validateDispatchOutput(resolved, &output)?;
            self.store
                .settleGatewayAttempt(&response.settlement)
                .await?;
            return Ok(output);
        }
        let now = crate::MemoryIndexMaintenance::now();
        let mut spec = CallSpec {
            selectionId: None,
            intent: GatewayCallIntent {
                callId: id.clone(),
                owner: call.authority.owner.clone(),
                consumer: call.consumer.into(),
                purpose,
                requestDigest: prepared.requestDigest().into(),
                createdAtUnixMs: now,
                executionFence: call.authority.fence.clone(),
            },
            route: None,
            fixedTarget: Some(prepared.target().clone()),
        };
        match self.store.gatewayCall(&id).await {
            Ok(prior) => {
                // A new worker cannot re-authorize an old send by replacing its fence.
                if prior.spec.intent.executionFence != spec.intent.executionFence {
                    return Err(Fault::new(
                        "gateway.reconcileRequired",
                        "Previous capability execution requires reconciliation",
                    ));
                }
                spec.intent.createdAtUnixMs = prior.spec.intent.createdAtUnixMs;
            }
            Err(error) if error.code == "gateway.callMissing" => {}
            Err(error) => return Err(error),
        }
        self.store.acceptGatewayCall(&spec).await?;
        let attempt = match self.store.latestGatewayAttempt(&id).await? {
            Some(prior)
                if prior.state == GatewayAttemptState::Prepared
                    || prior.remoteCapabilityId.is_some() =>
            {
                prior
            }
            Some(_) => {
                return Err(Fault::new(
                    "gateway.reconcileRequired",
                    "Capability outcome requires reconciliation; do not resend",
                ));
            }
            None => {
                let decision = GatewayRouteDecision {
                    selectionId: None,
                    callId: id,
                    attemptId,
                    consumer: call.consumer.into(),
                    route: None,
                    policy: None,
                    target: prepared.target().clone(),
                    instancePolicy: policyRef,
                    selectionOrdinal: 0,
                    candidates: vec![GatewayCandidateDecision {
                        candidateId: "fixed".into(),
                        state: GatewayCandidateState::Selected,
                        reason: None,
                    }],
                    decidedAtUnixMs: now,
                };
                let driver = self.driver(&resolved.instance.driver)?;
                let bounds = driver.quotaBounds(resolved, input)?;
                let bound = driver.costBound(resolved, input)?;
                let estimates = quotaEstimates(
                    &self.store.gatewayQuotaRequirements(&decision).await?,
                    &bounds,
                )?;
                self.store
                    .prepareGatewayAttempt(&Admission {
                        decision,
                        effectiveRequestDigest: Some(prepared.effectiveRequestDigest().into()),
                        estimates,
                        bound,
                        execution: None,
                    })
                    .await?
            }
        };
        let grant = prepared
            .grantFor(
                Arc::new(self.store.clone()),
                &attempt.attemptId,
                call.authority,
            )
            .await?;
        prepared.invoke(grant).await
    }
}
