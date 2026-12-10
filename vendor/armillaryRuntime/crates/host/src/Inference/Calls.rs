//! A client's model call through the same gateway path as a Session turn:
//! admit the chosen candidate, measure the exact request, then generate under
//! a dispatch grant owned by the call.
use super::*;
use ArmillaryCore::CallContext;

/// The response of one call and the attempt that produced it.
pub(crate) struct CallOutcome {
    pub output: ModelOutput,
    pub attempt: GatewayAttempt,
}

impl GovernedModel {
    /// Generates `input`, whose owner is `call`.
    pub(crate) async fn generateCall(
        &self,
        call: &CallContext,
        target: &GatewayFrozenModelTarget,
        policy: &GatewayPolicy,
        requirements: &GatewayNativeRequirements,
        input: ModelInput<'_>,
        events: &dyn EventSink,
    ) -> Result<CallOutcome> {
        let prepared =
            PreparedModel::admit(self.drivers.clone(), target, policy, requirements, input)?;
        let instancePolicy = Some(VersionRef {
            id: target.instancePolicy.id.clone(),
            revision: target.instancePolicy.revision,
        });
        let authority = DispatchAuthority {
            owner: GatewayCallOwner::Client(GatewayClientOwner {
                kind: "client".into(),
                principalId: call.principalId.clone(),
                callId: call.callId.clone(),
            }),
            fence: None,
        };
        let usage = self.drivers.measurementUsage(&call.inference())?;
        let measureId = format!("measure:{}", call.callId);
        let attempt = self
            .admit(
                &prepared,
                instancePolicy.clone(),
                &authority,
                Operation {
                    id: &measureId,
                    purpose: GatewayPurpose::Measure,
                    execution: None,
                    outputLimit: 0,
                    contextLimit: target.model.binding.contextTokens,
                    measurementUsage: &usage,
                },
            )
            .await?;
        let grant = prepared
            .grantFor(
                Arc::new(self.store.clone()),
                &attempt.attemptId,
                ModelPhase::Measure,
                &authority,
            )
            .await?;
        let measured = prepared.measure(grant).await?;
        ArmillaryCore::Context::requireFit(&measured)?;
        let generateId = format!("generate:{}", call.callId);
        let attempt = self
            .admit(
                &prepared,
                instancePolicy,
                &authority,
                Operation {
                    id: &generateId,
                    purpose: GatewayPurpose::Generate,
                    execution: None,
                    outputLimit: measured.reservedOutputTokens,
                    contextLimit: measured.effectiveContextTokens,
                    measurementUsage: &usage,
                },
            )
            .await?;
        let grant = prepared
            .grantFor(
                Arc::new(self.store.clone()),
                &attempt.attemptId,
                ModelPhase::Generate,
                &authority,
            )
            .await?;
        let output = prepared
            .generateResult(grant, events)
            .await?
            .intoMessage()?;
        let attempt = self.store.gatewayAttempt(&attempt.attemptId).await?;
        Ok(CallOutcome { output, attempt })
    }
}
