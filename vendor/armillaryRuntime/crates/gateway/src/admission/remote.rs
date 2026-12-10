//! Reconstruct only accepted native input; no current route or model lookup.
use super::*;
use armillaryCore::{
    Control,
    gateway::{ledger::CallRecord, operations::RemoteModelRequest},
};
impl PreparedModel {
    pub fn restoreRemote(
        backend: Arc<dyn ModelDispatch>,
        saved: &RemoteModelRequest,
        call: &CallRecord,
        attempt: &GatewayAttempt,
        control: Arc<Control>,
    ) -> Result<Self> {
        let context = saved.context(control);
        let fixed;
        let fixedPolicy;
        let fixedRequirements;
        let (target, policy, requirements) = if let Some(route) = &call.spec.route {
            let target = route
                .targets
                .iter()
                .find(|target| targetIdentity(target) == attempt.decision.target)
                .ok_or_else(|| {
                    invalid("Original remote target is missing from its frozen route")
                })?;
            let GatewayFrozenTarget::Model(target) = target else {
                return Err(invalid("Remote model requires a model target"));
            };
            (target, &route.policy, &route.route.requirements)
        } else {
            if call.spec.fixedTarget.as_ref() != Some(&attempt.decision.target)
                || saved.gatewaySelection.is_some()
            {
                return Err(invalid("Original fixed remote target changed"));
            }
            // Reconstruction covers only the already accepted endpoint, so the
            // unpublished terms suffice; active retrieval checks the current
            // instance policy in the ledger.
            let terms = fixedAdmission(
                &attempt.decision.target.instance,
                None,
                FixedQueue {
                    maxQueueMs: 30000,
                    maxQueued: 64,
                },
            );
            fixed = GatewayFrozenModelTarget {
                kind: "model".into(),
                id: context.snapshot.binding.id.clone(),
                model: ResolvedModel {
                    binding: context.snapshot.binding.clone(),
                    instance: context.snapshot.instance.clone(),
                },
                driverDigest: attempt.decision.target.driverDigest.clone(),
                instancePolicy: terms.instancePolicy,
            };
            fixedPolicy = terms.policy;
            fixedRequirements = GatewayNativeRequirements {
                capabilities: vec!["chat".into()],
                profiles: vec![],
                continuationFormats: vec![],
                minimumContextTokens: None,
                embeddingFingerprint: None,
            };
            (&fixed, &fixedPolicy, &fixedRequirements)
        };
        let prepared = Self::admit(
            backend,
            target,
            policy,
            requirements,
            ModelInput {
                owner: InferenceOwner::Session(&context),
                messages: &saved.messages,
                tools: &saved.tools,
                remaining: saved.remainingTokens,
            },
        )?;
        if prepared.target != attempt.decision.target
            || prepared.inputDigest != call.spec.intent.requestDigest
            || attempt.effectiveRequestDigest.as_deref() != Some(prepared.check.digest.as_str())
            || prepared.originalRequest.as_ref() != Some(saved)
        {
            return Err(invalid(
                "Reconstructed remote request differs from its original admission",
            ));
        }
        Ok(prepared)
    }
}
