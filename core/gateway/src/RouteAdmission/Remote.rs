//! Reconstruct only accepted native input; no current route or model lookup.
use super::*;
use ArmillaryServerPorts::{
    Control,
    Gateway::{Ledger::CallRecord, Operations::RemoteModelRequest},
};
impl PreparedModel {
    pub fn RestoreRemote(
        Backend: Arc<dyn ModelDispatch>,
        Saved: &RemoteModelRequest,
        Call: &CallRecord,
        Attempt: &GatewayAttempt,
        Control: Arc<Control>,
    ) -> Result<Self> {
        let Context = Saved.Context(Control);
        let Fixed;
        let FixedPolicy;
        let FixedRequirements;
        let (Target, Policy, Requirements) = if let Some(Route) = &Call.Spec.Route {
            let Target = Route
                .Targets
                .iter()
                .find(|Target| TargetIdentity(Target) == Attempt.Decision.Target)
                .ok_or_else(|| {
                    Invalid("Original remote target is missing from its frozen route")
                })?;
            let GatewayFrozenTarget::Model(Target) = Target else {
                return Err(Invalid("Remote model requires a model target"));
            };
            (Target, &Route.Policy, &Route.Route.Requirements)
        } else {
            if Call.Spec.FixedTarget.as_ref() != Some(&Attempt.Decision.Target)
                || Saved.GatewaySelection.is_some()
            {
                return Err(Invalid("Original fixed remote target changed"));
            }
            // Reconstruction covers only the already accepted endpoint, so the
            // unpublished terms suffice; active retrieval checks the current
            // instance policy in the ledger.
            let Terms = FixedAdmission(
                &Attempt.Decision.Target.Instance,
                None,
                FixedQueue {
                    MaxQueueMs: 30000,
                    MaxQueued: 64,
                },
            );
            Fixed = GatewayFrozenModelTarget {
                Kind: "Model".into(),
                Id: Context.Snapshot.Binding.Id.clone(),
                Model: ResolvedModel {
                    Binding: Context.Snapshot.Binding.clone(),
                    Instance: Context.Snapshot.Instance.clone(),
                },
                DriverDigest: Attempt.Decision.Target.DriverDigest.clone(),
                InstancePolicy: Terms.InstancePolicy,
            };
            FixedPolicy = Terms.Policy;
            FixedRequirements = GatewayNativeRequirements {
                Capabilities: vec!["Chat".into()],
                Profiles: vec![],
                ContinuationFormats: vec![],
                MinimumContextTokens: None,
                EmbeddingFingerprint: None,
            };
            (&Fixed, &FixedPolicy, &FixedRequirements)
        };
        let Prepared = Self::Admit(
            Backend,
            Target,
            Policy,
            Requirements,
            ModelInput {
                Owner: InferenceOwner::Session(&Context),
                Messages: &Saved.Messages,
                Tools: &Saved.Tools,
                Remaining: Saved.RemainingTokens,
            },
        )?;
        if Prepared.Target != Attempt.Decision.Target
            || Prepared.InputDigest != Call.Spec.Intent.RequestDigest
            || Attempt.EffectiveRequestDigest.as_deref() != Some(Prepared.Check.Digest.as_str())
            || Prepared.OriginalRequest.as_ref() != Some(Saved)
        {
            return Err(Invalid(
                "Reconstructed remote request differs from its original admission",
            ));
        }
        Ok(Prepared)
    }
}
