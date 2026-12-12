//! Frozen target closure shared by the router and persistent ledger.
use super::{Invalid, ValidateRoute};
use crate::Result;
use ArmillaryProtocol::*;
use serde_json::json;
use std::collections::BTreeSet;

pub fn Version(Id: &str, Revision: u64) -> VersionRef {
    VersionRef {
        Id: Id.into(),
        Revision,
    }
}

pub fn TargetId(Target: &GatewayFrozenTarget) -> &str {
    match Target {
        GatewayFrozenTarget::Model(Target) => &Target.Id,
        GatewayFrozenTarget::Capability(Target) => &Target.Id,
    }
}

pub fn TargetIdentity(Target: &GatewayFrozenTarget) -> GatewayTargetIdentity {
    match Target {
        GatewayFrozenTarget::Model(Target) => GatewayTargetIdentity {
            Target: GatewayTargetVersion::Model(GatewayModelTargetVersion {
                Kind: "Model".into(),
                Reference: Version(&Target.Model.Binding.Id, Target.Model.Binding.Revision),
            }),
            Instance: Version(&Target.Model.Instance.Id, Target.Model.Instance.Revision),
            Driver: Target.Model.Instance.Driver.clone(),
            DriverDigest: Target.DriverDigest.clone(),
            Model: Some(Target.Model.Binding.ProviderModel.clone()),
            Profile: Target
                .Model
                .Binding
                .Recipe
                .as_ref()
                .map(|Recipe| Recipe.Profile.clone()),
            EmbeddingFingerprint: None,
        },
        GatewayFrozenTarget::Capability(Target) => GatewayTargetIdentity {
            Target: GatewayTargetVersion::Capability(GatewayCapabilityTargetVersion {
                Kind: "Capability".into(),
                Reference: Version(
                    &Target.Capability.Binding.Id,
                    Target.Capability.Binding.Revision,
                ),
                Capability: Version(
                    &Target.Capability.Capability.Id,
                    Target.Capability.Capability.Revision,
                ),
            }),
            Instance: Version(
                &Target.Capability.Instance.Id,
                Target.Capability.Instance.Revision,
            ),
            Driver: Target.Capability.Instance.Driver.clone(),
            DriverDigest: Target.Capability.DriverDigest.clone(),
            Model: Target.Capability.Binding.Model.clone(),
            Profile: None,
            EmbeddingFingerprint: (Target.Capability.Capability.Id == "Text.Embedding")
                .then(|| crate::StableJson::Digest(&Target.Capability)),
        },
    }
}

pub fn InstancePolicy(Target: &GatewayFrozenTarget) -> &GatewayInstancePolicy {
    match Target {
        GatewayFrozenTarget::Model(Target) => &Target.InstancePolicy,
        GatewayFrozenTarget::Capability(Target) => &Target.InstancePolicy,
    }
}

/// All references must close over the frozen objects, not a live registry lookup.
pub fn ValidateSnapshot(Snapshot: &GatewayRouteSnapshot) -> Result<()> {
    ValidateDocument("GatewayRouteSnapshot", &json!(Snapshot)).map_err(Invalid)?;
    ValidateRoute(&Snapshot.Route)?;
    if Snapshot.Route.Policy.Id != Snapshot.Policy.Id {
        return Err(Invalid("Snapshot policy does not match the route"));
    }
    if Snapshot.Targets.len() != Snapshot.Route.Candidates.len() {
        return Err(Invalid("Snapshot target closure is incomplete"));
    }
    let mut Ids = BTreeSet::new();
    for Target in &Snapshot.Targets {
        let Identity = TargetIdentity(Target);
        if !Ids.insert(TargetId(Target)) {
            return Err(Invalid("Duplicate frozen target"));
        }
        let Candidate = Snapshot
            .Route
            .Candidates
            .iter()
            .find(|Entry| Entry.Id == TargetId(Target))
            .ok_or_else(|| Invalid("Frozen target is absent from route"))?;
        if !super::TargetNames(&Candidate.Target, &Identity.Target)
            // A policy belongs to an instance ID and serves every revision of it.
            || InstancePolicy(Target).Instance.Id != Identity.Instance.Id
        {
            return Err(Invalid(
                "Frozen target identity disagrees with the route or instance policy",
            ));
        }
        let (BindingInstance, ActualCapability) = match Target {
            GatewayFrozenTarget::Model(Target) => (&Target.Model.Binding.Instance, None),
            GatewayFrozenTarget::Capability(Target) => (
                &Target.Capability.Binding.Instance,
                Some((
                    &Target.Capability.Binding.Capability,
                    &Target.Capability.Capability,
                )),
            ),
        };
        if BindingInstance.Id != Identity.Instance.Id {
            return Err(Invalid("Binding instance differs from resolved instance"));
        }
        if let Some((Reference, Capability)) = ActualCapability
            && Reference.Id != Capability.Id
        {
            return Err(Invalid("Capability definition differs from binding"));
        }
    }
    Ok(())
}
