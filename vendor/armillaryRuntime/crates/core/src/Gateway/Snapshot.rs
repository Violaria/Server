//! Frozen target closure shared by the router and persistent ledger.
use super::{invalid, validateRoute};
use crate::Result;
use ArmillaryProtocol::*;
use serde_json::json;
use std::collections::BTreeSet;

pub fn version(id: &str, revision: u64) -> VersionRef {
    VersionRef {
        id: id.into(),
        revision,
    }
}

pub fn targetId(target: &GatewayFrozenTarget) -> &str {
    match target {
        GatewayFrozenTarget::Model(target) => &target.id,
        GatewayFrozenTarget::Capability(target) => &target.id,
    }
}

pub fn targetIdentity(target: &GatewayFrozenTarget) -> GatewayTargetIdentity {
    match target {
        GatewayFrozenTarget::Model(target) => GatewayTargetIdentity {
            target: GatewayTargetRef::Model(GatewayModelTargetRef {
                kind: "model".into(),
                reference: version(&target.model.binding.id, target.model.binding.revision),
            }),
            instance: version(&target.model.instance.id, target.model.instance.revision),
            driver: target.model.instance.driver.clone(),
            driverDigest: target.driverDigest.clone(),
            model: Some(target.model.binding.providerModel.clone()),
            profile: target
                .model
                .binding
                .recipe
                .as_ref()
                .map(|recipe| recipe.profile.clone()),
            embeddingFingerprint: None,
        },
        GatewayFrozenTarget::Capability(target) => GatewayTargetIdentity {
            target: GatewayTargetRef::Capability(GatewayCapabilityTargetRef {
                kind: "capability".into(),
                reference: version(
                    &target.capability.binding.id,
                    target.capability.binding.revision,
                ),
                capability: target.capability.binding.capability.clone(),
            }),
            instance: version(
                &target.capability.instance.id,
                target.capability.instance.revision,
            ),
            driver: target.capability.instance.driver.clone(),
            driverDigest: target.capability.driverDigest.clone(),
            model: target.capability.binding.model.clone(),
            profile: None,
            embeddingFingerprint: (target.capability.capability.id == "text.embedding")
                .then(|| crate::StableJson::digest(&target.capability)),
        },
    }
}

pub fn instancePolicy(target: &GatewayFrozenTarget) -> &GatewayInstancePolicy {
    match target {
        GatewayFrozenTarget::Model(target) => &target.instancePolicy,
        GatewayFrozenTarget::Capability(target) => &target.instancePolicy,
    }
}

/// All references must close over the frozen objects, not a live registry lookup.
pub fn validateSnapshot(snapshot: &GatewayRouteSnapshot) -> Result<()> {
    ValidateDocument("GatewayRouteSnapshot", &json!(snapshot)).map_err(invalid)?;
    validateRoute(&snapshot.route)?;
    if snapshot.route.policy != version(&snapshot.policy.id, snapshot.policy.revision) {
        return Err(invalid("Snapshot policy does not match the route"));
    }
    if snapshot.targets.len() != snapshot.route.candidates.len() {
        return Err(invalid("Snapshot target closure is incomplete"));
    }
    let mut ids = BTreeSet::new();
    for target in &snapshot.targets {
        let identity = targetIdentity(target);
        if !ids.insert(targetId(target)) {
            return Err(invalid("Duplicate frozen target"));
        }
        let candidate = snapshot
            .route
            .candidates
            .iter()
            .find(|entry| entry.id == targetId(target))
            .ok_or_else(|| invalid("Frozen target is absent from route"))?;
        if candidate.target != identity.target
            // A policy belongs to an instance ID and serves every revision of it.
            || instancePolicy(target).instance.id != identity.instance.id
        {
            return Err(invalid(
                "Frozen target identity disagrees with the route or instance policy",
            ));
        }
        let (bindingInstance, actualCapability) = match target {
            GatewayFrozenTarget::Model(target) => (&target.model.binding.instance, None),
            GatewayFrozenTarget::Capability(target) => (
                &target.capability.binding.instance,
                Some((
                    &target.capability.binding.capability,
                    &target.capability.capability,
                )),
            ),
        };
        if bindingInstance != &identity.instance {
            return Err(invalid("Binding instance differs from resolved instance"));
        }
        if let Some((reference, capability)) = actualCapability
            && reference != &version(&capability.id, capability.revision)
        {
            return Err(invalid(
                "Capability definition revision differs from binding",
            ));
        }
    }
    Ok(())
}
