//! A model turn chooses once before context projection and remote metering.
use super::*;
use serde::{Deserialize, Serialize};

pub fn modelKey(reference: &VersionRef) -> String {
    format!("{}@{}", reference.id, reference.revision)
}
pub fn routeFor(snapshot: &SessionSnapshot) -> Option<&GatewayRouteSnapshot> {
    snapshot
        .gatewayRoutes
        .as_ref()?
        .get(&modelKey(&Snapshot::version(
            &snapshot.binding.id,
            snapshot.binding.revision,
        )))
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SelectionIntent {
    pub id: String,
    pub owner: GatewayCallOwner,
    pub slot: String,
    pub requestDigest: String,
    pub route: GatewayRouteSnapshot,
    pub createdAtUnixMs: u64,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ModelChoice {
    pub target: GatewayTargetIdentity,
    pub candidates: Vec<GatewayCandidateDecision>,
    pub decidedAtUnixMs: u64,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ModelSelection {
    pub intent: SelectionIntent,
    pub ordinal: u64,
    pub choice: Option<ModelChoice>,
}
