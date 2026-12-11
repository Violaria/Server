//! A model turn chooses once before context projection and remote metering.
use super::*;
use serde::{Deserialize, Serialize};

pub fn ModelKey(Reference: &VersionRef) -> String {
    format!("{}@{}", Reference.Id, Reference.Revision)
}
pub fn RouteFor(Snapshot: &SessionSnapshot) -> Option<&GatewayRouteSnapshot> {
    Snapshot
        .GatewayRoutes
        .as_ref()?
        .get(&ModelKey(&Snapshot::Version(
            &Snapshot.Binding.Id,
            Snapshot.Binding.Revision,
        )))
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SelectionIntent {
    pub Id: String,
    pub Owner: GatewayCallOwner,
    pub Slot: String,
    pub RequestDigest: String,
    pub Route: GatewayRouteSnapshot,
    pub CreatedAtUnixMs: u64,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ModelChoice {
    pub Target: GatewayTargetIdentity,
    pub Candidates: Vec<GatewayCandidateDecision>,
    pub DecidedAtUnixMs: u64,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ModelSelection {
    pub Intent: SelectionIntent,
    pub Ordinal: u64,
    pub Choice: Option<ModelChoice>,
}
