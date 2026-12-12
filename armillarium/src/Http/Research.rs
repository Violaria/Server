use super::*;

/// Authenticated discovery never probes providers or exposes private egress data.
pub(crate) async fn ResearchCapabilities(
    State(Service): State<Arc<Service>>,
) -> Json<ResearchCapabilities> {
    Json(Service.Tooling.ResearchCapabilities())
}
pub(crate) async fn CollectResearchPage(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> Api<ResearchCollectReceipt> {
    let Request = Parse(Body, "ResearchCollectRequest")?;
    Ok(Json(
        Service.Memory.CollectResearchPage(&Caller, Request).await?,
    ))
}
