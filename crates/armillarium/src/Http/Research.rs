use super::*;

/// Authenticated discovery never probes providers or exposes private egress data.
pub(crate) async fn ResearchCapabilities(
    State(Service): State<Arc<Service>>,
) -> Json<ResearchCapabilities> {
    Json(Service.Host.ResearchCapabilities())
}
pub(crate) async fn CollectResearchPage(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> Api<ResearchCollectReceipt> {
    let Request = Parse(Body, "ResearchCollectRequest")?;
    Ok(Json(
        Service.Host.CollectResearchPage(&Caller, Request).await?,
    ))
}
