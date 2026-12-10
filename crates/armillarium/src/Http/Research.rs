use super::*;

/// Authenticated discovery never probes providers or exposes private egress data.
pub(crate) async fn researchCapabilities(
    State(service): State<Arc<Service>>,
) -> Json<ResearchCapabilities> {
    Json(service.host.researchCapabilities())
}
pub(crate) async fn collectResearchPage(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    body: Body,
) -> Api<ResearchCollectReceipt> {
    let request = parse(body, "ResearchCollectRequest")?;
    Ok(Json(
        service.host.collectResearchPage(&caller, request).await?,
    ))
}
