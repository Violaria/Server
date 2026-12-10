use super::*;

pub(crate) async fn discover(State(service): State<Arc<Service>>) -> Json<ProtocolMeta> {
    Json(service.host.meta())
}
pub(crate) async fn health(
    State(service): State<Arc<Service>>,
    Extension(caller): Extension<ArmillaryHost::Caller>,
) -> Json<HostHealth> {
    let resourceGroups = if caller.hasScope(&Scope::GatewayRead) {
        Some(service.host.resourceObservations().await)
    } else {
        None
    };
    Json(HostHealth {
        alive: true,
        storageReady: service.host.ready().await,
        modelAvailability: "notProbed".into(),
        webAvailable: service.config.webDirectory.is_some(),
        resourceGroups,
    })
}
pub(crate) async fn listWorkspaces(State(service): State<Arc<Service>>) -> Json<Value> {
    Json(json!({"workspaces":service.host.workspaces(),"executionLocation":"server"}))
}
pub(crate) async fn toolDefinitions(State(service): State<Arc<Service>>) -> Json<Value> {
    Json(json!(service.host.toolDefinitions()))
}
pub(crate) async fn listWorkflowNodes(
    State(service): State<Arc<Service>>,
) -> Api<WorkflowNodeList> {
    Ok(Json(service.host.workflowNodes()))
}
pub(crate) async fn checkWorkflow(
    State(service): State<Arc<Service>>,
    Extension(caller): Extension<ArmillaryHost::Caller>,
    body: Body,
) -> Api<WorkflowCheckResult> {
    Ok(Json(
        service
            .host
            .checkWorkflow(&caller, &parse(body, "WorkflowCheckRequest")?)
            .await?,
    ))
}
pub(crate) async fn listDrivers(State(service): State<Arc<Service>>) -> Api<DriverCatalog> {
    Ok(Json(service.host.drivers()))
}
