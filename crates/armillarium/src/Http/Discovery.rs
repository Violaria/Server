use super::*;

pub(crate) async fn Discover(State(Service): State<Arc<Service>>) -> Json<ProtocolMeta> {
    Json(Service.Host.Meta())
}
pub(crate) async fn Health(
    State(Service): State<Arc<Service>>,
    Extension(Caller): Extension<ArmillaryHost::Caller>,
) -> Json<HostHealth> {
    let ResourceGroups = if Caller.HasScope(&Scope::GatewayRead) {
        Some(Service.Host.ResourceObservations().await)
    } else {
        None
    };
    Json(HostHealth {
        Alive: true,
        StorageReady: Service.Host.Ready().await,
        ModelAvailability: "NotProbed".into(),
        WebAvailable: Service.Config.WebDirectory.is_some(),
        ResourceGroups,
    })
}
pub(crate) async fn ListWorkspaces(State(Service): State<Arc<Service>>) -> Json<Value> {
    Json(json!({"Workspaces":Service.Host.Workspaces(),"ExecutionLocation":"Server"}))
}
pub(crate) async fn ToolDefinitions(State(Service): State<Arc<Service>>) -> Json<Value> {
    Json(json!(Service.Host.ToolDefinitions()))
}
pub(crate) async fn ListWorkflowNodes(
    State(Service): State<Arc<Service>>,
) -> Api<WorkflowNodeList> {
    Ok(Json(Service.Host.WorkflowNodes()))
}
pub(crate) async fn CheckWorkflow(
    State(Service): State<Arc<Service>>,
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    Body: Body,
) -> Api<WorkflowCheckResult> {
    Ok(Json(
        Service
            .Host
            .CheckWorkflow(&Caller, &Parse(Body, "WorkflowCheckRequest")?)
            .await?,
    ))
}
pub(crate) async fn ListDrivers(State(Service): State<Arc<Service>>) -> Api<DriverCatalog> {
    Ok(Json(Service.Host.Drivers()))
}
