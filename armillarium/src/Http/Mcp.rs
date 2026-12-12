use super::*;

pub(crate) async fn ListMcpConnections(
    State(Service): State<Arc<Service>>,
) -> Json<McpConnectionList> {
    Json(Service.Tooling.McpConnections())
}
pub(crate) async fn ProbeMcpConnection(
    State(Service): State<Arc<Service>>,
    RoutePath(Server): RoutePath<String>,
) -> Api<McpDiscovery> {
    Ok(Json(Service.Tooling.ProbeMcp(&Server).await?))
}
