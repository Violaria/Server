use super::*;

pub(crate) async fn listMcpConnections(
    State(service): State<Arc<Service>>,
) -> Json<McpConnectionList> {
    Json(service.mcpConnections())
}
pub(crate) async fn probeMcpConnection(
    State(service): State<Arc<Service>>,
    RoutePath(server): RoutePath<String>,
) -> Api<McpDiscovery> {
    Ok(Json(service.probeMcp(&server).await?))
}
