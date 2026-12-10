use super::*;

pub(crate) async fn listPermissionRules(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
) -> Api<PermissionRuleList> {
    Ok(Json(service.host.permissionRules(&caller).await?))
}
pub(crate) async fn createPermissionRule(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    body: Body,
) -> Api<PermissionRuleView> {
    Ok(Json(
        service
            .host
            .addPermissionRule(&caller, &parse(body, "PermissionRuleCreate")?)
            .await?,
    ))
}
pub(crate) async fn deletePermissionRule(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(rule): RoutePath<String>,
) -> Api<Value> {
    service.host.removePermissionRule(&caller, &rule).await?;
    Ok(Json(json!({})))
}
