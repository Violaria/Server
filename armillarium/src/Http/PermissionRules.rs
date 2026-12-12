use super::*;

pub(crate) async fn ListPermissionRules(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
) -> Api<PermissionRuleList> {
    Ok(Json(Service.Approvals.PermissionRules(&Caller).await?))
}
pub(crate) async fn CreatePermissionRule(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> Api<PermissionRuleView> {
    Ok(Json(
        Service
            .Approvals
            .AddPermissionRule(&Caller, &Parse(Body, "PermissionRuleCreate")?)
            .await?,
    ))
}
pub(crate) async fn DeletePermissionRule(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Rule): RoutePath<String>,
) -> Api<Value> {
    Service
        .Approvals
        .RemovePermissionRule(&Caller, &Rule)
        .await?;
    Ok(Json(json!({})))
}
