use super::*;
pub(crate) async fn listSessionInputs(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
) -> Api<SessionInputList> {
    Ok(Json(service.inputs(&caller, &session).await?))
}
pub(crate) async fn getSessionInput(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, input)): RoutePath<(String, String)>,
) -> Api<SessionInput> {
    Ok(Json(service.input(&caller, &session, &input).await?))
}
pub(crate) async fn withdrawSessionInput(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, input)): RoutePath<(String, String)>,
) -> Api<SessionInput> {
    Ok(Json(
        service.withdrawInput(&caller, &session, &input).await?,
    ))
}
pub(crate) async fn enqueueSessionInput(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
    headers: HeaderMap,
    body: Body,
) -> Api<SessionInput> {
    let key = idempotencyKey(&headers)?;
    Ok(Json(
        service
            .enqueueInput(&caller, &session, key, parse(body, "SessionInputRequest")?)
            .await?,
    ))
}
