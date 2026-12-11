use super::*;
pub(crate) async fn ListSessionInputs(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
) -> Api<SessionInputList> {
    Ok(Json(Service.Inputs(&Caller, &Session).await?))
}
pub(crate) async fn GetSessionInput(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Input)): RoutePath<(String, String)>,
) -> Api<SessionInput> {
    Ok(Json(Service.Input(&Caller, &Session, &Input).await?))
}
pub(crate) async fn WithdrawSessionInput(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Input)): RoutePath<(String, String)>,
) -> Api<SessionInput> {
    Ok(Json(
        Service.WithdrawInput(&Caller, &Session, &Input).await?,
    ))
}
pub(crate) async fn EnqueueSessionInput(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    Headers: HeaderMap,
    Body: Body,
) -> Api<SessionInput> {
    let Key = IdempotencyKey(&Headers)?;
    Ok(Json(
        Service
            .EnqueueInput(&Caller, &Session, Key, Parse(Body, "SessionInputRequest")?)
            .await?,
    ))
}
