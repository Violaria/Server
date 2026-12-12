use super::*;
pub(crate) async fn ListSessionInputs(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
) -> Api<SessionInputList> {
    Ok(Json(Service.Sessions.Inputs(&Caller, &Session).await?))
}
pub(crate) async fn GetSessionInput(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Input)): RoutePath<(String, String)>,
) -> Api<SessionInput> {
    Ok(Json(
        Service.Sessions.Input(&Caller, &Session, &Input).await?,
    ))
}
pub(crate) async fn WithdrawSessionInput(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Input)): RoutePath<(String, String)>,
) -> Api<SessionInput> {
    Ok(Json(
        Service
            .Sessions
            .WithdrawInput(&Caller, &Session, &Input)
            .await?,
    ))
}
pub(crate) async fn EnqueueSessionInput(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    Headers: HeaderMap,
    Body: Body,
) -> Api<SessionInput> {
    let Key = IdempotencyKey(&Headers)?;
    Ok(Json(
        Service
            .Sessions
            .EnqueueInput(&Caller, &Session, Key, Parse(Body, "SessionInputRequest")?)
            .await?,
    ))
}
