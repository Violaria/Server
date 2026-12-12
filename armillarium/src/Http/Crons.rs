use super::*;
pub(crate) async fn ListSessionCrons(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
) -> Api<SessionCronList> {
    Ok(Json(Service.Crons(&Caller, &Session).await?))
}
pub(crate) async fn GetSessionCron(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Task)): RoutePath<(String, String)>,
) -> Api<SessionCronView> {
    Ok(Json(Service.Cron(&Caller, &Session, &Task).await?))
}
pub(crate) async fn CreateSessionCron(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    Headers: HeaderMap,
    Body: Body,
) -> Api<SessionCronView> {
    let Key = IdempotencyKey(&Headers)?;
    Ok(Json(
        Service
            .CreateCron(&Caller, &Session, Key, Parse(Body, "SessionCronRequest")?)
            .await?,
    ))
}
pub(crate) async fn DeleteSessionCron(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Task)): RoutePath<(String, String)>,
) -> Api<SessionCronView> {
    Ok(Json(Service.DeleteCron(&Caller, &Session, &Task).await?))
}
pub(crate) async fn DecideSessionCron(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Task)): RoutePath<(String, String)>,
    Body: Body,
) -> Api<SessionCronView> {
    Ok(Json(
        Service
            .DecideCron(
                &Caller,
                &Session,
                &Task,
                Parse(Body, "SessionCronDecision")?,
            )
            .await?,
    ))
}
pub(crate) async fn SessionCronHistory(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Session, Task)): RoutePath<(String, String)>,
    Query(Cursor): Query<PageCursor>,
) -> Api<SessionCronFirePage> {
    Ok(Json(
        Service
            .CronFires(
                &Caller,
                &Session,
                &Task,
                Cursor.Before.as_deref().map(DecimalCursor).transpose()?,
            )
            .await?,
    ))
}
