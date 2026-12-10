use super::*;
pub(crate) async fn listSessionCrons(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
) -> Api<SessionCronList> {
    Ok(Json(service.crons(&caller, &session).await?))
}
pub(crate) async fn getSessionCron(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, task)): RoutePath<(String, String)>,
) -> Api<SessionCronView> {
    Ok(Json(service.cron(&caller, &session, &task).await?))
}
pub(crate) async fn createSessionCron(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
    headers: HeaderMap,
    body: Body,
) -> Api<SessionCronView> {
    let key = idempotencyKey(&headers)?;
    Ok(Json(
        service
            .createCron(&caller, &session, key, parse(body, "SessionCronRequest")?)
            .await?,
    ))
}
pub(crate) async fn deleteSessionCron(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, task)): RoutePath<(String, String)>,
) -> Api<SessionCronView> {
    Ok(Json(service.deleteCron(&caller, &session, &task).await?))
}
pub(crate) async fn decideSessionCron(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, task)): RoutePath<(String, String)>,
    body: Body,
) -> Api<SessionCronView> {
    Ok(Json(
        service
            .decideCron(
                &caller,
                &session,
                &task,
                parse(body, "SessionCronDecision")?,
            )
            .await?,
    ))
}
pub(crate) async fn sessionCronHistory(
    Extension(caller): Extension<ArmillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((session, task)): RoutePath<(String, String)>,
    Query(cursor): Query<PageCursor>,
) -> Api<SessionCronFirePage> {
    Ok(Json(
        service
            .cronFires(
                &caller,
                &session,
                &task,
                cursor.before.as_deref().map(decimalCursor).transpose()?,
            )
            .await?,
    ))
}
