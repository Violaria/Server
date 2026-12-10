//! Authenticated transport only; scheduling and ownership remain in the shared Host.
use super::*;

pub(crate) async fn listTriggers(State(service): State<Arc<Service>>) -> Api<TriggerList> {
    Ok(Json(service.host.triggers().await?))
}
pub(crate) async fn getTrigger(
    State(service): State<Arc<Service>>,
    RoutePath(id): RoutePath<String>,
) -> Api<TriggerView> {
    Ok(Json(service.host.trigger(&id).await?))
}
pub(crate) async fn publishTrigger(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    body: Body,
) -> Api<TriggerView> {
    Ok(Json(
        service
            .host
            .publishTrigger(&caller, &parse(body, "TriggerPublishRequest")?)
            .await?,
    ))
}
pub(crate) async fn previewTrigger(
    State(service): State<Arc<Service>>,
    body: Body,
) -> Api<TriggerPreview> {
    Ok(Json(
        service
            .host
            .previewTrigger(&parse(body, "TriggerPreviewRequest")?)
            .await?,
    ))
}
pub(crate) async fn setTriggerState(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(id): RoutePath<String>,
    body: Body,
) -> Api<TriggerView> {
    Ok(Json(
        service
            .host
            .setTriggerState(&caller, &id, &parse(body, "TriggerStateRequest")?)
            .await?,
    ))
}
pub(crate) async fn deliverTriggerEvent(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(id): RoutePath<String>,
    body: Body,
) -> Api<TriggerFireView> {
    Ok(Json(
        service
            .host
            .deliverTriggerEvent(&caller, &id, &parse(body, "TriggerEventRequest")?)
            .await?,
    ))
}
pub(crate) async fn triggerHistory(
    State(service): State<Arc<Service>>,
    RoutePath(id): RoutePath<String>,
    Query(cursor): Query<PageCursor>,
) -> Api<TriggerHistory> {
    Ok(Json(
        service
            .host
            .triggerHistory(
                &id,
                cursor.before.as_deref().map(decimalCursor).transpose()?,
            )
            .await?,
    ))
}
pub(crate) async fn triggerFire(
    State(service): State<Arc<Service>>,
    RoutePath((id, fire)): RoutePath<(String, String)>,
) -> Api<TriggerFireView> {
    Ok(Json(service.host.triggerFire(&id, &fire).await?))
}
pub(crate) async fn decideTriggerFire(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((id, fire)): RoutePath<(String, String)>,
    body: Body,
) -> Api<TriggerFireView> {
    Ok(Json(
        service
            .host
            .decideTriggerFire(&caller, &id, &fire, &parse(body, "TriggerFireDecision")?)
            .await?,
    ))
}
