//! Authenticated transport only; scheduling and ownership remain in the shared Host.
use super::*;

pub(crate) async fn ListTriggers(State(Service): State<Arc<Service>>) -> Api<TriggerList> {
    Ok(Json(Service.Host.Triggers().await?))
}
pub(crate) async fn GetTrigger(
    State(Service): State<Arc<Service>>,
    RoutePath(Id): RoutePath<String>,
) -> Api<TriggerView> {
    Ok(Json(Service.Host.Trigger(&Id).await?))
}
pub(crate) async fn PublishTrigger(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> Api<TriggerView> {
    Ok(Json(
        Service
            .Host
            .PublishTrigger(&Caller, &Parse(Body, "TriggerPublishRequest")?)
            .await?,
    ))
}
pub(crate) async fn PreviewTrigger(
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> Api<TriggerPreview> {
    Ok(Json(
        Service
            .Host
            .PreviewTrigger(&Parse(Body, "TriggerPreviewRequest")?)
            .await?,
    ))
}
pub(crate) async fn SetTriggerState(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Id): RoutePath<String>,
    Body: Body,
) -> Api<TriggerView> {
    Ok(Json(
        Service
            .Host
            .SetTriggerState(&Caller, &Id, &Parse(Body, "TriggerStateRequest")?)
            .await?,
    ))
}
pub(crate) async fn DeliverTriggerEvent(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Id): RoutePath<String>,
    Body: Body,
) -> Api<TriggerFireView> {
    Ok(Json(
        Service
            .Host
            .DeliverTriggerEvent(&Caller, &Id, &Parse(Body, "TriggerEventRequest")?)
            .await?,
    ))
}
pub(crate) async fn TriggerHistory(
    State(Service): State<Arc<Service>>,
    RoutePath(Id): RoutePath<String>,
    Query(Cursor): Query<PageCursor>,
) -> Api<TriggerHistory> {
    Ok(Json(
        Service
            .Host
            .TriggerHistory(
                &Id,
                Cursor.Before.as_deref().map(DecimalCursor).transpose()?,
            )
            .await?,
    ))
}
pub(crate) async fn TriggerFire(
    State(Service): State<Arc<Service>>,
    RoutePath((Id, Fire)): RoutePath<(String, String)>,
) -> Api<TriggerFireView> {
    Ok(Json(Service.Host.TriggerFire(&Id, &Fire).await?))
}
pub(crate) async fn DecideTriggerFire(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Id, Fire)): RoutePath<(String, String)>,
    Body: Body,
) -> Api<TriggerFireView> {
    Ok(Json(
        Service
            .Host
            .DecideTriggerFire(&Caller, &Id, &Fire, &Parse(Body, "TriggerFireDecision")?)
            .await?,
    ))
}
