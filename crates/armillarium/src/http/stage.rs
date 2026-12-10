//! Authenticated transport only; the stage settings are kept by the shared Host.
use super::*;

pub(crate) async fn stageSettings(State(service): State<Arc<Service>>) -> Api<StageSettings> {
    Ok(Json(service.host.stageSettings().await?))
}
pub(crate) async fn publishStageSettings(
    State(service): State<Arc<Service>>,
    body: Body,
) -> Api<StageSettings> {
    Ok(Json(
        service
            .host
            .publishStageSettings(&parse(body, "StageSettingsUpdate")?)
            .await?,
    ))
}
