//! Authenticated transport only; the stage settings are kept by the shared Host.
use super::*;

pub(crate) async fn StageSettings(State(Service): State<Arc<Service>>) -> Api<StageSettings> {
    Ok(Json(Service.Host.StageSettings().await?))
}
pub(crate) async fn PublishStageSettings(
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> Api<StageSettings> {
    Ok(Json(
        Service
            .Host
            .PublishStageSettings(&Parse(Body, "StageSettingsUpdate")?)
            .await?,
    ))
}
