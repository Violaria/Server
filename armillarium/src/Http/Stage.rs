//! Authenticated transport only; the stage settings are kept by the shared Host.
use super::*;

pub(crate) async fn StageSettings(State(Service): State<Arc<Service>>) -> Api<StageSettings> {
    Ok(Json(Service.Configuration.StageSettings().await?))
}
pub(crate) async fn PublishStageSettings(
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> Api<StageSettings> {
    Ok(Json(
        Service
            .Configuration
            .PublishStageSettings(&Parse(Body, "StageSettingsUpdate")?)
            .await?,
    ))
}
