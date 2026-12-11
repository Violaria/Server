//! Authenticated transport only; each caller's compaction settings are kept by the shared Host.
use super::*;
use ArmillaryHost::Caller;

pub(crate) async fn CompactionSettings(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
) -> Api<CompactionSettings> {
    Ok(Json(Service.Host.CompactionSettings(&Caller).await?))
}
pub(crate) async fn PublishCompactionSettings(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> Api<CompactionSettings> {
    Ok(Json(
        Service
            .Host
            .PublishCompactionSettings(&Caller, &Parse(Body, "CompactionSettingsUpdate")?)
            .await?,
    ))
}
