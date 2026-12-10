//! Authenticated transport only; each caller's compaction settings are kept by the shared Host.
use super::*;
use armillaryHost::Caller;

pub(crate) async fn compactionSettings(
    Extension(caller): Extension<Caller>,
    State(service): State<Arc<Service>>,
) -> Api<CompactionSettings> {
    Ok(Json(service.host.compactionSettings(&caller).await?))
}
pub(crate) async fn publishCompactionSettings(
    Extension(caller): Extension<Caller>,
    State(service): State<Arc<Service>>,
    body: Body,
) -> Api<CompactionSettings> {
    Ok(Json(
        service
            .host
            .publishCompactionSettings(&caller, &parse(body, "CompactionSettingsUpdate")?)
            .await?,
    ))
}
