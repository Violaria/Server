//! Listening and operating time of the caller, its allowances, the work on a
//! device and the pictures a Session kept.
use super::*;

pub(crate) async fn ScreenTime(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
) -> Api<ArmillaryProtocol::ScreenTime> {
    Ok(Json(Service.Store.ScreenTime(Caller.Owner()).await?))
}
pub(crate) async fn PublishScreenTime(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> Api<ArmillaryProtocol::ScreenTime> {
    let Update = Parse(Body, "ScreenTimeUpdate")?;
    Ok(Json(
        Service.Store.SetScreenTime(Caller.Owner(), &Update).await?,
    ))
}
pub(crate) async fn EndDeviceWork(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Device): RoutePath<String>,
) -> Api<ArmillaryProtocol::DeviceWorkEnded> {
    Ok(Json(Service.EndDeviceWork(&Caller, &Device).await?))
}
pub(crate) async fn ClearScreenPictures(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
) -> Api<ArmillaryProtocol::ScreenPicturesCleared> {
    Ok(Json(Service.ClearScreenPictures(&Caller, &Session).await?))
}
