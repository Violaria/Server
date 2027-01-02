//! Access to a device assignment grants no phone, session or input privileges.
use super::*;
use ArmillaryProtocol::{ScreenDeviceName, ScreenDeviceRef};
use ArmillaryServerCore::Caller;

fn Authorize(Service: &Service, Caller: &Caller) -> Result<()> {
    Caller.RequireScope(&Scope::DevicesJoin)?;
    if !Service.Workspace.CanManageScreens(Caller) {
        return Err(Fault::New("Phone.Denied", "Screen unavailable"));
    }
    Ok(())
}
pub(crate) async fn ListScreenTargets(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
) -> std::result::Result<Response, ApiError> {
    Authorize(&Service, &Caller)?;
    Ok(PrivatePhone(
        Service.Store.ScreenTargets(Caller.Owner()).await?,
    ))
}
pub(crate) async fn RegisterScreenDevice(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> std::result::Result<Response, ApiError> {
    Authorize(&Service, &Caller)?;
    let Request: ScreenDeviceName = Parse(Body, "ScreenDeviceName")?;
    Ok(PrivatePhone(
        Service
            .Store
            .RegisterScreenDevice(Caller.Owner(), &Request.Name)
            .await?,
    ))
}
pub(crate) async fn ForgetScreenDevice(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> std::result::Result<Response, ApiError> {
    Authorize(&Service, &Caller)?;
    let Request: ScreenDeviceRef = Parse(Body, "ScreenDeviceRef")?;
    Service
        .Store
        .ForgetScreenDevice(Caller.Owner(), &Request.DeviceId)
        .await?;
    Ok(PrivatePhone(Request))
}
pub(crate) async fn DiscoverScreens(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> std::result::Result<Response, ApiError> {
    let Request: ScreenDeviceRef = Parse(Body, "ScreenDeviceRef")?;
    Ok(PrivatePhone(
        Service
            .Workspace
            .DiscoverScreens(&Caller, &Request.DeviceId)
            .await?,
    ))
}
pub(crate) async fn AssignScreen(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> std::result::Result<Response, ApiError> {
    let Target = Parse(Body, "ScreenAssignment")?;
    Ok(PrivatePhone(
        Service.Workspace.AssignScreen(&Caller, Target).await?,
    ))
}
pub(crate) async fn RemoveScreen(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> std::result::Result<Response, ApiError> {
    Authorize(&Service, &Caller)?;
    let Request = Parse(Body, "ScreenRead")?;
    Service.Store.RemoveScreen(Caller.Owner(), &Request).await?;
    Ok(PrivatePhone(Request))
}
pub(crate) async fn AssignScreenInput(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> std::result::Result<Response, ApiError> {
    let Target = Parse(Body, "ScreenInput")?;
    Ok(PrivatePhone(
        Service.Workspace.AssignScreenInput(&Caller, Target).await?,
    ))
}
pub(crate) async fn RemoveScreenInput(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> std::result::Result<Response, ApiError> {
    let Request = Parse(Body, "ScreenInputRef")?;
    Service
        .Workspace
        .RemoveScreenInput(&Caller, &Request)
        .await?;
    Ok(PrivatePhone(Request))
}
pub(crate) async fn ReadScreenInput(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> std::result::Result<Response, ApiError> {
    let Request = Parse(Body, "ScreenInputRef")?;
    Ok(PrivatePhone(
        Service.Workspace.ReadScreenInput(&Caller, &Request).await?,
    ))
}
pub(crate) async fn ControlScreenInput(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> std::result::Result<Response, ApiError> {
    let Request = Parse(Body, "ScreenInputControl")?;
    Ok(PrivatePhone(
        Service
            .Workspace
            .ControlScreenInput(&Caller, Request)
            .await?,
    ))
}
pub(crate) async fn CalibrateScreens(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> std::result::Result<Response, ApiError> {
    let Request = Parse(Body, "ScreenInputRef")?;
    Ok(PrivatePhone(
        Service
            .Workspace
            .CalibrateScreens(&Caller, &Request)
            .await?,
    ))
}
pub(crate) async fn ReadScreenFrame(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> std::result::Result<Response, ApiError> {
    let Request = Parse(Body, "ScreenRead")?;
    let Epoch = *Service.Revocations.borrow();
    let Picture = Service.Workspace.ReadScreenFrame(&Caller, &Request).await?;
    if *Service.Revocations.borrow() != Epoch {
        return Err(Fault::New("Phone.Stale", "Screen access changed").into());
    }
    Ok(PrivatePhone(Picture))
}
