use super::*;
use ArmillaryProtocol::{
    DeviceJoin, DeviceJoined, DeviceLease, DeviceList, DeviceRename, DeviceReply, DeviceView,
    Folder, FolderOpen,
};

/// The largest answer of a device: two captured outputs in JSON.
pub(crate) const ReplyBytes: u64 = 4 * 1024 * 1024;
const KeepAlive: Duration =
    Duration::from_millis(ArmillaryProtocol::LimitEventKeepAliveMilliseconds);

pub(crate) async fn ListDevices(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
) -> Api<DeviceList> {
    Ok(Json(Service.Host.Devices(&Caller).await?))
}
pub(crate) async fn JoinDevice(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> Api<DeviceJoined> {
    let Request: DeviceJoin = Parse(Body, "DeviceJoin")?;
    let Joined = Service.Host.JoinDevice(&Caller, &Request).await?;
    // The earlier credential of a device that joins again ends.
    if Request.Rejoin.is_some() {
        Service.AnnounceRevocation();
    }
    Ok(Json(Joined))
}
pub(crate) async fn RenewDeviceLease(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Device): RoutePath<String>,
    Body: Body,
) -> Api<DeviceView> {
    let Request: DeviceLease = Parse(Body, "DeviceLease")?;
    Ok(Json(
        Service
            .Host
            .RenewDeviceLease(&Caller, &Device, &Request)
            .await?,
    ))
}
pub(crate) async fn RevokeDevice(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Device): RoutePath<String>,
) -> Api<DeviceView> {
    let View = Service.Host.RevokeDevice(&Caller, &Device).await?;
    Service.AnnounceRevocation();
    Ok(Json(View))
}
pub(crate) async fn SetDevicePrograms(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Device): RoutePath<String>,
    Body: Body,
) -> Api<DeviceView> {
    let Request: ArmillaryProtocol::DevicePrograms = Parse(Body, "DevicePrograms")?;
    Ok(Json(
        Service
            .Host
            .SetDevicePrograms(&Caller, &Device, &Request)
            .await?,
    ))
}
pub(crate) async fn RenameDevice(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Device): RoutePath<String>,
    Body: Body,
) -> Api<DeviceView> {
    let Request: DeviceRename = Parse(Body, "DeviceRename")?;
    Ok(Json(
        Service
            .Host
            .RenameDevice(&Caller, &Device, &Request)
            .await?,
    ))
}
pub(crate) async fn DeleteFolder(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Device, FolderId)): RoutePath<(String, String)>,
) -> Api<Value> {
    Service
        .Host
        .DeleteFolder(&Caller, &Device, &FolderId)
        .await?;
    Ok(Json(json!({})))
}
pub(crate) async fn DeleteDevice(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Device): RoutePath<String>,
) -> Api<Value> {
    Service.Host.DeleteDevice(&Caller, &Device).await?;
    Service.AnnounceRevocation();
    Ok(Json(json!({})))
}
pub(crate) async fn OpenFolder(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Device): RoutePath<String>,
    Body: Body,
) -> Api<Folder> {
    let Request: FolderOpen = Parse(Body, "FolderOpen")?;
    Ok(Json(
        Service.Host.OpenFolder(&Caller, &Device, &Request).await?,
    ))
}
pub(crate) async fn ReplyDeviceCall(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Device, Call)): RoutePath<(String, String)>,
    Body: Body,
) -> Api<Value> {
    let Reply: DeviceReply = Parse(Body, "DeviceReply")?;
    Service
        .Host
        .ReplyDeviceCall(&Caller, &Device, &Call, Reply)
        .await?;
    Ok(Json(json!({})))
}
/// The calls of a device, for as long as it renews its lease and its
/// credential stays valid. `Host` names the machine that opens the stream.
pub(crate) async fn DeviceCalls(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    Extension(Identity): Extension<AuthIdentity>,
    State(Service): State<Arc<Service>>,
    RoutePath(Device): RoutePath<String>,
    Query(Filter): Query<BTreeMap<String, String>>,
) -> std::result::Result<impl IntoResponse, ApiError> {
    let mut Calls = Service
        .Host
        .DeviceCalls(&Caller, &Device, Filter.get("Host").map(String::as_str))
        .await?;
    let (Sender, Receiver) = mpsc::channel::<std::result::Result<sse::Event, Infallible>>(32);
    let mut Revocations = Service.RevocationWatch();
    tokio::spawn(async move {
        let mut Beat = tokio::time::interval(KeepAlive);
        loop {
            tokio::select! {
                _ = Sender.closed() => break,
                _ = Service.Shutdown.cancelled() => break,
                _ = Beat.tick() => {
                    if Calls.Silent() {
                        break;
                    }
                }
                _ = Revocations.changed() => {
                    if StillAuthenticated(&Service, &Identity).await.is_err() {
                        break;
                    }
                }
                Call = Calls.Next() => {
                    let Some(Frame) = Call.and_then(|Call| serde_json::to_string(&Call).ok()) else {
                        break;
                    };
                    let Frame = sse::Event::default().event("armillary").data(Frame);
                    if Sender.send(Ok(Frame)).await.is_err() {
                        break;
                    }
                }
            }
        }
    });
    Ok(
        Sse::new(tokio_stream::wrappers::ReceiverStream::new(Receiver))
            .keep_alive(sse::KeepAlive::new().interval(KeepAlive)),
    )
}
pub(crate) async fn OpenShell(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Device): RoutePath<String>,
    Body: Body,
) -> Api<ArmillaryProtocol::DeviceShellView> {
    let Start: ArmillaryProtocol::DeviceShellStart = Parse(Body, "DeviceShellStart")?;
    Ok(Json(
        Service.Host.OpenShell(&Caller, &Device, &Start).await?,
    ))
}
pub(crate) async fn ListShells(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Device): RoutePath<String>,
) -> Api<ArmillaryProtocol::DeviceShellList> {
    Ok(Json(Service.Host.ListShells(&Caller, &Device).await?))
}
pub(crate) async fn OperateShell(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Device, Shell)): RoutePath<(String, String)>,
    Body: Body,
) -> Api<ArmillaryProtocol::DeviceShellView> {
    let Operation: ArmillaryProtocol::DeviceShellOperation = Parse(Body, "DeviceShellOperation")?;
    Ok(Json(
        Service
            .Host
            .OperateShell(&Caller, &Device, &Shell, &Operation)
            .await?,
    ))
}
