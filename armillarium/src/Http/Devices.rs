use super::*;
use ArmillaryProtocol::{
    DeviceJoin, DeviceJoined, DeviceLease, DeviceList, DeviceReply, DeviceUpdate, DeviceView,
    Folder, FolderOpen,
};
use ArmillaryServerCore::DeviceChannel;
use ArmillaryServerPorts::Sandboxes::Boot;

/// The largest answer of a device: two captured outputs, or an image Read returns, in JSON.
pub(crate) const ReplyBytes: u64 = 8 * 1024 * 1024;
const KeepAlive: Duration =
    Duration::from_millis(ArmillaryProtocol::LimitEventKeepAliveMilliseconds);

use ArmillaryProtocol::{DeviceConnections, DeviceLink, DeviceMembership};
use std::sync::Weak;
use tokio::sync::Mutex;

/// A call subscription is the sole long-lived owner of its observation.
/// Retain no closed streams, credential data, proxy headers or remote IPs.
#[derive(Default)]
pub(crate) struct LiveLinks(Mutex<Vec<Weak<DeviceLink>>>);
impl LiveLinks {
    async fn Track(&self, Link: DeviceLink) -> Arc<DeviceLink> {
        let Link = Arc::new(Link);
        let mut Links = self.0.lock().await;
        Links.retain(|Entry| Entry.strong_count() != 0);
        Links.push(Arc::downgrade(&Link));
        Link
    }
    async fn Owned(&self, Devices: DeviceList) -> Vec<DeviceLink> {
        let Visible: std::collections::HashSet<_> = Devices
            .Items
            .into_iter()
            .filter(|D| D.Online && D.Membership == DeviceMembership::Active)
            .map(|D| D.Id)
            .collect();
        self.0
            .lock()
            .await
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|Link| Visible.contains(&Link.DeviceId))
            .map(|Link| (*Link).clone())
            .collect()
    }
}

pub(crate) async fn ListDeviceConnections(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    Endpoint: Option<Extension<DeviceEndpointConfig>>,
) -> Api<DeviceConnections> {
    let Devices = Service.Host.Devices(&Caller).await?;
    Ok(Json(DeviceConnections {
        HostId: Service.Host.HostId.clone(),
        Bind: Endpoint.map(|Extension(Config)| Config.Bind),
        Items: Service.DeviceLinks.Owned(Devices).await,
    }))
}

pub(crate) async fn ListDevices(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
) -> Api<DeviceList> {
    Ok(Json(Service.Workspace.Devices(&Caller).await?))
}
/// Only the management router of a ready endpoint supplies this extension.
/// Without a listener we must not mint unusable bearer credentials.
pub(crate) async fn IssueDevicePairing(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    Endpoint: Option<Extension<DeviceEndpointConfig>>,
    Headers: HeaderMap,
    Body: std::result::Result<axum::body::Bytes, axum::extract::rejection::BytesRejection>,
) -> Api<DevicePairingIssued> {
    let Extension(Endpoint) = Endpoint
        .ok_or_else(|| Fault::New("Device.InvalidEndpoint", "The device endpoint is disabled"))?;
    let Invalid = || Fault::New("Request.Invalid", "Invalid device pairing request");
    let ContentType = Headers
        .get(header::CONTENT_TYPE)
        .and_then(|H| H.to_str().ok())
        .and_then(|H| H.split(';').next())
        .ok_or_else(Invalid)?;
    if !ContentType.trim().eq_ignore_ascii_case("application/json") {
        return Err(Invalid().into());
    }
    let Bytes = Body.map_err(|Error| {
        if Error.status() == StatusCode::PAYLOAD_TOO_LARGE {
            Fault::New("Request.TooLarge", "Request body exceeds the size limit")
        } else {
            Invalid()
        }
    })?;
    // Decode directly to catch duplicates, then validate the original JSON
    // so an explicit null cannot turn into an omitted optional property.
    let Target: DevicePairingIssue = serde_json::from_slice(&Bytes).map_err(|_| Invalid())?;
    let Original: Value = serde_json::from_slice(&Bytes).map_err(|_| Invalid())?;
    ValidateDocument("DevicePairingIssue", &Original).map_err(|_| Invalid())?;
    Ok(Json(
        Service
            .Workspace
            .IssueDevicePairing(&Caller, Target, Endpoint.PairingSeconds)
            .await?,
    ))
}

pub(crate) async fn RevokeDevicePairing(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(PairingId): RoutePath<String>,
) -> Api<DevicePairingRevoked> {
    Ok(Json(
        Service
            .Workspace
            .RevokeDevicePairing(&Caller, PairingId)
            .await?,
    ))
}

pub(crate) async fn JoinDevice(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> Api<DeviceJoined> {
    let Request: DeviceJoin = Parse(Body, "DeviceJoin")?;
    let Joined = Service.Workspace.JoinDevice(&Caller, &Request).await?;
    // The earlier credential of a device that joins again ends.
    if Request.Rejoin.is_some() {
        Service.AnnounceRevocation();
    }
    Ok(Json(Joined))
}
pub(crate) async fn RenewDeviceLease(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Device): RoutePath<String>,
    Body: Body,
) -> Api<DeviceView> {
    let Request: DeviceLease = Parse(Body, "DeviceLease")?;
    Ok(Json(
        Service
            .Workspace
            .RenewDeviceLease(&Caller, &Device, &Request)
            .await?,
    ))
}
// The v3 device-scoped route cannot reach a mobile connection.
pub(crate) async fn PhoneHandoff() -> std::result::Result<Response, ApiError> {
    Err(Fault::New("Phone.NotFound", "Use the mobile directory").into())
}
pub(crate) async fn RevokeDevice(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Device): RoutePath<String>,
) -> Api<DeviceView> {
    let View = Service.Workspace.RevokeDevice(&Caller, &Device).await?;
    Service.AnnounceRevocation();
    Ok(Json(View))
}
pub(crate) async fn SetDevicePrograms(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Device): RoutePath<String>,
    Body: Body,
) -> Api<DeviceView> {
    let Request: ArmillaryProtocol::DevicePrograms = Parse(Body, "DevicePrograms")?;
    Ok(Json(
        Service
            .Workspace
            .SetDevicePrograms(&Caller, &Device, &Request)
            .await?,
    ))
}
pub(crate) async fn UpdateDevice(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Device): RoutePath<String>,
    Body: Body,
) -> Api<DeviceView> {
    let Request: DeviceUpdate = Parse(Body, "DeviceUpdate")?;
    Ok(Json(
        Service
            .Workspace
            .UpdateDevice(&Caller, &Device, &Request)
            .await?,
    ))
}
pub(crate) async fn UnmountFolder(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Device, FolderId)): RoutePath<(String, String)>,
) -> Api<Value> {
    Service
        .Workspace
        .UnmountFolder(&Caller, &Device, &FolderId)
        .await?;
    Ok(Json(json!({})))
}
pub(crate) async fn MountFolder(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Device, FolderId)): RoutePath<(String, String)>,
) -> Api<ArmillaryProtocol::Folder> {
    Ok(Json(
        Service
            .Workspace
            .MountFolder(&Caller, &Device, &FolderId)
            .await?,
    ))
}
pub(crate) async fn NameFolder(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Device, FolderId)): RoutePath<(String, String)>,
    Body: Body,
) -> Api<ArmillaryProtocol::Folder> {
    let Request: ArmillaryProtocol::FolderName = Parse(Body, "FolderName")?;
    Ok(Json(
        Service
            .Workspace
            .NameFolder(&Caller, &Device, &FolderId, &Request)
            .await?,
    ))
}
pub(crate) async fn SetFolderMode(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Device, FolderId)): RoutePath<(String, String)>,
    Body: Body,
) -> Api<ArmillaryProtocol::Folder> {
    let Request: ArmillaryProtocol::FolderModeChange = Parse(Body, "FolderModeChange")?;
    Ok(Json(
        Service
            .Workspace
            .SetFolderMode(&Caller, &Device, &FolderId, &Request)
            .await?,
    ))
}
pub(crate) async fn DeleteDevice(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Device): RoutePath<String>,
) -> Api<Value> {
    Service.Workspace.DeleteDevice(&Caller, &Device).await?;
    Service.AnnounceRevocation();
    Ok(Json(json!({})))
}
pub(crate) async fn OpenFolder(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Device): RoutePath<String>,
    Body: Body,
) -> Api<Folder> {
    let Request: FolderOpen = Parse(Body, "FolderOpen")?;
    Ok(Json(
        Service
            .Workspace
            .OpenFolder(&Caller, &Device, &Request)
            .await?,
    ))
}
pub(crate) async fn ReplyDeviceCall(
    Channel: Option<Extension<DeviceChannel>>,
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Device, Call)): RoutePath<(String, String)>,
    Body: Body,
) -> Api<Value> {
    let Reply: DeviceReply = Parse(Body, "DeviceReply")?;
    Service
        .Workspace
        .ReplyDeviceCallFrom(
            &Caller,
            &Device,
            &Call,
            Reply,
            Channel.map_or(DeviceChannel::Ordinary, |Value| Value.0),
        )
        .await?;
    Ok(Json(json!({})))
}
/// The calls of a device, for as long as it renews its lease and its
/// credential stays valid. `Host` names the machine that opens the stream.
pub(crate) async fn DeviceCalls(
    Channel: Option<Extension<DeviceChannel>>,
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    Extension(Identity): Extension<AuthIdentity>,
    State(Service): State<Arc<Service>>,
    RoutePath(Device): RoutePath<String>,
    Query(Filter): Query<BTreeMap<String, String>>,
    Evidence: Option<Extension<crate::DeviceEndpoint::Evidence>>,
) -> std::result::Result<impl IntoResponse, ApiError> {
    let Calls = Service
        .Workspace
        .DeviceCallsFrom(
            &Caller,
            &Device,
            Filter.get("Host").map(String::as_str),
            Channel.map_or(DeviceChannel::Ordinary, |Value| Value.0),
        )
        .await?;
    if Filter.get("Recall").is_some_and(|Value| Value == "true") {
        Calls.Recall().await?;
    }
    let Subscription = Subscription {
        _Link: match Evidence {
            Some(Extension(Item)) => {
                Some(Service.DeviceLinks.Track(Item.Link(Device.clone())).await)
            }
            None => None,
        },
        Revocations: Service.RevocationWatch(),
        Service,
        Identity,
        Caller,
        Calls,
        Device,
        Beat: tokio::time::interval(KeepAlive),
    };
    Subscription.Current().await?;
    let Events = futures_util::stream::unfold(Subscription, |mut Active| async move {
        let Event = Active.Next().await?;
        Some((Ok::<_, Infallible>(Event), Active))
    });
    Ok(Sse::new(Events).keep_alive(sse::KeepAlive::new().interval(KeepAlive)))
}

// Poll only when HTTP can deliver the next event. No detached sender can
// outlive a blocked stream or queue calls past a credential change.
struct Subscription {
    _Link: Option<Arc<DeviceLink>>,
    Service: Arc<Service>,
    Identity: AuthIdentity,
    Caller: ArmillaryServerCore::Caller,
    Calls: ArmillaryServerCore::DeviceStream,
    Device: String,
    Revocations: tokio::sync::watch::Receiver<u64>,
    Beat: tokio::time::Interval,
}
impl Subscription {
    async fn Current(&self) -> Result<()> {
        StillAuthenticated(&self.Service, &self.Identity).await?;
        self.Service
            .Host
            .Identity
            .OwnDevice(&self.Caller, &self.Device)
            .await
    }
    async fn Next(&mut self) -> Option<sse::Event> {
        loop {
            let Call = tokio::select! {
                biased;
                _ = self.Service.Shutdown.cancelled() => return None,
                Changed = self.Revocations.changed() => { Changed.ok()?; None },
                _ = self.Beat.tick() => None,
                Call = self.Calls.Next() => Some(Call?),
            };
            if self.Calls.Silent() || self.Current().await.is_err() {
                return None;
            }
            if let Some(Call) = Call {
                let Frame = serde_json::to_string(&Call).ok()?;
                return Some(sse::Event::default().event("armillary").data(Frame));
            }
        }
    }
}
pub(crate) async fn OpenShell(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Device): RoutePath<String>,
    Body: Body,
) -> Api<ArmillaryProtocol::DeviceShellView> {
    let Start: ArmillaryProtocol::DeviceShellStart = Parse(Body, "DeviceShellStart")?;
    Ok(Json(
        Service
            .Workspace
            .OpenShell(&Caller, &Device, &Start)
            .await?,
    ))
}
pub(crate) async fn ListShells(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Device): RoutePath<String>,
) -> Api<ArmillaryProtocol::DeviceShellList> {
    Ok(Json(Service.Workspace.ListShells(&Caller, &Device).await?))
}
pub(crate) async fn OperateShell(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Device, Shell)): RoutePath<(String, String)>,
    Body: Body,
) -> Api<ArmillaryProtocol::DeviceShellView> {
    let Operation: ArmillaryProtocol::DeviceShellOperation = Parse(Body, "DeviceShellOperation")?;
    Ok(Json(
        Service
            .Workspace
            .OperateShell(&Caller, &Device, &Shell, &Operation)
            .await?,
    ))
}

pub(crate) async fn ListSandboxes(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
) -> Api<ArmillaryProtocol::SandboxList> {
    Ok(Json(Service.Host.Sandboxes(&Caller).await?))
}

#[derive(Clone)]
pub(crate) struct PairingRate {
    Limit: u64,
    Attempts: Arc<std::sync::Mutex<std::collections::VecDeque<tokio::time::Instant>>>,
}

impl PairingRate {
    pub(crate) fn New(Limit: u64) -> Self {
        Self {
            Limit,
            Attempts: Default::default(),
        }
    }
    fn Admit(&self) -> Result<()> {
        let mut History = self
            .Attempts
            .lock()
            .map_err(|_| Fault::New("Device.InvalidEndpoint", "Pairing unavailable"))?;
        let Now = tokio::time::Instant::now();
        while History
            .front()
            .is_some_and(|Time| Now.duration_since(*Time) >= Duration::from_secs(60))
        {
            History.pop_front();
        }
        if History.len() as u64 >= self.Limit {
            return Err(Fault::New(
                "Auth.LoginThrottled",
                "Too many pairing attempts",
            ));
        }
        History.push_back(Now);
        Ok(())
    }
}

fn DeviceBearer(Headers: &HeaderMap) -> Result<&str> {
    let mut Values = Headers.get_all(header::AUTHORIZATION).iter();
    Values
        .next()
        .filter(|_| Values.next().is_none())
        .and_then(|V| V.to_str().ok())
        .and_then(|V| V.strip_prefix("Bearer "))
        .ok_or_else(|| Fault::New("Auth.Required", "Device credential required"))
}

pub(crate) async fn AuthenticateMember(
    State(Service): State<Arc<Service>>,
    RoutePath(Parameters): RoutePath<BTreeMap<String, String>>,
    mut Request: Request,
    Next: Next,
) -> std::result::Result<Response, ApiError> {
    let Id = Parameters
        .get("DeviceId")
        .ok_or_else(|| Fault::New("Device.NotFound", "Device does not exist"))?;
    let (Caller, Identity) = Service
        .Identity
        .AuthenticateDevice(DeviceBearer(Request.headers())?, Id)
        .await?;
    if let Some(Boot) = Request.extensions().get::<Boot>()
        && (Boot.Identity().DeviceId != *Id
            || Boot.Identity().PrincipalId != Caller.Owner()
            || !matches!(&Caller,ArmillaryServerCore::Caller::Principal{KeyId:Some(Key),..} if *Key==Boot.Identity().KeyId))
    {
        return Err(ArmillaryServerPorts::Sandboxes::Unconfirmed().into());
    }
    Request.extensions_mut().insert(DeviceChannel::Dedicated);
    Request.extensions_mut().insert(Caller);
    Request.extensions_mut().insert(Identity);
    Ok(Next.run(Request).await)
}

pub(crate) async fn RedeemPairing(
    State(Service): State<Arc<Service>>,
    Extension(Rate): Extension<PairingRate>,
    Boot: Option<Extension<Boot>>,
    Headers: HeaderMap,
    Body: std::result::Result<axum::body::Bytes, axum::extract::rejection::BytesRejection>,
) -> Api<DeviceJoined> {
    Rate.Admit()?;
    let Bearer = DeviceBearer(&Headers)?;
    let Bytes = Body.map_err(|_| Fault::New("Request.TooLarge", "Invalid device join body"))?;
    let Invalid = || Fault::New("Request.Invalid", "Invalid device join");
    let Join: DeviceJoin = serde_json::from_slice(&Bytes).map_err(|_| Invalid())?;
    let Document: Value = serde_json::from_slice(&Bytes).map_err(|_| Invalid())?;
    ValidateDocument("DeviceJoin", &Document).map_err(|_| Invalid())?;
    let Answer = Service
        .Workspace
        .RedeemPairingFor(Bearer, &Join, Boot.as_ref().map(|V| &V.0))
        .await?;
    if Join.Rejoin.is_some() {
        Service.AnnounceRevocation();
    }
    Ok(Json(Answer))
}

fn PrivatePhone<T: serde::Serialize>(View: T) -> Response {
    let mut Response = Json(View).into_response();
    Response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    Response
}
mod Screens;
pub(crate) use Screens::*;
mod Watch;
pub(crate) use Watch::ReadPhoneScreen;

pub(crate) async fn ListPhoneResources(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
) -> std::result::Result<Response, ApiError> {
    let mut Directory = Service.Workspace.PhoneDirectory(&Caller).await?;
    for Resource in &mut Directory.Items {
        Resource.CanWatch = Watch::Source(&Service, &Caller, Resource).map(|_| true);
    }
    Ok(PrivatePhone(Directory))
}
pub(crate) async fn GetPhoneResource(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Id): RoutePath<String>,
) -> std::result::Result<Response, ApiError> {
    let mut Resource = Service.Workspace.PhoneResource(&Caller, &Id).await?;
    Resource.CanWatch = Watch::Source(&Service, &Caller, &Resource).map(|_| true);
    Ok(PrivatePhone(Resource))
}
pub(crate) async fn ClaimPhone(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> std::result::Result<Response, ApiError> {
    let R: ArmillaryProtocol::PhoneClaim = Parse(Body, "PhoneClaim")?;
    Ok(PrivatePhone(
        Service
            .Workspace
            .ChangePhone(&Caller, &R.RequestId, None, Some(&R.Token))
            .await?,
    ))
}
pub(crate) async fn RebindPhone(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Id): RoutePath<String>,
    Body: Body,
) -> std::result::Result<Response, ApiError> {
    let R: ArmillaryProtocol::PhoneRebind = Parse(Body, "PhoneRebind")?;
    Ok(PrivatePhone(
        Service
            .Workspace
            .ChangePhone(
                &Caller,
                &R.RequestId,
                Some((&Id, R.BindingRevision)),
                Some(&R.Token),
            )
            .await?,
    ))
}
pub(crate) async fn RetirePhone(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Id): RoutePath<String>,
    Body: Body,
) -> std::result::Result<Response, ApiError> {
    let R: ArmillaryProtocol::PhoneRetire = Parse(Body, "PhoneRetire")?;
    Ok(PrivatePhone(
        Service
            .Workspace
            .ChangePhone(&Caller, &R.RequestId, Some((&Id, R.BindingRevision)), None)
            .await?,
    ))
}
pub(crate) async fn ControlPhone(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Id): RoutePath<String>,
    Body: Body,
) -> std::result::Result<Response, ApiError> {
    let R: ArmillaryProtocol::PhoneHandoffRequest = Parse(Body, "PhoneHandoffRequest")?;
    let mut View = Service.Workspace.ControlPhone(&Caller, &Id, &R).await?;
    // A node cannot choose a frame origin. Never move the operator's screen across bindings.
    if View.State == "Human"
        && let Some(Screen) = Service.Config.PhoneScreens.get(&Id)
        && let Ok(Live) = Service.Workspace.PhoneResource(&Caller, &Id).await
        && Live.Binding == "Active"
        && Live.Control == "Human"
        && Live.BindingRevision == Screen.BindingRevision
    {
        View.ScreenUrl = Some(Screen.Url.clone());
    }
    Ok(PrivatePhone(View))
}

pub(crate) async fn ScanPhones(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> std::result::Result<Response, ApiError> {
    let Request: ArmillaryProtocol::PhoneScan = Parse(Body, "PhoneScan")?;
    Ok(PrivatePhone(
        Service
            .Workspace
            .ScanPhones(&Caller, &Request.Device)
            .await?,
    ))
}

pub(crate) async fn RegisterPhone(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> std::result::Result<Response, ApiError> {
    let Request = Parse(Body, "PhoneSelection")?;
    Ok(PrivatePhone(
        Service.Workspace.RegisterPhone(&Caller, Request).await?,
    ))
}

pub(crate) async fn ScanScreens(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> std::result::Result<Response, ApiError> {
    let Request = Parse(Body, "ScreenScan")?;
    Ok(PrivatePhone(
        Service.Workspace.ScanScreens(&Caller, Request).await?,
    ))
}

pub(crate) async fn ConfigureScreen(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> std::result::Result<Response, ApiError> {
    let Request = Parse(Body, "ScreenConfiguration")?;
    Ok(PrivatePhone(
        Service.Workspace.ConfigureScreen(&Caller, Request).await?,
    ))
}
