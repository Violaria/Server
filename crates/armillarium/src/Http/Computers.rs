use super::*;
use ArmillaryProtocol::{
    ComputerConnect, ComputerList, ComputerReply, ComputerView, Folder, FolderOpen,
};

/// The largest answer of a computer: two captured outputs in JSON.
pub(crate) const ReplyBytes: u64 = 4 * 1024 * 1024;
const KeepAlive: Duration =
    Duration::from_millis(ArmillaryProtocol::LimitEventKeepAliveMilliseconds);

pub(crate) async fn ListComputers(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
) -> Api<ComputerList> {
    Ok(Json(Service.Host.Computers(&Caller).await?))
}
pub(crate) async fn ConnectComputer(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> Api<ComputerView> {
    let Request: ComputerConnect = Parse(Body, "ComputerConnect")?;
    Ok(Json(Service.Host.ConnectComputer(&Caller, &Request).await?))
}
pub(crate) async fn DeleteComputer(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Computer): RoutePath<String>,
) -> Api<Value> {
    Service.Host.DeleteComputer(&Caller, &Computer).await?;
    Ok(Json(json!({})))
}
pub(crate) async fn OpenFolder(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Computer): RoutePath<String>,
    Body: Body,
) -> Api<Folder> {
    let Request: FolderOpen = Parse(Body, "FolderOpen")?;
    Ok(Json(
        Service
            .Host
            .OpenFolder(&Caller, &Computer, &Request)
            .await?,
    ))
}
pub(crate) async fn ReplyComputerCall(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Computer, Call)): RoutePath<(String, String)>,
    Body: Body,
) -> Api<Value> {
    let Reply: ComputerReply = Parse(Body, "ComputerReply")?;
    Service
        .Host
        .ReplyComputerCall(&Caller, &Computer, &Call, Reply)
        .await?;
    Ok(Json(json!({})))
}
/// The calls of a computer, for as long as it repeats `ConnectComputer` and
/// its key stays valid.
pub(crate) async fn ComputerCalls(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    Extension(Identity): Extension<AuthIdentity>,
    State(Service): State<Arc<Service>>,
    RoutePath(Computer): RoutePath<String>,
) -> std::result::Result<impl IntoResponse, ApiError> {
    let mut Calls = Service.Host.ComputerCalls(&Caller, &Computer).await?;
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
