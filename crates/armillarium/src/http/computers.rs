use super::*;
use armillaryProtocol::{
    ComputerConnect, ComputerList, ComputerReply, ComputerView, Folder, FolderOpen,
};

/// The largest answer of a computer: two captured outputs in JSON.
pub(crate) const REPLY_BYTES: u64 = 4 * 1024 * 1024;
const KEEP_ALIVE: Duration =
    Duration::from_millis(armillaryProtocol::LIMIT_EVENT_KEEP_ALIVE_MILLISECONDS);

pub(crate) async fn listComputers(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
) -> Api<ComputerList> {
    Ok(Json(service.host.computers(&caller).await?))
}
pub(crate) async fn connectComputer(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    body: Body,
) -> Api<ComputerView> {
    let request: ComputerConnect = parse(body, "ComputerConnect")?;
    Ok(Json(service.host.connectComputer(&caller, &request).await?))
}
pub(crate) async fn deleteComputer(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(computer): RoutePath<String>,
) -> Api<Value> {
    service.host.deleteComputer(&caller, &computer).await?;
    Ok(Json(json!({})))
}
pub(crate) async fn openFolder(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(computer): RoutePath<String>,
    body: Body,
) -> Api<Folder> {
    let request: FolderOpen = parse(body, "FolderOpen")?;
    Ok(Json(
        service
            .host
            .openFolder(&caller, &computer, &request)
            .await?,
    ))
}
pub(crate) async fn replyComputerCall(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((computer, call)): RoutePath<(String, String)>,
    body: Body,
) -> Api<Value> {
    let reply: ComputerReply = parse(body, "ComputerReply")?;
    service
        .host
        .replyComputerCall(&caller, &computer, &call, reply)
        .await?;
    Ok(Json(json!({})))
}
/// The calls of a computer, for as long as it repeats `connectComputer` and
/// its key stays valid.
pub(crate) async fn computerCalls(
    Extension(caller): Extension<armillaryHost::Caller>,
    Extension(identity): Extension<AuthIdentity>,
    State(service): State<Arc<Service>>,
    RoutePath(computer): RoutePath<String>,
) -> std::result::Result<impl IntoResponse, ApiError> {
    let mut calls = service.host.computerCalls(&caller, &computer).await?;
    let (sender, receiver) = mpsc::channel::<std::result::Result<sse::Event, Infallible>>(32);
    let mut revocations = service.revocationWatch();
    tokio::spawn(async move {
        let mut beat = tokio::time::interval(KEEP_ALIVE);
        loop {
            tokio::select! {
                _ = sender.closed() => break,
                _ = service.shutdown.cancelled() => break,
                _ = beat.tick() => {
                    if calls.silent() {
                        break;
                    }
                }
                _ = revocations.changed() => {
                    if stillAuthenticated(&service, &identity).await.is_err() {
                        break;
                    }
                }
                call = calls.next() => {
                    let Some(frame) = call.and_then(|call| serde_json::to_string(&call).ok()) else {
                        break;
                    };
                    let frame = sse::Event::default().event("armillary").data(frame);
                    if sender.send(Ok(frame)).await.is_err() {
                        break;
                    }
                }
            }
        }
    });
    Ok(
        Sse::new(tokio_stream::wrappers::ReceiverStream::new(receiver))
            .keep_alive(sse::KeepAlive::new().interval(KEEP_ALIVE)),
    )
}
