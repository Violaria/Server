use super::*;
use ArmillaryProtocol::{
    TransferChunk, TransferList, TransferProgress, TransferReport, TransferView,
};

/// The largest chunk of a transfer, with room for nothing else.
pub(crate) const ChunkBytes: u64 = 8 * 1024 * 1024;

pub(crate) async fn ListTransfers(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
) -> Api<TransferList> {
    Ok(Json(Service.Host.ListTransfers(&Caller).await?))
}
pub(crate) async fn GetTransfer(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Transfer): RoutePath<String>,
) -> Api<TransferView> {
    Ok(Json(Service.Host.GetTransfer(&Caller, &Transfer).await?))
}
pub(crate) async fn TransferProgress(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Device, Transfer)): RoutePath<(String, String)>,
) -> Api<TransferProgress> {
    Ok(Json(
        Service
            .Host
            .TransferProgress(&Caller, &Device, &Transfer)
            .await?,
    ))
}
pub(crate) async fn ReportTransfer(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Device, Transfer)): RoutePath<(String, String)>,
    Body: Body,
) -> Api<Value> {
    let Report: TransferReport = Parse(Body, "TransferReport")?;
    Service
        .Host
        .ReportTransfer(&Caller, &Device, &Transfer, &Report)
        .await?;
    Ok(Json(json!({})))
}
pub(crate) async fn UploadTransferChunk(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Device, Transfer, File, Chunk)): RoutePath<(String, String, u64, u64)>,
    Headers: HeaderMap,
    Body: std::result::Result<axum::body::Bytes, axum::extract::rejection::BytesRejection>,
) -> Api<TransferChunk> {
    let ContentType = Headers
        .get(header::CONTENT_TYPE)
        .and_then(|Value| Value.to_str().ok());
    if !ContentType.is_some_and(|Value| Value.eq_ignore_ascii_case("application/octet-stream")) {
        return Err(Fault::New("Request.Invalid", "Expected application/octet-stream").into());
    }
    let Bytes = Body.map_err(|_| {
        Fault::New(
            "Transfer.Mismatch",
            "The chunk could not be read or exceeds 8 MiB",
        )
    })?;
    Ok(Json(
        Service
            .Host
            .UploadTransferChunk(&Caller, &Device, &Transfer, File, Chunk, Bytes.to_vec())
            .await?,
    ))
}
pub(crate) async fn DownloadTransferChunk(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Device, Transfer, File, Chunk)): RoutePath<(String, String, u64, u64)>,
) -> std::result::Result<Response, ApiError> {
    let (Staged, Bytes) = Service
        .Host
        .DownloadTransferChunk(&Caller, &Device, &Transfer, File, Chunk)
        .await?;
    let mut Response = axum::body::Body::from(Bytes).into_response();
    let Headers = Response.headers_mut();
    Headers.insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/octet-stream"),
    );
    Headers.insert(
        header::HeaderName::from_static("x-content-sha256"),
        header::HeaderValue::from_str(&Staged.Sha256)
            .map_err(|_| Fault::New("Transfer.Mismatch", "Invalid chunk digest"))?,
    );
    Ok(Response)
}
pub(crate) async fn AcknowledgeTransferChunk(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Device, Transfer, File, Chunk)): RoutePath<(String, String, u64, u64)>,
    Body: Body,
) -> Api<TransferChunk> {
    let Receipt: ArmillaryProtocol::TransferChunkReceipt = Parse(Body, "TransferChunkReceipt")?;
    Ok(Json(
        Service
            .Host
            .AcknowledgeTransferChunk(&Caller, &Device, &Transfer, File, Chunk, &Receipt)
            .await?,
    ))
}
/// The protocol a device upgrades to at the bridge of a transfer.
const BridgeProtocol: &str = "armillary-bridge";

/// Upgrades the connection of one end of a transfer, after the Host knows
/// which end it is, and hands it to the Host to meet the other.
pub(crate) async fn BridgeTransfer(
    Extension(Caller): Extension<ArmillaryHost::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Device, Transfer)): RoutePath<(String, String)>,
    mut Request: axum::extract::Request,
) -> std::result::Result<Response, ApiError> {
    let Wanted = Request
        .headers()
        .get(header::UPGRADE)
        .and_then(|Value| Value.to_str().ok())
        .is_some_and(|Value| Value.eq_ignore_ascii_case(BridgeProtocol));
    if !Wanted {
        return Err(Fault::New("Request.Invalid", "Expected Upgrade: armillary-bridge").into());
    }
    let Side = Service
        .Host
        .PrepareBridge(&Caller, &Device, &Transfer)
        .await?;
    let Upgrading = hyper::upgrade::on(&mut Request);
    let Host = Service.Host.clone();
    tokio::spawn(async move {
        if let Ok(Upgraded) = Upgrading.await {
            Host.Bridge(Side, Box::new(hyper_util::rt::TokioIo::new(Upgraded)))
                .await;
        }
    });
    let mut Response = axum::body::Body::empty().into_response();
    *Response.status_mut() = axum::http::StatusCode::SWITCHING_PROTOCOLS;
    let Headers = Response.headers_mut();
    Headers.insert(
        header::CONNECTION,
        header::HeaderValue::from_static("upgrade"),
    );
    Headers.insert(
        header::UPGRADE,
        header::HeaderValue::from_static(BridgeProtocol),
    );
    Ok(Response)
}
