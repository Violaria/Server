//! The attention view: what needs the caller and what finished across the
//! Sessions its grants reach, the event stream that changes it, and the
//! caller's seen cursors.
use super::*;
use armillaryHost::Caller;

type Frame = std::result::Result<sse::Event, Infallible>;
const KEEP_ALIVE: Duration =
    Duration::from_millis(armillaryProtocol::LIMIT_EVENT_KEEP_ALIVE_MILLISECONDS);
/// Time a subscriber has to take one frame before its stream ends.
const FRAME_TIMEOUT: Duration = Duration::from_secs(5);

async fn deliver(sender: &mpsc::Sender<Frame>, frame: sse::Event) -> bool {
    matches!(
        tokio::time::timeout(FRAME_TIMEOUT, sender.send(Ok(frame))).await,
        Ok(Ok(()))
    )
}
fn faultFrame(fault: Fault) -> sse::Event {
    let fault = withholdInternal(fault, &id());
    sse::Event::default()
        .event("protocol.error")
        .data(json!({"code":fault.code,"params":fault.params}).to_string())
}
fn frame(event: &AttentionEvent) -> Result<sse::Event> {
    let data = serde_json::to_string(event)
        .map_err(|error| Fault::new("storage.eventEncoding", error.to_string()))?;
    Ok(sse::Event::default()
        .event("armillary")
        .id(event.sequence.clone())
        .data(data))
}
/// The sequence a stream resumes after: the reconnect header, else `after`
/// in the query, else the current attention sequence.
async fn resumePoint(
    service: &Service,
    query: &BTreeMap<String, String>,
    headers: &HeaderMap,
) -> Result<u64> {
    let named = match headers.get(HEADER_LAST_EVENT_ID) {
        Some(value) => Some(
            value
                .to_str()
                .map_err(|_| {
                    Fault::new("events.invalidCursor", "Cursor must be a decimal sequence")
                })?
                .to_owned(),
        ),
        None => query.get("after").cloned(),
    };
    match named {
        Some(text) => decimalCursor(&text),
        None => service.host.store.attentionSequence().await,
    }
}

pub(crate) async fn listAttention(
    Extension(caller): Extension<Caller>,
    State(service): State<Arc<Service>>,
    Query(query): Query<BTreeMap<String, String>>,
) -> Api<AttentionList> {
    Ok(Json(
        service
            .attention(&caller, query.get("after").map(String::as_str))
            .await?,
    ))
}
pub(crate) async fn markSessionSeen(
    Extension(caller): Extension<Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
    body: Body,
) -> Api<SessionSeen> {
    Ok(Json(
        service
            .markSessionSeen(&caller, &session, &parse(body, "MarkSeenRequest")?)
            .await?,
    ))
}
/// The attention events after the resume point that the caller's grants
/// reach, then each new one as it is appended. A cursor older than the
/// retained events is refused before the stream opens.
pub(crate) async fn attentionEvents(
    Extension(caller): Extension<Caller>,
    Extension(identity): Extension<AuthIdentity>,
    State(service): State<Arc<Service>>,
    Query(query): Query<BTreeMap<String, String>>,
    headers: HeaderMap,
) -> std::result::Result<Response, ApiError> {
    let mut after = resumePoint(&service, &query, &headers).await?;
    let mut changed = service.subscribeAttention().await?;
    let mut revocations = service.revocationWatch();
    stillAuthenticated(&service, &identity).await?;
    service.attentionEvents(&caller, after).await?;
    let (sender, receiver) = mpsc::channel::<Frame>(64);
    tokio::spawn(async move {
        loop {
            let batch = match service.attentionEvents(&caller, after).await {
                Ok(batch) => batch,
                Err(fault) => {
                    deliver(&sender, faultFrame(fault)).await;
                    return;
                }
            };
            for event in &batch.events {
                let Ok(frame) = frame(event) else { return };
                if !deliver(&sender, frame).await {
                    return;
                }
            }
            // A read that moved the cursor may have left more events behind it.
            if batch.through > after {
                after = batch.through;
                continue;
            }
            tokio::select! {
                _ = sender.closed() => return,
                _ = service.shutdown.cancelled() => return,
                _ = changed.changed() => {}
                _ = revocations.changed() => {
                    if let Err(fault) = stillAuthenticated(&service, &identity).await {
                        deliver(&sender, faultFrame(fault)).await;
                        return;
                    }
                }
            }
        }
    });
    Ok(
        Sse::new(tokio_stream::wrappers::ReceiverStream::new(receiver))
            .keep_alive(sse::KeepAlive::new().interval(KEEP_ALIVE))
            .into_response(),
    )
}
