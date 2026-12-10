//! The Model API: client-callable models and calls to them. A call's event
//! stream replays its durable status events after the cursor, forwards live
//! output deltas while it runs, and ends after its terminal event.
use super::*;
use armillaryHost::Caller;

type Frame = std::result::Result<sse::Event, Infallible>;
const KEEP_ALIVE: Duration =
    Duration::from_millis(armillaryProtocol::LIMIT_EVENT_KEEP_ALIVE_MILLISECONDS);
/// Time a subscriber has to take one frame before its stream ends.
const FRAME_TIMEOUT: Duration = Duration::from_secs(5);

fn wantsStream(headers: &HeaderMap) -> bool {
    headers
        .get(header::ACCEPT)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|accept| accept.contains("text/event-stream"))
}
fn terminal(event: &ModelCallEvent) -> bool {
    matches!(
        event.kind.as_str(),
        "call.completed" | "call.failed" | "call.cancelled" | "call.unknown"
    )
}
fn frame(call: &str, event: &ModelCallEvent) -> Result<sse::Event> {
    let data = serde_json::to_string(event)
        .map_err(|error| Fault::new("storage.eventEncoding", error.to_string()))?;
    let frame = sse::Event::default().event("armillary").data(data);
    // Live deltas do not advance where a reconnecting reader resumes.
    Ok(match event.kind.as_str() {
        "output.delta" => frame,
        _ => frame.id(format!("{call}:{}", event.sequence)),
    })
}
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
/// The sequence a stream resumes after: `after` in the query or the
/// reconnect header, as `callId:sequence` or a bare sequence.
fn resumePoint(query: &BTreeMap<String, String>, headers: &HeaderMap, call: &str) -> Result<u64> {
    let invalid = || {
        Fault::new(
            "events.invalidCursor",
            "Cursor must name this call's event sequence",
        )
    };
    let named = match headers.get(HEADER_LAST_EVENT_ID) {
        Some(value) => Some(value.to_str().map_err(|_| invalid())?.to_owned()),
        None => query.get("after").cloned(),
    };
    let Some(named) = named else {
        return Ok(START_CURSOR);
    };
    let sequence = match named.rsplit_once(':') {
        Some((owner, sequence)) if owner == call => sequence.to_owned(),
        Some(_) => return Err(invalid()),
        None => named,
    };
    decimalCursor(&sequence)
}
/// The event stream of one call of the caller.
async fn callStream(
    service: Arc<Service>,
    caller: Caller,
    identity: AuthIdentity,
    call: String,
    mut after: u64,
) -> Result<impl IntoResponse> {
    let mut changed = service.subscribeModelCall(&call).await?;
    let mut deltas = service.modelCallDeltas(&caller, &call).await?;
    service.modelCallEvents(&caller, &call, after).await?;
    let mut revocations = service.revocationWatch();
    let (sender, receiver) = mpsc::channel::<Frame>(64);
    tokio::spawn(async move {
        loop {
            let events = match service.modelCallEvents(&caller, &call, after).await {
                Ok(events) => events,
                Err(fault) => {
                    deliver(&sender, faultFrame(fault)).await;
                    return;
                }
            };
            for event in events {
                let ended = terminal(&event);
                let Ok(sequence) = event.sequence.parse::<u64>() else {
                    let fault = Fault::new(
                        "storage.eventEncoding",
                        "Call event sequence is not a decimal string",
                    );
                    deliver(&sender, faultFrame(fault)).await;
                    return;
                };
                let Ok(frame) = frame(&call, &event) else {
                    return;
                };
                if !deliver(&sender, frame).await {
                    return;
                }
                after = sequence;
                if ended {
                    return;
                }
            }
            let delta = async {
                match deltas.as_mut() {
                    Some(receiver) => receiver.recv().await.ok(),
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                _ = sender.closed() => return,
                _ = service.shutdown.cancelled() => return,
                _ = changed.changed() => {}
                received = delta => match received {
                    Some(event) => {
                        let Ok(frame) = frame(&call, &event) else { return };
                        if !deliver(&sender, frame).await {
                            return;
                        }
                    }
                    // The call stopped running in this Host; durable events follow.
                    None => deltas = None,
                },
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
            .keep_alive(sse::KeepAlive::new().interval(KEEP_ALIVE)),
    )
}

pub(crate) async fn listModels(
    Extension(caller): Extension<Caller>,
    State(service): State<Arc<Service>>,
    Query(query): Query<BTreeMap<String, String>>,
) -> Api<ModelList> {
    Ok(Json(
        service
            .models(&caller, query.get("after").map(String::as_str))
            .await?,
    ))
}
pub(crate) async fn getModel(
    Extension(caller): Extension<Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(model): RoutePath<String>,
) -> Api<ModelContract> {
    Ok(Json(service.model(&caller, &model).await?))
}
pub(crate) async fn createModelCall(
    Extension(caller): Extension<Caller>,
    Extension(identity): Extension<AuthIdentity>,
    State(service): State<Arc<Service>>,
    RoutePath(model): RoutePath<String>,
    headers: HeaderMap,
    body: Body,
) -> std::result::Result<Response, ApiError> {
    let key = idempotencyKey(&headers)?;
    let call = service
        .createModelCall(&caller, &model, key, parse(body, "ModelCallRequest")?)
        .await?;
    if wantsStream(&headers) {
        return Ok(callStream(service, caller, identity, call.id, START_CURSOR)
            .await?
            .into_response());
    }
    Ok(Json(call).into_response())
}
pub(crate) async fn previewModelCall(
    Extension(caller): Extension<Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(model): RoutePath<String>,
    body: Body,
) -> Api<ModelCallPreview> {
    Ok(Json(
        service
            .previewModelCall(&caller, &model, parse(body, "ModelCallRequest")?)
            .await?,
    ))
}
pub(crate) async fn listModelCalls(
    Extension(caller): Extension<Caller>,
    State(service): State<Arc<Service>>,
    Query(query): Query<BTreeMap<String, String>>,
) -> Api<ModelCallPage> {
    Ok(Json(
        service
            .modelCalls(
                &caller,
                query.get("after").map(String::as_str),
                LIMIT_LIST_PAGE,
            )
            .await?,
    ))
}
pub(crate) async fn getModelCall(
    Extension(caller): Extension<Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(call): RoutePath<String>,
) -> Api<ModelCall> {
    Ok(Json(service.modelCall(&caller, &call).await?))
}
pub(crate) async fn modelCallEvents(
    Extension(caller): Extension<Caller>,
    Extension(identity): Extension<AuthIdentity>,
    State(service): State<Arc<Service>>,
    RoutePath(call): RoutePath<String>,
    Query(query): Query<BTreeMap<String, String>>,
    headers: HeaderMap,
) -> std::result::Result<Response, ApiError> {
    let after = resumePoint(&query, &headers, &call)?;
    Ok(callStream(service, caller, identity, call, after)
        .await?
        .into_response())
}
pub(crate) async fn cancelModelCall(
    Extension(caller): Extension<Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(call): RoutePath<String>,
) -> Api<ModelCall> {
    Ok(Json(service.cancelModelCall(&caller, &call).await?))
}
