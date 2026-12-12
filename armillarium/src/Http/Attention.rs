//! The attention view: what needs the caller and what finished across the
//! Sessions its grants reach, the event stream that changes it, and the
//! caller's seen cursors.
use super::*;
use ArmillaryServerCore::Caller;

type Frame = std::result::Result<sse::Event, Infallible>;
const KeepAlive: Duration =
    Duration::from_millis(ArmillaryProtocol::LimitEventKeepAliveMilliseconds);
/// Time a subscriber has to take one frame before its stream ends.
const FrameTimeout: Duration = Duration::from_secs(5);

async fn Deliver(Sender: &mpsc::Sender<Frame>, Frame: sse::Event) -> bool {
    matches!(
        tokio::time::timeout(FrameTimeout, Sender.send(Ok(Frame))).await,
        Ok(Ok(()))
    )
}
fn FaultFrame(Fault: Fault) -> sse::Event {
    let Fault = WithholdInternal(Fault, &Id());
    sse::Event::default()
        .event("Protocol.Error")
        .data(json!({"Code":Fault.Code,"Params":Fault.Params}).to_string())
}
fn Frame(Event: &AttentionEvent) -> Result<sse::Event> {
    let Data = serde_json::to_string(Event)
        .map_err(|Error| Fault::New("Storage.EventEncoding", Error.to_string()))?;
    Ok(sse::Event::default()
        .event("armillary")
        .id(Event.Sequence.clone())
        .data(Data))
}
/// The sequence a stream resumes after: the reconnect header, else `after`
/// in the query, else the current attention sequence.
async fn ResumePoint(
    Service: &Service,
    Filter: &BTreeMap<String, String>,
    Headers: &HeaderMap,
) -> Result<u64> {
    let Named = match Headers.get(HeaderLastEventId) {
        Some(Value) => Some(
            Value
                .to_str()
                .map_err(|_| {
                    Fault::New("Events.InvalidCursor", "Cursor must be a decimal sequence")
                })?
                .to_owned(),
        ),
        None => Filter.get("After").cloned(),
    };
    match Named {
        Some(Text) => DecimalCursor(&Text),
        None => Service.Host.Store.AttentionSequence().await,
    }
}

pub(crate) async fn ListAttention(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    Query(Filter): Query<BTreeMap<String, String>>,
) -> Api<AttentionList> {
    Ok(Json(
        Service
            .Sessions
            .Attention(&Caller, Filter.get("After").map(String::as_str))
            .await?,
    ))
}
pub(crate) async fn MarkSessionSeen(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    Body: Body,
) -> Api<SessionSeen> {
    Ok(Json(
        Service
            .Sessions
            .MarkSessionSeen(&Caller, &Session, &Parse(Body, "MarkSeenRequest")?)
            .await?,
    ))
}
/// The attention events after the resume point that the caller's grants
/// reach, then each new one as it is appended. A cursor older than the
/// retained events is refused before the stream opens.
pub(crate) async fn AttentionEvents(
    Extension(Caller): Extension<Caller>,
    Extension(Identity): Extension<AuthIdentity>,
    State(Service): State<Arc<Service>>,
    Query(Filter): Query<BTreeMap<String, String>>,
    Headers: HeaderMap,
) -> std::result::Result<Response, ApiError> {
    let mut After = ResumePoint(&Service, &Filter, &Headers).await?;
    let mut Changed = Service.Sessions.SubscribeAttention().await?;
    let mut Revocations = Service.RevocationWatch();
    StillAuthenticated(&Service, &Identity).await?;
    Service.Sessions.AttentionEvents(&Caller, After).await?;
    let (Sender, Receiver) = mpsc::channel::<Frame>(64);
    tokio::spawn(async move {
        loop {
            let Batch = match Service.Sessions.AttentionEvents(&Caller, After).await {
                Ok(Batch) => Batch,
                Err(Fault) => {
                    Deliver(&Sender, FaultFrame(Fault)).await;
                    return;
                }
            };
            for Event in &Batch.Events {
                let Ok(Frame) = Frame(Event) else { return };
                if !Deliver(&Sender, Frame).await {
                    return;
                }
            }
            // A read that moved the cursor may have left more events behind it.
            if Batch.Through > After {
                After = Batch.Through;
                continue;
            }
            tokio::select! {
                _ = Sender.closed() => return,
                _ = Service.Shutdown.cancelled() => return,
                _ = Changed.Changed() => {}
                _ = Revocations.changed() => {
                    if let Err(Fault) = StillAuthenticated(&Service, &Identity).await {
                        Deliver(&Sender, FaultFrame(Fault)).await;
                        return;
                    }
                }
            }
        }
    });
    Ok(
        Sse::new(tokio_stream::wrappers::ReceiverStream::new(Receiver))
            .keep_alive(sse::KeepAlive::new().interval(KeepAlive))
            .into_response(),
    )
}
