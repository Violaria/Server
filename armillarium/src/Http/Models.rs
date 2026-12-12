//! The Model API: client-callable models and calls to them. A call's event
//! stream replays its durable status events after the cursor, forwards live
//! output deltas while it runs, and ends after its terminal event.
use super::*;
use ArmillaryServerCore::Caller;

type Frame = std::result::Result<sse::Event, Infallible>;
const KeepAlive: Duration =
    Duration::from_millis(ArmillaryProtocol::LimitEventKeepAliveMilliseconds);
/// Time a subscriber has to take one frame before its stream ends.
const FrameTimeout: Duration = Duration::from_secs(5);

fn WantsStream(Headers: &HeaderMap) -> bool {
    Headers
        .get(header::ACCEPT)
        .and_then(|Value| Value.to_str().ok())
        .is_some_and(|Accept| Accept.contains("text/event-stream"))
}
fn Terminal(Event: &ModelCallEvent) -> bool {
    matches!(
        Event.Kind.as_str(),
        "Call.Completed" | "Call.Failed" | "Call.Cancelled" | "Call.Unknown"
    )
}
fn Frame(Call: &str, Event: &ModelCallEvent) -> Result<sse::Event> {
    let Data = serde_json::to_string(Event)
        .map_err(|Error| Fault::New("Storage.EventEncoding", Error.to_string()))?;
    let Frame = sse::Event::default().event("armillary").data(Data);
    // Live deltas do not advance where a reconnecting reader resumes.
    Ok(match Event.Kind.as_str() {
        "Output.Delta" => Frame,
        _ => Frame.id(format!("{Call}:{}", Event.Sequence)),
    })
}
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
/// The sequence a stream resumes after: `after` in the query or the
/// reconnect header, as `callId:sequence` or a bare sequence.
fn ResumePoint(Filter: &BTreeMap<String, String>, Headers: &HeaderMap, Call: &str) -> Result<u64> {
    let Invalid = || {
        Fault::New(
            "Events.InvalidCursor",
            "Cursor must name this call's event sequence",
        )
    };
    let Named = match Headers.get(HeaderLastEventId) {
        Some(Value) => Some(Value.to_str().map_err(|_| Invalid())?.to_owned()),
        None => Filter.get("After").cloned(),
    };
    let Some(Named) = Named else {
        return Ok(StartCursor);
    };
    let Sequence = match Named.rsplit_once(':') {
        Some((Owner, Sequence)) if Owner == Call => Sequence.to_owned(),
        Some(_) => return Err(Invalid()),
        None => Named,
    };
    DecimalCursor(&Sequence)
}
/// The event stream of one call of the caller.
async fn CallStream(
    Service: Arc<Service>,
    Caller: Caller,
    Identity: AuthIdentity,
    Call: String,
    mut After: u64,
) -> Result<impl IntoResponse> {
    let mut Changed = Service.Gateway.SubscribeModelCall(&Call).await?;
    let mut Deltas = Service.Gateway.ModelCallDeltas(&Caller, &Call).await?;
    Service
        .Gateway
        .ModelCallEvents(&Caller, &Call, After)
        .await?;
    let mut Revocations = Service.RevocationWatch();
    let (Sender, Receiver) = mpsc::channel::<Frame>(64);
    tokio::spawn(async move {
        loop {
            let Events = match Service.Gateway.ModelCallEvents(&Caller, &Call, After).await {
                Ok(Events) => Events,
                Err(Fault) => {
                    Deliver(&Sender, FaultFrame(Fault)).await;
                    return;
                }
            };
            for Event in Events {
                let Ended = Terminal(&Event);
                let Ok(Sequence) = Event.Sequence.parse::<u64>() else {
                    let Fault = Fault::New(
                        "Storage.EventEncoding",
                        "Call event sequence is not a decimal string",
                    );
                    Deliver(&Sender, FaultFrame(Fault)).await;
                    return;
                };
                let Ok(Frame) = Frame(&Call, &Event) else {
                    return;
                };
                if !Deliver(&Sender, Frame).await {
                    return;
                }
                After = Sequence;
                if Ended {
                    return;
                }
            }
            let Delta = async {
                match Deltas.as_mut() {
                    Some(Receiver) => Receiver.recv().await.ok(),
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                _ = Sender.closed() => return,
                _ = Service.Shutdown.cancelled() => return,
                _ = Changed.Changed() => {}
                Received = Delta => match Received {
                    Some(Event) => {
                        let Ok(Frame) = Frame(&Call, &Event) else { return };
                        if !Deliver(&Sender, Frame).await {
                            return;
                        }
                    }
                    // The call stopped running in this Host; durable events follow.
                    None => Deltas = None,
                },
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
            .keep_alive(sse::KeepAlive::new().interval(KeepAlive)),
    )
}

pub(crate) async fn ListModels(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    Query(Filter): Query<BTreeMap<String, String>>,
) -> Api<ModelList> {
    Ok(Json(
        Service
            .Gateway
            .Models(&Caller, Filter.get("After").map(String::as_str))
            .await?,
    ))
}
pub(crate) async fn GetModel(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Model): RoutePath<String>,
) -> Api<ModelContract> {
    Ok(Json(Service.Gateway.Model(&Caller, &Model).await?))
}
pub(crate) async fn CreateModelCall(
    Extension(Caller): Extension<Caller>,
    Extension(Identity): Extension<AuthIdentity>,
    State(Service): State<Arc<Service>>,
    RoutePath(Model): RoutePath<String>,
    Headers: HeaderMap,
    Body: Body,
) -> std::result::Result<Response, ApiError> {
    let Key = IdempotencyKey(&Headers)?;
    let Call = Service
        .Gateway
        .CreateModelCall(&Caller, &Model, Key, Parse(Body, "ModelCallRequest")?)
        .await?;
    if WantsStream(&Headers) {
        return Ok(CallStream(Service, Caller, Identity, Call.Id, StartCursor)
            .await?
            .into_response());
    }
    Ok(Json(Call).into_response())
}
pub(crate) async fn PreviewModelCall(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Model): RoutePath<String>,
    Body: Body,
) -> Api<ModelCallPreview> {
    Ok(Json(
        Service
            .Gateway
            .PreviewModelCall(&Caller, &Model, Parse(Body, "ModelCallRequest")?)
            .await?,
    ))
}
pub(crate) async fn ListModelCalls(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    Query(Filter): Query<BTreeMap<String, String>>,
) -> Api<ModelCallPage> {
    Ok(Json(
        Service
            .Gateway
            .ModelCalls(
                &Caller,
                Filter.get("After").map(String::as_str),
                LimitListPage,
            )
            .await?,
    ))
}
pub(crate) async fn GetModelCall(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Call): RoutePath<String>,
) -> Api<ModelCall> {
    Ok(Json(Service.Gateway.ModelCall(&Caller, &Call).await?))
}
pub(crate) async fn ModelCallEvents(
    Extension(Caller): Extension<Caller>,
    Extension(Identity): Extension<AuthIdentity>,
    State(Service): State<Arc<Service>>,
    RoutePath(Call): RoutePath<String>,
    Query(Filter): Query<BTreeMap<String, String>>,
    Headers: HeaderMap,
) -> std::result::Result<Response, ApiError> {
    let After = ResumePoint(&Filter, &Headers, &Call)?;
    Ok(CallStream(Service, Caller, Identity, Call, After)
        .await?
        .into_response())
}
pub(crate) async fn CancelModelCall(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Call): RoutePath<String>,
) -> Api<ModelCall> {
    Ok(Json(Service.Gateway.CancelModelCall(&Caller, &Call).await?))
}
