use super::*;

/// Events read per query of an event stream.
const EventPage: u32 = 128;
/// Time a subscriber has to take one frame before its stream ends.
const FrameTimeout: Duration = Duration::from_secs(5);
const KeepAlive: Duration =
    Duration::from_millis(ArmillaryProtocol::LimitEventKeepAliveMilliseconds);
type Frame = std::result::Result<sse::Event, Infallible>;

pub(crate) fn Cursor(Value: &str, Session: &str) -> Result<u64> {
    let Number = if let Some((Owner, Number)) = Value.rsplit_once(':') {
        if Owner != Session {
            return Err(Fault::New(
                "Events.InvalidCursor",
                "Cursor belongs to a different Session",
            ));
        }
        Number
    } else {
        Value
    };
    if Number.len() > 1 && Number.starts_with('0') {
        return Err(Fault::New(
            "Events.InvalidCursor",
            "Cursor must be canonical decimal",
        ));
    }
    Number.parse::<u64>().map_err(|_| {
        Fault::New(
            "Events.InvalidCursor",
            "Cursor must be a nonnegative decimal string",
        )
    })
}
/// The position a stream resumes after: the query and the reconnect header
/// may both name it, and must then agree.
fn ResumePoint(
    Filter: &BTreeMap<String, String>,
    Headers: &HeaderMap,
    Session: &str,
) -> Result<u64> {
    let QueryCursor = Filter
        .get("After")
        .map(|Value| Cursor(Value, Session))
        .transpose()?;
    let HeaderCursor = Headers
        .get(HeaderLastEventId)
        .map(|Value| {
            Value.to_str().map_err(|_| {
                Fault::New(
                    "Events.InvalidCursor",
                    format!("Invalid {HeaderLastEventId}"),
                )
            })
        })
        .transpose()?
        .map(|Value| Cursor(Value, Session))
        .transpose()?;
    if QueryCursor.is_some() && HeaderCursor.is_some() && QueryCursor != HeaderCursor {
        return Err(Fault::New(
            "Events.InvalidCursor",
            "Conflicting event cursors",
        ));
    }
    // Both are optional in the Protocol; a stream that names neither starts at the beginning.
    Ok(HeaderCursor.or(QueryCursor).unwrap_or(StartCursor))
}
/// The frame of one stored event and the position the stream resumes after
/// once it is delivered. A sequence that is not a decimal number, or an event
/// that does not serialize, is a fault of the stored record.
fn EventFrame(Event: &Event) -> Result<(u64, sse::Event)> {
    let Sequence = Event.Sequence.parse::<u64>().map_err(|_| {
        Fault::New(
            "Storage.EventSequence",
            "Stored event sequence is not a decimal number",
        )
    })?;
    let Data = serde_json::to_string(Event)
        .map_err(|Error| Fault::New("Storage.EventEncoding", Error.to_string()))?;
    let Frame = sse::Event::default()
        .id(&Event.EventId)
        .event("armillary")
        .data(Data);
    Ok((Sequence, Frame))
}
fn FaultFrame(Fault: Fault) -> sse::Event {
    let Fault = WithholdInternal(Fault, &Id());
    sse::Event::default()
        .event("Protocol.Error")
        .data(json!({"Code":Fault.Code,"Params":Fault.Params}).to_string())
}
/// Whether the subscriber took `frame` within `FrameTimeout`.
async fn Deliver(Sender: &mpsc::Sender<Frame>, Frame: sse::Event) -> bool {
    matches!(
        tokio::time::timeout(FrameTimeout, Sender.send(Ok(Frame))).await,
        Ok(Ok(()))
    )
}
pub(crate) async fn SessionEvents(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    Extension(Identity): Extension<AuthIdentity>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    Query(Filter): Query<BTreeMap<String, String>>,
    Headers: HeaderMap,
) -> std::result::Result<impl IntoResponse, ApiError> {
    let mut After = ResumePoint(&Filter, &Headers, &Session)?;
    // Subscribed before the first read, so an event committed between a read
    // and the following wait still completes that wait.
    let mut Changed = Service.Sessions.EventsChanged(&Caller, &Session).await?;
    Service.Sessions.Events(&Caller, &Session, After, 1).await?;
    let (Sender, Receiver) = mpsc::channel::<Frame>(32);
    let mut Revocations = Service.RevocationWatch();
    // The stream keeps an anonymous Session attached until it ends.
    let Attachment = Service.Sessions.Attach(&Session);
    tokio::spawn(async move {
        let _Attachment = Attachment;
        loop {
            let Page = match Service
                .Sessions
                .Events(&Caller, &Session, After, EventPage)
                .await
            {
                Ok(Events) => Events,
                Err(Fault) => {
                    Deliver(&Sender, FaultFrame(Fault)).await;
                    break;
                }
            };
            let Full = Page.len() == EventPage as usize;
            for Event in Page {
                let Frame = match EventFrame(&Event) {
                    Ok((Sequence, Frame)) => {
                        After = Sequence;
                        Frame
                    }
                    Err(Fault) => {
                        Deliver(&Sender, FaultFrame(Fault)).await;
                        return;
                    }
                };
                if !Deliver(&Sender, Frame).await {
                    return;
                }
            }
            // A full page means more events may already be stored.
            if Full {
                continue;
            }
            tokio::select! {
                _ = Sender.closed() => break,
                _ = Service.Shutdown.cancelled() => break,
                _ = Changed.Changed() => {}
                _ = Revocations.changed() => {
                    if let Err(Fault) = StillAuthenticated(&Service, &Identity).await {
                        Deliver(&Sender, FaultFrame(Fault)).await;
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

#[cfg(test)]
mod Tests {
    use super::*;
    fn Stored(Sequence: &str) -> Event {
        serde_json::from_value(json!({
            "ProtocolVersion": CurrentProtocolVersion,
            "SessionId": "Session",
            "Sequence": Sequence,
            "EventId": format!("session:{Sequence}"),
            "Type": "Run.State",
            "Payload": {"State": "Running"},
        }))
        .unwrap()
    }
    #[test]
    fn StoredEventFrameAdvancesTheStreamToItsSequence() {
        let (Sequence, _) = EventFrame(&Stored("41")).unwrap();
        assert_eq!(Sequence, 41);
    }
    #[test]
    fn StoredEventWithoutADecimalSequenceIsAFault() {
        for Sequence in ["", "Next", "-1", "4.5"] {
            let Fault = EventFrame(&Stored(Sequence)).unwrap_err();
            assert_eq!(Fault.Code, "Storage.EventSequence");
            assert_eq!(ClassifyFault(&Fault.Code), FaultClass::Internal);
        }
    }
}
