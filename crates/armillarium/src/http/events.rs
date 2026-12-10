use super::*;

/// Events read per query of an event stream.
const EVENT_PAGE: u32 = 128;
/// Time a subscriber has to take one frame before its stream ends.
const FRAME_TIMEOUT: Duration = Duration::from_secs(5);
const KEEP_ALIVE: Duration =
    Duration::from_millis(armillaryProtocol::LIMIT_EVENT_KEEP_ALIVE_MILLISECONDS);
type Frame = std::result::Result<sse::Event, Infallible>;

pub(crate) fn cursor(value: &str, session: &str) -> Result<u64> {
    let number = if let Some((owner, number)) = value.rsplit_once(':') {
        if owner != session {
            return Err(Fault::new(
                "events.invalidCursor",
                "Cursor belongs to a different Session",
            ));
        }
        number
    } else {
        value
    };
    if number.len() > 1 && number.starts_with('0') {
        return Err(Fault::new(
            "events.invalidCursor",
            "Cursor must be canonical decimal",
        ));
    }
    number.parse::<u64>().map_err(|_| {
        Fault::new(
            "events.invalidCursor",
            "Cursor must be a nonnegative decimal string",
        )
    })
}
/// The position a stream resumes after: the query and the reconnect header
/// may both name it, and must then agree.
fn resumePoint(
    query: &BTreeMap<String, String>,
    headers: &HeaderMap,
    session: &str,
) -> Result<u64> {
    let queryCursor = query
        .get("after")
        .map(|value| cursor(value, session))
        .transpose()?;
    let headerCursor = headers
        .get(HEADER_LAST_EVENT_ID)
        .map(|value| {
            value.to_str().map_err(|_| {
                Fault::new(
                    "events.invalidCursor",
                    format!("Invalid {HEADER_LAST_EVENT_ID}"),
                )
            })
        })
        .transpose()?
        .map(|value| cursor(value, session))
        .transpose()?;
    if queryCursor.is_some() && headerCursor.is_some() && queryCursor != headerCursor {
        return Err(Fault::new(
            "events.invalidCursor",
            "Conflicting event cursors",
        ));
    }
    // Both are optional in the Protocol; a stream that names neither starts at the beginning.
    Ok(headerCursor.or(queryCursor).unwrap_or(START_CURSOR))
}
/// The frame of one stored event and the position the stream resumes after
/// once it is delivered. A sequence that is not a decimal number, or an event
/// that does not serialize, is a fault of the stored record.
fn eventFrame(event: &Event) -> Result<(u64, sse::Event)> {
    let sequence = event.sequence.parse::<u64>().map_err(|_| {
        Fault::new(
            "storage.eventSequence",
            "Stored event sequence is not a decimal number",
        )
    })?;
    let data = serde_json::to_string(event)
        .map_err(|error| Fault::new("storage.eventEncoding", error.to_string()))?;
    let frame = sse::Event::default()
        .id(&event.eventId)
        .event("armillary")
        .data(data);
    Ok((sequence, frame))
}
fn faultFrame(fault: Fault) -> sse::Event {
    let fault = withholdInternal(fault, &id());
    sse::Event::default()
        .event("protocol.error")
        .data(json!({"code":fault.code,"params":fault.params}).to_string())
}
/// Whether the subscriber took `frame` within `FRAME_TIMEOUT`.
async fn deliver(sender: &mpsc::Sender<Frame>, frame: sse::Event) -> bool {
    matches!(
        tokio::time::timeout(FRAME_TIMEOUT, sender.send(Ok(frame))).await,
        Ok(Ok(()))
    )
}
pub(crate) async fn sessionEvents(
    Extension(caller): Extension<armillaryHost::Caller>,
    Extension(identity): Extension<AuthIdentity>,
    State(service): State<Arc<Service>>,
    RoutePath(session): RoutePath<String>,
    Query(query): Query<BTreeMap<String, String>>,
    headers: HeaderMap,
) -> std::result::Result<impl IntoResponse, ApiError> {
    let mut after = resumePoint(&query, &headers, &session)?;
    // Subscribed before the first read, so an event committed between a read
    // and the following wait still completes that wait.
    let mut changed = service.host.eventsChanged(&caller, &session).await?;
    service.host.events(&caller, &session, after, 1).await?;
    let (sender, receiver) = mpsc::channel::<Frame>(32);
    let mut revocations = service.revocationWatch();
    // The stream keeps an anonymous Session attached until it ends.
    let attachment = service.host.attach(&session);
    tokio::spawn(async move {
        let _attachment = attachment;
        loop {
            let page = match service
                .host
                .events(&caller, &session, after, EVENT_PAGE)
                .await
            {
                Ok(events) => events,
                Err(fault) => {
                    deliver(&sender, faultFrame(fault)).await;
                    break;
                }
            };
            let full = page.len() == EVENT_PAGE as usize;
            for event in page {
                let frame = match eventFrame(&event) {
                    Ok((sequence, frame)) => {
                        after = sequence;
                        frame
                    }
                    Err(fault) => {
                        deliver(&sender, faultFrame(fault)).await;
                        return;
                    }
                };
                if !deliver(&sender, frame).await {
                    return;
                }
            }
            // A full page means more events may already be stored.
            if full {
                continue;
            }
            tokio::select! {
                _ = sender.closed() => break,
                _ = service.shutdown.cancelled() => break,
                _ = changed.changed() => {}
                _ = revocations.changed() => {
                    if let Err(fault) = stillAuthenticated(&service, &identity).await {
                        deliver(&sender, faultFrame(fault)).await;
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

#[cfg(test)]
mod tests {
    use super::*;
    fn stored(sequence: &str) -> Event {
        serde_json::from_value(json!({
            "protocolVersion": PROTOCOL_VERSION,
            "sessionId": "session",
            "sequence": sequence,
            "eventId": format!("session:{sequence}"),
            "type": "run.state",
            "payload": {"state": "running"},
        }))
        .unwrap()
    }
    #[test]
    fn storedEventFrameAdvancesTheStreamToItsSequence() {
        let (sequence, _) = eventFrame(&stored("41")).unwrap();
        assert_eq!(sequence, 41);
    }
    #[test]
    fn storedEventWithoutADecimalSequenceIsAFault() {
        for sequence in ["", "next", "-1", "4.5"] {
            let fault = eventFrame(&stored(sequence)).unwrap_err();
            assert_eq!(fault.code, "storage.eventSequence");
            assert_eq!(faultClass(&fault.code), FaultClass::Internal);
        }
    }
}
