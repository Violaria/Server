//! The voice connection of a Session: a WebSocket that carries microphone
//! audio in and the Host's frames and reply audio out.
use super::*;
use ArmillaryServerCore::{VoiceInbound, VoiceOutbound};
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::{Message, handshake::derive_accept_key, protocol::Role};

/// The protocols the client offered, in its order.
fn Offered(Headers: &HeaderMap) -> Vec<String> {
    Headers
        .get_all(header::SEC_WEBSOCKET_PROTOCOL)
        .iter()
        .filter_map(|Value| Value.to_str().ok())
        .flat_map(|Value| Value.split(','))
        .map(|Part| Part.trim().to_owned())
        .collect()
}

/// A browser cannot set headers on a WebSocket; it names the Protocol version
/// among the subprotocols it offers instead.
pub(crate) fn OfferedVersion(Headers: &HeaderMap) -> Option<String> {
    Offered(Headers).into_iter().find_map(|Protocol| {
        Protocol
            .strip_prefix(ArmillaryProtocol::VoiceTransportVersionOffer)
            .map(str::to_owned)
    })
}

fn Upgrade(Headers: &HeaderMap) -> Result<String> {
    let Named = |Name: header::HeaderName, Wanted: &str| {
        Headers.get_all(Name).iter().any(|Value| {
            Value.to_str().is_ok_and(|Text| {
                Text.split(',')
                    .any(|Part| Part.trim().eq_ignore_ascii_case(Wanted))
            })
        })
    };
    let Invalid = || Fault::New("Request.Invalid", "Expected a WebSocket upgrade");
    if !Named(header::UPGRADE, "websocket")
        || !Named(header::CONNECTION, "upgrade")
        || !Named(header::SEC_WEBSOCKET_VERSION, "13")
    {
        return Err(Invalid());
    }
    if !Offered(Headers)
        .iter()
        .any(|Protocol| Protocol == ArmillaryProtocol::VoiceTransportWebSocketProtocol)
    {
        return Err(Fault::New(
            "Request.Invalid",
            format!(
                "Expected the {} subprotocol",
                ArmillaryProtocol::VoiceTransportWebSocketProtocol
            ),
        ));
    }
    let Key = Headers.get(header::SEC_WEBSOCKET_KEY).ok_or_else(Invalid)?;
    Ok(derive_accept_key(Key.as_bytes()))
}

type Socket = WebSocketStream<hyper_util::rt::TokioIo<hyper::upgrade::Upgraded>>;

fn ClientFrame(Text: &str) -> Result<VoiceClientFrame> {
    let Invalid = |_| Fault::New("Voice.Frame", "Invalid voice frame");
    let Value: Value = serde_json::from_str(Text).map_err(Invalid)?;
    ValidateDocument("VoiceClientFrame", &Value)
        .map_err(|Error| Fault::New("Voice.Frame", Error))?;
    serde_json::from_value(Value).map_err(Invalid)
}

/// The Start frame that opens the connection.
async fn Start(Socket: &mut Socket) -> Result<VoiceSettings> {
    let Waited = tokio::time::timeout(std::time::Duration::from_secs(30), Socket.next()).await;
    match Waited {
        Ok(Some(Ok(Message::Text(Text)))) => match ClientFrame(Text.as_str())? {
            VoiceClientFrame {
                Start: Some(Settings),
                ..
            } => Ok(Settings),
            _ => Err(Fault::New("Voice.Frame", "The first frame must be Start")),
        },
        _ => Err(Fault::New("Voice.Frame", "The first frame must be Start")),
    }
}

async fn Close(Socket: &mut Socket, Error: Option<(&Fault, &str)>) {
    if let Some((Fault, Request)) = Error {
        let Failed = json!({"Type":"Failed","Error":Fault.ErrorInfo(Request)});
        if Socket
            .send(Message::text(Failed.to_string()))
            .await
            .is_err()
        {
            return;
        }
    }
    if Socket.close(None).await.is_err() {
        eprintln!("Voice connection closed before its close frame");
    }
}

/// Moves frames between the socket and the Host's voice service.
async fn Serve(
    Service: Arc<Service>,
    Caller: ArmillaryServerCore::Caller,
    Identity: AuthIdentity,
    Session: String,
    mut Socket: Socket,
) {
    let Request = uuid::Uuid::new_v4().simple().to_string();
    let Settings = match Start(&mut Socket).await {
        Ok(Settings) => Settings,
        Err(Fault) => return Close(&mut Socket, Some((&Fault, &Request))).await,
    };
    let (Inbound, Heard) = mpsc::channel::<VoiceInbound>(256);
    let (Outbound, mut Replies) = mpsc::channel::<VoiceOutbound>(256);
    let Host = Service.Host.clone();
    let Voice = Host.Voice(&Caller, &Session, Settings, Heard, Outbound);
    tokio::pin!(Voice);
    let mut Watch = Service.RevocationWatch();
    let mut Inbound = Some(Inbound);
    let Failure = loop {
        tokio::select! {
            biased;
            () = Service.Shutdown.cancelled() => break None,
            Changed = Watch.changed() => {
                if Changed.is_err() {
                    break None;
                }
                if let Err(Fault) = StillAuthenticated(&Service, &Identity).await {
                    break Some(Fault);
                }
            }
            Ended = &mut Voice => break Ended.err(),
            Some(Reply) = Replies.recv() => {
                let Message = match Reply {
                    VoiceOutbound::Frame(Frame) => match serde_json::to_string(&Frame) {
                        Ok(Text) => Message::text(Text),
                        Err(_) => continue,
                    },
                    VoiceOutbound::Audio { Turn, Rate, Pcm } => {
                        let mut Bytes = Vec::with_capacity(Pcm.len() + 8);
                        Bytes.extend_from_slice(&(Turn as u32).to_le_bytes());
                        Bytes.extend_from_slice(&Rate.to_le_bytes());
                        Bytes.extend_from_slice(&Pcm);
                        Message::binary(Bytes)
                    }
                };
                if Socket.send(Message).await.is_err() {
                    break None;
                }
            }
            Received = Socket.next(), if Inbound.is_some() => {
                let Heard = match Received {
                    Some(Ok(Message::Binary(Audio))) if Audio.len() <= LimitVoiceFrameBytes as usize => {
                        VoiceInbound::Audio(Audio.to_vec())
                    }
                    Some(Ok(Message::Binary(_))) => {
                        break Some(Fault::New("Voice.Frame", "Audio frame exceeds its limit"));
                    }
                    Some(Ok(Message::Text(Text))) => match ClientFrame(Text.as_str()) {
                        Ok(Frame) => VoiceInbound::Frame(Box::new(Frame)),
                        Err(Fault) => break Some(Fault),
                    },
                    Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => continue,
                    // A closed socket ends the input; the service then finishes its turn.
                    _ => {
                        Inbound = None;
                        continue;
                    }
                };
                // The socket loop never waits on the Host: audio the Host is too
                // far behind to take is dropped, and a frame it cannot take ends
                // the connection.
                if let Some(Open) = &Inbound {
                    let Audio = matches!(Heard, VoiceInbound::Audio(_));
                    match Open.try_send(Heard) {
                        Ok(()) => {}
                        Err(mpsc::error::TrySendError::Full(_)) if Audio => {}
                        Err(mpsc::error::TrySendError::Full(_)) => {
                            break Some(Fault::New("Voice.Overloaded", "The voice connection is behind"));
                        }
                        Err(mpsc::error::TrySendError::Closed(_)) => Inbound = None,
                    }
                }
            }
        }
    };
    // Frames the service queued before it ended still reach the client.
    while let Ok(VoiceOutbound::Frame(Frame)) = Replies.try_recv() {
        if let Ok(Text) = serde_json::to_string(&Frame)
            && Socket.send(Message::text(Text)).await.is_err()
        {
            return;
        }
    }
    Close(
        &mut Socket,
        Failure.as_ref().map(|Fault| (Fault, Request.as_str())),
    )
    .await;
}

pub(crate) async fn OpenVoice(
    Extension(Identity): Extension<AuthIdentity>,
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Session): RoutePath<String>,
    mut Request: axum::extract::Request,
) -> std::result::Result<Response, ApiError> {
    let Accept = Upgrade(Request.headers())?;
    Service.Host.VoiceSession(&Caller, &Session).await?;
    let Upgrading = hyper::upgrade::on(&mut Request);
    tokio::spawn(async move {
        let Upgraded = match Upgrading.await {
            Ok(Upgraded) => Upgraded,
            Err(_) => return,
        };
        let Socket = WebSocketStream::from_raw_socket(
            hyper_util::rt::TokioIo::new(Upgraded),
            Role::Server,
            None,
        )
        .await;
        Serve(Service, Caller, Identity, Session, Socket).await;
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
        header::HeaderValue::from_static("websocket"),
    );
    Headers.insert(
        header::SEC_WEBSOCKET_PROTOCOL,
        header::HeaderValue::from_static(ArmillaryProtocol::VoiceTransportWebSocketProtocol),
    );
    Headers.insert(
        header::SEC_WEBSOCKET_ACCEPT,
        header::HeaderValue::from_str(&Accept)
            .map_err(|_| Fault::New("Server.Internal", "Invalid accept key"))?,
    );
    Ok(Response)
}
