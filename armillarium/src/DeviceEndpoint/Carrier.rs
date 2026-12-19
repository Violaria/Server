//! The outer HTTP/1.1 connection has no router or forwarding destination.
//! Only the inner, dedicated TLS acceptor can receive its binary payload.
use super::*;
use ArmillaryProtocol::{
    DeviceTransportWebSocketProtocol as Protocol, LimitDeviceCarrierFrameBytes,
    LimitDeviceCarrierIdleSeconds, LimitDeviceCarrierQueueBytes,
};
use futures_util::{SinkExt, StreamExt};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    time::{Instant, timeout, timeout_at},
};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async_with_config,
    tungstenite::{Message, handshake::server, protocol::WebSocketConfig},
};

const Frame: usize = LimitDeviceCarrierFrameBytes as usize;
const Queue: usize = LimitDeviceCarrierQueueBytes as usize;
const Idle: Duration = Duration::from_secs(LimitDeviceCarrierIdleSeconds);

pub(super) async fn Before<T, E>(
    Deadline: Instant,
    Step: impl Future<Output = std::result::Result<T, E>>,
) -> Result<T> {
    timeout_at(Deadline, Step)
        .await
        .map_err(|_| Invalid())?
        .map_err(|_| Invalid())
}

pub(super) fn OuterConfig(Inner: &ServerConfig) -> Result<Arc<ServerConfig>> {
    let mut Config =
        ServerConfig::builder_with_provider(rustls::crypto::aws_lc_rs::default_provider().into())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|_| Invalid())?
            .with_no_client_auth()
            .with_cert_resolver(Inner.cert_resolver.clone());
    Config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Config.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});
    Config.send_tls13_tickets = 0;
    Ok(Arc::new(Config))
}

/// Answers the carrier's upgrade request with its subprotocol, and any other
/// request as an unknown path.
struct Handshake;

impl server::Callback for Handshake {
    fn on_request(
        self,
        Request: &server::Request,
        mut Response: server::Response,
    ) -> std::result::Result<server::Response, server::ErrorResponse> {
        if !Allowed(Request) {
            let mut Error = server::ErrorResponse::new(None);
            *Error.status_mut() = axum::http::StatusCode::NOT_FOUND;
            return Err(Error);
        }
        Response.headers_mut().insert(
            header::SEC_WEBSOCKET_PROTOCOL,
            header::HeaderValue::from_static(Protocol),
        );
        Ok(Response)
    }
}

fn Allowed(Request: &server::Request) -> bool {
    let Headers = Request.headers();
    let Path = DeviceRoutes
        .iter()
        .find(|Route| Route.Caller == DeviceCaller::Carrier);
    Path.is_some_and(|Route| {
        Request.uri().authority().is_none()
            && Request.uri().scheme().is_none()
            && Request.uri().query().is_none()
            && Request.uri().path() == Route.Http.Path
    }) && [
        header::HOST,
        header::CONNECTION,
        header::UPGRADE,
        header::SEC_WEBSOCKET_KEY,
        header::SEC_WEBSOCKET_VERSION,
        header::SEC_WEBSOCKET_PROTOCOL,
    ]
    .iter()
    .all(|Name| Headers.get_all(Name).iter().count() == 1)
        && Headers[header::SEC_WEBSOCKET_PROTOCOL] == Protocol
        && ![
            header::SEC_WEBSOCKET_EXTENSIONS,
            header::AUTHORIZATION,
            header::PROXY_AUTHORIZATION,
            header::COOKIE,
            header::ORIGIN,
            header::TRANSFER_ENCODING,
            header::CONTENT_LENGTH,
            header::EXPECT,
        ]
        .iter()
        .any(|Name| Headers.contains_key(Name))
}

impl Endpoint {
    pub(super) async fn Upgrade<I>(
        &self,
        Outer: tokio_rustls::server::TlsStream<I>,
        Deadline: Instant,
        Timeout: Duration,
    ) -> Result<()>
    where
        I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        if Outer.get_ref().1.alpn_protocol() != Some(b"http/1.1") {
            return Err(Invalid());
        }
        let Config = WebSocketConfig::default()
            .read_buffer_size(Frame)
            .write_buffer_size(0)
            .max_write_buffer_size(Queue)
            .max_frame_size(Some(Frame))
            .max_message_size(Some(Frame));
        let Socket = Before(
            Deadline,
            accept_hdr_async_with_config(Outer, Handshake, Some(Config)),
        )
        .await?;
        let (Transport, Pipe) = tokio::io::duplex(Queue);
        let Inner = async {
            let Stream = Before(Deadline, self.Transport.Tls.accept(Transport)).await?;
            self.Transport
                .Run(
                    Stream,
                    self.Routes.clone(),
                    ArmillaryProtocol::DeviceCarrier::WebSocket,
                    Deadline,
                    Timeout,
                )
                .await
        };
        tokio::select! {
            Result=Inner=>Result,
            _=Pump(Socket,Pipe,Idle)=>Err(Invalid()),
        }
    }
}

// Keep each direction independently writable. No detached task survives
// cancellation of the endpoint or the end of either half of the stream.
async fn Pump<I: AsyncRead + AsyncWrite + Unpin>(
    Socket: WebSocketStream<I>,
    Pipe: tokio::io::DuplexStream,
    Limit: Duration,
) {
    let (mut Sink, mut Source) = Socket.split();
    let (mut Read, mut Write) = tokio::io::split(Pipe);
    let Progress = tokio::sync::Notify::new();
    let Inbound = async {
        while let Some(Ok(Message)) = Source.next().await {
            match Message {
                Message::Binary(Data) if !Data.is_empty() => {
                    if !matches!(timeout(Limit, Write.write_all(&Data)).await, Ok(Ok(()))) {
                        break;
                    }
                    Progress.notify_one();
                }
                Message::Ping(_) | Message::Pong(_) => continue,
                _ => break,
            }
        }
    };
    let Outbound = async {
        let mut Buffer = vec![0; Frame];
        while let Ok(Length) = Read.read(&mut Buffer).await {
            if Length == 0 {
                break;
            }
            let Message = Message::binary(Buffer[..Length].to_vec());
            if !matches!(timeout(Limit, Sink.send(Message)).await, Ok(Ok(()))) {
                break;
            }
            Progress.notify_one();
        }
    };
    let Inactive = async { while timeout(Limit, Progress.notified()).await.is_ok() {} };
    tokio::select! { _=Inbound=>{}, _=Outbound=>{}, _=Inactive=>{} }
}
