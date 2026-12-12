//! TLS and the first HTTP exchange of one device connection.
mod Carrier;
mod Identity;
use ArmillaryProtocol::{
    CurrentProtocolVersion, DeviceCaller, DeviceEndpointTrust, DeviceHello, DeviceHost,
    DeviceRoutes, DeviceTransportAlpn, DeviceTransportBindingLabel, DeviceTransportKeyExchange,
    LimitDeviceBindingBytes, LimitDeviceHelloBytes, ProtocolHeader, ValidateDocument,
};
use ArmillaryServerPorts::{Fault, Result};
pub use Identity::Identity as SigningIdentity;
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Method, Request, Response, Version, header},
};
use hyper::{body::Incoming, service::service_fn};
use hyper_util::rt::TokioIo;
use sha2::{Digest, Sha256};
use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::oneshot,
};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        self, HandshakeKind, ProtocolVersion, ServerConfig,
        crypto::aws_lc_rs::{default_provider, kx_group},
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
        server::ParsedCertificate,
    },
};
use tower::ServiceExt;
use zeroize::Zeroizing;

#[derive(Clone)]
pub(crate) struct Evidence {
    Carrier: ArmillaryProtocol::DeviceCarrier,
    Group: String,
}
impl Evidence {
    pub(crate) fn Link(self, DeviceId: String) -> ArmillaryProtocol::DeviceLink {
        ArmillaryProtocol::DeviceLink {
            DeviceId,
            Carrier: self.Carrier,
            KeyExchange: self.Group,
            TlsVersion: "1.3".into(),
            ProofSent: true,
        }
    }
}

fn Invalid() -> Fault {
    Fault::New(
        "Device.InvalidEndpoint",
        "Device transport or identity unavailable",
    )
}
fn Refused() -> std::io::Error {
    std::io::Error::other("Device handshake refused")
}

type Binding = Zeroizing<[u8; LimitDeviceBindingBytes as usize]>;

pub struct Transport {
    Tls: TlsAcceptor,
    Host: DeviceHost,
    Identity: SigningIdentity,
    Pin: String,
    #[cfg(unix)]
    _Directory: std::fs::File,
}

impl Transport {
    /// Paths are resolved by the Host's credential configuration. Only the
    /// explicitly provisioned signing identity can be loaded at startup.
    pub fn Load(HostId: &str, Chain: &Path, Key: &Path, Identity: &Path) -> Result<Self> {
        let Host = DeviceHost {
            HostId: HostId.to_owned(),
            Capabilities: 0,
        };
        ValidateDocument("DeviceHost", &serde_json::json!(Host)).map_err(|_| Invalid())?;
        #[cfg(unix)]
        let Directory = {
            use std::os::unix::fs::MetadataExt;
            let Path = Identity.parent().ok_or_else(Invalid)?;
            let Dir = std::fs::File::open(Path).map_err(|_| Invalid())?;
            if Dir.metadata().map_err(|_| Invalid())?.mode() & 0o022 != 0 || Path.is_symlink() {
                return Err(Invalid());
            }
            Dir.try_lock_shared().map_err(|_| Invalid())?;
            Dir
        };
        let Identity = SigningIdentity::Load(Identity)?;
        let Certificates = CertificateDer::pem_file_iter(Chain)
            .map_err(|_| Invalid())?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| Invalid())?;
        let Leaf = ParsedCertificate::try_from(Certificates.first().ok_or_else(Invalid)?)
            .map_err(|_| Invalid())?;
        let Pin = hex::encode(Sha256::digest(Leaf.subject_public_key_info().as_ref()));
        let Bytes = Identity::PrivateBytes(Key, 65536)?;
        let Key = PrivateKeyDer::from_pem_slice(&Bytes).map_err(|_| Invalid())?;
        let mut Provider = default_provider();
        Provider.kx_groups = vec![kx_group::X25519MLKEM768];
        let mut Config = ServerConfig::builder_with_provider(Provider.into())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|_| Invalid())?
            .with_no_client_auth()
            .with_single_cert(Certificates, Key)
            .map_err(|_| Invalid())?;
        Config.alpn_protocols = vec![DeviceTransportAlpn.as_bytes().to_vec()];
        Config.send_tls13_tickets = 0;
        Config.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});
        Config.max_early_data_size = 0;
        Ok(Self {
            Tls: TlsAcceptor::from(Arc::new(Config)),
            Host,
            Identity,
            Pin,
            #[cfg(unix)]
            _Directory: Directory,
        })
    }

    /// Export public material through a trusted management channel only.
    pub fn Trust(&self, Pin: bool) -> DeviceEndpointTrust {
        self.Identity
            .Trust(self.Host.HostId.clone(), Pin.then(|| self.Pin.clone()))
    }

    async fn Run<I>(
        self: &Arc<Self>,
        Stream: tokio_rustls::server::TlsStream<I>,
        Routes: Router,
        Carrier: ArmillaryProtocol::DeviceCarrier,
        Deadline: tokio::time::Instant,
        Timeout: Duration,
    ) -> Result<()>
    where
        I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (_, Tls) = Stream.get_ref();
        if Tls.protocol_version() != Some(ProtocolVersion::TLSv1_3)
            || Tls.alpn_protocol() != Some(DeviceTransportAlpn.as_bytes())
            || Tls
                .negotiated_key_exchange_group()
                .and_then(|Group| Group.name().as_str())
                != Some(DeviceTransportKeyExchange)
            || !matches!(
                Tls.handshake_kind(),
                Some(HandshakeKind::Full | HandshakeKind::FullWithHelloRetryRequest)
            )
        {
            return Err(Invalid());
        }
        // Only this transport can populate the extension. The first request
        // is consumed here and only subsequent requests reach the router.
        let Observed = Evidence {
            Carrier,
            Group: Tls
                .negotiated_key_exchange_group()
                .and_then(|G| G.name().as_str())
                .ok_or_else(Invalid)?
                .to_owned(),
        };
        let Binding: Binding = Zeroizing::new(
            Tls.export_keying_material(
                [0; LimitDeviceBindingBytes as usize],
                DeviceTransportBindingLabel.as_bytes(),
                Some(&[]),
            )
            .map_err(|_| Invalid())?,
        );
        let (Ready, mut Wait) = oneshot::channel();
        let (Upgrades, mut Tasks) = tokio::sync::mpsc::channel::<crate::Http::BridgeTask>(1);
        let First = Mutex::new(Some((Binding, Ready)));
        let Endpoint = self.clone();
        let Handler = service_fn(move |mut Request: Request<Incoming>| {
            Request.extensions_mut().insert(Observed.clone());
            Request.extensions_mut().insert(Upgrades.clone());
            let Endpoint = Endpoint.clone();
            let Routes = Routes.clone();
            // HTTP/1 handles one request at a time. A failed first request
            // returns a service error, terminating this connection.
            let First = First
                .lock()
                .map(|mut Slot| Slot.take())
                .map_err(|_| Refused());
            async move {
                let Hello = DeviceRoutes
                    .iter()
                    .find(|Route| Route.Caller == DeviceCaller::Hello)
                    .ok_or_else(Refused)?;
                let Headers = Request.headers();
                if Request.version() != Version::HTTP_11
                    || Request.uri().authority().is_some()
                    || Headers.get_all(ProtocolHeader).iter().count() != 1
                    || Headers[ProtocolHeader] != CurrentProtocolVersion
                    || Headers.contains_key(header::COOKIE)
                    || Headers.contains_key(header::ORIGIN)
                {
                    return Err(Refused());
                }
                if let Some((Binding, Ready)) = First? {
                    if Request.method() != Method::POST
                        || Request.uri() != Hello.Http.Path
                        || Headers.contains_key(header::AUTHORIZATION)
                        || Headers.contains_key(header::PROXY_AUTHORIZATION)
                        || Headers.contains_key(header::UPGRADE)
                        || Headers
                            .get(header::CONTENT_TYPE)
                            .is_none_or(|V| V != "application/json")
                    {
                        return Err(Refused());
                    }
                    let Bytes = to_bytes(
                        Body::new(Request.into_body()),
                        LimitDeviceHelloBytes as usize,
                    )
                    .await
                    .map_err(|_| Refused())?;
                    let Challenge = DeviceHello::Decode(&Bytes).map_err(|_| Refused())?;
                    let Proof = Endpoint
                        .Identity
                        .Prove(&Challenge, Endpoint.Host.clone(), &Binding)
                        .map_err(|_| Refused())?;
                    let Bytes = serde_json::to_vec(&Proof).map_err(|_| Refused())?;
                    Ready.send(()).map_err(|_| Refused())?;
                    return Response::builder()
                        .header(header::CONTENT_TYPE, "application/json")
                        .header(header::CACHE_CONTROL, "no-store")
                        .header(ProtocolHeader, CurrentProtocolVersion)
                        .body(Body::from(Bytes))
                        .map_err(|_| Refused());
                }
                if Request.uri().path() == Hello.Http.Path {
                    return Err(Refused());
                }
                // Axum otherwise treats HEAD as an implicit GET. No operation
                // accepts an alternate path spelling or an encoded separator.
                let Path = Request.uri().path();
                if Request.method() == Method::HEAD
                    || Path.contains('%')
                    || Path.contains("//")
                    || Path.split('/').any(|Part| matches!(Part, "." | ".."))
                {
                    return Ok(crate::Http::NotFound().await);
                }
                let mut Response = Routes
                    .oneshot(Request.map(Body::new))
                    .await
                    .unwrap_or_else(|Never| match Never {});
                Response.headers_mut().insert(
                    header::CACHE_CONTROL,
                    header::HeaderValue::from_static("no-store"),
                );
                Response.headers_mut().insert(
                    header::HeaderName::from_bytes(ProtocolHeader.as_bytes())
                        .map_err(|_| Refused())?,
                    header::HeaderValue::from_static(CurrentProtocolVersion),
                );
                Ok(Response)
            }
        });
        let Connection = hyper::server::conn::http1::Builder::new()
            .timer(hyper_util::rt::TokioTimer::new())
            .header_read_timeout(Timeout)
            .serve_connection(TokioIo::new(Stream), Handler)
            .with_upgrades();
        tokio::pin!(Connection);
        tokio::select! {
            Outcome = &mut Connection => {
                Outcome.map_err(|_| Invalid())?;
                Wait.await.map_err(|_| Invalid())
            }
            Outcome = tokio::time::timeout_at(Deadline, &mut Wait) => {
                Outcome.map_err(|_| Invalid())?.map_err(|_| Invalid())?;
                Connection.await.map_err(|_| Invalid())
            }
        }?;
        // Hyper relinquishes the socket on 101. Keep both the listener
        // slot and the outer WebSocket pump until the bridge ends.
        if let Ok(Bridge) = Tasks.try_recv() {
            Bridge.await;
        }
        Ok(())
    }
}

/// One router and rate budget for every connection to this listener.
pub struct Endpoint {
    Transport: Arc<Transport>,
    Outer: Option<Arc<ServerConfig>>,
    Routes: Router,
}
impl Endpoint {
    #[cfg(target_os = "linux")]
    pub(crate) fn ForGuest(mut self, Boot: ArmillaryServerPorts::Sandboxes::Boot) -> Self {
        self.Outer = None;
        self.Routes = self.Routes.layer(axum::Extension(Boot));
        self
    }

    pub fn New(
        Service: &Arc<crate::Service>,
        Config: &ArmillaryProtocol::DeviceEndpointConfig,
    ) -> Result<Self> {
        let (Key, Identity) = Files(&Service.Config, Config)?;
        let Transport = Transport::Load(
            &Service.Host.HostId,
            Path::new(&Config.CertificateChain),
            &Key,
            &Identity,
        )?;
        Ok(Self {
            Outer: Config
                .AllowWebSocket
                .unwrap_or(false)
                .then(|| Carrier::OuterConfig(Transport.Tls.config()))
                .transpose()?,
            Transport: Arc::new(Transport),
            Routes: crate::Http::DeviceRouter(Service, Config.PairingAttemptsPerMinute)?,
        })
    }
    pub fn Trust(&self, Pin: bool) -> DeviceEndpointTrust {
        self.Transport.Trust(Pin)
    }
    pub async fn Serve<I>(&self, Stream: I, Timeout: Duration) -> Result<()>
    where
        I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let Deadline = tokio::time::Instant::now() + Timeout;
        let Start = Carrier::Before(
            Deadline,
            tokio_rustls::LazyConfigAcceptor::new(rustls::server::Acceptor::default(), Stream),
        )
        .await?;
        let Upgrade = Start.client_hello().alpn().is_some_and(|mut Offered| {
            Offered.next() == Some(b"http/1.1".as_slice()) && Offered.next().is_none()
        });
        if Upgrade {
            let Config = self.Outer.clone().ok_or_else(Invalid)?;
            let Outer = Carrier::Before(Deadline, Start.into_stream(Config)).await?;
            return self.Upgrade(Outer, Deadline, Timeout).await;
        }
        let Stream = Carrier::Before(
            Deadline,
            Start.into_stream(self.Transport.Tls.config().clone()),
        )
        .await?;
        self.Transport
            .Run(
                Stream,
                self.Routes.clone(),
                ArmillaryProtocol::DeviceCarrier::Tcp,
                Deadline,
                Timeout,
            )
            .await
    }
}

const Concurrent: usize = 128;
const HandshakeTimeout: Duration = Duration::from_secs(10);
pub(super) struct Listener {
    Socket: tokio::net::TcpListener,
    Endpoint: Arc<Endpoint>,
}
impl Listener {
    pub(super) async fn Bind(
        Service: &Arc<crate::Service>,
        Management: std::net::SocketAddr,
    ) -> Result<Option<Self>> {
        let Some(Config) = &Service.Config.DeviceEndpoint else {
            return Ok(None);
        };
        let Bind: std::net::SocketAddr = Config.Bind.parse().map_err(|_| Invalid())?;
        if Bind.port() == 0
            || Bind.port() == Management.port()
            || (!Bind.ip().is_loopback() && !Service.Config.AllowLan)
        {
            return Err(Invalid());
        }
        let Endpoint = Arc::new(Endpoint::New(Service, Config)?);
        let Socket = tokio::net::TcpListener::bind(Bind)
            .await
            .map_err(|_| Invalid())?;
        Ok(Some(Self { Socket, Endpoint }))
    }
    pub(super) async fn Run(self, Stop: tokio_util::sync::CancellationToken) -> Result<()> {
        let mut Tasks = tokio::task::JoinSet::new();
        let Outcome = loop {
            tokio::select! {
                biased;
                _ = Stop.cancelled() => break Ok(()),
                Some(Outcome) = Tasks.join_next(), if !Tasks.is_empty() => {
                    if Outcome.is_err(){break Err(Invalid());}
                }
                Accepted = self.Socket.accept() => {
                    let Ok((Stream,_))=Accepted else {break Err(Invalid());};
                    if Tasks.len()>=Concurrent {continue;}
                    let Endpoint=self.Endpoint.clone();
                    Tasks.spawn(async move{
                        // A peer failure is local to its connection. Never log
                        // handshake secrets or untrusted request details.
                        let _=Endpoint.Serve(Stream,HandshakeTimeout).await;
                    });
                }
            }
        };
        Tasks.shutdown().await;
        Outcome
    }
}

fn Files(
    Server: &crate::Config,
    Config: &ArmillaryProtocol::DeviceEndpointConfig,
) -> Result<(std::path::PathBuf, std::path::PathBuf)> {
    ValidateDocument("DeviceEndpointConfig", &serde_json::json!(Config)).map_err(|_| Invalid())?;
    let Directory = Server
        .BrowserKeyFile
        .parent()
        .ok_or_else(Invalid)?
        .join("device");
    let Resolve = |Name: &str| {
        if !Name
            .bytes()
            .all(|B| B.is_ascii_alphanumeric() || b"-_.".contains(&B))
            || matches!(Name, "." | "..")
        {
            return Err(Invalid());
        }
        Ok(Directory.join(Name))
    };
    let Key = Resolve(&Config.PrivateKeyRef)?;
    let Identity = Resolve(&Config.IdentityRef)?;
    if Key == Identity || !Path::new(&Config.CertificateChain).is_absolute() {
        return Err(Invalid());
    }
    if !Directory.is_absolute() || Directory.is_symlink() {
        return Err(Invalid());
    }
    Ok((Key, Identity))
}

/// An explicit offline operation. Never replace an existing identity on create.
pub fn Provision(Server: &crate::Config, Rotate: bool) -> Result<()> {
    let Config = Server.DeviceEndpoint.as_ref().ok_or_else(Invalid)?;
    let (_, Path) = Files(Server, Config)?;
    if Rotate {
        SigningIdentity::Rotate(&Path)?;
    } else {
        let mut Builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            Builder.mode(0o700);
        }
        let Parent = Path.parent().ok_or_else(Invalid)?;
        if !Parent.exists() {
            Builder.create(Parent).map_err(|_| Invalid())?;
        }
        SigningIdentity::Create(&Path)?;
    }
    Ok(())
}

pub async fn PublicTrust(Server: &crate::Config, Pin: bool) -> Result<DeviceEndpointTrust> {
    let Config = Server.DeviceEndpoint.as_ref().ok_or_else(Invalid)?;
    let (Key, Identity) = Files(Server, Config)?;
    let Host = ArmillaryServerCore::ReadHostId(&Server.Host.DataDir).await?;
    Ok(Transport::Load(&Host, Path::new(&Config.CertificateChain), &Key, &Identity)?.Trust(Pin))
}
