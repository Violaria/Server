//! Validate the complete DNS answer and pin the connection, including through
//! an HTTP proxy. Never hand a validated hostname back to a proxy for resolution.
use ArmillaryServerPorts::{
    Fault,
    Research::{DispatchGuard, ProbeDispatch},
    Result,
};
use base64::Engine;
use http_body_util::{BodyExt, Empty};
use hyper::{Request, body::Bytes, header::HeaderMap};
use hyper_util::rt::TokioIo;
use reqwest::Url;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
};
use tokio_rustls::{
    TlsConnector,
    rustls::{ClientConfig, RootCertStore, pki_types::ServerName},
};
use tokio_util::sync::CancellationToken;

/// Host-private configuration. Credential contents and implicit environment
/// proxies never enter published Recipes, errors, debug output or receipts.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Egress {
    pub Mode: EgressMode,
    pub ProxyEndpoint: Option<String>,
    pub ProxySecretRef: Option<String>,
    pub Resolver: Option<Resolver>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum EgressMode {
    RequiredProxy,
    Direct,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "Kind", deny_unknown_fields)]
pub enum Resolver {
    /// JSON DNS over verified HTTPS; pinned bootstrap avoids Fake-IP recursion.
    Https {
        Endpoint: String,
        Addresses: Vec<IpAddr>,
    },
    /// Explicit trusted LAN/loopback resolver, preserving the operator's DNS
    /// egress policy. This never allows direct public DNS or changes system DNS.
    Tcp { Endpoint: SocketAddr },
}
#[derive(Clone, Debug)]
pub struct Scope {
    pub PublicWeb: bool,
    pub AllowedOrigins: Vec<String>,
    pub AllowedPorts: Vec<u16>,
    pub MaxWireBytes: usize,
    pub MaxDecodedBytes: usize,
    pub TimeoutMs: u64,
}
pub struct Response {
    pub Status: u16,
    pub Headers: HeaderMap,
    /// HTTP entity before Content-Encoding decompression, without framing.
    pub Wire: Vec<u8>,
    pub Decoded: Vec<u8>,
    pub Addresses: Vec<IpAddr>,
}
#[derive(Clone)]
pub struct Network {
    Egress: Egress,
    Secrets: BTreeMap<String, PathBuf>,
    Tls: Arc<ClientConfig>,
}
trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}
type Stream = Box<dyn Io>;
/// Smallest byte allowance with which a request is still dispatched.
pub const MinBodyBytes: usize = 1024;
fn Fail(Code: &str, Message: &str) -> Fault {
    Fault::New(Code, Message)
}

pub fn ParseUrl(Value: &str) -> Result<Url> {
    let Url = Url::parse(Value).map_err(|_| Fail("Research.Url", "Invalid web URL"))?;
    if Value.len() > 2048
        || Value.chars().any(char::is_control)
        || !matches!(Url.scheme(), "http" | "https")
        || Url.host_str().is_none()
        || !Url.username().is_empty()
        || Url.password().is_some()
        || Url.fragment().is_some()
    {
        return Err(Fail(
            "Research.Url",
            "Expected HTTP(S) URL without credentials or fragment",
        ));
    }
    Ok(Url)
}
/// Fragments identify evidence locations; they are never sent over HTTP.
pub fn DocumentUrl(Value: &str) -> Result<(String, Url)> {
    let mut Url = Url::parse(Value).map_err(|_| Fail("Research.Url", "Invalid document URL"))?;
    if Value.len() > 2048 || Value.chars().any(char::is_control) {
        return Err(Fail("Research.Url", "Invalid bounded document URL"));
    }
    let Original = Url.to_string();
    Url.set_fragment(None);
    ParseUrl(Url.as_str())?;
    Ok((Original, Url))
}
/// Conservative public-unicast policy, including mapped IPv4, Fake-IP,
/// carrier NAT, documentation, transition, reserved and metadata networks.
pub fn PublicAddress(Ip: IpAddr) -> bool {
    match Ip {
        IpAddr::V4(Ip) => {
            let [First, Second, Third, _] = Ip.octets();
            !(First == 0
                || First == 10
                || First == 127
                || First >= 224
                || (First == 100 && (64..=127).contains(&Second))
                || (First == 169 && Second == 254)
                || (First == 172 && (16..=31).contains(&Second))
                || (First == 192
                    && (Second == 168
                        || (Second == 0 && matches!(Third, 0 | 2))
                        || (Second == 88 && Third == 99)))
                || (First == 198
                    && (Second == 18 || Second == 19 || (Second == 51 && Third == 100)))
                || (First == 203 && Second == 0 && Third == 113))
        }
        IpAddr::V6(Ip) => {
            if let Some(Mapped) = Ip.to_ipv4_mapped() {
                return PublicAddress(IpAddr::V4(Mapped));
            }
            let Segments = Ip.segments();
            (Segments[0] & 0xe000) == 0x2000
                && Segments[0] != 0x2002
                && !(Segments[0] == 0x2001 && (Segments[1] < 0x0200 || Segments[1] == 0x0db8))
                && !(Segments[0] == 0x3fff && Segments[1] < 0x1000)
        }
    }
}
/// Port of a destination; a URL whose scheme implies none is outside every scope.
fn DestinationPort(Url: &Url) -> Result<u16> {
    Url.port_or_known_default().ok_or_else(|| {
        Fail(
            "Research.Destination",
            "Destination port is outside the network scope",
        )
    })
}
impl Scope {
    pub fn ValidateUrl(&self, Url: &Url) -> Result<bool> {
        if Url
            .port_or_known_default()
            .is_none_or(|Port| !self.AllowedPorts.contains(&Port))
        {
            return Err(Fail(
                "Research.Destination",
                "Destination port is outside the network scope",
            ));
        }
        let Internal = self
            .AllowedOrigins
            .iter()
            .any(|Origin| *Origin == Url.origin().ascii_serialization());
        if !Internal && !self.PublicWeb {
            return Err(Fail(
                "Research.Destination",
                "Destination origin is outside the network scope",
            ));
        }
        Ok(Internal)
    }
    pub fn ValidateAddresses(&self, Url: &Url, Ips: &[IpAddr]) -> Result<()> {
        let Internal = self.ValidateUrl(Url)?;
        if Ips.is_empty()
            || Ips.len() > 64
            || (!Internal && Ips.iter().any(|Ip| !PublicAddress(*Ip)))
        {
            return Err(Fail(
                "Research.Destination",
                "DNS answer is empty or outside the network scope",
            ));
        }
        Ok(())
    }
}
impl Network {
    pub fn New(Egress: Egress, Secrets: BTreeMap<String, PathBuf>) -> Result<Self> {
        match Egress.Mode {
            EgressMode::RequiredProxy => {
                let Url =
                    ParseUrl(Egress.ProxyEndpoint.as_deref().ok_or_else(|| {
                        Fail("Research.ProxyConfig", "Required proxy is missing")
                    })?)?;
                if Url.scheme() != "http" || Url.query().is_some() || Url.path() != "/" {
                    return Err(Fail(
                        "Research.ProxyConfig",
                        "Expected an HTTP CONNECT proxy origin",
                    ));
                }
            }
            EgressMode::Direct
                if Egress.ProxyEndpoint.is_some() || Egress.ProxySecretRef.is_some() =>
            {
                return Err(Fail(
                    "Research.ProxyConfig",
                    "Direct egress cannot contain proxy configuration",
                ));
            }
            _ => {}
        }
        if let Some(Resolver::Https {
            Endpoint,
            Addresses,
        }) = &Egress.Resolver
        {
            let Url = ParseUrl(Endpoint)?;
            if Url.scheme() != "https"
                || Url.query().is_some()
                || Addresses.is_empty()
                || Addresses.len() > 8
                || Addresses.iter().any(|Address| !PublicAddress(*Address))
            {
                return Err(Fail(
                    "Research.ResolverConfig",
                    "HTTPS resolver needs explicit public bootstrap addresses",
                ));
            }
        }
        if let Some(Resolver::Tcp { Endpoint }) = &Egress.Resolver {
            let Internal = match Endpoint.ip() {
                IpAddr::V4(Ip) => Ip.is_loopback() || Ip.is_private(),
                IpAddr::V6(Ip) => Ip.is_loopback() || (Ip.segments()[0] & 0xfe00) == 0xfc00,
            };
            if !Internal || Endpoint.port() == 0 {
                return Err(Fail(
                    "Research.ResolverConfig",
                    "TCP DNS requires an explicit internal resolver",
                ));
            }
        }
        if Egress
            .ProxySecretRef
            .as_ref()
            .is_some_and(|Key| !Secrets.contains_key(Key))
        {
            return Err(Fail(
                "Research.ProxyConfig",
                "Proxy credential reference is unavailable",
            ));
        }
        let Roots = RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let Tls = ClientConfig::builder_with_provider(Arc::new(
            tokio_rustls::rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(|_| Fail("Research.TlsConfig", "TLS configuration failed"))?
        .with_root_certificates(Roots)
        .with_no_client_auth();
        Ok(Self {
            Egress,
            Secrets,
            Tls: Arc::new(Tls),
        })
    }
    pub async fn Get(
        &self,
        Url: &Url,
        Scope: &Scope,
        Headers: HeaderMap,
        Cancel: &CancellationToken,
    ) -> Result<Response> {
        self.GetWithDispatch(Url, Scope, Headers, Cancel, &ProbeDispatch)
            .await
    }
    pub async fn GetWithDispatch(
        &self,
        Url: &Url,
        Scope: &Scope,
        Headers: HeaderMap,
        Cancel: &CancellationToken,
        Dispatch: &dyn DispatchGuard,
    ) -> Result<Response> {
        if Url.as_str().len() > 65536
            || !matches!(Url.scheme(), "http" | "https")
            || Url.host_str().is_none()
            || !Url.username().is_empty()
            || Url.password().is_some()
            || Url.fragment().is_some()
        {
            return Err(Fail("Research.Url", "Invalid bounded HTTP request URL"));
        }
        Scope.ValidateUrl(Url)?;
        if !(100..=120000).contains(&Scope.TimeoutMs)
            || !(MinBodyBytes..=20971520).contains(&Scope.MaxWireBytes)
            || !(MinBodyBytes..=20971520).contains(&Scope.MaxDecodedBytes)
        {
            return Err(Fail("Research.Limits", "Invalid request bounds"));
        }
        // No automatic retries: a response can be lost after a billable request.
        tokio::select! {
            biased;
            _=Cancel.cancelled()=>Err(Fail("Research.Cancelled","Research request was cancelled")),
            Result=tokio::time::timeout(Duration::from_millis(Scope.TimeoutMs),async {
                let Ips=self.Resolve(Url).await?;
                Scope.ValidateAddresses(Url,&Ips)?;
                let mut Response=self.Exchange(Url,Ips[0],Headers,Scope.MaxWireBytes,Scope.MaxDecodedBytes,Some(Dispatch)).await?;
                Response.Addresses=Ips;
                Ok(Response)
            })=>Result.map_err(|_|Fail("Research.Timeout","Research request exceeded its deadline"))?,
        }
    }
    async fn Resolve(&self, Url: &Url) -> Result<Vec<IpAddr>> {
        let Host = Url
            .host_str()
            .expect("validated host")
            .trim_matches(['[', ']']);
        if let Ok(Ip) = Host.parse() {
            return Ok(vec![Ip]);
        }
        if let Some(Resolver::Tcp { Endpoint }) = &self.Egress.Resolver {
            return TcpDns(*Endpoint, Host).await;
        }
        if let Some(Resolver::Https {
            Endpoint,
            Addresses,
        }) = &self.Egress.Resolver
        {
            let mut Ips = Vec::new();
            for Kind in ["A", "AAAA"] {
                let mut Query = ParseUrl(Endpoint)?;
                Query
                    .query_pairs_mut()
                    .append_pair("name", Host)
                    .append_pair("type", Kind)
                    .append_pair("edns_client_subnet", "0.0.0.0/0");
                let Response = self
                    .Exchange(&Query, Addresses[0], HeaderMap::new(), 65536, 65536, None)
                    .await?;
                if Response.Status != 200 {
                    return Err(Fail("Research.Dns", "HTTPS resolver rejected the query"));
                }
                let Data: serde_json::Value = serde_json::from_slice(&Response.Decoded)
                    .map_err(|_| Fail("Research.Dns", "Malformed HTTPS DNS response"))?;
                if Data["Status"].as_u64() != Some(0) || Data["TC"] == true {
                    return Err(Fail("Research.Dns", "HTTPS resolution failed"));
                }
                for Answer in Data["Answer"].as_array().into_iter().flatten() {
                    if matches!(Answer["type"].as_u64(), Some(1 | 28)) {
                        Ips.push(
                            Answer["data"]
                                .as_str()
                                .and_then(|Text| Text.parse().ok())
                                .ok_or_else(|| Fail("Research.Dns", "Invalid DNS address"))?,
                        );
                    }
                }
            }
            Ips.sort();
            Ips.dedup();
            Ok(Ips)
        } else {
            let mut Ips = tokio::net::lookup_host((Host, DestinationPort(Url)?))
                .await
                .map_err(|_| Fail("Research.Dns", "Host resolution failed"))?
                .map(|Socket| Socket.ip())
                .collect::<Vec<_>>();
            Ips.sort();
            Ips.dedup();
            Ok(Ips)
        }
    }
    async fn Connect(&self, Url: &Url, Ip: IpAddr) -> Result<Stream> {
        let Target = SocketAddr::new(Ip, DestinationPort(Url)?);
        let mut Stream = if self.Egress.Mode == EgressMode::RequiredProxy {
            let Proxy = ParseUrl(
                self.Egress
                    .ProxyEndpoint
                    .as_deref()
                    .expect("validated proxy"),
            )?;
            let mut Stream = TcpStream::connect((
                Proxy
                    .host_str()
                    .expect("proxy host")
                    .trim_matches(['[', ']']),
                Proxy.port_or_known_default().ok_or_else(|| {
                    Fail(
                        "Research.ProxyConfig",
                        "Expected an HTTP CONNECT proxy origin",
                    )
                })?,
            ))
            .await
            .map_err(|_| Fail("Research.Proxy", "Required proxy connection failed"))?;
            let mut Auth = String::new();
            if let Some(Key) = &self.Egress.ProxySecretRef {
                let File = tokio::fs::File::open(&self.Secrets[Key])
                    .await
                    .map_err(|_| Fail("Research.Credential", "Proxy credential is unavailable"))?;
                let mut Bytes = Vec::new();
                File.take(8193).read_to_end(&mut Bytes).await.map_err(|_| {
                    Fail("Research.Credential", "Proxy credential could not be read")
                })?;
                if Bytes.is_empty()
                    || Bytes.len() > 8192
                    || !Bytes.contains(&b':')
                    || Bytes.iter().any(|Byte| Byte.is_ascii_control())
                {
                    return Err(Fail(
                        "Research.Credential",
                        "Expected bounded user:password proxy credential",
                    ));
                }
                Auth = format!(
                    "Proxy-Authorization: Basic {}\r\n",
                    base64::engine::general_purpose::STANDARD.encode(&Bytes)
                );
            }
            let Connect = format!("CONNECT {Target} HTTP/1.1\r\nHost: {Target}\r\n{Auth}\r\n");
            Stream
                .write_all(Connect.as_bytes())
                .await
                .map_err(|_| Fail("Research.Proxy", "Proxy tunnel request failed"))?;
            let mut Reply = Vec::new();
            while !Reply.ends_with(b"\r\n\r\n") {
                if Reply.len() >= 16384 {
                    return Err(Fail(
                        "Research.Proxy",
                        "Proxy response headers exceed limit",
                    ));
                }
                Reply.push(Stream.read_u8().await.map_err(|_| {
                    Fail("Research.Proxy", "Proxy tunnel response was interrupted")
                })?);
            }
            let Line = std::str::from_utf8(&Reply)
                .map_err(|_| Fail("Research.Proxy", "Invalid proxy tunnel response"))?;
            if !matches!(
                Line.split("\r\n")
                    .next()
                    // `split` always yields a first piece; the fallback is unreachable.
                    .unwrap_or("")
                    .split_whitespace()
                    .nth(1),
                Some("200")
            ) {
                return Err(Fail("Research.Proxy", "Required proxy refused the tunnel"));
            }
            Stream
        } else {
            TcpStream::connect(Target)
                .await
                .map_err(|_| Fail("Research.Connect", "Destination connection failed"))?
        };
        Stream
            .flush()
            .await
            .map_err(|_| Fail("Research.Connect", "Connection flush failed"))?;
        if Url.scheme() == "https" {
            let Name = ServerName::try_from(
                Url.host_str()
                    .expect("host")
                    .trim_matches(['[', ']'])
                    .to_owned(),
            )
            .map_err(|_| Fail("Research.Tls", "Invalid TLS server name"))?;
            Ok(Box::new(
                TlsConnector::from(self.Tls.clone())
                    .connect(Name, Stream)
                    .await
                    .map_err(|_| Fail("Research.Tls", "Destination TLS verification failed"))?,
            ))
        } else {
            Ok(Box::new(Stream))
        }
    }
    async fn Exchange(
        &self,
        Url: &Url,
        Ip: IpAddr,
        Headers: HeaderMap,
        MaxWire: usize,
        MaxDecoded: usize,
        Dispatch: Option<&dyn DispatchGuard>,
    ) -> Result<Response> {
        let Stream = self.Connect(Url, Ip).await?;
        let (mut Sender, Connection) = hyper::client::conn::http1::Builder::new()
            .max_buf_size(32768)
            .handshake(TokioIo::new(Stream))
            .await
            .map_err(|_| Fail("Research.Http", "HTTP handshake failed"))?;
        let Task = tokio::spawn(async move {
            // Connection errors reach the caller through the request sender; this task has no one else to tell.
            if Connection.await.is_err() {
                eprintln!("Research transport failed");
            }
        });
        struct Abort(tokio::task::JoinHandle<()>);
        impl Drop for Abort {
            fn drop(&mut self) {
                self.0.abort();
            }
        }
        let _Guard = Abort(Task);
        let mut Request = Request::builder()
            .method("GET")
            .uri(&Url[url::Position::BeforePath..]);
        Request = Request
            .header(
                "host",
                &Url[url::Position::BeforeHost..url::Position::AfterPort],
            )
            .header("accept-encoding", "gzip, deflate")
            .header("user-agent", "Armillary/0.1 web-research")
            .header("connection", "close");
        let RequestHeaders = Request
            .headers_mut()
            .ok_or_else(|| Fail("Research.Http", "Invalid HTTP request"))?;
        for (Key, Value) in &Headers {
            if matches!(
                Key.as_str(),
                "host"
                    | "proxy-authorization"
                    | "connection"
                    | "transfer-encoding"
                    | "content-length"
                    | "accept-encoding"
            ) {
                return Err(Fail("Research.Headers", "Reserved transport header"));
            }
            RequestHeaders.insert(Key, Value.clone());
        }
        let Request = Request
            .body(Empty::<Bytes>::new())
            .map_err(|_| Fail("Research.Http", "Invalid HTTP request"))?;
        if let Some(Dispatch) = Dispatch {
            Dispatch.BeforeSend().await?;
        }
        let Response = Sender.send_request(Request).await.map_err(|_| {
            Fail(
                "Research.HttpUncertain",
                "Request was dispatched but no complete response is available",
            )
        })?;
        let Status = Response.status().as_u16();
        let Headers = Response.headers().clone();
        let mut Body = Response.into_body();
        let mut Wire = Vec::new();
        while let Some(Frame) = Body.frame().await {
            let Frame = Frame
                .map_err(|_| Fail("Research.HttpUncertain", "Response body was interrupted"))?;
            if let Ok(Data) = Frame.into_data() {
                if Wire.len() + Data.len() > MaxWire {
                    return Err(Fail(
                        "Research.WireLimit",
                        "Response exceeds wire byte limit",
                    ));
                }
                Wire.extend_from_slice(&Data);
            }
        }
        let Encoding = match Headers
            .get("content-encoding")
            .map(|Value| {
                Value
                    .to_str()
                    .map_err(|_| Fail("Research.Encoding", "Invalid HTTP content encoding"))
            })
            .transpose()?
        {
            Some(Explicit) => Explicit,
            // RFC 9110: a response without Content-Encoding is in the identity encoding.
            None => "identity",
        };
        let Decoded = Decode(&Wire, Encoding, MaxDecoded)?;
        Ok(Response {
            Status,
            Headers,
            Wire,
            Decoded,
            Addresses: vec![Ip],
        })
    }
}
async fn TcpDns(Endpoint: SocketAddr, Host: &str) -> Result<Vec<IpAddr>> {
    use hickory_proto::{
        op::{Message, MessageType, Query, ResponseCode},
        rr::{Name, RData, RecordType},
    };
    use std::sync::atomic::{AtomicU16, Ordering};
    static NextId: AtomicU16 = AtomicU16::new(1);
    let Name = Name::from_ascii(Host).map_err(|_| Fail("Research.Dns", "Invalid DNS hostname"))?;
    let mut Ips = Vec::new();
    for RecordType in [RecordType::A, RecordType::AAAA] {
        let Query = Query::query(Name.clone(), RecordType);
        let Id = NextId.fetch_add(1, Ordering::Relaxed);
        let mut Message = Message::new();
        Message
            .set_id(Id)
            .set_recursion_desired(true)
            .add_query(Query.clone());
        let Bytes = Message
            .to_vec()
            .map_err(|_| Fail("Research.Dns", "Cannot encode DNS question"))?;
        let mut Stream = TcpStream::connect(Endpoint)
            .await
            .map_err(|_| Fail("Research.Dns", "Internal DNS connection failed"))?;
        Stream
            .write_u16(Bytes.len() as u16)
            .await
            .map_err(|_| Fail("Research.Dns", "DNS request failed"))?;
        Stream
            .write_all(&Bytes)
            .await
            .map_err(|_| Fail("Research.Dns", "DNS request failed"))?;
        let Length = Stream
            .read_u16()
            .await
            .map_err(|_| Fail("Research.Dns", "DNS response was interrupted"))?;
        if !(12..=32768).contains(&Length) {
            return Err(Fail("Research.Dns", "DNS response size is invalid"));
        }
        let mut Bytes = vec![0; Length as usize];
        Stream
            .read_exact(&mut Bytes)
            .await
            .map_err(|_| Fail("Research.Dns", "DNS response was interrupted"))?;
        let Response = Message::from_vec(&Bytes)
            .map_err(|_| Fail("Research.Dns", "Malformed DNS response"))?;
        if Response.id() != Id
            || Response.message_type() != MessageType::Response
            || Response.op_code() != Message.op_code()
            || Response.queries() != [Query]
            || Response.truncated()
            || Response.response_code() != ResponseCode::NoError
        {
            return Err(Fail(
                "Research.Dns",
                "DNS response does not confirm the requested lookup",
            ));
        }
        for Record in Response.answers() {
            match Record.data() {
                Some(RData::A(Address)) => Ips.push(IpAddr::V4(Address.0)),
                Some(RData::AAAA(Address)) => Ips.push(IpAddr::V6(Address.0)),
                _ => {}
            }
        }
        if Ips.len() > 64 {
            return Err(Fail("Research.Dns", "DNS answer exceeds address limit"));
        }
    }
    Ips.sort();
    Ips.dedup();
    Ok(Ips)
}

fn Decode(Wire: &[u8], Encoding: &str, Limit: usize) -> Result<Vec<u8>> {
    use std::io::Read;
    let Reader: Box<dyn Read + '_> = match Encoding.trim() {
        "" | "identity" => Box::new(Wire),
        "gzip" => Box::new(flate2::read::MultiGzDecoder::new(Wire)),
        "deflate" => Box::new(flate2::read::ZlibDecoder::new(Wire)),
        _ => {
            return Err(Fail(
                "Research.Encoding",
                "Unsupported HTTP content encoding",
            ));
        }
    };
    let mut Decoded = Vec::new();
    Reader
        .take(Limit as u64 + 1)
        .read_to_end(&mut Decoded)
        .map_err(|_| Fail("Research.Encoding", "Invalid encoded response"))?;
    if Decoded.len() > Limit {
        return Err(Fail(
            "Research.DecodedLimit",
            "Response exceeds decompressed byte limit",
        ));
    }
    Ok(Decoded)
}

#[cfg(test)]
mod Tests {
    use super::*;
    use tokio::net::TcpListener;
    fn Scope() -> Scope {
        Scope {
            PublicWeb: true,
            AllowedOrigins: vec![],
            AllowedPorts: vec![80, 443],
            MaxWireBytes: 1024,
            MaxDecodedBytes: 2048,
            TimeoutMs: 1000,
        }
    }
    fn Direct() -> Network {
        Network::New(
            Egress {
                Mode: EgressMode::Direct,
                ProxyEndpoint: None,
                ProxySecretRef: None,
                Resolver: None,
            },
            BTreeMap::new(),
        )
        .unwrap()
    }
    async fn Head(Stream: &mut TcpStream) -> String {
        let mut Bytes = Vec::new();
        while !Bytes.ends_with(b"\r\n\r\n") {
            Bytes.push(Stream.read_u8().await.unwrap());
        }
        String::from_utf8(Bytes).unwrap()
    }
    #[test]
    fn DeniesNonpublicAddressesAndMixedDnsAnswers() {
        for Ip in [
            "127.0.0.1",
            "10.1.2.3",
            "172.16.0.1",
            "192.168.1.1",
            "169.254.169.254",
            "100.64.0.1",
            "198.18.1.1",
            "192.0.2.1",
            "224.0.0.1",
            "::1",
            "::ffff:127.0.0.1",
            "fc00::1",
            "fe80::1",
            "2001:db8::1",
            "2002:7f00:1::1",
            "64:ff9b::7f00:1",
        ] {
            assert!(!PublicAddress(Ip.parse().unwrap()), "{Ip}");
        }
        let Url = ParseUrl("https://example.com/").unwrap();
        assert!(
            Scope()
                .ValidateAddresses(
                    &Url,
                    &["1.1.1.1".parse().unwrap(), "10.0.0.1".parse().unwrap()]
                )
                .is_err()
        );
        for Ip in ["1.1.1.1", "8.8.8.8", "2606:4700:4700::1111"] {
            assert!(PublicAddress(Ip.parse().unwrap()));
        }
        assert!(Scope().ValidateAddresses(&Url, &[]).is_err());
    }
    #[test]
    fn UrlAndDecompressionLimits() {
        for Url in [
            "file:///etc/passwd",
            "http://user:secret@example.com/",
            "https://example.com/#fragment",
            "http://example.com/\r\nX:bad",
        ] {
            assert!(ParseUrl(Url).is_err());
        }
        assert!(!PublicAddress(
            ParseUrl("http://2130706433/")
                .unwrap()
                .host_str()
                .unwrap()
                .parse()
                .unwrap()
        ));
        let mut Encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
        std::io::Write::write_all(&mut Encoder, &vec![b'a'; 8192]).unwrap();
        assert_eq!(
            Decode(&Encoder.finish().unwrap(), "gzip", 2048)
                .unwrap_err()
                .Code,
            "Research.DecodedLimit"
        );
        assert_eq!(
            Decode(b"bad", "br", 2048).unwrap_err().Code,
            "Research.Encoding"
        );
    }
    #[tokio::test]
    async fn InternalTcpDnsIsBoundedAndRejectsMismatchedResponses() {
        use hickory_proto::{
            op::{Message, MessageType},
            rr::{RData, Record, RecordType, rdata::A},
        };
        for Mismatch in [false, true] {
            let Listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let Endpoint = Listener.local_addr().unwrap();
            let Server = tokio::spawn(async move {
                for _ in 0..if Mismatch { 1 } else { 2 } {
                    let (mut Socket, _) = Listener.accept().await.unwrap();
                    let Length = Socket.read_u16().await.unwrap();
                    let mut Bytes = vec![0; Length as usize];
                    Socket.read_exact(&mut Bytes).await.unwrap();
                    let Request = Message::from_vec(&Bytes).unwrap();
                    let mut Response = Message::new();
                    Response
                        .set_id(if Mismatch {
                            Request.id().wrapping_add(1)
                        } else {
                            Request.id()
                        })
                        .set_message_type(MessageType::Response)
                        .add_queries(Request.queries().iter().cloned());
                    if Request.queries()[0].query_type() == RecordType::A {
                        Response.add_answer(Record::from_rdata(
                            Request.queries()[0].name().clone(),
                            60,
                            RData::A(A::new(1, 1, 1, 1)),
                        ));
                    }
                    let Bytes = Response.to_vec().unwrap();
                    Socket.write_u16(Bytes.len() as u16).await.unwrap();
                    Socket.write_all(&Bytes).await.unwrap();
                }
            });
            let Result = TcpDns(Endpoint, "example.com").await;
            if Mismatch {
                assert_eq!(Result.unwrap_err().Code, "Research.Dns");
            } else {
                assert_eq!(Result.unwrap(), vec!["1.1.1.1".parse::<IpAddr>().unwrap()]);
            }
            Server.await.unwrap();
        }
        assert!(
            Network::New(
                Egress {
                    Mode: EgressMode::Direct,
                    ProxyEndpoint: None,
                    ProxySecretRef: None,
                    Resolver: Some(Resolver::Tcp {
                        Endpoint: "8.8.8.8:53".parse().unwrap()
                    })
                },
                BTreeMap::new()
            )
            .is_err()
        );
    }
    #[tokio::test]
    async fn ProxyConnectUsesValidatedIpAndOriginHost() {
        let Listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let Endpoint = format!("http://{}", Listener.local_addr().unwrap());
        let Server = tokio::spawn(async move {
            let (mut Socket, _) = Listener.accept().await.unwrap();
            let Connect = Head(&mut Socket).await;
            assert!(Connect.starts_with("CONNECT 1.1.1.1:80 HTTP/1.1\r\n"));
            Socket
                .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
                .await
                .unwrap();
            let Request = Head(&mut Socket).await;
            assert!(Request.to_ascii_lowercase().contains("host: 1.1.1.1\r\n"));
            assert!(!Request.to_ascii_lowercase().contains("proxy-authorization"));
            Socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                .await
                .unwrap();
        });
        let Network = Network::New(
            Egress {
                Mode: EgressMode::RequiredProxy,
                ProxyEndpoint: Some(Endpoint),
                ProxySecretRef: None,
                Resolver: None,
            },
            BTreeMap::new(),
        )
        .unwrap();
        let Response = Network
            .Get(
                &ParseUrl("http://1.1.1.1/path?q=hello").unwrap(),
                &Scope(),
                HeaderMap::new(),
                &CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(Response.Decoded, b"ok");
        Server.await.unwrap();
    }
    #[tokio::test]
    async fn ProxyFailureNeverContactsDestinationDirectly() {
        let Destination = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let Proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ProxyEndpoint = format!("http://{}", Proxy.local_addr().unwrap());
        drop(Proxy);
        let Url = ParseUrl(&format!("http://{}/", Destination.local_addr().unwrap())).unwrap();
        let mut Scope = Scope();
        Scope.AllowedPorts = vec![Url.port().unwrap()];
        Scope.AllowedOrigins = vec![Url.origin().ascii_serialization()];
        let Network = Network::New(
            Egress {
                Mode: EgressMode::RequiredProxy,
                ProxyEndpoint: Some(ProxyEndpoint),
                ProxySecretRef: None,
                Resolver: None,
            },
            BTreeMap::new(),
        )
        .unwrap();
        assert_eq!(
            Network
                .Get(&Url, &Scope, HeaderMap::new(), &CancellationToken::new())
                .await
                .err()
                .unwrap()
                .Code,
            "Research.Proxy"
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(50), Destination.accept())
                .await
                .is_err()
        );
    }
    #[tokio::test]
    async fn PrivateTargetRejectedBeforeConnectionAndCancelClosesSocket() {
        let Listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let Url = ParseUrl(&format!("http://{}/", Listener.local_addr().unwrap())).unwrap();
        let mut Scope = Scope();
        Scope.AllowedPorts = vec![Url.port().unwrap()];
        assert_eq!(
            Direct()
                .Get(&Url, &Scope, HeaderMap::new(), &CancellationToken::new())
                .await
                .err()
                .unwrap()
                .Code,
            "Research.Destination"
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(50), Listener.accept())
                .await
                .is_err()
        );
        Scope.AllowedOrigins = vec![Url.origin().ascii_serialization()];
        let Cancel = CancellationToken::new();
        let Trigger = Cancel.clone();
        let Server = tokio::spawn(async move {
            let (mut Socket, _) = Listener.accept().await.unwrap();
            Head(&mut Socket).await;
            Trigger.cancel();
            let mut Byte = [0];
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(1), Socket.read(&mut Byte))
                    .await
                    .unwrap()
                    .unwrap(),
                0
            );
        });
        assert_eq!(
            Direct()
                .Get(&Url, &Scope, HeaderMap::new(), &Cancel)
                .await
                .err()
                .unwrap()
                .Code,
            "Research.Cancelled"
        );
        Server.await.unwrap();
    }
    #[tokio::test]
    async fn BodyLimitAndNoAutomaticRedirect() {
        for (Body, Expected) in [
            (vec![b'a'; 2048], Some("Research.WireLimit")),
            (b"redirect".to_vec(), None),
        ] {
            let Listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let Url = ParseUrl(&format!("http://{}/", Listener.local_addr().unwrap())).unwrap();
            let mut Scope = Scope();
            Scope.AllowedPorts = vec![Url.port().unwrap()];
            Scope.AllowedOrigins = vec![Url.origin().ascii_serialization()];
            let Server = tokio::spawn(async move {
                let (mut Socket, _) = Listener.accept().await.unwrap();
                Head(&mut Socket).await;
                Socket.write_all(format!("HTTP/1.1 302 Found\r\nLocation: http://169.254.169.254/\r\nContent-Length: {}\r\n\r\n",Body.len()).as_bytes()).await.unwrap();
                Socket.write_all(&Body).await.unwrap();
            });
            let Result = Direct()
                .Get(&Url, &Scope, HeaderMap::new(), &CancellationToken::new())
                .await;
            if let Some(Code) = Expected {
                assert_eq!(Result.err().unwrap().Code, Code);
            } else {
                assert_eq!(Result.unwrap().Status, 302);
            }
            Server.await.unwrap();
        }
    }
}
