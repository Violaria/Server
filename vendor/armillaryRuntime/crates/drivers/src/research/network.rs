//! Validate the complete DNS answer and pin the connection, including through
//! an HTTP proxy. Never hand a validated hostname back to a proxy for resolution.
use armillaryCore::{
    Fault, Result,
    research::{DispatchGuard, ProbeDispatch},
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
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Egress {
    pub mode: EgressMode,
    pub proxyEndpoint: Option<String>,
    pub proxySecretRef: Option<String>,
    pub resolver: Option<Resolver>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub enum EgressMode {
    RequiredProxy,
    Direct,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
pub enum Resolver {
    /// JSON DNS over verified HTTPS; pinned bootstrap avoids Fake-IP recursion.
    Https {
        endpoint: String,
        addresses: Vec<IpAddr>,
    },
    /// Explicit trusted LAN/loopback resolver, preserving the operator's DNS
    /// egress policy. This never allows direct public DNS or changes system DNS.
    Tcp { endpoint: SocketAddr },
}
#[derive(Clone, Debug)]
pub struct Scope {
    pub publicWeb: bool,
    pub allowedOrigins: Vec<String>,
    pub allowedPorts: Vec<u16>,
    pub maxWireBytes: usize,
    pub maxDecodedBytes: usize,
    pub timeoutMs: u64,
}
pub struct Response {
    pub status: u16,
    pub headers: HeaderMap,
    /// HTTP entity before Content-Encoding decompression, without framing.
    pub wire: Vec<u8>,
    pub decoded: Vec<u8>,
    pub addresses: Vec<IpAddr>,
}
#[derive(Clone)]
pub struct Network {
    egress: Egress,
    secrets: BTreeMap<String, PathBuf>,
    tls: Arc<ClientConfig>,
}
trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}
type Stream = Box<dyn Io>;
/// Smallest byte allowance with which a request is still dispatched.
pub const MIN_BODY_BYTES: usize = 1024;
fn fail(code: &str, message: &str) -> Fault {
    Fault::new(code, message)
}

pub fn parseUrl(value: &str) -> Result<Url> {
    let url = Url::parse(value).map_err(|_| fail("research.url", "Invalid web URL"))?;
    if value.len() > 2048
        || value.chars().any(char::is_control)
        || !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(fail(
            "research.url",
            "Expected HTTP(S) URL without credentials or fragment",
        ));
    }
    Ok(url)
}
/// Fragments identify evidence locations; they are never sent over HTTP.
pub fn documentUrl(value: &str) -> Result<(String, Url)> {
    let mut url = Url::parse(value).map_err(|_| fail("research.url", "Invalid document URL"))?;
    if value.len() > 2048 || value.chars().any(char::is_control) {
        return Err(fail("research.url", "Invalid bounded document URL"));
    }
    let original = url.to_string();
    url.set_fragment(None);
    parseUrl(url.as_str())?;
    Ok((original, url))
}
/// Conservative public-unicast policy, including mapped IPv4, Fake-IP,
/// carrier NAT, documentation, transition, reserved and metadata networks.
pub fn publicAddress(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let [first, second, third, _] = ip.octets();
            !(first == 0
                || first == 10
                || first == 127
                || first >= 224
                || (first == 100 && (64..=127).contains(&second))
                || (first == 169 && second == 254)
                || (first == 172 && (16..=31).contains(&second))
                || (first == 192
                    && (second == 168
                        || (second == 0 && matches!(third, 0 | 2))
                        || (second == 88 && third == 99)))
                || (first == 198
                    && (second == 18 || second == 19 || (second == 51 && third == 100)))
                || (first == 203 && second == 0 && third == 113))
        }
        IpAddr::V6(ip) => {
            if let Some(mapped) = ip.to_ipv4_mapped() {
                return publicAddress(IpAddr::V4(mapped));
            }
            let segments = ip.segments();
            (segments[0] & 0xe000) == 0x2000
                && segments[0] != 0x2002
                && !(segments[0] == 0x2001 && (segments[1] < 0x0200 || segments[1] == 0x0db8))
                && !(segments[0] == 0x3fff && segments[1] < 0x1000)
        }
    }
}
/// Port of a destination; a URL whose scheme implies none is outside every scope.
fn destinationPort(url: &Url) -> Result<u16> {
    url.port_or_known_default().ok_or_else(|| {
        fail(
            "research.destination",
            "Destination port is outside the network scope",
        )
    })
}
impl Scope {
    pub fn validateUrl(&self, url: &Url) -> Result<bool> {
        if url
            .port_or_known_default()
            .is_none_or(|port| !self.allowedPorts.contains(&port))
        {
            return Err(fail(
                "research.destination",
                "Destination port is outside the network scope",
            ));
        }
        let internal = self
            .allowedOrigins
            .iter()
            .any(|origin| *origin == url.origin().ascii_serialization());
        if !internal && !self.publicWeb {
            return Err(fail(
                "research.destination",
                "Destination origin is outside the network scope",
            ));
        }
        Ok(internal)
    }
    pub fn validateAddresses(&self, url: &Url, ips: &[IpAddr]) -> Result<()> {
        let internal = self.validateUrl(url)?;
        if ips.is_empty()
            || ips.len() > 64
            || (!internal && ips.iter().any(|ip| !publicAddress(*ip)))
        {
            return Err(fail(
                "research.destination",
                "DNS answer is empty or outside the network scope",
            ));
        }
        Ok(())
    }
}
impl Network {
    pub fn new(egress: Egress, secrets: BTreeMap<String, PathBuf>) -> Result<Self> {
        match egress.mode {
            EgressMode::RequiredProxy => {
                let url =
                    parseUrl(egress.proxyEndpoint.as_deref().ok_or_else(|| {
                        fail("research.proxyConfig", "Required proxy is missing")
                    })?)?;
                if url.scheme() != "http" || url.query().is_some() || url.path() != "/" {
                    return Err(fail(
                        "research.proxyConfig",
                        "Expected an HTTP CONNECT proxy origin",
                    ));
                }
            }
            EgressMode::Direct
                if egress.proxyEndpoint.is_some() || egress.proxySecretRef.is_some() =>
            {
                return Err(fail(
                    "research.proxyConfig",
                    "Direct egress cannot contain proxy configuration",
                ));
            }
            _ => {}
        }
        if let Some(Resolver::Https {
            endpoint,
            addresses,
        }) = &egress.resolver
        {
            let url = parseUrl(endpoint)?;
            if url.scheme() != "https"
                || url.query().is_some()
                || addresses.is_empty()
                || addresses.len() > 8
                || addresses.iter().any(|address| !publicAddress(*address))
            {
                return Err(fail(
                    "research.resolverConfig",
                    "HTTPS resolver needs explicit public bootstrap addresses",
                ));
            }
        }
        if let Some(Resolver::Tcp { endpoint }) = &egress.resolver {
            let internal = match endpoint.ip() {
                IpAddr::V4(ip) => ip.is_loopback() || ip.is_private(),
                IpAddr::V6(ip) => ip.is_loopback() || (ip.segments()[0] & 0xfe00) == 0xfc00,
            };
            if !internal || endpoint.port() == 0 {
                return Err(fail(
                    "research.resolverConfig",
                    "TCP DNS requires an explicit internal resolver",
                ));
            }
        }
        if egress
            .proxySecretRef
            .as_ref()
            .is_some_and(|key| !secrets.contains_key(key))
        {
            return Err(fail(
                "research.proxyConfig",
                "Proxy credential reference is unavailable",
            ));
        }
        let roots = RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let tls = ClientConfig::builder_with_provider(Arc::new(
            tokio_rustls::rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(|_| fail("research.tlsConfig", "TLS configuration failed"))?
        .with_root_certificates(roots)
        .with_no_client_auth();
        Ok(Self {
            egress,
            secrets,
            tls: Arc::new(tls),
        })
    }
    pub async fn get(
        &self,
        url: &Url,
        scope: &Scope,
        headers: HeaderMap,
        cancel: &CancellationToken,
    ) -> Result<Response> {
        self.getWithDispatch(url, scope, headers, cancel, &ProbeDispatch)
            .await
    }
    pub async fn getWithDispatch(
        &self,
        url: &Url,
        scope: &Scope,
        headers: HeaderMap,
        cancel: &CancellationToken,
        dispatch: &dyn DispatchGuard,
    ) -> Result<Response> {
        if url.as_str().len() > 65536
            || !matches!(url.scheme(), "http" | "https")
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
        {
            return Err(fail("research.url", "Invalid bounded HTTP request URL"));
        }
        scope.validateUrl(url)?;
        if !(100..=120000).contains(&scope.timeoutMs)
            || !(MIN_BODY_BYTES..=20971520).contains(&scope.maxWireBytes)
            || !(MIN_BODY_BYTES..=20971520).contains(&scope.maxDecodedBytes)
        {
            return Err(fail("research.limits", "Invalid request bounds"));
        }
        // No automatic retries: a response can be lost after a billable request.
        tokio::select! {
            biased;
            _=cancel.cancelled()=>Err(fail("research.cancelled","Research request was cancelled")),
            result=tokio::time::timeout(Duration::from_millis(scope.timeoutMs),async {
                let ips=self.resolve(url).await?;
                scope.validateAddresses(url,&ips)?;
                let mut response=self.exchange(url,ips[0],headers,scope.maxWireBytes,scope.maxDecodedBytes,Some(dispatch)).await?;
                response.addresses=ips;
                Ok(response)
            })=>result.map_err(|_|fail("research.timeout","Research request exceeded its deadline"))?,
        }
    }
    async fn resolve(&self, url: &Url) -> Result<Vec<IpAddr>> {
        let host = url
            .host_str()
            .expect("validated host")
            .trim_matches(['[', ']']);
        if let Ok(ip) = host.parse() {
            return Ok(vec![ip]);
        }
        if let Some(Resolver::Tcp { endpoint }) = &self.egress.resolver {
            return tcpDns(*endpoint, host).await;
        }
        if let Some(Resolver::Https {
            endpoint,
            addresses,
        }) = &self.egress.resolver
        {
            let mut ips = Vec::new();
            for kind in ["A", "AAAA"] {
                let mut query = parseUrl(endpoint)?;
                query
                    .query_pairs_mut()
                    .append_pair("name", host)
                    .append_pair("type", kind)
                    .append_pair("edns_client_subnet", "0.0.0.0/0");
                let response = self
                    .exchange(&query, addresses[0], HeaderMap::new(), 65536, 65536, None)
                    .await?;
                if response.status != 200 {
                    return Err(fail("research.dns", "HTTPS resolver rejected the query"));
                }
                let data: serde_json::Value = serde_json::from_slice(&response.decoded)
                    .map_err(|_| fail("research.dns", "Malformed HTTPS DNS response"))?;
                if data["Status"].as_u64() != Some(0) || data["TC"] == true {
                    return Err(fail("research.dns", "HTTPS resolution failed"));
                }
                for answer in data["Answer"].as_array().into_iter().flatten() {
                    if matches!(answer["type"].as_u64(), Some(1 | 28)) {
                        ips.push(
                            answer["data"]
                                .as_str()
                                .and_then(|text| text.parse().ok())
                                .ok_or_else(|| fail("research.dns", "Invalid DNS address"))?,
                        );
                    }
                }
            }
            ips.sort();
            ips.dedup();
            Ok(ips)
        } else {
            let mut ips = tokio::net::lookup_host((host, destinationPort(url)?))
                .await
                .map_err(|_| fail("research.dns", "Host resolution failed"))?
                .map(|socket| socket.ip())
                .collect::<Vec<_>>();
            ips.sort();
            ips.dedup();
            Ok(ips)
        }
    }
    async fn connect(&self, url: &Url, ip: IpAddr) -> Result<Stream> {
        let target = SocketAddr::new(ip, destinationPort(url)?);
        let mut stream = if self.egress.mode == EgressMode::RequiredProxy {
            let proxy = parseUrl(
                self.egress
                    .proxyEndpoint
                    .as_deref()
                    .expect("validated proxy"),
            )?;
            let mut stream = TcpStream::connect((
                proxy
                    .host_str()
                    .expect("proxy host")
                    .trim_matches(['[', ']']),
                proxy.port_or_known_default().ok_or_else(|| {
                    fail(
                        "research.proxyConfig",
                        "Expected an HTTP CONNECT proxy origin",
                    )
                })?,
            ))
            .await
            .map_err(|_| fail("research.proxy", "Required proxy connection failed"))?;
            let mut auth = String::new();
            if let Some(key) = &self.egress.proxySecretRef {
                let file = tokio::fs::File::open(&self.secrets[key])
                    .await
                    .map_err(|_| fail("research.credential", "Proxy credential is unavailable"))?;
                let mut bytes = Vec::new();
                file.take(8193).read_to_end(&mut bytes).await.map_err(|_| {
                    fail("research.credential", "Proxy credential could not be read")
                })?;
                if bytes.is_empty()
                    || bytes.len() > 8192
                    || !bytes.contains(&b':')
                    || bytes.iter().any(|byte| byte.is_ascii_control())
                {
                    return Err(fail(
                        "research.credential",
                        "Expected bounded user:password proxy credential",
                    ));
                }
                auth = format!(
                    "Proxy-Authorization: Basic {}\r\n",
                    base64::engine::general_purpose::STANDARD.encode(&bytes)
                );
            }
            let connect = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n{auth}\r\n");
            stream
                .write_all(connect.as_bytes())
                .await
                .map_err(|_| fail("research.proxy", "Proxy tunnel request failed"))?;
            let mut reply = Vec::new();
            while !reply.ends_with(b"\r\n\r\n") {
                if reply.len() >= 16384 {
                    return Err(fail(
                        "research.proxy",
                        "Proxy response headers exceed limit",
                    ));
                }
                reply.push(stream.read_u8().await.map_err(|_| {
                    fail("research.proxy", "Proxy tunnel response was interrupted")
                })?);
            }
            let line = std::str::from_utf8(&reply)
                .map_err(|_| fail("research.proxy", "Invalid proxy tunnel response"))?;
            if !matches!(
                line.split("\r\n")
                    .next()
                    // `split` always yields a first piece; the fallback is unreachable.
                    .unwrap_or("")
                    .split_whitespace()
                    .nth(1),
                Some("200")
            ) {
                return Err(fail("research.proxy", "Required proxy refused the tunnel"));
            }
            stream
        } else {
            TcpStream::connect(target)
                .await
                .map_err(|_| fail("research.connect", "Destination connection failed"))?
        };
        stream
            .flush()
            .await
            .map_err(|_| fail("research.connect", "Connection flush failed"))?;
        if url.scheme() == "https" {
            let name = ServerName::try_from(
                url.host_str()
                    .expect("host")
                    .trim_matches(['[', ']'])
                    .to_owned(),
            )
            .map_err(|_| fail("research.tls", "Invalid TLS server name"))?;
            Ok(Box::new(
                TlsConnector::from(self.tls.clone())
                    .connect(name, stream)
                    .await
                    .map_err(|_| fail("research.tls", "Destination TLS verification failed"))?,
            ))
        } else {
            Ok(Box::new(stream))
        }
    }
    async fn exchange(
        &self,
        url: &Url,
        ip: IpAddr,
        headers: HeaderMap,
        maxWire: usize,
        maxDecoded: usize,
        dispatch: Option<&dyn DispatchGuard>,
    ) -> Result<Response> {
        let stream = self.connect(url, ip).await?;
        let (mut sender, connection) = hyper::client::conn::http1::Builder::new()
            .max_buf_size(32768)
            .handshake(TokioIo::new(stream))
            .await
            .map_err(|_| fail("research.http", "HTTP handshake failed"))?;
        let task = tokio::spawn(async move {
            // Connection errors reach the caller through the request sender; this task has no one else to tell.
            let _ = connection.await;
        });
        struct Abort(tokio::task::JoinHandle<()>);
        impl Drop for Abort {
            fn drop(&mut self) {
                self.0.abort();
            }
        }
        let _guard = Abort(task);
        let mut request = Request::builder()
            .method("GET")
            .uri(&url[url::Position::BeforePath..]);
        request = request
            .header(
                "host",
                &url[url::Position::BeforeHost..url::Position::AfterPort],
            )
            .header("accept-encoding", "gzip, deflate")
            .header("user-agent", "Armillary/0.1 web-research")
            .header("connection", "close");
        let requestHeaders = request
            .headers_mut()
            .ok_or_else(|| fail("research.http", "Invalid HTTP request"))?;
        for (key, value) in &headers {
            if matches!(
                key.as_str(),
                "host"
                    | "proxy-authorization"
                    | "connection"
                    | "transfer-encoding"
                    | "content-length"
                    | "accept-encoding"
            ) {
                return Err(fail("research.headers", "Reserved transport header"));
            }
            requestHeaders.insert(key, value.clone());
        }
        let request = request
            .body(Empty::<Bytes>::new())
            .map_err(|_| fail("research.http", "Invalid HTTP request"))?;
        if let Some(dispatch) = dispatch {
            dispatch.beforeSend().await?;
        }
        let response = sender.send_request(request).await.map_err(|_| {
            fail(
                "research.httpUncertain",
                "Request was dispatched but no complete response is available",
            )
        })?;
        let status = response.status().as_u16();
        let headers = response.headers().clone();
        let mut body = response.into_body();
        let mut wire = Vec::new();
        while let Some(frame) = body.frame().await {
            let frame = frame
                .map_err(|_| fail("research.httpUncertain", "Response body was interrupted"))?;
            if let Ok(data) = frame.into_data() {
                if wire.len() + data.len() > maxWire {
                    return Err(fail(
                        "research.wireLimit",
                        "Response exceeds wire byte limit",
                    ));
                }
                wire.extend_from_slice(&data);
            }
        }
        let encoding = headers
            .get("content-encoding")
            .map(|value| {
                value
                    .to_str()
                    .map_err(|_| fail("research.encoding", "Invalid HTTP content encoding"))
            })
            .transpose()?
            // RFC 9110: a response without Content-Encoding is in the identity encoding.
            .unwrap_or("identity");
        let decoded = decode(&wire, encoding, maxDecoded)?;
        Ok(Response {
            status,
            headers,
            wire,
            decoded,
            addresses: vec![ip],
        })
    }
}
async fn tcpDns(endpoint: SocketAddr, host: &str) -> Result<Vec<IpAddr>> {
    use hickory_proto::{
        op::{Message, MessageType, Query, ResponseCode},
        rr::{Name, RData, RecordType},
    };
    use std::sync::atomic::{AtomicU16, Ordering};
    static ID: AtomicU16 = AtomicU16::new(1);
    let name = Name::from_ascii(host).map_err(|_| fail("research.dns", "Invalid DNS hostname"))?;
    let mut ips = Vec::new();
    for recordType in [RecordType::A, RecordType::AAAA] {
        let query = Query::query(name.clone(), recordType);
        let id = ID.fetch_add(1, Ordering::Relaxed);
        let mut message = Message::new();
        message
            .set_id(id)
            .set_recursion_desired(true)
            .add_query(query.clone());
        let bytes = message
            .to_vec()
            .map_err(|_| fail("research.dns", "Cannot encode DNS question"))?;
        let mut stream = TcpStream::connect(endpoint)
            .await
            .map_err(|_| fail("research.dns", "Internal DNS connection failed"))?;
        stream
            .write_u16(bytes.len() as u16)
            .await
            .map_err(|_| fail("research.dns", "DNS request failed"))?;
        stream
            .write_all(&bytes)
            .await
            .map_err(|_| fail("research.dns", "DNS request failed"))?;
        let length = stream
            .read_u16()
            .await
            .map_err(|_| fail("research.dns", "DNS response was interrupted"))?;
        if !(12..=32768).contains(&length) {
            return Err(fail("research.dns", "DNS response size is invalid"));
        }
        let mut bytes = vec![0; length as usize];
        stream
            .read_exact(&mut bytes)
            .await
            .map_err(|_| fail("research.dns", "DNS response was interrupted"))?;
        let response = Message::from_vec(&bytes)
            .map_err(|_| fail("research.dns", "Malformed DNS response"))?;
        if response.id() != id
            || response.message_type() != MessageType::Response
            || response.op_code() != message.op_code()
            || response.queries() != [query]
            || response.truncated()
            || response.response_code() != ResponseCode::NoError
        {
            return Err(fail(
                "research.dns",
                "DNS response does not confirm the requested lookup",
            ));
        }
        for record in response.answers() {
            match record.data() {
                Some(RData::A(address)) => ips.push(IpAddr::V4(address.0)),
                Some(RData::AAAA(address)) => ips.push(IpAddr::V6(address.0)),
                _ => {}
            }
        }
        if ips.len() > 64 {
            return Err(fail("research.dns", "DNS answer exceeds address limit"));
        }
    }
    ips.sort();
    ips.dedup();
    Ok(ips)
}

fn decode(wire: &[u8], encoding: &str, limit: usize) -> Result<Vec<u8>> {
    use std::io::Read;
    let reader: Box<dyn Read + '_> = match encoding.trim() {
        "" | "identity" => Box::new(wire),
        "gzip" => Box::new(flate2::read::MultiGzDecoder::new(wire)),
        "deflate" => Box::new(flate2::read::ZlibDecoder::new(wire)),
        _ => {
            return Err(fail(
                "research.encoding",
                "Unsupported HTTP content encoding",
            ));
        }
    };
    let mut decoded = Vec::new();
    reader
        .take(limit as u64 + 1)
        .read_to_end(&mut decoded)
        .map_err(|_| fail("research.encoding", "Invalid encoded response"))?;
    if decoded.len() > limit {
        return Err(fail(
            "research.decodedLimit",
            "Response exceeds decompressed byte limit",
        ));
    }
    Ok(decoded)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;
    fn scope() -> Scope {
        Scope {
            publicWeb: true,
            allowedOrigins: vec![],
            allowedPorts: vec![80, 443],
            maxWireBytes: 1024,
            maxDecodedBytes: 2048,
            timeoutMs: 1000,
        }
    }
    fn direct() -> Network {
        Network::new(
            Egress {
                mode: EgressMode::Direct,
                proxyEndpoint: None,
                proxySecretRef: None,
                resolver: None,
            },
            BTreeMap::new(),
        )
        .unwrap()
    }
    async fn head(stream: &mut TcpStream) -> String {
        let mut bytes = Vec::new();
        while !bytes.ends_with(b"\r\n\r\n") {
            bytes.push(stream.read_u8().await.unwrap());
        }
        String::from_utf8(bytes).unwrap()
    }
    #[test]
    fn deniesNonpublicAddressesAndMixedDnsAnswers() {
        for ip in [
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
            assert!(!publicAddress(ip.parse().unwrap()), "{ip}");
        }
        let url = parseUrl("https://example.com/").unwrap();
        assert!(
            scope()
                .validateAddresses(
                    &url,
                    &["1.1.1.1".parse().unwrap(), "10.0.0.1".parse().unwrap()]
                )
                .is_err()
        );
        for ip in ["1.1.1.1", "8.8.8.8", "2606:4700:4700::1111"] {
            assert!(publicAddress(ip.parse().unwrap()));
        }
        assert!(scope().validateAddresses(&url, &[]).is_err());
    }
    #[test]
    fn urlAndDecompressionLimits() {
        for url in [
            "file:///etc/passwd",
            "http://user:secret@example.com/",
            "https://example.com/#fragment",
            "http://example.com/\r\nX:bad",
        ] {
            assert!(parseUrl(url).is_err());
        }
        assert!(!publicAddress(
            parseUrl("http://2130706433/")
                .unwrap()
                .host_str()
                .unwrap()
                .parse()
                .unwrap()
        ));
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
        std::io::Write::write_all(&mut encoder, &vec![b'a'; 8192]).unwrap();
        assert_eq!(
            decode(&encoder.finish().unwrap(), "gzip", 2048)
                .unwrap_err()
                .code,
            "research.decodedLimit"
        );
        assert_eq!(
            decode(b"bad", "br", 2048).unwrap_err().code,
            "research.encoding"
        );
    }
    #[tokio::test]
    async fn internalTcpDnsIsBoundedAndRejectsMismatchedResponses() {
        use hickory_proto::{
            op::{Message, MessageType},
            rr::{RData, Record, RecordType, rdata::A},
        };
        for mismatch in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                for _ in 0..if mismatch { 1 } else { 2 } {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let length = socket.read_u16().await.unwrap();
                    let mut bytes = vec![0; length as usize];
                    socket.read_exact(&mut bytes).await.unwrap();
                    let request = Message::from_vec(&bytes).unwrap();
                    let mut response = Message::new();
                    response
                        .set_id(if mismatch {
                            request.id().wrapping_add(1)
                        } else {
                            request.id()
                        })
                        .set_message_type(MessageType::Response)
                        .add_queries(request.queries().iter().cloned());
                    if request.queries()[0].query_type() == RecordType::A {
                        response.add_answer(Record::from_rdata(
                            request.queries()[0].name().clone(),
                            60,
                            RData::A(A::new(1, 1, 1, 1)),
                        ));
                    }
                    let bytes = response.to_vec().unwrap();
                    socket.write_u16(bytes.len() as u16).await.unwrap();
                    socket.write_all(&bytes).await.unwrap();
                }
            });
            let result = tcpDns(endpoint, "example.com").await;
            if mismatch {
                assert_eq!(result.unwrap_err().code, "research.dns");
            } else {
                assert_eq!(result.unwrap(), vec!["1.1.1.1".parse::<IpAddr>().unwrap()]);
            }
            server.await.unwrap();
        }
        assert!(
            Network::new(
                Egress {
                    mode: EgressMode::Direct,
                    proxyEndpoint: None,
                    proxySecretRef: None,
                    resolver: Some(Resolver::Tcp {
                        endpoint: "8.8.8.8:53".parse().unwrap()
                    })
                },
                BTreeMap::new()
            )
            .is_err()
        );
    }
    #[tokio::test]
    async fn proxyConnectUsesValidatedIpAndOriginHost() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let connect = head(&mut socket).await;
            assert!(connect.starts_with("CONNECT 1.1.1.1:80 HTTP/1.1\r\n"));
            socket
                .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
                .await
                .unwrap();
            let request = head(&mut socket).await;
            assert!(request.to_ascii_lowercase().contains("host: 1.1.1.1\r\n"));
            assert!(!request.to_ascii_lowercase().contains("proxy-authorization"));
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                .await
                .unwrap();
        });
        let network = Network::new(
            Egress {
                mode: EgressMode::RequiredProxy,
                proxyEndpoint: Some(endpoint),
                proxySecretRef: None,
                resolver: None,
            },
            BTreeMap::new(),
        )
        .unwrap();
        let response = network
            .get(
                &parseUrl("http://1.1.1.1/path?q=hello").unwrap(),
                &scope(),
                HeaderMap::new(),
                &CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(response.decoded, b"ok");
        server.await.unwrap();
    }
    #[tokio::test]
    async fn proxyFailureNeverContactsDestinationDirectly() {
        let destination = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxyEndpoint = format!("http://{}", proxy.local_addr().unwrap());
        drop(proxy);
        let url = parseUrl(&format!("http://{}/", destination.local_addr().unwrap())).unwrap();
        let mut scope = scope();
        scope.allowedPorts = vec![url.port().unwrap()];
        scope.allowedOrigins = vec![url.origin().ascii_serialization()];
        let network = Network::new(
            Egress {
                mode: EgressMode::RequiredProxy,
                proxyEndpoint: Some(proxyEndpoint),
                proxySecretRef: None,
                resolver: None,
            },
            BTreeMap::new(),
        )
        .unwrap();
        assert_eq!(
            network
                .get(&url, &scope, HeaderMap::new(), &CancellationToken::new())
                .await
                .err()
                .unwrap()
                .code,
            "research.proxy"
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(50), destination.accept())
                .await
                .is_err()
        );
    }
    #[tokio::test]
    async fn privateTargetRejectedBeforeConnectionAndCancelClosesSocket() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = parseUrl(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
        let mut scope = scope();
        scope.allowedPorts = vec![url.port().unwrap()];
        assert_eq!(
            direct()
                .get(&url, &scope, HeaderMap::new(), &CancellationToken::new())
                .await
                .err()
                .unwrap()
                .code,
            "research.destination"
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(50), listener.accept())
                .await
                .is_err()
        );
        scope.allowedOrigins = vec![url.origin().ascii_serialization()];
        let cancel = CancellationToken::new();
        let trigger = cancel.clone();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            head(&mut socket).await;
            trigger.cancel();
            let mut byte = [0];
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(1), socket.read(&mut byte))
                    .await
                    .unwrap()
                    .unwrap(),
                0
            );
        });
        assert_eq!(
            direct()
                .get(&url, &scope, HeaderMap::new(), &cancel)
                .await
                .err()
                .unwrap()
                .code,
            "research.cancelled"
        );
        server.await.unwrap();
    }
    #[tokio::test]
    async fn bodyLimitAndNoAutomaticRedirect() {
        for (body, expected) in [
            (vec![b'a'; 2048], Some("research.wireLimit")),
            (b"redirect".to_vec(), None),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = parseUrl(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
            let mut scope = scope();
            scope.allowedPorts = vec![url.port().unwrap()];
            scope.allowedOrigins = vec![url.origin().ascii_serialization()];
            let server = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                head(&mut socket).await;
                socket.write_all(format!("HTTP/1.1 302 Found\r\nLocation: http://169.254.169.254/\r\nContent-Length: {}\r\n\r\n",body.len()).as_bytes()).await.unwrap();
                socket.write_all(&body).await.unwrap();
            });
            let result = direct()
                .get(&url, &scope, HeaderMap::new(), &CancellationToken::new())
                .await;
            if let Some(code) = expected {
                assert_eq!(result.err().unwrap().code, code);
            } else {
                assert_eq!(result.unwrap().status, 302);
            }
            server.await.unwrap();
        }
    }
}
