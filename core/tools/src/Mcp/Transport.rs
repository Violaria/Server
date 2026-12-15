use super::{Config::*, Headers};
use crate::Process::ProcessGroup;
use ArmillaryServerPorts::Result;
use futures_util::{Stream, StreamExt};
use reqwest::{
    Client, Response, Url,
    header::{HeaderMap, HeaderValue},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::PathBuf, pin::Pin, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
};

type BytesStream = Pin<Box<dyn Stream<Item = std::result::Result<Vec<u8>, reqwest::Error>> + Send>>;
/// Owns its process group; dropping a cancelled request cannot leave a reusable
/// half-read stream or an orphaned subprocess behind.
pub(super) struct Process {
    Input: ChildStdin,
    Output: BufReader<ChildStdout>,
    Modern: bool,
    // Dropped in this order: the group and all its descendants, then the child handle.
    _Group: ProcessGroup,
    _Child: Child,
}
pub(super) struct Http {
    Client: Client,
    Endpoint: Url,
    Credentials: HeaderMap,
    Revision: String,
    Session: Option<HeaderValue>,
}
impl Drop for Http {
    fn drop(&mut self) {
        // A cancelled future may bypass ordinary close. DELETE is cleanup only;
        // it never retries an invocation or asserts that an effect was undone.
        if let Some(Session) = self.Session.take()
            && let Ok(Handle) = tokio::runtime::Handle::try_current()
        {
            let Request = self
                .Client
                .delete(self.Endpoint.clone())
                .headers(self.Credentials.clone())
                .header("MCP-Session-Id", Session)
                .header("MCP-Protocol-Version", &self.Revision)
                .timeout(Duration::from_secs(2));
            Handle.spawn(async move {
                // Drop path: ending the server session is a courtesy with no caller left to hear its result.
                if Request.send().await.is_err() {
                    eprintln!("MCP connection close failed");
                }
            });
        }
    }
}
pub(super) enum Transport {
    Stdio(Process),
    Http(Http),
}
impl Transport {
    pub async fn Open(Config: &McpConfig, Secrets: &BTreeMap<String, PathBuf>) -> Result<Self> {
        Config.VerifyFiles()?;
        match &Config.Transport {
            McpTransport::Stdio {
                Program,
                Directory,
                Arguments,
                Environment,
                SecretEnvironment,
                ..
            } => {
                let mut Command = Command::new(&Program.Path);
                Command
                    .args(Arguments)
                    .current_dir(Directory)
                    .env_clear()
                    .env("PATH", "/usr/bin:/bin")
                    .env("LANG", "C.UTF-8")
                    .envs(Environment)
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::null())
                    .kill_on_drop(true)
                    .process_group(0);
                for (Name, Key) in SecretEnvironment {
                    Command.env(Name, Secret(Key, Secrets).await?);
                }
                let mut Child = Command
                    .spawn()
                    .map_err(|_| Fault("Mcp.Transport", "MCP subprocess could not start"))?;
                let Group = ProcessGroup::Of(&Child)
                    .ok_or_else(|| Fault("Mcp.Transport", "MCP subprocess has no process ID"))?;
                let Input = Child.stdin.take().expect("piped stdin");
                let Output = BufReader::new(Child.stdout.take().expect("piped stdout"));
                Ok(Self::Stdio(Process {
                    Input,
                    Output,
                    Modern: Config.ProtocolVersion == ModernVersion,
                    _Group: Group,
                    _Child: Child,
                }))
            }
            McpTransport::StreamableHttp {
                Endpoint,
                HeaderSecrets,
                Enterprise,
            } => {
                let Endpoint = EndpointUrl(Endpoint)?;
                let mut Builder = Client::builder()
                    .redirect(reqwest::redirect::Policy::none())
                    .retry(reqwest::retry::never())
                    .connect_timeout(Duration::from_secs(10));
                if Endpoint.host_str().is_some_and(|Host| {
                    Host == "localhost"
                        || Host
                            .trim_matches(['[', ']'])
                            .parse::<std::net::IpAddr>()
                            .is_ok_and(|Ip| Ip.is_loopback())
                }) {
                    Builder = Builder.no_proxy();
                }
                let Client = Builder
                    .build()
                    .map_err(|_| Fault("Mcp.Config", "MCP HTTP client could not initialize"))?;
                let mut Credentials = HeaderMap::new();
                for (Name, Key) in HeaderSecrets {
                    let mut Value = HeaderValue::from_str(&Secret(Key, Secrets).await?)
                        .map_err(|_| Fault("Mcp.Secret", "Invalid MCP credential header value"))?;
                    Value.set_sensitive(true);
                    Credentials.insert(
                        reqwest::header::HeaderName::from_bytes(Name.as_bytes()).map_err(|_| {
                            Fault("Mcp.Config", "Invalid MCP credential header name")
                        })?,
                        Value,
                    );
                }
                if let Some(Identity) = Enterprise {
                    let Token = Identity.AccessToken(&Endpoint, Secrets).await?;
                    let mut Value = HeaderValue::from_str(&format!("Bearer {Token}"))
                        .map_err(|_| Fault("Mcp.Identity", "Invalid access token"))?;
                    Value.set_sensitive(true);
                    Credentials.insert(reqwest::header::AUTHORIZATION, Value);
                }
                Ok(Self::Http(Http {
                    Client,
                    Endpoint,
                    Credentials,
                    Revision: Config.ProtocolVersion.clone(),
                    Session: None,
                }))
            }
        }
    }
    pub async fn Exchange(&mut self, Message: &Value, Extra: HeaderMap) -> Result<Value> {
        let Id = &Message["id"];
        match self {
            Self::Stdio(Process) => {
                Write(&mut Process.Input, Message).await?;
                for _ in 0..64 {
                    let mut Bytes = Vec::new();
                    (&mut Process.Output)
                        .take(MaxMessage as u64 + 1)
                        .read_until(b'\n', &mut Bytes)
                        .await
                        .map_err(|_| Unavailable())?;
                    if Bytes.len() > MaxMessage {
                        return Err(Fault("Mcp.Limit", "MCP message exceeds its limit"));
                    }
                    if Bytes.is_empty() || Bytes.last() != Some(&b'\n') {
                        return Err(Unavailable());
                    }
                    let Value = Parse(&Bytes)?;
                    if let Some(Response) = ServerRequest(&Value, Process.Modern)? {
                        Write(&mut Process.Input, &Response).await?;
                    } else if let Some(Reply) = Classify(Value, Id)? {
                        return Ok(Reply);
                    }
                }
                Err(Fault("Mcp.Limit", "Too many MCP notifications"))
            }
            Self::Http(Http) => Http.Exchange(Message, Extra).await,
        }
    }
    pub async fn Notify(&mut self, Message: &Value) -> Result<()> {
        match self {
            Self::Stdio(Process) => Write(&mut Process.Input, Message).await,
            Self::Http(Http) => {
                let Response = Http
                    .Request(Message, HeaderMap::new())
                    .send()
                    .await
                    .map_err(|_| Unavailable())?;
                if Response.status() != reqwest::StatusCode::ACCEPTED {
                    return Err(Fault("Mcp.Protocol", "MCP notification was not accepted"));
                }
                Ok(())
            }
        }
    }
}
impl Http {
    async fn Incoming(&mut self, Value: Value, Id: &Value) -> Result<Option<Value>> {
        if let Some(Reply) = ServerRequest(&Value, self.Revision == ModernVersion)? {
            let Response = self
                .Request(&Reply, HeaderMap::new())
                .send()
                .await
                .map_err(|_| Unavailable())?;
            if Response.status() != reqwest::StatusCode::ACCEPTED {
                return Err(Fault(
                    "Mcp.Protocol",
                    "MCP server did not accept a client response",
                ));
            }
            Ok(None)
        } else {
            Classify(Value, Id)
        }
    }
    fn Request(&self, Message: &Value, Extra: HeaderMap) -> reqwest::RequestBuilder {
        let mut Request = self
            .Client
            .post(self.Endpoint.clone())
            .headers(self.Credentials.clone())
            .headers(Extra)
            .header("Accept", "application/json, text/event-stream")
            .header("MCP-Protocol-Version", &self.Revision)
            .json(Message);
        if let Some(Session) = &self.Session {
            Request = Request.header("MCP-Session-Id", Session);
        }
        if self.Revision == ModernVersion {
            if let Some(Method) = Message["method"].as_str() {
                Request = Request.header("Mcp-Method", Method);
            }
            if let Some(Name) = Message
                .pointer("/params/name")
                .or_else(|| Message.pointer("/params/uri"))
                .and_then(Value::as_str)
                && let Ok(Value) = Headers::Encoded(Name)
            {
                Request = Request.header("Mcp-Name", Value);
            }
        }
        Request
    }
    async fn Exchange(&mut self, Message: &Value, Extra: HeaderMap) -> Result<Value> {
        let Response = self
            .Request(Message, Extra)
            .send()
            .await
            .map_err(|_| Unavailable())?;
        Success(&Response)?;
        if Message["method"] == "initialize" {
            if let Some(Session) = Response.headers().get("MCP-Session-Id") {
                if Session.is_empty()
                    || Session.len() > 1024
                    || !Session
                        .as_bytes()
                        .iter()
                        .all(|Byte| (33..=126).contains(Byte))
                {
                    return Err(Fault("Mcp.Protocol", "Invalid MCP session header"));
                }
                let mut Session = Session.clone();
                Session.set_sensitive(true);
                self.Session = Some(Session);
            }
        } else if self.Revision == ModernVersion
            && Response.headers().contains_key("MCP-Session-Id")
        {
            return Err(Fault(
                "Mcp.Protocol",
                "Modern MCP cannot use legacy sessions",
            ));
        }
        if MediaType(&Response).eq_ignore_ascii_case("application/json") {
            let Value = Parse(&LimitedBody(Response).await?)?;
            Classify(Value, &Message["id"])?
                .ok_or_else(|| Fault("Mcp.Protocol", "MCP HTTP response has no matching result"))
        } else {
            RequireType(&Response, "text/event-stream")?;
            let mut Events = Sse::New(Response);
            for _ in 0..64 {
                let Event = Events.Next().await?;
                if Event.Kind == "message"
                    && let Some(Reply) = self
                        .Incoming(Parse(Event.Data.as_bytes())?, &Message["id"])
                        .await?
                {
                    return Ok(Reply);
                }
            }
            Err(Fault("Mcp.Limit", "Too many MCP SSE notifications"))
        }
    }
}
fn Unavailable() -> ArmillaryServerPorts::Fault {
    Fault("Mcp.Transport", "MCP transport disconnected or failed")
}
fn Success(Response: &Response) -> Result<()> {
    if Response.status().is_success() {
        Ok(())
    } else {
        Err(match Response.status().as_u16() {
            401 | 403 => Fault("Mcp.Transport", "MCP authentication failed"),
            404 => Fault("Mcp.Transport", "MCP endpoint or session is unavailable"),
            _ => Unavailable(),
        })
    }
}
fn MediaType(Response: &Response) -> &str {
    Response
        .headers()
        .get("Content-Type")
        .and_then(|Value| Value.to_str().ok())
        // A response without a readable Content-Type has no media type and matches none.
        .unwrap_or("")
        .split(';')
        .next()
        // `split` always yields a first piece; the fallback is unreachable.
        .unwrap_or("")
        .trim()
}
fn RequireType(Response: &Response, Expected: &str) -> Result<()> {
    if MediaType(Response).eq_ignore_ascii_case(Expected) {
        Ok(())
    } else {
        Err(Fault("Mcp.Protocol", "Unexpected MCP response media type"))
    }
}
async fn Write(Input: &mut ChildStdin, Value: &Value) -> Result<()> {
    let mut Bytes = serde_json::to_vec(Value)
        .map_err(|_| Fault("Mcp.Protocol", "Cannot encode MCP message"))?;
    if Bytes.len() >= MaxMessage {
        return Err(Fault("Mcp.Limit", "MCP message exceeds its limit"));
    }
    Bytes.push(b'\n');
    Input.write_all(&Bytes).await.map_err(|_| Unavailable())?;
    Input.flush().await.map_err(|_| Unavailable())
}
fn Parse(Bytes: &[u8]) -> Result<Value> {
    serde_json::from_slice(Bytes).map_err(|_| Fault("Mcp.Protocol", "Malformed MCP JSON message"))
}
fn ServerRequest(Value: &Value, Modern: bool) -> Result<Option<Value>> {
    if Value.get("method").is_none() || Value.get("id").is_none() {
        return Ok(None);
    }
    if Modern
        || Value["jsonrpc"] != "2.0"
        || !Value["method"].is_string()
        || !(Value["id"].is_string() || Value["id"].is_i64())
        || Value.get("result").is_some()
        || Value.get("error").is_some()
    {
        return Err(Fault(
            "Mcp.Protocol",
            "Invalid or unsupported MCP server request",
        ));
    }
    Ok(Some(if Value["method"] == "ping" {
        json!({"jsonrpc":"2.0","id":Value["id"],"result":{}})
    } else {
        json!({"jsonrpc":"2.0","id":Value["id"],"error":{"code":-32601,"message":"Client capability is not enabled"}})
    }))
}
fn Classify(Value: Value, Id: &Value) -> Result<Option<Value>> {
    if !Value.is_object() || Value["jsonrpc"] != "2.0" {
        return Err(Fault("Mcp.Protocol", "Invalid MCP JSON-RPC envelope"));
    }
    if Value.get("method").is_some() {
        if Value.get("id").is_some() {
            return Err(Fault("Mcp.Protocol", "MCP server requests are not enabled"));
        }
        if !Value["method"].is_string()
            || Value.get("result").is_some()
            || Value.get("error").is_some()
        {
            return Err(Fault("Mcp.Protocol", "Invalid MCP notification"));
        }
        return Ok(None);
    }
    if Value.get("id") != Some(Id) || Value.get("result").is_some() == Value.get("error").is_some()
    {
        return Err(Fault(
            "Mcp.Protocol",
            "MCP response ID or result envelope does not match",
        ));
    }
    if Value.get("error").is_some() {
        return Err(Fault(
            "Mcp.RemoteError",
            "MCP server returned a JSON-RPC error",
        ));
    }
    Ok(Some(Value["result"].clone()))
}
pub(super) async fn LimitedBody(Response: Response) -> Result<Vec<u8>> {
    if Response
        .content_length()
        .is_some_and(|Length| Length > MaxMessage as u64)
    {
        return Err(Fault("Mcp.Limit", "MCP response exceeds its limit"));
    }
    let mut Bytes = Vec::new();
    let mut Stream = Response.bytes_stream();
    while let Some(Chunk) = Stream.next().await {
        let Chunk = Chunk.map_err(|_| Unavailable())?;
        if Bytes.len() + Chunk.len() > MaxMessage {
            return Err(Fault("Mcp.Limit", "MCP response exceeds its limit"));
        }
        Bytes.extend_from_slice(&Chunk);
    }
    Ok(Bytes)
}
struct Event {
    Kind: String,
    Data: String,
}
struct Sse {
    Stream: BytesStream,
    Buffer: Vec<u8>,
    Used: usize,
    SkipLf: bool,
    FirstLine: bool,
}
impl Sse {
    fn New(Response: Response) -> Self {
        Self {
            Stream: Box::pin(
                Response
                    .bytes_stream()
                    .map(|Chunk| Chunk.map(|Bytes| Bytes.to_vec())),
            ),
            Buffer: vec![],
            Used: 0,
            SkipLf: false,
            FirstLine: true,
        }
    }
    async fn Line(&mut self) -> Result<String> {
        loop {
            if self.SkipLf && !self.Buffer.is_empty() {
                if self.Buffer[0] == b'\n' {
                    self.Buffer.remove(0);
                }
                self.SkipLf = false;
            }
            if let Some(Index) = self
                .Buffer
                .iter()
                .position(|Buffer| *Buffer == b'\n' || *Buffer == b'\r')
            {
                let mut Line: Vec<_> = self.Buffer.drain(..=Index).collect();
                self.SkipLf = Line.pop() == Some(b'\r');
                let mut Line = String::from_utf8(Line)
                    .map_err(|_| Fault("Mcp.Protocol", "MCP SSE is not UTF-8"))?;
                if self.FirstLine {
                    self.FirstLine = false;
                    if Line.starts_with('\u{feff}') {
                        Line.remove(0);
                    }
                }
                return Ok(Line);
            }
            let Chunk = self
                .Stream
                .next()
                .await
                .ok_or_else(Unavailable)?
                .map_err(|_| Unavailable())?;
            self.Used += Chunk.len();
            if self.Buffer.len() + Chunk.len() > 2 * MaxMessage || self.Used > 8 * MaxMessage {
                return Err(Fault("Mcp.Limit", "MCP SSE exceeds its limit"));
            }
            self.Buffer.extend_from_slice(&Chunk);
        }
    }
    async fn Next(&mut self) -> Result<Event> {
        let mut Kind = "message".to_owned();
        let mut Data = String::new();
        let mut Size = 0;
        loop {
            let Line = self.Line().await?;
            Size += Line.len();
            if Size > MaxMessage {
                return Err(Fault("Mcp.Limit", "MCP SSE event exceeds its limit"));
            }
            if Line.is_empty() {
                if Data.is_empty() {
                    continue;
                }
                Data.pop();
                return Ok(Event { Kind, Data });
            }
            if Line.starts_with(':') {
                continue;
            }
            // SSE: a line without a colon is a field name with an empty value.
            let (Key, Value) = Line.split_once(':').unwrap_or((&Line, ""));
            // SSE: one leading space is a separator, not part of the value.
            let Value = Value.strip_prefix(' ').unwrap_or(Value);
            match Key {
                "event" => Kind = Value.into(),
                "data" => {
                    Data.push_str(Value);
                    Data.push('\n');
                }
                _ => {}
            }
        }
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[tokio::test]
    async fn FragmentedUtf8CommentsAndMultilineSseAreBounded() {
        let Text = ": keepalive\r\n\r\nevent: message\r\ndata: 星\r\ndata: 月\r\n\r\n";
        let Chunks: Vec<_> = Text.as_bytes().iter().map(|Byte| Ok(vec![*Byte])).collect();
        let mut Sse = Sse {
            Stream: Box::pin(futures_util::stream::iter(Chunks)),
            Buffer: vec![],
            Used: 0,
            SkipLf: false,
            FirstLine: true,
        };
        let Event = Sse.Next().await.unwrap();
        assert_eq!(Event.Kind, "message");
        assert_eq!(Event.Data, "星\n月");
        let Chunks: Vec<_> = "\u{feff}data: bare CR\r\r"
            .as_bytes()
            .iter()
            .map(|Byte| Ok(vec![*Byte]))
            .collect();
        let mut Bare = Sse {
            Stream: Box::pin(futures_util::stream::iter(Chunks)),
            Buffer: vec![],
            Used: 0,
            SkipLf: false,
            FirstLine: true,
        };
        assert_eq!(Bare.Next().await.unwrap().Data, "bare CR");
        let mut Sse = Sse {
            Stream: Box::pin(futures_util::stream::iter(vec![Ok(vec![
                b':';
                MaxMessage + 1
            ])])),
            Buffer: vec![],
            Used: 0,
            SkipLf: false,
            FirstLine: true,
        };
        assert!(Sse.Next().await.is_err());
    }
    #[test]
    fn SessionPingAndUnsupportedRequestsNeverGrantCapabilities() {
        assert_eq!(
            ServerRequest(
                &json!({"jsonrpc":"2.0","id":"server","method":"ping"}),
                false
            )
            .unwrap()
            .unwrap()["result"],
            json!({})
        );
        assert_eq!(
            ServerRequest(
                &json!({"jsonrpc":"2.0","id":"server","method":"sampling/createMessage"}),
                false
            )
            .unwrap()
            .unwrap()["error"]["code"],
            -32601
        );
        assert!(
            ServerRequest(
                &json!({"jsonrpc":"2.0","id":"server","method":"ping"}),
                true
            )
            .is_err()
        );
    }
}
