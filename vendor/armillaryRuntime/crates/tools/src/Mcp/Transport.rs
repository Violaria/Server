use super::{Config::*, Headers};
use crate::Process::ProcessGroup;
use ArmillaryCore::Result;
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
    input: ChildStdin,
    output: BufReader<ChildStdout>,
    modern: bool,
    // Dropped in this order: the group and all its descendants, then the child handle.
    _group: ProcessGroup,
    _child: Child,
}
pub(super) struct Http {
    client: Client,
    endpoint: Url,
    credentials: HeaderMap,
    revision: String,
    session: Option<HeaderValue>,
}
impl Drop for Http {
    fn drop(&mut self) {
        // A cancelled future may bypass ordinary close. DELETE is cleanup only;
        // it never retries an invocation or asserts that an effect was undone.
        if let Some(session) = self.session.take()
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            let request = self
                .client
                .delete(self.endpoint.clone())
                .headers(self.credentials.clone())
                .header("MCP-Session-Id", session)
                .header("MCP-Protocol-Version", &self.revision)
                .timeout(Duration::from_secs(2));
            handle.spawn(async move {
                // Drop path: ending the server session is a courtesy with no caller left to hear its result.
                let _ = request.send().await;
            });
        }
    }
}
pub(super) enum Transport {
    Stdio(Process),
    Http(Http),
}
impl Transport {
    pub async fn open(config: &McpConfig, secrets: &BTreeMap<String, PathBuf>) -> Result<Self> {
        config.verifyFiles()?;
        match &config.transport {
            McpTransport::Stdio {
                program,
                directory,
                arguments,
                environment,
                secretEnvironment,
                ..
            } => {
                let mut command = Command::new(&program.path);
                command
                    .args(arguments)
                    .current_dir(directory)
                    .env_clear()
                    .env("PATH", "/usr/bin:/bin")
                    .env("LANG", "C.UTF-8")
                    .envs(environment)
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::null())
                    .kill_on_drop(true)
                    .process_group(0);
                for (name, key) in secretEnvironment {
                    command.env(name, secret(key, secrets).await?);
                }
                let mut child = command
                    .spawn()
                    .map_err(|_| fault("mcp.transport", "MCP subprocess could not start"))?;
                let group = ProcessGroup::of(&child)
                    .ok_or_else(|| fault("mcp.transport", "MCP subprocess has no process ID"))?;
                let input = child.stdin.take().expect("piped stdin");
                let output = BufReader::new(child.stdout.take().expect("piped stdout"));
                Ok(Self::Stdio(Process {
                    input,
                    output,
                    modern: config.protocolVersion == MODERN,
                    _group: group,
                    _child: child,
                }))
            }
            McpTransport::StreamableHttp {
                endpoint,
                headerSecrets,
                enterprise,
            } => {
                let endpoint = endpointUrl(endpoint)?;
                let mut builder = Client::builder()
                    .redirect(reqwest::redirect::Policy::none())
                    .retry(reqwest::retry::never())
                    .connect_timeout(Duration::from_secs(10));
                if endpoint.host_str().is_some_and(|host| {
                    host == "localhost"
                        || host
                            .trim_matches(['[', ']'])
                            .parse::<std::net::IpAddr>()
                            .is_ok_and(|ip| ip.is_loopback())
                }) {
                    builder = builder.no_proxy();
                }
                let client = builder
                    .build()
                    .map_err(|_| fault("mcp.config", "MCP HTTP client could not initialize"))?;
                let mut credentials = HeaderMap::new();
                for (name, key) in headerSecrets {
                    let mut value = HeaderValue::from_str(&secret(key, secrets).await?)
                        .map_err(|_| fault("mcp.secret", "Invalid MCP credential header value"))?;
                    value.set_sensitive(true);
                    credentials.insert(
                        reqwest::header::HeaderName::from_bytes(name.as_bytes()).map_err(|_| {
                            fault("mcp.config", "Invalid MCP credential header name")
                        })?,
                        value,
                    );
                }
                if let Some(identity) = enterprise {
                    let token = identity.accessToken(&endpoint, secrets).await?;
                    let mut value = HeaderValue::from_str(&format!("Bearer {token}"))
                        .map_err(|_| fault("mcp.identity", "Invalid access token"))?;
                    value.set_sensitive(true);
                    credentials.insert(reqwest::header::AUTHORIZATION, value);
                }
                Ok(Self::Http(Http {
                    client,
                    endpoint,
                    credentials,
                    revision: config.protocolVersion.clone(),
                    session: None,
                }))
            }
        }
    }
    pub async fn exchange(&mut self, message: &Value, extra: HeaderMap) -> Result<Value> {
        let id = &message["id"];
        match self {
            Self::Stdio(process) => {
                write(&mut process.input, message).await?;
                for _ in 0..64 {
                    let mut bytes = Vec::new();
                    (&mut process.output)
                        .take(MAX_MESSAGE as u64 + 1)
                        .read_until(b'\n', &mut bytes)
                        .await
                        .map_err(|_| unavailable())?;
                    if bytes.len() > MAX_MESSAGE {
                        return Err(fault("mcp.limit", "MCP message exceeds its limit"));
                    }
                    if bytes.is_empty() || bytes.last() != Some(&b'\n') {
                        return Err(unavailable());
                    }
                    let value = parse(&bytes)?;
                    if let Some(response) = serverRequest(&value, process.modern)? {
                        write(&mut process.input, &response).await?;
                    } else if let Some(reply) = classify(value, id)? {
                        return Ok(reply);
                    }
                }
                Err(fault("mcp.limit", "Too many MCP notifications"))
            }
            Self::Http(http) => http.exchange(message, extra).await,
        }
    }
    pub async fn notify(&mut self, message: &Value) -> Result<()> {
        match self {
            Self::Stdio(process) => write(&mut process.input, message).await,
            Self::Http(http) => {
                let response = http
                    .request(message, HeaderMap::new())
                    .send()
                    .await
                    .map_err(|_| unavailable())?;
                if response.status() != reqwest::StatusCode::ACCEPTED {
                    return Err(fault("mcp.protocol", "MCP notification was not accepted"));
                }
                Ok(())
            }
        }
    }
}
impl Http {
    async fn incoming(&mut self, value: Value, id: &Value) -> Result<Option<Value>> {
        if let Some(reply) = serverRequest(&value, self.revision == MODERN)? {
            let response = self
                .request(&reply, HeaderMap::new())
                .send()
                .await
                .map_err(|_| unavailable())?;
            if response.status() != reqwest::StatusCode::ACCEPTED {
                return Err(fault(
                    "mcp.protocol",
                    "MCP server did not accept a client response",
                ));
            }
            Ok(None)
        } else {
            classify(value, id)
        }
    }
    fn request(&self, message: &Value, extra: HeaderMap) -> reqwest::RequestBuilder {
        let mut request = self
            .client
            .post(self.endpoint.clone())
            .headers(self.credentials.clone())
            .headers(extra)
            .header("Accept", "application/json, text/event-stream")
            .header("MCP-Protocol-Version", &self.revision)
            .json(message);
        if let Some(session) = &self.session {
            request = request.header("MCP-Session-Id", session);
        }
        if self.revision == MODERN {
            if let Some(method) = message["method"].as_str() {
                request = request.header("Mcp-Method", method);
            }
            if let Some(name) = message
                .pointer("/params/name")
                .or_else(|| message.pointer("/params/uri"))
                .and_then(Value::as_str)
                && let Ok(value) = Headers::encoded(name)
            {
                request = request.header("Mcp-Name", value);
            }
        }
        request
    }
    async fn exchange(&mut self, message: &Value, extra: HeaderMap) -> Result<Value> {
        let response = self
            .request(message, extra)
            .send()
            .await
            .map_err(|_| unavailable())?;
        success(&response)?;
        if message["method"] == "initialize" {
            if let Some(session) = response.headers().get("MCP-Session-Id") {
                if session.is_empty()
                    || session.len() > 1024
                    || !session
                        .as_bytes()
                        .iter()
                        .all(|byte| (33..=126).contains(byte))
                {
                    return Err(fault("mcp.protocol", "Invalid MCP session header"));
                }
                let mut session = session.clone();
                session.set_sensitive(true);
                self.session = Some(session);
            }
        } else if self.revision == MODERN && response.headers().contains_key("MCP-Session-Id") {
            return Err(fault(
                "mcp.protocol",
                "Modern MCP cannot use legacy sessions",
            ));
        }
        if mediaType(&response).eq_ignore_ascii_case("application/json") {
            let value = parse(&limitedBody(response).await?)?;
            classify(value, &message["id"])?
                .ok_or_else(|| fault("mcp.protocol", "MCP HTTP response has no matching result"))
        } else {
            requireType(&response, "text/event-stream")?;
            let mut events = Sse::new(response);
            for _ in 0..64 {
                let event = events.next().await?;
                if event.kind == "message"
                    && let Some(reply) = self
                        .incoming(parse(event.data.as_bytes())?, &message["id"])
                        .await?
                {
                    return Ok(reply);
                }
            }
            Err(fault("mcp.limit", "Too many MCP SSE notifications"))
        }
    }
}
fn unavailable() -> ArmillaryCore::Fault {
    fault("mcp.transport", "MCP transport disconnected or failed")
}
fn success(response: &Response) -> Result<()> {
    if response.status().is_success() {
        Ok(())
    } else {
        Err(match response.status().as_u16() {
            401 | 403 => fault("mcp.transport", "MCP authentication failed"),
            404 => fault("mcp.transport", "MCP endpoint or session is unavailable"),
            _ => unavailable(),
        })
    }
}
fn mediaType(response: &Response) -> &str {
    response
        .headers()
        .get("Content-Type")
        .and_then(|value| value.to_str().ok())
        // A response without a readable Content-Type has no media type and matches none.
        .unwrap_or("")
        .split(';')
        .next()
        // `split` always yields a first piece; the fallback is unreachable.
        .unwrap_or("")
        .trim()
}
fn requireType(response: &Response, expected: &str) -> Result<()> {
    if mediaType(response).eq_ignore_ascii_case(expected) {
        Ok(())
    } else {
        Err(fault("mcp.protocol", "Unexpected MCP response media type"))
    }
}
async fn write(input: &mut ChildStdin, value: &Value) -> Result<()> {
    let mut bytes = serde_json::to_vec(value)
        .map_err(|_| fault("mcp.protocol", "Cannot encode MCP message"))?;
    if bytes.len() >= MAX_MESSAGE {
        return Err(fault("mcp.limit", "MCP message exceeds its limit"));
    }
    bytes.push(b'\n');
    input.write_all(&bytes).await.map_err(|_| unavailable())?;
    input.flush().await.map_err(|_| unavailable())
}
fn parse(bytes: &[u8]) -> Result<Value> {
    serde_json::from_slice(bytes).map_err(|_| fault("mcp.protocol", "Malformed MCP JSON message"))
}
fn serverRequest(value: &Value, modern: bool) -> Result<Option<Value>> {
    if value.get("method").is_none() || value.get("id").is_none() {
        return Ok(None);
    }
    if modern
        || value["jsonrpc"] != "2.0"
        || !value["method"].is_string()
        || !(value["id"].is_string() || value["id"].is_i64())
        || value.get("result").is_some()
        || value.get("error").is_some()
    {
        return Err(fault(
            "mcp.protocol",
            "Invalid or unsupported MCP server request",
        ));
    }
    Ok(Some(if value["method"] == "ping" {
        json!({"jsonrpc":"2.0","id":value["id"],"result":{}})
    } else {
        json!({"jsonrpc":"2.0","id":value["id"],"error":{"code":-32601,"message":"Client capability is not enabled"}})
    }))
}
fn classify(value: Value, id: &Value) -> Result<Option<Value>> {
    if !value.is_object() || value["jsonrpc"] != "2.0" {
        return Err(fault("mcp.protocol", "Invalid MCP JSON-RPC envelope"));
    }
    if value.get("method").is_some() {
        if value.get("id").is_some() {
            return Err(fault("mcp.protocol", "MCP server requests are not enabled"));
        }
        if !value["method"].is_string()
            || value.get("result").is_some()
            || value.get("error").is_some()
        {
            return Err(fault("mcp.protocol", "Invalid MCP notification"));
        }
        return Ok(None);
    }
    if value.get("id") != Some(id) || value.get("result").is_some() == value.get("error").is_some()
    {
        return Err(fault(
            "mcp.protocol",
            "MCP response ID or result envelope does not match",
        ));
    }
    if value.get("error").is_some() {
        return Err(fault(
            "mcp.remoteError",
            "MCP server returned a JSON-RPC error",
        ));
    }
    Ok(Some(value["result"].clone()))
}
pub(super) async fn limitedBody(response: Response) -> Result<Vec<u8>> {
    if response
        .content_length()
        .is_some_and(|length| length > MAX_MESSAGE as u64)
    {
        return Err(fault("mcp.limit", "MCP response exceeds its limit"));
    }
    let mut bytes = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| unavailable())?;
        if bytes.len() + chunk.len() > MAX_MESSAGE {
            return Err(fault("mcp.limit", "MCP response exceeds its limit"));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}
struct Event {
    kind: String,
    data: String,
}
struct Sse {
    stream: BytesStream,
    buffer: Vec<u8>,
    used: usize,
    skipLf: bool,
    firstLine: bool,
}
impl Sse {
    fn new(response: Response) -> Self {
        Self {
            stream: Box::pin(
                response
                    .bytes_stream()
                    .map(|chunk| chunk.map(|bytes| bytes.to_vec())),
            ),
            buffer: vec![],
            used: 0,
            skipLf: false,
            firstLine: true,
        }
    }
    async fn line(&mut self) -> Result<String> {
        loop {
            if self.skipLf && !self.buffer.is_empty() {
                if self.buffer[0] == b'\n' {
                    self.buffer.remove(0);
                }
                self.skipLf = false;
            }
            if let Some(index) = self
                .buffer
                .iter()
                .position(|buffer| *buffer == b'\n' || *buffer == b'\r')
            {
                let mut line: Vec<_> = self.buffer.drain(..=index).collect();
                self.skipLf = line.pop() == Some(b'\r');
                let mut line = String::from_utf8(line)
                    .map_err(|_| fault("mcp.protocol", "MCP SSE is not UTF-8"))?;
                if self.firstLine {
                    self.firstLine = false;
                    if line.starts_with('\u{feff}') {
                        line.remove(0);
                    }
                }
                return Ok(line);
            }
            let chunk = self
                .stream
                .next()
                .await
                .ok_or_else(unavailable)?
                .map_err(|_| unavailable())?;
            self.used += chunk.len();
            if self.buffer.len() + chunk.len() > 2 * MAX_MESSAGE || self.used > 8 * MAX_MESSAGE {
                return Err(fault("mcp.limit", "MCP SSE exceeds its limit"));
            }
            self.buffer.extend_from_slice(&chunk);
        }
    }
    async fn next(&mut self) -> Result<Event> {
        let mut kind = "message".to_owned();
        let mut data = String::new();
        let mut size = 0;
        loop {
            let line = self.line().await?;
            size += line.len();
            if size > MAX_MESSAGE {
                return Err(fault("mcp.limit", "MCP SSE event exceeds its limit"));
            }
            if line.is_empty() {
                if data.is_empty() {
                    continue;
                }
                data.pop();
                return Ok(Event { kind, data });
            }
            if line.starts_with(':') {
                continue;
            }
            // SSE: a line without a colon is a field name with an empty value.
            let (key, value) = line.split_once(':').unwrap_or((&line, ""));
            // SSE: one leading space is a separator, not part of the value.
            let value = value.strip_prefix(' ').unwrap_or(value);
            match key {
                "event" => kind = value.into(),
                "data" => {
                    data.push_str(value);
                    data.push('\n');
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
    async fn fragmentedUtf8CommentsAndMultilineSseAreBounded() {
        let text = ": keepalive\r\n\r\nevent: message\r\ndata: 星\r\ndata: 月\r\n\r\n";
        let chunks: Vec<_> = text.as_bytes().iter().map(|byte| Ok(vec![*byte])).collect();
        let mut sse = Sse {
            stream: Box::pin(futures_util::stream::iter(chunks)),
            buffer: vec![],
            used: 0,
            skipLf: false,
            firstLine: true,
        };
        let event = sse.next().await.unwrap();
        assert_eq!(event.kind, "message");
        assert_eq!(event.data, "星\n月");
        let chunks: Vec<_> = "\u{feff}data: bare CR\r\r"
            .as_bytes()
            .iter()
            .map(|byte| Ok(vec![*byte]))
            .collect();
        let mut bare = Sse {
            stream: Box::pin(futures_util::stream::iter(chunks)),
            buffer: vec![],
            used: 0,
            skipLf: false,
            firstLine: true,
        };
        assert_eq!(bare.next().await.unwrap().data, "bare CR");
        let mut sse = Sse {
            stream: Box::pin(futures_util::stream::iter(vec![Ok(vec![
                b':';
                MAX_MESSAGE + 1
            ])])),
            buffer: vec![],
            used: 0,
            skipLf: false,
            firstLine: true,
        };
        assert!(sse.next().await.is_err());
    }
    #[test]
    fn sessionPingAndUnsupportedRequestsNeverGrantCapabilities() {
        assert_eq!(
            serverRequest(
                &json!({"jsonrpc":"2.0","id":"server","method":"ping"}),
                false
            )
            .unwrap()
            .unwrap()["result"],
            json!({})
        );
        assert_eq!(
            serverRequest(
                &json!({"jsonrpc":"2.0","id":"server","method":"sampling/createMessage"}),
                false
            )
            .unwrap()
            .unwrap()["error"]["code"],
            -32601
        );
        assert!(
            serverRequest(
                &json!({"jsonrpc":"2.0","id":"server","method":"ping"}),
                true
            )
            .is_err()
        );
    }
}
