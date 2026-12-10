use super::{Config::*, Headers, Resources, Transport::Transport};
use ArmillaryCore::{Result, Schemas::SchemaCache};
use ArmillaryProtocol::{McpDiscoveredTool, McpDiscovery, McpServerInfo};
use reqwest::header::HeaderMap;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::Arc,
};

pub(super) struct Connection {
    transport: Transport,
    revision: String,
    id: u64,
    pending: Option<u64>,
    serverInfo: Option<McpServerInfo>,
    http: bool,
    /// Whether the server advertises resources.
    resources: bool,
    schemas: Arc<SchemaCache>,
}
impl Connection {
    pub async fn open(
        config: &McpConfig,
        secrets: &BTreeMap<String, PathBuf>,
        schemas: Arc<SchemaCache>,
    ) -> Result<Self> {
        let mut connection = Self {
            transport: Transport::open(config, secrets).await?,
            revision: config.protocolVersion.clone(),
            id: 0,
            pending: None,
            serverInfo: None,
            http: matches!(config.transport, McpTransport::StreamableHttp { .. }),
            resources: false,
            schemas,
        };
        let result = if connection.revision == MODERN {
            let result = connection
                .rpc("server/discover", json!({}), HeaderMap::new())
                .await?;
            if !result["supportedVersions"]
                .as_array()
                .is_some_and(|items| items.iter().any(|value| value == MODERN))
            {
                return Err(fault(
                    "mcp.protocol",
                    "MCP server does not support the configured revision",
                ));
            }
            connection.serverInfo =
                serverInfo(result.pointer("/_meta/io.modelcontextprotocol~1serverInfo"))?;
            result
        } else {
            let result=connection.rpc("initialize",json!({"protocolVersion":config.protocolVersion,"capabilities":{},"clientInfo":{"name":"Armillary","version":env!("CARGO_PKG_VERSION")}}),HeaderMap::new()).await?;
            if result["protocolVersion"] != config.protocolVersion {
                return Err(fault(
                    "mcp.protocol",
                    "MCP server negotiated a different revision",
                ));
            }
            connection.serverInfo = serverInfo(result.get("serverInfo"))?;
            connection
                .transport
                .notify(&json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
                .await?;
            result
        };
        let offers = |kind: &str| result["capabilities"][kind].is_object();
        if !offers("tools") && !(config.resources && offers("resources")) {
            return Err(fault("mcp.protocol", "MCP server does not advertise tools"));
        }
        connection.resources = offers("resources");
        Ok(connection)
    }
    async fn rpc(&mut self, method: &str, mut params: Value, extra: HeaderMap) -> Result<Value> {
        self.id = self
            .id
            .checked_add(1)
            .ok_or_else(|| fault("mcp.limit", "MCP request ID limit reached"))?;
        if self.revision == MODERN {
            params["_meta"] = json!({"io.modelcontextprotocol/protocolVersion":MODERN,"io.modelcontextprotocol/clientInfo":{"name":"Armillary","version":env!("CARGO_PKG_VERSION")},"io.modelcontextprotocol/clientCapabilities":{}});
        }
        let message = json!({"jsonrpc":"2.0","id":self.id,"method":method,"params":params});
        if serde_json::to_vec(&message).map_or(true, |bytes| bytes.len() >= MAX_MESSAGE) {
            return Err(fault("mcp.limit", "MCP request exceeds its limit"));
        }
        self.pending = Some(self.id);
        let result = self.transport.exchange(&message, extra).await?;
        self.pending = None;
        if !result.is_object() {
            return Err(fault("mcp.protocol", "MCP result must be an object"));
        }
        if self.revision == MODERN && result["resultType"] != "complete" {
            return Err(fault(
                "mcp.protocol",
                "MCP continuation and elicitation are not enabled",
            ));
        }
        Ok(result)
    }
    pub async fn cancel(&mut self) {
        if let Some(id) = self.pending.take() {
            let message = json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":id,"reason":"Cancelled by Armillary"}});
            // Best-effort notice: the request is abandoned whether or not the server hears of it.
            let _ = tokio::time::timeout(
                std::time::Duration::from_millis(100),
                self.transport.notify(&message),
            )
            .await;
        }
    }
    pub async fn discover(&mut self, id: &str) -> Result<McpDiscovery> {
        let mut cursor: Option<String> = None;
        let mut cursors = BTreeSet::new();
        let mut names = BTreeSet::new();
        let mut tools = vec![];
        let mut bytes = 0;
        for _ in 0..32 {
            let params = cursor
                .as_ref()
                .map_or_else(|| json!({}), |cursor| json!({"cursor":cursor}));
            let result = self.rpc("tools/list", params, HeaderMap::new()).await?;
            bytes += serde_json::to_vec(&result).expect("JSON").len();
            if bytes > 4 * MAX_MESSAGE {
                return Err(fault("mcp.limit", "MCP discovery exceeds its byte limit"));
            }
            let page = result["tools"]
                .as_array()
                .ok_or_else(|| fault("mcp.protocol", "MCP discovery has no tools array"))?;
            for descriptor in page {
                validateDescriptor(&self.schemas, descriptor)?;
                let name = descriptor["name"].as_str().expect("validated name");
                if !names.insert(name.to_owned()) || names.len() > MAX_TOOLS {
                    return Err(fault(
                        "mcp.limit",
                        "MCP discovery has duplicate names or too many tools",
                    ));
                }
                // Modern HTTP requires clients to exclude descriptors whose
                // parameter-header annotation cannot be implemented faithfully.
                if self.revision == MODERN
                    && self.http
                    && Headers::fields(&descriptor["inputSchema"]).is_err()
                {
                    continue;
                }
                tools.push(McpDiscoveredTool {
                    name: name.into(),
                    descriptor: descriptor.clone(),
                    digest: descriptorDigest(descriptor),
                });
            }
            match result.get("nextCursor") {
                None => {
                    return Ok(McpDiscovery {
                        serverId: id.into(),
                        protocolVersion: self.revision.clone(),
                        serverInfo: self.serverInfo.clone(),
                        tools,
                    });
                }
                Some(Value::String(next))
                    if !next.is_empty() && next.len() <= 4096 && cursors.insert(next.clone()) =>
                {
                    cursor = Some(next.clone())
                }
                _ => {
                    return Err(fault(
                        "mcp.protocol",
                        "MCP discovery returned an invalid or repeated cursor",
                    ));
                }
            }
        }
        Err(fault("mcp.limit", "MCP discovery exceeds its page limit"))
    }
    /// The resources of the server.
    pub async fn resources(&mut self) -> Result<Vec<Value>> {
        if !self.resources {
            return Ok(Vec::new());
        }
        let mut cursor: Option<String> = None;
        let mut cursors = BTreeSet::new();
        let mut found = Vec::new();
        loop {
            let params = match &cursor {
                Some(cursor) => json!({"cursor":cursor}),
                None => json!({}),
            };
            let result = self.rpc("resources/list", params, HeaderMap::new()).await?;
            let page = result["resources"]
                .as_array()
                .ok_or_else(|| fault("mcp.protocol", "MCP server listed no resources array"))?;
            for resource in page {
                found.push(Resources::listed(resource)?);
            }
            if found.len() > Resources::MOST {
                return Err(fault("mcp.limit", "MCP server lists too many resources"));
            }
            match result.get("nextCursor") {
                None => return Ok(found),
                Some(Value::String(next))
                    if cursors.len() < 32 && next.len() <= 4096 && cursors.insert(next.clone()) =>
                {
                    cursor = Some(next.clone());
                }
                _ => {
                    return Err(fault(
                        "mcp.protocol",
                        "MCP resource list returned an invalid or repeated cursor",
                    ));
                }
            }
        }
    }
    pub async fn readResource(&mut self, uri: &str) -> Result<Vec<Value>> {
        if !self.resources {
            return Err(fault("mcp.protocol", "MCP server offers no resources"));
        }
        let result = self
            .rpc("resources/read", json!({"uri":uri}), HeaderMap::new())
            .await?;
        Resources::contents(&result)
    }
    pub async fn verify(&mut self, id: &str, descriptor: &Value) -> Result<()> {
        let discovery = self.discover(id).await?;
        if !discovery.tools.iter().any(|tool| {
            descriptor["name"].as_str() == Some(tool.name.as_str())
                && tool.digest == descriptorDigest(descriptor)
        }) {
            return Err(fault(
                "mcp.contractChanged",
                "MCP tool descriptor changed or is unavailable",
            ));
        }
        Ok(())
    }
    pub fn callHeaders(&self, descriptor: &Value, args: &Value) -> Result<HeaderMap> {
        if self.revision == MODERN && self.http {
            Headers::arguments(&descriptor["inputSchema"], args)
        } else {
            Ok(HeaderMap::new())
        }
    }
    pub async fn call(
        &mut self,
        descriptor: &Value,
        args: &Value,
        extra: HeaderMap,
    ) -> Result<Value> {
        let result = self
            .rpc(
                "tools/call",
                json!({"name":descriptor["name"],"arguments":args}),
                extra,
            )
            .await?;
        if !result.get("content").is_some_and(Value::is_array)
            || result
                .get("isError")
                .is_some_and(|value| !value.is_boolean())
            || result
                .get("structuredContent")
                .is_some_and(|value| !value.is_object())
        {
            return Err(fault("mcp.protocol", "Invalid MCP tool result"));
        }
        if result["content"].as_array().expect("array").len() > 256 {
            return Err(fault("mcp.limit", "Too many MCP content blocks"));
        }
        for block in result["content"].as_array().expect("array") {
            let valid = match block["type"].as_str() {
                Some("text") => block["text"].is_string(),
                Some("image" | "audio") => {
                    block["data"].is_string() && block["mimeType"].is_string()
                }
                Some("resource_link") => block["uri"].is_string() && block["name"].is_string(),
                Some("resource") => {
                    block["resource"]["uri"].is_string()
                        && (block["resource"]["text"].is_string()
                            || block["resource"]["blob"].is_string())
                }
                _ => false,
            };
            if !valid {
                return Err(fault(
                    "mcp.protocol",
                    "Invalid or unsupported MCP content block",
                ));
            }
        }
        if let Some(output) = descriptor.get("outputSchema")
            && result["isError"] != true
        {
            let structured = result.get("structuredContent").ok_or_else(|| {
                fault(
                    "mcp.protocol",
                    "MCP result is missing its declared structured output",
                )
            })?;
            schema(&self.schemas, output)?
                .validate(structured)
                .map_err(|_| {
                    fault(
                        "mcp.protocol",
                        "MCP result does not match its output schema",
                    )
                })?;
        }
        Ok(result)
    }
}
fn serverInfo(value: Option<&Value>) -> Result<Option<McpServerInfo>> {
    let Some(value) = value else { return Ok(None) };
    let field = |key: &str| {
        value[key]
            .as_str()
            .filter(|text| {
                !text.is_empty() && text.len() <= 256 && !text.chars().any(char::is_control)
            })
            .map(str::to_owned)
            .ok_or_else(|| fault("mcp.protocol", "Invalid MCP server identity"))
    };
    Ok(Some(McpServerInfo {
        name: field("name")?,
        version: field("version")?,
    }))
}
