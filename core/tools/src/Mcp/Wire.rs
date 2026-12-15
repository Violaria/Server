use super::{Config::*, Headers, Resources, Transport::Transport};
use ArmillaryProtocol::{McpDiscoveredTool, McpDiscovery, McpServerInfo};
use ArmillaryServerPorts::{Result, Schemas::SchemaCache};
use reqwest::header::HeaderMap;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::Arc,
};

pub(super) struct Connection {
    Transport: Transport,
    Revision: String,
    Id: u64,
    Pending: Option<u64>,
    ServerInfo: Option<McpServerInfo>,
    Http: bool,
    /// Whether the server advertises resources.
    Resources: bool,
    Schemas: Arc<SchemaCache>,
}
impl Connection {
    pub async fn Open(
        Config: &McpConfig,
        Secrets: &BTreeMap<String, PathBuf>,
        Schemas: Arc<SchemaCache>,
    ) -> Result<Self> {
        let mut Connection = Self {
            Transport: Transport::Open(Config, Secrets).await?,
            Revision: Config.ProtocolVersion.clone(),
            Id: 0,
            Pending: None,
            ServerInfo: None,
            Http: matches!(Config.Transport, McpTransport::StreamableHttp { .. }),
            Resources: false,
            Schemas,
        };
        let Result = if Connection.Revision == ModernVersion {
            let Result = Connection
                .Rpc("server/discover", json!({}), HeaderMap::new())
                .await?;
            if !Result["supportedVersions"]
                .as_array()
                .is_some_and(|Items| Items.iter().any(|Value| Value == ModernVersion))
            {
                return Err(Fault(
                    "Mcp.Protocol",
                    "MCP server does not support the configured revision",
                ));
            }
            Connection.ServerInfo =
                ServerInfo(Result.pointer("/_meta/io.modelcontextprotocol~1serverInfo"))?;
            Result
        } else {
            let Result=Connection.Rpc("initialize",json!({"protocolVersion":Config.ProtocolVersion,"capabilities":{},"clientInfo":{"name":"Armillary","version":env!("CARGO_PKG_VERSION")}}),HeaderMap::new()).await?;
            if Result["protocolVersion"] != Config.ProtocolVersion {
                return Err(Fault(
                    "Mcp.Protocol",
                    "MCP server negotiated a different revision",
                ));
            }
            Connection.ServerInfo = ServerInfo(Result.get("serverInfo"))?;
            Connection
                .Transport
                .Notify(&json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
                .await?;
            Result
        };
        let Offers = |Kind: &str| Result["capabilities"][Kind].is_object();
        if !Offers("tools") && !(Config.Resources && Offers("resources")) {
            return Err(Fault("Mcp.Protocol", "MCP server does not advertise tools"));
        }
        Connection.Resources = Offers("resources");
        Ok(Connection)
    }
    async fn Rpc(&mut self, Method: &str, mut Params: Value, Extra: HeaderMap) -> Result<Value> {
        self.Id = self
            .Id
            .checked_add(1)
            .ok_or_else(|| Fault("Mcp.Limit", "MCP request ID limit reached"))?;
        if self.Revision == ModernVersion {
            Params["_meta"] = json!({"io.modelcontextprotocol/protocolVersion":ModernVersion,"io.modelcontextprotocol/clientInfo":{"name":"Armillary","version":env!("CARGO_PKG_VERSION")},"io.modelcontextprotocol/clientCapabilities":{}});
        }
        let Message = json!({"jsonrpc":"2.0","id":self.Id,"method":Method,"params":Params});
        if serde_json::to_vec(&Message).map_or(true, |Bytes| Bytes.len() >= MaxMessage) {
            return Err(Fault("Mcp.Limit", "MCP request exceeds its limit"));
        }
        self.Pending = Some(self.Id);
        let Result = self.Transport.Exchange(&Message, Extra).await?;
        self.Pending = None;
        if !Result.is_object() {
            return Err(Fault("Mcp.Protocol", "MCP result must be an object"));
        }
        if self.Revision == ModernVersion && Result["resultType"] != "complete" {
            return Err(Fault(
                "Mcp.Protocol",
                "MCP continuation and elicitation are not enabled",
            ));
        }
        Ok(Result)
    }
    pub async fn Cancel(&mut self) {
        if let Some(Id) = self.Pending.take() {
            let Message = json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":Id,"reason":"Cancelled by Armillary"}});
            // Best-effort notice: the request is abandoned whether or not the server hears of it.
            if tokio::time::timeout(
                std::time::Duration::from_millis(100),
                self.Transport.Notify(&Message),
            )
            .await
            .is_err()
            {
                eprintln!(
                    "Timed operation exceeded its settlement period at {}:{}",
                    file!(),
                    line!()
                );
            }
        }
    }
    pub async fn Discover(&mut self, Id: &str) -> Result<McpDiscovery> {
        let mut Cursor: Option<String> = None;
        let mut Cursors = BTreeSet::new();
        let mut Names = BTreeSet::new();
        let mut Tools = vec![];
        let mut Bytes = 0;
        for _ in 0..32 {
            let Params = Cursor
                .as_ref()
                .map_or_else(|| json!({}), |Cursor| json!({"cursor":Cursor}));
            let Result = self.Rpc("tools/list", Params, HeaderMap::new()).await?;
            Bytes += serde_json::to_vec(&Result).expect("JSON").len();
            if Bytes > 4 * MaxMessage {
                return Err(Fault("Mcp.Limit", "MCP discovery exceeds its byte limit"));
            }
            let Page = Result["tools"]
                .as_array()
                .ok_or_else(|| Fault("Mcp.Protocol", "MCP discovery has no tools array"))?;
            for Descriptor in Page {
                ValidateDescriptor(&self.Schemas, Descriptor)?;
                let Name = Descriptor["name"].as_str().expect("validated name");
                if !Names.insert(Name.to_owned()) || Names.len() > MaxTools {
                    return Err(Fault(
                        "Mcp.Limit",
                        "MCP discovery has duplicate names or too many tools",
                    ));
                }
                // Modern HTTP requires clients to exclude descriptors whose
                // parameter-header annotation cannot be implemented faithfully.
                if self.Revision == ModernVersion
                    && self.Http
                    && Headers::Fields(&Descriptor["inputSchema"]).is_err()
                {
                    continue;
                }
                Tools.push(McpDiscoveredTool {
                    Name: Name.into(),
                    Descriptor: Descriptor.clone(),
                    Digest: DescriptorDigest(Descriptor),
                });
            }
            match Result.get("nextCursor") {
                None => {
                    return Ok(McpDiscovery {
                        ServerId: Id.into(),
                        ProtocolVersion: self.Revision.clone(),
                        ServerInfo: self.ServerInfo.clone(),
                        Tools,
                    });
                }
                Some(Value::String(Next))
                    if !Next.is_empty() && Next.len() <= 4096 && Cursors.insert(Next.clone()) =>
                {
                    Cursor = Some(Next.clone())
                }
                _ => {
                    return Err(Fault(
                        "Mcp.Protocol",
                        "MCP discovery returned an invalid or repeated cursor",
                    ));
                }
            }
        }
        Err(Fault("Mcp.Limit", "MCP discovery exceeds its page limit"))
    }
    /// The resources of the server.
    pub async fn Resources(&mut self) -> Result<Vec<Value>> {
        if !self.Resources {
            return Ok(Vec::new());
        }
        let mut Cursor: Option<String> = None;
        let mut Cursors = BTreeSet::new();
        let mut Found = Vec::new();
        loop {
            let Params = match &Cursor {
                Some(Cursor) => json!({"cursor":Cursor}),
                None => json!({}),
            };
            let Result = self.Rpc("resources/list", Params, HeaderMap::new()).await?;
            let Page = Result["resources"]
                .as_array()
                .ok_or_else(|| Fault("Mcp.Protocol", "MCP server listed no resources array"))?;
            for Resource in Page {
                Found.push(Resources::Listed(Resource)?);
            }
            if Found.len() > Resources::Most {
                return Err(Fault("Mcp.Limit", "MCP server lists too many resources"));
            }
            match Result.get("nextCursor") {
                None => return Ok(Found),
                Some(Value::String(Next))
                    if Cursors.len() < 32 && Next.len() <= 4096 && Cursors.insert(Next.clone()) =>
                {
                    Cursor = Some(Next.clone());
                }
                _ => {
                    return Err(Fault(
                        "Mcp.Protocol",
                        "MCP resource list returned an invalid or repeated cursor",
                    ));
                }
            }
        }
    }
    pub async fn ReadResource(&mut self, Uri: &str) -> Result<Vec<Value>> {
        if !self.Resources {
            return Err(Fault("Mcp.Protocol", "MCP server offers no resources"));
        }
        let Result = self
            .Rpc("resources/read", json!({"uri":Uri}), HeaderMap::new())
            .await?;
        Resources::Contents(&Result)
    }
    pub async fn Verify(&mut self, Id: &str, Descriptor: &Value) -> Result<()> {
        let Discovery = self.Discover(Id).await?;
        if !Discovery.Tools.iter().any(|Tool| {
            Descriptor["name"].as_str() == Some(Tool.Name.as_str())
                && Tool.Digest == DescriptorDigest(Descriptor)
        }) {
            return Err(Fault(
                "Mcp.ContractChanged",
                "MCP tool descriptor changed or is unavailable",
            ));
        }
        Ok(())
    }
    pub fn CallHeaders(&self, Descriptor: &Value, Args: &Value) -> Result<HeaderMap> {
        if self.Revision == ModernVersion && self.Http {
            Headers::Arguments(&Descriptor["inputSchema"], Args)
        } else {
            Ok(HeaderMap::new())
        }
    }
    pub async fn Call(
        &mut self,
        Descriptor: &Value,
        Args: &Value,
        Extra: HeaderMap,
    ) -> Result<Value> {
        let Result = self
            .Rpc(
                "tools/call",
                json!({"name":Descriptor["name"],"arguments":Args}),
                Extra,
            )
            .await?;
        if !Result.get("content").is_some_and(Value::is_array)
            || Result
                .get("isError")
                .is_some_and(|Value| !Value.is_boolean())
            || Result
                .get("structuredContent")
                .is_some_and(|Value| !Value.is_object())
        {
            return Err(Fault("Mcp.Protocol", "Invalid MCP tool result"));
        }
        if Result["content"].as_array().expect("array").len() > 256 {
            return Err(Fault("Mcp.Limit", "Too many MCP content blocks"));
        }
        for Block in Result["content"].as_array().expect("array") {
            let Valid = match Block["type"].as_str() {
                Some("text") => Block["text"].is_string(),
                Some("image" | "audio") => {
                    Block["data"].is_string() && Block["mimeType"].is_string()
                }
                Some("resource_link") => Block["uri"].is_string() && Block["name"].is_string(),
                Some("resource") => {
                    Block["resource"]["uri"].is_string()
                        && (Block["resource"]["text"].is_string()
                            || Block["resource"]["blob"].is_string())
                }
                _ => false,
            };
            if !Valid {
                return Err(Fault(
                    "Mcp.Protocol",
                    "Invalid or unsupported MCP content block",
                ));
            }
        }
        if let Some(Output) = Descriptor.get("outputSchema")
            && Result["isError"] != true
        {
            let Structured = Result.get("structuredContent").ok_or_else(|| {
                Fault(
                    "Mcp.Protocol",
                    "MCP result is missing its declared structured output",
                )
            })?;
            Schema(&self.Schemas, Output)?
                .validate(Structured)
                .map_err(|_| {
                    Fault(
                        "Mcp.Protocol",
                        "MCP result does not match its output schema",
                    )
                })?;
        }
        Ok(Result)
    }
}
fn ServerInfo(Value: Option<&Value>) -> Result<Option<McpServerInfo>> {
    let Some(Value) = Value else { return Ok(None) };
    let Field = |Key: &str| {
        Value[Key]
            .as_str()
            .filter(|Text| {
                !Text.is_empty() && Text.len() <= 256 && !Text.chars().any(char::is_control)
            })
            .map(str::to_owned)
            .ok_or_else(|| Fault("Mcp.Protocol", "Invalid MCP server identity"))
    };
    Ok(Some(McpServerInfo {
        Name: Field("name")?,
        Version: Field("version")?,
    }))
}
