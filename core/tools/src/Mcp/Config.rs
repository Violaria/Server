use ArmillaryProtocol::{McpTransportKind, SideEffect};
use ArmillaryServerPorts::{Digest, Fault, Result, Schemas::SchemaCache};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
};

pub const MaxMessage: usize = 1_048_576;
pub const MaxTools: usize = 256;
pub const ModernVersion: &str = "2026-07-28";
pub const Versions: &[&str] = &[
    "2024-11-05",
    "2025-03-26",
    "2025-06-18",
    "2025-11-25",
    ModernVersion,
];
/// The first revision that defines the Streamable HTTP transport. Revisions are
/// ISO dates, so they order as text.
pub const StreamableHttpSince: &str = "2025-03-26";

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpConfig {
    pub Id: String,
    pub ProtocolVersion: String,
    pub Transport: McpTransport,
    pub Workspaces: Vec<String>,
    pub TimeoutSeconds: u64,
    pub MaxConnections: usize,
    #[serde(default)]
    pub Tools: Vec<McpBinding>,
    /// Whether the resources of the server are offered to its workspaces.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub Resources: bool,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "Kind", deny_unknown_fields)]
pub enum McpTransport {
    Stdio {
        Program: crate::Executable,
        Directory: PathBuf,
        #[serde(default)]
        Arguments: Vec<String>,
        Files: BTreeMap<String, String>,
        #[serde(default)]
        Environment: BTreeMap<String, String>,
        #[serde(default)]
        SecretEnvironment: BTreeMap<String, String>,
    },
    StreamableHttp {
        Endpoint: String,
        #[serde(default)]
        HeaderSecrets: BTreeMap<String, String>,
        /// How to sign in with the operator's enterprise identity.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        Enterprise: Option<super::Enterprise::EnterpriseIdentity>,
    },
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpBinding {
    pub Name: String,
    pub Description: String,
    pub Descriptor: Value,
    pub SideEffect: SideEffect,
}
pub fn Fault(Code: &str, Message: &str) -> Fault {
    Fault::New(Code, Message)
}
pub fn ValidId(Id: &str, Max: usize) -> bool {
    !Id.is_empty()
        && Id.len() <= Max
        && Id
            .bytes()
            .all(|Byte| Byte.is_ascii_alphanumeric() || b"_.-".contains(&Byte))
}
pub fn DescriptorDigest(Value: &Value) -> String {
    Digest(&serde_json::to_vec(Value).expect("JSON descriptor"))
}
/// The validator of one admitted schema. Admission bounds size and nesting and
/// keeps references local; compilation is shared by content through `schemas`.
pub fn Schema(Schemas: &SchemaCache, Value: &Value) -> Result<Arc<jsonschema::Validator>> {
    fn Inspect(Value: &Value, Depth: usize) -> Result<()> {
        if Depth > 32 {
            return Err(Fault("Mcp.Limit", "MCP schema nesting exceeds the limit"));
        }
        match Value {
            Value::Object(Map) => {
                for (Key, Value) in Map {
                    if ["$ref", "$dynamicRef", "$recursiveRef"].contains(&Key.as_str())
                        && !Value.as_str().is_some_and(|Text| Text.starts_with('#'))
                    {
                        return Err(Fault(
                            "Mcp.Config",
                            "MCP schemas cannot reference external resources",
                        ));
                    }
                    Inspect(Value, Depth + 1)?;
                }
            }
            Value::Array(Items) => {
                for Item in Items {
                    Inspect(Item, Depth + 1)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    if serde_json::to_vec(Value).map_or(true, |Value| Value.len() > crate::Limits::McpSchemaBytes) {
        return Err(Fault("Mcp.Limit", "MCP schema is too large"));
    }
    Inspect(Value, 0)?;
    Schemas
        .Compiled(Value)
        .map_err(|_| Fault("Mcp.Config", "MCP JSON Schema is invalid or unsupported"))
}
pub fn ValidateDescriptor(Schemas: &SchemaCache, Value: &Value) -> Result<()> {
    let Some(Name) = Value.get("name").and_then(Value::as_str) else {
        return Err(Fault("Mcp.Protocol", "Tool descriptor has no name"));
    };
    if Name.is_empty()
        || Name.len() > crate::Limits::McpToolNameBytes
        || Name.chars().any(char::is_control)
        || serde_json::to_vec(Value).map_or(true, |Value| {
            Value.len() > crate::Limits::McpDescriptorBytes
        })
        || Value.pointer("/inputSchema/type").and_then(Value::as_str) != Some("object")
    {
        return Err(Fault(
            "Mcp.Protocol",
            "Tool descriptor is invalid or exceeds limits",
        ));
    }
    Schema(Schemas, &Value["inputSchema"])?;
    if let Some(Output) = Value.get("outputSchema") {
        Schema(Schemas, Output)?;
    }
    Ok(())
}
impl McpConfig {
    pub fn Validate(
        &self,
        Secrets: &BTreeMap<String, PathBuf>,
        Schemas: &SchemaCache,
    ) -> Result<()> {
        if !ValidId(&self.Id, crate::Limits::McpServerIdBytes)
            || !Versions.contains(&self.ProtocolVersion.as_str())
            || !(1..=crate::Limits::McpTimeoutSeconds).contains(&self.TimeoutSeconds)
            || !(1..=crate::Limits::McpConnections).contains(&self.MaxConnections)
            || self.Workspaces.is_empty()
            || self.Workspaces.len() > crate::Limits::McpWorkspaces
            || self
                .Workspaces
                .iter()
                .any(|Workspace| !ValidId(Workspace, crate::Limits::McpWorkspaceIdBytes))
            || self.Tools.len() > MaxTools
        {
            return Err(Fault(
                "Mcp.Config",
                "Invalid MCP ID, protocol, timeout, capacity or workspace policy",
            ));
        }
        match &self.Transport {
            McpTransport::Stdio {
                Program,
                Directory,
                Arguments,
                Files,
                Environment,
                SecretEnvironment,
            } => {
                if !Program.Path.is_absolute()
                    || !Directory.is_absolute()
                    || Arguments.len() > crate::Limits::McpArguments
                    || Arguments.iter().any(|Argument| {
                        Argument.len() > crate::Limits::McpArgumentBytes || Argument.contains('\0')
                    })
                    || Files.is_empty()
                    || Files.len() > crate::Limits::McpPinnedFiles
                    || Environment.len() + SecretEnvironment.len()
                        > crate::Limits::McpEnvironmentVariables
                    || Environment.iter().any(|(Key, Value)| {
                        !ValidEnv(Key)
                            || Value.len() > crate::Limits::McpEnvironmentValueBytes
                            || Value.contains('\0')
                    })
                    || SecretEnvironment
                        .keys()
                        .any(|Key| !ValidEnv(Key) || Environment.contains_key(Key))
                {
                    return Err(Fault("Mcp.Config", "Invalid MCP subprocess configuration"));
                }
                for Key in SecretEnvironment.values() {
                    CheckSecret(Key, Secrets)?;
                }
                VerifyProgram(Program)?;
                VerifyFiles(Directory, Files)?;
            }
            McpTransport::StreamableHttp {
                Endpoint,
                HeaderSecrets,
                Enterprise,
            } => {
                if let Some(Identity) = Enterprise {
                    Identity.Validate()?;
                    for Key in Identity.Secrets() {
                        CheckSecret(Key, Secrets)?;
                    }
                    if HeaderSecrets
                        .keys()
                        .any(|Name| Name.eq_ignore_ascii_case("authorization"))
                    {
                        return Err(Fault(
                            "Mcp.Config",
                            "Enterprise sign-in sets the Authorization header",
                        ));
                    }
                }
                if self.ProtocolVersion.as_str() < StreamableHttpSince {
                    return Err(Fault(
                        "Mcp.TransportRevision",
                        "Streamable HTTP requires MCP revision 2025-03-26 or later",
                    ));
                }
                EndpointUrl(Endpoint)?;
                if HeaderSecrets.len() > 16 {
                    return Err(Fault("Mcp.Config", "Too many MCP credential headers"));
                }
                let mut Names = std::collections::BTreeSet::new();
                for (Name, Key) in HeaderSecrets {
                    let Header = reqwest::header::HeaderName::from_bytes(Name.as_bytes())
                        .map_err(|_| Fault("Mcp.Config", "Invalid MCP credential header"))?;
                    if !Names.insert(Header.as_str().to_owned())
                        || [
                            "host",
                            "content-type",
                            "content-length",
                            "accept",
                            "connection",
                            "transfer-encoding",
                            "origin",
                            "cookie",
                            "proxy-authorization",
                        ]
                        .contains(&Header.as_str())
                        || Header.as_str().starts_with("mcp-")
                    {
                        return Err(Fault(
                            "Mcp.Config",
                            "Credential header cannot override MCP transport headers",
                        ));
                    }
                    CheckSecret(Key, Secrets)?;
                }
            }
        }
        let mut Names = std::collections::BTreeSet::new();
        for Tool in &self.Tools {
            if !ValidId(&Tool.Name, crate::Limits::McpBindingNameBytes)
                || Tool.Description.trim().is_empty()
                || Tool.Description.len() > crate::Limits::McpDescriptionBytes
                || Tool.SideEffect == SideEffect::Idempotent
            {
                return Err(Fault(
                    "Mcp.Config",
                    "MCP bindings need names, descriptions and none/reconcile effect policy",
                ));
            }
            ValidateDescriptor(Schemas, &Tool.Descriptor)?;
            if !Names.insert(&Tool.Name) {
                return Err(Fault("Mcp.Config", "Duplicate local MCP tool name"));
            }
            if self.ProtocolVersion == ModernVersion
                && matches!(self.Transport, McpTransport::StreamableHttp { .. })
            {
                super::Headers::Fields(&Tool.Descriptor["inputSchema"])?;
            }
        }
        Ok(())
    }
    pub fn Kind(&self) -> McpTransportKind {
        match self.Transport {
            McpTransport::Stdio { .. } => McpTransportKind::Stdio,
            McpTransport::StreamableHttp { .. } => McpTransportKind::StreamableHttp,
        }
    }
    pub fn VerifyFiles(&self) -> Result<()> {
        if let McpTransport::Stdio {
            Program,
            Directory,
            Files,
            ..
        } = &self.Transport
        {
            VerifyProgram(Program)?;
            VerifyFiles(Directory, Files)?;
        }
        Ok(())
    }
}
fn VerifyProgram(Program: &crate::Executable) -> Result<()> {
    use std::io::Read;
    if !Program.Path.is_absolute()
        || Program.Sha256.len() != 64
        || !Program
            .Sha256
            .bytes()
            .all(|Byte| Byte.is_ascii_digit() || (b'a'..=b'f').contains(&Byte))
    {
        return Err(Fault(
            "Mcp.Config",
            "MCP executable requires an absolute path and SHA-256",
        ));
    }
    let File = std::fs::File::open(&Program.Path)
        .map_err(|_| Fault("Mcp.Config", "MCP executable is unavailable"))?;
    use std::os::unix::fs::PermissionsExt;
    let Metadata = File
        .metadata()
        .map_err(|_| Fault("Mcp.Config", "MCP executable metadata is unavailable"))?;
    if !Metadata.is_file() || Metadata.permissions().mode() & 0o111 == 0 {
        return Err(Fault(
            "Mcp.Config",
            "MCP executable is not a regular executable file",
        ));
    }
    let mut Bytes = Vec::new();
    File.take(crate::Limits::McpPinnedFileBytes + 1)
        .read_to_end(&mut Bytes)
        .map_err(|_| Fault("Mcp.Config", "Cannot verify MCP executable"))?;
    if Bytes.len() as u64 > crate::Limits::McpPinnedFileBytes || Digest(&Bytes) != Program.Sha256 {
        return Err(Fault(
            "Mcp.ContractChanged",
            "Pinned MCP executable changed or exceeds its limit",
        ));
    }
    Ok(())
}
fn ValidEnv(Key: &str) -> bool {
    !Key.is_empty()
        && Key.len() <= crate::Limits::McpEnvironmentNameBytes
        && Key
            .bytes()
            .all(|Byte| Byte.is_ascii_alphanumeric() || Byte == b'_')
}
fn CheckSecret(Key: &str, Secrets: &BTreeMap<String, PathBuf>) -> Result<()> {
    if !Secrets.get(Key).is_some_and(|Path| Path.is_absolute()) {
        return Err(Fault(
            "Mcp.Secret",
            "MCP secret reference is not configured",
        ));
    }
    Ok(())
}
pub fn EndpointUrl(Endpoint: &str) -> Result<reqwest::Url> {
    let Url =
        reqwest::Url::parse(Endpoint).map_err(|_| Fault("Mcp.Config", "Invalid MCP endpoint"))?;
    if !["http", "https"].contains(&Url.scheme())
        || Url.host_str().is_none()
        || !Url.username().is_empty()
        || Url.password().is_some()
        || Url.query().is_some()
        || Url.fragment().is_some()
    {
        return Err(Fault(
            "Mcp.Config",
            "MCP endpoint must be HTTP(S) without credentials, query or fragment",
        ));
    }
    Ok(Url)
}
fn VerifyFiles(Directory: &Path, Files: &BTreeMap<String, String>) -> Result<()> {
    let Root = Directory
        .canonicalize()
        .map_err(|_| Fault("Mcp.Config", "MCP subprocess directory is unavailable"))?;
    for (Name, Expected) in Files {
        let File = Root
            .join(Name)
            .canonicalize()
            .map_err(|_| Fault("Mcp.ContractChanged", "Pinned MCP file is unavailable"))?;
        if Path::new(Name).is_absolute()
            || !File.starts_with(&Root)
            || File.metadata().map_or(true, |Metadata| {
                !Metadata.is_file() || Metadata.len() > crate::Limits::McpPinnedFileBytes
            })
        {
            return Err(Fault(
                "Mcp.Config",
                "MCP pinned file is outside its directory or exceeds limits",
            ));
        }
        use std::io::Read;
        let File = std::fs::File::open(File)
            .map_err(|_| Fault("Mcp.ContractChanged", "Pinned MCP file is unreadable"))?;
        let mut Bytes = Vec::new();
        File.take(crate::Limits::McpPinnedFileBytes + 1)
            .read_to_end(&mut Bytes)
            .map_err(|_| Fault("Mcp.ContractChanged", "Pinned MCP file is unreadable"))?;
        if Bytes.len() as u64 > crate::Limits::McpPinnedFileBytes {
            return Err(Fault("Mcp.Limit", "Pinned MCP file exceeds its limit"));
        }
        if Digest(&Bytes) != *Expected {
            return Err(Fault("Mcp.ContractChanged", "Pinned MCP file changed"));
        }
    }
    Ok(())
}
pub async fn Secret(Key: &str, Secrets: &BTreeMap<String, PathBuf>) -> Result<String> {
    let Path = Secrets
        .get(Key)
        .ok_or_else(|| Fault("Mcp.Secret", "MCP secret reference is unavailable"))?;
    use tokio::io::AsyncReadExt;
    let File = tokio::fs::File::open(Path)
        .await
        .map_err(|_| Fault("Mcp.Secret", "MCP secret file is unavailable"))?;
    let Meta = File
        .metadata()
        .await
        .map_err(|_| Fault("Mcp.Secret", "MCP secret file is unavailable"))?;
    use std::os::unix::fs::PermissionsExt;
    if !Meta.is_file()
        || Meta.len() > crate::Limits::McpSecretBytes
        || Meta.permissions().mode() & 0o077 != 0
    {
        return Err(Fault(
            "Mcp.Secret",
            "MCP secret file has invalid size or permissions",
        ));
    }
    let mut Value = String::new();
    File.take(crate::Limits::McpSecretBytes + 1)
        .read_to_string(&mut Value)
        .await
        .map_err(|_| Fault("Mcp.Secret", "MCP secret file is unreadable"))?;
    if Value.len() as u64 > crate::Limits::McpSecretBytes {
        return Err(Fault("Mcp.Secret", "MCP secret file exceeds its limit"));
    }
    let Value = Value.trim();
    if Value.is_empty() || Value.contains(['\r', '\n', '\0']) {
        return Err(Fault("Mcp.Secret", "MCP secret must be one nonempty line"));
    }
    Ok(Value.into())
}

#[cfg(test)]
mod Tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn StreamableHttpRejectsRevisionsThatPredateTheTransport() {
        let Validated = |Revision: &str| {
            McpConfig {
                Id: "remote".into(),
                ProtocolVersion: Revision.into(),
                Transport: McpTransport::StreamableHttp {
                    Endpoint: "http://localhost/mcp".into(),
                    HeaderSecrets: BTreeMap::new(),
                    Enterprise: None,
                },
                Workspaces: vec!["a".into()],
                TimeoutSeconds: 1,
                MaxConnections: 1,
                Tools: vec![],
                Resources: false,
            }
            .Validate(&BTreeMap::new(), &SchemaCache::default())
        };
        assert_eq!(
            Validated("2024-11-05").unwrap_err().Code,
            "Mcp.TransportRevision"
        );
        for Revision in &Versions[1..] {
            Validated(Revision).unwrap();
        }
    }
    #[test]
    fn AdmittedSchemasCompileOncePerContentAndExternalReferencesStayRefused() {
        let Schemas = SchemaCache::default();
        let First = Schema(&Schemas, &json!({"type":"object","required":["a"]})).unwrap();
        let Again = Schema(
            &Schemas,
            &serde_json::from_str(r#"{"required":["a"],"type":"object"}"#).unwrap(),
        )
        .unwrap();
        assert!(Arc::ptr_eq(&First, &Again));
        assert!(!First.is_valid(&json!({})));
        assert_eq!(
            Schema(&Schemas, &json!({"$ref":"https://example.com/schema"}))
                .unwrap_err()
                .Code,
            "Mcp.Config"
        );
    }
}
