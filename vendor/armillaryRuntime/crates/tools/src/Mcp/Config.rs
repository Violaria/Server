use ArmillaryCore::{Fault, Result, digest, Schemas::SchemaCache};
use ArmillaryProtocol::{McpTransportKind, SideEffect};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
};

pub const MAX_MESSAGE: usize = 1_048_576;
pub const MAX_TOOLS: usize = 256;
pub const MODERN: &str = "2026-07-28";
pub const VERSIONS: &[&str] = &[
    "2024-11-05",
    "2025-03-26",
    "2025-06-18",
    "2025-11-25",
    MODERN,
];
/// The first revision that defines the Streamable HTTP transport. Revisions are
/// ISO dates, so they order as text.
pub const STREAMABLE_HTTP_SINCE: &str = "2025-03-26";

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct McpConfig {
    pub id: String,
    pub protocolVersion: String,
    pub transport: McpTransport,
    pub workspaces: Vec<String>,
    pub timeoutSeconds: u64,
    pub maxConnections: usize,
    #[serde(default)]
    pub tools: Vec<McpBinding>,
    /// Whether the resources of the server are offered to its workspaces.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub resources: bool,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
pub enum McpTransport {
    #[serde(rename_all = "camelCase")]
    Stdio {
        program: crate::Executable,
        directory: PathBuf,
        #[serde(default)]
        arguments: Vec<String>,
        files: BTreeMap<String, String>,
        #[serde(default)]
        environment: BTreeMap<String, String>,
        #[serde(default)]
        secretEnvironment: BTreeMap<String, String>,
    },
    #[serde(rename_all = "camelCase")]
    StreamableHttp {
        endpoint: String,
        #[serde(default)]
        headerSecrets: BTreeMap<String, String>,
        /// How to sign in with the operator's enterprise identity.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        enterprise: Option<super::Enterprise::EnterpriseIdentity>,
    },
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct McpBinding {
    pub name: String,
    pub description: String,
    pub descriptor: Value,
    pub sideEffect: SideEffect,
}
pub fn fault(code: &str, message: &str) -> Fault {
    Fault::new(code, message)
}
pub fn validId(id: &str, max: usize) -> bool {
    !id.is_empty()
        && id.len() <= max
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
}
pub fn descriptorDigest(value: &Value) -> String {
    digest(&serde_json::to_vec(value).expect("JSON descriptor"))
}
/// The validator of one admitted schema. Admission bounds size and nesting and
/// keeps references local; compilation is shared by content through `schemas`.
pub fn schema(schemas: &SchemaCache, value: &Value) -> Result<Arc<jsonschema::Validator>> {
    fn inspect(value: &Value, depth: usize) -> Result<()> {
        if depth > 32 {
            return Err(fault("mcp.limit", "MCP schema nesting exceeds the limit"));
        }
        match value {
            Value::Object(map) => {
                for (key, value) in map {
                    if ["$ref", "$dynamicRef", "$recursiveRef"].contains(&key.as_str())
                        && !value.as_str().is_some_and(|text| text.starts_with('#'))
                    {
                        return Err(fault(
                            "mcp.config",
                            "MCP schemas cannot reference external resources",
                        ));
                    }
                    inspect(value, depth + 1)?;
                }
            }
            Value::Array(items) => {
                for item in items {
                    inspect(item, depth + 1)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    if serde_json::to_vec(value).map_or(true, |value| value.len() > crate::Limits::MCP_SCHEMA_BYTES)
    {
        return Err(fault("mcp.limit", "MCP schema is too large"));
    }
    inspect(value, 0)?;
    schemas
        .compiled(value)
        .map_err(|_| fault("mcp.config", "MCP JSON Schema is invalid or unsupported"))
}
pub fn validateDescriptor(schemas: &SchemaCache, value: &Value) -> Result<()> {
    let Some(name) = value.get("name").and_then(Value::as_str) else {
        return Err(fault("mcp.protocol", "Tool descriptor has no name"));
    };
    if name.is_empty()
        || name.len() > crate::Limits::MCP_TOOL_NAME_BYTES
        || name.chars().any(char::is_control)
        || serde_json::to_vec(value).map_or(true, |value| {
            value.len() > crate::Limits::MCP_DESCRIPTOR_BYTES
        })
        || value.pointer("/inputSchema/type").and_then(Value::as_str) != Some("object")
    {
        return Err(fault(
            "mcp.protocol",
            "Tool descriptor is invalid or exceeds limits",
        ));
    }
    schema(schemas, &value["inputSchema"])?;
    if let Some(output) = value.get("outputSchema") {
        schema(schemas, output)?;
    }
    Ok(())
}
impl McpConfig {
    pub fn validate(
        &self,
        secrets: &BTreeMap<String, PathBuf>,
        schemas: &SchemaCache,
    ) -> Result<()> {
        if !validId(&self.id, crate::Limits::MCP_SERVER_ID_BYTES)
            || !VERSIONS.contains(&self.protocolVersion.as_str())
            || !(1..=crate::Limits::MCP_TIMEOUT_SECONDS).contains(&self.timeoutSeconds)
            || !(1..=crate::Limits::MCP_CONNECTIONS).contains(&self.maxConnections)
            || self.workspaces.is_empty()
            || self.workspaces.len() > crate::Limits::MCP_WORKSPACES
            || self
                .workspaces
                .iter()
                .any(|workspace| !validId(workspace, crate::Limits::MCP_WORKSPACE_ID_BYTES))
            || self.tools.len() > MAX_TOOLS
        {
            return Err(fault(
                "mcp.config",
                "Invalid MCP ID, protocol, timeout, capacity or workspace policy",
            ));
        }
        match &self.transport {
            McpTransport::Stdio {
                program,
                directory,
                arguments,
                files,
                environment,
                secretEnvironment,
            } => {
                if !program.path.is_absolute()
                    || !directory.is_absolute()
                    || arguments.len() > crate::Limits::MCP_ARGUMENTS
                    || arguments.iter().any(|argument| {
                        argument.len() > crate::Limits::MCP_ARGUMENT_BYTES
                            || argument.contains('\0')
                    })
                    || files.is_empty()
                    || files.len() > crate::Limits::MCP_PINNED_FILES
                    || environment.len() + secretEnvironment.len()
                        > crate::Limits::MCP_ENVIRONMENT_VARIABLES
                    || environment.iter().any(|(key, value)| {
                        !validEnv(key)
                            || value.len() > crate::Limits::MCP_ENVIRONMENT_VALUE_BYTES
                            || value.contains('\0')
                    })
                    || secretEnvironment
                        .keys()
                        .any(|key| !validEnv(key) || environment.contains_key(key))
                {
                    return Err(fault("mcp.config", "Invalid MCP subprocess configuration"));
                }
                for key in secretEnvironment.values() {
                    checkSecret(key, secrets)?;
                }
                verifyProgram(program)?;
                verifyFiles(directory, files)?;
            }
            McpTransport::StreamableHttp {
                endpoint,
                headerSecrets,
                enterprise,
            } => {
                if let Some(identity) = enterprise {
                    identity.validate()?;
                    for key in identity.secrets() {
                        checkSecret(key, secrets)?;
                    }
                    if headerSecrets
                        .keys()
                        .any(|name| name.eq_ignore_ascii_case("authorization"))
                    {
                        return Err(fault(
                            "mcp.config",
                            "Enterprise sign-in sets the Authorization header",
                        ));
                    }
                }
                if self.protocolVersion.as_str() < STREAMABLE_HTTP_SINCE {
                    return Err(fault(
                        "mcp.transportRevision",
                        "Streamable HTTP requires MCP revision 2025-03-26 or later",
                    ));
                }
                endpointUrl(endpoint)?;
                if headerSecrets.len() > 16 {
                    return Err(fault("mcp.config", "Too many MCP credential headers"));
                }
                let mut names = std::collections::BTreeSet::new();
                for (name, key) in headerSecrets {
                    let header = reqwest::header::HeaderName::from_bytes(name.as_bytes())
                        .map_err(|_| fault("mcp.config", "Invalid MCP credential header"))?;
                    if !names.insert(header.as_str().to_owned())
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
                        .contains(&header.as_str())
                        || header.as_str().starts_with("mcp-")
                    {
                        return Err(fault(
                            "mcp.config",
                            "Credential header cannot override MCP transport headers",
                        ));
                    }
                    checkSecret(key, secrets)?;
                }
            }
        }
        let mut names = std::collections::BTreeSet::new();
        for tool in &self.tools {
            if !validId(&tool.name, crate::Limits::MCP_BINDING_NAME_BYTES)
                || tool.description.trim().is_empty()
                || tool.description.len() > crate::Limits::MCP_DESCRIPTION_BYTES
                || tool.sideEffect == SideEffect::Idempotent
            {
                return Err(fault(
                    "mcp.config",
                    "MCP bindings need names, descriptions and none/reconcile effect policy",
                ));
            }
            validateDescriptor(schemas, &tool.descriptor)?;
            if !names.insert(&tool.name) {
                return Err(fault("mcp.config", "Duplicate local MCP tool name"));
            }
            if self.protocolVersion == MODERN
                && matches!(self.transport, McpTransport::StreamableHttp { .. })
            {
                super::Headers::fields(&tool.descriptor["inputSchema"])?;
            }
        }
        Ok(())
    }
    pub fn kind(&self) -> McpTransportKind {
        match self.transport {
            McpTransport::Stdio { .. } => McpTransportKind::Stdio,
            McpTransport::StreamableHttp { .. } => McpTransportKind::StreamableHttp,
        }
    }
    pub fn verifyFiles(&self) -> Result<()> {
        if let McpTransport::Stdio {
            program,
            directory,
            files,
            ..
        } = &self.transport
        {
            verifyProgram(program)?;
            verifyFiles(directory, files)?;
        }
        Ok(())
    }
}
fn verifyProgram(program: &crate::Executable) -> Result<()> {
    use std::io::Read;
    if !program.path.is_absolute()
        || program.sha256.len() != 64
        || !program
            .sha256
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(fault(
            "mcp.config",
            "MCP executable requires an absolute path and SHA-256",
        ));
    }
    let file = std::fs::File::open(&program.path)
        .map_err(|_| fault("mcp.config", "MCP executable is unavailable"))?;
    use std::os::unix::fs::PermissionsExt;
    let metadata = file
        .metadata()
        .map_err(|_| fault("mcp.config", "MCP executable metadata is unavailable"))?;
    if !metadata.is_file() || metadata.permissions().mode() & 0o111 == 0 {
        return Err(fault(
            "mcp.config",
            "MCP executable is not a regular executable file",
        ));
    }
    let mut bytes = Vec::new();
    file.take(crate::Limits::MCP_PINNED_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| fault("mcp.config", "Cannot verify MCP executable"))?;
    if bytes.len() as u64 > crate::Limits::MCP_PINNED_FILE_BYTES || digest(&bytes) != program.sha256
    {
        return Err(fault(
            "mcp.contractChanged",
            "Pinned MCP executable changed or exceeds its limit",
        ));
    }
    Ok(())
}
fn validEnv(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= crate::Limits::MCP_ENVIRONMENT_NAME_BYTES
        && key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}
fn checkSecret(key: &str, secrets: &BTreeMap<String, PathBuf>) -> Result<()> {
    if !secrets.get(key).is_some_and(|path| path.is_absolute()) {
        return Err(fault(
            "mcp.secret",
            "MCP secret reference is not configured",
        ));
    }
    Ok(())
}
pub fn endpointUrl(endpoint: &str) -> Result<reqwest::Url> {
    let url =
        reqwest::Url::parse(endpoint).map_err(|_| fault("mcp.config", "Invalid MCP endpoint"))?;
    if !["http", "https"].contains(&url.scheme())
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(fault(
            "mcp.config",
            "MCP endpoint must be HTTP(S) without credentials, query or fragment",
        ));
    }
    Ok(url)
}
fn verifyFiles(directory: &Path, files: &BTreeMap<String, String>) -> Result<()> {
    let root = directory
        .canonicalize()
        .map_err(|_| fault("mcp.config", "MCP subprocess directory is unavailable"))?;
    for (name, expected) in files {
        let file = root
            .join(name)
            .canonicalize()
            .map_err(|_| fault("mcp.contractChanged", "Pinned MCP file is unavailable"))?;
        if Path::new(name).is_absolute()
            || !file.starts_with(&root)
            || file.metadata().map_or(true, |metadata| {
                !metadata.is_file() || metadata.len() > crate::Limits::MCP_PINNED_FILE_BYTES
            })
        {
            return Err(fault(
                "mcp.config",
                "MCP pinned file is outside its directory or exceeds limits",
            ));
        }
        use std::io::Read;
        let file = std::fs::File::open(file)
            .map_err(|_| fault("mcp.contractChanged", "Pinned MCP file is unreadable"))?;
        let mut bytes = Vec::new();
        file.take(crate::Limits::MCP_PINNED_FILE_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| fault("mcp.contractChanged", "Pinned MCP file is unreadable"))?;
        if bytes.len() as u64 > crate::Limits::MCP_PINNED_FILE_BYTES {
            return Err(fault("mcp.limit", "Pinned MCP file exceeds its limit"));
        }
        if digest(&bytes) != *expected {
            return Err(fault("mcp.contractChanged", "Pinned MCP file changed"));
        }
    }
    Ok(())
}
pub async fn secret(key: &str, secrets: &BTreeMap<String, PathBuf>) -> Result<String> {
    let path = secrets
        .get(key)
        .ok_or_else(|| fault("mcp.secret", "MCP secret reference is unavailable"))?;
    use tokio::io::AsyncReadExt;
    let file = tokio::fs::File::open(path)
        .await
        .map_err(|_| fault("mcp.secret", "MCP secret file is unavailable"))?;
    let meta = file
        .metadata()
        .await
        .map_err(|_| fault("mcp.secret", "MCP secret file is unavailable"))?;
    use std::os::unix::fs::PermissionsExt;
    if !meta.is_file()
        || meta.len() > crate::Limits::MCP_SECRET_BYTES
        || meta.permissions().mode() & 0o077 != 0
    {
        return Err(fault(
            "mcp.secret",
            "MCP secret file has invalid size or permissions",
        ));
    }
    let mut value = String::new();
    file.take(crate::Limits::MCP_SECRET_BYTES + 1)
        .read_to_string(&mut value)
        .await
        .map_err(|_| fault("mcp.secret", "MCP secret file is unreadable"))?;
    if value.len() as u64 > crate::Limits::MCP_SECRET_BYTES {
        return Err(fault("mcp.secret", "MCP secret file exceeds its limit"));
    }
    let value = value.trim();
    if value.is_empty() || value.contains(['\r', '\n', '\0']) {
        return Err(fault("mcp.secret", "MCP secret must be one nonempty line"));
    }
    Ok(value.into())
}

#[cfg(test)]
mod Tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn streamableHttpRejectsRevisionsThatPredateTheTransport() {
        let validated = |revision: &str| {
            McpConfig {
                id: "remote".into(),
                protocolVersion: revision.into(),
                transport: McpTransport::StreamableHttp {
                    endpoint: "http://localhost/mcp".into(),
                    headerSecrets: BTreeMap::new(),
                    enterprise: None,
                },
                workspaces: vec!["a".into()],
                timeoutSeconds: 1,
                maxConnections: 1,
                tools: vec![],
                resources: false,
            }
            .validate(&BTreeMap::new(), &SchemaCache::default())
        };
        assert_eq!(
            validated("2024-11-05").unwrap_err().code,
            "mcp.transportRevision"
        );
        for revision in &VERSIONS[1..] {
            validated(revision).unwrap();
        }
    }
    #[test]
    fn admittedSchemasCompileOncePerContentAndExternalReferencesStayRefused() {
        let schemas = SchemaCache::default();
        let first = schema(&schemas, &json!({"type":"object","required":["a"]})).unwrap();
        let again = schema(
            &schemas,
            &serde_json::from_str(r#"{"required":["a"],"type":"object"}"#).unwrap(),
        )
        .unwrap();
        assert!(Arc::ptr_eq(&first, &again));
        assert!(!first.is_valid(&json!({})));
        assert_eq!(
            schema(&schemas, &json!({"$ref":"https://example.com/schema"}))
                .unwrap_err()
                .code,
            "mcp.config"
        );
    }
}
