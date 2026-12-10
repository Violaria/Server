use super::{Config::*, Resources, Wire::Connection};
use ArmillaryCore::{Result, SessionContext, ToolSpec, Schemas::SchemaCache};
use ArmillaryProtocol::{
    McpConnectionList, McpConnectionState, McpConnectionView, McpDiscovery, SideEffect, ToolCall,
    ToolResult,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

struct Slot {
    connection: AsyncMutex<Option<Connection>>,
    cancel: CancellationToken,
    _permit: OwnedSemaphorePermit,
}
struct Entry {
    config: McpConfig,
    capacity: Arc<Semaphore>,
    slots: Mutex<BTreeMap<String, Arc<Slot>>>,
    state: AtomicU8,
}
struct Binding {
    entry: Arc<Entry>,
    config: McpBinding,
    validator: Arc<jsonschema::Validator>,
    spec: ToolSpec,
}
/// A tool of the registry itself, over the resources of its servers.
struct ResourceTool {
    spec: ToolSpec,
    validator: Arc<jsonschema::Validator>,
}
/// What an operation does on the connection of a Session.
enum Work<'a> {
    Prepare(&'a McpBinding),
    Call(&'a McpBinding, &'a Value),
    Resources,
    ReadResource(&'a str),
}
pub struct Mcp {
    entries: BTreeMap<String, Arc<Entry>>,
    bindings: BTreeMap<String, Binding>,
    resourceTools: BTreeMap<String, ResourceTool>,
    secrets: BTreeMap<String, PathBuf>,
    /// Compiled tool schemas of every server and connection of this registry.
    schemas: Arc<SchemaCache>,
    stop: CancellationToken,
}
impl Mcp {
    pub fn new(configs: Vec<McpConfig>, secrets: BTreeMap<String, PathBuf>) -> Result<Self> {
        if configs.len() > 64 {
            return Err(fault("mcp.config", "Too many MCP servers"));
        }
        let schemas = Arc::new(SchemaCache::default());
        let mut resourceTools = BTreeMap::new();
        for spec in Resources::specs(&configs) {
            let validator = schema(&schemas, &spec.inputSchema)?;
            resourceTools.insert(spec.name.clone(), ResourceTool { spec, validator });
        }
        let mut entries = BTreeMap::new();
        let mut bindings = BTreeMap::new();
        for config in configs {
            config.validate(&secrets, &schemas)?;
            let implementationDigest = format!(
                "armillaryMcp:{}",
                ArmillaryCore::digest(&serde_json::to_vec(&config).expect("MCP config"))
            );
            let entry = Arc::new(Entry {
                capacity: Arc::new(Semaphore::new(config.maxConnections)),
                config,
                slots: Mutex::new(BTreeMap::new()),
                state: AtomicU8::new(0),
            });
            for binding in &entry.config.tools {
                let spec = ToolSpec {
                    name: binding.name.clone(),
                    description: binding.description.clone(),
                    inputSchema: binding.descriptor["inputSchema"].clone(),
                    outputSchema: json!({"type":"object","required":["content"],"properties":{"content":{"type":"array"},"structuredContent":{"type":"object"},"isError":{"type":"boolean"}}}),
                    sideEffect: binding.sideEffect.clone(),
                    implementationDigest: implementationDigest.clone(),
                    attributes: ArmillaryCore::ToolAttributePolicy::byEffect("mcp", &binding.sideEffect),
                };
                let compiled = Binding {
                    entry: entry.clone(),
                    config: binding.clone(),
                    validator: schema(&schemas, &binding.descriptor["inputSchema"])?,
                    spec,
                };
                if resourceTools.contains_key(&binding.name)
                    || bindings.insert(binding.name.clone(), compiled).is_some()
                {
                    return Err(fault(
                        "tool.duplicate",
                        "MCP local tool names must be unique",
                    ));
                }
            }
            if entries.insert(entry.config.id.clone(), entry).is_some() {
                return Err(fault("mcp.config", "MCP server IDs must be unique"));
            }
        }
        Ok(Self {
            entries,
            bindings,
            resourceTools,
            secrets,
            schemas,
            stop: CancellationToken::new(),
        })
    }
    pub fn contains(&self, name: &str) -> bool {
        self.bindings.contains_key(name) || self.resourceTools.contains_key(name)
    }
    pub fn describe(&self) -> Vec<ToolSpec> {
        self.bindings
            .values()
            .map(|binding| &binding.spec)
            .chain(self.resourceTools.values().map(|tool| &tool.spec))
            .cloned()
            .collect()
    }
    pub fn validate(&self, call: &ToolCall) -> Result<ToolSpec> {
        let (spec, validator) = match self.resourceTools.get(&call.name) {
            Some(tool) => (&tool.spec, &tool.validator),
            None => {
                let binding = self.binding(call)?;
                (&binding.spec, &binding.validator)
            }
        };
        if serde_json::to_vec(&call.arguments).map_or(true, |value| value.len() > MAX_MESSAGE / 2)
            || !validator.is_valid(&call.arguments)
        {
            return Err(fault(
                "tool.invalidArguments",
                "MCP tool arguments do not match the pinned schema or size limit",
            ));
        }
        Ok(spec.clone())
    }
    pub fn validateFor(&self, context: &SessionContext, call: &ToolCall) -> Result<ToolSpec> {
        let spec = self.validate(call)?;
        if self.resourceTools.contains_key(&call.name) {
            if let Some(server) = call.arguments["server"].as_str()
                && !self
                    .resourceServers(context)
                    .any(|entry| entry.config.id == server)
            {
                return Err(fault(
                    "mcp.unknown",
                    "No MCP server of this ID offers resources to the workspace",
                ));
            }
            return Ok(spec);
        }
        let binding = self.binding(call)?;
        if !binding
            .entry
            .config
            .workspaces
            .contains(&context.workspaceId)
        {
            return Err(fault(
                "workspace.notAuthorized",
                "Workspace is not authorized for this MCP server",
            ));
        }
        if spec.sideEffect == SideEffect::Reconcile
            && !context
                .snapshot
                .recipe
                .permissions
                .requireApproval
                .contains(&call.name)
        {
            return Err(fault(
                "tool.approvalRequired",
                "Effectful MCP tools require explicit approval policy",
            ));
        }
        Ok(spec)
    }
    /// The servers whose resources a Session may read.
    fn resourceServers<'a>(
        &'a self,
        context: &'a SessionContext,
    ) -> impl Iterator<Item = &'a Arc<Entry>> {
        self.entries.values().filter(|entry| {
            entry.config.resources && entry.config.workspaces.contains(&context.workspaceId)
        })
    }
    /// Runs a resource tool. A server that cannot be asked is named when all are listed.
    async fn resources(&self, context: &SessionContext, call: &ToolCall) -> Result<Value> {
        let server = call.arguments["server"].as_str();
        let uri = call.arguments["uri"].as_str();
        let mut content = Vec::new();
        let mut unavailable = Vec::new();
        for entry in self.resourceServers(context) {
            let id = &entry.config.id;
            if server.is_some_and(|server| server != id) {
                continue;
            }
            let work = match uri {
                Some(uri) => Work::ReadResource(uri),
                None => Work::Resources,
            };
            match self.operate(context, entry, work).await {
                Ok(Some(Value::Array(found))) => {
                    content.extend(found.into_iter().map(|mut item| {
                        item["server"] = json!(id);
                        item
                    }));
                }
                Ok(_) => {}
                Err((error, _)) if server.is_some() || context.control.cancel.is_cancelled() => {
                    return Err(error);
                }
                Err((error, _)) => {
                    unavailable
                        .push(json!({"server":id,"code":error.code,"message":error.message}));
                }
            }
        }
        let mut result = json!({"content":content});
        if !unavailable.is_empty() {
            result["unavailable"] = json!(unavailable);
        }
        Ok(result)
    }
    fn binding(&self, call: &ToolCall) -> Result<&Binding> {
        self.bindings
            .get(&call.name)
            .ok_or_else(|| fault("tool.unknown", "MCP tool is not configured"))
    }
    pub fn list(&self) -> McpConnectionList {
        McpConnectionList {
            items: self
                .entries
                .values()
                .map(|entry| McpConnectionView {
                    id: entry.config.id.clone(),
                    transport: entry.config.kind(),
                    protocolVersion: entry.config.protocolVersion.clone(),
                    workspaces: entry.config.workspaces.clone(),
                    tools: entry
                        .config
                        .tools
                        .iter()
                        .map(|tool| tool.name.clone())
                        .collect(),
                    activeConnections: (entry.config.maxConnections
                        - entry.capacity.available_permits())
                        as u64,
                    maxConnections: entry.config.maxConnections as u64,
                    timeoutSeconds: entry.config.timeoutSeconds,
                    state: match entry.state.load(Ordering::Relaxed) {
                        1 => McpConnectionState::Connected,
                        2 => McpConnectionState::Unavailable,
                        _ => McpConnectionState::Idle,
                    },
                })
                .collect(),
        }
    }
    pub async fn probe(&self, id: &str) -> Result<McpDiscovery> {
        let entry = self
            .entries
            .get(id)
            .ok_or_else(|| fault("mcp.unknown", "MCP server is not configured"))?;
        let _permit = entry
            .capacity
            .clone()
            .try_acquire_owned()
            .map_err(|_| fault("mcp.capacity", "MCP connection capacity is exhausted"))?;
        let work = async {
            let mut connection =
                Connection::open(&entry.config, &self.secrets, self.schemas.clone()).await?;
            connection.discover(id).await
        };
        let result = tokio::select! {biased;_=self.stop.cancelled()=>Err(fault("mcp.closed","MCP Host is stopping")),result=tokio::time::timeout(Duration::from_secs(entry.config.timeoutSeconds),work)=>result.map_err(|_|fault("mcp.timeout","MCP probe timed out"))?};
        if entry.slots.lock().expect("MCP slots").is_empty() {
            entry
                .state
                .store(if result.is_ok() { 0 } else { 2 }, Ordering::Relaxed);
        }
        result
    }
    pub fn preview(
        &self,
        context: &SessionContext,
        call: &ToolCall,
    ) -> Result<Option<ArmillaryProtocol::ToolPreview>> {
        let spec = self.validateFor(context, call)?;
        if spec.sideEffect == SideEffect::None {
            return Ok(None);
        }
        let binding = self.binding(call)?;
        let mcp = ArmillaryProtocol::McpCallPreview {
            serverId: binding.entry.config.id.clone(),
            remoteName: binding.config.descriptor["name"]
                .as_str()
                .expect("validated name")
                .into(),
            protocolVersion: binding.entry.config.protocolVersion.clone(),
            workspaceId: context.workspaceId.clone(),
            descriptorDigest: descriptorDigest(&binding.config.descriptor),
            implementationDigest: spec.implementationDigest,
            argumentsDigest: ArmillaryCore::digest(
                &ArmillaryCore::StableJson::toVec(&call.arguments).expect("JSON arguments"),
            ),
        };
        Ok(Some(ArmillaryProtocol::ToolPreview::Mcp(
            ArmillaryProtocol::McpToolPreview {
                kind: "mcp".into(),
                digest: ArmillaryCore::digest(
                    &ArmillaryCore::StableJson::toVec(&json!(mcp)).expect("JSON preview"),
                ),
                mcp,
            },
        )))
    }
    pub async fn prepare(&self, context: &SessionContext, call: &ToolCall) -> Result<()> {
        self.validateFor(context, call)?;
        if self.resourceTools.contains_key(&call.name) {
            return Ok(());
        }
        let binding = self.binding(call)?;
        self.operate(context, &binding.entry, Work::Prepare(&binding.config))
            .await
            .map(|_| ())
            .map_err(|(error, _)| error)
    }
    pub async fn invoke(&self, context: &SessionContext, call: &ToolCall) -> Result<ToolResult> {
        // Errors before dispatch are confirmed failures. After dispatch an Err is
        // intentionally retained so core's Reconcile journal records effect_unknown.
        if let Err(error) = self.validateFor(context, call) {
            return Ok(crate::fileFailure(call, error));
        }
        if self.resourceTools.contains_key(&call.name) {
            return Ok(match self.resources(context, call).await {
                Ok(content) => ToolResult {
                    skill: None,
                    callId: call.id.clone(),
                    name: call.name.clone(),
                    isError: false,
                    content,
                    artifacts: vec![],
                    receipt: None,
                },
                Err(error) => crate::fileFailure(call, error),
            });
        }
        let binding = self.binding(call)?;
        let work = Work::Call(&binding.config, &call.arguments);
        match self.operate(context, &binding.entry, work).await {
            Ok(Some(content)) => Ok(ToolResult {
                skill: None,
                callId: call.id.clone(),
                name: call.name.clone(),
                isError: content["isError"] == true,
                content,
                artifacts: vec![],
                receipt: None,
            }),
            Ok(None) => unreachable!("invocation returns content"),
            Err((error, false)) => Ok(crate::fileFailure(call, error)),
            Err((error, true)) => Err(error),
        }
    }
    async fn operate(
        &self,
        context: &SessionContext,
        entry: &Arc<Entry>,
        task: Work<'_>,
    ) -> std::result::Result<Option<Value>, (ArmillaryCore::Fault, bool)> {
        let slot = {
            let mut slots = entry.slots.lock().expect("MCP slots");
            if self.stop.is_cancelled() || context.control.cancel.is_cancelled() {
                return Err((ArmillaryCore::Fault::cancelled(), false));
            }
            if let Some(slot) = slots.get(&context.sessionId) {
                slot.clone()
            } else {
                let permit = entry.capacity.clone().try_acquire_owned().map_err(|_| {
                    (
                        fault("mcp.capacity", "MCP connection capacity is exhausted"),
                        false,
                    )
                })?;
                let slot = Arc::new(Slot {
                    connection: AsyncMutex::new(None),
                    cancel: CancellationToken::new(),
                    _permit: permit,
                });
                slots.insert(context.sessionId.clone(), slot.clone());
                slot
            }
        };
        let mut guard = tokio::select! {biased;_=self.stop.cancelled()=>return Err((ArmillaryCore::Fault::cancelled(),false)),_=context.control.cancel.cancelled()=>return Err((ArmillaryCore::Fault::cancelled(),false)),_=slot.cancel.cancelled()=>return Err((ArmillaryCore::Fault::cancelled(),false)),guard=tokio::time::timeout(Duration::from_secs(entry.config.timeoutSeconds),slot.connection.lock())=>guard.map_err(|_|(fault("mcp.timeout","MCP connection is busy"),false))?};
        // The connection leaves the cache before any await. Dropping this future
        // destroys it instead of letting the next caller read an old response.
        let mut connection = guard.take();
        let mut dispatched = false;
        let work = async {
            entry.config.verifyFiles()?;
            if connection.is_none() {
                connection = Some(
                    Connection::open(&entry.config, &self.secrets, self.schemas.clone()).await?,
                );
            }
            let activeConnection = connection.as_mut().expect("opened");
            let (binding, arguments) = match task {
                Work::Resources => {
                    return activeConnection
                        .resources()
                        .await
                        .map(|found| Some(Value::Array(found)));
                }
                Work::ReadResource(uri) => {
                    return activeConnection
                        .readResource(uri)
                        .await
                        .map(|found| Some(Value::Array(found)));
                }
                Work::Prepare(binding) => (binding, None),
                Work::Call(binding, arguments) => (binding, Some(arguments)),
            };
            activeConnection
                .verify(&entry.config.id, &binding.descriptor)
                .await?;
            let Some(arguments) = arguments else {
                return Ok(None);
            };
            let extra = activeConnection.callHeaders(&binding.descriptor, arguments)?;
            if context.control.cancel.is_cancelled()
                || slot.cancel.is_cancelled()
                || self.stop.is_cancelled()
            {
                return Err(ArmillaryCore::Fault::cancelled());
            }
            dispatched = true;
            activeConnection
                .call(&binding.descriptor, arguments, extra)
                .await
                .map(Some)
        };
        // An MCP operation that outlives its configured time budget becomes a timeout fault.
        let result = tokio::select! {biased;_=self.stop.cancelled()=>Err(ArmillaryCore::Fault::cancelled()),_=context.control.cancel.cancelled()=>Err(ArmillaryCore::Fault::cancelled()),_=slot.cancel.cancelled()=>Err(ArmillaryCore::Fault::cancelled()),result=tokio::time::timeout(Duration::from_secs(entry.config.timeoutSeconds),work)=>result.unwrap_or_else(|_|Err(fault("mcp.timeout","MCP operation timed out")))};
        if result.is_ok() && !slot.cancel.is_cancelled() && !self.stop.is_cancelled() {
            *guard = connection;
            entry.state.store(1, Ordering::Relaxed);
        } else {
            if let Some(activeConnection) = connection.as_mut() {
                activeConnection.cancel().await;
            }
            entry.state.store(2, Ordering::Relaxed);
            let mut slots = entry.slots.lock().expect("MCP slots");
            if slots
                .get(&context.sessionId)
                .is_some_and(|sessionId| Arc::ptr_eq(sessionId, &slot))
            {
                slots.remove(&context.sessionId);
                slot.cancel.cancel();
            }
        }
        result.map_err(|error| (error, dispatched))
    }
    pub async fn closeSession(&self, id: &str) {
        for entry in self.entries.values() {
            let slot = entry.slots.lock().expect("MCP slots").remove(id);
            if let Some(slot) = slot {
                slot.cancel.cancel();
                slot.connection.lock().await.take();
            }
            if entry.capacity.available_permits() == entry.config.maxConnections {
                entry.state.store(0, Ordering::Relaxed);
            }
        }
    }
    pub async fn shutdown(&self) {
        self.stop.cancel();
        for entry in self.entries.values() {
            let slots = std::mem::take(&mut *entry.slots.lock().expect("MCP slots"));
            for slot in slots.values() {
                slot.cancel.cancel();
            }
            for slot in slots.into_values() {
                slot.connection.lock().await.take();
            }
            entry.state.store(0, Ordering::Relaxed);
        }
    }
}
