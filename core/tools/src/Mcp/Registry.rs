use super::{Config::*, Resources, Wire::Connection};
use ArmillaryProtocol::{
    McpConnectionList, McpConnectionState, McpConnectionView, McpDiscovery, SideEffect, ToolCall,
    ToolResult,
};
use ArmillaryServerPorts::{Result, Schemas::SchemaCache, SessionContext, ToolSpec};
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
    Connection: AsyncMutex<Option<Connection>>,
    Cancel: CancellationToken,
    _Permit: OwnedSemaphorePermit,
}
struct Entry {
    Config: McpConfig,
    Capacity: Arc<Semaphore>,
    Slots: Mutex<BTreeMap<String, Arc<Slot>>>,
    State: AtomicU8,
}
struct Binding {
    Entry: Arc<Entry>,
    Config: McpBinding,
    Validator: Arc<jsonschema::Validator>,
    Spec: ToolSpec,
}
/// A tool of the registry itself, over the resources of its servers.
struct ResourceTool {
    Spec: ToolSpec,
    Validator: Arc<jsonschema::Validator>,
}
/// What an operation does on the connection of a Session.
enum Work<'a> {
    Prepare(&'a McpBinding),
    Call(&'a McpBinding, &'a Value),
    Resources,
    ReadResource(&'a str),
}
pub struct Mcp {
    Entries: BTreeMap<String, Arc<Entry>>,
    Bindings: BTreeMap<String, Binding>,
    ResourceTools: BTreeMap<String, ResourceTool>,
    Secrets: BTreeMap<String, PathBuf>,
    /// Compiled tool schemas of every server and connection of this registry.
    Schemas: Arc<SchemaCache>,
    Stop: CancellationToken,
}
impl Mcp {
    pub fn New(Configs: Vec<McpConfig>, Secrets: BTreeMap<String, PathBuf>) -> Result<Self> {
        if Configs.len() > 64 {
            return Err(Fault("Mcp.Config", "Too many MCP servers"));
        }
        let Schemas = Arc::new(SchemaCache::default());
        let mut ResourceTools = BTreeMap::new();
        for Spec in Resources::Specs(&Configs) {
            let Validator = Schema(&Schemas, &Spec.InputSchema)?;
            ResourceTools.insert(Spec.Name.clone(), ResourceTool { Spec, Validator });
        }
        let mut Entries = BTreeMap::new();
        let mut Bindings = BTreeMap::new();
        for Config in Configs {
            Config.Validate(&Secrets, &Schemas)?;
            let ImplementationDigest = format!(
                "armillaryMcp:{}",
                ArmillaryServerPorts::Digest(&serde_json::to_vec(&Config).expect("MCP config"))
            );
            let Entry = Arc::new(Entry {
                Capacity: Arc::new(Semaphore::new(Config.MaxConnections)),
                Config,
                Slots: Mutex::new(BTreeMap::new()),
                State: AtomicU8::new(0),
            });
            for Binding in &Entry.Config.Tools {
                let Spec = ToolSpec {
                    Freeform: None,
                    Name: Binding.Name.clone(),
                    Description: Binding.Description.clone(),
                    InputSchema: Binding.Descriptor["inputSchema"].clone(),
                    OutputSchema: json!({"type":"object","required":["content"],"properties":{"content":{"type":"array"},"structuredContent":{"type":"object"},"isError":{"type":"boolean"}}}),
                    SideEffect: Binding.SideEffect.clone(),
                    ImplementationDigest: ImplementationDigest.clone(),
                    Attributes: ArmillaryServerPorts::ToolAttributePolicy::ByEffect(
                        "Mcp",
                        &Binding.SideEffect,
                    ),
                };
                let Compiled = Binding {
                    Entry: Entry.clone(),
                    Config: Binding.clone(),
                    Validator: Schema(&Schemas, &Binding.Descriptor["inputSchema"])?,
                    Spec,
                };
                if ResourceTools.contains_key(&Binding.Name)
                    || Bindings.insert(Binding.Name.clone(), Compiled).is_some()
                {
                    return Err(Fault(
                        "Tool.Duplicate",
                        "MCP local tool names must be unique",
                    ));
                }
            }
            if Entries.insert(Entry.Config.Id.clone(), Entry).is_some() {
                return Err(Fault("Mcp.Config", "MCP server IDs must be unique"));
            }
        }
        Ok(Self {
            Entries,
            Bindings,
            ResourceTools,
            Secrets,
            Schemas,
            Stop: CancellationToken::new(),
        })
    }
    pub fn Contains(&self, Name: &str) -> bool {
        self.Bindings.contains_key(Name) || self.ResourceTools.contains_key(Name)
    }
    /// Whether a Session in `workspace` may call the tool: its server names the
    /// workspace, or for a resource tool, some server offering resources does.
    pub fn GrantedTo(&self, Name: &str, Workspace: &str) -> bool {
        let Serves = |Entry: &Entry| Entry.Config.Workspaces.iter().any(|Id| Id == Workspace);
        match self.Bindings.get(Name) {
            Some(Binding) => Serves(&Binding.Entry),
            None => self
                .Entries
                .values()
                .any(|Entry| Entry.Config.Resources && Serves(Entry)),
        }
    }
    pub fn Describe(&self) -> Vec<ToolSpec> {
        self.Bindings
            .values()
            .map(|Binding| &Binding.Spec)
            .chain(self.ResourceTools.values().map(|Tool| &Tool.Spec))
            .cloned()
            .collect()
    }
    pub fn Validate(&self, Call: &ToolCall) -> Result<ToolSpec> {
        let (Spec, Validator) = match self.ResourceTools.get(&Call.Name) {
            Some(Tool) => (&Tool.Spec, &Tool.Validator),
            None => {
                let Binding = self.Binding(Call)?;
                (&Binding.Spec, &Binding.Validator)
            }
        };
        if serde_json::to_vec(&Call.Arguments).map_or(true, |Value| Value.len() > MaxMessage / 2)
            || !Validator.is_valid(&Call.Arguments)
        {
            return Err(Fault(
                "Tool.InvalidArguments",
                "MCP tool arguments do not match the pinned schema or size limit",
            ));
        }
        Ok(Spec.clone())
    }
    pub fn ValidateFor(&self, Context: &SessionContext, Call: &ToolCall) -> Result<ToolSpec> {
        let Spec = self.Validate(Call)?;
        if self.ResourceTools.contains_key(&Call.Name) {
            if let Some(Server) = Call.Arguments["Server"].as_str()
                && !self
                    .ResourceServers(Context)
                    .any(|Entry| Entry.Config.Id == Server)
            {
                return Err(Fault(
                    "Mcp.Unknown",
                    "No MCP server of this ID offers resources to the workspace",
                ));
            }
            return Ok(Spec);
        }
        let Binding = self.Binding(Call)?;
        if !Binding
            .Entry
            .Config
            .Workspaces
            .contains(&Context.WorkspaceId)
        {
            return Err(Fault(
                "Workspace.NotAuthorized",
                "Workspace is not authorized for this MCP server",
            ));
        }
        if Spec.SideEffect == SideEffect::Reconcile
            && !Context
                .Snapshot
                .Recipe
                .Permissions
                .RequireApproval
                .contains(&Call.Name)
        {
            return Err(Fault(
                "Tool.ApprovalRequired",
                "Effectful MCP tools require explicit approval policy",
            ));
        }
        Ok(Spec)
    }
    /// The servers whose resources a Session may read.
    fn ResourceServers<'a>(
        &'a self,
        Context: &'a SessionContext,
    ) -> impl Iterator<Item = &'a Arc<Entry>> {
        self.Entries.values().filter(|Entry| {
            Entry.Config.Resources && Entry.Config.Workspaces.contains(&Context.WorkspaceId)
        })
    }
    /// Runs a resource tool. A server that cannot be asked is named when all are listed.
    async fn Resources(&self, Context: &SessionContext, Call: &ToolCall) -> Result<Value> {
        let Server = Call.Arguments["Server"].as_str();
        let Uri = Call.Arguments["Uri"].as_str();
        let mut Content = Vec::new();
        let mut Unavailable = Vec::new();
        for Entry in self.ResourceServers(Context) {
            let Id = &Entry.Config.Id;
            if Server.is_some_and(|Server| Server != Id) {
                continue;
            }
            let Work = match Uri {
                Some(Uri) => Work::ReadResource(Uri),
                None => Work::Resources,
            };
            match self.Operate(Context, Entry, Work).await {
                Ok(Some(Value::Array(Found))) => {
                    Content.extend(Found.into_iter().map(|mut Item| {
                        Item["Server"] = json!(Id);
                        Item
                    }));
                }
                Ok(_) => {}
                Err((Error, _)) if Server.is_some() || Context.Control.Cancel.is_cancelled() => {
                    return Err(Error);
                }
                Err((Error, _)) => {
                    Unavailable
                        .push(json!({"Server":Id,"Code":Error.Code,"Message":Error.Message}));
                }
            }
        }
        let mut Result = json!({"Content":Content});
        if !Unavailable.is_empty() {
            Result["Unavailable"] = json!(Unavailable);
        }
        Ok(Result)
    }
    fn Binding(&self, Call: &ToolCall) -> Result<&Binding> {
        self.Bindings
            .get(&Call.Name)
            .ok_or_else(|| Fault("Tool.Unknown", "MCP tool is not configured"))
    }
    pub fn List(&self) -> McpConnectionList {
        McpConnectionList {
            Items: self
                .Entries
                .values()
                .map(|Entry| McpConnectionView {
                    Id: Entry.Config.Id.clone(),
                    Transport: Entry.Config.Kind(),
                    ProtocolVersion: Entry.Config.ProtocolVersion.clone(),
                    Workspaces: Entry.Config.Workspaces.clone(),
                    Tools: Entry
                        .Config
                        .Tools
                        .iter()
                        .map(|Tool| Tool.Name.clone())
                        .collect(),
                    ActiveConnections: (Entry.Config.MaxConnections
                        - Entry.Capacity.available_permits())
                        as u64,
                    MaxConnections: Entry.Config.MaxConnections as u64,
                    TimeoutSeconds: Entry.Config.TimeoutSeconds,
                    State: match Entry.State.load(Ordering::Relaxed) {
                        1 => McpConnectionState::Connected,
                        2 => McpConnectionState::Unavailable,
                        _ => McpConnectionState::Idle,
                    },
                })
                .collect(),
        }
    }
    pub async fn Probe(&self, Id: &str) -> Result<McpDiscovery> {
        let Entry = self
            .Entries
            .get(Id)
            .ok_or_else(|| Fault("Mcp.Unknown", "MCP server is not configured"))?;
        let _Permit = Entry
            .Capacity
            .clone()
            .try_acquire_owned()
            .map_err(|_| Fault("Mcp.Capacity", "MCP connection capacity is exhausted"))?;
        let Work = async {
            let mut Connection =
                Connection::Open(&Entry.Config, &self.Secrets, self.Schemas.clone()).await?;
            Connection.Discover(Id).await
        };
        let Result = tokio::select! {biased;_=self.Stop.cancelled()=>Err(Fault("Mcp.Closed","MCP Host is stopping")),Result=tokio::time::timeout(Duration::from_secs(Entry.Config.TimeoutSeconds),Work)=>Result.map_err(|_|Fault("Mcp.Timeout","MCP probe timed out"))?};
        if Entry.Slots.lock().expect("MCP slots").is_empty() {
            Entry
                .State
                .store(if Result.is_ok() { 0 } else { 2 }, Ordering::Relaxed);
        }
        Result
    }
    pub fn Preview(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
    ) -> Result<Option<ArmillaryProtocol::ToolPreview>> {
        let Spec = self.ValidateFor(Context, Call)?;
        if Spec.SideEffect == SideEffect::None {
            return Ok(None);
        }
        let Binding = self.Binding(Call)?;
        let Mcp = ArmillaryProtocol::McpCallPreview {
            ServerId: Binding.Entry.Config.Id.clone(),
            RemoteName: Binding.Config.Descriptor["name"]
                .as_str()
                .expect("validated name")
                .into(),
            ProtocolVersion: Binding.Entry.Config.ProtocolVersion.clone(),
            WorkspaceId: Context.WorkspaceId.clone(),
            DescriptorDigest: DescriptorDigest(&Binding.Config.Descriptor),
            ImplementationDigest: Spec.ImplementationDigest,
            ArgumentsDigest: ArmillaryServerPorts::Digest(
                &ArmillaryServerPorts::StableJson::ToVec(&Call.Arguments).expect("JSON arguments"),
            ),
        };
        Ok(Some(ArmillaryProtocol::ToolPreview::Mcp(
            ArmillaryProtocol::McpToolPreview {
                Kind: "Mcp".into(),
                Digest: ArmillaryServerPorts::Digest(
                    &ArmillaryServerPorts::StableJson::ToVec(&json!(Mcp)).expect("JSON preview"),
                ),
                Mcp,
            },
        )))
    }
    pub async fn Prepare(&self, Context: &SessionContext, Call: &ToolCall) -> Result<()> {
        self.ValidateFor(Context, Call)?;
        if self.ResourceTools.contains_key(&Call.Name) {
            return Ok(());
        }
        let Binding = self.Binding(Call)?;
        self.Operate(Context, &Binding.Entry, Work::Prepare(&Binding.Config))
            .await
            .map(|_| ())
            .map_err(|(Error, _)| Error)
    }
    pub async fn Invoke(&self, Context: &SessionContext, Call: &ToolCall) -> Result<ToolResult> {
        // Errors before dispatch are confirmed failures. After dispatch an Err is
        // intentionally retained so core's Reconcile journal records effect_unknown.
        if let Err(Error) = self.ValidateFor(Context, Call) {
            return Ok(crate::FileFailure(Call, Error));
        }
        if self.ResourceTools.contains_key(&Call.Name) {
            return Ok(match self.Resources(Context, Call).await {
                Ok(Content) => ToolResult {
                    Skill: None,
                    CallId: Call.Id.clone(),
                    Name: Call.Name.clone(),
                    IsError: false,
                    Content,
                    Artifacts: vec![],
                    Receipt: None,
                },
                Err(Error) => crate::FileFailure(Call, Error),
            });
        }
        let Binding = self.Binding(Call)?;
        let Work = Work::Call(&Binding.Config, &Call.Arguments);
        match self.Operate(Context, &Binding.Entry, Work).await {
            Ok(Some(Content)) => Ok(ToolResult {
                Skill: None,
                CallId: Call.Id.clone(),
                Name: Call.Name.clone(),
                IsError: Content["isError"] == true,
                Content,
                Artifacts: vec![],
                Receipt: None,
            }),
            Ok(None) => unreachable!("invocation returns content"),
            Err((Error, false)) => Ok(crate::FileFailure(Call, Error)),
            Err((Error, true)) => Err(Error),
        }
    }
    async fn Operate(
        &self,
        Context: &SessionContext,
        Entry: &Arc<Entry>,
        Task: Work<'_>,
    ) -> std::result::Result<Option<Value>, (ArmillaryServerPorts::Fault, bool)> {
        let Slot = {
            let mut Slots = Entry.Slots.lock().expect("MCP slots");
            if self.Stop.is_cancelled() || Context.Control.Cancel.is_cancelled() {
                return Err((ArmillaryServerPorts::Fault::Cancelled(), false));
            }
            if let Some(Slot) = Slots.get(&Context.SessionId) {
                Slot.clone()
            } else {
                let Permit = Entry.Capacity.clone().try_acquire_owned().map_err(|_| {
                    (
                        Fault("Mcp.Capacity", "MCP connection capacity is exhausted"),
                        false,
                    )
                })?;
                let Slot = Arc::new(Slot {
                    Connection: AsyncMutex::new(None),
                    Cancel: CancellationToken::new(),
                    _Permit: Permit,
                });
                Slots.insert(Context.SessionId.clone(), Slot.clone());
                Slot
            }
        };
        let mut Guard = tokio::select! {biased;_=self.Stop.cancelled()=>return Err((ArmillaryServerPorts::Fault::Cancelled(),false)),_=Context.Control.Cancel.cancelled()=>return Err((ArmillaryServerPorts::Fault::Cancelled(),false)),_=Slot.Cancel.cancelled()=>return Err((ArmillaryServerPorts::Fault::Cancelled(),false)),Guard=tokio::time::timeout(Duration::from_secs(Entry.Config.TimeoutSeconds),Slot.Connection.lock())=>Guard.map_err(|_|(Fault("Mcp.Timeout","MCP connection is busy"),false))?};
        // The connection leaves the cache before any await. Dropping this future
        // destroys it instead of letting the next caller read an old response.
        let mut Connection = Guard.take();
        let mut Dispatched = false;
        let Work = async {
            Entry.Config.VerifyFiles()?;
            if Connection.is_none() {
                Connection = Some(
                    Connection::Open(&Entry.Config, &self.Secrets, self.Schemas.clone()).await?,
                );
            }
            let ActiveConnection = Connection.as_mut().expect("opened");
            let (Binding, Arguments) = match Task {
                Work::Resources => {
                    return ActiveConnection
                        .Resources()
                        .await
                        .map(|Found| Some(Value::Array(Found)));
                }
                Work::ReadResource(Uri) => {
                    return ActiveConnection
                        .ReadResource(Uri)
                        .await
                        .map(|Found| Some(Value::Array(Found)));
                }
                Work::Prepare(Binding) => (Binding, None),
                Work::Call(Binding, Arguments) => (Binding, Some(Arguments)),
            };
            ActiveConnection
                .Verify(&Entry.Config.Id, &Binding.Descriptor)
                .await?;
            let Some(Arguments) = Arguments else {
                return Ok(None);
            };
            let Extra = ActiveConnection.CallHeaders(&Binding.Descriptor, Arguments)?;
            if Context.Control.Cancel.is_cancelled()
                || Slot.Cancel.is_cancelled()
                || self.Stop.is_cancelled()
            {
                return Err(ArmillaryServerPorts::Fault::Cancelled());
            }
            Dispatched = true;
            ActiveConnection
                .Call(&Binding.Descriptor, Arguments, Extra)
                .await
                .map(Some)
        };
        // An MCP operation that outlives its configured time budget becomes a timeout fault.
        let Result = tokio::select! {biased;_=self.Stop.cancelled()=>Err(ArmillaryServerPorts::Fault::Cancelled()),_=Context.Control.Cancel.cancelled()=>Err(ArmillaryServerPorts::Fault::Cancelled()),_=Slot.Cancel.cancelled()=>Err(ArmillaryServerPorts::Fault::Cancelled()),Result=tokio::time::timeout(Duration::from_secs(Entry.Config.TimeoutSeconds),Work)=>Result.unwrap_or_else(|_|Err(Fault("Mcp.Timeout","MCP operation timed out")))};
        if Result.is_ok() && !Slot.Cancel.is_cancelled() && !self.Stop.is_cancelled() {
            *Guard = Connection;
            Entry.State.store(1, Ordering::Relaxed);
        } else {
            if let Some(ActiveConnection) = Connection.as_mut() {
                ActiveConnection.Cancel().await;
            }
            Entry.State.store(2, Ordering::Relaxed);
            let mut Slots = Entry.Slots.lock().expect("MCP slots");
            if Slots
                .get(&Context.SessionId)
                .is_some_and(|SessionId| Arc::ptr_eq(SessionId, &Slot))
            {
                Slots.remove(&Context.SessionId);
                Slot.Cancel.cancel();
            }
        }
        Result.map_err(|Error| (Error, Dispatched))
    }
    pub async fn CloseSession(&self, Id: &str) {
        for Entry in self.Entries.values() {
            let Slot = Entry.Slots.lock().expect("MCP slots").remove(Id);
            if let Some(Slot) = Slot {
                Slot.Cancel.cancel();
                Slot.Connection.lock().await.take();
            }
            if Entry.Capacity.available_permits() == Entry.Config.MaxConnections {
                Entry.State.store(0, Ordering::Relaxed);
            }
        }
    }
    pub async fn Shutdown(&self) {
        self.Stop.cancel();
        for Entry in self.Entries.values() {
            let Slots = std::mem::take(&mut *Entry.Slots.lock().expect("MCP slots"));
            for Slot in Slots.values() {
                Slot.Cancel.cancel();
            }
            for Slot in Slots.into_values() {
                Slot.Connection.lock().await.take();
            }
            Entry.State.store(0, Ordering::Relaxed);
        }
    }
}
