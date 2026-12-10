use crate::*;
use ArmillaryCore::{
    EventSink, ToolSpec, digest,
    Memory::{self, MemoryRetriever, MemoryStore, TextMemoryRetriever},
};
use async_trait::async_trait;
const TOOLS: &[&str] = &[
    "MemoryList",
    "MemoryRead",
    "MemorySearch",
    "MemoryWrite",
    "MemoryForget",
];
/// Whether `name` is one of the memory tools.
pub(crate) fn owns(name: &str) -> bool {
    TOOLS.contains(&name)
}
/// Documents a MemoryList call returns when it states no limit.
const DEFAULT_LIST_LIMIT: u64 = 100;
/// Matches a MemorySearch call returns when it states no limit.
const DEFAULT_SEARCH_LIMIT: u64 = 5;
fn listLimit(input: &MemoryListInput) -> usize {
    input.limit.unwrap_or(DEFAULT_LIST_LIMIT) as usize
}
fn searchLimit(input: &MemorySearchInput) -> usize {
    input.limit.unwrap_or(DEFAULT_SEARCH_LIMIT) as usize
}
/// Decodes the arguments of a memory tool call into their protocol input.
fn typedInput<T: serde::de::DeserializeOwned>(arguments: &Value) -> Result<T> {
    serde_json::from_value(arguments.clone())
        .map_err(|error| Fault::new("tool.invalidArguments", error.to_string()))
}

pub(crate) struct MemoryTools {
    pub inner: Arc<RetrievalTools::RetrievalTools>,
    descriptions: BTreeMap<String, String>,
    stores: BTreeMap<String, Arc<dyn MemoryStore>>,
    retrievers: BTreeMap<String, Arc<dyn MemoryRetriever>>,
}
impl std::ops::Deref for MemoryTools {
    type Target = RetrievalTools::RetrievalTools;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}
impl MemoryTools {
    pub fn new(
        inner: Arc<RetrievalTools::RetrievalTools>,
        descriptions: BTreeMap<String, String>,
        store: Store,
        additionalStores: Vec<Arc<dyn MemoryStore>>,
        additionalRetrievers: Vec<Arc<dyn MemoryRetriever>>,
    ) -> Result<Self> {
        let mut stores: BTreeMap<String, Arc<dyn MemoryStore>> = BTreeMap::from([(
            "sqliteMemory".into(),
            Arc::new(store) as Arc<dyn MemoryStore>,
        )]);
        let mut retrievers: BTreeMap<String, Arc<dyn MemoryRetriever>> = BTreeMap::from([(
            "textMemory".into(),
            Arc::new(TextMemoryRetriever) as Arc<dyn MemoryRetriever>,
        )]);
        for path in additionalStores {
            if path.id().is_empty() || stores.insert(path.id().into(), path).is_some() {
                return Err(Fault::new(
                    "memory.duplicate",
                    "Duplicate or empty memory store ID",
                ));
            }
        }
        for path in additionalRetrievers {
            if path.id().is_empty() || retrievers.insert(path.id().into(), path).is_some() {
                return Err(Fault::new(
                    "memory.duplicate",
                    "Duplicate or empty memory retriever ID",
                ));
            }
        }
        if inner
            .describe()
            .iter()
            .any(|toolSpec| TOOLS.contains(&toolSpec.name.as_str()))
        {
            return Err(Fault::new(
                "tool.duplicate",
                "Worker duplicates reserved memory tool",
            ));
        }
        Ok(Self {
            inner,
            descriptions,
            stores,
            retrievers,
        })
    }
    pub fn validateSpace(&self, space: &MemorySpaceDefinition) -> Result<()> {
        Memory::validateSpace(space)?;
        self.stores
            .get(&space.store)
            .ok_or_else(|| Fault::new("memory.store", "Memory store is not registered"))?
            .validate(space)?;
        self.retrievers
            .get(&space.retriever)
            .ok_or_else(|| Fault::new("memory.retriever", "Memory retriever is not registered"))?
            .validate(space)
    }
    pub fn validateAccess(&self, snapshot: &SessionSnapshot, workspace: &str) -> Result<()> {
        Memory::validatePolicy(snapshot)?;
        if let Some(policy) = &snapshot.recipe.memory {
            for alias in policy.bindings.keys() {
                self.validateSpace(Memory::space(snapshot, workspace, alias, false)?)?;
            }
        }
        Ok(())
    }
    /// The tool as a Session with a memory policy sees it, or, without a
    /// snapshot, as this Host configures it for every Session.
    fn spec(&self, snapshot: Option<&SessionSnapshot>, name: &str) -> Option<ToolSpec> {
        let description = self.descriptions.get(name)?;
        let schema =
            serde_json::from_str::<Value>(ArmillaryProtocol::ProtocolSchema).expect("JSON")["$defs"]
                [format!("{name}Input")]
            .clone();
        let description = match snapshot {
            Some(snapshot) => format!(
                "{}\n\n{}",
                description,
                json!({"bindings":snapshot.recipe.memory.as_ref()?.bindings,"spaces":snapshot.memorySpaces})
            ),
            None => description.clone(),
        };
        let implementationDigest = digest(ArmillaryCore::StableJson::toString(&json!({"version":"memoryTools","name":name,"schema":schema,"description":description})).expect("JSON").as_bytes());
        Some(ToolSpec {
            name: name.into(),
            description,
            inputSchema: schema,
            outputSchema: json!({"type":"object"}),
            sideEffect: if matches!(name, "MemoryWrite" | "MemoryForget") {
                SideEffect::Idempotent
            } else {
                SideEffect::None
            },
            implementationDigest,
            attributes: match name {
                "MemoryWrite" => ArmillaryCore::ToolAttributePolicy::declared(
                    "memory.write",
                    ArmillaryProtocol::ToolApprovalKind::Effect,
                    ArmillaryProtocol::ToolScope::Main,
                ),
                "MemoryForget" => ArmillaryCore::ToolAttributePolicy::declared(
                    "memory.forget",
                    ArmillaryProtocol::ToolApprovalKind::Effect,
                    ArmillaryProtocol::ToolScope::Main,
                ),
                // Reads of an archive are never collected back into an archive.
                "MemoryRead" => ArmillaryCore::ToolAttributePolicy::declared(
                    "memory.read",
                    ArmillaryProtocol::ToolApprovalKind::Never,
                    ArmillaryProtocol::ToolScope::Main,
                )
                .uncaptured(),
                "MemoryList" => ArmillaryCore::ToolAttributePolicy::declared(
                    "memory.list",
                    ArmillaryProtocol::ToolApprovalKind::Never,
                    ArmillaryProtocol::ToolScope::Main,
                )
                .uncaptured(),
                _ => ArmillaryCore::ToolAttributePolicy::declared(
                    "memory.search",
                    ArmillaryProtocol::ToolApprovalKind::Never,
                    ArmillaryProtocol::ToolScope::Main,
                )
                .uncaptured(),
            },
        })
    }
    fn validateMemory(&self, context: &SessionContext, call: &ToolCall) -> Result<ToolSpec> {
        let spec = self
            .spec(Some(&context.snapshot), &call.name)
            .ok_or_else(|| Fault::new("memory.unavailable", "Memory tool is not configured"))?;
        ArmillaryProtocol::ValidateDocument(&format!("{}Input", call.name), &call.arguments)
            .map_err(|error| Fault::new("tool.invalidArguments", error))?;
        let alias = call.arguments["memory"].as_str().expect("validated");
        let space = Memory::space(
            &context.snapshot,
            &context.workspaceId,
            alias,
            matches!(call.name.as_str(), "MemoryWrite" | "MemoryForget"),
        )?;
        self.validateSpace(space)?;
        Ok(spec)
    }
}
#[async_trait]
impl ToolHost for MemoryTools {
    fn workflowSubmission(&self, id: &str, workflow: &WorkflowRunInput) -> Result<ToolCall> {
        self.inner.workflowSubmission(id, workflow)
    }
    async fn loadMemory(&self, context: &SessionContext) -> Result<Option<MemoryContext>> {
        self.validateAccess(&context.snapshot, &context.workspaceId)?;
        let Some(policy) = &context.snapshot.recipe.memory else {
            return Ok(None);
        };
        if let Some(frozen) = &context.snapshot.memoryContext {
            return Ok(Some(frozen.clone()));
        }
        let mut indexes = vec![];
        for (alias, binding) in &policy.bindings {
            if context.control.cancel.is_cancelled() {
                return Err(Fault::cancelled());
            }
            let space = Memory::space(&context.snapshot, &context.workspaceId, alias, false)?;
            let document = self.stores[&space.store].read(space, "MEMORY.md").await?;
            indexes.push(Memory::index(alias, binding, policy, document.as_ref())?);
        }
        Ok(Some(MemoryContext {
            sessionId: context.sessionId.clone(),
            runId: context.runId.clone(),
            loadedAt: chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now())
                .to_rfc3339(),
            indexes,
        }))
    }
    fn describe(&self) -> Vec<ToolSpec> {
        let mut tools = self.inner.describe();
        tools.extend(TOOLS.iter().filter_map(|name| self.spec(None, name)));
        tools
    }
    fn describeFor(&self, snapshot: &SessionSnapshot) -> Vec<ToolSpec> {
        let mut tools = self.inner.describeFor(snapshot);
        tools.extend(
            TOOLS
                .iter()
                .filter_map(|name| self.spec(Some(snapshot), name)),
        );
        tools
    }
    fn validate(&self, call: &ToolCall) -> Result<ToolSpec> {
        if TOOLS.contains(&call.name.as_str()) {
            Err(Memory::invalid("Memory requires a Session snapshot"))
        } else {
            self.inner.validate(call)
        }
    }
    fn validateFor(&self, context: &SessionContext, call: &ToolCall) -> Result<ToolSpec> {
        if TOOLS.contains(&call.name.as_str()) {
            self.validateMemory(context, call)
        } else {
            self.inner.validateFor(context, call)
        }
    }
    async fn prepare(
        &self,
        context: &SessionContext,
        call: &ToolCall,
    ) -> Result<Option<ToolPreview>> {
        if TOOLS.contains(&call.name.as_str()) {
            self.validateMemory(context, call)?;
            Ok(None)
        } else {
            self.inner.prepare(context, call).await
        }
    }
    async fn invokePrepared(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        preview: Option<&ToolPreview>,
        events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if !TOOLS.contains(&call.name.as_str()) {
            return self
                .inner
                .invokePrepared(context, call, preview, events)
                .await;
        }
        if preview.is_some() {
            return Err(Memory::invalid("Memory approval uses explicit arguments"));
        }
        self.invoke(context, call, events).await
    }
    async fn invoke(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if !TOOLS.contains(&call.name.as_str()) {
            return self.inner.invoke(context, call, events).await;
        }
        self.validateMemory(context, call)?;
        if context.control.cancel.is_cancelled() {
            return Err(Fault::cancelled());
        }
        let args = &call.arguments;
        let alias = args["memory"].as_str().expect("validated");
        let space = Memory::space(&context.snapshot, &context.workspaceId, alias, false)?;
        let store = &self.stores[&space.store];
        let content = match call.name.as_str() {
            "MemoryRead" => {
                json!({"document":store.read(space,args["path"].as_str().expect("validated")).await?})
            }
            "MemoryList" => {
                let docs = store.scan(space).await?;
                let total = docs.len();
                let limit = listLimit(&typedInput(args)?);
                let documents:Vec<_>=docs.into_iter().take(limit).map(|document| json!({"path":document.path,"revision":document.revision,"sha256":document.sha256,"bytes":document.content.len(),"deleted":document.deleted,"source":document.source,"updatedAt":document.updatedAt})).collect();
                json!({"total":total,"documents":documents,"truncated":total>documents.len()})
            }
            "MemorySearch" => {
                let input: MemorySearchInput = typedInput(args)?;
                json!({"retriever":space.retriever,"matches":self.retrievers[&space.retriever].search(store.as_ref(),space,&input.query,searchLimit(&input),&context.control.cancel).await?})
            }
            "MemoryWrite" | "MemoryForget" => {
                json!({"document":store.mutate(context,call,alias,args["path"].as_str().expect("validated"),args["expectedRevision"].as_u64().expect("validated"),args.get("content").and_then(Value::as_str)).await?})
            }
            _ => unreachable!(),
        };
        Ok(ToolResult {
            callId: call.id.clone(),
            name: call.name.clone(),
            content,
            isError: false,
            artifacts: vec![],
            receipt: None,
            skill: None,
        })
    }
}
