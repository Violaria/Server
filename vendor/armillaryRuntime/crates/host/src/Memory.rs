use crate::*;
use ArmillaryCore::{
    Digest, EventSink,
    Memory::{self, MemoryRetriever, MemoryStore, TextMemoryRetriever},
    ToolSpec,
};
use async_trait::async_trait;
const ToolNames: &[&str] = &[
    "MemoryList",
    "MemoryRead",
    "MemorySearch",
    "MemoryWrite",
    "MemoryForget",
];
/// Whether `name` is one of the memory tools.
pub(crate) fn Owns(Name: &str) -> bool {
    ToolNames.contains(&Name)
}
/// Documents a MemoryList call returns when it states no limit.
const DefaultListLimit: u64 = 100;
/// Matches a MemorySearch call returns when it states no limit.
const DefaultSearchLimit: u64 = 5;
fn ListLimit(Input: &MemoryListInput) -> usize {
    Input.Limit.unwrap_or(DefaultListLimit) as usize
}
fn SearchLimit(Input: &MemorySearchInput) -> usize {
    Input.Limit.unwrap_or(DefaultSearchLimit) as usize
}
/// Decodes the arguments of a memory tool call into their protocol input.
fn TypedInput<T: serde::de::DeserializeOwned>(Arguments: &Value) -> Result<T> {
    serde_json::from_value(Arguments.clone())
        .map_err(|Error| Fault::New("Tool.InvalidArguments", Error.to_string()))
}

pub(crate) struct MemoryTools {
    pub Inner: Arc<RetrievalTools::RetrievalTools>,
    Descriptions: BTreeMap<String, String>,
    Stores: BTreeMap<String, Arc<dyn MemoryStore>>,
    Retrievers: BTreeMap<String, Arc<dyn MemoryRetriever>>,
}
impl std::ops::Deref for MemoryTools {
    type Target = RetrievalTools::RetrievalTools;
    fn deref(&self) -> &Self::Target {
        &self.Inner
    }
}
impl MemoryTools {
    pub fn New(
        Inner: Arc<RetrievalTools::RetrievalTools>,
        Descriptions: BTreeMap<String, String>,
        Store: Store,
        AdditionalStores: Vec<Arc<dyn MemoryStore>>,
        AdditionalRetrievers: Vec<Arc<dyn MemoryRetriever>>,
    ) -> Result<Self> {
        let mut Stores: BTreeMap<String, Arc<dyn MemoryStore>> = BTreeMap::from([(
            "SqliteMemory".into(),
            Arc::new(Store) as Arc<dyn MemoryStore>,
        )]);
        let mut Retrievers: BTreeMap<String, Arc<dyn MemoryRetriever>> = BTreeMap::from([(
            "TextMemory".into(),
            Arc::new(TextMemoryRetriever) as Arc<dyn MemoryRetriever>,
        )]);
        for Path in AdditionalStores {
            if Path.Id().is_empty() || Stores.insert(Path.Id().into(), Path).is_some() {
                return Err(Fault::New(
                    "Memory.Duplicate",
                    "Duplicate or empty memory store ID",
                ));
            }
        }
        for Path in AdditionalRetrievers {
            if Path.Id().is_empty() || Retrievers.insert(Path.Id().into(), Path).is_some() {
                return Err(Fault::New(
                    "Memory.Duplicate",
                    "Duplicate or empty memory retriever ID",
                ));
            }
        }
        if Inner
            .Describe()
            .iter()
            .any(|ToolSpec| ToolNames.contains(&ToolSpec.Name.as_str()))
        {
            return Err(Fault::New(
                "Tool.Duplicate",
                "Worker duplicates reserved memory tool",
            ));
        }
        Ok(Self {
            Inner,
            Descriptions,
            Stores,
            Retrievers,
        })
    }
    pub fn ValidateSpace(&self, Space: &MemorySpaceDefinition) -> Result<()> {
        Memory::ValidateSpace(Space)?;
        self.Stores
            .get(&Space.Store)
            .ok_or_else(|| Fault::New("Memory.Store", "Memory store is not registered"))?
            .Validate(Space)?;
        self.Retrievers
            .get(&Space.Retriever)
            .ok_or_else(|| Fault::New("Memory.Retriever", "Memory retriever is not registered"))?
            .Validate(Space)
    }
    pub fn ValidateAccess(&self, Snapshot: &SessionSnapshot, Workspace: &str) -> Result<()> {
        Memory::ValidatePolicy(Snapshot)?;
        if let Some(Policy) = &Snapshot.Recipe.Memory {
            for Alias in Policy.Bindings.keys() {
                self.ValidateSpace(Memory::Space(Snapshot, Workspace, Alias, false)?)?;
            }
        }
        Ok(())
    }
    /// The tool as a Session with a memory policy sees it, or, without a
    /// snapshot, as this Host configures it for every Session.
    fn Spec(&self, Snapshot: Option<&SessionSnapshot>, Name: &str) -> Option<ToolSpec> {
        let Description = self.Descriptions.get(Name)?;
        let Schema = serde_json::from_str::<Value>(ArmillaryProtocol::ProtocolSchema)
            .expect("JSON")["$defs"][format!("{Name}Input")]
        .clone();
        let Description = match Snapshot {
            Some(Snapshot) => format!(
                "{}\n\n{}",
                Description,
                json!({"Bindings":Snapshot.Recipe.Memory.as_ref()?.Bindings,"Spaces":Snapshot.MemorySpaces})
            ),
            None => Description.clone(),
        };
        let ImplementationDigest = Digest(ArmillaryCore::StableJson::ToString(&json!({"Version":"memoryTools","Name":Name,"Schema":Schema,"Description":Description})).expect("JSON").as_bytes());
        Some(ToolSpec {
            Name: Name.into(),
            Description,
            InputSchema: Schema,
            OutputSchema: json!({"type":"object"}),
            SideEffect: if matches!(Name, "MemoryWrite" | "MemoryForget") {
                SideEffect::Idempotent
            } else {
                SideEffect::None
            },
            ImplementationDigest,
            Attributes: match Name {
                "MemoryWrite" => ArmillaryCore::ToolAttributePolicy::Declared(
                    "Memory.Write",
                    ArmillaryProtocol::ToolApprovalKind::Effect,
                    ArmillaryProtocol::ToolScope::Main,
                ),
                "MemoryForget" => ArmillaryCore::ToolAttributePolicy::Declared(
                    "Memory.Forget",
                    ArmillaryProtocol::ToolApprovalKind::Effect,
                    ArmillaryProtocol::ToolScope::Main,
                ),
                // Reads of an archive are never collected back into an archive.
                "MemoryRead" => ArmillaryCore::ToolAttributePolicy::Declared(
                    "Memory.Read",
                    ArmillaryProtocol::ToolApprovalKind::Never,
                    ArmillaryProtocol::ToolScope::Main,
                )
                .Uncaptured(),
                "MemoryList" => ArmillaryCore::ToolAttributePolicy::Declared(
                    "Memory.List",
                    ArmillaryProtocol::ToolApprovalKind::Never,
                    ArmillaryProtocol::ToolScope::Main,
                )
                .Uncaptured(),
                _ => ArmillaryCore::ToolAttributePolicy::Declared(
                    "Memory.Search",
                    ArmillaryProtocol::ToolApprovalKind::Never,
                    ArmillaryProtocol::ToolScope::Main,
                )
                .Uncaptured(),
            },
        })
    }
    fn ValidateMemory(&self, Context: &SessionContext, Call: &ToolCall) -> Result<ToolSpec> {
        let Spec = self
            .Spec(Some(&Context.Snapshot), &Call.Name)
            .ok_or_else(|| Fault::New("Memory.Unavailable", "Memory tool is not configured"))?;
        ArmillaryProtocol::ValidateDocument(&format!("{}Input", Call.Name), &Call.Arguments)
            .map_err(|Error| Fault::New("Tool.InvalidArguments", Error))?;
        let Alias = Call.Arguments["Memory"].as_str().expect("validated");
        let Space = Memory::Space(
            &Context.Snapshot,
            &Context.WorkspaceId,
            Alias,
            matches!(Call.Name.as_str(), "MemoryWrite" | "MemoryForget"),
        )?;
        self.ValidateSpace(Space)?;
        Ok(Spec)
    }
}
#[async_trait]
impl ToolHost for MemoryTools {
    fn WorkflowSubmission(&self, Id: &str, Workflow: &WorkflowRunInput) -> Result<ToolCall> {
        self.Inner.WorkflowSubmission(Id, Workflow)
    }
    async fn LoadMemory(&self, Context: &SessionContext) -> Result<Option<MemoryContext>> {
        self.ValidateAccess(&Context.Snapshot, &Context.WorkspaceId)?;
        let Some(Policy) = &Context.Snapshot.Recipe.Memory else {
            return Ok(None);
        };
        if let Some(Frozen) = &Context.Snapshot.MemoryContext {
            return Ok(Some(Frozen.clone()));
        }
        let mut Indexes = vec![];
        for (Alias, Binding) in &Policy.Bindings {
            if Context.Control.Cancel.is_cancelled() {
                return Err(Fault::Cancelled());
            }
            let Space = Memory::Space(&Context.Snapshot, &Context.WorkspaceId, Alias, false)?;
            let Document = self.Stores[&Space.Store].Read(Space, "MEMORY.md").await?;
            Indexes.push(Memory::Index(Alias, Binding, Policy, Document.as_ref())?);
        }
        Ok(Some(MemoryContext {
            SessionId: Context.SessionId.clone(),
            RunId: Context.RunId.clone(),
            LoadedAt: chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now())
                .to_rfc3339(),
            Indexes,
        }))
    }
    fn Describe(&self) -> Vec<ToolSpec> {
        let mut Tools = self.Inner.Describe();
        Tools.extend(ToolNames.iter().filter_map(|Name| self.Spec(None, Name)));
        Tools
    }
    fn DescribeFor(&self, Snapshot: &SessionSnapshot) -> Vec<ToolSpec> {
        let mut Tools = self.Inner.DescribeFor(Snapshot);
        Tools.extend(
            ToolNames
                .iter()
                .filter_map(|Name| self.Spec(Some(Snapshot), Name)),
        );
        Tools
    }
    fn Validate(&self, Call: &ToolCall) -> Result<ToolSpec> {
        if ToolNames.contains(&Call.Name.as_str()) {
            Err(Memory::Invalid("Memory requires a Session snapshot"))
        } else {
            self.Inner.Validate(Call)
        }
    }
    fn ValidateFor(&self, Context: &SessionContext, Call: &ToolCall) -> Result<ToolSpec> {
        if ToolNames.contains(&Call.Name.as_str()) {
            self.ValidateMemory(Context, Call)
        } else {
            self.Inner.ValidateFor(Context, Call)
        }
    }
    async fn Prepare(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
    ) -> Result<Option<ToolPreview>> {
        if ToolNames.contains(&Call.Name.as_str()) {
            self.ValidateMemory(Context, Call)?;
            Ok(None)
        } else {
            self.Inner.Prepare(Context, Call).await
        }
    }
    async fn InvokePrepared(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
        Events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if !ToolNames.contains(&Call.Name.as_str()) {
            return self
                .Inner
                .InvokePrepared(Context, Call, Preview, Events)
                .await;
        }
        if Preview.is_some() {
            return Err(Memory::Invalid("Memory approval uses explicit arguments"));
        }
        self.Invoke(Context, Call, Events).await
    }
    async fn Invoke(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if !ToolNames.contains(&Call.Name.as_str()) {
            return self.Inner.Invoke(Context, Call, Events).await;
        }
        self.ValidateMemory(Context, Call)?;
        if Context.Control.Cancel.is_cancelled() {
            return Err(Fault::Cancelled());
        }
        let Args = &Call.Arguments;
        let Alias = Args["Memory"].as_str().expect("validated");
        let Space = Memory::Space(&Context.Snapshot, &Context.WorkspaceId, Alias, false)?;
        let Store = &self.Stores[&Space.Store];
        let Content = match Call.Name.as_str() {
            "MemoryRead" => {
                json!({"Document":Store.Read(Space,Args["Path"].as_str().expect("validated")).await?})
            }
            "MemoryList" => {
                let Docs = Store.Scan(Space).await?;
                let Total = Docs.len();
                let Limit = ListLimit(&TypedInput(Args)?);
                let Documents:Vec<_>=Docs.into_iter().take(Limit).map(|Document| json!({"Path":Document.Path,"Revision":Document.Revision,"Sha256":Document.Sha256,"Bytes":Document.Content.len(),"Deleted":Document.Deleted,"Source":Document.Source,"UpdatedAt":Document.UpdatedAt})).collect();
                json!({"Total":Total,"Documents":Documents,"Truncated":Total>Documents.len()})
            }
            "MemorySearch" => {
                let Input: MemorySearchInput = TypedInput(Args)?;
                json!({"Retriever":Space.Retriever,"Matches":self.Retrievers[&Space.Retriever].Search(Store.as_ref(),Space,&Input.Query,SearchLimit(&Input),&Context.Control.Cancel).await?})
            }
            "MemoryWrite" | "MemoryForget" => {
                json!({"Document":Store.Mutate(Context,Call,Alias,Args["Path"].as_str().expect("validated"),Args["ExpectedRevision"].as_u64().expect("validated"),Args.get("Content").and_then(Value::as_str)).await?})
            }
            _ => unreachable!(),
        };
        Ok(ToolResult {
            CallId: Call.Id.clone(),
            Name: Call.Name.clone(),
            Content,
            IsError: false,
            Artifacts: vec![],
            Receipt: None,
            Skill: None,
        })
    }
}
