//! The memory tools: a model writes, replaces, forgets and searches short
//! entries in the archives its Recipe binds. Each Run's context recalls the
//! entries that bear on it; these tools change and look them up.
use crate::*;
use ArmillaryServerPorts::{
    Digest, EventSink, Memory, MemoryArchiveAccess::MemoryArchive, ToolSpec,
};
use async_trait::async_trait;

const ToolNames: &[&str] = &[
    "MemoryWrite",
    "MemoryForget",
    "MemoryVerify",
    "MemorySearch",
];
/// Whether `name` is one of the memory tools.
pub(crate) fn Owns(Name: &str) -> bool {
    ToolNames.contains(&Name)
}
/// Entries a MemorySearch call returns when it states no limit.
const DefaultSearchLimit: u64 = 5;
/// Entries a MemoryWrite result lists as closest to the written text.
const SimilarLimit: u64 = 3;
/// The search query for entries like `Text`: its first 256 bytes, cut at a
/// character boundary.
fn Query(Text: &str) -> String {
    let mut End = Text.len().min(256);
    while !Text.is_char_boundary(End) {
        End -= 1;
    }
    Text[..End].to_owned()
}
/// Decodes the arguments of a memory tool call into their protocol input.
fn TypedInput<T: serde::de::DeserializeOwned>(Arguments: &Value) -> Result<T> {
    serde_json::from_value(Arguments.clone())
        .map_err(|Error| Fault::New("Tool.InvalidArguments", Error.to_string()))
}

pub(crate) struct MemoryTools {
    pub Inner: Arc<RetrievalTools::RetrievalTools>,
    Descriptions: BTreeMap<String, String>,
}
impl std::ops::Deref for MemoryTools {
    type Target = RetrievalTools::RetrievalTools;
    fn deref(&self) -> &Self::Target {
        &self.Inner
    }
}
/// The archive the Session's Recipe binds as `Alias`, as the Session froze it.
fn Archive<'a>(
    Snapshot: &'a SessionSnapshot,
    Alias: &str,
) -> Result<(&'a MemoryCollectionBinding, &'a MemoryArchiveDefinition)> {
    let Binding = Snapshot
        .Recipe
        .SourceMemory
        .as_ref()
        .and_then(|Policy| Policy.Bindings.get(Alias))
        .ok_or_else(|| Fault::New("Memory.Unbound", "Memory alias is not bound"))?;
    let Archive = Snapshot
        .MemoryArchives
        .as_ref()
        .and_then(|Archives| Archives.get(Alias))
        .ok_or_else(|| Memory::Invalid("Missing resolved archive"))?;
    Ok((Binding, Archive))
}
fn Done(Call: &ToolCall, Content: Value) -> ToolResult {
    ToolResult {
        CallId: Call.Id.clone(),
        Name: Call.Name.clone(),
        Content,
        IsError: false,
        Artifacts: vec![],
        Receipt: None,
        Skill: None,
    }
}
impl MemoryTools {
    pub fn New(
        Inner: Arc<RetrievalTools::RetrievalTools>,
        Descriptions: BTreeMap<String, String>,
    ) -> Result<Self> {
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
        })
    }
    /// The tool as a Session that binds archives sees it, or, without a
    /// snapshot, as this Host configures it for every Session.
    fn Spec(&self, Snapshot: Option<&SessionSnapshot>, Name: &str) -> Option<ToolSpec> {
        let Description = self.Descriptions.get(Name)?;
        let Schema = serde_json::from_str::<Value>(ArmillaryProtocol::ProtocolSchema)
            .expect("JSON")["$defs"][format!("{Name}Input")]
        .clone();
        let Description = match Snapshot {
            Some(Snapshot) => {
                if !Memory::Bound(Snapshot) {
                    return None;
                }
                let Aliases: Vec<&String> = Snapshot
                    .Recipe
                    .SourceMemory
                    .as_ref()?
                    .Bindings
                    .keys()
                    .collect();
                format!("{Description}\n\nMemory: {}", json!(Aliases))
            }
            None => Description.clone(),
        };
        let ImplementationDigest = Digest(ArmillaryServerPorts::StableJson::ToString(&json!({"Version":"memoryEntries","Name":Name,"Schema":Schema,"Description":Description})).expect("JSON").as_bytes());
        Some(ToolSpec {
            Freeform: None,
            Name: Name.into(),
            Description,
            InputSchema: Schema,
            OutputSchema: json!({"type":"object"}),
            SideEffect: if Name == "MemorySearch" {
                SideEffect::None
            } else {
                SideEffect::Idempotent
            },
            ImplementationDigest,
            Attributes: match Name {
                "MemoryWrite" => ArmillaryServerPorts::ToolAttributePolicy::Declared(
                    "Memory.Write",
                    ArmillaryProtocol::ToolApprovalKind::Effect,
                    ArmillaryProtocol::ToolScope::Main,
                ),
                "MemoryForget" => ArmillaryServerPorts::ToolAttributePolicy::Declared(
                    "Memory.Forget",
                    ArmillaryProtocol::ToolApprovalKind::Effect,
                    ArmillaryProtocol::ToolScope::Main,
                ),
                "MemoryVerify" => ArmillaryServerPorts::ToolAttributePolicy::Declared(
                    "Memory.Verify",
                    ArmillaryProtocol::ToolApprovalKind::Effect,
                    ArmillaryProtocol::ToolScope::Main,
                ),
                _ => ArmillaryServerPorts::ToolAttributePolicy::Declared(
                    "Memory.Search",
                    ArmillaryProtocol::ToolApprovalKind::Never,
                    ArmillaryProtocol::ToolScope::Main,
                ),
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
        let (_, Archive) = Archive(&Context.Snapshot, Alias)?;
        ArmillaryServerPorts::MemoryArchiveAccess::Authorize(Archive, &Context.WorkspaceId)?;
        if Call.Name == "MemoryWrite" {
            Memory::ValidateEntry(Call.Arguments["Content"].as_str().expect("validated"))?;
        }
        Ok(Spec)
    }
    async fn Search(&self, Context: &SessionContext, Input: MemorySearchInput) -> Result<Value> {
        Ok(json!(MemoryEntrySearchResult {
            Matches: self.Matches(Context, &Input, None).await?
        }))
    }
    /// The entries of the archive `Input` names that best match its query,
    /// with their state, leaving out `Except`.
    async fn Matches(
        &self,
        Context: &SessionContext,
        Input: &MemorySearchInput,
        Except: Option<&str>,
    ) -> Result<Vec<MemoryEntryMatch>> {
        let Host = self.MemoryService()?;
        let (Binding, Archive) = Archive(&Context.Snapshot, &Input.Memory)?;
        let Plan = Binding
            .Recall
            .as_ref()
            .map(|Recall| Recall.Plan.clone())
            .ok_or_else(|| {
                Fault::New(
                    "Memory.Unsearchable",
                    "The memory binding has no recall plan",
                )
            })?;
        let Limit = match Input.Limit {
            Some(Explicit) => Explicit,
            // Search returns a bounded page when no limit was requested.
            None => DefaultSearchLimit,
        } as usize;
        let Receipt = Host
            .ContextQuery(
                Context,
                &VersionRef {
                    Id: Archive.Id.clone(),
                    Revision: Archive.Revision,
                },
                MemoryRecallRequest {
                    OperationId: format!("memorySearch:{}", uuid::Uuid::new_v4()),
                    Query: Input.Query.clone(),
                    Plan,
                    Filter: Some(MemorySourceFilter {
                        SourceIds: None,
                        Kind: Some(MemorySourceKind::CuratedNote),
                        Actor: None,
                    }),
                    ExcludeDigests: None,
                },
            )
            .await?;
        let mut Seen = std::collections::BTreeSet::new();
        let mut Matches = vec![];
        for Matched in Receipt.Matches {
            let Source = Matched.Citation.Source;
            if !Memory::IsEntry(&Source.SourceId)
                || Except == Some(Source.SourceId.as_str())
                || !Seen.insert(Source.SourceId.clone())
            {
                continue;
            }
            let Some(Document) = Host
                .Store
                .ReadSource(Archive, &Context.WorkspaceId, &Source)
                .await?
            else {
                continue;
            };
            Matches.push(MemoryEntryMatch {
                Entry: Source.SourceId.clone(),
                Revision: Source.Revision,
                Content: Document.Content,
                SessionId: Document.Version.Provenance.SessionId,
                Kind: Document.Version.Provenance.Kind,
                State: None,
            });
            if Matches.len() == Limit {
                break;
            }
        }
        let Ids: Vec<String> = Matches
            .iter()
            .map(|Matched| Matched.Entry.clone())
            .collect();
        let mut States = Host.Store.MemoryEntryStates(Archive, &Ids).await?;
        for Matched in &mut Matches {
            Matched.State = States.remove(&Matched.Entry);
        }
        Ok(Matches)
    }
}
#[async_trait]
impl ToolHost for MemoryTools {
    fn WorkflowSubmission(&self, Id: &str, Workflow: &WorkflowRunInput) -> Result<ToolCall> {
        self.Inner.WorkflowSubmission(Id, Workflow)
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
        // One operation per Run and call: a repeated call returns what it did.
        let OperationId = format!("memory:{}:{}", Context.RunId, Call.Id);
        let Content = match Call.Name.as_str() {
            "MemoryWrite" => {
                let Input: MemoryWriteInput = TypedInput(&Call.Arguments)?;
                let (Binding, Archive) = Archive(&Context.Snapshot, &Input.Memory)?;
                let mut Written = self
                    .MemoryService()?
                    .Store
                    .WriteMemoryEntry(
                        Archive,
                        &Context.WorkspaceId,
                        &OperationId,
                        &MemoryEntryWrite {
                            Content: Input.Content.clone(),
                            Replaces: Input.Replaces,
                            Kind: Input.Kind,
                            Tools: Input.Tools,
                        },
                        Some(ArmillaryStore::EntryOrigin {
                            SessionId: &Context.SessionId,
                            RunId: &Context.RunId,
                            CallId: &Call.Id,
                            Agent: Some(&Context.Snapshot.Recipe.Id),
                        }),
                    )
                    .await?;
                if Binding.Recall.is_some() {
                    // The entry is written; a search that fails lists no
                    // similar entries rather than failing the write.
                    let Similar = match self
                        .Matches(
                            Context,
                            &MemorySearchInput {
                                Memory: Input.Memory,
                                Query: Query(&Input.Content),
                                Limit: Some(SimilarLimit),
                            },
                            Some(&Written.Entry.SourceId),
                        )
                        .await
                    {
                        Ok(Similar) => Similar,
                        Err(_) => vec![],
                    };
                    Written.Similar = (!Similar.is_empty()).then_some(Similar);
                }
                json!(Written)
            }
            "MemoryVerify" => {
                let Input: MemoryVerifyInput = TypedInput(&Call.Arguments)?;
                let (_, Archive) = Archive(&Context.Snapshot, &Input.Memory)?;
                let State = self
                    .MemoryService()?
                    .Store
                    .VerifyMemoryEntry(
                        Archive,
                        &Context.WorkspaceId,
                        &OperationId,
                        &Input.Entry,
                        Input.Held,
                        Input.Note.as_deref(),
                        Some(ArmillaryStore::VerifyOrigin {
                            SessionId: &Context.SessionId,
                            RunId: &Context.RunId,
                        }),
                    )
                    .await?;
                json!(MemoryEntryVerifyResult {
                    Entry: Input.Entry,
                    State
                })
            }
            "MemoryForget" => {
                let Input: MemoryForgetInput = TypedInput(&Call.Arguments)?;
                let (_, Archive) = Archive(&Context.Snapshot, &Input.Memory)?;
                let Forgotten = self
                    .MemoryService()?
                    .Store
                    .ForgetMemoryEntry(
                        Archive,
                        &Context.WorkspaceId,
                        &OperationId,
                        &Input.Entry,
                        Input.ExpectedRevision,
                    )
                    .await?;
                json!({"Forgotten": Forgotten})
            }
            _ => self.Search(Context, TypedInput(&Call.Arguments)?).await?,
        };
        Ok(Done(Call, Content))
    }
}
