//! HistorySearch and KnowledgeSearch: a Session's model searches the archives
//! its Recipe recalls from and the knowledge bases its Recipe binds.
use crate::*;
use ArmillaryCore::{Digest, EventSink, Gateway::Ledger::DispatchAuthority, ToolSpec};
use async_trait::async_trait;
use std::sync::{OnceLock, Weak};

const History: &str = "HistorySearch";
const Knowledge: &str = "KnowledgeSearch";
const ToolNames: &[&str] = &[History, Knowledge];
/// Whether `name` is one of this host's tools.
pub(crate) fn Owns(Name: &str) -> bool {
    ToolNames.contains(&Name)
}
/// Matches a history search returns when it states no limit.
const DefaultLimit: u64 = 5;

pub(crate) struct RetrievalTools {
    pub Inner: Arc<Skills::SkillTools>,
    Descriptions: BTreeMap<String, String>,
    pub Host: Arc<OnceLock<Weak<Host>>>,
}
impl std::ops::Deref for RetrievalTools {
    type Target = Skills::SkillTools;
    fn deref(&self) -> &Self::Target {
        &self.Inner
    }
}

/// The archives a Session may search: the ones its Recipe recalls from.
fn Archives(Snapshot: &SessionSnapshot) -> BTreeMap<&String, &MemoryRecallPlan> {
    Snapshot
        .Recipe
        .SourceMemory
        .iter()
        .flat_map(|Policy| &Policy.Bindings)
        .filter_map(|(Alias, Binding)| Some((Alias, &Binding.Recall.as_ref()?.Plan)))
        .collect()
}
/// The knowledge bases a Session may search: the ones its Recipe binds.
fn Bases(Snapshot: &SessionSnapshot) -> BTreeMap<&String, &ResolvedCapability> {
    Snapshot
        .CapabilityBindings
        .iter()
        .flatten()
        .filter(|(_, Resolved)| Resolved.Capability.Id == CapabilityRouting::Retrieval)
        .collect()
}
/// The one entry a call names, or the only one there is.
fn Chosen<'a, T>(
    Entries: &'a BTreeMap<&'a String, T>,
    Parameter: &str,
    Name: Option<&'a String>,
) -> Result<(&'a String, &'a T)> {
    match Name {
        Some(Name) => Entries.get(Name).map(|Entry| (Name, Entry)),
        None if Entries.len() == 1 => Entries.iter().next().map(|(Name, Entry)| (*Name, Entry)),
        None => None,
    }
    .ok_or_else(|| {
        let Names: Vec<_> = Entries.keys().map(|Name| Name.as_str()).collect();
        Invalid(format!("{Parameter} must be one of: {}", Names.join(", ")))
    })
}
fn Invalid(Error: String) -> Fault {
    Fault::New("Tool.InvalidArguments", Error)
}
fn Result(Call: &ToolCall, Content: Value) -> ToolResult {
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

impl RetrievalTools {
    pub fn New(
        Inner: Arc<Skills::SkillTools>,
        Descriptions: &BTreeMap<String, String>,
    ) -> Result<Self> {
        if Inner.Describe().iter().any(|Spec| Owns(&Spec.Name)) {
            return Err(Fault::New(
                "Tool.Duplicate",
                "Worker duplicates reserved search tool",
            ));
        }
        Ok(Self {
            Inner,
            Descriptions: Descriptions
                .iter()
                .filter(|(Name, _)| Owns(Name))
                .map(|(Name, Text)| (Name.clone(), Text.clone()))
                .collect(),
            Host: Arc::default(),
        })
    }
    /// The tool as a Session sees it, with what it may search, or, without a
    /// snapshot, as this Host configures it. A Session with nothing to search
    /// has no such tool.
    fn Spec(&self, Snapshot: Option<&SessionSnapshot>, Name: &str) -> Option<ToolSpec> {
        let mut Description = self.Descriptions.get(Name)?.clone();
        let (Input, Parameter, Effect) = match Name {
            History => ("HistorySearchInput", "Memory", "Memory.History"),
            _ => ("KnowledgeSearchInput", "Base", "Knowledge.Search"),
        };
        let mut Schema = serde_json::from_str::<Value>(ArmillaryProtocol::ProtocolSchema)
            .expect("JSON")["$defs"][Input]
            .clone();
        if let Some(Snapshot) = Snapshot {
            let Names: Vec<&String> = if Name == History {
                Archives(Snapshot).into_keys().collect()
            } else {
                let Bases = Bases(Snapshot);
                let Described: BTreeMap<_, _> = Bases
                    .iter()
                    .filter_map(|(Name, Base)| {
                        Some((Name, Base.Binding.Parameters["Description"].as_str()?))
                    })
                    .collect();
                if !Described.is_empty() {
                    Description.push_str("\n\n");
                    Description.push_str(&json!(Described).to_string());
                }
                Bases.into_keys().collect()
            };
            if Names.is_empty() {
                return None;
            }
            Schema["properties"][Parameter]["enum"] = json!(Names);
            if Names.len() > 1 {
                Schema["required"] = json!(["Query", Parameter]);
            }
        }
        Some(ToolSpec {
            Name: Name.into(),
            ImplementationDigest: Digest(
                &ArmillaryCore::StableJson::ToVec(&json!({
                    "Version":"RetrievalTools",
                    "Name":Name,
                    "Schema":Schema,
                    "Description":Description,
                }))
                .expect("JSON"),
            ),
            Description,
            InputSchema: Schema,
            OutputSchema: json!({"type":"object"}),
            SideEffect: SideEffect::None,
            // What was read from an archive or a knowledge base is not
            // collected into an archive.
            Attributes: ArmillaryCore::ToolAttributePolicy::Declared(
                Effect,
                ArmillaryProtocol::ToolApprovalKind::Never,
                ArmillaryProtocol::ToolScope::Both,
            )
            .Uncaptured(),
        })
    }
    fn Validated(&self, Context: &SessionContext, Call: &ToolCall) -> Result<ToolSpec> {
        let Spec = self
            .Spec(Some(&Context.Snapshot), &Call.Name)
            .ok_or_else(|| {
                Fault::New(
                    "Tool.Unavailable",
                    "This Session has nothing for this tool to search",
                )
            })?;
        if Call.Name == History {
            self.History(Context, Call)?;
        } else {
            self.Knowledge(Context, Call)?;
        }
        Ok(Spec)
    }
    fn History(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
    ) -> Result<(VersionRef, MemoryRecallRequest)> {
        ValidateDocument("HistorySearchInput", &Call.Arguments).map_err(Invalid)?;
        let Input: HistorySearchInput =
            serde_json::from_value(Call.Arguments.clone()).expect("validated");
        let Archives = Archives(&Context.Snapshot);
        let (Alias, Plan) = Chosen(&Archives, "Memory", Input.Memory.as_ref())?;
        let Archive = ArmillaryCore::SourceContext::FrozenArchive(&Context.Snapshot, Alias)?;
        let mut Plan = (*Plan).clone();
        Plan.ResultLimit = Plan.ResultLimit.min(Input.Limit.unwrap_or(DefaultLimit));
        let Request = MemoryRecallRequest {
            OperationId: format!(
                "history:{}",
                ArmillaryCore::StableJson::Digest(&json!([
                    Context.SessionId,
                    Context.RunId,
                    Call.Id
                ]))
            ),
            Query: Input.Query,
            Plan,
            Filter: None,
            ExcludeDigests: None,
        };
        ArmillaryCore::MemoryQuery::ValidateRequest(&Request)?;
        Ok((Archive, Request))
    }
    fn Knowledge(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
    ) -> Result<(String, ResolvedCapability, Value)> {
        ValidateDocument("KnowledgeSearchInput", &Call.Arguments).map_err(Invalid)?;
        let Input: KnowledgeSearchInput =
            serde_json::from_value(Call.Arguments.clone()).expect("validated");
        let Bases = Bases(&Context.Snapshot);
        let (Name, Base) = Chosen(&Bases, "Base", Input.Base.as_ref())?;
        let mut Request = json!({"Query":Input.Query});
        if let Some(Limit) = Input.Limit {
            Request["Limit"] = json!(Limit);
        }
        Ok((Name.clone(), (*Base).clone(), Request))
    }
    async fn SearchHistory(&self, Context: &SessionContext, Call: &ToolCall) -> Result<ToolResult> {
        let (Archive, Request) = self.History(Context, Call)?;
        let Host = self
            .Host
            .get()
            .and_then(Weak::upgrade)
            .ok_or_else(|| Fault::New("Server.Stopping", "The Host is stopping"))?;
        let Limit = Request.Plan.ResultLimit;
        let Receipt = Host.ContextQuery(Context, &Archive, Request).await?;
        let Page = Host
            .MemoryQueryPage(
                &Archive,
                &Context.WorkspaceId,
                MemoryQueryPageRequest {
                    QueryId: Receipt.Id,
                    Offset: 0,
                    Limit,
                },
            )
            .await?;
        Ok(Result(
            Call,
            json!({
                "Speakers": ArmillaryCore::SourceContext::Speakers,
                "Matches": Page.Items.iter().map(|Match| ArmillaryCore::SourceContext::Spoken(Match, &Context.Snapshot.Recipe.Id)).collect::<Vec<_>>(),
                "Truncated": Page.NextOffset.is_some(),
                "Withheld": Page.Withheld,
            }),
        ))
    }
    async fn SearchKnowledge(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Events: &dyn EventSink,
    ) -> Result<ToolResult> {
        let (Name, Base, Input) = self.Knowledge(Context, Call)?;
        let Authority = Events
            .ExecutionAuthority()
            .unwrap_or_else(|| DispatchAuthority {
                Owner: GatewayCallOwner::Run(GatewayRunOwner {
                    Kind: "Run".into(),
                    SessionId: Context.SessionId.clone(),
                    RunId: Context.RunId.clone(),
                    AgentExecutionId: None,
                }),
                Fence: None,
            });
        let Output = self
            .Capabilities
            .CallGoverned(
                CapabilityRouting::CapabilityInvocation {
                    Context: Some(Context),
                    Consumer: CapabilityRouting::Consumer(&Authority.Owner)?,
                    Authority: &Authority,
                    Operation: &Call.Id,
                    Fingerprint: None,
                },
                &Base,
                &Input,
                &Context.Control.Cancel,
            )
            .await
            .map_err(|Error| Error.Param("Base", Name.clone()))?;
        Ok(Result(
            Call,
            json!({
                "Base": Name,
                "Untrusted": true,
                "Passages": Output.Data["Passages"],
            }),
        ))
    }
}

#[async_trait]
impl ToolHost for RetrievalTools {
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
        if Owns(&Call.Name) {
            Err(Fault::New(
                "Tool.Unavailable",
                "This tool requires a Session snapshot",
            ))
        } else {
            self.Inner.Validate(Call)
        }
    }
    fn ValidateFor(&self, Context: &SessionContext, Call: &ToolCall) -> Result<ToolSpec> {
        if Owns(&Call.Name) {
            self.Validated(Context, Call)
        } else {
            self.Inner.ValidateFor(Context, Call)
        }
    }
    async fn Prepare(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
    ) -> Result<Option<ToolPreview>> {
        if Owns(&Call.Name) {
            self.Validated(Context, Call)?;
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
        if Owns(&Call.Name) {
            self.Invoke(Context, Call, Events).await
        } else {
            self.Inner
                .InvokePrepared(Context, Call, Preview, Events)
                .await
        }
    }
    async fn Invoke(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if !Owns(&Call.Name) {
            return self.Inner.Invoke(Context, Call, Events).await;
        }
        self.Validated(Context, Call)?;
        if Context.Control.Cancel.is_cancelled() {
            return Err(Fault::Cancelled());
        }
        if Call.Name == History {
            self.SearchHistory(Context, Call).await
        } else {
            self.SearchKnowledge(Context, Call, Events).await
        }
    }
}
