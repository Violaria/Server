//! HistorySearch and KnowledgeSearch: a Session's model searches what was said
//! in the earlier Sessions of its workspace and the knowledge bases its Recipe binds.
use crate::*;
use ArmillaryServerPorts::{Digest, EventSink, Gateway::Ledger::DispatchAuthority, ToolSpec};
use async_trait::async_trait;

mod Mail;
pub(crate) use Mail::MailCapability;

const History: &str = "HistorySearch";
const Knowledge: &str = "KnowledgeSearch";
const KnowledgeRead: &str = "KnowledgeRead";
const ToolNames: &[&str] = &[History, Knowledge, KnowledgeRead];
/// Drivers whose bases the Host indexes itself, which can be searched
/// verbatim and whose files can be read.
const Indexed: &[&str] = &["Markdown", "Notion", "GitLab"];
fn IsIndexed(Base: &ResolvedCapability) -> bool {
    Indexed.contains(&Base.Instance.Driver.as_str())
}
/// Whether `name` is one of this host's tools.
pub(crate) fn Owns(Name: &str) -> bool {
    ToolNames.contains(&Name) || Mail::MailNames.contains(&Name)
}
/// Matches a history search returns when it states no limit.
const DefaultLimit: u64 = 5;
/// Matches a history search returns at most.
const MaxLimit: u64 = 20;

pub(crate) struct RetrievalTools {
    pub Inner: Arc<Skills::SkillTools>,
    Descriptions: BTreeMap<String, String>,
    Memory: Arc<ServiceLink<MemoryService>>,
}
impl std::ops::Deref for RetrievalTools {
    type Target = Skills::SkillTools;
    fn deref(&self) -> &Self::Target {
        &self.Inner
    }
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
        Memory: Arc<ServiceLink<MemoryService>>,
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
            Memory,
        })
    }
    /// The tool as a Session sees it, with what it may search, or, without a
    /// snapshot, as this Host configures it. A Session with nothing to search
    /// has no such tool.
    fn Spec(&self, Snapshot: Option<&SessionSnapshot>, Name: &str) -> Option<ToolSpec> {
        let mut Description = self.Descriptions.get(Name)?.clone();
        let (Input, Effect) = match Name {
            History => ("HistorySearchInput", "Memory.History"),
            KnowledgeRead => ("KnowledgeReadInput", "Knowledge.Read"),
            _ => ("KnowledgeSearchInput", "Knowledge.Search"),
        };
        let mut Schema = serde_json::from_str::<Value>(ArmillaryProtocol::ProtocolSchema)
            .expect("JSON")["$defs"][Input]
            .clone();
        if let Some(Snapshot) = Snapshot.filter(|_| Name != History) {
            let mut Bases = Bases(Snapshot);
            if Name == KnowledgeRead {
                Bases.retain(|_, Base| IsIndexed(Base));
            }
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
            let Names: Vec<&String> = Bases.into_keys().collect();
            if Names.is_empty() {
                return None;
            }
            Schema["properties"]["Base"]["enum"] = json!(Names);
            if Names.len() > 1 {
                let mut Required = Schema["required"].clone();
                if let Some(Required) = Required.as_array_mut() {
                    Required.push(json!("Base"));
                }
                Schema["required"] = Required;
            }
        }
        Some(ToolSpec {
            Freeform: None,
            Name: Name.into(),
            ImplementationDigest: Digest(
                &ArmillaryServerPorts::StableJson::ToVec(&json!({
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
            Attributes: ArmillaryServerPorts::ToolAttributePolicy::Declared(
                Effect,
                ArmillaryProtocol::ToolApprovalKind::Never,
                ArmillaryProtocol::ToolScope::Both,
            ),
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
        match Call.Name.as_str() {
            History => {
                self.History(Call)?;
            }
            KnowledgeRead => {
                self.Read(Context, Call)?;
            }
            _ => {
                self.Knowledge(Context, Call)?;
            }
        }
        Ok(Spec)
    }
    fn History(&self, Call: &ToolCall) -> Result<HistorySearchInput> {
        ValidateDocument("HistorySearchInput", &Call.Arguments).map_err(Invalid)?;
        Ok(serde_json::from_value(Call.Arguments.clone()).expect("validated"))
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
        if Input.Exact == Some(true) {
            if !IsIndexed(Base) {
                return Err(Fault::New(
                    "Knowledge.ExactUnsupported",
                    "This knowledge base cannot be searched verbatim",
                )
                .Param("Base", Name.clone()));
            }
            Request["Exact"] = json!(true);
        }
        Ok((Name.clone(), (*Base).clone(), Request))
    }
    fn Read(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
    ) -> Result<(String, ResolvedCapability, Value)> {
        ValidateDocument("KnowledgeReadInput", &Call.Arguments).map_err(Invalid)?;
        let Input: KnowledgeReadInput =
            serde_json::from_value(Call.Arguments.clone()).expect("validated");
        let mut Bases = Bases(&Context.Snapshot);
        Bases.retain(|_, Base| IsIndexed(Base));
        let (Name, Base) = Chosen(&Bases, "Base", Input.Base.as_ref())?;
        let mut Read = json!({"Path":Input.Path});
        if let Some(Line) = Input.StartLine {
            Read["StartLine"] = json!(Line);
        }
        if let Some(Line) = Input.EndLine {
            Read["EndLine"] = json!(Line);
        }
        Ok((Name.clone(), (*Base).clone(), json!({"Read":Read})))
    }
    pub(crate) fn MemoryService(&self) -> Result<Arc<MemoryService>> {
        self.Memory
            .Resolve()
            .ok_or_else(|| Fault::New("Server.Stopping", "The Host is stopping"))
    }
    async fn SearchHistory(&self, Context: &SessionContext, Call: &ToolCall) -> Result<ToolResult> {
        let Input = self.History(Call)?;
        let Memory = self.MemoryService()?;
        let Limit = (match Input.Limit {
            Some(Explicit) => Explicit,
            // Search returns a bounded page when no limit was requested.
            None => DefaultLimit,
        })
        .min(MaxLimit) as usize;
        let Found = Memory
            .Store
            .SearchHistory(
                &Context.WorkspaceId,
                &Context.SessionId,
                &Input.Query,
                Limit,
            )
            .await?;
        Ok(Result(Call, json!(Found)))
    }
    async fn SearchKnowledge(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Events: &dyn EventSink,
    ) -> Result<ToolResult> {
        let (Name, Base, Input) = if Call.Name == KnowledgeRead {
            self.Read(Context, Call)?
        } else {
            self.Knowledge(Context, Call)?
        };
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
        if Call.Name == KnowledgeRead {
            let mut Read = Output.Data;
            Read["Base"] = json!(Name);
            Read["Untrusted"] = json!(true);
            return Ok(Result(Call, Read));
        }
        let mut Found = json!({
            "Base": Name,
            "Untrusted": true,
            "Passages": Output.Data["Passages"],
        });
        if Output.Data["Incomplete"] == true {
            Found["Incomplete"] = json!(true);
        }
        Ok(Result(Call, Found))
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
        Tools.extend(
            Mail::MailNames
                .iter()
                .filter_map(|Name| self.MailSpec(None, Name)),
        );
        Tools
    }
    fn DescribeFor(&self, Snapshot: &SessionSnapshot) -> Vec<ToolSpec> {
        let mut Tools = self.Inner.DescribeFor(Snapshot);
        Tools.extend(
            ToolNames
                .iter()
                .filter_map(|Name| self.Spec(Some(Snapshot), Name)),
        );
        Tools.extend(
            Mail::MailNames
                .iter()
                .filter_map(|Name| self.MailSpec(Some(Snapshot), Name)),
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
        if Mail::MailNames.contains(&Call.Name.as_str()) {
            self.MailValidated(Context, Call)
        } else if Owns(&Call.Name) {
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
        if Mail::MailNames.contains(&Call.Name.as_str()) {
            self.MailPreview(Context, Call).await
        } else if Owns(&Call.Name) {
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
        if Mail::MailNames.contains(&Call.Name.as_str()) {
            self.MailInvoke(Context, Call, Preview, Events).await
        } else if Owns(&Call.Name) {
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
        if Mail::MailNames.contains(&Call.Name.as_str()) {
            return self.MailInvoke(Context, Call, None, Events).await;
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
