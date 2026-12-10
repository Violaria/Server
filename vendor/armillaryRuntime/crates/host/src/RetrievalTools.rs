//! HistorySearch and KnowledgeSearch: a Session's model searches the archives
//! its Recipe recalls from and the knowledge bases its Recipe binds.
use crate::*;
use ArmillaryCore::{EventSink, ToolSpec, digest, Gateway::Ledger::DispatchAuthority};
use async_trait::async_trait;
use std::sync::{OnceLock, Weak};

const HISTORY: &str = "HistorySearch";
const KNOWLEDGE: &str = "KnowledgeSearch";
const TOOLS: &[&str] = &[HISTORY, KNOWLEDGE];
/// Whether `name` is one of this host's tools.
pub(crate) fn owns(name: &str) -> bool {
    TOOLS.contains(&name)
}
/// Matches a history search returns when it states no limit.
const DEFAULT_LIMIT: u64 = 5;

pub(crate) struct RetrievalTools {
    pub inner: Arc<Skills::SkillTools>,
    descriptions: BTreeMap<String, String>,
    pub host: Arc<OnceLock<Weak<Host>>>,
}
impl std::ops::Deref for RetrievalTools {
    type Target = Skills::SkillTools;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

/// The archives a Session may search: the ones its Recipe recalls from.
fn archives(snapshot: &SessionSnapshot) -> BTreeMap<&String, (&VersionRef, &MemoryRecallPlan)> {
    snapshot
        .recipe
        .sourceMemory
        .iter()
        .flat_map(|policy| &policy.bindings)
        .filter_map(|(alias, binding)| {
            let recall = binding.recall.as_ref()?;
            Some((alias, (&binding.archive, &recall.plan)))
        })
        .collect()
}
/// The knowledge bases a Session may search: the ones its Recipe binds.
fn bases(snapshot: &SessionSnapshot) -> BTreeMap<&String, &ResolvedCapability> {
    snapshot
        .capabilityBindings
        .iter()
        .flatten()
        .filter(|(_, resolved)| resolved.capability.id == CapabilityRouting::RETRIEVAL)
        .collect()
}
/// The one entry a call names, or the only one there is.
fn chosen<'a, T>(
    entries: &'a BTreeMap<&'a String, T>,
    parameter: &str,
    name: Option<&'a String>,
) -> Result<(&'a String, &'a T)> {
    match name {
        Some(name) => entries.get(name).map(|entry| (name, entry)),
        None if entries.len() == 1 => entries.iter().next().map(|(name, entry)| (*name, entry)),
        None => None,
    }
    .ok_or_else(|| {
        let names: Vec<_> = entries.keys().map(|name| name.as_str()).collect();
        invalid(format!("{parameter} must be one of: {}", names.join(", ")))
    })
}
fn invalid(error: String) -> Fault {
    Fault::new("tool.invalidArguments", error)
}
fn result(call: &ToolCall, content: Value) -> ToolResult {
    ToolResult {
        callId: call.id.clone(),
        name: call.name.clone(),
        content,
        isError: false,
        artifacts: vec![],
        receipt: None,
        skill: None,
    }
}

impl RetrievalTools {
    pub fn new(
        inner: Arc<Skills::SkillTools>,
        descriptions: &BTreeMap<String, String>,
    ) -> Result<Self> {
        if inner.describe().iter().any(|spec| owns(&spec.name)) {
            return Err(Fault::new(
                "tool.duplicate",
                "Worker duplicates reserved search tool",
            ));
        }
        Ok(Self {
            inner,
            descriptions: descriptions
                .iter()
                .filter(|(name, _)| owns(name))
                .map(|(name, text)| (name.clone(), text.clone()))
                .collect(),
            host: Arc::default(),
        })
    }
    /// The tool as a Session sees it, with what it may search, or, without a
    /// snapshot, as this Host configures it. A Session with nothing to search
    /// has no such tool.
    fn spec(&self, snapshot: Option<&SessionSnapshot>, name: &str) -> Option<ToolSpec> {
        let mut description = self.descriptions.get(name)?.clone();
        let (input, parameter, effect) = match name {
            HISTORY => ("HistorySearchInput", "memory", "memory.history"),
            _ => ("KnowledgeSearchInput", "base", "knowledge.search"),
        };
        let mut schema =
            serde_json::from_str::<Value>(ArmillaryProtocol::ProtocolSchema).expect("JSON")["$defs"][input]
                .clone();
        if let Some(snapshot) = snapshot {
            let names: Vec<&String> = if name == HISTORY {
                archives(snapshot).into_keys().collect()
            } else {
                let bases = bases(snapshot);
                let described: BTreeMap<_, _> = bases
                    .iter()
                    .filter_map(|(name, base)| {
                        Some((name, base.binding.parameters["description"].as_str()?))
                    })
                    .collect();
                if !described.is_empty() {
                    description.push_str("\n\n");
                    description.push_str(&json!(described).to_string());
                }
                bases.into_keys().collect()
            };
            if names.is_empty() {
                return None;
            }
            schema["properties"][parameter]["enum"] = json!(names);
            if names.len() > 1 {
                schema["required"] = json!(["query", parameter]);
            }
        }
        Some(ToolSpec {
            name: name.into(),
            implementationDigest: digest(
                &ArmillaryCore::StableJson::toVec(&json!({
                    "version":"retrievalTools",
                    "name":name,
                    "schema":schema,
                    "description":description,
                }))
                .expect("JSON"),
            ),
            description,
            inputSchema: schema,
            outputSchema: json!({"type":"object"}),
            sideEffect: SideEffect::None,
            // What was read from an archive or a knowledge base is not
            // collected into an archive.
            attributes: ArmillaryCore::ToolAttributePolicy::declared(
                effect,
                ArmillaryProtocol::ToolApprovalKind::Never,
                ArmillaryProtocol::ToolScope::Both,
            )
            .uncaptured(),
        })
    }
    fn validated(&self, context: &SessionContext, call: &ToolCall) -> Result<ToolSpec> {
        let spec = self
            .spec(Some(&context.snapshot), &call.name)
            .ok_or_else(|| {
                Fault::new(
                    "tool.unavailable",
                    "This Session has nothing for this tool to search",
                )
            })?;
        if call.name == HISTORY {
            self.history(context, call)?;
        } else {
            self.knowledge(context, call)?;
        }
        Ok(spec)
    }
    fn history(
        &self,
        context: &SessionContext,
        call: &ToolCall,
    ) -> Result<(VersionRef, MemoryRecallRequest)> {
        ValidateDocument("HistorySearchInput", &call.arguments).map_err(invalid)?;
        let input: HistorySearchInput =
            serde_json::from_value(call.arguments.clone()).expect("validated");
        let archives = archives(&context.snapshot);
        let (_, (archive, plan)) = chosen(&archives, "memory", input.memory.as_ref())?;
        let mut plan = (*plan).clone();
        plan.resultLimit = plan.resultLimit.min(input.limit.unwrap_or(DEFAULT_LIMIT));
        let request = MemoryRecallRequest {
            operationId: format!(
                "history:{}",
                ArmillaryCore::StableJson::digest(&json!([
                    context.sessionId,
                    context.runId,
                    call.id
                ]))
            ),
            query: input.query,
            plan,
            filter: None,
            excludeDigests: None,
        };
        ArmillaryCore::MemoryQuery::validateRequest(&request)?;
        Ok(((*archive).clone(), request))
    }
    fn knowledge(
        &self,
        context: &SessionContext,
        call: &ToolCall,
    ) -> Result<(String, ResolvedCapability, Value)> {
        ValidateDocument("KnowledgeSearchInput", &call.arguments).map_err(invalid)?;
        let input: KnowledgeSearchInput =
            serde_json::from_value(call.arguments.clone()).expect("validated");
        let bases = bases(&context.snapshot);
        let (name, base) = chosen(&bases, "base", input.base.as_ref())?;
        let mut request = json!({"query":input.query});
        if let Some(limit) = input.limit {
            request["limit"] = json!(limit);
        }
        Ok((name.clone(), (*base).clone(), request))
    }
    async fn searchHistory(&self, context: &SessionContext, call: &ToolCall) -> Result<ToolResult> {
        let (archive, request) = self.history(context, call)?;
        let host = self
            .host
            .get()
            .and_then(Weak::upgrade)
            .ok_or_else(|| Fault::new("server.stopping", "The Host is stopping"))?;
        let limit = request.plan.resultLimit;
        let receipt = host.contextQuery(context, &archive, request).await?;
        let page = host
            .memoryQueryPage(
                &archive,
                &context.workspaceId,
                MemoryQueryPageRequest {
                    queryId: receipt.id,
                    offset: 0,
                    limit,
                },
            )
            .await?;
        Ok(result(
            call,
            json!({
                "matches": page.items,
                "truncated": page.nextOffset.is_some(),
                "withheld": page.withheld,
            }),
        ))
    }
    async fn searchKnowledge(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        events: &dyn EventSink,
    ) -> Result<ToolResult> {
        let (name, base, input) = self.knowledge(context, call)?;
        let authority = events
            .executionAuthority()
            .unwrap_or_else(|| DispatchAuthority {
                owner: GatewayCallOwner::Run(GatewayRunOwner {
                    kind: "run".into(),
                    sessionId: context.sessionId.clone(),
                    runId: context.runId.clone(),
                    agentExecutionId: None,
                }),
                fence: None,
            });
        let output = self
            .capabilities
            .callGoverned(
                CapabilityRouting::CapabilityInvocation {
                    context: Some(context),
                    consumer: CapabilityRouting::consumer(&authority.owner)?,
                    authority: &authority,
                    operation: &call.id,
                    fingerprint: None,
                },
                &base,
                &input,
                &context.control.cancel,
            )
            .await
            .map_err(|error| error.param("base", name.clone()))?;
        Ok(result(
            call,
            json!({
                "base": name,
                "untrusted": true,
                "passages": output.data["passages"],
            }),
        ))
    }
}

#[async_trait]
impl ToolHost for RetrievalTools {
    fn workflowSubmission(&self, id: &str, workflow: &WorkflowRunInput) -> Result<ToolCall> {
        self.inner.workflowSubmission(id, workflow)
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
        if owns(&call.name) {
            Err(Fault::new(
                "tool.unavailable",
                "This tool requires a Session snapshot",
            ))
        } else {
            self.inner.validate(call)
        }
    }
    fn validateFor(&self, context: &SessionContext, call: &ToolCall) -> Result<ToolSpec> {
        if owns(&call.name) {
            self.validated(context, call)
        } else {
            self.inner.validateFor(context, call)
        }
    }
    async fn prepare(
        &self,
        context: &SessionContext,
        call: &ToolCall,
    ) -> Result<Option<ToolPreview>> {
        if owns(&call.name) {
            self.validated(context, call)?;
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
        if owns(&call.name) {
            self.invoke(context, call, events).await
        } else {
            self.inner
                .invokePrepared(context, call, preview, events)
                .await
        }
    }
    async fn invoke(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if !owns(&call.name) {
            return self.inner.invoke(context, call, events).await;
        }
        self.validated(context, call)?;
        if context.control.cancel.is_cancelled() {
            return Err(Fault::cancelled());
        }
        if call.name == HISTORY {
            self.searchHistory(context, call).await
        } else {
            self.searchKnowledge(context, call, events).await
        }
    }
}
