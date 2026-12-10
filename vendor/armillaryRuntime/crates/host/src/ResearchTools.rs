//! Research uses the same prepared-call journal as every other durable tool.
use crate::*;
use ArmillaryCore::{
    EventSink, ToolSpec, digest,
    Gateway::Ledger::DispatchAuthority,
    Research::{
        DispatchGuard, WebDocumentReader,
        Ledger::{Admission, Operation, Request, Reservation},
    },
    StableJson,
};
use ArmillaryDrivers::Research::Network::{Scope, documentUrl};
use async_trait::async_trait;

mod Evidence;
const TOOLS: &[&str] = &["WebSearch", "WebFetch"];
/// Whether `name` is one of this host's tools.
pub(crate) fn owns(name: &str) -> bool {
    TOOLS.contains(&name)
}
pub(crate) struct ResearchTools {
    pub inner: Arc<Tools>,
    research: Arc<Research::Research>,
    store: Store,
}
impl std::ops::Deref for ResearchTools {
    type Target = Tools;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}
impl ResearchTools {
    pub fn new(inner: Arc<Tools>, research: Arc<Research::Research>, store: Store) -> Result<Self> {
        if inner
            .describe()
            .iter()
            .any(|toolSpec| TOOLS.contains(&toolSpec.name.as_str()))
        {
            return Err(Fault::new(
                "research.toolConflict",
                "Research tool names are reserved",
            ));
        }
        Ok(Self {
            inner,
            research,
            store,
        })
    }
    fn spec(&self, name: &str, snapshot: Option<&SessionSnapshot>) -> Option<ToolSpec> {
        let description = self.research.descriptions.get(name)?;
        let binding = snapshot.and_then(|snapshot| snapshot.research.as_ref());
        if snapshot.is_some()
            && binding.is_none_or(|binding| {
                if name == "WebSearch" {
                    binding.search.is_empty()
                } else {
                    binding.fetchScope.is_none()
                }
            })
        {
            return None;
        }
        let schemaName = if name == "WebSearch" {
            "ResearchSearchRequest"
        } else {
            "ResearchFetchRequest"
        };
        let mut inputSchema = serde_json::from_str::<Value>(ArmillaryProtocol::ProtocolSchema)
            .expect("bundled schema")["$defs"][schemaName]
            .clone();
        if name == "WebSearch"
            && let Some(binding) = binding
        {
            inputSchema["properties"]["binding"]["enum"] =
                json!(binding.search.keys().collect::<Vec<_>>());
        }
        Some(ToolSpec {
            name: name.into(), description: description.clone(), inputSchema,
            outputSchema: json!({"type":"object"}), sideEffect: SideEffect::Reconcile,
            implementationDigest: digest(&StableJson::toVec(&json!({"version":"researchTools", "name":name,"description":description,"binding":binding})).expect("JSON")),
            // Research is a read whose unknown dispatch is reconciled. The
            // research ledger records each request under its owning execution
            // and archives its evidence, so capture collects none of it.
            attributes: ArmillaryCore::ToolAttributePolicy::declared(
                if name == "WebSearch" {
                    "research.search"
                } else {
                    "research.fetch"
                },
                ArmillaryProtocol::ToolApprovalKind::Never,
                ArmillaryProtocol::ToolScope::Both,
            )
            .uncaptured()
            .selfRecorded(),
        })
    }
    fn plan(&self, context: &SessionContext, call: &ToolCall) -> Result<ResearchCallPreview> {
        let spec = self
            .spec(&call.name, Some(&context.snapshot))
            .ok_or_else(|| {
                Fault::new(
                    "research.disabled",
                    "Research tool is not configured for this Session",
                )
            })?;
        if !context
            .snapshot
            .recipe
            .permissions
            .allowedTools
            .contains(&call.name)
        {
            return Err(Fault::new("tool.denied", "Research tool is not authorized"));
        }
        self.research.validateSnapshot(&context.snapshot)?;
        let frozen = context
            .snapshot
            .research
            .as_ref()
            .expect("validated binding");
        let (action, scope, search) = match call.name.as_str() {
            "WebSearch" => {
                ValidateDocument("ResearchSearchRequest", &call.arguments)
                    .map_err(|error| Fault::new("tool.invalidArguments", error))?;
                let request: ResearchSearchRequest =
                    serde_json::from_value(call.arguments.clone()).expect("validated request");
                let search = frozen.search.get(&request.binding).ok_or_else(|| {
                    Fault::new(
                        "research.binding",
                        "Search alias is not bound in this Session",
                    )
                })?;
                self.research
                    .providers
                    .get(&search.instance.provider)?
                    .validateRequest(search, &request)?;
                (
                    ResearchAction::Search(ResearchSearchAction {
                        kind: "search".into(),
                        request,
                    }),
                    search.scope.clone(),
                    Some(search.clone()),
                )
            }
            "WebFetch" => {
                ValidateDocument("ResearchFetchRequest", &call.arguments)
                    .map_err(|error| Fault::new("tool.invalidArguments", error))?;
                let request: ResearchFetchRequest =
                    serde_json::from_value(call.arguments.clone()).expect("validated request");
                let scope = frozen.fetchScope.as_ref().expect("available scope");
                let (_, url) = documentUrl(&request.url)?;
                Scope::from(scope).validateUrl(&url)?;
                (
                    ResearchAction::Fetch(ResearchFetchAction {
                        kind: "fetch".into(),
                        request,
                    }),
                    scope.clone(),
                    None,
                )
            }
            _ => return Err(Fault::new("tool.unknown", "Unknown research tool")),
        };
        Ok(ResearchCallPreview {
            workspaceId: context.workspaceId.clone(),
            action,
            scope,
            search,
            bindingDigest: digest(&StableJson::toVec(frozen).expect("snapshot")),
            implementationDigest: spec.implementationDigest,
            budget: context
                .snapshot
                .recipe
                .research
                .as_ref()
                .expect("validated binding")
                .budget
                .clone(),
        })
    }
    fn preview(&self, context: &SessionContext, call: &ToolCall) -> Result<ToolPreview> {
        let research = self.plan(context, call)?;
        if StableJson::toVec(&json!(research)).expect("preview").len()
            > crate::Limits::RESEARCH_PREVIEW_BYTES
        {
            return Err(Fault::new(
                "research.previewLimit",
                format!(
                    "Prepared research configuration exceeds the {} journal allowance",
                    ArmillaryCore::Limits::byteSize(crate::Limits::RESEARCH_PREVIEW_BYTES)
                ),
            ));
        }
        Ok(ToolPreview::Research(ResearchToolPreview {
            kind: "research".into(),
            digest: digest(&StableJson::toVec(&json!(research)).expect("preview")),
            research,
        }))
    }
    async fn execute(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        preview: &ToolPreview,
        events: &dyn EventSink,
    ) -> Result<ToolResult> {
        let ToolPreview::Research(research) = preview else {
            unreachable!("checked preview")
        };
        let authority = events.executionAuthority().ok_or_else(|| {
            Fault::new(
                "research.owner",
                "Research requires a durable execution journal",
            )
        })?;
        let (owner, session) = match &authority.owner {
            GatewayCallOwner::Run(owner) => {
                (ResearchCallOwner::Run(owner.clone()), &owner.sessionId)
            }
            GatewayCallOwner::Agent(owner) => {
                (ResearchCallOwner::Agent(owner.clone()), &owner.sessionId)
            }
            GatewayCallOwner::Workflow(owner) => {
                (ResearchCallOwner::Workflow(owner.clone()), &owner.sessionId)
            }
            _ => {
                return Err(Fault::new(
                    "research.owner",
                    "Research requires an Agent or workflow owner",
                ));
            }
        };
        if session != &context.sessionId {
            return Err(Fault::new(
                "research.owner",
                "Execution belongs to another Session",
            ));
        }
        if context.control.cancel.is_cancelled() {
            return Err(Fault::cancelled());
        }
        let operation = match &research.research.action {
            ResearchAction::Search(action) => Operation::Search {
                binding: action.request.binding.clone(),
            },
            ResearchAction::Fetch(_) => Operation::Fetch,
        };
        let reservation = match self
            .store
            .reserveResearch(
                &authority,
                &Request {
                    callId: call.id.clone(),
                    inputDigest: preview.Digest().into(),
                    operation,
                },
            )
            .await
        {
            Err(error) if error.code != "research.uncertain" => {
                return Ok(ToolResult {
                    callId: call.id.clone(),
                    name: call.name.clone(),
                    content: json!({"code":error.code,"message":error.message,"stage":"notSent"}),
                    isError: true,
                    artifacts: vec![],
                    receipt: None,
                    skill: None,
                });
            }
            Err(error) => return Err(error),
            Ok(Admission::Saved(saved)) => {
                return serde_json::from_value(saved).map_err(|_| {
                    Fault::new("research.receipt", "Saved research receipt is invalid")
                });
            }
            Ok(Admission::Reserved(value)) => value,
        };
        let dispatch = BudgetDispatch {
            store: self.store.clone(),
            authority: authority.clone(),
            reservation: reservation.clone(),
            sent: Mutex::new(false),
        };
        let mut scope = research.research.scope.clone();
        scope.maxWireBytes = reservation.maxWireBytes;
        scope.maxDecodedBytes = reservation.maxDecodedBytes;
        let source = Evidence::Source {
            context,
            call,
            requestId: &reservation.id,
            owner,
        };
        let output = match &research.research.action {
            ResearchAction::Search(action) => {
                let mut binding = research.research.search.clone().expect("search preview");
                binding.scope = scope;
                match self
                    .research
                    .providers
                    .get(&binding.instance.provider)?
                    .searchWithDispatch(
                        &binding,
                        &action.request,
                        &context.control.cancel,
                        &dispatch,
                    )
                    .await
                {
                    Ok(output) => {
                        self.searchEvidence(&source, &binding, &action.request, output)
                            .await
                    }
                    Err(error) => Err(error),
                }
            }
            ResearchAction::Fetch(action) => {
                match self
                    .research
                    .reader
                    .readWithDispatch(
                        &scope,
                        &action.request.url,
                        &context.control.cancel,
                        &dispatch,
                    )
                    .await
                {
                    Ok(output) => self.pageEvidence(&source, &scope, output).await,
                    Err(error) => Err(error),
                }
            }
        };
        let evidence = match output {
            Ok(value) => value,
            Err(error) => {
                // Only storage can prove that no dispatch marker was committed.
                // A committed marker is never refunded on a timeout or lost response.
                self.store.releaseResearch(&authority, &reservation).await.map_err(|_| Fault::new("research.uncertain", "Research may have been dispatched; its allowance is retained and automatic replay is blocked").param("cause", error.code.clone()))?;
                return Ok(ToolResult {
                    callId: call.id.clone(),
                    name: call.name.clone(),
                    content: json!({"code":error.code,"message":error.message,"stage":"notSent"}),
                    isError: true,
                    artifacts: vec![],
                    receipt: None,
                    skill: None,
                });
            }
        };
        let mut result = ToolResult {
            callId: call.id.clone(),
            name: call.name.clone(),
            content: evidence.inline,
            isError: evidence.isError,
            artifacts: evidence.artifacts,
            skill: None,
            receipt: Some(EffectReceipt::Research(ResearchEffectReceipt {
                kind: "research".into(),
                research: ResearchCallReceipt {
                    preview: preview.clone(),
                    requestId: reservation.id.clone(),
                    evidence: evidence.reference,
                    wireBytes: evidence.wireBytes,
                    decodedBytes: evidence.decodedBytes,
                    outcome: "confirmed".into(),
                },
            })),
        };
        Evidence::boundResult(&mut result)?;
        ValidateDocument("ToolResult", &json!(result))
            .map_err(|error| Fault::new("research.receipt", error))?;
        self.store
            .settleResearchTool(
                &authority,
                &reservation,
                evidence.wireBytes,
                evidence.decodedBytes,
                &result,
            )
            .await?;
        Ok(result)
    }
}
struct BudgetDispatch {
    store: Store,
    authority: DispatchAuthority,
    reservation: Reservation,
    sent: Mutex<bool>,
}
#[async_trait]
impl DispatchGuard for BudgetDispatch {
    async fn beforeSend(&self) -> Result<()> {
        let mut sent = self.sent.lock().await;
        if *sent {
            self.store.authorizeGatewayOwner(&self.authority).await?;
        } else {
            self.store
                .dispatchResearch(&self.authority, &self.reservation)
                .await?;
            *sent = true;
        }
        Ok(())
    }
}
#[async_trait]
impl ToolHost for ResearchTools {
    fn describe(&self) -> Vec<ToolSpec> {
        let mut specs = self.inner.describe();
        specs.extend(TOOLS.iter().filter_map(|name| self.spec(name, None)));
        specs
    }
    fn describeFor(&self, snapshot: &SessionSnapshot) -> Vec<ToolSpec> {
        let mut specs = self.inner.describeFor(snapshot);
        specs.extend(
            TOOLS
                .iter()
                .filter_map(|name| self.spec(name, Some(snapshot))),
        );
        specs
    }
    fn validate(&self, call: &ToolCall) -> Result<ToolSpec> {
        if TOOLS.contains(&call.name.as_str()) {
            Err(Fault::new(
                "research.context",
                "Research requires a Session snapshot",
            ))
        } else {
            self.inner.validate(call)
        }
    }
    fn validateFor(&self, context: &SessionContext, call: &ToolCall) -> Result<ToolSpec> {
        if !TOOLS.contains(&call.name.as_str()) {
            return self.inner.validateFor(context, call);
        }
        self.plan(context, call)?;
        Ok(self
            .spec(&call.name, Some(&context.snapshot))
            .expect("validated tool"))
    }
    async fn prepare(
        &self,
        context: &SessionContext,
        call: &ToolCall,
    ) -> Result<Option<ToolPreview>> {
        if !TOOLS.contains(&call.name.as_str()) {
            return self.inner.prepare(context, call).await;
        }
        self.preview(context, call).map(Some)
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
        let expected = self.preview(context, call)?;
        if preview != Some(&expected) {
            return Err(Fault::new(
                "tool.invalidPreview",
                "Research request differs from its prepared preview",
            ));
        }
        self.execute(context, call, &expected, events).await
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
        Err(Fault::new(
            "tool.previewRequired",
            "Research requires a durable prepared call",
        ))
    }
}

#[cfg(test)]
mod Tests;
