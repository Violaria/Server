//! Research uses the same prepared-call journal as every other durable tool.
use crate::*;
use ArmillaryDrivers::Research::Network::{DocumentUrl, Scope};
use ArmillaryServerPorts::{
    Digest, EventSink,
    Gateway::Ledger::DispatchAuthority,
    Research::{
        DispatchGuard,
        Ledger::{Admission, Operation, Request, Reservation},
        WebDocumentReader,
    },
    StableJson, ToolSpec,
};
use async_trait::async_trait;

mod Evidence;
const Tools: &[&str] = &["WebSearch", "WebFetch"];
/// Whether `name` is one of this host's tools.
pub(crate) fn Owns(Name: &str) -> bool {
    Tools.contains(&Name)
}
pub(crate) struct ResearchTools {
    pub Inner: Arc<Tools>,
    Research: Arc<Research::Research>,
    Store: Store,
}
impl std::ops::Deref for ResearchTools {
    type Target = Tools;
    fn deref(&self) -> &Self::Target {
        &self.Inner
    }
}
impl ResearchTools {
    pub fn New(Inner: Arc<Tools>, Research: Arc<Research::Research>, Store: Store) -> Result<Self> {
        if Inner
            .Describe()
            .iter()
            .any(|ToolSpec| Tools.contains(&ToolSpec.Name.as_str()))
        {
            return Err(Fault::New(
                "Research.ToolConflict",
                "Research tool names are reserved",
            ));
        }
        Ok(Self {
            Inner,
            Research,
            Store,
        })
    }
    /// Keeps an image that Read returned as an artifact of the Session; the
    /// model receives the image itself when its binding reads images.
    async fn Images(&self, Context: &SessionContext, mut Result: ToolResult) -> Result<ToolResult> {
        if Result.Name != "Read" || Result.IsError {
            return Ok(Result);
        }
        let Some((MediaType, Bytes)) = ArmillaryServerPorts::ToolImages::Decode(&Result.Content)
        else {
            return Ok(Result);
        };
        let Path = Result.Content["Path"].clone();
        let Artifact = self
            .Store
            .PublishArtifactOnce(
                &Context.SessionId,
                &Bytes,
                &MediaType,
                json!({"Kind":"ToolImage","Tool":"Read","Path":Path}),
            )
            .await?;
        Result.Content = json!({"Path":Path,"MediaType":MediaType,"Size":Bytes.len().to_string(),"Artifact":Artifact.Id});
        Result.Artifacts.push(Artifact);
        Ok(Result)
    }
    fn Spec(&self, Name: &str, Snapshot: Option<&SessionSnapshot>) -> Option<ToolSpec> {
        let Description = self.Research.Descriptions.get(Name)?;
        let Binding = Snapshot.and_then(|Snapshot| Snapshot.Research.as_ref());
        if Snapshot.is_some()
            && Binding.is_none_or(|Binding| {
                if Name == "WebSearch" {
                    Binding.Search.is_empty()
                } else {
                    Binding.FetchScope.is_none()
                }
            })
        {
            return None;
        }
        let SchemaName = if Name == "WebSearch" {
            "ResearchSearchRequest"
        } else {
            "ResearchFetchRequest"
        };
        let mut InputSchema = serde_json::from_str::<Value>(ArmillaryProtocol::ProtocolSchema)
            .expect("bundled schema")["$defs"][SchemaName]
            .clone();
        if Name == "WebSearch"
            && let Some(Binding) = Binding
        {
            InputSchema["properties"]["Binding"]["enum"] =
                json!(Binding.Search.keys().collect::<Vec<_>>());
        }
        Some(ToolSpec {
            Freeform: None,
            Name: Name.into(), Description: Description.clone(), InputSchema,
            OutputSchema: json!({"type":"object"}), SideEffect: SideEffect::Reconcile,
            ImplementationDigest: Digest(&StableJson::ToVec(&json!({"Version":"ResearchTools", "Name":Name,"Description":Description,"Binding":Binding})).expect("JSON")),
            // Research is a read whose unknown dispatch is reconciled. The
            // research ledger records each request under its owning execution
            // and archives its evidence, so capture collects none of it.
            Attributes: ArmillaryServerPorts::ToolAttributePolicy::Declared(
                if Name == "WebSearch" {
                    "Research.Search"
                } else {
                    "Research.Fetch"
                },
                ArmillaryProtocol::ToolApprovalKind::Never,
                ArmillaryProtocol::ToolScope::Both,
            )
            .SelfRecorded(),
        })
    }
    fn Plan(&self, Context: &SessionContext, Call: &ToolCall) -> Result<ResearchCallPreview> {
        let Spec = self
            .Spec(&Call.Name, Some(&Context.Snapshot))
            .ok_or_else(|| {
                Fault::New(
                    "Research.Disabled",
                    "Research tool is not configured for this Session",
                )
            })?;
        if !Context
            .Snapshot
            .Recipe
            .Permissions
            .AllowedTools
            .contains(&Call.Name)
        {
            return Err(Fault::New("Tool.Denied", "Research tool is not authorized"));
        }
        self.Research.ValidateSnapshot(&Context.Snapshot)?;
        let Frozen = Context
            .Snapshot
            .Research
            .as_ref()
            .expect("validated binding");
        let (Action, Scope, Search) = match Call.Name.as_str() {
            "WebSearch" => {
                ValidateDocument("ResearchSearchRequest", &Call.Arguments)
                    .map_err(|Error| Fault::New("Tool.InvalidArguments", Error))?;
                let Request: ResearchSearchRequest =
                    serde_json::from_value(Call.Arguments.clone()).expect("validated request");
                let Search = Frozen.Search.get(&Request.Binding).ok_or_else(|| {
                    Fault::New(
                        "Research.Binding",
                        "Search alias is not bound in this Session",
                    )
                })?;
                self.Research
                    .Providers
                    .Get(&Search.Instance.Provider)?
                    .ValidateRequest(Search, &Request)?;
                (
                    ResearchAction::Search(ResearchSearchAction {
                        Kind: "Search".into(),
                        Request,
                    }),
                    Search.Scope.clone(),
                    Some(Search.clone()),
                )
            }
            "WebFetch" => {
                ValidateDocument("ResearchFetchRequest", &Call.Arguments)
                    .map_err(|Error| Fault::New("Tool.InvalidArguments", Error))?;
                let Request: ResearchFetchRequest =
                    serde_json::from_value(Call.Arguments.clone()).expect("validated request");
                let Scope = Frozen.FetchScope.as_ref().expect("available scope");
                let (_, Url) = DocumentUrl(&Request.Url)?;
                Scope::from(Scope).ValidateUrl(&Url)?;
                (
                    ResearchAction::Fetch(ResearchFetchAction {
                        Kind: "Fetch".into(),
                        Request,
                    }),
                    Scope.clone(),
                    None,
                )
            }
            _ => return Err(Fault::New("Tool.Unknown", "Unknown research tool")),
        };
        Ok(ResearchCallPreview {
            WorkspaceId: Context.WorkspaceId.clone(),
            Action,
            Scope,
            Search,
            BindingDigest: Digest(&StableJson::ToVec(Frozen).expect("snapshot")),
            ImplementationDigest: Spec.ImplementationDigest,
            Budget: Context
                .Snapshot
                .Recipe
                .Research
                .as_ref()
                .expect("validated binding")
                .Budget
                .clone(),
        })
    }
    fn Preview(&self, Context: &SessionContext, Call: &ToolCall) -> Result<ToolPreview> {
        let Research = self.Plan(Context, Call)?;
        if StableJson::ToVec(&json!(Research)).expect("preview").len()
            > crate::Limits::ResearchPreviewBytes
        {
            return Err(Fault::New(
                "Research.PreviewLimit",
                format!(
                    "Prepared research configuration exceeds the {} journal allowance",
                    ArmillaryServerPorts::Limits::ByteSize(crate::Limits::ResearchPreviewBytes)
                ),
            ));
        }
        Ok(ToolPreview::Research(ResearchToolPreview {
            Kind: "Research".into(),
            Digest: Digest(&StableJson::ToVec(&json!(Research)).expect("preview")),
            Research,
        }))
    }
    async fn Execute(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Preview: &ToolPreview,
        Events: &dyn EventSink,
    ) -> Result<ToolResult> {
        let ToolPreview::Research(Research) = Preview else {
            unreachable!("checked preview")
        };
        let Authority = Events.ExecutionAuthority().ok_or_else(|| {
            Fault::New(
                "Research.Owner",
                "Research requires a durable execution journal",
            )
        })?;
        let (Owner, Session) = match &Authority.Owner {
            GatewayCallOwner::Run(Owner) => {
                (ResearchCallOwner::Run(Owner.clone()), &Owner.SessionId)
            }
            GatewayCallOwner::Agent(Owner) => {
                (ResearchCallOwner::Agent(Owner.clone()), &Owner.SessionId)
            }
            GatewayCallOwner::Workflow(Owner) => {
                (ResearchCallOwner::Workflow(Owner.clone()), &Owner.SessionId)
            }
            _ => {
                return Err(Fault::New(
                    "Research.Owner",
                    "Research requires an Agent or workflow owner",
                ));
            }
        };
        if Session != &Context.SessionId {
            return Err(Fault::New(
                "Research.Owner",
                "Execution belongs to another Session",
            ));
        }
        if Context.Control.Cancel.is_cancelled() {
            return Err(Fault::Cancelled());
        }
        let Operation = match &Research.Research.Action {
            ResearchAction::Search(Action) => Operation::Search {
                Binding: Action.Request.Binding.clone(),
            },
            ResearchAction::Fetch(_) => Operation::Fetch,
        };
        let Reservation = match self
            .Store
            .ReserveResearch(
                &Authority,
                &Request {
                    CallId: Call.Id.clone(),
                    InputDigest: Preview.Digest().into(),
                    Operation,
                },
            )
            .await
        {
            Err(Error) if Error.Code != "Research.Uncertain" => {
                return Ok(ToolResult {
                    CallId: Call.Id.clone(),
                    Name: Call.Name.clone(),
                    Content: json!({"Code":Error.Code,"Message":Error.Message,"Stage":"NotSent"}),
                    IsError: true,
                    Artifacts: vec![],
                    Receipt: None,
                    Skill: None,
                });
            }
            Err(Error) => return Err(Error),
            Ok(Admission::Saved(Saved)) => {
                return serde_json::from_value(Saved).map_err(|_| {
                    Fault::New("Research.Receipt", "Saved research receipt is invalid")
                });
            }
            Ok(Admission::Reserved(Value)) => Value,
        };
        let Dispatch = BudgetDispatch {
            Store: self.Store.clone(),
            Authority: Authority.clone(),
            Reservation: Reservation.clone(),
            Sent: Mutex::new(false),
        };
        let mut Scope = Research.Research.Scope.clone();
        Scope.MaxWireBytes = Reservation.MaxWireBytes;
        Scope.MaxDecodedBytes = Reservation.MaxDecodedBytes;
        let Source = Evidence::Source {
            Context,
            Call,
            RequestId: &Reservation.Id,
            Owner,
        };
        let Output = match &Research.Research.Action {
            ResearchAction::Search(Action) => {
                let mut Binding = Research.Research.Search.clone().expect("search preview");
                Binding.Scope = Scope;
                match self
                    .Research
                    .Providers
                    .Get(&Binding.Instance.Provider)?
                    .SearchWithDispatch(
                        &Binding,
                        &Action.Request,
                        &Context.Control.Cancel,
                        &Dispatch,
                    )
                    .await
                {
                    Ok(Output) => {
                        self.SearchEvidence(&Source, &Binding, &Action.Request, Output)
                            .await
                    }
                    Err(Error) => Err(Error),
                }
            }
            ResearchAction::Fetch(Action) => {
                match self
                    .Research
                    .Reader
                    .ReadWithDispatch(
                        &Scope,
                        &Action.Request.Url,
                        &Context.Control.Cancel,
                        &Dispatch,
                    )
                    .await
                {
                    Ok(Output) => self.PageEvidence(&Source, &Scope, Output).await,
                    Err(Error) => Err(Error),
                }
            }
        };
        let Evidence = match Output {
            Ok(Value) => Value,
            Err(Error) => {
                // Only storage can prove that no dispatch marker was committed.
                // A committed marker is never refunded on a timeout or lost response.
                self.Store.ReleaseResearch(&Authority, &Reservation).await.map_err(|_| Fault::New("Research.Uncertain", "Research may have been dispatched; its allowance is retained and automatic replay is blocked").Param("Cause", Error.Code.clone()))?;
                return Ok(ToolResult {
                    CallId: Call.Id.clone(),
                    Name: Call.Name.clone(),
                    Content: json!({"Code":Error.Code,"Message":Error.Message,"Stage":"NotSent"}),
                    IsError: true,
                    Artifacts: vec![],
                    Receipt: None,
                    Skill: None,
                });
            }
        };
        let mut Result = ToolResult {
            CallId: Call.Id.clone(),
            Name: Call.Name.clone(),
            Content: Evidence.Inline,
            IsError: Evidence.IsError,
            Artifacts: Evidence.Artifacts,
            Skill: None,
            Receipt: Some(EffectReceipt::Research(ResearchEffectReceipt {
                Kind: "Research".into(),
                Research: ResearchCallReceipt {
                    Preview: Preview.clone(),
                    RequestId: Reservation.Id.clone(),
                    Evidence: Evidence.Reference,
                    WireBytes: Evidence.WireBytes,
                    DecodedBytes: Evidence.DecodedBytes,
                    Outcome: "Confirmed".into(),
                },
            })),
        };
        Evidence::BoundResult(&mut Result)?;
        ValidateDocument("ToolResult", &json!(Result))
            .map_err(|Error| Fault::New("Research.Receipt", Error))?;
        self.Store
            .SettleResearchTool(
                &Authority,
                &Reservation,
                Evidence.WireBytes,
                Evidence.DecodedBytes,
                &Result,
            )
            .await?;
        Ok(Result)
    }
}
struct BudgetDispatch {
    Store: Store,
    Authority: DispatchAuthority,
    Reservation: Reservation,
    Sent: Mutex<bool>,
}
#[async_trait]
impl DispatchGuard for BudgetDispatch {
    async fn BeforeSend(&self) -> Result<()> {
        let mut Sent = self.Sent.lock().await;
        if *Sent {
            self.Store.AuthorizeGatewayOwner(&self.Authority).await?;
        } else {
            self.Store
                .DispatchResearch(&self.Authority, &self.Reservation)
                .await?;
            *Sent = true;
        }
        Ok(())
    }
}
#[async_trait]
impl ToolHost for ResearchTools {
    fn Describe(&self) -> Vec<ToolSpec> {
        let mut Specs = self.Inner.Describe();
        Specs.extend(Tools.iter().filter_map(|Name| self.Spec(Name, None)));
        Specs
    }
    fn DescribeFor(&self, Snapshot: &SessionSnapshot) -> Vec<ToolSpec> {
        let mut Specs = self.Inner.DescribeFor(Snapshot);
        Specs.extend(
            Tools
                .iter()
                .filter_map(|Name| self.Spec(Name, Some(Snapshot))),
        );
        Specs
    }
    fn Validate(&self, Call: &ToolCall) -> Result<ToolSpec> {
        if Tools.contains(&Call.Name.as_str()) {
            Err(Fault::New(
                "Research.Context",
                "Research requires a Session snapshot",
            ))
        } else {
            self.Inner.Validate(Call)
        }
    }
    fn ValidateFor(&self, Context: &SessionContext, Call: &ToolCall) -> Result<ToolSpec> {
        if !Tools.contains(&Call.Name.as_str()) {
            return self.Inner.ValidateFor(Context, Call);
        }
        self.Plan(Context, Call)?;
        Ok(self
            .Spec(&Call.Name, Some(&Context.Snapshot))
            .expect("validated tool"))
    }
    async fn Prepare(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
    ) -> Result<Option<ToolPreview>> {
        if !Tools.contains(&Call.Name.as_str()) {
            return self.Inner.Prepare(Context, Call).await;
        }
        self.Preview(Context, Call).map(Some)
    }
    async fn InvokePrepared(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
        Events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if !Tools.contains(&Call.Name.as_str()) {
            let Result = self
                .Inner
                .InvokePrepared(Context, Call, Preview, Events)
                .await?;
            return self.Images(Context, Result).await;
        }
        let Expected = self.Preview(Context, Call)?;
        if Preview != Some(&Expected) {
            return Err(Fault::New(
                "Tool.InvalidPreview",
                "Research request differs from its prepared preview",
            ));
        }
        self.Execute(Context, Call, &Expected, Events).await
    }
    async fn Invoke(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if !Tools.contains(&Call.Name.as_str()) {
            let Result = self.Inner.Invoke(Context, Call, Events).await?;
            return self.Images(Context, Result).await;
        }
        Err(Fault::New(
            "Tool.PreviewRequired",
            "Research requires a durable prepared call",
        ))
    }
}

#[cfg(test)]
mod Tests;
