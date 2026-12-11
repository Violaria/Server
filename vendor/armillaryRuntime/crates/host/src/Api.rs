use crate::*;

fn ValidateInput<T: serde::Serialize>(Schema: &str, Value: &T) -> Result<()> {
    let Value = serde_json::to_value(Value)
        .map_err(|Error| Fault::New("Request.Invalid", Error.to_string()))?;
    ValidateDocument(Schema, &Value).map_err(|Error| Fault::New("Request.Invalid", Error))
}

impl Host {
    pub fn Meta(&self) -> ProtocolMeta {
        ProtocolMeta {
            DisplayName: Some(self.Config.DisplayName.clone()),
            ServerInstanceId: self.HostId.clone(),
            SupportedProtocols: vec![CurrentProtocolVersion.into()],
            Features: Features
                .iter()
                .filter(|(_, When)| self.Announces(When))
                .map(|(Feature, _)| (*Feature).into())
                .collect(),
            Limits: AnnouncedLimits(),
        }
    }
    /// Whether this Host meets the condition the Protocol registers a feature under.
    fn Announces(&self, When: &str) -> bool {
        match When {
            "Always" => true,
            "SessionCron" => self.Config.SessionCron.is_some(),
            "Triggers" => self.Triggers.get().is_some(),
            "TerminalJobs" => self
                .Config
                .Jobs
                .as_ref()
                .is_some_and(|Jobs| Jobs.Terminal.is_some()),
            Other => panic!(
                "the Protocol registers a feature condition this Host cannot decide: {Other}"
            ),
        }
    }
    pub fn McpConnections(&self) -> McpConnectionList {
        self.Mcp.List()
    }
    pub async fn ProbeMcp(&self, Id: &str) -> Result<McpDiscovery> {
        self.Mcp.Probe(Id).await
    }
    pub async fn Ready(&self) -> bool {
        self.Store.Ready().await
    }
    pub fn Workspaces(&self) -> Vec<String> {
        self.Tools.Workspaces.keys().cloned().collect()
    }
    pub fn ToolDefinitions(&self) -> Vec<ToolDefinition> {
        self.Tools.Describe()
    }
    /// The Sessions the caller may reach: those in workspaces and of Agent
    /// Recipes it holds grants for.
    pub async fn Sessions(&self, Caller: &Caller) -> Result<Vec<SessionView>> {
        self.FiledSessions(Caller, false).await
    }
    pub async fn FiledSessions(&self, Caller: &Caller, Archived: bool) -> Result<Vec<SessionView>> {
        use ArmillaryCore::Principals::Resource;
        let Places = self.Places().await?;
        Ok(self
            .Store
            .Sessions()
            .await?
            .into_iter()
            .filter(|Session| {
                Session.Archived == Some(Archived)
                    && Session.Anonymous != Some(true)
                    && Places.Allows(Caller, &Session.WorkspaceId)
                    && Caller.Allows(Resource::Recipes, &Session.Recipe.Id)
            })
            .collect())
    }
    pub async fn FileSession(
        &self,
        Caller: &Caller,
        Session: &str,
        Archived: bool,
    ) -> Result<SessionView> {
        let _Command = self.Sessions.Lock(Session).await;
        self.Reach(Caller, Session).await?;
        ArmillaryStore::WithCommandActor(Caller.Actor(), async {
            self.Store.FileSession(Session, Archived).await
        })
        .await
    }
    pub async fn LabelSession(
        &self,
        Caller: &Caller,
        Session: &str,
        Labels: ArmillaryProtocol::SessionLabels,
    ) -> Result<SessionView> {
        ArmillaryProtocol::ValidateDocument("SessionLabels", &serde_json::json!(&Labels))
            .map_err(|_| Fault::New("Request.Invalid", "Invalid Session labels"))?;
        let _Command = self.Sessions.Lock(Session).await;
        self.Reach(Caller, Session).await?;
        self.Store.LabelSession(Session, &Labels).await
    }
    pub async fn DeleteSession(&self, Caller: &Caller, Session: &str) -> Result<()> {
        let _Command = self.Sessions.Lock(Session).await;
        self.Reach(Caller, Session).await?;
        if self.Store.Session(Session).await?.State == SessionState::Closed {
            crate::Supervision::Settled(
                "Releasing cached contents",
                self.ReleaseCachedContents(Session).await,
            );
        }
        self.Store.DeleteSession(Session).await
    }
    pub async fn SessionHistory(
        &self,
        Caller: &Caller,
        Session: &str,
        Before: Option<&str>,
        Text: Option<&str>,
    ) -> Result<SessionHistoryPage> {
        self.Reach(Caller, Session).await?;
        let Before = Before.map(HistoryCursor).transpose()?;
        let Text = Text.map_or("", str::trim);
        if Text.len() > 256 || Text.contains('\0') {
            return Err(Fault::New("Request.Invalid", "Invalid history search text"));
        }
        self.Store.SessionHistory(Session, Before, Text).await
    }
    pub async fn Snapshot(&self, Caller: &Caller, Session: &str) -> Result<Value> {
        self.Reach(Caller, Session).await?;
        self.Store.Snapshot(Session).await
    }
    pub async fn Run(&self, Caller: &Caller, Run: &str) -> Result<RunView> {
        self.ReachRun(Caller, Run).await?;
        self.Store.Run(Run).await
    }
    pub async fn RunSnapshot(&self, Caller: &Caller, Run: &str) -> Result<SessionSnapshot> {
        self.ReachRun(Caller, Run).await?;
        self.Store.RunSnapshot(Run).await
    }
    pub async fn Events(
        &self,
        Caller: &Caller,
        Session: &str,
        After: u64,
        Limit: u32,
    ) -> Result<Vec<Event>> {
        self.Reach(Caller, Session).await?;
        self.Store
            .Events(Session, After, Limit.min(crate::Limits::EventPage))
            .await
    }
    pub async fn DecideApproval(
        &self,
        Caller: &Caller,
        Approval: &str,
        Decision: &str,
    ) -> Result<ApprovalView> {
        self.ReachApproval(Caller, Approval).await?;
        self.DecidePreparedApproval(Caller, Approval, Decision, None)
            .await
    }
    pub async fn DecidePreparedApproval(
        &self,
        Caller: &Caller,
        Approval: &str,
        Decision: &str,
        PreviewDigest: Option<&str>,
    ) -> Result<ApprovalView> {
        self.Decide(
            Caller,
            Approval,
            &ApprovalDecision {
                Decision: Decision.into(),
                PreviewDigest: PreviewDigest.map(str::to_owned),
                Remember: None,
                Answers: None,
            },
        )
        .await
    }
    /// Decides a request; `remember` also stores the rules it suggested.
    pub async fn Decide(
        &self,
        Caller: &Caller,
        Approval: &str,
        Request: &ApprovalDecision,
    ) -> Result<ApprovalView> {
        if !Caller.HasScope(&Scope::ApprovalsWrite) {
            return Err(Fault::New(
                "Auth.ScopeMissing",
                "Deciding an approval requires approvals:write",
            ));
        }
        self.ReachApproval(Caller, Approval).await?;
        ValidateInput("ApprovalDecision", Request)?;
        let Grant = crate::PermissionRules::Grant(Caller, Request)?;
        ArmillaryStore::WithCommandActor(
            Caller.Actor(),
            self.Store.DecideGrantingApproval(
                Approval,
                &Request.Decision,
                Request.PreviewDigest.as_deref(),
                Grant.as_ref(),
                Request.Answers.as_ref(),
            ),
        )
        .await
    }
    /// Resolves the Run's calls of unknown outcome.
    pub async fn ResolveRun(
        &self,
        Caller: &Caller,
        Run: &str,
        Resolution: &RunResolution,
    ) -> Result<RunView> {
        self.ReachRun(Caller, Run).await?;
        ValidateInput("RunResolution", Resolution)?;
        ArmillaryStore::WithCommandActor(
            Caller.Actor(),
            self.Store
                .ResolveRun(Run, &Resolution.Outcome, Resolution.Note.as_deref()),
        )
        .await
    }
    pub async fn Reconcile(
        &self,
        Caller: &Caller,
        Run: &str,
        Result: &ToolResult,
        Note: &str,
    ) -> Result<RunView> {
        self.ReachRun(Caller, Run).await?;
        ValidateInput("ToolResult", Result)?;
        ArmillaryStore::WithCommandActor(Caller.Actor(), async {
            self.Store.Reconcile(Run, Result, Note).await
        })
        .await
    }
    pub async fn Jobs(
        &self,
        Caller: &Caller,
        Session: &str,
        Before: Option<u64>,
    ) -> Result<JobList> {
        self.Reach(Caller, Session).await?;
        self.Store.Jobs(Session, Before).await
    }
    pub async fn Job(&self, Caller: &Caller, Session: &str, Id: &str) -> Result<JobView> {
        self.Reach(Caller, Session).await?;
        self.Store.Job(Session, Id).await
    }
    pub async fn JobOutput(
        &self,
        Caller: &Caller,
        Session: &str,
        Id: &str,
        After: u64,
    ) -> Result<JobOutputPage> {
        self.Reach(Caller, Session).await?;
        self.Store.JobOutput(Session, Id, After).await
    }
    pub async fn CancelJob(&self, Caller: &Caller, Session: &str, Id: &str) -> Result<JobView> {
        self.Reach(Caller, Session).await?;
        ArmillaryStore::WithCommandActor(Caller.Actor(), async {
            if let Some(Jobs) = &self.Tools.Jobs {
                Jobs.Cancel(Session, Id).await
            } else {
                self.Store.RequestJobCancel(Session, Id).await
            }
        })
        .await
    }
    pub async fn ObserveJob(
        &self,
        Caller: &Caller,
        Session: &str,
        Id: &str,
        After: u64,
    ) -> Result<JobObservation> {
        if !Caller.HasScope(&Scope::SessionsRead) {
            return Err(Fault::New(
                "Auth.ScopeMissing",
                "Session read scope is required",
            ));
        }
        self.Reach(Caller, Session).await?;
        self.Tools
            .Jobs
            .as_ref()
            .ok_or_else(|| Fault::New("Job.Disabled", "Jobs are not configured"))?
            .Observe(Session, Id, &After.to_string())
            .await
    }
    pub async fn InteractJob(
        &self,
        Caller: &Caller,
        Session: &str,
        Id: &str,
        Request: &JobInteractionRequest,
    ) -> Result<JobInteractionReceipt> {
        if !Caller.HasScope(&Scope::JobsInteract) {
            return Err(Fault::New(
                "Auth.ScopeMissing",
                "Job interaction scope is required",
            ));
        }
        self.Reach(Caller, Session).await?;
        let Jobs = self
            .Tools
            .Jobs
            .as_ref()
            .ok_or_else(|| Fault::New("Job.Disabled", "Jobs are not configured"))?;
        let Preview = Jobs.PrepareInteraction(Session, Id, Request).await?;
        ArmillaryStore::WithCommandActor(Caller.Actor(), async {
            Jobs.InteractPrepared(
                Session,
                Id,
                &format!("operator:{}", Caller.Owner()),
                Request,
                &Preview,
            )
            .await
        })
        .await
    }
    pub async fn WorkflowActivities(
        &self,
        Caller: &Caller,
        Session: &str,
        Job: &str,
        Path: &str,
        After: u64,
    ) -> Result<WorkflowActivityPage> {
        self.Reach(Caller, Session).await?;
        self.Store
            .WorkflowActivities(Session, Job, Path, After)
            .await
    }
    pub fn WorkflowNodes(&self) -> WorkflowNodeList {
        self.Workflows.Registry.Manifests()
    }
    pub async fn CheckWorkflow(
        &self,
        Caller: &Caller,
        Request: &WorkflowCheckRequest,
    ) -> Result<WorkflowCheckResult> {
        if !Caller.HasScope(&Scope::ConfigurationRead) {
            return Err(Fault::New(
                "Auth.ScopeMissing",
                "Configuration read scope is required",
            ));
        }
        ValidateInput("WorkflowCheckRequest", Request)?;
        let Registry = &self.Workflows.Registry;
        if let Some(Session) = &Request.SessionId {
            if !Caller.HasScope(&Scope::SessionsRead) {
                return Err(Fault::New(
                    "Auth.ScopeMissing",
                    "Session read scope is required",
                ));
            }
            self.Reach(Caller, Session).await?;
            let Snapshot = self.Store.SessionSnapshot(Session).await?;
            Registry.Plan(&Request.Definition, &Snapshot)?;
        } else {
            Registry.Validate(&Request.Definition, None)?;
        }
        let Nodes = Request
            .Definition
            .Nodes
            .iter()
            .map(|Node| Ok((Node.Id.clone(), Registry.Resolve(Node)?)))
            .collect::<Result<_>>()?;
        Ok(WorkflowCheckResult { Nodes })
    }
    pub async fn SignalWorkflow(
        &self,
        Caller: &Caller,
        Session: &str,
        Job: &str,
        Request: &WorkflowSignalRequest,
    ) -> Result<WorkflowWait> {
        self.Reach(Caller, Session).await?;
        if self.Shutdown.is_cancelled() {
            return Err(Fault::New("Server.Stopping", "Host is stopping"));
        }
        ArmillaryStore::WithCommandActor(Caller.Actor(), async {
            self.Store.SignalWorkflow(Session, Job, Request).await
        })
        .await
    }
    pub async fn ResumeWorkflow(
        &self,
        Caller: &Caller,
        Session: &str,
        Id: &str,
    ) -> Result<JobView> {
        self.Reach(Caller, Session).await?;
        let _Command = self.Sessions.Lock(Session).await;
        if self.Shutdown.is_cancelled() {
            return Err(Fault::New("Server.Stopping", "Host is stopping"));
        }
        ArmillaryStore::WithCommandActor(Caller.Actor(), async {
            self.Tools
                .Jobs
                .as_ref()
                .ok_or_else(|| Fault::New("Workflow.Disabled", "Workflow Jobs are not configured"))?
                .Resume(Session, Id)
                .await
        })
        .await
    }
    pub async fn ReconcileWorkflowActivity(
        &self,
        Caller: &Caller,
        Session: &str,
        Job: &str,
        Sequence: u64,
        Request: &WorkflowReconcileRequest,
    ) -> Result<WorkflowActivity> {
        self.Reach(Caller, Session).await?;
        ArmillaryStore::WithCommandActor(Caller.Actor(), async {
            self.Store
                .ReconcileWorkflowActivity(Session, Job, Sequence, Request)
                .await
        })
        .await
    }
    pub async fn ReconcileJob(
        &self,
        Caller: &Caller,
        Session: &str,
        Id: &str,
        Request: &JobReconcileRequest,
    ) -> Result<JobView> {
        self.Reach(Caller, Session).await?;
        ArmillaryStore::WithCommandActor(Caller.Actor(), async {
            let Job = self.Store.ReconcileJob(Session, Id, Request).await?;
            if let Some(Manager) = &self.Tools.Jobs {
                Manager.ReleaseFinishedPermit(Id).await?;
            }
            Ok(Job)
        })
        .await
    }
    pub async fn Configs(&self, Kind: &str) -> Result<Vec<Value>> {
        self.Store.Configs(Kind).await
    }
    pub async fn Config(&self, Kind: &str, Id: &str, Revision: u64) -> Result<Value> {
        self.Store.Config(Kind, Id, Revision).await
    }
    /// Deletes a configuration at its current revision on behalf of `caller`.
    pub async fn DeleteConfig(
        &self,
        Caller: &Caller,
        Kind: &str,
        Id: &str,
        Expected: u64,
    ) -> Result<ConfigDeletion> {
        Caller.RequireScope(&Scope::ConfigurationWrite)?;
        let Actor = match Caller {
            Caller::LocalOwner => None,
            Caller::Principal { Id, .. } => Some(Id.as_str()),
        };
        let Deleted = self.Store.DeleteConfig(Kind, Id, Expected, Actor).await?;
        self.FollowConfig(Kind).await?;
        Ok(Deleted)
    }
    pub async fn PublishConfig(
        &self,
        Caller: &Caller,
        Kind: &str,
        Expected: u64,
        Body: Value,
    ) -> Result<Value> {
        Caller.RequireScope(&Scope::ConfigurationWrite)?;
        let mut Body = Body;
        AssignInstanceId(Kind, Expected, &mut Body);
        // A reference that carries a revision is refused before anything resolves it.
        ArmillaryCore::Configuration::RefuseRevisions(Kind, &Body)?;
        ArmillaryProtocol::ValidateDocument(ArmillaryCore::Configuration::WireType(Kind)?, &Body)
            .map_err(|Error| Fault::New("Config.Invalid", Error))?;
        self.Store.CheckReferences(Kind, &Body).await?;
        self.ValidateConfiguration(Kind, &Body).await?;
        let Published = self.Store.PublishConfig(Kind, Expected, Body).await?;
        self.FollowConfig(Kind).await?;
        Ok(Published)
    }
    /// Probe an instance on an operator's request.
    pub async fn Probe(&self, Id: &str, Revision: u64) -> Result<Value> {
        self.ProbeVersion(Id, Revision, true).await
    }
    pub(crate) async fn ProbeVersion(
        &self,
        Id: &str,
        Revision: u64,
        Manual: bool,
    ) -> Result<Value> {
        let Instance: BackendInstance =
            serde_json::from_value(self.Config("Instances", Id, Revision).await?)
                .map_err(|Error| Fault::New("Config.Invalid", Error.to_string()))?;
        self.ProbeInstance(&Instance, Manual).await
    }

    /// One entry per driver: the capabilities a driver serves through its
    /// implementations and the instance parameters they read join its own.
    pub fn Drivers(&self) -> DriverCatalog {
        let mut Items = self.Driver.Manifests();
        Items.extend(self.Capabilities.Manifests());
        let Registered = Items.clone();
        for Item in &mut Items {
            for (Driver, Capability, Implementation, _) in
                ArmillaryCore::Configuration::Implementations
            {
                let Some(Manifest) = Registered
                    .iter()
                    .find(|Manifest| *Driver == Item.Id && Manifest.Id == *Implementation)
                else {
                    continue;
                };
                if !Item.Capabilities.iter().any(|Id| Id == Capability) {
                    Item.Capabilities.push((*Capability).into());
                }
                let Properties = Manifest
                    .InstanceParametersSchema
                    .as_ref()
                    .and_then(|Schema| Schema["properties"].as_object());
                if let (Some(Schema), Some(Properties)) =
                    (Item.InstanceParametersSchema.as_mut(), Properties)
                {
                    for (Name, Property) in Properties {
                        Schema["properties"][Name] = Property.clone();
                    }
                }
            }
        }
        Items.retain(|Manifest| !ArmillaryCore::Configuration::Internal(&Manifest.Id));
        DriverCatalog { Items }
    }
    pub async fn SessionCapabilities(
        &self,
        Caller: &Caller,
        Session: &str,
    ) -> Result<SessionCapabilities> {
        self.Reach(Caller, Session).await?;
        let Snapshot = self.Store.SessionSnapshot(Session).await?;
        Ok(SessionCapabilities {
            SessionId: Session.into(),
            Bindings: CapabilityRouting::SessionBindings(Snapshot),
        })
    }
    pub async fn Artifact(
        &self,
        Caller: &Caller,
        Session: &str,
        Id: &str,
    ) -> Result<(ArtifactRef, Vec<u8>)> {
        self.Reach(Caller, Session).await?;
        self.Store.Artifact(Session, Id).await
    }
}

/// The Protocol limits under the names its registry gives them. The request
/// and page bounds are the constants their enforcement sites read.
fn AnnouncedLimits() -> Value {
    json!({
        "RequestBytes": crate::Limits::RequestBytes,
        "MemoryRequestBytes": crate::Limits::MemoryRequestBytes,
        "EventPage": crate::Limits::EventPage,
        "OneMainRunPerSession": LimitOneMainRunPerSession,
        "WorkflowValueBytes": LimitWorkflowValueBytes,
        "WorkflowSchemaDepth": LimitWorkflowSchemaDepth,
        "WorkflowMappingDepth": LimitWorkflowMappingDepth,
        "WorkflowExpandedNodes": LimitWorkflowExpandedNodes,
        "WorkflowNesting": LimitWorkflowNesting,
        "WorkflowCollectionItems": LimitWorkflowCollectionItems,
        "WorkflowIterations": LimitWorkflowIterations,
        "WorkflowConcurrency": LimitWorkflowConcurrency,
        "WorkflowAttempts": LimitWorkflowAttempts,
        "WorkflowLeafSeconds": LimitWorkflowLeafSeconds,
        "WorkflowSeconds": LimitWorkflowSeconds,
        "WorkflowExpressionDepth": LimitWorkflowExpressionDepth,
        "WorkflowExpressionNodes": LimitWorkflowExpressionNodes,
        "WorkflowRetryDelayMilliseconds": LimitWorkflowRetryDelayMilliseconds,
    })
}

pub(crate) fn ValidateSession(Request: &SessionCreate) -> Result<()> {
    ValidateInput("SessionCreate", Request)
}
pub(crate) fn ValidateRecipeRun(Request: &RecipeRunRequest) -> Result<()> {
    ValidateInput("RecipeRunRequest", Request)
}
pub(crate) fn ValidateRun(Request: &RunRequest) -> Result<()> {
    ValidateInput("RunRequest", Request)
}

impl Host {
    /// A Session the caller may reach: one in a workspace and of an Agent
    /// Recipe it holds grants for. Any other reads as absent.
    pub(crate) async fn Reach(&self, Caller: &Caller, Session: &str) -> Result<SessionView> {
        use ArmillaryCore::Principals::Resource;
        let Absent = || Fault::New("Session.NotFound", "Session does not exist");
        let View = self.Store.Session(Session).await?;
        if self.Places().await?.Allows(Caller, &View.WorkspaceId)
            && Caller.Allows(Resource::Recipes, &View.Recipe.Id)
        {
            Ok(View)
        } else {
            Err(Absent())
        }
    }
    /// A Run the caller may reach, through its Session.
    pub(crate) async fn ReachRun(&self, Caller: &Caller, Run: &str) -> Result<RunView> {
        let View = self.Store.Run(Run).await?;
        self.Reach(Caller, &View.SessionId)
            .await
            .map_err(|_| Fault::New("Run.NotFound", "Run does not exist"))?;
        Ok(View)
    }
    /// The Session of an approval the caller may reach.
    pub(crate) async fn ReachApproval(
        &self,
        Caller: &Caller,
        Approval: &str,
    ) -> Result<SessionView> {
        let Session = self.Store.ApprovalSession(Approval).await?;
        self.Reach(Caller, &Session)
            .await
            .map_err(|_| Fault::New("Approval.NotFound", "Approval does not exist"))
    }
}

fn HistoryCursor(Value: &str) -> Result<i64> {
    let Ordinal = Value
        .parse::<i64>()
        .ok()
        .filter(|Ordinal| *Ordinal > 0 && Ordinal.to_string() == Value);
    Ordinal.ok_or_else(|| Fault::New("Request.Cursor", "Invalid history cursor"))
}

/// Gives a new instance published without an ID a UUID, the ID it keeps for life;
/// its name is `displayName`. A supplied ID is kept.
pub(crate) fn AssignInstanceId(Kind: &str, Expected: u64, Body: &mut Value) {
    let Missing = Body
        .get("Id")
        .is_none_or(|Id| Id.is_null() || Id.as_str() == Some(""));
    if Kind == "Instances" && Expected == 0 && Missing && Body.is_object() {
        Body["Id"] = Value::String(uuid::Uuid::new_v4().to_string());
    }
}
