use crate::*;
use ArmillaryCore::Journal as _;
use ArmillaryCore::Principals::Resource;
mod Routes;

impl Host {
    pub(crate) fn ValidateSnapshot(&self, Snapshot: &SessionSnapshot) -> Result<()> {
        ArmillaryCore::ModelResults::Selectors::Validate(Snapshot)?;
        for Selector in Snapshot
            .ModelSelectors
            .iter()
            .flat_map(|ModelSelector| ModelSelector.values())
        {
            self.Driver
                .ValidateBinding(&Selector.Model.Instance, &Selector.Model.Binding)?;
        }
        self.Research.ValidateSnapshot(Snapshot)?;
        ArmillaryCore::Agents::ValidateSnapshot(Snapshot)?;
        self.ValidateModelRoutes(Snapshot)?;
        for Resolved in Snapshot
            .AgentDefinitions
            .as_ref()
            .into_iter()
            .flat_map(|Entries| Entries.values())
        {
            self.Driver
                .ValidateBinding(&Resolved.Model.Instance, &Resolved.Model.Binding)?;
            let mut Role = Snapshot.clone();
            ArmillaryCore::MemoryAccessRules::Install(&mut Role, Resolved)?;
            ArmillaryCore::MemoryCapture::ValidatePolicy(&Role, None, Some(&self.HostId))?;
        }
        ArmillaryCore::Compaction::ValidatePolicy(Snapshot)?;
        ArmillaryCore::Memory::ValidatePolicy(Snapshot)?;
        ArmillaryCore::SourceContext::Policy(Snapshot)?;
        ArmillaryCore::MemoryCapture::ValidatePolicy(Snapshot, None, Some(&self.HostId))?;
        self.Driver
            .ValidateBinding(&Snapshot.Instance, &Snapshot.Binding)?;
        for Model in Snapshot
            .ModelBindings
            .as_ref()
            .into_iter()
            .flat_map(|ModelBinding| ModelBinding.values())
        {
            self.Driver
                .ValidateBinding(&Model.Instance, &Model.Binding)?;
            if !Model
                .Binding
                .Capabilities
                .iter()
                .any(|Capability| Capability == "Chat")
            {
                return Err(Fault::New(
                    "Binding.Capability",
                    "Auxiliary model must support chat",
                ));
            }
        }
        if ArmillaryCore::StableJson::ToVec(&Snapshot.ModelBindings)
            .expect("JSON")
            .len()
            > crate::Limits::ModelBindingsBytes
        {
            return Err(Fault::New(
                "Workflow.ValueLimit",
                format!(
                    "Auxiliary model snapshots exceed {}",
                    ArmillaryCore::Limits::ByteSize(crate::Limits::ModelBindingsBytes)
                ),
            ));
        }
        self.Workflows.ValidateSnapshot(Snapshot)?;
        if !Snapshot
            .Binding
            .Capabilities
            .iter()
            .any(|Capability| Capability == "Chat")
        {
            return Err(Fault::New(
                "Binding.Capability",
                "Binding does not declare chat capability",
            ));
        }
        let Tools = self.Tools.DescribeFor(Snapshot);
        for Resolved in Snapshot
            .AgentDefinitions
            .as_ref()
            .into_iter()
            .flat_map(|Entries| Entries.values())
        {
            ArmillaryCore::Agents::ValidateToolScopes(&Resolved.Definition, &Tools)?;
        }
        // A search tool with nothing to search is left out of the Session.
        let Idle: Vec<_> = self
            .Tools
            .Describe()
            .into_iter()
            .filter(|Tool| crate::RetrievalTools::Owns(&Tool.Name))
            .map(|Tool| Tool.Name)
            .collect();
        for Name in &Snapshot.Recipe.Permissions.AllowedTools {
            let Some(Tool) = Tools.iter().find(|Tool| &Tool.Name == Name) else {
                if Idle.contains(Name) {
                    continue;
                }
                return Err(
                    Fault::New("Tool.Missing", "Recipe references an unavailable tool")
                        .Param("Tool", Name.clone()),
                );
            };
            Tool.Attributes
                .RequireApproval(Name, &Snapshot.Recipe.Permissions.RequireApproval)?;
        }
        for Name in &Snapshot.Recipe.Permissions.RequireApproval {
            if !Snapshot.Recipe.Permissions.AllowedTools.contains(Name) {
                return Err(Fault::New(
                    "Permission.Invalid",
                    "Approval policy references a tool that is not allowed",
                ));
            }
        }
        for Name in Snapshot.Recipe.Permissions.DeferredTools.iter().flatten() {
            if !Snapshot.Recipe.Permissions.AllowedTools.contains(Name) {
                return Err(Fault::New(
                    "Permission.Invalid",
                    "A deferred tool is not an allowed tool",
                )
                .Param("Tool", Name.clone()));
            }
        }
        if Snapshot.Recipe.Budget.MaxTurns > 64
            || Snapshot.Recipe.Budget.TimeoutSeconds > 86400
            || Snapshot.Recipe.Budget.MaxOutputTokens > crate::Limits::RecipeOutputTokens
        {
            return Err(Fault::New(
                "Budget.Invalid",
                "Recipe budget exceeds server limits",
            ));
        }
        Ok(())
    }
    pub(crate) fn PinnedTools(&self, Snapshot: &SessionSnapshot) -> Vec<ToolDefinition> {
        self.Tools
            .DescribeFor(Snapshot)
            .into_iter()
            .filter(|Tool| {
                Snapshot
                    .Recipe
                    .Permissions
                    .AllowedTools
                    .contains(&Tool.Name)
            })
            .collect()
    }
    pub async fn CreateSession(
        &self,
        Caller: &Caller,
        Request: SessionCreate,
    ) -> Result<SessionView> {
        Api::ValidateSession(&Request)?;
        let Mode = match Request.ApprovalMode {
            Some(ArmillaryProtocol::ApprovalMode::ApproveAll) => Some("ApproveAll"),
            Some(ArmillaryProtocol::ApprovalMode::Auto) => Some("Auto"),
            _ => None,
        };
        if Mode.is_some() {
            crate::ApprovalModes::RequireAutomaticApproval(Caller)?;
        }
        let (RecipeId, _) = self.Store.RecipeNames(&Request.Recipe.Id).await?;
        // A deleted recipe has no newest revision, and new Sessions cannot pin an older one.
        let Latest = self
            .Store
            .LatestConfig("Recipes", RecipeId)
            .await
            .map_err(|Error| UnavailableRecipe(Error, RecipeId));
        let Reference = match Request.Recipe.Revision {
            Some(Revision) => {
                Latest?;
                VersionRef {
                    Id: RecipeId.to_owned(),
                    Revision,
                }
            }
            None => {
                Caller.Require(Resource::Recipes, RecipeId, || {
                    Fault::New("Recipe.NotFound", "Recipe is unavailable")
                })?;
                Latest?
            }
        };
        if RecipeId != Request.Recipe.Id
            && Request.Recipe.Revision.is_some()
            && self
                .Store
                .FamilyHead(&Reference)
                .await?
                .is_some_and(|Head| Head.Id != RecipeId)
        {
            return Err(Fault::New(
                "Recipe.NotFound",
                "Revision belongs to another branch",
            ));
        }
        let Key = Id();
        let (Snapshot, Model) = self
            .FreezeSession(
                Caller,
                &Key,
                &Reference,
                &Request.WorkspaceId,
                Request.Model.as_deref(),
                Request.Controls.as_ref(),
            )
            .await?;
        let WorktreeId = match &Request.Worktree {
            Some(Worktree) => Some(
                self.SessionWorktree(&Request.WorkspaceId, &Key, Worktree)
                    .await?,
            ),
            None => None,
        };
        let Terms = ArmillaryStore::SessionTerms {
            Lifetime: SessionLifetime::Persistent,
            Model,
            Controls: Request.Controls.clone(),
            PrincipalId: Caller.PrincipalId().map(Into::into),
            WorktreeId: WorktreeId.clone(),
            Anonymous: Request.Anonymous == Some(true),
        };
        let Created = self
            .Store
            .CreateSession(&Key, &Request.WorkspaceId, &Snapshot, &Terms)
            .await;
        if let (Err(Error), Some(Worktree)) = (&Created, &WorktreeId) {
            self.AbandonWorktree(Worktree, Error).await;
        }
        let mut Created = Created;
        if let Ok(View) = &mut Created
            && let Some(Mode) = Mode
        {
            View.ApprovalMode = Some(
                self.Store
                    .SetApprovalMode(&View.Id, Mode, Caller.Owner())
                    .await?,
            );
        }
        if let Ok(View) = &Created {
            if View.Anonymous == Some(true) {
                self.StartAnonymousLease(&View.Id);
            }
            self.RunSessionHooks(View, HookEvent::SessionStart).await;
        }
        Created
    }
    pub async fn CreateSessionBranch(
        &self,
        Caller: &Caller,
        Session: &str,
        Key: &str,
        Request: SessionBranchRequest,
    ) -> Result<SessionBranchReceipt> {
        self.Reach(Caller, Session).await?;
        ValidateDocument("SessionBranchRequest", &json!(&Request))
            .map_err(|_| Fault::New("Request.Invalid", "Invalid Session branch request"))?;
        if Key.is_empty() || Key.len() > 128 || Key.bytes().any(|Byte| !Byte.is_ascii_graphic()) {
            return Err(Fault::New(
                "Request.Invalid",
                "Invalid branch idempotency key",
            ));
        }
        let Source = self.Store.Session(Session).await?;
        if Source.Anonymous == Some(true) {
            return Err(Fault::New(
                "Session.Anonymous",
                "An anonymous Session cannot be branched",
            ));
        }
        let Identity = ArmillaryCore::Digest(
            &ArmillaryCore::StableJson::ToVec(&json!([Session, Caller.PrincipalId(), Key]))
                .expect("JSON"),
        );
        let Target = format!("branch-{Identity}");
        if let Some(Receipt) = self
            .Store
            .ExistingBranch(&Target, &Source.Id, &Request)
            .await?
        {
            return Ok(Receipt);
        }
        let (Snapshot, Model) = self
            .FreezeSession(
                Caller,
                &Target,
                &Source.Recipe,
                &Source.WorkspaceId,
                Source.Model.as_ref().map(|Model| Model.Id.as_str()),
                Source.Controls.as_ref(),
            )
            .await?;
        let Terms = ArmillaryStore::SessionTerms {
            Lifetime: SessionLifetime::Persistent,
            Model,
            Controls: Source.Controls.clone(),
            PrincipalId: Caller.PrincipalId().map(Into::into),
            WorktreeId: None,
            Anonymous: false,
        };
        self.Store
            .CreateBranch(&Target, &Source, &Request, Snapshot, &Terms)
            .await
    }

    /// The frozen configuration of a new Session: the Recipe resolved with
    /// the client's model choice, pinned and validated, with the client's
    /// control values checked against the chosen model.
    pub(crate) async fn FreezeSession(
        &self,
        Caller: &Caller,
        Key: &str,
        Recipe: &VersionRef,
        Workspace: &str,
        Model: Option<&str>,
        Controls: Option<&ArmillaryCore::ModelControls::ControlValues>,
    ) -> Result<(SessionSnapshot, Option<VersionRef>)> {
        // Each configuration ID resolves to its newest revision once; the
        // snapshot keeps the revisions so later Runs resolve with them.
        let ((mut Snapshot, Model), Revisions) = ArmillaryStore::References::Resolving(
            BTreeMap::new(),
            self.ResolveSession(Caller, Key, Recipe, Workspace, Model, Controls),
        )
        .await?;
        Snapshot.ConfigurationRevisions = Some(Revisions);
        Ok((Snapshot, Model))
    }
    async fn ResolveSession(
        &self,
        Caller: &Caller,
        Key: &str,
        Recipe: &VersionRef,
        Workspace: &str,
        Model: Option<&str>,
        Controls: Option<&ArmillaryCore::ModelControls::ControlValues>,
    ) -> Result<(SessionSnapshot, Option<VersionRef>)> {
        let Current = self.Store.FamilyHead(Recipe).await?;
        let Recipe = match &Current {
            Some(Head) => Head,
            None => Recipe,
        };
        Caller.Require(Resource::Recipes, &Recipe.Id, || {
            Fault::New("Recipe.NotFound", "Agent Recipe does not exist")
                .Param("Recipe", Recipe.Id.clone())
        })?;
        let Folder = self.Placed(Caller, Workspace).await?;
        let Values = BTreeMap::from([
            ("sessionId".into(), Key.to_string()),
            ("workspaceId".into(), Workspace.to_string()),
        ]);
        let mut Snapshot = self.Store.Resolve(Recipe, &Values).await?;
        if Folder.is_some() {
            self.ReachMemory(Caller, &Snapshot)?;
        }
        if Snapshot.Recipe.ModelRoute.is_none()
            || Snapshot
                .AgentDefinitions
                .iter()
                .flat_map(|Definitions| Definitions.values())
                .any(|Agent| Agent.Definition.ModelRoute.is_none())
        {
            return Err(Fault::New(
                "Gateway.ModelRoute",
                "Select a configured route for the recipe and each delegated agent",
            ));
        }
        let Model = match Model {
            Some(Model) => {
                let Route = self.SelectableRoute(&Snapshot.Recipe, Model).await?;
                Caller.Require(Resource::Models, &Route.Id, || {
                    Fault::New(
                        "Session.ModelNotSelectable",
                        "The Agent Recipe does not offer this model",
                    )
                    .Param("Model", Model)
                })?;
                Routes::ChoosePrimaryRoute(&mut Snapshot, &Route);
                Some(Route)
            }
            None => None,
        };
        ArmillaryCore::MemoryCapture::ValidatePolicy(
            &Snapshot,
            Some(Workspace),
            Some(&self.HostId),
        )?;
        for Resolved in Snapshot
            .AgentDefinitions
            .as_ref()
            .into_iter()
            .flat_map(|Entries| Entries.values())
        {
            let mut Role = Snapshot.clone();
            ArmillaryCore::MemoryAccessRules::Install(&mut Role, Resolved)?;
            ArmillaryCore::MemoryCapture::ValidatePolicy(
                &Role,
                Some(Workspace),
                Some(&self.HostId),
            )?;
        }
        self.Capabilities.Pin(&mut Snapshot).await?;
        self.Research.Pin(&mut Snapshot)?;
        self.PinModelRoutes(&mut Snapshot, Model.as_ref()).await?;
        self.Store.PinModelSelectors(&mut Snapshot, &Values).await?;
        self.Tools.ValidateAccess(&Snapshot, Workspace)?;
        for Name in &Snapshot.Recipe.Permissions.AllowedTools {
            self.Tools.Workers.AuthorizeFor(Name, Workspace)?;
        }
        self.PinPlace(&mut Snapshot, Workspace).await?;
        self.ValidateSnapshot(&Snapshot)?;
        if let Some(Controls) = Controls {
            self.ValidateClientControls(&Snapshot, Controls)?;
        }
        Ok((Snapshot, Model))
    }
    pub async fn StartRun(
        self: &Arc<Self>,
        Caller: &Caller,
        Session: &str,
        Key: &str,
        Request: RunRequest,
    ) -> Result<RunView> {
        self.StartRunFrom(Caller, Caller.Actor(), Session, Key, Request)
            .await
    }
    pub(crate) async fn StartRunFrom(
        self: &Arc<Self>,
        Caller: &Caller,
        Actor: ExecutionActor,
        Session: &str,
        Key: &str,
        Request: RunRequest,
    ) -> Result<RunView> {
        self.Reach(Caller, Session).await?;
        if !Caller.HasScope(&Scope::SessionsWrite) {
            return Err(Fault::New(
                "Auth.ScopeMissing",
                "Starting a Run requires sessions:write",
            ));
        }
        if Request
            .Workflow
            .as_ref()
            .is_some_and(|W| W.Candidate.is_some())
            && ![
                Scope::ConfigurationWrite,
                Scope::SessionsRead,
                Scope::SessionsWrite,
            ]
            .iter()
            .all(|Scope| Caller.HasScope(Scope))
        {
            return Err(Fault::New(
                "Auth.ScopeMissing",
                "Trial execution requires configuration write and Session read/write scopes",
            ));
        }
        if Key.starts_with("queue:") {
            return Err(Fault::New(
                "Idempotency.Reserved",
                "This key prefix belongs to the input queue",
            ));
        }
        // Admission retains frozen snapshots across awaits. Keep this future off
        // the caller's stack when an embedded Host runs on a default-size thread.
        Box::pin(self.StartSelected(Caller, Actor, Session, Key, Request, None)).await
    }
    pub(crate) async fn StartSelected(
        self: &Arc<Self>,
        Caller: &Caller,
        Actor: ExecutionActor,
        Session: &str,
        Key: &str,
        Request: RunRequest,
        Inputs: Option<Vec<SessionInput>>,
    ) -> Result<RunView> {
        let _Command = self.Sessions.Lock(Session).await;
        if self.Shutdown.is_cancelled() {
            return Err(Fault::New("Server.Stopping", "Server is shutting down"));
        }
        Api::ValidateRun(&Request)?;
        let View = self.Store.Session(Session).await?;
        if let Some(Run) = self.Store.LookupRun(Session, Key, &Request).await? {
            return Ok(Run);
        }
        if View.Lifetime == SessionLifetime::Run {
            return Err(Fault::New(
                "Session.SingleRun",
                "A Session created for one Run accepts no further Runs",
            ));
        }
        let mut Refreshed = if let Some(Head) = self.Store.FamilyHead(&View.Recipe).await? {
            Some(
                self.FreezeSession(
                    Caller,
                    Session,
                    &Head,
                    &View.WorkspaceId,
                    View.Model.as_ref().map(|M| M.Id.as_str()),
                    View.Controls.as_ref(),
                )
                .await?,
            )
        } else {
            None
        };
        let Pinned = self.Store.SessionSnapshot(Session).await?;
        let Snapshot = match &mut Refreshed {
            Some((Snapshot, _)) => {
                if Snapshot.WorkspaceFingerprint != Pinned.WorkspaceFingerprint {
                    return Err(Fault::New(
                        "Snapshot.Mismatch",
                        "Workspace identity changed",
                    ));
                }
                Snapshot.Lineage.clone_from(&Pinned.Lineage);
                &*Snapshot
            }
            None => {
                // A dependency that states why it refuses the pinned snapshot
                // says more than the comparison below.
                self.ValidateSnapshot(&Pinned)?;
                self.CheckFrozenSession(Session, &View, &Pinned).await?;
                &Pinned
            }
        };
        self.ValidateSnapshot(Snapshot)?;
        if let Some(Controls) = &Request.Controls {
            self.ValidateClientControls(Snapshot, Controls)?;
        }
        self.Tools.ValidateAccess(Snapshot, &View.WorkspaceId)?;
        ArmillaryCore::MemoryCapture::ValidatePolicy(
            Snapshot,
            Some(&View.WorkspaceId),
            Some(&self.HostId),
        )?;
        if Request.Compaction.is_some() && Snapshot.Recipe.Compaction.is_none() {
            return Err(Fault::New(
                "Compaction.Disabled",
                "Session has no compaction policy",
            ));
        }
        // Serialize admission with buffer receive/revoke. No accepted reference
        // can race ahead of the corresponding in-memory payload insertion.
        let mut Contributions = self.MemoryContributions.lock().await;
        crate::MemoryFederation::Prune(&mut Contributions);
        for Grant in self.Store.PendingMemoryContributions(Session, Key).await? {
            if Grant.Definition.Disconnect == "Error"
                && !Contributions.get(&Grant.Id).is_some_and(|Contribution| {
                    Grant.LatestReceipt.as_ref().is_some_and(|Receipt| {
                        Receipt.State == "Ready"
                            && Contribution.Receipt.PacketDigest == Receipt.PacketDigest
                    })
                })
            {
                return Err(Fault::New(
                    "Memory.ContributionUnavailable",
                    "Required transient contribution is not buffered",
                ));
            }
        }
        let Trial = self.WorkflowTrial(Snapshot, Request.Workflow.as_ref())?;
        if let Some(Selector) = &Request.Workflow
            && let Some(Digest) = &Selector.ConfirmationDigest
        {
            let Preview = self.WorkflowPreview(Session, &View, Trial.as_ref(), Selector)?;
            ArmillaryCore::Engine::CheckWorkflowConfirmation(Digest, &Preview.ConfirmationDigest)?;
        }
        let (Run, Accepted) = self
            .Store
            .AcceptRunSelected(
                Session,
                Key,
                &Request,
                ArmillaryStore::RunAdmission {
                    Actor: Some(&Actor),
                    Caller: Some(Caller),
                    Inputs: Inputs.as_deref(),
                    Trial: match Trial {
                        std::borrow::Cow::Owned(Candidate) => Some(Candidate),
                        std::borrow::Cow::Borrowed(_) => None,
                    },
                    Refreshed: Refreshed.as_ref().map(|(S, M)| (S, M.as_ref())),
                },
            )
            .await?;
        if !Accepted {
            return Ok(Run);
        }
        let Layers = self
            .CompactionLayers(
                Session,
                crate::CompactionPreferences::ClientPin(Request.CompactionWindow.as_ref()),
            )
            .await?;
        self.Store.SetRunCompactionWindow(&Run.Id, &Layers).await?;
        let Snapshot = self.Store.RunSnapshot(&Run.Id).await?;
        for Reference in Snapshot.SourceMemoryContributions.iter().flatten() {
            if let Some(Buffer) = Contributions.get_mut(&Reference.GrantId) {
                Buffer.Run = Some(Run.Id.clone());
            }
        }
        drop(Contributions);
        self.SpawnRun(Session, &Run, Request, Snapshot, &View).await;
        Ok(Run)
    }
    /// Resolves a Session's recipe again with the revisions its snapshot used,
    /// as the snapshot was made.
    pub(crate) async fn Reresolve(
        &self,
        View: &SessionView,
        Snapshot: &SessionSnapshot,
        Values: &BTreeMap<String, String>,
    ) -> Result<SessionSnapshot> {
        // A snapshot frozen before configurations referenced each other by ID
        // holds no revision table; its IDs resolve to the newest revisions.
        let Pinned = match &Snapshot.ConfigurationRevisions {
            Some(Revisions) => Revisions.clone(),
            None => BTreeMap::new(),
        };
        let (mut Resolved, _) = ArmillaryStore::References::Resolving(Pinned, async {
            let mut Resolved = self.Store.Resolve(&View.Recipe, Values).await?;
            if let Some(Route) = &View.Model {
                Routes::ChoosePrimaryRoute(&mut Resolved, Route);
            }
            self.Capabilities.Pin(&mut Resolved).await?;
            self.Research.Pin(&mut Resolved)?;
            // Keep immutable policy revisions; current disable/revocation is checked
            // at admission. A new policy revision does not rewrite an old Session.
            self.RestoreModelRoutes(Snapshot, &mut Resolved).await?;
            // Regenerate every definition and compare the complete resolved snapshot.
            self.PinPlace(&mut Resolved, &View.WorkspaceId).await?;
            Ok(Resolved)
        })
        .await?;
        Resolved
            .ConfigurationRevisions
            .clone_from(&Snapshot.ConfigurationRevisions);
        Ok(Resolved)
    }
    pub(super) async fn CheckFrozenSession(
        &self,
        Session: &str,
        View: &SessionView,
        Snapshot: &SessionSnapshot,
    ) -> Result<()> {
        // Required revisions must still exist and agree with the pinned snapshot.
        let Values = BTreeMap::from([
            ("sessionId".into(), Session.to_string()),
            ("workspaceId".into(), View.WorkspaceId.clone()),
        ]);
        let mut Resolved = self.Reresolve(View, Snapshot, &Values).await?;
        // The store records branch ancestry at creation; resolving a recipe only
        // regenerates configuration, which has no knowledge of conversation history.
        Resolved.Lineage.clone_from(&Snapshot.Lineage);
        if &Resolved != Snapshot {
            return Err(Fault::New(
                "Snapshot.Mismatch",
                "Pinned configuration or prompt dependency has changed",
            ));
        }
        Ok(())
    }
    pub(crate) async fn SpawnRun(
        self: &Arc<Self>,
        Session: &str,
        Run: &RunView,
        Request: RunRequest,
        Snapshot: SessionSnapshot,
        View: &SessionView,
    ) {
        let SessionControls = crate::SessionConfiguration::SessionControls(
            View.Controls.as_ref(),
            Run.Settings.as_ref(),
        );
        let Controls = ArmillaryCore::ModelControls::Effective(
            Snapshot.Recipe.PinnedControls.as_ref(),
            Request.Controls.as_ref(),
            Some(&SessionControls),
        );
        let mut Snapshot = Snapshot;
        if View.Anonymous == Some(true) {
            crate::AnonymousSessions::Restrict(&mut Snapshot);
        }
        // Compaction Runs summarize with their own prompt.
        if Request.Compaction.is_none() {
            crate::SessionConfiguration::ApplyInstructions(&mut Snapshot, Run.Settings.as_ref());
        }
        let Control = Arc::new(Control::default());
        if matches!(View.State, SessionState::Paused | SessionState::Pausing) {
            Control.Pause();
        }
        self.Controls
            .lock()
            .await
            .insert(Run.Id.clone(), (Session.into(), Control.clone()));
        let Context = SessionContext {
            WorktreeId: View.Worktree.as_ref().map(|Worktree| Worktree.Id.clone()),
            ModelTools: Default::default(),
            GatewaySelection: None,
            ModelControls: Some(Controls),
            SessionId: Session.into(),
            RunId: Run.Id.clone(),
            WorkspaceId: View.WorkspaceId.clone(),
            Snapshot,
            Control,
        };
        let Worker = self.clone();
        let RunId = Run.Id.clone();
        let SessionId = Session.to_string();
        let Work = async move {
            let mut Context = Context;
            if Request.Compaction.is_none() {
                crate::Dialogue::Describe(&Worker.Store, &mut Context).await;
            }
            if Request.Compaction.is_none()
                && let Err(Error) = Worker.DescribePlace(&mut Context.Snapshot).await
            {
                eprintln!("Run {}: {}", Context.RunId, Error.Code);
            }
            let Journal = Worker.Store.Journal(&Context.SessionId, &Context.RunId);
            if let Some(Compaction) = &Request.Compaction {
                Worker
                    .Runtime
                    .RunCompaction(Context, Journal, Compaction)
                    .await
            } else if let Some(Workflow) = &Request.Workflow {
                Worker.Runtime.RunWorkflow(Context, Journal, Workflow).await
            } else {
                Worker.Runtime.Run(Context, Journal).await
            }
        };
        let Service = self.clone();
        crate::Supervision::Supervise(&self.Tasks, Work, move |Exit| async move {
            Service.SettleRun(&SessionId, &RunId, Exit).await;
            Service.ScheduleIdleCompaction(SessionId, RunId);
        });
    }
    /// The Run task has ended, however it ended. The engine records its own
    /// terminal state; an abnormal exit is recorded here before ownership is
    /// released, so the Session never keeps a Run nobody executes.
    async fn SettleRun(&self, SessionId: &str, RunId: &str, Exit: Result<Result<()>>) {
        match Exit {
            Ok(Ok(())) => {}
            Ok(Err(Error)) => eprintln!("Run {RunId} ended: {}", Error.Code),
            Err(Fault) => {
                eprintln!("Run {RunId} ended: {}", Fault.Code);
                if let Err(Error) = self
                    .Store
                    .Journal(SessionId, RunId)
                    .Transition(RunState::Failed, Some(&Fault))
                    .await
                {
                    eprintln!("Run {RunId} could not be settled: {}", Error.Code);
                }
            }
        }
        if !self.Shutdown.is_cancelled()
            && self
                .Store
                .Run(RunId)
                .await
                .is_ok_and(|Run| Run.State != RunState::Completed)
            && let Ok(Ids) = self.Store.StopOriginAgents(SessionId, "Run", RunId).await
        {
            crate::Supervision::Settled(
                "Stopping Agents of an ended Run",
                self.StopAgentIds(SessionId, &Ids).await,
            );
        }
        if !self.Shutdown.is_cancelled()
            && let Some(Jobs) = &self.Tools.Jobs
            && self
                .Store
                .Run(RunId)
                .await
                .is_ok_and(|Run| Run.State != RunState::Completed)
        {
            crate::Supervision::Settled(
                "Cancelling Jobs of an ended Run",
                Jobs.CancelOwned(None, Some(RunId)).await,
            );
        }
        {
            let mut Buffers = self.MemoryContributions.lock().await;
            crate::Supervision::Settled(
                "Finishing memory contributions",
                self.Store.FinishMemoryContributions(RunId).await,
            );
            Buffers.retain(|_, Buffer| Buffer.Run.as_deref() != Some(RunId));
        }
        crate::Supervision::Settled(
            "Settling the Session",
            self.Store.SettleSession(SessionId).await,
        );
        self.Controls.lock().await.remove(RunId);
        if !self.Shutdown.is_cancelled() {
            crate::Supervision::Settled(
                "Closing a one-shot Session",
                self.CloseEndedRunSession(SessionId, RunId).await,
            );
        }
        // The Session no longer has a Run in flight: its queue may be served,
        // and a recovery refused while the worker was alive may proceed.
        self.InputWake.notify_one();
        self.RecoveryWake.notify_one();
    }
    /// A subscription to one Session's record. It completes when an event was
    /// appended to the Session or its state changed after the subscription was
    /// created or last completed: subscribe, read the events, then wait.
    /// The stored identity of an artifact owned by `session` and its content,
    /// opened for reading; ownership is checked as in `artifact`. Only the
    /// owner and the stored size are verified here. The content is not read,
    /// so the caller must hash what it reads and abort its transfer when the
    /// digest differs from the returned `sha256`.
    pub async fn OpenArtifact(
        &self,
        Caller: &Caller,
        Session: &str,
        Id: &str,
    ) -> Result<(ArtifactRef, tokio::fs::File)> {
        self.Reach(Caller, Session).await?;
        self.Store.OpenArtifact(Session, Id).await
    }
    pub async fn EventsChanged(&self, Caller: &Caller, Session: &str) -> Result<Subscription> {
        self.Reach(Caller, Session).await?;
        self.Store.Subscribe(Topic::Session(Session.into())).await
    }
    /// A Session that lives for one Run closes when that Run is completed,
    /// failed or cancelled and nothing in it awaits a decision.
    async fn CloseEndedRunSession(&self, SessionId: &str, RunId: &str) -> Result<()> {
        let View = self.Store.Session(SessionId).await?;
        let Run = self.Store.Run(RunId).await?;
        let Ended = matches!(
            Run.State,
            RunState::Completed | RunState::Failed | RunState::Cancelled
        );
        if View.Lifetime != SessionLifetime::Run
            || View.State != SessionState::Active
            || !Ended
            || self.Store.SessionAwaitsDecision(SessionId).await?
        {
            return Ok(());
        }
        ArmillaryStore::WithCommandActor(
            ExecutionActor::Host(HostActor {
                Kind: "Host".into(),
                Task: "runSessionClose".into(),
            }),
            self.ApplyLifecycle(SessionId, "close"),
        )
        .await
        .map(|_| ())
    }
    /// Creates a Session of an Agent Recipe that closes when its one Run ends,
    /// and accepts the Run in the same transaction. The Session key derives
    /// from the caller's scope and idempotency key, so a repeated request
    /// returns the original Run.
    pub async fn RunRecipe(
        self: &Arc<Self>,
        Caller: &Caller,
        Recipe: &str,
        Key: &str,
        Request: RecipeRunRequest,
    ) -> Result<RecipeRunView> {
        Api::ValidateRecipeRun(&Request)?;
        if Request
            .Run
            .Workflow
            .as_ref()
            .is_some_and(|W| W.ConfirmationDigest.is_some())
        {
            return Err(Fault::New(
                "Workflow.ConfirmationChanged",
                "Workflow confirmation requires a preview on an existing Session",
            ));
        }
        if Request
            .Run
            .Workflow
            .as_ref()
            .is_some_and(|W| W.Candidate.is_some())
        {
            return Err(Fault::New(
                "Workflow.TrialContext",
                "Select an existing Session to run a candidate",
            ));
        }
        let Session = format!(
            "once-{}",
            &ArmillaryCore::StableJson::Digest(&json!([Caller.Owner(), Key]))[..32]
        );
        let _Command = self.Sessions.Lock(&Session).await;
        if self.Shutdown.is_cancelled() {
            return Err(Fault::New("Server.Stopping", "Server is shutting down"));
        }
        let (Recipe, _) = self.Store.RecipeNames(Recipe).await?;
        Caller.Require(Resource::Recipes, Recipe, || {
            Fault::New("Recipe.NotFound", "Recipe is unavailable")
        })?;
        if let Some(Run) = self.Store.LookupRun(&Session, Key, &Request.Run).await? {
            let View = self.Reach(Caller, &Session).await?;
            if View.Recipe.Id != Recipe
                || View.WorkspaceId != Request.WorkspaceId
                || View.Controls != Request.Controls
                || View.Model.as_ref().map(|Model| &Model.Id) != Request.Model.as_ref()
                || View.Worktree.is_some() != Request.Worktree.is_some()
                || Request
                    .Worktree
                    .as_ref()
                    .and_then(|W| W.Name.as_ref())
                    .is_some_and(|Name| View.Worktree.as_ref().is_none_or(|W| &W.Name != Name))
            {
                return Err(Fault::New(
                    "Idempotency.Conflict",
                    "Key was used for different session settings",
                ));
            }
            return Ok(RecipeRunView {
                SessionId: Session,
                Run,
            });
        }
        let Reference = self
            .Store
            .LatestConfig("Recipes", Recipe)
            .await
            .map_err(|Error| UnavailableRecipe(Error, Recipe))?;
        let (Snapshot, Model) = self
            .FreezeSession(
                Caller,
                &Session,
                &Reference,
                &Request.WorkspaceId,
                Request.Model.as_deref(),
                Request.Controls.as_ref(),
            )
            .await?;
        if let Some(Controls) = &Request.Run.Controls {
            self.ValidateClientControls(&Snapshot, Controls)?;
        }
        // A repeated request finds its Session and takes no second worktree.
        let WorktreeId = match &Request.Worktree {
            Some(Worktree) if !self.Store.SessionExists(&Session).await? => Some(
                self.SessionWorktree(&Request.WorkspaceId, &Session, Worktree)
                    .await?,
            ),
            _ => None,
        };
        let Terms = ArmillaryStore::SessionTerms {
            Lifetime: SessionLifetime::Run,
            Model,
            Controls: Request.Controls.clone(),
            PrincipalId: Caller.PrincipalId().map(Into::into),
            WorktreeId: WorktreeId.clone(),
            Anonymous: false,
        };
        let Accepted = self
            .Store
            .AcceptRunSession(
                &Session,
                &Request.WorkspaceId,
                &Snapshot,
                &Terms,
                Caller,
                Key,
                &Request.Run,
            )
            .await;
        if let (Err(Error), Some(Worktree)) = (&Accepted, &WorktreeId) {
            self.AbandonWorktree(Worktree, Error).await;
        }
        let (Run, Accepted) = Accepted?;
        if Accepted {
            let View = self.Store.Session(&Session).await?;
            let Layers = self
                .CompactionLayers(
                    &Session,
                    crate::CompactionPreferences::ClientPin(Request.Run.CompactionWindow.as_ref()),
                )
                .await?;
            self.Store.SetRunCompactionWindow(&Run.Id, &Layers).await?;
            let Frozen = self.Store.RunSnapshot(&Run.Id).await?;
            self.SpawnRun(&Session, &Run, Request.Run, Frozen, &View)
                .await;
        }
        Ok(RecipeRunView {
            SessionId: Session,
            Run,
        })
    }
    pub async fn Lifecycle(&self, Caller: &Caller, Key: &str, Action: &str) -> Result<SessionView> {
        self.Reach(Caller, Key).await?;
        ArmillaryStore::WithCommandActor(Caller.Actor(), self.ApplyLifecycle(Key, Action)).await
    }
    async fn ApplyLifecycle(&self, Key: &str, Action: &str) -> Result<SessionView> {
        let Command = self.Sessions.Lock(Key).await;
        let Before = self.Store.Session(Key).await?.State;
        let Active = {
            let Controls = self.Controls.lock().await;
            let AgentControls = self.AgentControls.lock().await;
            let mut Active: Vec<_> = Controls
                .values()
                .filter(|(Session, _)| Session == Key)
                .map(|(_, Control)| Control.clone())
                .collect();
            Active.extend(
                AgentControls
                    .values()
                    .filter(|Entry| Entry.Session == Key)
                    .map(|Entry| Entry.Control.clone()),
            );
            Active
        };
        let Event = match Action {
            "pause" => {
                self.Store
                    .SetSessionState(
                        Key,
                        if Active.is_empty() {
                            SessionState::Paused
                        } else {
                            SessionState::Pausing
                        },
                    )
                    .await?;
                for Control in Active {
                    Control.Pause();
                }
                HookEvent::SessionPause
            }
            "resume" => {
                self.Store.BlockInputs(Key, None).await?;
                self.Store
                    .SetSessionState(Key, SessionState::Active)
                    .await?;
                let Replace = self
                    .Store
                    .Inputs(Key)
                    .await?
                    .Pending
                    .iter()
                    .any(|Input| Input.Request.Priority == InputPriority::Now);
                if Replace {
                    self.Store.RequestSessionRunCancel(Key).await?;
                }
                for Control in Active {
                    if Replace {
                        Control.Cancel.cancel();
                    } else {
                        Control.Resume();
                    }
                }
                // Queued inputs and executions of this Session are schedulable again.
                self.InputWake.notify_one();
                self.AgentWake.notify_one();
                self.RecoveryWake.notify_one();
                HookEvent::SessionResume
            }
            "close" => {
                self.MemoryContributions
                    .lock()
                    .await
                    .retain(|_, Entry| Entry.Session != Key);
                self.Store
                    .SetSessionState(Key, SessionState::Closing)
                    .await?;
                let Ids = self.Store.StopSessionAgents(Key).await?;
                self.StopAgentIds(Key, &Ids).await?;
                if let Some(Jobs) = &self.Tools.Jobs {
                    Jobs.CancelOwned(Some(Key), None).await?;
                }
                for Control in Active {
                    Control.Cancel.cancel();
                }
                self.Mcp.CloseSession(Key).await;
                crate::Supervision::Settled(
                    "Releasing cached contents",
                    self.ReleaseCachedContents(Key).await,
                );
                HookEvent::SessionClose
            }
            _ => return Err(Fault::New("Request.Invalid", "Unknown lifecycle command")),
        };
        self.Store.SettleSession(Key).await?;
        let View = self.Store.Session(Key).await?;
        drop(Command);
        if View.State != Before {
            self.RunSessionHooks(&View, Event).await;
        }
        // A closed anonymous Session is deleted now; one still closing is
        // deleted by the sweep once its work has ended.
        if View.Anonymous == Some(true)
            && let Err(Error) = self.EraseAnonymous(&View).await
        {
            eprintln!("Anonymous Session erasure: {}", Error.Code);
        }
        Ok(View)
    }
    pub async fn Cancel(&self, Caller: &Caller, Key: &str) -> Result<RunView> {
        self.ReachRun(Caller, Key).await?;
        ArmillaryStore::WithCommandActor(Caller.Actor(), async {
            self.Store.RequestRunCancel(Key).await?;
            let Run = self.Store.Run(Key).await?;
            let Ids = self
                .Store
                .StopOriginAgents(&Run.SessionId, "Run", Key)
                .await?;
            self.StopAgentIds(&Run.SessionId, &Ids).await?;
            if let Some((_, Control)) = self.Controls.lock().await.get(Key) {
                Control.Cancel.cancel();
            }
            if let Some(Jobs) = &self.Tools.Jobs {
                Jobs.CancelOwned(None, Some(Key)).await?;
            }
            self.Store.Run(Key).await
        })
        .await
    }
    pub async fn Stop(&self) {
        if let Some(Triggers) = self.Triggers.get() {
            Triggers.Stop().await;
        }
        self.Shutdown.cancel();
        self.Mcp.Shutdown().await;
        if let Some(Node) = &self.ExecutionNode {
            Node.Stop().await;
        }
        self.Tasks.close();
        for (_, Control) in self.Controls.lock().await.values() {
            Control.Interrupt();
        }
        for Owned in self.AgentControls.lock().await.values() {
            Owned.Control.Interrupt();
        }
        if let Some(Jobs) = &self.Tools.Jobs {
            Jobs.Stop().await;
        }
        if tokio::time::timeout(Duration::from_secs(5), self.Tasks.wait())
            .await
            .is_err()
        {
            eprintln!("Shutdown deadline reached; unresolved work will be classified at startup");
        }
        self.MemoryContributions.lock().await.clear();
    }
}

/// A recipe without a newest revision, absent or deleted, is unavailable to new Sessions.
fn UnavailableRecipe(Error: Fault, Recipe: &str) -> Fault {
    if Error.Code == "Config.Missing" {
        Fault::New("Recipe.NotFound", "Recipe is unavailable").Param("Recipe", Recipe)
    } else {
        Error
    }
}
