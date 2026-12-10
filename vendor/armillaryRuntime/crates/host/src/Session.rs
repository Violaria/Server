use crate::*;
use ArmillaryCore::Journal as _;
use ArmillaryCore::Principals::Resource;
mod Routes;
pub(crate) use Routes::choosePrimaryRoute;

impl Host {
    pub(crate) fn validateSnapshot(&self, snapshot: &SessionSnapshot) -> Result<()> {
        ArmillaryCore::ModelResults::Selectors::validate(snapshot)?;
        for selector in snapshot
            .modelSelectors
            .iter()
            .flat_map(|modelSelector| modelSelector.values())
        {
            self.driver
                .validateBinding(&selector.model.instance, &selector.model.binding)?;
        }
        self.research.validateSnapshot(snapshot)?;
        ArmillaryCore::Agents::validateSnapshot(snapshot)?;
        self.validateModelRoutes(snapshot)?;
        for resolved in snapshot
            .agentDefinitions
            .as_ref()
            .into_iter()
            .flat_map(|entries| entries.values())
        {
            self.driver
                .validateBinding(&resolved.model.instance, &resolved.model.binding)?;
            let mut role = snapshot.clone();
            ArmillaryCore::MemoryAccessRules::install(&mut role, resolved)?;
            ArmillaryCore::MemoryCapture::validatePolicy(&role, None, Some(&self.hostId))?;
        }
        ArmillaryCore::Compaction::validatePolicy(snapshot)?;
        ArmillaryCore::Memory::validatePolicy(snapshot)?;
        ArmillaryCore::SourceContext::policy(snapshot)?;
        ArmillaryCore::MemoryCapture::validatePolicy(snapshot, None, Some(&self.hostId))?;
        self.driver
            .validateBinding(&snapshot.instance, &snapshot.binding)?;
        for model in snapshot
            .modelBindings
            .as_ref()
            .into_iter()
            .flat_map(|modelBinding| modelBinding.values())
        {
            self.driver
                .validateBinding(&model.instance, &model.binding)?;
            if !model
                .binding
                .capabilities
                .iter()
                .any(|capability| capability == "chat")
            {
                return Err(Fault::new(
                    "binding.capability",
                    "Auxiliary model must support chat",
                ));
            }
        }
        if ArmillaryCore::StableJson::toVec(&snapshot.modelBindings)
            .expect("JSON")
            .len()
            > crate::Limits::MODEL_BINDINGS_BYTES
        {
            return Err(Fault::new(
                "workflow.valueLimit",
                format!(
                    "Auxiliary model snapshots exceed {}",
                    ArmillaryCore::Limits::byteSize(crate::Limits::MODEL_BINDINGS_BYTES)
                ),
            ));
        }
        self.workflows.validateSnapshot(snapshot)?;
        if !snapshot
            .binding
            .capabilities
            .iter()
            .any(|capability| capability == "chat")
        {
            return Err(Fault::new(
                "binding.capability",
                "Binding does not declare chat capability",
            ));
        }
        let tools = self.tools.describeFor(snapshot);
        for resolved in snapshot
            .agentDefinitions
            .as_ref()
            .into_iter()
            .flat_map(|entries| entries.values())
        {
            ArmillaryCore::Agents::validateToolScopes(&resolved.definition, &tools)?;
        }
        // A search tool with nothing to search is left out of the Session.
        let idle: Vec<_> = self
            .tools
            .describe()
            .into_iter()
            .filter(|tool| crate::RetrievalTools::owns(&tool.name))
            .map(|tool| tool.name)
            .collect();
        for name in &snapshot.recipe.permissions.allowedTools {
            let Some(tool) = tools.iter().find(|tool| &tool.name == name) else {
                if idle.contains(name) {
                    continue;
                }
                return Err(
                    Fault::new("tool.missing", "Recipe references an unavailable tool")
                        .param("tool", name.clone()),
                );
            };
            tool.attributes
                .requireApproval(name, &snapshot.recipe.permissions.requireApproval)?;
        }
        for name in &snapshot.recipe.permissions.requireApproval {
            if !snapshot.recipe.permissions.allowedTools.contains(name) {
                return Err(Fault::new(
                    "permission.invalid",
                    "Approval policy references a tool that is not allowed",
                ));
            }
        }
        for name in snapshot.recipe.permissions.deferredTools.iter().flatten() {
            if !snapshot.recipe.permissions.allowedTools.contains(name) {
                return Err(Fault::new(
                    "permission.invalid",
                    "A deferred tool is not an allowed tool",
                )
                .param("tool", name.clone()));
            }
        }
        if snapshot.recipe.budget.maxTurns > 64
            || snapshot.recipe.budget.timeoutSeconds > 86400
            || snapshot.recipe.budget.maxOutputTokens > crate::Limits::RECIPE_OUTPUT_TOKENS
        {
            return Err(Fault::new(
                "budget.invalid",
                "Recipe budget exceeds server limits",
            ));
        }
        Ok(())
    }
    pub(crate) fn pinnedTools(&self, snapshot: &SessionSnapshot) -> Vec<ToolDefinition> {
        self.tools
            .describeFor(snapshot)
            .into_iter()
            .filter(|tool| {
                snapshot
                    .recipe
                    .permissions
                    .allowedTools
                    .contains(&tool.name)
            })
            .collect()
    }
    pub async fn createSession(
        &self,
        caller: &Caller,
        request: SessionCreate,
    ) -> Result<SessionView> {
        Api::validateSession(&request)?;
        let mode = match request.approvalMode {
            Some(ArmillaryProtocol::ApprovalMode::ApproveAll) => Some("approveAll"),
            Some(ArmillaryProtocol::ApprovalMode::Auto) => Some("auto"),
            _ => None,
        };
        if mode.is_some() {
            crate::ApprovalModes::requireAutomaticApproval(caller)?;
        }
        let (recipeId, _) = self.store.recipeNames(&request.recipe.id).await?;
        // A deleted recipe has no newest revision, and new Sessions cannot pin an older one.
        let latest = self
            .store
            .latestConfig("recipes", recipeId)
            .await
            .map_err(|error| unavailableRecipe(error, recipeId));
        let reference = match request.recipe.revision {
            Some(revision) => {
                latest?;
                VersionRef {
                    id: recipeId.to_owned(),
                    revision,
                }
            }
            None => {
                caller.require(Resource::Recipes, recipeId, || {
                    Fault::new("recipe.notFound", "Recipe is unavailable")
                })?;
                latest?
            }
        };
        if recipeId != request.recipe.id
            && request.recipe.revision.is_some()
            && self
                .store
                .familyHead(&reference)
                .await?
                .is_some_and(|head| head.id != recipeId)
        {
            return Err(Fault::new(
                "recipe.notFound",
                "Revision belongs to another branch",
            ));
        }
        let key = id();
        let (snapshot, model) = self
            .freezeSession(
                caller,
                &key,
                &reference,
                &request.workspaceId,
                request.model.as_deref(),
                request.controls.as_ref(),
            )
            .await?;
        let worktreeId = match &request.worktree {
            Some(worktree) => Some(
                self.sessionWorktree(&request.workspaceId, &key, worktree)
                    .await?,
            ),
            None => None,
        };
        let terms = ArmillaryStore::SessionTerms {
            lifetime: SessionLifetime::Persistent,
            model,
            controls: request.controls.clone(),
            principalId: caller.principalId().map(Into::into),
            worktreeId: worktreeId.clone(),
            anonymous: request.anonymous == Some(true),
        };
        let created = self
            .store
            .createSession(&key, &request.workspaceId, &snapshot, &terms)
            .await;
        if let (Err(error), Some(worktree)) = (&created, &worktreeId) {
            self.abandonWorktree(worktree, error).await;
        }
        let mut created = created;
        if let Ok(view) = &mut created
            && let Some(mode) = mode
        {
            view.approvalMode = Some(
                self.store
                    .setApprovalMode(&view.id, mode, caller.owner())
                    .await?,
            );
        }
        if let Ok(view) = &created {
            if view.anonymous == Some(true) {
                self.startAnonymousLease(&view.id);
            }
            self.runSessionHooks(view, HookEvent::SessionStart).await;
        }
        created
    }
    pub async fn createSessionBranch(
        &self,
        caller: &Caller,
        session: &str,
        key: &str,
        request: SessionBranchRequest,
    ) -> Result<SessionBranchReceipt> {
        self.reach(caller, session).await?;
        ValidateDocument("SessionBranchRequest", &json!(&request))
            .map_err(|_| Fault::new("request.invalid", "Invalid Session branch request"))?;
        if key.is_empty() || key.len() > 128 || key.bytes().any(|byte| !byte.is_ascii_graphic()) {
            return Err(Fault::new(
                "request.invalid",
                "Invalid branch idempotency key",
            ));
        }
        let source = self.store.session(session).await?;
        if source.anonymous == Some(true) {
            return Err(Fault::new(
                "session.anonymous",
                "An anonymous Session cannot be branched",
            ));
        }
        let identity = ArmillaryCore::digest(
            &ArmillaryCore::StableJson::toVec(&json!([session, caller.principalId(), key]))
                .expect("JSON"),
        );
        let target = format!("branch-{identity}");
        if let Some(receipt) = self
            .store
            .existingBranch(&target, &source.id, &request)
            .await?
        {
            return Ok(receipt);
        }
        let (snapshot, model) = self
            .freezeSession(
                caller,
                &target,
                &source.recipe,
                &source.workspaceId,
                source.model.as_ref().map(|model| model.id.as_str()),
                source.controls.as_ref(),
            )
            .await?;
        let terms = ArmillaryStore::SessionTerms {
            lifetime: SessionLifetime::Persistent,
            model,
            controls: source.controls.clone(),
            principalId: caller.principalId().map(Into::into),
            worktreeId: None,
            anonymous: false,
        };
        self.store
            .createBranch(&target, &source, &request, snapshot, &terms)
            .await
    }

    /// The frozen configuration of a new Session: the Recipe resolved with
    /// the client's model choice, pinned and validated, with the client's
    /// control values checked against the chosen model.
    pub(crate) async fn freezeSession(
        &self,
        caller: &Caller,
        key: &str,
        recipe: &VersionRef,
        workspace: &str,
        model: Option<&str>,
        controls: Option<&ArmillaryCore::ModelControls::ControlValues>,
    ) -> Result<(SessionSnapshot, Option<VersionRef>)> {
        let current = self.store.familyHead(recipe).await?;
        let recipe = match &current {
            Some(head) => head,
            None => recipe,
        };
        caller.require(Resource::Recipes, &recipe.id, || {
            Fault::new("recipe.notFound", "Agent Recipe does not exist")
                .param("recipe", recipe.id.clone())
        })?;
        let folder = self.placed(caller, workspace).await?;
        let values = BTreeMap::from([
            ("sessionId".into(), key.to_string()),
            ("workspaceId".into(), workspace.to_string()),
        ]);
        let mut snapshot = self.store.resolve(recipe, &values).await?;
        if folder.is_some() {
            self.reachMemory(caller, &snapshot)?;
        }
        if snapshot.recipe.modelRoute.is_none()
            || snapshot
                .agentDefinitions
                .iter()
                .flat_map(|definitions| definitions.values())
                .any(|agent| agent.definition.modelRoute.is_none())
        {
            return Err(Fault::new(
                "gateway.modelRoute",
                "Select a configured route for the recipe and each delegated agent",
            ));
        }
        let model = match model {
            Some(model) => {
                let route = self.selectableRoute(&snapshot.recipe, model).await?;
                caller.require(Resource::Models, &route.id, || {
                    Fault::new(
                        "session.modelNotSelectable",
                        "The Agent Recipe does not offer this model",
                    )
                    .param("model", model)
                })?;
                Routes::choosePrimaryRoute(&mut snapshot, &route);
                Some(route)
            }
            None => None,
        };
        ArmillaryCore::MemoryCapture::validatePolicy(
            &snapshot,
            Some(workspace),
            Some(&self.hostId),
        )?;
        for resolved in snapshot
            .agentDefinitions
            .as_ref()
            .into_iter()
            .flat_map(|entries| entries.values())
        {
            let mut role = snapshot.clone();
            ArmillaryCore::MemoryAccessRules::install(&mut role, resolved)?;
            ArmillaryCore::MemoryCapture::validatePolicy(
                &role,
                Some(workspace),
                Some(&self.hostId),
            )?;
        }
        self.capabilities.pin(&mut snapshot).await?;
        self.research.pin(&mut snapshot)?;
        self.pinModelRoutes(&mut snapshot).await?;
        self.store.pinModelSelectors(&mut snapshot, &values).await?;
        self.tools.validateAccess(&snapshot, workspace)?;
        for name in &snapshot.recipe.permissions.allowedTools {
            self.tools.workers.authorizeFor(name, workspace)?;
        }
        self.pinPlace(&mut snapshot, workspace).await?;
        self.validateSnapshot(&snapshot)?;
        if let Some(controls) = controls {
            self.validateClientControls(&snapshot, controls)?;
        }
        Ok((snapshot, model))
    }
    pub async fn startRun(
        self: &Arc<Self>,
        caller: &Caller,
        session: &str,
        key: &str,
        request: RunRequest,
    ) -> Result<RunView> {
        self.startRunFrom(caller, caller.actor(), session, key, request)
            .await
    }
    pub(crate) async fn startRunFrom(
        self: &Arc<Self>,
        caller: &Caller,
        actor: ExecutionActor,
        session: &str,
        key: &str,
        request: RunRequest,
    ) -> Result<RunView> {
        self.reach(caller, session).await?;
        if !caller.hasScope(&Scope::SessionsWrite) {
            return Err(Fault::new(
                "auth.scopeMissing",
                "Starting a Run requires sessions:write",
            ));
        }
        if request
            .workflow
            .as_ref()
            .is_some_and(|w| w.candidate.is_some())
            && ![
                Scope::ConfigurationWrite,
                Scope::SessionsRead,
                Scope::SessionsWrite,
            ]
            .iter()
            .all(|scope| caller.hasScope(scope))
        {
            return Err(Fault::new(
                "auth.scopeMissing",
                "Trial execution requires configuration write and Session read/write scopes",
            ));
        }
        if key.starts_with("queue:") {
            return Err(Fault::new(
                "idempotency.reserved",
                "This key prefix belongs to the input queue",
            ));
        }
        // Admission retains frozen snapshots across awaits. Keep this future off
        // the caller's stack when an embedded Host runs on a default-size thread.
        Box::pin(self.startSelected(caller, actor, session, key, request, None)).await
    }
    pub(crate) async fn startSelected(
        self: &Arc<Self>,
        caller: &Caller,
        actor: ExecutionActor,
        session: &str,
        key: &str,
        request: RunRequest,
        inputs: Option<Vec<SessionInput>>,
    ) -> Result<RunView> {
        let _command = self.sessions.lock(session).await;
        if self.shutdown.is_cancelled() {
            return Err(Fault::new("server.stopping", "Server is shutting down"));
        }
        Api::validateRun(&request)?;
        let view = self.store.session(session).await?;
        if let Some(run) = self.store.lookupRun(session, key, &request).await? {
            return Ok(run);
        }
        if view.lifetime == SessionLifetime::Run {
            return Err(Fault::new(
                "session.singleRun",
                "A Session created for one Run accepts no further Runs",
            ));
        }
        let mut refreshed = if let Some(head) = self.store.familyHead(&view.recipe).await? {
            Some(
                self.freezeSession(
                    caller,
                    session,
                    &head,
                    &view.workspaceId,
                    view.model.as_ref().map(|m| m.id.as_str()),
                    view.controls.as_ref(),
                )
                .await?,
            )
        } else {
            None
        };
        let pinned = self.store.sessionSnapshot(session).await?;
        let snapshot = match &mut refreshed {
            Some((snapshot, _)) => {
                if snapshot.workspaceFingerprint != pinned.workspaceFingerprint {
                    return Err(Fault::new(
                        "snapshot.mismatch",
                        "Workspace identity changed",
                    ));
                }
                snapshot.lineage.clone_from(&pinned.lineage);
                &*snapshot
            }
            None => {
                // A dependency that states why it refuses the pinned snapshot
                // says more than the comparison below.
                self.validateSnapshot(&pinned)?;
                self.checkFrozenSession(session, &view, &pinned).await?;
                &pinned
            }
        };
        self.validateSnapshot(snapshot)?;
        if let Some(controls) = &request.controls {
            self.validateClientControls(snapshot, controls)?;
        }
        self.tools.validateAccess(snapshot, &view.workspaceId)?;
        ArmillaryCore::MemoryCapture::validatePolicy(
            snapshot,
            Some(&view.workspaceId),
            Some(&self.hostId),
        )?;
        if request.compaction.is_some() && snapshot.recipe.compaction.is_none() {
            return Err(Fault::new(
                "compaction.disabled",
                "Session has no compaction policy",
            ));
        }
        // Serialize admission with buffer receive/revoke. No accepted reference
        // can race ahead of the corresponding in-memory payload insertion.
        let mut contributions = self.memoryContributions.lock().await;
        crate::MemoryFederation::prune(&mut contributions);
        for grant in self.store.pendingMemoryContributions(session, key).await? {
            if grant.definition.disconnect == "error"
                && !contributions.get(&grant.id).is_some_and(|contribution| {
                    grant.latestReceipt.as_ref().is_some_and(|receipt| {
                        receipt.state == "ready"
                            && contribution.receipt.packetDigest == receipt.packetDigest
                    })
                })
            {
                return Err(Fault::new(
                    "memory.contributionUnavailable",
                    "Required transient contribution is not buffered",
                ));
            }
        }
        let trial = self.workflowTrial(snapshot, request.workflow.as_ref())?;
        if let Some(selector) = &request.workflow
            && let Some(digest) = &selector.confirmationDigest
        {
            let preview = self.workflowPreview(session, &view, trial.as_ref(), selector)?;
            ArmillaryCore::Engine::checkWorkflowConfirmation(digest, &preview.confirmationDigest)?;
        }
        let (run, accepted) = self
            .store
            .acceptRunSelected(
                session,
                key,
                &request,
                ArmillaryStore::RunAdmission {
                    actor: Some(&actor),
                    caller: Some(caller),
                    inputs: inputs.as_deref(),
                    trial: match trial {
                        std::borrow::Cow::Owned(candidate) => Some(candidate),
                        std::borrow::Cow::Borrowed(_) => None,
                    },
                    refreshed: refreshed.as_ref().map(|(s, m)| (s, m.as_ref())),
                },
            )
            .await?;
        if !accepted {
            return Ok(run);
        }
        let layers = self
            .compactionLayers(
                session,
                crate::CompactionPreferences::clientPin(request.compactionWindow.as_ref()),
            )
            .await?;
        self.store.setRunCompactionWindow(&run.id, &layers).await?;
        let snapshot = self.store.runSnapshot(&run.id).await?;
        for reference in snapshot.sourceMemoryContributions.iter().flatten() {
            if let Some(buffer) = contributions.get_mut(&reference.grantId) {
                buffer.run = Some(run.id.clone());
            }
        }
        drop(contributions);
        self.spawnRun(session, &run, request, snapshot, &view).await;
        Ok(run)
    }
    pub(super) async fn checkFrozenSession(
        &self,
        session: &str,
        view: &SessionView,
        snapshot: &SessionSnapshot,
    ) -> Result<()> {
        // Required revisions must still exist and agree with the pinned snapshot.
        let values = BTreeMap::from([
            ("sessionId".into(), session.to_string()),
            ("workspaceId".into(), view.workspaceId.clone()),
        ]);
        let mut resolved = self.store.resolve(&view.recipe, &values).await?;
        if let Some(route) = &view.model {
            Routes::choosePrimaryRoute(&mut resolved, route);
        }
        self.capabilities.pin(&mut resolved).await?;
        self.research.pin(&mut resolved)?;
        // Keep immutable policy revisions; current disable/revocation is checked
        // at admission. A new policy revision does not rewrite an old Session.
        self.restoreModelRoutes(snapshot, &mut resolved).await?;
        // Regenerate every definition and compare the complete resolved snapshot.
        self.pinPlace(&mut resolved, &view.workspaceId).await?;
        // The store records branch ancestry at creation; resolving a recipe only
        // regenerates configuration, which has no knowledge of conversation history.
        resolved.lineage.clone_from(&snapshot.lineage);
        if &resolved != snapshot {
            return Err(Fault::new(
                "snapshot.mismatch",
                "Pinned configuration or prompt dependency has changed",
            ));
        }
        Ok(())
    }
    pub(crate) async fn spawnRun(
        self: &Arc<Self>,
        session: &str,
        run: &RunView,
        request: RunRequest,
        snapshot: SessionSnapshot,
        view: &SessionView,
    ) {
        let sessionControls =
            crate::SessionConfiguration::sessionControls(view.controls.as_ref(), run.settings.as_ref());
        let controls = ArmillaryCore::ModelControls::effective(
            snapshot.recipe.pinnedControls.as_ref(),
            request.controls.as_ref(),
            Some(&sessionControls),
        );
        let mut snapshot = snapshot;
        if view.anonymous == Some(true) {
            crate::AnonymousSessions::restrict(&mut snapshot);
        }
        // Compaction Runs summarize with their own prompt.
        if request.compaction.is_none() {
            crate::SessionConfiguration::applyInstructions(&mut snapshot, run.settings.as_ref());
        }
        let control = Arc::new(Control::default());
        if matches!(view.state, SessionState::Paused | SessionState::Pausing) {
            control.pause();
        }
        self.controls
            .lock()
            .await
            .insert(run.id.clone(), (session.into(), control.clone()));
        let context = SessionContext {
            worktreeId: view.worktree.as_ref().map(|worktree| worktree.id.clone()),
            modelTools: Default::default(),
            gatewaySelection: None,
            modelControls: Some(controls),
            sessionId: session.into(),
            runId: run.id.clone(),
            workspaceId: view.workspaceId.clone(),
            snapshot,
            control,
        };
        let worker = self.clone();
        let runId = run.id.clone();
        let sessionId = session.to_string();
        let work = async move {
            let mut context = context;
            if request.compaction.is_none() {
                crate::Dialogue::describe(&worker.store, &mut context).await;
            }
            if request.compaction.is_none()
                && let Err(error) = worker.describePlace(&mut context.snapshot).await
            {
                eprintln!("Run {}: {}", context.runId, error.code);
            }
            let journal = worker.store.journal(&context.sessionId, &context.runId);
            if let Some(compaction) = &request.compaction {
                worker
                    .runtime
                    .runCompaction(context, journal, compaction)
                    .await
            } else if let Some(workflow) = &request.workflow {
                worker.runtime.runWorkflow(context, journal, workflow).await
            } else {
                worker.runtime.run(context, journal).await
            }
        };
        let service = self.clone();
        crate::Supervision::supervise(&self.tasks, work, move |exit| async move {
            service.settleRun(&sessionId, &runId, exit).await;
            service.scheduleIdleCompaction(sessionId, runId);
        });
    }
    /// The Run task has ended, however it ended. The engine records its own
    /// terminal state; an abnormal exit is recorded here before ownership is
    /// released, so the Session never keeps a Run nobody executes.
    async fn settleRun(&self, sessionId: &str, runId: &str, exit: Result<Result<()>>) {
        match exit {
            Ok(Ok(())) => {}
            Ok(Err(error)) => eprintln!("Run {runId} ended: {}", error.code),
            Err(fault) => {
                eprintln!("Run {runId} ended: {}", fault.code);
                if let Err(error) = self
                    .store
                    .journal(sessionId, runId)
                    .transition(RunState::Failed, Some(&fault))
                    .await
                {
                    eprintln!("Run {runId} could not be settled: {}", error.code);
                }
            }
        }
        if !self.shutdown.is_cancelled()
            && self
                .store
                .run(runId)
                .await
                .is_ok_and(|run| run.state != RunState::Completed)
            && let Ok(ids) = self.store.stopOriginAgents(sessionId, "run", runId).await
        {
            crate::Supervision::settled(
                "Stopping Agents of an ended Run",
                self.stopAgentIds(sessionId, &ids).await,
            );
        }
        if !self.shutdown.is_cancelled()
            && let Some(jobs) = &self.tools.jobs
            && self
                .store
                .run(runId)
                .await
                .is_ok_and(|run| run.state != RunState::Completed)
        {
            crate::Supervision::settled(
                "Cancelling Jobs of an ended Run",
                jobs.cancelOwned(None, Some(runId)).await,
            );
        }
        {
            let mut buffers = self.memoryContributions.lock().await;
            crate::Supervision::settled(
                "Finishing memory contributions",
                self.store.finishMemoryContributions(runId).await,
            );
            buffers.retain(|_, buffer| buffer.run.as_deref() != Some(runId));
        }
        crate::Supervision::settled(
            "Settling the Session",
            self.store.settleSession(sessionId).await,
        );
        self.controls.lock().await.remove(runId);
        if !self.shutdown.is_cancelled() {
            crate::Supervision::settled(
                "Closing a one-shot Session",
                self.closeEndedRunSession(sessionId, runId).await,
            );
        }
        // The Session no longer has a Run in flight: its queue may be served,
        // and a recovery refused while the worker was alive may proceed.
        self.inputWake.notify_one();
        self.recoveryWake.notify_one();
    }
    /// A subscription to one Session's record. It completes when an event was
    /// appended to the Session or its state changed after the subscription was
    /// created or last completed: subscribe, read the events, then wait.
    /// The stored identity of an artifact owned by `session` and its content,
    /// opened for reading; ownership is checked as in `artifact`. Only the
    /// owner and the stored size are verified here. The content is not read,
    /// so the caller must hash what it reads and abort its transfer when the
    /// digest differs from the returned `sha256`.
    pub async fn openArtifact(
        &self,
        caller: &Caller,
        session: &str,
        id: &str,
    ) -> Result<(ArtifactRef, tokio::fs::File)> {
        self.reach(caller, session).await?;
        self.store.openArtifact(session, id).await
    }
    pub async fn eventsChanged(&self, caller: &Caller, session: &str) -> Result<Subscription> {
        self.reach(caller, session).await?;
        self.store.subscribe(Topic::Session(session.into())).await
    }
    /// A Session that lives for one Run closes when that Run is completed,
    /// failed or cancelled and nothing in it awaits a decision.
    async fn closeEndedRunSession(&self, sessionId: &str, runId: &str) -> Result<()> {
        let view = self.store.session(sessionId).await?;
        let run = self.store.run(runId).await?;
        let ended = matches!(
            run.state,
            RunState::Completed | RunState::Failed | RunState::Cancelled
        );
        if view.lifetime != SessionLifetime::Run
            || view.state != SessionState::Active
            || !ended
            || self.store.sessionAwaitsDecision(sessionId).await?
        {
            return Ok(());
        }
        ArmillaryStore::withCommandActor(
            ExecutionActor::Host(HostActor {
                kind: "host".into(),
                task: "runSessionClose".into(),
            }),
            self.applyLifecycle(sessionId, "close"),
        )
        .await
        .map(|_| ())
    }
    /// Creates a Session of an Agent Recipe that closes when its one Run ends,
    /// and accepts the Run in the same transaction. The Session key derives
    /// from the caller's scope and idempotency key, so a repeated request
    /// returns the original Run.
    pub async fn runRecipe(
        self: &Arc<Self>,
        caller: &Caller,
        recipe: &str,
        key: &str,
        request: RecipeRunRequest,
    ) -> Result<RecipeRunView> {
        Api::validateRecipeRun(&request)?;
        if request
            .run
            .workflow
            .as_ref()
            .is_some_and(|w| w.confirmationDigest.is_some())
        {
            return Err(Fault::new(
                "workflow.confirmationChanged",
                "Workflow confirmation requires a preview on an existing Session",
            ));
        }
        if request
            .run
            .workflow
            .as_ref()
            .is_some_and(|w| w.candidate.is_some())
        {
            return Err(Fault::new(
                "workflow.trialContext",
                "Select an existing Session to run a candidate",
            ));
        }
        let session = format!(
            "once-{}",
            &ArmillaryCore::StableJson::digest(&json!([caller.owner(), key]))[..32]
        );
        let _command = self.sessions.lock(&session).await;
        if self.shutdown.is_cancelled() {
            return Err(Fault::new("server.stopping", "Server is shutting down"));
        }
        let (recipe, _) = self.store.recipeNames(recipe).await?;
        caller.require(Resource::Recipes, recipe, || {
            Fault::new("recipe.notFound", "Recipe is unavailable")
        })?;
        if let Some(run) = self.store.lookupRun(&session, key, &request.run).await? {
            let view = self.reach(caller, &session).await?;
            if view.recipe.id != recipe
                || view.workspaceId != request.workspaceId
                || view.controls != request.controls
                || view.model.as_ref().map(|model| &model.id) != request.model.as_ref()
                || view.worktree.is_some() != request.worktree.is_some()
                || request
                    .worktree
                    .as_ref()
                    .and_then(|w| w.name.as_ref())
                    .is_some_and(|name| view.worktree.as_ref().is_none_or(|w| &w.name != name))
            {
                return Err(Fault::new(
                    "idempotency.conflict",
                    "Key was used for different session settings",
                ));
            }
            return Ok(RecipeRunView {
                sessionId: session,
                run,
            });
        }
        let reference = self
            .store
            .latestConfig("recipes", recipe)
            .await
            .map_err(|error| unavailableRecipe(error, recipe))?;
        let (snapshot, model) = self
            .freezeSession(
                caller,
                &session,
                &reference,
                &request.workspaceId,
                request.model.as_deref(),
                request.controls.as_ref(),
            )
            .await?;
        if let Some(controls) = &request.run.controls {
            self.validateClientControls(&snapshot, controls)?;
        }
        // A repeated request finds its Session and takes no second worktree.
        let worktreeId = match &request.worktree {
            Some(worktree) if !self.store.sessionExists(&session).await? => Some(
                self.sessionWorktree(&request.workspaceId, &session, worktree)
                    .await?,
            ),
            _ => None,
        };
        let terms = ArmillaryStore::SessionTerms {
            lifetime: SessionLifetime::Run,
            model,
            controls: request.controls.clone(),
            principalId: caller.principalId().map(Into::into),
            worktreeId: worktreeId.clone(),
            anonymous: false,
        };
        let accepted = self
            .store
            .acceptRunSession(
                &session,
                &request.workspaceId,
                &snapshot,
                &terms,
                caller,
                key,
                &request.run,
            )
            .await;
        if let (Err(error), Some(worktree)) = (&accepted, &worktreeId) {
            self.abandonWorktree(worktree, error).await;
        }
        let (run, accepted) = accepted?;
        if accepted {
            let view = self.store.session(&session).await?;
            let layers = self
                .compactionLayers(
                    &session,
                    crate::CompactionPreferences::clientPin(request.run.compactionWindow.as_ref()),
                )
                .await?;
            self.store.setRunCompactionWindow(&run.id, &layers).await?;
            let frozen = self.store.runSnapshot(&run.id).await?;
            self.spawnRun(&session, &run, request.run, frozen, &view)
                .await;
        }
        Ok(RecipeRunView {
            sessionId: session,
            run,
        })
    }
    pub async fn lifecycle(&self, caller: &Caller, key: &str, action: &str) -> Result<SessionView> {
        self.reach(caller, key).await?;
        ArmillaryStore::withCommandActor(caller.actor(), self.applyLifecycle(key, action)).await
    }
    async fn applyLifecycle(&self, key: &str, action: &str) -> Result<SessionView> {
        let command = self.sessions.lock(key).await;
        let before = self.store.session(key).await?.state;
        let active = {
            let controls = self.controls.lock().await;
            let agentControls = self.agentControls.lock().await;
            let mut active: Vec<_> = controls
                .values()
                .filter(|(session, _)| session == key)
                .map(|(_, control)| control.clone())
                .collect();
            active.extend(
                agentControls
                    .values()
                    .filter(|entry| entry.session == key)
                    .map(|entry| entry.control.clone()),
            );
            active
        };
        let event = match action {
            "pause" => {
                self.store
                    .setSessionState(
                        key,
                        if active.is_empty() {
                            SessionState::Paused
                        } else {
                            SessionState::Pausing
                        },
                    )
                    .await?;
                for control in active {
                    control.pause();
                }
                HookEvent::SessionPause
            }
            "resume" => {
                self.store.blockInputs(key, None).await?;
                self.store
                    .setSessionState(key, SessionState::Active)
                    .await?;
                let replace = self
                    .store
                    .inputs(key)
                    .await?
                    .pending
                    .iter()
                    .any(|input| input.request.priority == InputPriority::Now);
                if replace {
                    self.store.requestSessionRunCancel(key).await?;
                }
                for control in active {
                    if replace {
                        control.cancel.cancel();
                    } else {
                        control.resume();
                    }
                }
                // Queued inputs and executions of this Session are schedulable again.
                self.inputWake.notify_one();
                self.agentWake.notify_one();
                self.recoveryWake.notify_one();
                HookEvent::SessionResume
            }
            "close" => {
                self.memoryContributions
                    .lock()
                    .await
                    .retain(|_, entry| entry.session != key);
                self.store
                    .setSessionState(key, SessionState::Closing)
                    .await?;
                let ids = self.store.stopSessionAgents(key).await?;
                self.stopAgentIds(key, &ids).await?;
                if let Some(jobs) = &self.tools.jobs {
                    jobs.cancelOwned(Some(key), None).await?;
                }
                for control in active {
                    control.cancel.cancel();
                }
                self.mcp.closeSession(key).await;
                HookEvent::SessionClose
            }
            _ => return Err(Fault::new("request.invalid", "Unknown lifecycle command")),
        };
        self.store.settleSession(key).await?;
        let view = self.store.session(key).await?;
        drop(command);
        if view.state != before {
            self.runSessionHooks(&view, event).await;
        }
        // A closed anonymous Session is deleted now; one still closing is
        // deleted by the sweep once its work has ended.
        if view.anonymous == Some(true)
            && let Err(error) = self.eraseAnonymous(&view).await
        {
            eprintln!("Anonymous Session erasure: {}", error.code);
        }
        Ok(view)
    }
    pub async fn cancel(&self, caller: &Caller, key: &str) -> Result<RunView> {
        self.reachRun(caller, key).await?;
        ArmillaryStore::withCommandActor(caller.actor(), async {
            self.store.requestRunCancel(key).await?;
            let run = self.store.run(key).await?;
            let ids = self
                .store
                .stopOriginAgents(&run.sessionId, "run", key)
                .await?;
            self.stopAgentIds(&run.sessionId, &ids).await?;
            if let Some((_, control)) = self.controls.lock().await.get(key) {
                control.cancel.cancel();
            }
            if let Some(jobs) = &self.tools.jobs {
                jobs.cancelOwned(None, Some(key)).await?;
            }
            self.store.run(key).await
        })
        .await
    }
    pub async fn stop(&self) {
        if let Some(triggers) = self.triggers.get() {
            triggers.stop().await;
        }
        self.shutdown.cancel();
        self.mcp.shutdown().await;
        if let Some(node) = &self.executionNode {
            node.stop().await;
        }
        self.tasks.close();
        for (_, control) in self.controls.lock().await.values() {
            control.interrupt();
        }
        for owned in self.agentControls.lock().await.values() {
            owned.control.interrupt();
        }
        if let Some(jobs) = &self.tools.jobs {
            jobs.stop().await;
        }
        if tokio::time::timeout(Duration::from_secs(5), self.tasks.wait())
            .await
            .is_err()
        {
            eprintln!("Shutdown deadline reached; unresolved work will be classified at startup");
        }
        self.memoryContributions.lock().await.clear();
    }
}

/// A recipe without a newest revision, absent or deleted, is unavailable to new Sessions.
fn unavailableRecipe(error: Fault, recipe: &str) -> Fault {
    if error.code == "config.missing" {
        Fault::new("recipe.notFound", "Recipe is unavailable").param("recipe", recipe)
    } else {
        error
    }
}
