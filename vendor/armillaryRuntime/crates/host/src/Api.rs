use crate::*;

fn validateInput<T: serde::Serialize>(schema: &str, value: &T) -> Result<()> {
    let value = serde_json::to_value(value)
        .map_err(|error| Fault::new("request.invalid", error.to_string()))?;
    ValidateDocument(schema, &value).map_err(|error| Fault::new("request.invalid", error))
}

impl Host {
    pub fn meta(&self) -> ProtocolMeta {
        ProtocolMeta {
            displayName: Some(self.config.displayName.clone()),
            serverInstanceId: self.hostId.clone(),
            supportedProtocols: vec![CurrentProtocolVersion.into()],
            features: Features
                .iter()
                .filter(|(_, when)| self.announces(when))
                .map(|(feature, _)| (*feature).into())
                .collect(),
            limits: announcedLimits(),
        }
    }
    /// Whether this Host meets the condition the Protocol registers a feature under.
    fn announces(&self, when: &str) -> bool {
        match when {
            "always" => true,
            "sessionCron" => self.config.sessionCron.is_some(),
            "triggers" => self.triggers.get().is_some(),
            "terminalJobs" => self
                .config
                .jobs
                .as_ref()
                .is_some_and(|jobs| jobs.terminal.is_some()),
            other => panic!(
                "the Protocol registers a feature condition this Host cannot decide: {other}"
            ),
        }
    }
    pub fn mcpConnections(&self) -> McpConnectionList {
        self.mcp.list()
    }
    pub async fn probeMcp(&self, id: &str) -> Result<McpDiscovery> {
        self.mcp.probe(id).await
    }
    pub async fn ready(&self) -> bool {
        self.store.ready().await
    }
    pub fn workspaces(&self) -> Vec<String> {
        self.tools.workspaces.keys().cloned().collect()
    }
    pub fn toolDefinitions(&self) -> Vec<ToolDefinition> {
        self.tools.describe()
    }
    /// The Sessions the caller may reach: those in workspaces and of Agent
    /// Recipes it holds grants for.
    pub async fn sessions(&self, caller: &Caller) -> Result<Vec<SessionView>> {
        self.filedSessions(caller, false).await
    }
    pub async fn filedSessions(&self, caller: &Caller, archived: bool) -> Result<Vec<SessionView>> {
        use ArmillaryCore::Principals::Resource;
        let places = self.places().await?;
        Ok(self
            .store
            .sessions()
            .await?
            .into_iter()
            .filter(|session| {
                session.archived == Some(archived)
                    && session.anonymous != Some(true)
                    && places.allows(caller, &session.workspaceId)
                    && caller.allows(Resource::Recipes, &session.recipe.id)
            })
            .collect())
    }
    pub async fn fileSession(
        &self,
        caller: &Caller,
        session: &str,
        archived: bool,
    ) -> Result<SessionView> {
        let _command = self.sessions.lock(session).await;
        self.reach(caller, session).await?;
        ArmillaryStore::withCommandActor(caller.actor(), async {
            self.store.fileSession(session, archived).await
        })
        .await
    }
    pub async fn labelSession(
        &self,
        caller: &Caller,
        session: &str,
        labels: ArmillaryProtocol::SessionLabels,
    ) -> Result<SessionView> {
        ArmillaryProtocol::ValidateDocument("SessionLabels", &serde_json::json!(&labels))
            .map_err(|_| Fault::new("request.invalid", "Invalid Session labels"))?;
        let _command = self.sessions.lock(session).await;
        self.reach(caller, session).await?;
        self.store.labelSession(session, &labels).await
    }
    pub async fn deleteSession(&self, caller: &Caller, session: &str) -> Result<()> {
        let _command = self.sessions.lock(session).await;
        self.reach(caller, session).await?;
        self.store.deleteSession(session).await
    }
    pub async fn sessionHistory(
        &self,
        caller: &Caller,
        session: &str,
        before: Option<&str>,
        text: Option<&str>,
    ) -> Result<SessionHistoryPage> {
        self.reach(caller, session).await?;
        let before = before.map(historyCursor).transpose()?;
        let text = text.map_or("", str::trim);
        if text.len() > 256 || text.contains('\0') {
            return Err(Fault::new("request.invalid", "Invalid history search text"));
        }
        self.store.sessionHistory(session, before, text).await
    }
    pub async fn snapshot(&self, caller: &Caller, session: &str) -> Result<Value> {
        self.reach(caller, session).await?;
        self.store.snapshot(session).await
    }
    pub async fn run(&self, caller: &Caller, run: &str) -> Result<RunView> {
        self.reachRun(caller, run).await?;
        self.store.run(run).await
    }
    pub async fn runSnapshot(&self, caller: &Caller, run: &str) -> Result<SessionSnapshot> {
        self.reachRun(caller, run).await?;
        self.store.runSnapshot(run).await
    }
    pub async fn events(
        &self,
        caller: &Caller,
        session: &str,
        after: u64,
        limit: u32,
    ) -> Result<Vec<Event>> {
        self.reach(caller, session).await?;
        self.store
            .events(session, after, limit.min(crate::Limits::EVENT_PAGE))
            .await
    }
    pub async fn decideApproval(
        &self,
        caller: &Caller,
        approval: &str,
        decision: &str,
    ) -> Result<ApprovalView> {
        self.reachApproval(caller, approval).await?;
        self.decidePreparedApproval(caller, approval, decision, None)
            .await
    }
    pub async fn decidePreparedApproval(
        &self,
        caller: &Caller,
        approval: &str,
        decision: &str,
        previewDigest: Option<&str>,
    ) -> Result<ApprovalView> {
        self.decide(
            caller,
            approval,
            &ApprovalDecision {
                decision: decision.into(),
                previewDigest: previewDigest.map(str::to_owned),
                remember: None,
                answers: None,
            },
        )
        .await
    }
    /// Decides a request; `remember` also stores the rules it suggested.
    pub async fn decide(
        &self,
        caller: &Caller,
        approval: &str,
        request: &ApprovalDecision,
    ) -> Result<ApprovalView> {
        if !caller.hasScope(&Scope::ApprovalsWrite) {
            return Err(Fault::new(
                "auth.scopeMissing",
                "Deciding an approval requires approvals:write",
            ));
        }
        self.reachApproval(caller, approval).await?;
        validateInput("ApprovalDecision", request)?;
        let grant = crate::PermissionRules::grant(caller, request)?;
        ArmillaryStore::withCommandActor(
            caller.actor(),
            self.store.decideGrantingApproval(
                approval,
                &request.decision,
                request.previewDigest.as_deref(),
                grant.as_ref(),
                request.answers.as_ref(),
            ),
        )
        .await
    }
    /// Resolves the Run's calls of unknown outcome.
    pub async fn resolveRun(
        &self,
        caller: &Caller,
        run: &str,
        resolution: &RunResolution,
    ) -> Result<RunView> {
        self.reachRun(caller, run).await?;
        validateInput("RunResolution", resolution)?;
        ArmillaryStore::withCommandActor(
            caller.actor(),
            self.store
                .resolveRun(run, &resolution.outcome, resolution.note.as_deref()),
        )
        .await
    }
    pub async fn reconcile(
        &self,
        caller: &Caller,
        run: &str,
        result: &ToolResult,
        note: &str,
    ) -> Result<RunView> {
        self.reachRun(caller, run).await?;
        validateInput("ToolResult", result)?;
        ArmillaryStore::withCommandActor(caller.actor(), async {
            self.store.reconcile(run, result, note).await
        })
        .await
    }
    pub async fn jobs(
        &self,
        caller: &Caller,
        session: &str,
        before: Option<u64>,
    ) -> Result<JobList> {
        self.reach(caller, session).await?;
        self.store.jobs(session, before).await
    }
    pub async fn job(&self, caller: &Caller, session: &str, id: &str) -> Result<JobView> {
        self.reach(caller, session).await?;
        self.store.job(session, id).await
    }
    pub async fn jobOutput(
        &self,
        caller: &Caller,
        session: &str,
        id: &str,
        after: u64,
    ) -> Result<JobOutputPage> {
        self.reach(caller, session).await?;
        self.store.jobOutput(session, id, after).await
    }
    pub async fn cancelJob(&self, caller: &Caller, session: &str, id: &str) -> Result<JobView> {
        self.reach(caller, session).await?;
        ArmillaryStore::withCommandActor(caller.actor(), async {
            if let Some(jobs) = &self.tools.jobs {
                jobs.cancel(session, id).await
            } else {
                self.store.requestJobCancel(session, id).await
            }
        })
        .await
    }
    pub async fn observeJob(
        &self,
        caller: &Caller,
        session: &str,
        id: &str,
        after: u64,
    ) -> Result<JobObservation> {
        if !caller.hasScope(&Scope::SessionsRead) {
            return Err(Fault::new(
                "auth.scopeMissing",
                "Session read scope is required",
            ));
        }
        self.reach(caller, session).await?;
        self.tools
            .jobs
            .as_ref()
            .ok_or_else(|| Fault::new("job.disabled", "Jobs are not configured"))?
            .observe(session, id, &after.to_string())
            .await
    }
    pub async fn interactJob(
        &self,
        caller: &Caller,
        session: &str,
        id: &str,
        request: &JobInteractionRequest,
    ) -> Result<JobInteractionReceipt> {
        if !caller.hasScope(&Scope::JobsInteract) {
            return Err(Fault::new(
                "auth.scopeMissing",
                "Job interaction scope is required",
            ));
        }
        self.reach(caller, session).await?;
        let jobs = self
            .tools
            .jobs
            .as_ref()
            .ok_or_else(|| Fault::new("job.disabled", "Jobs are not configured"))?;
        let preview = jobs.prepareInteraction(session, id, request).await?;
        ArmillaryStore::withCommandActor(caller.actor(), async {
            jobs.interactPrepared(
                session,
                id,
                &format!("operator:{}", caller.owner()),
                request,
                &preview,
            )
            .await
        })
        .await
    }
    pub async fn workflowActivities(
        &self,
        caller: &Caller,
        session: &str,
        job: &str,
        path: &str,
        after: u64,
    ) -> Result<WorkflowActivityPage> {
        self.reach(caller, session).await?;
        self.store
            .workflowActivities(session, job, path, after)
            .await
    }
    pub fn workflowNodes(&self) -> WorkflowNodeList {
        self.workflows.registry.manifests()
    }
    pub async fn checkWorkflow(
        &self,
        caller: &Caller,
        request: &WorkflowCheckRequest,
    ) -> Result<WorkflowCheckResult> {
        if !caller.hasScope(&Scope::ConfigurationRead) {
            return Err(Fault::new(
                "auth.scopeMissing",
                "Configuration read scope is required",
            ));
        }
        validateInput("WorkflowCheckRequest", request)?;
        let registry = &self.workflows.registry;
        if let Some(session) = &request.sessionId {
            if !caller.hasScope(&Scope::SessionsRead) {
                return Err(Fault::new(
                    "auth.scopeMissing",
                    "Session read scope is required",
                ));
            }
            self.reach(caller, session).await?;
            let snapshot = self.store.sessionSnapshot(session).await?;
            registry.plan(&request.definition, &snapshot)?;
        } else {
            registry.validate(&request.definition, None)?;
        }
        let nodes = request
            .definition
            .nodes
            .iter()
            .map(|node| Ok((node.id.clone(), registry.resolve(node)?)))
            .collect::<Result<_>>()?;
        Ok(WorkflowCheckResult { nodes })
    }
    pub async fn signalWorkflow(
        &self,
        caller: &Caller,
        session: &str,
        job: &str,
        request: &WorkflowSignalRequest,
    ) -> Result<WorkflowWait> {
        self.reach(caller, session).await?;
        if self.shutdown.is_cancelled() {
            return Err(Fault::new("server.stopping", "Host is stopping"));
        }
        ArmillaryStore::withCommandActor(caller.actor(), async {
            self.store.signalWorkflow(session, job, request).await
        })
        .await
    }
    pub async fn resumeWorkflow(
        &self,
        caller: &Caller,
        session: &str,
        id: &str,
    ) -> Result<JobView> {
        self.reach(caller, session).await?;
        let _command = self.sessions.lock(session).await;
        if self.shutdown.is_cancelled() {
            return Err(Fault::new("server.stopping", "Host is stopping"));
        }
        ArmillaryStore::withCommandActor(caller.actor(), async {
            self.tools
                .jobs
                .as_ref()
                .ok_or_else(|| Fault::new("workflow.disabled", "Workflow Jobs are not configured"))?
                .resume(session, id)
                .await
        })
        .await
    }
    pub async fn reconcileWorkflowActivity(
        &self,
        caller: &Caller,
        session: &str,
        job: &str,
        sequence: u64,
        request: &WorkflowReconcileRequest,
    ) -> Result<WorkflowActivity> {
        self.reach(caller, session).await?;
        ArmillaryStore::withCommandActor(caller.actor(), async {
            self.store
                .reconcileWorkflowActivity(session, job, sequence, request)
                .await
        })
        .await
    }
    pub async fn reconcileJob(
        &self,
        caller: &Caller,
        session: &str,
        id: &str,
        request: &JobReconcileRequest,
    ) -> Result<JobView> {
        self.reach(caller, session).await?;
        ArmillaryStore::withCommandActor(caller.actor(), async {
            let job = self.store.reconcileJob(session, id, request).await?;
            if let Some(manager) = &self.tools.jobs {
                manager.releaseFinishedPermit(id).await?;
            }
            Ok(job)
        })
        .await
    }
    pub async fn configs(&self, kind: &str) -> Result<Vec<Value>> {
        self.store.configs(kind).await
    }
    pub async fn config(&self, kind: &str, id: &str, revision: u64) -> Result<Value> {
        self.store.config(kind, id, revision).await
    }
    /// Deletes a configuration at its current revision on behalf of `caller`.
    pub async fn deleteConfig(
        &self,
        caller: &Caller,
        kind: &str,
        id: &str,
        expected: u64,
    ) -> Result<ConfigDeletion> {
        caller.requireScope(&Scope::ConfigurationWrite)?;
        let actor = match caller {
            Caller::LocalOwner => None,
            Caller::Principal { id, .. } => Some(id.as_str()),
        };
        self.store.deleteConfig(kind, id, expected, actor).await
    }
    pub async fn publishConfig(
        &self,
        caller: &Caller,
        kind: &str,
        expected: u64,
        body: Value,
    ) -> Result<Value> {
        caller.requireScope(&Scope::ConfigurationWrite)?;
        self.validateConfiguration(kind, &body).await?;
        self.store.publishConfig(kind, expected, body).await
    }
    /// Probe an instance on an operator's request.
    pub async fn probe(&self, id: &str, revision: u64) -> Result<Value> {
        self.probeVersion(id, revision, true).await
    }
    pub(crate) async fn probeVersion(
        &self,
        id: &str,
        revision: u64,
        manual: bool,
    ) -> Result<Value> {
        let instance: BackendInstance =
            serde_json::from_value(self.config("instances", id, revision).await?)
                .map_err(|error| Fault::new("config.invalid", error.to_string()))?;
        self.probeInstance(&instance, manual).await
    }

    pub fn drivers(&self) -> DriverCatalog {
        let mut items = self.driver.manifests();
        items.extend(self.capabilities.manifests());
        DriverCatalog { items }
    }
    pub async fn sessionCapabilities(
        &self,
        caller: &Caller,
        session: &str,
    ) -> Result<SessionCapabilities> {
        self.reach(caller, session).await?;
        let snapshot = self.store.sessionSnapshot(session).await?;
        Ok(SessionCapabilities {
            sessionId: session.into(),
            bindings: CapabilityRouting::sessionBindings(snapshot),
        })
    }
    pub async fn artifact(
        &self,
        caller: &Caller,
        session: &str,
        id: &str,
    ) -> Result<(ArtifactRef, Vec<u8>)> {
        self.reach(caller, session).await?;
        self.store.artifact(session, id).await
    }
}

/// The Protocol limits under the names its registry gives them. The request
/// and page bounds are the constants their enforcement sites read.
fn announcedLimits() -> Value {
    json!({
        "requestBytes": crate::Limits::REQUEST_BYTES,
        "memoryRequestBytes": crate::Limits::MEMORY_REQUEST_BYTES,
        "eventPage": crate::Limits::EVENT_PAGE,
        "oneMainRunPerSession": LimitOneMainRunPerSession,
        "workflowValueBytes": LimitWorkflowValueBytes,
        "workflowSchemaDepth": LimitWorkflowSchemaDepth,
        "workflowMappingDepth": LimitWorkflowMappingDepth,
        "workflowExpandedNodes": LimitWorkflowExpandedNodes,
        "workflowNesting": LimitWorkflowNesting,
        "workflowCollectionItems": LimitWorkflowCollectionItems,
        "workflowIterations": LimitWorkflowIterations,
        "workflowConcurrency": LimitWorkflowConcurrency,
        "workflowAttempts": LimitWorkflowAttempts,
        "workflowLeafSeconds": LimitWorkflowLeafSeconds,
        "workflowSeconds": LimitWorkflowSeconds,
        "workflowExpressionDepth": LimitWorkflowExpressionDepth,
        "workflowExpressionNodes": LimitWorkflowExpressionNodes,
        "workflowRetryDelayMilliseconds": LimitWorkflowRetryDelayMilliseconds,
    })
}

pub(crate) fn validateSession(request: &SessionCreate) -> Result<()> {
    validateInput("SessionCreate", request)
}
pub(crate) fn validateRecipeRun(request: &RecipeRunRequest) -> Result<()> {
    validateInput("RecipeRunRequest", request)
}
pub(crate) fn validateRun(request: &RunRequest) -> Result<()> {
    validateInput("RunRequest", request)
}

impl Host {
    /// A Session the caller may reach: one in a workspace and of an Agent
    /// Recipe it holds grants for. Any other reads as absent.
    pub(crate) async fn reach(&self, caller: &Caller, session: &str) -> Result<SessionView> {
        use ArmillaryCore::Principals::Resource;
        let absent = || Fault::new("session.notFound", "Session does not exist");
        let view = self.store.session(session).await?;
        if self.places().await?.allows(caller, &view.workspaceId)
            && caller.allows(Resource::Recipes, &view.recipe.id)
        {
            Ok(view)
        } else {
            Err(absent())
        }
    }
    /// A Run the caller may reach, through its Session.
    pub(crate) async fn reachRun(&self, caller: &Caller, run: &str) -> Result<RunView> {
        let view = self.store.run(run).await?;
        self.reach(caller, &view.sessionId)
            .await
            .map_err(|_| Fault::new("run.notFound", "Run does not exist"))?;
        Ok(view)
    }
    /// The Session of an approval the caller may reach.
    pub(crate) async fn reachApproval(
        &self,
        caller: &Caller,
        approval: &str,
    ) -> Result<SessionView> {
        let session = self.store.approvalSession(approval).await?;
        self.reach(caller, &session)
            .await
            .map_err(|_| Fault::new("approval.notFound", "Approval does not exist"))
    }
}

fn historyCursor(value: &str) -> Result<i64> {
    let ordinal = value
        .parse::<i64>()
        .ok()
        .filter(|ordinal| *ordinal > 0 && ordinal.to_string() == value);
    ordinal.ok_or_else(|| Fault::new("request.cursor", "Invalid history cursor"))
}
