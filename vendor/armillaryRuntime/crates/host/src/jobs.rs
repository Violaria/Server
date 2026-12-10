//! Session-owned scheduling; executor adapters never own detached tasks.
use crate::*;
use armillaryCore::{EventSink, JobExecutor, JobOutput, ToolSpec, digest, jobPreview};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
mod admission;
mod interactions;
use admission::{Admission, Decision, Grant, Limits};

const EXECUTOR_SETTLEMENT_SECONDS: u64 = 3;
/// How often a Job waiting for a workspace held outside the Jobs of this Host
/// (a foreground tool or another process) tries again.
const ADMISSION_RETRY: Duration = Duration::from_secs(1);

fn executionSeconds(plan: &JobPlan, binding: Option<&JobBinding>) -> u64 {
    match binding {
        Some(binding) => binding
            .expiresAt
            .saturating_sub(chrono::Utc::now().timestamp_millis().max(0) as u64)
            .div_ceil(1000),
        None => plan.timeoutSeconds,
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct JobConfig {
    pub maxConcurrent: usize,
    pub maxActivePerSession: u64,
    /// Running Jobs per Session; at most `maxConcurrent`, which is the default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maxRunningPerSession: Option<usize>,
    /// Running Jobs per Principal; at most `maxConcurrent`, which is the default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maxRunningPerPrincipal: Option<usize>,
    pub descriptions: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilityDescription: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflowDescription: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal: Option<armillaryTools::pty::TerminalConfig>,
}
impl JobConfig {
    /// An absent running quota is the Host's concurrency, its declared default.
    fn limits(&self) -> Limits {
        let quota = |configured: Option<usize>| match configured {
            Some(quota) => quota,
            None => self.maxConcurrent,
        };
        Limits {
            total: self.maxConcurrent,
            perSession: quota(self.maxRunningPerSession),
            perPrincipal: quota(self.maxRunningPerPrincipal),
        }
    }
    fn validate(&self) -> Result<()> {
        if !(1..=crate::limits::JOB_CONCURRENCY).contains(&self.maxConcurrent)
            || !(1..=crate::limits::SESSION_ACTIVE_JOBS).contains(&self.maxActivePerSession)
            || [self.maxRunningPerSession, self.maxRunningPerPrincipal]
                .into_iter()
                .flatten()
                .any(|quota| !(1..=self.maxConcurrent).contains(&quota))
            || self.descriptions.len() != 3
            || self.terminal.as_ref().is_some_and(|terminal| {
                terminal.interactionDescription.trim().is_empty()
                    || terminal.interactionDescription.len() > crate::limits::DESCRIPTION_BYTES
            })
            || self
                .capabilityDescription
                .as_ref()
                .is_some_and(|description| {
                    description.trim().is_empty()
                        || description.len() > crate::limits::DESCRIPTION_BYTES
                })
            || self
                .workflowDescription
                .as_ref()
                .is_some_and(|description| {
                    description.trim().is_empty()
                        || description.len() > crate::limits::DESCRIPTION_BYTES
                })
            || ["StartJob", "GetJob", "CancelJob"].iter().any(|name| {
                self.descriptions
                    .get(*name)
                    .is_none_or(|description| description.trim().is_empty())
            })
        {
            return Err(Fault::new(
                "job.config",
                format!(
                    "Jobs require concurrency 1..{}, Session capacity 1..{}, running quotas within the concurrency and explicit StartJob/GetJob/CancelJob descriptions",
                    crate::limits::JOB_CONCURRENCY,
                    crate::limits::SESSION_ACTIVE_JOBS
                ),
            ));
        }
        Ok(())
    }
}
struct Registered {
    executor: Arc<dyn JobExecutor>,
    validator: jsonschema::Validator,
}
pub struct JobManager {
    store: Store,
    config: JobConfig,
    registry: BTreeMap<String, Registered>,
    admission: Arc<Admission>,
    controls: Mutex<BTreeMap<String, Arc<Control>>>,
    gate: Mutex<()>,
    tasks: TaskTracker,
    shutdown: CancellationToken,
}
impl JobManager {
    /// Wakes parked workflows. Timers and deadlines are read every `every`; a
    /// delivered signal is a step change and wakes its workflow at once.
    pub fn startWakeups(self: &Arc<Self>, every: Duration) {
        let manager = self.clone();
        self.tasks.spawn(async move {
            let mut steps = match manager.store.subscribe(Topic::WorkflowSteps).await {
                Ok(steps) => steps,
                Err(error) => {
                    eprintln!("Workflow wakeup scan failed: {}", error.code);
                    return;
                }
            };
            let mut ticks = tokio::time::interval(every);
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {biased;
                    _=manager.shutdown.cancelled()=>break,
                    _=ticks.tick()=>{}
                    _=steps.changed()=>{}
                }
                if let Err(error) = manager.wakeDue().await {
                    eprintln!("Workflow wakeup scan failed: {}", error.code);
                }
            }
        });
    }
    async fn wakeDue(self: &Arc<Self>) -> Result<()> {
        let _gate = self.gate.lock().await;
        if self.shutdown.is_cancelled() {
            return Ok(());
        }
        for row in self.store.dueWorkflows().await? {
            // Each workflow is decided alone: one unreadable record leaves the
            // others due, and is reported again by the next scan.
            let woken = match &row.record {
                Ok(summary) => self.wake(summary).await,
                Err(error) => Err(error.clone()),
            };
            if let Err(error) = woken {
                eprintln!("Workflow {} wakeup failed: {}", row.key, error.code);
            }
        }
        Ok(())
    }
    async fn wake(self: &Arc<Self>, summary: &JobSummary) -> Result<()> {
        if self.controls.lock().await.contains_key(&summary.id) {
            return Ok(());
        }
        let job = self.store.job(&summary.sessionId, &summary.id).await?;
        let owner = self.store.session(&summary.sessionId).await?;
        let context = SessionContext {
            worktreeId: owner.worktree.as_ref().map(|worktree| worktree.id.clone()),
            modelTools: Default::default(),
            gatewaySelection: None,
            modelControls: None,
            sessionId: summary.sessionId.clone(),
            runId: summary.runId.clone(),
            workspaceId: owner.workspaceId,
            snapshot: self.store.runSnapshot(&summary.runId).await?,
            control: Arc::new(Control::default()),
        };
        let checked = async {
            self.store
                .workflowSecondsRemaining(
                    &summary.sessionId,
                    &summary.id,
                    job.preview.job.timeoutSeconds,
                )
                .await?;
            let entry = self.registered(&job.preview.job.kind, &job.preview.job.input)?;
            if entry
                .executor
                .prepare(&context, &job.preview.job.input)
                .await?
                != job.preview.job
            {
                return Err(Fault::new(
                    "workflow.planChanged",
                    "Approved workflow dependencies changed",
                ));
            }
            Ok(())
        }
        .await;
        match checked {
            Ok(()) => {}
            // A storage fault decides nothing about the wait: it stays parked.
            Err(error) if crate::supervision::storageFault(&error) => return Err(error),
            Err(error) => {
                self.store
                    .finishJob(
                        &summary.sessionId,
                        &summary.id,
                        JobState::Failed,
                        None,
                        Some(&error),
                    )
                    .await?;
                return Ok(());
            }
        }
        match self
            .store
            .queueWorkflowWakeup(&summary.sessionId, &summary.id)
            .await
        {
            Ok(queued) => self.schedule(context, queued).await,
            Err(error) if error.code == "workflow.wakeupState" => {}
            Err(error) => return Err(error),
        }
        Ok(())
    }
    pub fn new(
        store: Store,
        config: JobConfig,
        executors: Vec<Arc<dyn JobExecutor>>,
    ) -> Result<Arc<Self>> {
        config.validate()?;
        let mut registry = BTreeMap::new();
        for executor in executors {
            let spec = executor.specification();
            if spec.kind.is_empty()
                || spec.kind.len() > 128
                || spec.implementationDigest.is_empty()
                || spec.implementationDigest.len() > 256
            {
                return Err(Fault::new("job.executor", "Invalid executor identity"));
            }
            let validator = jsonschema::validator_for(&spec.inputSchema)
                .map_err(|error| Fault::new("job.executorSchema", error.to_string()))?;
            if registry
                .insert(
                    spec.kind,
                    Registered {
                        executor,
                        validator,
                    },
                )
                .is_some()
            {
                return Err(Fault::new("job.executorDuplicate", "Duplicate job kind"));
            }
        }
        if registry.is_empty() {
            return Err(Fault::new(
                "job.executorMissing",
                "Jobs require at least one executor",
            ));
        }
        Ok(Arc::new(Self {
            store,
            admission: Admission::new(config.limits()),
            config,
            registry,
            controls: Mutex::new(BTreeMap::new()),
            gate: Mutex::new(()),
            tasks: TaskTracker::new(),
            shutdown: CancellationToken::new(),
        }))
    }
    fn registered(&self, kind: &str, input: &Value) -> Result<&Registered> {
        let entry = self
            .registry
            .get(kind)
            .ok_or_else(|| Fault::new("job.kind", "Job kind is not registered"))?;
        if armillaryCore::stableJson::toVec(input).expect("JSON").len()
            > crate::limits::JOB_INPUT_BYTES
        {
            return Err(Fault::new(
                "job.inputLimit",
                format!(
                    "Job input exceeds {}",
                    armillaryCore::limits::byteSize(crate::limits::JOB_INPUT_BYTES)
                ),
            ));
        }
        entry
            .validator
            .validate(input)
            .map_err(|error| Fault::new("job.input", error.to_string()))?;
        Ok(entry)
    }
    pub async fn prepare(
        &self,
        context: &SessionContext,
        request: &JobSubmitRequest,
    ) -> Result<ToolPreview> {
        let entry = self.registered(&request.kind, &request.input)?;
        let plan = entry.executor.prepare(context, &request.input).await?;
        let spec = entry.executor.specification();
        if plan.kind != request.kind
            || plan.input != request.input
            || plan.executorDigest != spec.implementationDigest
        {
            return Err(Fault::new(
                "job.plan",
                "Executor returned a different identity or input",
            ));
        }
        let preview = jobPreview(plan);
        armillaryCore::validatePreview(&preview)?;
        Ok(preview)
    }
    pub async fn submit(
        self: &Arc<Self>,
        context: &SessionContext,
        call: &ToolCall,
        preview: &ToolPreview,
    ) -> Result<ToolResult> {
        let manager = self.clone();
        let context = context.clone();
        let call = call.clone();
        let preview = preview.clone();
        self.tasks
            .spawn(async move { manager.submitOwned(&context, &call, &preview).await })
            .await
            .map_err(|error| Fault::new("job.acceptanceTask", error.to_string()))?
    }
    async fn submitOwned(
        self: &Arc<Self>,
        context: &SessionContext,
        call: &ToolCall,
        preview: &ToolPreview,
    ) -> Result<ToolResult> {
        let _gate = self.gate.lock().await;
        if self.shutdown.is_cancelled() || context.control.cancel.is_cancelled() {
            return Err(Fault::new("job.stopping", "Job owner is stopping"));
        }
        let request: JobSubmitRequest = serde_json::from_value(call.arguments.clone())
            .map_err(|error| Fault::new("job.input", error.to_string()))?;
        let ToolPreview::Job(prepared) = preview else {
            return Err(Fault::new(
                "job.preview",
                "StartJob requires an approved job preview",
            ));
        };
        armillaryCore::validatePreview(preview)?;
        let entry = self.registered(&request.kind, &request.input)?;
        if prepared.job.kind != request.kind
            || prepared.job.input != request.input
            || prepared.job.executorDigest != entry.executor.specification().implementationDigest
        {
            return Err(Fault::new(
                "job.previewChanged",
                "Job identity differs from approved input",
            ));
        }
        let (job, result, accepted) = self
            .store
            .acceptJob(context, call, prepared, self.config.maxActivePerSession)
            .await?;
        if accepted {
            self.schedule(context.clone(), job).await;
        }
        Ok(result)
    }
    async fn schedule(self: &Arc<Self>, mut context: SessionContext, job: JobView) {
        let control = Arc::new(Control::default());
        self.controls
            .lock()
            .await
            .insert(job.summary.id.clone(), control.clone());
        context.control = control;
        let worker = self.clone();
        let manager = self.clone();
        let (ownedContext, ownedJob) = (context.clone(), job.clone());
        crate::supervision::supervise(
            &self.tasks,
            async move { worker.execute(&ownedContext, &ownedJob).await },
            move |exit| async move {
                manager
                    .settleJob(&context, &job, exit.and_then(|result| result))
                    .await;
            },
        );
    }
    /// The Job task has ended. An execution that ended without recording its own
    /// outcome, by fault, deadline or panic, is settled here before the Job
    /// releases its control.
    async fn settleJob(&self, context: &SessionContext, job: &JobView, result: Result<()>) {
        let id = &job.summary.id;
        if let Err(error) = result {
            let workflow = job.summary.kind == "escapement";
            if workflow
                && let Err(storage) =
                    crate::workflows::interruptRunningSteps(&self.store, &context.sessionId, id)
                        .await
            {
                eprintln!("Workflow {id} steps could not be settled: {}", storage.code);
            }
            let state = if job.preview.job.sideEffect == SideEffect::Reconcile && !workflow {
                JobState::ReconcileRequired
            } else {
                JobState::Interrupted
            };
            if let Err(storage) = self
                .store
                .finishJob(&context.sessionId, id, state, None, Some(&error))
                .await
            {
                eprintln!("Job {id} could not be settled: {}", storage.code);
            }
        }
        self.controls.lock().await.remove(id);
        crate::supervision::settled(
            "Settling the Session",
            self.store.settleSession(&context.sessionId).await,
        );
    }
    pub async fn resume(self: &Arc<Self>, session: &str, id: &str) -> Result<JobView> {
        let _gate = self.gate.lock().await;
        if self.shutdown.is_cancelled() {
            return Err(Fault::new(
                "workflow.busy",
                "Workflow owner is stopping or already executing",
            ));
        }
        let job = self.store.job(session, id).await?;
        if job.summary.kind != "escapement"
            || !matches!(job.summary.state, JobState::Interrupted | JobState::Failed)
            || job.summary.cancelRequested
        {
            return Err(Fault::new(
                "workflow.resumeState",
                "Only uncancelled interrupted or failed workflows can resume",
            ));
        }
        let view = self.store.session(session).await?;
        let context = SessionContext {
            worktreeId: view.worktree.as_ref().map(|worktree| worktree.id.clone()),
            modelTools: Default::default(),
            gatewaySelection: None,
            modelControls: None,
            sessionId: session.into(),
            runId: job.summary.runId.clone(),
            workspaceId: view.workspaceId,
            snapshot: self.store.runSnapshot(&job.summary.runId).await?,
            control: Arc::new(Control::default()),
        };
        let entry = self.registered(&job.preview.job.kind, &job.preview.job.input)?;
        if entry
            .executor
            .prepare(&context, &job.preview.job.input)
            .await?
            != job.preview.job
        {
            return Err(Fault::new(
                "workflow.planChanged",
                "Approved workflow dependencies changed",
            ));
        }
        self.store
            .workflowSecondsRemaining(session, id, job.preview.job.timeoutSeconds)
            .await?;
        let limits: BTreeMap<String, u64> = job
            .preview
            .job
            .prepared
            .pointer("/composition/stepLimits")
            .ok_or_else(|| Fault::new("workflow.plan", "Prepared plan has no step limits"))
            .and_then(|value| {
                serde_json::from_value(value.clone())
                    .map_err(|error| Fault::new("workflow.plan", error.to_string()))
            })?;
        for (path, step) in crate::workflows::latestSteps(&self.store, session, id).await? {
            let limit = limits
                .get(&path)
                .ok_or_else(|| Fault::new("workflow.checkpoint", "Unknown checkpoint path"))?;
            if !matches!(
                step.state,
                WorkflowStepState::Completed
                    | WorkflowStepState::Skipped
                    | WorkflowStepState::Waiting
            ) && step.attempt >= *limit
            {
                return Err(
                    Fault::new("workflow.attempts", "Step attempt budget exhausted")
                        .param("node", path),
                );
            }
        }
        // Durable state/attempt errors take precedence over the brief supervisor
        // cleanup interval after a result commits. Never schedule while it still owns a control.
        if self.controls.lock().await.contains_key(id) {
            return Err(Fault::new("workflow.busy", "Workflow is already executing"));
        }
        let queued = self
            .store
            .queueWorkflowResume(session, id, self.config.maxActivePerSession)
            .await?;
        self.schedule(context, queued.clone()).await;
        Ok(queued)
    }
    /// A recovered Job is admitted before queued ones; it waits only while a
    /// foreground tool holds its workspace, and at most until its deadline.
    async fn recoverGrant(&self, request: &admission::Request, seconds: u64) -> Result<Grant> {
        let wait = async {
            loop {
                if let Some(grant) = self.admission.recover(request)? {
                    return Ok(grant);
                }
                tokio::select! {
                    _ = tokio::time::sleep(ADMISSION_RETRY) => {}
                    _ = self.shutdown.cancelled() => {
                        return Err(Fault::new("job.stopping", "Scheduler closed"));
                    }
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(seconds), wait)
            .await
            .map_err(|_| {
                Fault::new(
                    "job.timeout",
                    "Recovered execution could not obtain its workspace before its deadline",
                )
            })?
    }
    /// Publishes why a queued Job waits when the reason changed; `since` is the
    /// time this reason was first seen.
    async fn report(
        &self,
        session: &str,
        id: &str,
        wait: admission::Wait,
        reported: &mut Option<JobAdmission>,
    ) -> Result<()> {
        if reported.as_ref().is_some_and(|last| {
            last.waitingFor == wait.waitingFor
                && last.holder == wait.holder
                && last.holderJobId == wait.holderJobId
        }) {
            return Ok(());
        }
        let reason = JobAdmission {
            waitingFor: wait.waitingFor,
            since: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            holder: wait.holder,
            holderJobId: wait.holderJobId,
        };
        self.store
            .setJobAdmission(session, id, Some(&reason))
            .await?;
        *reported = Some(reason);
        Ok(())
    }
    async fn execute(&self, context: &SessionContext, job: &JobView) -> Result<()> {
        let id = &job.summary.id;
        // Whether a queued Job may start is read from its Session, its Run (whose
        // transitions append Session events) and its own record. Subscribed
        // before the first read: a change in between completes the wait.
        let mut ownerChanges = self
            .store
            .subscribe(Topic::Session(context.sessionId.clone()))
            .await?;
        let mut jobChanges = self.store.subscribe(Topic::Jobs).await?;
        let binding = self.store.jobBinding(&context.sessionId, id).await?;
        let recovering = binding.is_some();
        let entry = self.registered(&job.preview.job.kind, &job.preview.job.input)?;
        let request = admission::Request {
            job: id.clone(),
            session: context.sessionId.clone(),
            principal: self.store.sessionPrincipal(&context.sessionId).await?,
            workspace: entry.executor.workspaceGate(context)?,
        };
        let _grant = if recovering {
            self.recoverGrant(
                &request,
                executionSeconds(&job.preview.job, binding.as_ref()) + EXECUTOR_SETTLEMENT_SECONDS,
            )
            .await?
        } else {
            let mut ticket = self.admission.enqueue(&request);
            let mut admissionChanges = self.admission.subscribe();
            let mut reported: Option<JobAdmission> = None;
            loop {
                let mut retry = false;
                let hostStopping = self.shutdown.is_cancelled()
                    || context
                        .control
                        .stopping
                        .load(std::sync::atomic::Ordering::SeqCst);
                match queuedExit(
                    job.summary.kind == "escapement",
                    hostStopping,
                    context.control.cancel.is_cancelled(),
                ) {
                    Some(QueuedExit::Interrupt) => {
                        self.store
                            .finishJob(
                                &context.sessionId,
                                id,
                                JobState::Interrupted,
                                None,
                                Some(&Fault::new("workflow.interrupted", "Host is stopping")),
                            )
                            .await?;
                        return Ok(());
                    }
                    Some(QueuedExit::Cancel) => {
                        self.store.requestJobCancel(&context.sessionId, id).await?;
                        return Ok(());
                    }
                    None => {}
                }
                if self.store.job(&context.sessionId, id).await?.summary.state != JobState::Queued {
                    return Ok(());
                }
                let owner = self.store.session(&context.sessionId).await?;
                let run = self.store.run(&context.runId).await?;
                if matches!(owner.state, SessionState::Closing | SessionState::Closed)
                    || !(matches!(
                        run.state,
                        RunState::Running | RunState::AwaitingPermission | RunState::Completed
                    ) || (job.summary.kind == "escapement"
                        && run.state == RunState::Interrupted))
                {
                    self.store.requestJobCancel(&context.sessionId, id).await?;
                    return Ok(());
                }
                if owner.state == SessionState::Active {
                    match self.admission.attempt(&ticket, &request)? {
                        Decision::Granted(grant) => {
                            if self.store.startJob(&context.sessionId, id).await? {
                                break grant;
                            }
                            drop(grant);
                            ticket = self.admission.enqueue(&request);
                        }
                        Decision::Waiting(wait) => {
                            retry = wait.retry;
                            self.report(&context.sessionId, id, wait, &mut reported)
                                .await?;
                        }
                    }
                }
                tokio::select! {
                    _ = ownerChanges.changed() => {}
                    _ = jobChanges.changed() => {}
                    _ = admissionChanges.changed() => {}
                    _ = tokio::time::sleep(ADMISSION_RETRY), if retry => {}
                    _ = context.control.cancel.cancelled() => {}
                    _ = self.shutdown.cancelled() => {}
                }
            }
        };
        drop((ownerChanges, jobChanges));
        let output = Arc::new(Recorder {
            store: self.store.clone(),
            session: context.sessionId.clone(),
            id: id.clone(),
        });
        // Adapters must respond to cancellation and enforce the approved deadline. The
        // supervisor also bounds arbitrary executors; dropping their future never means
        // rollback, and the settlement of this task records what the drop left behind.
        let mut jobContext = armillaryCore::JobContext {
            session: context.clone(),
            jobId: id.clone(),
            callId: job.summary.callId.clone(),
            binding,
            recovering,
        };
        if !recovering
            && let Some(binding) = entry.executor.bind(&jobContext, &job.preview.job).await?
        {
            self.store.bindJob(&context.sessionId, id, &binding).await?;
            jobContext.binding = Some(binding);
        }
        let seconds = executionSeconds(&job.preview.job, jobContext.binding.as_ref());
        if recovering {
            let owner = self.store.session(&context.sessionId).await?;
            let run = self.store.run(&context.runId).await?;
            if job.summary.cancelRequested
                || matches!(owner.state, SessionState::Closing | SessionState::Closed)
                || matches!(run.state, RunState::Failed | RunState::Cancelled)
            {
                context.control.cancel.cancel();
            }
        }
        let result = tokio::time::timeout(
            Duration::from_secs(seconds + EXECUTOR_SETTLEMENT_SECONDS),
            entry
                .executor
                .execute(&jobContext, &job.preview.job, output),
        )
        .await
        .map_err(|_| {
            Fault::new(
                "job.timeout",
                "Job executor did not settle within its deadline",
            )
        })?;
        match result {
            Err(error)
                if error.code == "workflow.waiting"
                    && job.summary.kind == "escapement"
                    && !context.control.cancel.is_cancelled() =>
            {
                self.store.parkWorkflow(&context.sessionId, id).await?;
            }
            Ok(outcome) => {
                let state = if outcome.isError {
                    if context.control.cancel.is_cancelled()
                        && (outcome.receipt.is_none()
                            || outcome.content["error"]["code"] == "run.cancelled")
                    {
                        JobState::Cancelled
                    } else {
                        JobState::Failed
                    }
                } else {
                    JobState::Completed
                };
                self.store
                    .finishJob(&context.sessionId, id, state, Some(&outcome), None)
                    .await?;
            }
            Err(error) => {
                let state = if job.preview.job.sideEffect == SideEffect::Reconcile
                    && job.summary.kind != "escapement"
                {
                    JobState::ReconcileRequired
                } else if job.summary.kind == "escapement"
                    && context
                        .control
                        .stopping
                        .load(std::sync::atomic::Ordering::SeqCst)
                {
                    JobState::Interrupted
                } else if context.control.cancel.is_cancelled() {
                    JobState::Cancelled
                } else {
                    JobState::Failed
                };
                self.store
                    .finishJob(&context.sessionId, id, state, None, Some(&error))
                    .await?;
            }
        }
        Ok(())
    }
    pub async fn cancel(&self, session: &str, id: &str) -> Result<JobView> {
        let job = self.store.requestJobCancel(session, id).await?;
        let control = self.controls.lock().await.get(id).cloned();
        if let Some(control) = control {
            control.cancel.cancel();
        } else if matches!(
            job.summary.state,
            JobState::Running | JobState::ReconcileRequired
        ) && self.store.jobBinding(session, id).await?.is_some()
        {
            self.stopBound(session, id).await?;
        }
        Ok(job)
    }
    pub async fn cancelOwned(&self, session: Option<&str>, run: Option<&str>) -> Result<()> {
        for job in self.store.activeJobs(session, run).await? {
            self.cancel(&job.sessionId, &job.id).await?;
        }
        for job in self.store.boundJobs().await? {
            if session.is_none_or(|session| session == job.sessionId)
                && run.is_none_or(|run| run == job.runId)
            {
                self.cancel(&job.sessionId, &job.id).await?;
            }
        }
        Ok(())
    }
    pub async fn stop(&self) {
        {
            let _gate = self.gate.lock().await;
            self.shutdown.cancel();
            self.tasks.close();
        }
        if let Ok(jobs) = self.store.activeJobs(None, None).await {
            for job in jobs {
                if job.kind == "escapement"
                    || self
                        .registry
                        .get(&job.kind)
                        .is_some_and(|entry| entry.executor.recoverable())
                {
                    if let Some(control) = self.controls.lock().await.get(&job.id) {
                        control.interrupt();
                    }
                } else {
                    crate::supervision::settled(
                        "Cancelling a Job at shutdown",
                        self.cancel(&job.sessionId, &job.id).await,
                    );
                }
            }
        }
        if tokio::time::timeout(Duration::from_secs(5), self.tasks.wait())
            .await
            .is_err()
        {
            eprintln!("Job shutdown deadline reached; startup will classify unfinished work");
        }
    }
    fn specifications(&self, snapshot: Option<&SessionSnapshot>) -> Vec<ToolSpec> {
        let specs: Vec<_> = self
            .registry
            .values()
            .filter_map(|entry| match snapshot {
                Some(snapshot) => entry.executor.specificationFor(snapshot),
                None => Some(entry.executor.specification()),
            })
            .collect();
        if specs.is_empty() {
            return vec![];
        }
        let entries = specs
            .iter()
            .map(|spec| (spec.kind.clone(), spec.inputSchema.clone()))
            .collect();
        let input = armillaryCore::unionTaggedInputSchema("kind", "input", &entries);
        // Capability-specific prose changes only Sessions that expose that executor.
        let mut config = self.config.clone();
        if !specs
            .iter()
            .any(|spec| matches!(spec.kind.as_str(), "capability" | "mediaRender"))
        {
            config.capabilityDescription = None;
        }
        if !specs.iter().any(|spec| spec.kind == "escapement") {
            config.workflowDescription = None;
        }
        let executors: Vec<_> = specs
            .iter()
            .map(|spec| json!({"kind":spec.kind,"digest":spec.implementationDigest}))
            .collect();
        let identity = json!({"version":"armillaryJobs","config":config,"executors":executors});
        let implementationDigest =
            digest(&armillaryCore::stableJson::toVec(&identity).expect("JSON"));
        let jobReference = json!({
            "type":"object",
            "properties":{"jobId":{"type":"string","minLength":1,"maxLength":128}},
            "required":["jobId"],
            "additionalProperties":false
        });
        let mut tools: Vec<_> = ["StartJob", "GetJob", "CancelJob"]
            .into_iter()
            .map(|name| {
                let start = name == "StartJob";
                let description = if start {
                    config
                        .workflowDescription
                        .as_ref()
                        .or(config.capabilityDescription.as_ref())
                        // StartJob is described by the workflow or capability text when one is configured.
                        .unwrap_or(&config.descriptions[name])
                } else {
                    &config.descriptions[name]
                };
                ToolSpec {
                    name: name.into(),
                    description: description.clone(),
                    inputSchema: if start {
                        input.clone()
                    } else {
                        jobReference.clone()
                    },
                    outputSchema: json!({"type":"object"}),
                    sideEffect: if name == "GetJob" {
                        SideEffect::None
                    } else {
                        SideEffect::Idempotent
                    },
                    implementationDigest: implementationDigest.clone(),
                    attributes: match name {
                        "StartJob" => armillaryCore::toolAttributes::alwaysApproved(
                            "job.start",
                            "permission.jobApproval",
                            armillaryProtocol::ToolScope::Main,
                        ),
                        "GetJob" => armillaryCore::toolAttributes::declared(
                            "job.get",
                            armillaryProtocol::ToolApprovalKind::Never,
                            armillaryProtocol::ToolScope::Main,
                        ),
                        _ => armillaryCore::toolAttributes::declared(
                            "job.cancel",
                            armillaryProtocol::ToolApprovalKind::Effect,
                            armillaryProtocol::ToolScope::Main,
                        ),
                    },
                }
            })
            .collect();
        if let Some(terminal) = &config.terminal {
            tools.push(
                self.interactionSpec(&terminal.interactionDescription, &implementationDigest),
            );
        }
        tools
    }
}
/// What ends the wait of a queued Job.
#[derive(Debug, PartialEq)]
enum QueuedExit {
    /// The Job stays resumable after the Host restarts.
    Interrupt,
    /// The Job is withdrawn for good.
    Cancel,
}
/// A stopping Host interrupts a queued workflow, whichever stop signal the
/// queue observes first; only its owner's cancellation withdraws it. Other
/// Jobs have no resume and are withdrawn in both cases.
fn queuedExit(workflow: bool, hostStopping: bool, cancelled: bool) -> Option<QueuedExit> {
    if workflow && hostStopping {
        Some(QueuedExit::Interrupt)
    } else if hostStopping || cancelled {
        Some(QueuedExit::Cancel)
    } else {
        None
    }
}
struct Recorder {
    store: Store,
    session: String,
    id: String,
}
#[async_trait]
impl JobOutput for Recorder {
    async fn append(&self, stream: &str, text: &str, truncated: bool) -> Result<()> {
        self.store
            .appendJobOutput(&self.session, &self.id, stream, text, truncated)
            .await
    }
}

pub(crate) struct JobTools {
    pub inner: Arc<capabilities::CapabilityTools>,
    pub jobs: Option<Arc<JobManager>>,
}
impl std::ops::Deref for JobTools {
    type Target = capabilities::CapabilityTools;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}
/// Whether a Recipe allows the tool that submits Jobs.
pub(crate) fn submissionAllowed(permissions: &PermissionPolicy) -> bool {
    permissions
        .allowedTools
        .iter()
        .any(|name| name == "StartJob")
}
#[async_trait]
impl ToolHost for JobTools {
    fn workflowSubmission(&self, id: &str, workflow: &WorkflowRunInput) -> Result<ToolCall> {
        Ok(ToolCall {
            id: id.into(),
            name: "StartJob".into(),
            arguments: json!({"kind":"escapement","input":{"workflow":workflow.workflow,"input":workflow.input}}),
        })
    }
    fn describe(&self) -> Vec<ToolSpec> {
        let mut tools = self.inner.describe();
        if let Some(jobs) = &self.jobs {
            tools.extend(jobs.specifications(None));
        }
        tools
    }
    fn describeFor(&self, snapshot: &SessionSnapshot) -> Vec<ToolSpec> {
        let mut tools = self.inner.describeFor(snapshot);
        if let Some(jobs) = &self.jobs {
            tools.extend(jobs.specifications(Some(snapshot)));
        }
        tools
    }
    fn validateFor(&self, context: &SessionContext, call: &ToolCall) -> Result<ToolSpec> {
        if let Some(jobs) = &self.jobs
            && let Some(spec) = jobs
                .specifications(Some(&context.snapshot))
                .into_iter()
                .find(|spec| spec.name == call.name)
        {
            self.inner
                .capabilities
                .validator(&spec.inputSchema)?
                .validate(&call.arguments)
                .map_err(|error| Fault::new("tool.invalidArguments", error.to_string()))?;
            return Ok(spec);
        }
        self.inner.validateFor(context, call)
    }
    fn validate(&self, call: &ToolCall) -> Result<ToolSpec> {
        if let Some(jobs) = &self.jobs
            && let Some(spec) = jobs
                .specifications(None)
                .into_iter()
                .find(|spec| spec.name == call.name)
        {
            self.inner
                .capabilities
                .schemas
                .compiled(&spec.inputSchema)
                .map_err(|error| Fault::new("tool.schema", error))?
                .validate(&call.arguments)
                .map_err(|error| Fault::new("tool.invalidArguments", error.to_string()))?;
            return Ok(spec);
        }
        self.inner.validate(call)
    }
    async fn prepare(
        &self,
        context: &SessionContext,
        call: &ToolCall,
    ) -> Result<Option<ToolPreview>> {
        if call.name == "InteractJob"
            && let Some(jobs) = &self.jobs
        {
            self.validateFor(context, call)?;
            let (id, request) = interactions::arguments(call)?;
            return jobs
                .prepareInteraction(&context.sessionId, &id, &request)
                .await
                .map(Some);
        }
        if call.name == "StartJob"
            && let Some(jobs) = &self.jobs
        {
            self.validateFor(context, call)?;
            let request = serde_json::from_value(call.arguments.clone())
                .map_err(|error| Fault::new("job.input", error.to_string()))?;
            return jobs.prepare(context, &request).await.map(Some);
        }
        self.inner.prepare(context, call).await
    }
    async fn invokePrepared(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        preview: Option<&ToolPreview>,
        events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if call.name == "InteractJob"
            && let Some(jobs) = &self.jobs
        {
            self.validateFor(context, call)?;
            let preview = preview.ok_or_else(|| {
                Fault::new("job.preview", "Interaction requires prepared approval")
            })?;
            return jobs.interactTool(context, call, preview).await;
        }
        if call.name == "StartJob"
            && let Some(jobs) = &self.jobs
        {
            self.validateFor(context, call)?;
            let preview = preview.ok_or_else(|| {
                Fault::new("job.preview", "StartJob requires an approved job preview")
            })?;
            return match jobs.submit(context, call, preview).await {
                Ok(result) => Ok(result),
                Err(error) => Ok(toolResult(call, Err(error))),
            };
        }
        if matches!(call.name.as_str(), "GetJob" | "CancelJob") && self.jobs.is_some() {
            if preview.is_some() {
                return Err(Fault::new(
                    "tool.invalidPreview",
                    "Job management does not accept a preview",
                ));
            }
            return self.invoke(context, call, events).await;
        }
        self.inner
            .invokePrepared(context, call, preview, events)
            .await
    }
    async fn invoke(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        events: &dyn EventSink,
    ) -> Result<ToolResult> {
        if let Some(jobs) = &self.jobs {
            if matches!(call.name.as_str(), "StartJob" | "InteractJob") {
                return Err(Fault::new(
                    "job.preview",
                    "StartJob requires prepared invocation",
                ));
            }
            if matches!(call.name.as_str(), "GetJob" | "CancelJob") {
                self.validateFor(context, call)?;
                let id = call.arguments["jobId"].as_str().expect("Validated ID");
                let result = if call.name == "GetJob" {
                    jobs.store.job(&context.sessionId, id).await
                } else {
                    jobs.cancel(&context.sessionId, id).await
                };
                let observation = if call.name == "GetJob"
                    && result
                        .as_ref()
                        .is_ok_and(|view| view.summary.state == JobState::Running)
                    && jobs
                        .store
                        .jobBinding(&context.sessionId, id)
                        .await?
                        .is_some()
                {
                    Some(match jobs.observe(&context.sessionId, id, "0").await {
                        Ok(observation) => {
                            json!({"text":observation.text,"truncated":observation.truncated})
                        }
                        Err(error) => json!({"error":error}),
                    })
                } else {
                    None
                };
                // A finished Job's images go with its result, so a model that reads images sees them.
                let images: Vec<_> = result
                    .as_ref()
                    .ok()
                    .and_then(|view| view.outcome.as_ref())
                    .map(|outcome| {
                        outcome
                            .artifacts
                            .iter()
                            .filter(|artifact| artifact.mediaType.starts_with("image/"))
                            .cloned()
                            .collect()
                    })
                    .unwrap_or_default();
                let mut finished = toolResult(call, result.map(|view| {
                    if view.summary.kind == "escapement" {
                        // Full step values belong to the user-facing Job view. Keep the
                        // model observation bounded; large capability output is an artifact.
                        let steps:Vec<_>=view.workflowSteps.as_ref().into_iter().flatten().map(|step|json!({"nodeId":step.nodeId,"stepPath":step.stepPath,"attempt":step.attempt,"state":step.state,"error":step.error})).collect();
                        json!({"summary":view.summary,"steps":steps,"outcome":view.outcome,"error":view.error})
                    } else {
                        let mut value = json!(view);
                        if let Some(observation) = observation { value["observation"] = observation; }
                        value
                    }
                }));
                finished.artifacts = images;
                return Ok(finished);
            }
        }
        self.inner.invoke(context, call, events).await
    }
}
fn toolResult(call: &ToolCall, result: Result<Value>) -> ToolResult {
    let isError = result.is_err();
    ToolResult {
        skill: None,
        callId: call.id.clone(),
        name: call.name.clone(),
        content: match result {
            Ok(value) => value,
            Err(error) => json!(error),
        },
        isError,
        artifacts: vec![],
        receipt: None,
    }
}

pub(crate) async fn assemble(
    config: &HostConfig,
    tools: &Arc<Tools>,
    store: &Store,
    capabilities: &Arc<Capabilities>,
    workflows: &Arc<workflows::Workflows>,
    transport: &Arc<HttpTransport>,
    comfy: &Arc<armillaryDrivers::comfyUi::ComfyUi>,
) -> Result<Option<Arc<JobManager>>> {
    let remoteExecutors = remoteJobs::configured(config, transport);
    let configExecution = config.execution.is_some();
    let configCapabilities = config.capabilityDescription.is_some();
    let terminalExecutor = terminalExecutor(config, tools.clone()).await?;
    config
        .jobs
        .clone()
        .map(|config| {
            let mut executors = remoteExecutors;
            if configExecution {
                executors.push(Arc::new(armillaryTools::CommandJobExecutor::new(
                    tools.clone(),
                )?));
            }
            if let Some(executor) = terminalExecutor {
                executors.push(Arc::new(executor));
            }
            if configCapabilities {
                executors.push(Arc::new(capabilityJobs::CapabilityJob(
                    capabilities.clone(),
                )));
                executors.push(Arc::new(renderJobs::RenderJob {
                    capabilities: capabilities.clone(),
                    driver: comfy.clone(),
                    store: store.clone(),
                }));
            }
            if config.workflowDescription.is_some() {
                executors.push(Arc::new(workflows::WorkflowJob(workflows.clone())));
            }
            JobManager::new(store.clone(), config, executors)
        })
        .transpose()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aStoppingHostInterruptsAQueuedWorkflowBeforeItsControlIsSignalled() {
        // Shutdown is visible to the queue before the control is interrupted.
        assert_eq!(queuedExit(true, true, false), Some(QueuedExit::Interrupt));
        assert_eq!(queuedExit(true, true, true), Some(QueuedExit::Interrupt));
        assert_eq!(queuedExit(true, false, true), Some(QueuedExit::Cancel));
        assert_eq!(queuedExit(false, true, false), Some(QueuedExit::Cancel));
        assert_eq!(queuedExit(false, false, true), Some(QueuedExit::Cancel));
        assert_eq!(queuedExit(true, false, false), None);
    }
}
