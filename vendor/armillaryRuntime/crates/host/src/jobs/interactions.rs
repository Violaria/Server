use super::*;
use armillaryCore::JobContext;

enum Origin<'a> {
    Operator(&'a str),
    Tool(&'a SessionContext, &'a ToolCall),
}

async fn bounded<T>(future: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    tokio::time::timeout(
        Duration::from_millis(LIMIT_JOB_CONTROL_MILLISECONDS),
        future,
    )
    .await
    .map_err(|_| {
        Fault::new(
            "job.interactionUnknown",
            "Executor control did not reply within its deadline",
        )
    })?
}

pub(super) fn arguments(call: &ToolCall) -> Result<(String, JobInteractionRequest)> {
    let id = call.arguments["jobId"]
        .as_str()
        .ok_or_else(|| Fault::new("job.input", "Expected Job ID"))?;
    let request = serde_json::from_value(call.arguments["request"].clone())
        .map_err(|error| Fault::new("job.input", error.to_string()))?;
    Ok((id.into(), request))
}

impl JobManager {
    pub(super) async fn stopBound(&self, session: &str, id: &str) -> Result<()> {
        let (job, context) = self.boundContext(session, id).await?;
        bounded(
            self.registered(&job.preview.job.kind, &job.preview.job.input)?
                .executor
                .stop(&context),
        )
        .await
    }
    async fn boundContext(&self, session: &str, id: &str) -> Result<(JobView, JobContext)> {
        let job = self.store.job(session, id).await?;
        let owner = self.store.session(session).await?;
        let context = JobContext {
            session: SessionContext {
                worktreeId: owner.worktree.as_ref().map(|worktree| worktree.id.clone()),
                sessionId: session.into(),
                runId: job.summary.runId.clone(),
                workspaceId: owner.workspaceId,
                snapshot: self.store.runSnapshot(&job.summary.runId).await?,
                control: Arc::new(Control::default()),
                modelTools: Default::default(),
                gatewaySelection: None,
                modelControls: None,
            },
            jobId: id.into(),
            callId: job.summary.callId.clone(),
            binding: self.store.jobBinding(session, id).await?,
            recovering: true,
        };
        Ok((job, context))
    }

    pub async fn recoverBindings(self: &Arc<Self>) -> Result<()> {
        for summary in self.store.boundJobs().await? {
            let (job, context) = self.boundContext(&summary.sessionId, &summary.id).await?;
            let checked = async {
                let entry = self.registered(&job.preview.job.kind, &job.preview.job.input)?;
                if !entry.executor.recoverable()
                    || entry.executor.specification().implementationDigest
                        != job.preview.job.executorDigest
                {
                    return Err(Fault::new(
                        "job.adoption",
                        "Recorded executor cannot adopt this execution",
                    ));
                }
                bounded(entry.executor.observe(&context, "0")).await?;
                Ok(())
            }
            .await;
            if let Err(error) = checked {
                eprintln!(
                    "Job {} remains unresolved during adoption: {}",
                    summary.id, error.code
                );
                continue;
            }
            let job = self.store.adoptJob(&summary.sessionId, &summary.id).await?;
            self.schedule(context.session, job).await;
        }
        Ok(())
    }

    pub async fn observe(&self, session: &str, id: &str, after: &str) -> Result<JobObservation> {
        let (job, context) = self.boundContext(session, id).await?;
        let entry = self.registered(&job.preview.job.kind, &job.preview.job.input)?;
        let observation = bounded(entry.executor.observe(&context, after)).await?;
        validate("JobObservation", &json!(observation))
            .map_err(|error| Fault::new("job.observation", error))?;
        if serde_json::to_vec(&observation)
            .map_err(|error| Fault::new("job.observation", error.to_string()))?
            .len()
            > LIMIT_JOB_OBSERVATION_BYTES as usize
        {
            return Err(Fault::new(
                "job.observation",
                "Observation exceeds its limit",
            ));
        }
        Ok(observation)
    }

    pub async fn prepareInteraction(
        &self,
        session: &str,
        id: &str,
        request: &JobInteractionRequest,
    ) -> Result<ToolPreview> {
        validate("JobInteractionRequest", &json!(request))
            .map_err(|error| Fault::new("job.input", error))?;
        if serde_json::to_vec(request)
            .map_err(|error| Fault::new("job.input", error.to_string()))?
            .len()
            > LIMIT_JOB_INTERACTION_BYTES as usize
        {
            return Err(Fault::new("job.input", "Interaction exceeds its limit"));
        }
        let (job, context) = self.boundContext(session, id).await?;
        let entry = self.registered(&job.preview.job.kind, &job.preview.job.input)?;
        entry.executor.validateInteraction(&request.operation)?;
        let binding = context
            .binding
            .ok_or_else(|| Fault::new("job.bindingMissing", "Job has no execution binding"))?;
        let plan = JobInteractionPlan {
            jobId: id.into(),
            bindingDigest: digest(
                &armillaryCore::stableJson::toVec(&json!(binding)).expect("JSON"),
            ),
            request: request.clone(),
        };
        Ok(ToolPreview::JobInteraction(JobInteractionToolPreview {
            kind: "jobInteraction".into(),
            digest: digest(&armillaryCore::stableJson::toVec(&json!(plan)).expect("JSON")),
            jobInteraction: plan,
        }))
    }

    pub async fn interactPrepared(
        &self,
        session: &str,
        id: &str,
        actor: &str,
        request: &JobInteractionRequest,
        preview: &ToolPreview,
    ) -> Result<JobInteractionReceipt> {
        self.interactOrigin(session, id, request, preview, Origin::Operator(actor))
            .await
    }

    pub(super) async fn interactTool(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        preview: &ToolPreview,
    ) -> Result<ToolResult> {
        if context.control.cancel.is_cancelled() {
            return Err(Fault::cancelled());
        }
        let (id, request) = arguments(call)?;
        let direct = ExecutionActor::Run(RunActor {
            kind: "run".into(),
            runId: context.runId.clone(),
            callId: call.id.clone(),
        });
        let receipt = armillaryStore::withCommandActor(
            direct,
            self.interactOrigin(
                &context.sessionId,
                &id,
                &request,
                preview,
                Origin::Tool(context, call),
            ),
        )
        .await?;
        Ok(armillaryCore::jobInteractionResult(call, receipt))
    }

    async fn interactOrigin(
        &self,
        session: &str,
        id: &str,
        request: &JobInteractionRequest,
        preview: &ToolPreview,
        origin: Origin<'_>,
    ) -> Result<JobInteractionReceipt> {
        if self.shutdown.is_cancelled() {
            return Err(Fault::new("job.stopping", "Job owner is stopping"));
        }
        let (actor, tool) = match origin {
            Origin::Operator(actor) => (actor.to_owned(), None),
            Origin::Tool(context, call) => (
                format!("run:{}:{}", context.runId, call.id),
                Some((context, call)),
            ),
        };
        armillaryCore::validatePreview(preview)?;
        if &self.prepareInteraction(session, id, request).await? != preview {
            return Err(Fault::new(
                "job.previewChanged",
                "Interaction differs from approved intent",
            ));
        }
        let ToolPreview::JobInteraction(prepared) = preview else {
            return Err(Fault::new("job.preview", "Expected interaction preview"));
        };
        if let Some(receipt) = self
            .store
            .beginJobInteraction(session, &actor, prepared)
            .await?
        {
            return Ok(receipt);
        }
        let (job, context) = self.boundContext(session, id).await?;
        let entry = self.registered(&job.preview.job.kind, &job.preview.job.input)?;
        let value = bounded(entry.executor.interact(&context, request)).await?;
        let receipt = JobInteractionReceipt {
            preview: preview.clone(),
            value,
        };
        self.store
            .finishJobInteraction(&actor, &receipt, tool)
            .await?;
        Ok(receipt)
    }

    pub(super) fn interactionSpec(
        &self,
        description: &str,
        implementationDigest: &str,
    ) -> ToolSpec {
        let schema: Value =
            serde_json::from_str(armillaryProtocol::SCHEMA).expect("Protocol schema");
        ToolSpec {
            name: "InteractJob".into(),
            description: description.into(),
            inputSchema: json!({"type":"object","properties":{"jobId":{"type":"string","minLength":1,"maxLength":128},"request":schema["$defs"]["JobInteractionRequest"]},"required":["jobId","request"],"additionalProperties":false}),
            outputSchema: json!({"type":"object"}),
            sideEffect: SideEffect::Reconcile,
            implementationDigest: implementationDigest.into(),
            attributes: armillaryCore::toolAttributes::alwaysApproved(
                "job.interact",
                "permission.jobApproval",
                ToolScope::Main,
            ),
        }
    }
}
