//! The controller freezes the node preview before approval and checkpoints before dispatch.
use crate::*;
use ArmillaryCore::{JobContext, JobExecutor, JobExecutorSpec, JobOutput};
use ArmillaryDrivers::ExecutionTransport::{ExecutionTransport, validOrigin};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

const QUERY_INTERVAL: Duration = Duration::from_secs(1);
const RENEW_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExecutionTargetConfig {
    pub nodeId: String,
    pub origin: String,
    pub secretRef: String,
    pub workspaces: BTreeMap<String, String>,
    pub programs: Vec<String>,
    #[serde(default)]
    pub interpreters: Vec<String>,
}
impl ExecutionTargetConfig {
    pub(crate) fn validate(&self, config: &HostConfig) -> bool {
        use crate::ExecutionNode::identifier;
        identifier(&self.nodeId)
            && validOrigin(&self.origin)
            && config.secrets.contains_key(&self.secretRef)
            && !self.workspaces.is_empty()
            && self
                .workspaces
                .iter()
                .all(|(local, remote)| config.workspaces.contains_key(local) && identifier(remote))
            && self
                .programs
                .iter()
                .chain(&self.interpreters)
                .all(|program| identifier(program))
            && self
                .interpreters
                .iter()
                .all(|program| !self.programs.contains(program))
    }
}

pub(crate) struct RemoteJob {
    transport: ExecutionTransport,
    targets: BTreeMap<String, ExecutionTargetConfig>,
    interpreter: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Prepared {
    target: ExecutionTargetConfig,
    draft: ExecutionDraft,
    preview: ExecutionPreparation,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Bound {
    ticket: ExecutionTicket,
    target: ExecutionTargetConfig,
}

fn identity() -> Fault {
    Fault::new(
        "execution.identity",
        "Remote execution identity differs from the approved Job",
    )
}

impl RemoteJob {
    pub(crate) fn new(
        transport: Arc<HttpTransport>,
        targets: &BTreeMap<String, ExecutionTargetConfig>,
        interpreter: bool,
    ) -> Self {
        Self {
            transport: ExecutionTransport(transport),
            targets: targets.clone(),
            interpreter,
        }
    }

    fn grants<'a>(&'a self, target: &'a ExecutionTargetConfig) -> &'a [String] {
        if self.interpreter {
            &target.interpreters
        } else {
            &target.programs
        }
    }

    fn current(
        &self,
        context: &SessionContext,
        input: &Value,
    ) -> Result<(ExecutionDraft, &ExecutionTargetConfig)> {
        ArmillaryProtocol::ValidateDocument("RemoteCommandInput", input)
            .map_err(|_| Fault::new("execution.input", "Invalid remote command input"))?;
        let command: RemoteCommandInput =
            serde_json::from_value(input.clone()).map_err(|_| identity())?;
        let target = self
            .targets
            .get(&command.target)
            .filter(|target| self.grants(target).contains(&command.program))
            .ok_or_else(|| Fault::new("execution.denied", "Target or program is not granted"))?;
        let workspace = target.workspaces.get(&context.workspaceId).ok_or_else(|| {
            Fault::new(
                "execution.denied",
                "Session workspace has no mapping on this target",
            )
        })?;
        if context.worktreeId.is_some() {
            return Err(Fault::new(
                "execution.denied",
                "A Session worktree has no remote workspace mapping",
            ));
        }
        Ok((
            ExecutionDraft {
                nodeId: target.nodeId.clone(),
                workspaceId: workspace.clone(),
                command,
            },
            target,
        ))
    }

    fn details(context: &JobContext) -> Result<Bound> {
        let bound = context.binding.as_ref().ok_or_else(identity)?;
        let data: Bound = serde_json::from_value(bound.value.clone()).map_err(|_| identity())?;
        if data.ticket.id != context.jobId || data.ticket.draft.nodeId != data.target.nodeId {
            return Err(identity());
        }
        Ok(data)
    }

    fn verify(data: &Bound, view: ExecutionView) -> Result<ExecutionView> {
        if view.id != data.ticket.id
            || view.nodeId != data.ticket.draft.nodeId
            || view.workspaceId != data.ticket.draft.workspaceId
            || view.previewDigest != data.ticket.previewDigest
        {
            return Err(identity());
        }
        Ok(view)
    }

    async fn get(&self, data: &Bound) -> Result<ExecutionView> {
        Self::verify(
            data,
            self.transport
                .get(&data.target.origin, &data.target.secretRef, &data.ticket.id)
                .await?,
        )
    }

    fn outcome(view: ExecutionView) -> Result<JobOutcome> {
        match view.state {
            ExecutionState::Completed | ExecutionState::Failed => view
                .outcome
                .filter(|outcome| outcome.artifacts.is_empty() && outcome.receipt.is_none())
                .ok_or_else(identity),
            ExecutionState::Cancelled => Ok(failure("run.cancelled")),
            ExecutionState::Expired => Ok(failure("execution.expired")),
            _ => Err(Fault::new(
                "execution.unresolved",
                "Node could not confirm the execution outcome",
            )),
        }
    }

    async fn wait(
        &self,
        context: &JobContext,
        data: &Bound,
        output: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        let mut lastState = None;
        let mut renewAt = tokio::time::Instant::now();
        let mut stopSent = false;
        loop {
            if context
                .control
                .stopping
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                return Err(Fault::new(
                    "execution.interrupted",
                    "Controller stopped while observing execution",
                ));
            }
            if context.control.cancel.is_cancelled() && !stopSent {
                if let Ok(view) = self
                    .transport
                    .cancel(&data.target.origin, &data.target.secretRef, &data.ticket.id)
                    .await
                {
                    Self::verify(data, view)?;
                    stopSent = true;
                }
            } else if !context.control.cancel.is_cancelled()
                && tokio::time::Instant::now() >= renewAt
            {
                if let Ok(view) = self
                    .transport
                    .renew(&data.target.origin, &data.target.secretRef, &data.ticket.id)
                    .await
                {
                    Self::verify(data, view)?;
                }
                renewAt = tokio::time::Instant::now() + RENEW_INTERVAL;
            }
            match self.get(data).await {
                Ok(view) => {
                    if lastState.as_ref() != Some(&view.state) {
                        output
                            .append(
                                "stdout",
                                &format!("{} {:?}", view.nodeId, view.state),
                                false,
                            )
                            .await?;
                        lastState = Some(view.state.clone());
                    }
                    if !crate::ExecutionNode::active(&view.state) {
                        return Self::outcome(view);
                    }
                }
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "execution.unavailable" | "execution.notFound" | "execution.response"
                    ) =>
                {
                    // A known identity can be queried again. Admission is never re-sent.
                }
                Err(error) => return Err(error),
            }
            tokio::time::sleep(QUERY_INTERVAL).await;
        }
    }
}

fn failure(code: &str) -> JobOutcome {
    JobOutcome {
        content: json!({"code": code}),
        isError: true,
        artifacts: vec![],
        receipt: None,
    }
}

#[async_trait]
impl JobExecutor for RemoteJob {
    fn specification(&self) -> JobExecutorSpec {
        let kind = if self.interpreter {
            "remoteInterpreter"
        } else {
            "remoteCommand"
        };
        let schema =
            serde_json::from_str::<Value>(ArmillaryProtocol::ProtocolSchema).expect("Protocol schemas");
        let mut inputSchema = schema["$defs"]["RemoteCommandInput"].clone();
        inputSchema["properties"]["target"]["enum"] = json!(
            self.targets
                .iter()
                .filter(|(_, target)| !self.grants(target).is_empty())
                .map(|(id, _)| id)
                .collect::<Vec<_>>()
        );
        JobExecutorSpec {
            kind: kind.into(),
            inputSchema,
            implementationDigest: ArmillaryCore::digest(kind.as_bytes()),
        }
    }

    async fn prepare(&self, context: &SessionContext, input: &Value) -> Result<JobPlan> {
        let (draft, target) = self.current(context, input)?;
        crate::ExecutionNode::checked("ExecutionDraft", &draft)?;
        let preview = self
            .transport
            .prepare(&target.origin, &target.secretRef, &draft)
            .await?;
        let command = &preview.preview.command;
        let cwdMatches = match draft.command.cwd.as_deref() {
            Some(cwd) => command.cwd == cwd,
            None => command.cwd == ".",
        };
        if preview.nodeId != draft.nodeId
            || command.workspaceId != draft.workspaceId
            || command.programId != draft.command.program
            || command.arguments != draft.command.arguments
            || !cwdMatches
            || draft
                .command
                .timeoutSeconds
                .is_some_and(|timeout| timeout != command.timeoutSeconds)
        {
            return Err(identity());
        }
        ArmillaryCore::validatePreview(&ToolPreview::Command(preview.preview.clone()))?;
        let specification = self.specification();
        Ok(JobPlan {
            kind: specification.kind,
            executorDigest: specification.implementationDigest,
            sideEffect: SideEffect::Reconcile,
            input: input.clone(),
            timeoutSeconds: command.timeoutSeconds,
            outputLimitBytes: command.outputLimitBytes,
            prepared: json!(Prepared {
                target: target.clone(),
                draft,
                preview
            }),
        })
    }

    fn recoverable(&self) -> bool {
        true
    }

    async fn bind(&self, context: &JobContext, plan: &JobPlan) -> Result<Option<JobBinding>> {
        let approved: Prepared =
            serde_json::from_value(plan.prepared.clone()).map_err(|_| identity())?;
        let (draft, target) = self.current(context, &plan.input)?;
        if draft != approved.draft || target != &approved.target {
            return Err(identity());
        }
        let ticket = ExecutionTicket {
            id: context.jobId.clone(),
            draft,
            previewDigest: approved.preview.preview.digest,
        };
        Ok(Some(JobBinding {
            executorDigest: plan.executorDigest.clone(),
            expiresAt: crate::ExecutionNode::now() + plan.timeoutSeconds * 1000,
            value: json!(Bound {
                ticket,
                target: target.clone()
            }),
        }))
    }

    async fn observe(&self, context: &JobContext, _after: &str) -> Result<JobObservation> {
        let view = self.get(&Self::details(context)?).await?;
        Ok(JobObservation {
            text: format!("{:?}", view.state),
            value: json!({"id":view.id,"nodeId":view.nodeId,"state":view.state}),
            truncated: false,
        })
    }

    async fn stop(&self, context: &JobContext) -> Result<()> {
        let data = Self::details(context)?;
        Self::verify(
            &data,
            self.transport
                .cancel(&data.target.origin, &data.target.secretRef, &data.ticket.id)
                .await?,
        )?;
        Ok(())
    }

    async fn execute(
        &self,
        context: &JobContext,
        _plan: &JobPlan,
        output: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        let data = Self::details(context)?;
        if !context.recovering {
            if context.control.cancel.is_cancelled() {
                return Ok(failure("run.cancelled"));
            }
            match self
                .transport
                .submit(&data.target.origin, &data.target.secretRef, &data.ticket)
                .await
            {
                Ok(_) => {}
                Err(error) if error.code == "execution.rejected" => {
                    return Ok(failure(&error.code));
                }
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "execution.unavailable" | "execution.response"
                    ) => {}
                Err(error) => return Err(error),
            }
        }
        self.wait(context, &data, output).await
    }
}

pub(crate) fn configured(
    config: &HostConfig,
    transport: &Arc<HttpTransport>,
) -> Vec<Arc<dyn JobExecutor>> {
    let mut executors: Vec<Arc<dyn JobExecutor>> = vec![];
    let targets = &config.executionTargets;
    if targets.values().any(|target| !target.programs.is_empty()) {
        executors.push(Arc::new(RemoteJob::new(transport.clone(), targets, false)));
    }
    if targets
        .values()
        .any(|target| !target.interpreters.is_empty())
    {
        executors.push(Arc::new(RemoteJob::new(transport.clone(), targets, true)));
    }
    executors
}
