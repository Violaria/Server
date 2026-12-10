//! First adapter for the generic job port; it shares Exec's approval and isolation code.
use super::*;
use ArmillaryCore::{JobExecutor, JobExecutorSpec, JobOutput};
use ArmillaryProtocol::{JobOutcome, JobPlan};

pub struct CommandJobExecutor {
    tools: Arc<Tools>,
}
impl CommandJobExecutor {
    pub fn new(tools: Arc<Tools>) -> Result<Self> {
        if tools.execution.is_none() {
            return Err(Fault::new(
                "job.executorMissing",
                "command requires configured execution",
            ));
        }
        Ok(Self { tools })
    }
    fn call(input: &Value) -> ToolCall {
        ToolCall {
            id: "jobCommand".into(),
            name: "Exec".into(),
            arguments: input.clone(),
        }
    }
}
#[async_trait]
impl JobExecutor for CommandJobExecutor {
    fn workspaceGate(
        &self,
        context: &SessionContext,
    ) -> Result<Option<Arc<dyn ArmillaryCore::WorkspaceGate>>> {
        self.tools.jobWorkspace(context)
    }
    fn specification(&self) -> JobExecutorSpec {
        let spec = self
            .tools
            .execution
            .as_ref()
            .expect("Configured execution")
            .describe();
        JobExecutorSpec {
            kind: "command".into(),
            inputSchema: spec.inputSchema,
            implementationDigest: spec.implementationDigest,
        }
    }
    async fn prepare(&self, context: &SessionContext, input: &Value) -> Result<JobPlan> {
        let prepared = self
            .tools
            .prepare(context, &Self::call(input))
            .await?
            .ok_or_else(|| Fault::new("job.preview", "Command preparation returned no preview"))?;
        let ToolPreview::Command(ref command) = prepared else {
            return Err(Fault::new("job.preview", "Expected command preview"));
        };
        Ok(JobPlan {
            kind: "command".into(),
            executorDigest: command.command.executorDigest.clone(),
            sideEffect: SideEffect::Reconcile,
            input: input.clone(),
            timeoutSeconds: command.command.timeoutSeconds,
            outputLimitBytes: command.command.outputLimitBytes,
            prepared: json!(prepared),
        })
    }
    async fn execute(
        &self,
        context: &ArmillaryCore::JobContext,
        plan: &JobPlan,
        output: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        let preview: ToolPreview = serde_json::from_value(plan.prepared.clone())
            .map_err(|error| Fault::new("job.preview", error.to_string()))?;
        ArmillaryCore::validatePreview(&preview)?;
        // The scheduler holds the workspace for this Job (`workspaceGate`).
        let workspace = &self.tools.workspace(context)?;
        if context.control.cancel.is_cancelled() {
            return Ok(cancelled());
        }
        let result = self
            .tools
            .execution
            .as_ref()
            .expect("Configured execution")
            .invokeWithOutput(
                workspace,
                context,
                &Self::call(&plan.input),
                &preview,
                Some(output),
            )
            .await?;
        Ok(JobOutcome {
            content: result.content,
            isError: result.isError,
            artifacts: result.artifacts,
            receipt: result.receipt,
        })
    }
}
fn cancelled() -> JobOutcome {
    JobOutcome {
        content: json!({"code":"run.cancelled","message":"Cancelled before command dispatch"}),
        isError: true,
        artifacts: vec![],
        receipt: None,
    }
}
