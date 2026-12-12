//! First adapter for the generic job port; it shares Exec's approval and isolation code.
use super::*;
use ArmillaryProtocol::{JobOutcome, JobPlan};
use ArmillaryServerPorts::{JobExecutor, JobExecutorSpec, JobOutput};

pub struct CommandJobExecutor {
    Tools: Arc<Tools>,
}
impl CommandJobExecutor {
    pub fn New(Tools: Arc<Tools>) -> Result<Self> {
        if Tools.Execution.is_none() {
            return Err(Fault::New(
                "Job.ExecutorMissing",
                "command requires configured execution",
            ));
        }
        Ok(Self { Tools })
    }
    fn Call(Input: &Value) -> ToolCall {
        ToolCall {
            Id: "JobCommand".into(),
            Name: "Exec".into(),
            Arguments: Input.clone(),
        }
    }
}
#[async_trait]
impl JobExecutor for CommandJobExecutor {
    fn WorkspaceGate(
        &self,
        Context: &SessionContext,
    ) -> Result<Option<Arc<dyn ArmillaryServerPorts::WorkspaceGate>>> {
        self.Tools.JobWorkspace(Context)
    }
    fn Specification(&self) -> JobExecutorSpec {
        let Spec = self
            .Tools
            .Execution
            .as_ref()
            .expect("Configured execution")
            .Describe();
        JobExecutorSpec {
            Kind: "Command".into(),
            InputSchema: Spec.InputSchema,
            ImplementationDigest: Spec.ImplementationDigest,
        }
    }
    /// A folder Session works on the operator's device, where Jobs do not run.
    fn SpecificationFor(
        &self,
        Snapshot: &ArmillaryProtocol::SessionSnapshot,
    ) -> Option<JobExecutorSpec> {
        Snapshot.Folder.is_none().then(|| self.Specification())
    }
    async fn Prepare(&self, Context: &SessionContext, Input: &Value) -> Result<JobPlan> {
        let Prepared = self
            .Tools
            .Prepare(Context, &Self::Call(Input))
            .await?
            .ok_or_else(|| Fault::New("Job.Preview", "Command preparation returned no preview"))?;
        let ToolPreview::Command(ref Command) = Prepared else {
            return Err(Fault::New("Job.Preview", "Expected command preview"));
        };
        Ok(JobPlan {
            Kind: "Command".into(),
            ExecutorDigest: Command.Command.ExecutorDigest.clone(),
            SideEffect: SideEffect::Reconcile,
            Input: Input.clone(),
            TimeoutSeconds: Command.Command.TimeoutSeconds,
            OutputLimitBytes: Command.Command.OutputLimitBytes,
            Prepared: json!(Prepared),
        })
    }
    async fn Execute(
        &self,
        Context: &ArmillaryServerPorts::JobContext,
        Plan: &JobPlan,
        Output: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        let Preview: ToolPreview = serde_json::from_value(Plan.Prepared.clone())
            .map_err(|Error| Fault::New("Job.Preview", Error.to_string()))?;
        ArmillaryServerPorts::ValidatePreview(&Preview)?;
        // The scheduler holds the workspace for this Job (`WorkspaceGate`).
        let Workspace = &self.Tools.Workspace(Context)?;
        if Context.Control.Cancel.is_cancelled() {
            return Ok(Cancelled());
        }
        let Result = self
            .Tools
            .Execution
            .as_ref()
            .expect("Configured execution")
            .InvokeWithOutput(
                Workspace,
                Context,
                &Self::Call(&Plan.Input),
                &Preview,
                Some(Output),
            )
            .await?;
        Ok(JobOutcome {
            Content: Result.Content,
            IsError: Result.IsError,
            Artifacts: Result.Artifacts,
            Receipt: Result.Receipt,
        })
    }
}
fn Cancelled() -> JobOutcome {
    JobOutcome {
        Content: json!({"Code":"Run.Cancelled","Message":"Cancelled before command dispatch"}),
        IsError: true,
        Artifacts: vec![],
        Receipt: None,
    }
}
