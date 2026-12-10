use crate::*;
use armillaryCore::{JobExecutor, JobExecutorSpec, JobOutput, digest};
use async_trait::async_trait;
pub(crate) struct CapabilityJob(pub Arc<capabilities::Capabilities>);
#[async_trait]
impl JobExecutor for CapabilityJob {
    fn specification(&self) -> JobExecutorSpec {
        JobExecutorSpec {
            kind: "capability".into(),
            inputSchema: capabilities::genericInput(),
            implementationDigest: digest(b"armillaryCapabilityJob"),
        }
    }
    fn specificationFor(&self, snapshot: &SessionSnapshot) -> Option<JobExecutorSpec> {
        if snapshot.capabilityBindings.as_ref().is_none_or(|bindings| {
            bindings
                .values()
                .all(|binding| binding.capability.sideEffect != SideEffect::None)
        }) {
            return None;
        }
        Some(JobExecutorSpec {
            inputSchema: capabilities::inputSchema(snapshot),
            ..self.specification()
        })
    }
    async fn prepare(&self, context: &SessionContext, input: &Value) -> Result<JobPlan> {
        let request: CapabilityCall = serde_json::from_value(input.clone())
            .map_err(|error| Fault::new("capability.input", error.to_string()))?;
        let resolved = self.0.resolve(context, &request)?;
        if resolved.capability.sideEffect != SideEffect::None {
            return Err(Fault::new(
                "capability.jobRequired",
                "Select the binding's tracked rendering Job",
            ));
        }
        Ok(JobPlan {
            kind: "capability".into(),
            executorDigest: self.specification().implementationDigest,
            sideEffect: SideEffect::None,
            input: input.clone(),
            prepared: json!(resolved),
            timeoutSeconds: resolved.binding.timeoutSeconds,
            outputLimitBytes: crate::limits::JOB_OUTPUT_BYTES,
        })
    }
    async fn execute(
        &self,
        context: &armillaryCore::JobContext,
        plan: &JobPlan,
        _output: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        let current = self.prepare(context, &plan.input).await?;
        if &current != plan {
            return Err(Fault::new(
                "job.previewChanged",
                "Capability plan differs from approved bindings",
            ));
        }
        let request: CapabilityCall = serde_json::from_value(plan.input.clone())
            .map_err(|error| Fault::new("capability.input", error.to_string()))?;
        let authority = armillaryCore::gateway::ledger::DispatchAuthority {
            owner: GatewayCallOwner::Job(GatewayJobOwner {
                kind: "job".into(),
                sessionId: context.sessionId.clone(),
                jobId: context.jobId.clone(),
            }),
            fence: None,
        };
        let result = self
            .0
            .callOwned(context, &context.callId, &request, &authority)
            .await?;
        Ok(JobOutcome {
            artifacts: std::iter::once(result.output.clone())
                .chain(result.artifacts.iter().flatten().cloned())
                .collect(),
            content: json!(result),
            isError: false,
            receipt: None,
        })
    }
}
