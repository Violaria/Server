use crate::*;
use armillaryCore::gateway::ledger::GatewayLedger;
use armillaryCore::{JobExecutor, JobExecutorSpec, JobOutput, digest};
use async_trait::async_trait;
pub(crate) struct CapabilityJob(pub Arc<capabilities::Capabilities>);

impl CapabilityJob {
    async fn attempt(&self, context: &armillaryCore::JobContext) -> Result<Option<GatewayAttempt>> {
        let owner = GatewayCallOwner::Job(GatewayJobOwner {
            kind: "job".into(),
            sessionId: context.sessionId.clone(),
            jobId: context.jobId.clone(),
        });
        let id = armillaryCore::gateway::ledger::capabilityCallId(&owner, &context.callId);
        self.0.store.latestGatewayAttempt(&id).await
    }
}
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
            sideEffect: if self.0.driver(&resolved.instance.driver)?.remote().is_some() {
                SideEffect::Reconcile
            } else {
                SideEffect::None
            },
            input: input.clone(),
            prepared: json!(resolved),
            timeoutSeconds: resolved.binding.timeoutSeconds,
            outputLimitBytes: crate::limits::JOB_OUTPUT_BYTES,
        })
    }
    fn recoverable(&self) -> bool {
        true
    }
    async fn bind(
        &self,
        _context: &armillaryCore::JobContext,
        plan: &JobPlan,
    ) -> Result<Option<JobBinding>> {
        if plan.sideEffect != SideEffect::Reconcile {
            return Ok(None);
        }
        Ok(Some(JobBinding {
            executorDigest: plan.executorDigest.clone(),
            expiresAt: crate::memoryIndex::now() + plan.timeoutSeconds * 1000,
            value: plan.input.clone(),
        }))
    }
    async fn observe(
        &self,
        context: &armillaryCore::JobContext,
        _after: &str,
    ) -> Result<JobObservation> {
        let attempt = self.attempt(context).await?.ok_or_else(|| {
            Fault::new(
                "job.bindingMissing",
                "No gateway attempt is recorded for this Job",
            )
        })?;
        let remote_id = attempt.remoteCapabilityId.ok_or_else(|| {
            Fault::new(
                "gateway.reconcileRequired",
                "No confirmed remote task ID to adopt",
            )
        })?;
        Ok(JobObservation {
            value: json!({"remoteId": remote_id, "gatewayState": attempt.state}),
            text: remote_id,
            truncated: false,
        })
    }
    async fn stop(&self, context: &armillaryCore::JobContext) -> Result<()> {
        let Some(checkpoint) = &context.binding else {
            return Ok(());
        };
        let request: CapabilityCall = serde_json::from_value(checkpoint.value.clone())
            .map_err(|_| Fault::new("job.bindingConflict", "Invalid capability checkpoint"))?;
        let resolved = self.0.resolve(context, &request)?;
        if let Some(attempt) = self.attempt(context).await? {
            if let Some(remoteId) = attempt.remoteCapabilityId {
                let remote = self
                    .0
                    .driver(&resolved.instance.driver)?
                    .remote()
                    .ok_or_else(|| {
                        Fault::new(
                            "binding.driverChanged",
                            "Remote capability driver is unavailable",
                        )
                    })?;
                remote.cancel(resolved, &remoteId).await?;
            } else if attempt.dispatchedAtUnixMs.is_some()
                && attempt.state != GatewayAttemptState::Settled
            {
                return Err(Fault::new(
                    "gateway.reconcileRequired",
                    "A submitted task has no confirmed remote ID",
                ));
            }
        }
        Ok(())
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
