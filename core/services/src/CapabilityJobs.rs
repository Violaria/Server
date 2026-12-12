use crate::*;
use ArmillaryServerPorts::Gateway::Ledger::GatewayLedger;
use ArmillaryServerPorts::{Digest, JobExecutor, JobExecutorSpec, JobOutput};
use async_trait::async_trait;
pub(crate) struct CapabilityJob(pub Arc<CapabilityRouting::Capabilities>);

impl CapabilityJob {
    async fn Attempt(
        &self,
        Context: &ArmillaryServerPorts::JobContext,
    ) -> Result<Option<GatewayAttempt>> {
        let Owner = GatewayCallOwner::Job(GatewayJobOwner {
            Kind: "Job".into(),
            SessionId: Context.SessionId.clone(),
            JobId: Context.JobId.clone(),
        });
        let Id = ArmillaryServerPorts::Gateway::Ledger::CapabilityCallId(&Owner, &Context.CallId);
        self.0.Store.LatestGatewayAttempt(&Id).await
    }
}
#[async_trait]
impl JobExecutor for CapabilityJob {
    fn RegisteredClass(&self) -> ArmillaryServerPorts::ExecutionClass {
        ArmillaryServerPorts::ExecutionClass::Capability
    }
    fn Specification(&self) -> JobExecutorSpec {
        JobExecutorSpec {
            Kind: "Capability".into(),
            InputSchema: CapabilityRouting::GenericInput(),
            ImplementationDigest: Digest(b"armillaryCapabilityJob"),
        }
    }
    fn SpecificationFor(&self, Snapshot: &SessionSnapshot) -> Option<JobExecutorSpec> {
        if Snapshot.CapabilityBindings.as_ref().is_none_or(|Bindings| {
            Bindings
                .values()
                .all(|Binding| Binding.Capability.SideEffect != SideEffect::None)
        }) {
            return None;
        }
        Some(JobExecutorSpec {
            InputSchema: CapabilityRouting::JobInputSchema(Snapshot),
            ..self.Specification()
        })
    }
    async fn Prepare(&self, Context: &SessionContext, Input: &Value) -> Result<JobPlan> {
        let Request: CapabilityCall = serde_json::from_value(Input.clone())
            .map_err(|Error| Fault::New("Capability.Input", Error.to_string()))?;
        let Resolved = self.0.Resolve(Context, &Request)?;
        if Resolved.Capability.SideEffect != SideEffect::None {
            return Err(Fault::New(
                "Capability.JobRequired",
                "Select the binding's tracked rendering Job",
            ));
        }
        Ok(JobPlan {
            Kind: "Capability".into(),
            ExecutorDigest: self.Specification().ImplementationDigest,
            SideEffect: if self.0.Driver(&Resolved.Instance.Driver)?.Remote().is_some() {
                SideEffect::Reconcile
            } else {
                SideEffect::None
            },
            Input: Input.clone(),
            Prepared: json!(Resolved),
            TimeoutSeconds: Resolved.Binding.TimeoutSeconds,
            OutputLimitBytes: crate::Limits::JobOutputBytes,
        })
    }
    fn Resource(&self, Plan: &JobPlan) -> Result<Option<ArmillaryServerPorts::JobResource>> {
        let Resolved: ResolvedCapability = serde_json::from_value(Plan.Prepared.clone())
            .map_err(|Error| Fault::New("Job.Plan", Error.to_string()))?;
        Ok(Some(ArmillaryServerPorts::JobResource {
            Scheduler: self.0.Scheduler.clone(),
            Group: Resolved.Instance.ResourceGroup,
            Capacity: Resolved.Instance.MaxConcurrency,
        }))
    }

    fn Recoverable(&self) -> bool {
        true
    }
    async fn Bind(
        &self,
        _Context: &ArmillaryServerPorts::JobContext,
        Plan: &JobPlan,
    ) -> Result<Option<JobBinding>> {
        if Plan.SideEffect != SideEffect::Reconcile {
            return Ok(None);
        }
        Ok(Some(JobBinding {
            ExecutorDigest: Plan.ExecutorDigest.clone(),
            ExpiresAt: crate::MemoryIndexMaintenance::Now() + Plan.TimeoutSeconds * 1000,
            Value: Plan.Input.clone(),
        }))
    }
    async fn Observe(
        &self,
        Context: &ArmillaryServerPorts::JobContext,
        _After: &str,
    ) -> Result<JobObservation> {
        let Attempt = self.Attempt(Context).await?.ok_or_else(|| {
            Fault::New(
                "Job.BindingMissing",
                "No gateway attempt is recorded for this Job",
            )
        })?;
        let RemoteId = Attempt.RemoteCapabilityId.ok_or_else(|| {
            Fault::New(
                "Gateway.ReconcileRequired",
                "No confirmed remote task ID to adopt",
            )
        })?;
        Ok(JobObservation {
            Value: json!({"RemoteId": RemoteId, "GatewayState": Attempt.State}),
            Text: RemoteId,
            Truncated: false,
        })
    }
    async fn Stop(&self, Context: &ArmillaryServerPorts::JobContext) -> Result<()> {
        let Some(Checkpoint) = &Context.Binding else {
            return Ok(());
        };
        let Request: CapabilityCall = serde_json::from_value(Checkpoint.Value.clone())
            .map_err(|_| Fault::New("Job.BindingConflict", "Invalid capability checkpoint"))?;
        let Resolved = self.0.Resolve(Context, &Request)?;
        if let Some(Attempt) = self.Attempt(Context).await? {
            if let Some(RemoteId) = Attempt.RemoteCapabilityId {
                let Remote = self
                    .0
                    .Driver(&Resolved.Instance.Driver)?
                    .Remote()
                    .ok_or_else(|| {
                        Fault::New(
                            "Binding.DriverChanged",
                            "Remote capability driver is unavailable",
                        )
                    })?;
                Remote.Cancel(Resolved, &RemoteId).await?;
            } else if Attempt.DispatchedAtUnixMs.is_some()
                && Attempt.State != GatewayAttemptState::Settled
            {
                return Err(Fault::New(
                    "Gateway.ReconcileRequired",
                    "A submitted task has no confirmed remote ID",
                ));
            }
        }
        Ok(())
    }
    async fn Execute(
        &self,
        Context: &ArmillaryServerPorts::JobContext,
        Plan: &JobPlan,
        _Output: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        let Current = self.Prepare(Context, &Plan.Input).await?;
        if &Current != Plan {
            return Err(Fault::New(
                "Job.PreviewChanged",
                "Capability plan differs from approved bindings",
            ));
        }
        let Request: CapabilityCall = serde_json::from_value(Plan.Input.clone())
            .map_err(|Error| Fault::New("Capability.Input", Error.to_string()))?;
        let Authority = ArmillaryServerPorts::Gateway::Ledger::DispatchAuthority {
            Owner: GatewayCallOwner::Job(GatewayJobOwner {
                Kind: "Job".into(),
                SessionId: Context.SessionId.clone(),
                JobId: Context.JobId.clone(),
            }),
            Fence: None,
        };
        let Result = self
            .0
            .CallOwned(Context, &Context.CallId, &Request, &Authority)
            .await?;
        Ok(JobOutcome {
            Artifacts: std::iter::once(Result.Output.clone())
                .chain(Result.Artifacts.iter().flatten().cloned())
                .collect(),
            Content: json!(Result),
            IsError: false,
            Receipt: None,
        })
    }
}
