//! Reuse the Host capability registry under a grant from Model Gateway Core.
use super::*;
use ArmillaryServerPorts::Gateway::Ledger::GatewayLedger;
use ArmillaryServerPorts::{
    CapabilityOutput,
    Gateway::Dispatch::{CapabilityDispatch, DriverInfo},
    ResourcePermit,
};

struct CapabilityUsage<'a> {
    Store: &'a Store,
    Attempt: &'a str,
}
#[async_trait]
impl ArmillaryServerPorts::CapabilityUsageSink for CapabilityUsage<'_> {
    async fn Observe(&self, Usage: &GatewayUsage) -> Result<()> {
        self.Store.ObserveGatewayUsage(self.Attempt, Usage).await
    }
}
impl Capabilities {
    fn ValidateDispatchInput(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<()> {
        self.ValidateResolved(Resolved)?;
        if ArmillaryServerPorts::StableJson::ToVec(Input)
            .expect("JSON")
            .len()
            > crate::Limits::CapabilityInputBytes
        {
            return Err(Fault::New(
                "Capability.InputLimit",
                format!(
                    "Capability input exceeds {}",
                    ArmillaryServerPorts::Limits::ByteSize(crate::Limits::CapabilityInputBytes)
                ),
            ));
        }
        self.Validator(&Resolved.Capability.InputSchema)?
            .validate(Input)
            .map_err(|_| {
                Fault::New(
                    "Capability.Input",
                    "Capability input does not match its frozen schema",
                )
            })?;
        Ok(())
    }
    pub(super) fn ValidateDispatchOutput(
        &self,
        Resolved: &ResolvedCapability,
        Output: &CapabilityOutput,
    ) -> Result<()> {
        self.Validator(&Resolved.Capability.OutputSchema)?
            .validate(&Output.Data)
            .map_err(|_| {
                Fault::New(
                    "Capability.Output",
                    "Capability output does not match its frozen schema",
                )
            })?;
        if ArmillaryServerPorts::StableJson::ToVec(&Output.Data)
            .expect("JSON")
            .len()
            > Resolved.Binding.MaxOutputBytes as usize
            || ArmillaryServerPorts::StableJson::ToVec(&Output.Summary)
                .expect("JSON")
                .len()
                > crate::Limits::CapabilitySummaryBytes
            || ArmillaryServerPorts::StableJson::ToVec(&Output.Usage)
                .expect("JSON")
                .len()
                > 4096
        {
            return Err(Fault::New(
                "Capability.OutputLimit",
                "Capability output exceeds its configured limits",
            ));
        }
        Ok(())
    }
}

#[async_trait]
impl CapabilityDispatch for Capabilities {
    fn RateCharge(
        &self,
        Resolved: &ResolvedCapability,
        Input: &Value,
    ) -> Result<ArmillaryServerPorts::RateCharge> {
        let Driver = self.Driver(&Resolved.Instance.Driver)?;
        let mut Charge = ArmillaryServerPorts::RateCharge::default();
        if let Some(Bound) = Driver.CostBound(Resolved, Input)? {
            Charge.Input = Bound.InputTokens;
            Charge.Output = Bound.OutputTokens;
        }
        for Bound in Driver.QuotaBounds(Resolved, Input)? {
            if Bound.Unit == "Token" && Bound.Currency.is_none() {
                let Value = match Bound.Metric.as_str() {
                    "Input" => &mut Charge.Input,
                    "Output" => &mut Charge.Output,
                    _ => continue,
                };
                *Value = (*Value).max(Bound.Quantity.parse::<u64>().map_err(|_| {
                    Fault::New("Gateway.QuotaEstimate", "Expected an integer token bound")
                })?);
            }
        }
        Ok(Charge)
    }

    fn NativeUsage(&self, Resolved: &ResolvedCapability, Usage: &Value) -> Result<GatewayUsage> {
        Ok(self.Driver(&Resolved.Instance.Driver)?.NativeUsage(Usage))
    }
    fn Scheduler(&self) -> Arc<ResourceScheduler> {
        self.Scheduler.clone()
    }
    fn DriverInfo(&self, Id: &str) -> Result<DriverInfo> {
        let Driver = self.Driver(Id)?;
        Ok(DriverInfo {
            Manifest: Driver.Manifest(),
            Digest: Driver.ImplementationDigest(),
            NativeFormats: vec![],
        })
    }
    fn CheckRequest(
        &self,
        Resolved: &ResolvedCapability,
        Input: &Value,
        Service: bool,
    ) -> Result<String> {
        self.ValidateDispatchInput(Resolved, Input)?;
        let Driver = self.Driver(&Resolved.Instance.Driver)?;
        if Service && !Driver.SupportsService() {
            return Err(Fault::New(
                "Capability.ServiceUnsupported",
                "Driver has not opted into Host-owned dispatch",
            ));
        }
        let Digest = Driver.Preflight(Resolved, Input)?;
        if !ArmillaryServerPorts::MemoryIndexContracts::IsDigest(&Digest) {
            return Err(Fault::New(
                "Capability.Preflight",
                "Invalid native request digest",
            ));
        }
        Ok(Digest)
    }
    async fn InvokeGranted(
        &self,
        Permit: &ResourcePermit,
        Context: Option<&SessionContext>,
        Cancel: &CancellationToken,
        Resolved: &ResolvedCapability,
        CallId: &str,
        Input: &Value,
    ) -> Result<CapabilityOutput> {
        self.ValidateDispatchInput(Resolved, Input)?;
        self.Scheduler
            .ValidatePermit(
                Permit,
                &Resolved.Instance.ResourceGroup,
                Resolved.Instance.MaxConcurrency,
            )
            .await?;
        let Driver = self.Driver(&Resolved.Instance.Driver)?;
        let Invoke = async {
            match Context {
                Some(Context) if Driver.Remote().is_some() => {
                    let Remote = Driver.Remote().expect("selected remote capability");
                    let Attempt = self.Store.GatewayAttempt(CallId).await?;
                    let Id = match Attempt.RemoteCapabilityId {
                        Some(Id) => Id,
                        None => {
                            let Id = Remote.Submit(Context, Resolved, Input).await?;
                            self.Store.CheckpointCapability(CallId, &Id).await?;
                            Id
                        }
                    };
                    Remote
                        .Retrieve(
                            Context,
                            Resolved,
                            CallId,
                            Input,
                            &Id,
                            &CapabilityUsage {
                                Store: &self.Store,
                                Attempt: CallId,
                            },
                        )
                        .await
                }
                Some(Context) => Driver.Invoke(Context, Resolved, CallId, Input).await,
                None => Driver.InvokeService(Cancel, Resolved, CallId, Input).await,
            }
        };
        let Output = tokio::select! {
            biased;
            _=Cancel.cancelled()=>return Err(Fault::Cancelled()),
            Value=tokio::time::timeout(Duration::from_secs(Resolved.Binding.TimeoutSeconds),Invoke)=>Value.map_err(|_|Fault::New("Capability.Timeout", "Capability execution exceeded its deadline"))??,
        };
        let MaxArtifacts = if Resolved.Capability.Id == "Tensor.Infer" {
            16
        } else {
            8
        };
        if Output.Artifacts.len() > MaxArtifacts {
            return Err(Fault::New("Capability.Output", "Too many media results"));
        }
        for Reference in &Output.Artifacts {
            let Session = Context
                .ok_or_else(|| Fault::New("Capability.Output", "Media needs an owning Session"))?;
            let Stored = self
                .Store
                .OpenArtifact(&Session.SessionId, &Reference.Id)
                .await?
                .0;
            if Stored != *Reference {
                return Err(Fault::New(
                    "Artifact.Identity",
                    "Capability returned an invalid media reference",
                ));
            }
        }
        self.ValidateDispatchOutput(Resolved, &Output)?;
        Ok(Output)
    }
}
