//! Reuse the Host capability registry under a grant from Model Gateway Core.
use super::*;
use armillaryCore::gateway::ledger::GatewayLedger;
use armillaryCore::{
    CapabilityOutput, ResourcePermit,
    gateway::dispatch::{CapabilityDispatch, DriverInfo},
};

struct CapabilityUsage<'a> {
    store: &'a Store,
    attempt: &'a str,
}
#[async_trait]
impl armillaryCore::CapabilityUsageSink for CapabilityUsage<'_> {
    async fn observe(&self, usage: &GatewayUsage) -> Result<()> {
        self.store.observeGatewayUsage(self.attempt, usage).await
    }
}
impl Capabilities {
    fn validateDispatchInput(&self, resolved: &ResolvedCapability, input: &Value) -> Result<()> {
        self.validateResolved(resolved)?;
        if armillaryCore::stableJson::toVec(input).expect("JSON").len()
            > crate::limits::CAPABILITY_INPUT_BYTES
        {
            return Err(Fault::new(
                "capability.inputLimit",
                format!(
                    "Capability input exceeds {}",
                    armillaryCore::limits::byteSize(crate::limits::CAPABILITY_INPUT_BYTES)
                ),
            ));
        }
        self.validator(&resolved.capability.inputSchema)?
            .validate(input)
            .map_err(|_| {
                Fault::new(
                    "capability.input",
                    "Capability input does not match its frozen schema",
                )
            })?;
        Ok(())
    }
    pub(super) fn validateDispatchOutput(
        &self,
        resolved: &ResolvedCapability,
        output: &CapabilityOutput,
    ) -> Result<()> {
        self.validator(&resolved.capability.outputSchema)?
            .validate(&output.data)
            .map_err(|_| {
                Fault::new(
                    "capability.output",
                    "Capability output does not match its frozen schema",
                )
            })?;
        if armillaryCore::stableJson::toVec(&output.data)
            .expect("JSON")
            .len()
            > resolved.binding.maxOutputBytes as usize
            || armillaryCore::stableJson::toVec(&output.summary)
                .expect("JSON")
                .len()
                > crate::limits::CAPABILITY_SUMMARY_BYTES
            || armillaryCore::stableJson::toVec(&output.usage)
                .expect("JSON")
                .len()
                > 4096
        {
            return Err(Fault::new(
                "capability.outputLimit",
                "Capability output exceeds its configured limits",
            ));
        }
        Ok(())
    }
}

#[async_trait]
impl CapabilityDispatch for Capabilities {
    fn nativeUsage(&self, resolved: &ResolvedCapability, usage: &Value) -> Result<GatewayUsage> {
        Ok(self.driver(&resolved.instance.driver)?.nativeUsage(usage))
    }
    fn scheduler(&self) -> Arc<ResourceScheduler> {
        self.scheduler.clone()
    }
    fn driverInfo(&self, id: &str) -> Result<DriverInfo> {
        let driver = self.driver(id)?;
        Ok(DriverInfo {
            manifest: driver.manifest(),
            digest: driver.implementationDigest(),
            nativeFormats: vec![],
        })
    }
    fn checkRequest(
        &self,
        resolved: &ResolvedCapability,
        input: &Value,
        service: bool,
    ) -> Result<String> {
        self.validateDispatchInput(resolved, input)?;
        let driver = self.driver(&resolved.instance.driver)?;
        if service && !driver.supportsService() {
            return Err(Fault::new(
                "capability.serviceUnsupported",
                "Driver has not opted into Host-owned dispatch",
            ));
        }
        let digest = driver.preflight(resolved, input)?;
        if !armillaryCore::memoryIndex::isDigest(&digest) {
            return Err(Fault::new(
                "capability.preflight",
                "Invalid native request digest",
            ));
        }
        Ok(digest)
    }
    async fn invokeGranted(
        &self,
        permit: &ResourcePermit,
        context: Option<&SessionContext>,
        cancel: &CancellationToken,
        resolved: &ResolvedCapability,
        callId: &str,
        input: &Value,
    ) -> Result<CapabilityOutput> {
        self.validateDispatchInput(resolved, input)?;
        self.scheduler
            .validatePermit(
                permit,
                &resolved.instance.resourceGroup,
                resolved.instance.maxConcurrency,
            )
            .await?;
        let driver = self.driver(&resolved.instance.driver)?;
        let invoke = async {
            match context {
                Some(context) if driver.remote().is_some() => {
                    let remote = driver.remote().expect("selected remote capability");
                    let attempt = self.store.gatewayAttempt(callId).await?;
                    let id = match attempt.remoteCapabilityId {
                        Some(id) => id,
                        None => {
                            let id = remote.submit(context, resolved, input).await?;
                            self.store.checkpointCapability(callId, &id).await?;
                            id
                        }
                    };
                    remote
                        .retrieve(
                            context,
                            resolved,
                            callId,
                            input,
                            &id,
                            &CapabilityUsage {
                                store: &self.store,
                                attempt: callId,
                            },
                        )
                        .await
                }
                Some(context) => driver.invoke(context, resolved, callId, input).await,
                None => driver.invokeService(cancel, resolved, callId, input).await,
            }
        };
        let output = tokio::select! {
            biased;
            _=cancel.cancelled()=>return Err(Fault::cancelled()),
            value=tokio::time::timeout(Duration::from_secs(resolved.binding.timeoutSeconds),invoke)=>value.map_err(|_|Fault::new("capability.timeout", "Capability execution exceeded its deadline"))??,
        };
        if output.artifacts.len() > 8 {
            return Err(Fault::new("capability.output", "Too many media results"));
        }
        for reference in &output.artifacts {
            let session = context
                .ok_or_else(|| Fault::new("capability.output", "Media needs an owning Session"))?;
            let stored = self
                .store
                .openArtifact(&session.sessionId, &reference.id)
                .await?
                .0;
            if stored != *reference {
                return Err(Fault::new(
                    "artifact.identity",
                    "Capability returned an invalid media reference",
                ));
            }
        }
        self.validateDispatchOutput(resolved, &output)?;
        Ok(output)
    }
}
