use super::*;
use armillaryCore::gateway::dispatch::ProbeDispatch;

/// Instance discovery is a real Host operation, not a manufactured model Recipe.
pub struct PreparedProbe {
    backend: Arc<dyn ProbeDispatch>,
    instance: BackendInstance,
    target: GatewayTargetIdentity,
    policy: GatewayPolicy,
    digest: String,
    cancel: CancellationToken,
}
impl PreparedProbe {
    pub fn admit(
        backend: Arc<dyn ProbeDispatch>,
        instance: &BackendInstance,
        policy: &GatewayPolicy,
        instancePolicy: &GatewayInstancePolicy,
        cancel: &CancellationToken,
    ) -> Result<Self> {
        validate("BackendInstance", &json!(instance)).map_err(invalid)?;
        validate("GatewayPolicy", &json!(policy)).map_err(invalid)?;
        validate("GatewayInstancePolicy", &json!(instancePolicy)).map_err(invalid)?;
        let reference = version(&instance.id, instance.revision);
        // A policy belongs to an instance ID and serves every revision of it.
        if instancePolicy.instance.id != reference.id
            || !instancePolicy.enabled
            || localityRank(&instancePolicy.locality) > localityRank(&policy.maximumLocality)
        {
            return Err(invalid("Probe instance is disabled or outside policy"));
        }
        if !instancePolicy
            .probe
            .as_ref()
            .is_some_and(|probe| probe.enabled)
        {
            return Err(Fault::new(
                "gateway.probeDisabled",
                "Probe requires explicit instance configuration",
            ));
        }
        backend.validateInstance(instance)?;
        let info = backend.driverInfo(&instance.driver)?;
        let target = GatewayTargetIdentity {
            target: GatewayTargetRef::Instance(GatewayInstanceTargetRef {
                kind: "instance".into(),
                reference: reference.clone(),
            }),
            instance: reference,
            driver: instance.driver.clone(),
            driverDigest: info.digest,
            model: None,
            profile: None,
            embeddingFingerprint: None,
        };
        let digest = armillaryCore::stableJson::digest(&json!([
            "instanceProbe",
            instance,
            target.driverDigest
        ]));
        Ok(Self {
            backend,
            instance: instance.clone(),
            target,
            policy: policy.clone(),
            digest,
            cancel: cancel.clone(),
        })
    }
    pub fn target(&self) -> &GatewayTargetIdentity {
        &self.target
    }
    pub fn requestDigest(&self) -> &str {
        &self.digest
    }
    pub fn quotaBounds(&self) -> Result<Vec<armillaryCore::gateway::ledger::QuotaBound>> {
        self.backend.quotaBounds(&self.instance)
    }
    pub fn usage(&self) -> Result<GatewayUsage> {
        self.backend.usage(&self.instance)
    }
    fn recheck(&self) -> Result<()> {
        self.backend.validateInstance(&self.instance)?;
        if self.backend.driverInfo(&self.instance.driver)?.digest != self.target.driverDigest {
            return Err(Fault::new(
                "gateway.requestChanged",
                "Probe driver changed after admission",
            ));
        }
        Ok(())
    }
    pub async fn invoke(&self, ledger: Arc<dyn GatewayLedger>, attemptId: &str) -> Result<Value> {
        self.recheck()?;
        let requirements = GatewayNativeRequirements {
            capabilities: vec![],
            profiles: vec![],
            continuationFormats: vec![],
            minimumContextTokens: None,
            embeddingFingerprint: None,
        };
        let grant = grant(
            ledger,
            attemptId,
            Request {
                target: &self.target,
                digest: &self.digest,
                inputDigest: &self.digest,
                owner: None,
                instance: &self.instance,
                policy: &self.policy,
                frozen: None,
                requirements: &requirements,
                cancel: &self.cancel,
                scheduler: self.backend.scheduler(),
                purposes: &[GatewayPurpose::Probe],
                outputTokens: None,
                authority: None,
            },
        )
        .await?;
        let result = async {
            grant.ledger.checkGatewayDispatch(&grant.attempt.attemptId).await?;
            self.recheck()?;
            self.backend.scheduler().validatePermit(&grant.permit, &self.instance.resourceGroup, self.instance.maxConcurrency).await?;
            let output = tokio::select! {
                biased;
                _ = self.cancel.cancelled() => return Err(Fault::cancelled()),
                result = tokio::time::timeout(std::time::Duration::from_secs(10), self.backend.probe(&self.instance)) => result.map_err(|_| Fault::new("gateway.probeTimeout", "Instance probe exceeded its deadline"))??,
            };
            if armillaryCore::stableJson::toVec(&output).map_err(invalid)?.len() > 131072 {
                return Err(Fault::new("gateway.probeOutput", "Probe result exceeds its bounded response limit"));
            }
            Ok((output, self.usage()?))
        }.await;
        match result {
            Ok((output, usage)) => {
                grant.accept(output.clone(), usage).await?;
                Ok(output)
            }
            Err(error) => {
                grant.failed(&error).await?;
                Err(error)
            }
        }
    }
}
