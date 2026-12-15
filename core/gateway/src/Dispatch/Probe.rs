use super::*;
use ArmillaryServerPorts::Gateway::Dispatch::ProbeDispatch;

/// Instance discovery is a real Host operation, not a manufactured model Recipe.
pub struct PreparedProbe {
    Backend: Arc<dyn ProbeDispatch>,
    Instance: BackendInstance,
    Target: GatewayTargetIdentity,
    Policy: GatewayPolicy,
    InstancePolicy: GatewayInstancePolicy,
    Digest: String,
    Cancel: CancellationToken,
}
impl PreparedProbe {
    pub fn Admit(
        Backend: Arc<dyn ProbeDispatch>,
        Instance: &BackendInstance,
        Policy: &GatewayPolicy,
        InstancePolicy: &GatewayInstancePolicy,
        Cancel: &CancellationToken,
    ) -> Result<Self> {
        ValidateDocument("BackendInstance", &json!(Instance)).map_err(Invalid)?;
        ValidateDocument("GatewayPolicy", &json!(Policy)).map_err(Invalid)?;
        ValidateDocument("GatewayInstancePolicy", &json!(InstancePolicy)).map_err(Invalid)?;
        let Reference = Version(&Instance.Id, Instance.Revision);
        // A policy belongs to an instance ID and serves every revision of it.
        if InstancePolicy.Instance.Id != Reference.Id || !InstancePolicy.Enabled {
            return Err(Invalid("Probe instance is disabled"));
        }
        if !InstancePolicy
            .Probe
            .as_ref()
            .is_some_and(|Probe| Probe.Enabled)
        {
            return Err(Fault::New(
                "Gateway.ProbeDisabled",
                "Probe requires explicit instance configuration",
            ));
        }
        Backend.ValidateInstance(Instance)?;
        let Info = Backend.DriverInfo(&Instance.Driver)?;
        let Target = GatewayTargetIdentity {
            Target: GatewayTargetVersion::Instance(GatewayInstanceTargetVersion {
                Kind: "Instance".into(),
                Reference: Reference.clone(),
            }),
            Instance: Reference,
            Driver: Instance.Driver.clone(),
            DriverDigest: Info.Digest,
            Model: None,
            Profile: None,
            EmbeddingFingerprint: None,
        };
        let Digest = ArmillaryServerPorts::StableJson::Digest(&json!([
            "instanceProbe",
            Instance,
            Target.DriverDigest
        ]));
        Ok(Self {
            Backend,
            Instance: Instance.clone(),
            Target,
            Policy: Policy.clone(),
            InstancePolicy: InstancePolicy.clone(),
            Digest,
            Cancel: Cancel.clone(),
        })
    }
    pub fn Target(&self) -> &GatewayTargetIdentity {
        &self.Target
    }
    pub fn RequestDigest(&self) -> &str {
        &self.Digest
    }
    pub fn QuotaBounds(&self) -> Result<Vec<ArmillaryServerPorts::Gateway::Ledger::QuotaBound>> {
        self.Backend.QuotaBounds(&self.Instance)
    }
    pub fn Usage(&self) -> Result<GatewayUsage> {
        self.Backend.Usage(&self.Instance)
    }
    fn Recheck(&self) -> Result<()> {
        self.Backend.ValidateInstance(&self.Instance)?;
        if self.Backend.DriverInfo(&self.Instance.Driver)?.Digest != self.Target.DriverDigest {
            return Err(Fault::New(
                "Gateway.RequestChanged",
                "Probe driver changed after admission",
            ));
        }
        Ok(())
    }
    pub async fn Invoke(&self, Ledger: Arc<dyn GatewayLedger>, AttemptId: &str) -> Result<Value> {
        self.Recheck()?;
        let Requirements = GatewayNativeRequirements {
            Capabilities: vec![],
            Profiles: vec![],
            ContinuationFormats: vec![],
            MinimumContextTokens: None,
            EmbeddingFingerprint: None,
        };
        let Grant = Grant(
            Ledger,
            AttemptId,
            Request {
                Target: &self.Target,
                Digest: &self.Digest,
                InputDigest: &self.Digest,
                Owner: None,
                Instance: &self.Instance,
                Policy: &self.Policy,
                Frozen: None,
                RatePolicy: &self.InstancePolicy,
                Charge: RateCharge::default(),
                Requirements: &Requirements,
                Cancel: &self.Cancel,
                Scheduler: self.Backend.Scheduler(),
                Purposes: &[GatewayPurpose::Probe],
                OutputTokens: None,
                Authority: None,
            },
        )
        .await?;
        let Result = async {
            Grant.Ledger.CheckGatewayDispatch(&Grant.Attempt.AttemptId).await?;
            self.Recheck()?;
            self.Backend.Scheduler().ValidatePermit(&Grant.Permit, &self.Instance.ResourceGroup, self.Instance.MaxConcurrency).await?;
            let Output = tokio::select! {
                biased;
                _ = self.Cancel.cancelled() => return Err(Fault::Cancelled()),
                Result = tokio::time::timeout(std::time::Duration::from_secs(10), self.Backend.Probe(&self.Instance)) => Result.map_err(|_| Fault::New("Gateway.ProbeTimeout", "Instance probe exceeded its deadline"))??,
            };
            if ArmillaryServerPorts::StableJson::ToVec(&Output).map_err(Invalid)?.len() > 131072 {
                return Err(Fault::New("Gateway.ProbeOutput", "Probe result exceeds its bounded response limit"));
            }
            Ok((Output, self.Usage()?))
        }.await;
        match Result {
            Ok((Output, Usage)) => {
                Grant.Accept(Output.clone(), Usage).await?;
                Ok(Output)
            }
            Err(Error) => {
                Grant.Failed(&Error).await?;
                Err(Error)
            }
        }
    }
}
