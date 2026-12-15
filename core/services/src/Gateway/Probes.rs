use super::*;
use ArmillaryGateway::Dispatch::PreparedProbe;
use ArmillaryServerPorts::{
    Gateway::{
        Dispatch::{CapabilityDispatch, DriverInfo, ModelDispatch, ProbeDispatch},
        GatewayConfigurationStore, Kinds,
        Ledger::*,
    },
    ResourceScheduler,
};
use async_trait::async_trait;

struct ProbeDrivers {
    Models: Arc<ModelDrivers>,
    Capabilities: Arc<Capabilities>,
}
#[async_trait]
impl ProbeDispatch for ProbeDrivers {
    fn QuotaBounds(&self, Instance: &BackendInstance) -> Result<Vec<QuotaBound>> {
        let Instance = &Own(Instance);
        if self.Models.Contains(&Instance.Driver) {
            self.Models.ProbeQuotaBounds(Instance)
        } else {
            self.Capabilities.ProbeQuotaBounds(Instance)
        }
    }
    fn Usage(&self, Instance: &BackendInstance) -> Result<GatewayUsage> {
        let Instance = &Own(Instance);
        if self.Models.Contains(&Instance.Driver) {
            self.Models.ProbeUsage(Instance)
        } else {
            self.Capabilities.ProbeUsage(Instance)
        }
    }
    fn Scheduler(&self) -> Arc<ResourceScheduler> {
        self.Models.Transport.Scheduler.clone()
    }
    fn DriverInfo(&self, Id: &str) -> Result<DriverInfo> {
        if self.Models.Contains(Id) {
            ModelDispatch::DriverInfo(&*self.Models, Id)
        } else {
            CapabilityDispatch::DriverInfo(&*self.Capabilities, Id)
        }
    }
    fn ValidateInstance(&self, Instance: &BackendInstance) -> Result<()> {
        let Instance = &Own(Instance);
        if self.Models.Contains(&Instance.Driver) {
            self.Models.ValidateInstance(Instance)
        } else {
            self.Capabilities.ValidateInstance(Instance)
        }
    }
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
        let Instance = &Own(Instance);
        if self.Models.Contains(&Instance.Driver) {
            self.Models.Probe(Instance).await
        } else {
            self.Capabilities.Probe(Instance).await
        }
    }
}
/// The instance as its driver probes it, without the parameters only its
/// implementations read.
fn Own(Instance: &BackendInstance) -> BackendInstance {
    ArmillaryServerPorts::Configuration::BindingInstance(Instance.clone(), None)
}
impl GatewayService {
    /// A manual probe is the operator's explicit request: it needs no scheduled-probe
    /// opt-in and waits only for a running probe or a short gap after the last one.
    pub(crate) async fn ProbeInstance(
        &self,
        Instance: &BackendInstance,
        Manual: bool,
    ) -> Result<Value> {
        if self.Shutdown.is_cancelled() {
            return Err(Fault::Cancelled());
        }
        let Reference = VersionRef {
            Id: Instance.Id.clone(),
            Revision: Instance.Revision,
        };
        let mut Configured = self
            .Store
            .GatewayInstancePolicy(&Instance.Id)
            .await?
            .ok_or_else(|| {
                Fault::New(
                    "Gateway.ProbeDisabled",
                    "Probing requires an explicit instance policy",
                )
            })?;
        if Manual && !Configured.Probe.as_ref().is_some_and(|Probe| Probe.Enabled) {
            // Admission needs an enabled probe; the store applies the manual gap, not this interval.
            Configured.Probe = Some(GatewayProbePolicy {
                Enabled: true,
                IntervalSeconds: 60,
            });
        }
        let Consumer = if Manual {
            ArmillaryStore::ManualProbeConsumer
        } else {
            "Host.Probe"
        };
        let Terms = ArmillaryGateway::RouteAdmission::FixedAdmission(
            &Reference,
            Some(Configured),
            ArmillaryGateway::RouteAdmission::FixedQueue {
                MaxQueueMs: 10000,
                MaxQueued: 16,
            },
        );
        let (Policy, Configured) = (Terms.Policy, Terms.InstancePolicy);
        let Backend = Arc::new(ProbeDrivers {
            Models: self.Driver.clone(),
            Capabilities: self.Capabilities.clone(),
        });
        let Probe = PreparedProbe::Admit(Backend, Instance, &Policy, &Configured, &self.Shutdown)?;
        let Now = crate::MemoryIndexMaintenance::Now();
        let Id = format!("probe:{}", ArmillaryServerPorts::Id());
        let Spec = CallSpec {
            SelectionId: None,
            Intent: GatewayCallIntent {
                CallId: Id.clone(),
                Owner: GatewayCallOwner::Host(GatewayHostOwner {
                    SessionId: None,
                    Kind: "Host".into(),
                    OperationId: Id.clone(),
                }),
                Consumer: Consumer.into(),
                Purpose: GatewayPurpose::Probe,
                RequestDigest: Probe.RequestDigest().into(),
                CreatedAtUnixMs: Now,
                ExecutionFence: None,
            },
            Route: None,
            FixedTarget: Some(Probe.Target().clone()),
        };
        self.Store.AcceptGatewayCall(&Spec).await?;
        let Decision = GatewayRouteDecision {
            SelectionId: None,
            CallId: Id.clone(),
            AttemptId: format!("{Id}:1"),
            Consumer: Consumer.into(),
            Route: None,
            Policy: None,
            Target: Probe.Target().clone(),
            InstancePolicy: Some(VersionRef {
                Id: Configured.Id,
                Revision: Configured.Revision,
            }),
            SelectionOrdinal: 0,
            Candidates: vec![GatewayCandidateDecision {
                CandidateId: "fixed".into(),
                State: GatewayCandidateState::Selected,
                Reason: None,
            }],
            DecidedAtUnixMs: Now,
        };
        let Estimates = QuotaEstimates(
            &self.Accounting.Requirements(&Decision).await?,
            &Probe.QuotaBounds()?,
        )?;
        let Attempt = self
            .Accounting
            .Reserve(&Admission {
                Decision,
                EffectiveRequestDigest: Some(Probe.RequestDigest().into()),
                Estimates,
                Bound: Some(Default::default()),
                Execution: None,
            })
            .await?;
        let Observation = Probe
            .Invoke(Arc::new(self.Store.clone()), &Attempt.AttemptId)
            .await?;
        if let Some(Listed) = Observation["Models"].as_array() {
            let Models: Vec<String> = Listed
                .iter()
                .filter_map(|Model| Model.as_str())
                .filter(|Model| !Model.is_empty() && Model.len() <= 256)
                .take(256)
                .map(String::from)
                .collect();
            let mut Details = Observation
                .get("ModelDetails")
                .map(|Value| {
                    serde_json::from_value::<
                        std::collections::BTreeMap<String, GatewayDiscoveredModel>,
                    >(Value.clone())
                    .map_err(|_| {
                        Fault::New("Model.NativeResponse", "Invalid model catalog metadata")
                    })
                })
                .transpose()?;
            if let Some(Details) = &mut Details {
                Details.retain(|Id, _| Models.contains(Id));
            }
            self.Store
                .RecordProbedModels(
                    &Reference,
                    Models,
                    Details,
                    Observation
                        .get("ModelCapabilities")
                        .filter(|Value| Value.is_object())
                        .cloned(),
                    crate::MemoryIndexMaintenance::Now(),
                )
                .await?;
        }
        Ok(Observation)
    }
    pub(crate) fn StartProbes(self: &Arc<Self>) {
        let Weak = Arc::downgrade(self);
        let Shutdown = self.Shutdown.clone();
        let Intervals = self.Config.Intervals;
        self.Tasks.spawn(async move {
            let mut Timer = tokio::time::interval(crate::WakeTimers::Period(Intervals.ProbeMs));
            Timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! { biased; _ = Shutdown.cancelled() => break, _ = Timer.tick() => {} }
                let Some(Gateway) = Weak.upgrade() else { break };
                if let Err(Error) = Gateway.ProbeDueInstances().await {
                    eprintln!("Gateway probe scheduler: {}", Error.Code);
                }
            }
        });
    }
    async fn ProbeDueInstances(&self) -> Result<()> {
        let mut AfterId = None;
        loop {
            let Page = self
                .Store
                .GatewayConfigurations(&GatewayConfigListRequest {
                    Kind: Kinds::InstancePolicies.into(),
                    AfterId,
                    Limit: 200,
                })
                .await?;
            for Entry in Page.Items {
                let GatewayConfiguration::InstancePolicies(Policy) = Entry else {
                    continue;
                };
                let Some(Probe) = Policy
                    .Value
                    .Probe
                    .as_ref()
                    .filter(|Value| Value.Enabled && Policy.Value.Enabled)
                else {
                    continue;
                };
                if self.Shutdown.is_cancelled() {
                    return Ok(());
                }
                let Now = crate::MemoryIndexMaintenance::Now();
                // A policy follows its instance by ID; the probe checks the newest revision.
                let Instance = self
                    .Store
                    .LatestConfig("Instances", &Policy.Value.Instance.Id)
                    .await?;
                let Health = self.Store.GatewayHealth(&Instance, Now).await?;
                if Health.State.Probe.is_some()
                    || Health.CooldownUntilMs.is_some_and(|Until| Until > Now)
                    || Health
                        .State
                        .LastProbeAtMs
                        .is_some_and(|Last| Now < Last.saturating_add(Probe.IntervalSeconds * 1000))
                {
                    continue;
                }
                // Both manual and scheduled checks enter the same durable interval gate.
                if let Err(Error) = self
                    .ProbeVersion(&Instance.Id, Instance.Revision, false)
                    .await
                    && !matches!(
                        Error.Code.as_str(),
                        "Gateway.ProbeInterval" | "Gateway.Cooldown" | "Run.Cancelled"
                    )
                {
                    eprintln!(
                        "Gateway instance probe {}: {}",
                        Policy.Value.Instance.Id, Error.Code
                    );
                }
            }
            AfterId = Page.NextId;
            if AfterId.is_none() {
                return Ok(());
            }
        }
    }
}
