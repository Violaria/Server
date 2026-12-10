use crate::*;
use ArmillaryCore::{
    ResourceScheduler,
    Gateway::{
        GatewayConfigurationStore,
        Dispatch::{CapabilityDispatch, DriverInfo, ModelDispatch, ProbeDispatch},
        Kinds,
        Ledger::*,
    },
};
use ArmillaryGateway::Dispatch::PreparedProbe;
use async_trait::async_trait;

struct ProbeDrivers {
    models: Arc<ModelDrivers>,
    capabilities: Arc<Capabilities>,
}
#[async_trait]
impl ProbeDispatch for ProbeDrivers {
    fn quotaBounds(&self, instance: &BackendInstance) -> Result<Vec<QuotaBound>> {
        if self.models.contains(&instance.driver) {
            self.models.probeQuotaBounds(instance)
        } else {
            self.capabilities.probeQuotaBounds(instance)
        }
    }
    fn usage(&self, instance: &BackendInstance) -> Result<GatewayUsage> {
        if self.models.contains(&instance.driver) {
            self.models.probeUsage(instance)
        } else {
            self.capabilities.probeUsage(instance)
        }
    }
    fn scheduler(&self) -> Arc<ResourceScheduler> {
        self.models.transport.scheduler.clone()
    }
    fn driverInfo(&self, id: &str) -> Result<DriverInfo> {
        if self.models.contains(id) {
            ModelDispatch::driverInfo(&*self.models, id)
        } else {
            CapabilityDispatch::driverInfo(&*self.capabilities, id)
        }
    }
    fn validateInstance(&self, instance: &BackendInstance) -> Result<()> {
        if self.models.contains(&instance.driver) {
            self.models.validateInstance(instance)
        } else {
            self.capabilities.validateInstance(instance)
        }
    }
    async fn probe(&self, instance: &BackendInstance) -> Result<Value> {
        if self.models.contains(&instance.driver) {
            self.models.probe(instance).await
        } else {
            self.capabilities.probe(instance).await
        }
    }
}
impl Host {
    /// A manual probe is the operator's explicit request: it needs no scheduled-probe
    /// opt-in and waits only for a running probe or a short gap after the last one.
    pub(crate) async fn probeInstance(
        &self,
        instance: &BackendInstance,
        manual: bool,
    ) -> Result<Value> {
        if self.shutdown.is_cancelled() {
            return Err(Fault::cancelled());
        }
        let reference = VersionRef {
            id: instance.id.clone(),
            revision: instance.revision,
        };
        let mut configured = self
            .store
            .gatewayInstancePolicy(&reference)
            .await?
            .ok_or_else(|| {
                Fault::new(
                    "gateway.probeDisabled",
                    "Probing requires an explicit instance policy",
                )
            })?;
        if manual && !configured.probe.as_ref().is_some_and(|probe| probe.enabled) {
            // Admission needs an enabled probe; the store applies the manual gap, not this interval.
            configured.probe = Some(GatewayProbePolicy {
                enabled: true,
                intervalSeconds: 60,
            });
        }
        let consumer = if manual {
            ArmillaryStore::MANUAL_PROBE_CONSUMER
        } else {
            "host.probe"
        };
        let terms = ArmillaryGateway::RouteAdmission::fixedAdmission(
            &reference,
            Some(configured),
            ArmillaryGateway::RouteAdmission::FixedQueue {
                maxQueueMs: 10000,
                maxQueued: 16,
            },
        );
        let (policy, configured) = (terms.policy, terms.instancePolicy);
        let backend = Arc::new(ProbeDrivers {
            models: self.driver.clone(),
            capabilities: self.capabilities.clone(),
        });
        let probe = PreparedProbe::admit(backend, instance, &policy, &configured, &self.shutdown)?;
        let now = crate::MemoryIndexMaintenance::now();
        let id = format!("probe:{}", ArmillaryCore::id());
        let spec = CallSpec {
            selectionId: None,
            intent: GatewayCallIntent {
                callId: id.clone(),
                owner: GatewayCallOwner::Host(GatewayHostOwner {
                    kind: "host".into(),
                    operationId: id.clone(),
                }),
                consumer: consumer.into(),
                purpose: GatewayPurpose::Probe,
                requestDigest: probe.requestDigest().into(),
                createdAtUnixMs: now,
                executionFence: None,
            },
            route: None,
            fixedTarget: Some(probe.target().clone()),
        };
        self.store.acceptGatewayCall(&spec).await?;
        let decision = GatewayRouteDecision {
            selectionId: None,
            callId: id.clone(),
            attemptId: format!("{id}:1"),
            consumer: consumer.into(),
            route: None,
            policy: None,
            target: probe.target().clone(),
            instancePolicy: Some(VersionRef {
                id: configured.id,
                revision: configured.revision,
            }),
            selectionOrdinal: 0,
            candidates: vec![GatewayCandidateDecision {
                candidateId: "fixed".into(),
                state: GatewayCandidateState::Selected,
                reason: None,
            }],
            decidedAtUnixMs: now,
        };
        let estimates = quotaEstimates(
            &self.store.gatewayQuotaRequirements(&decision).await?,
            &probe.quotaBounds()?,
        )?;
        let attempt = self
            .store
            .prepareGatewayAttempt(&Admission {
                decision,
                effectiveRequestDigest: Some(probe.requestDigest().into()),
                estimates,
                bound: Some(Default::default()),
                execution: None,
            })
            .await?;
        let observation = probe
            .invoke(Arc::new(self.store.clone()), &attempt.attemptId)
            .await?;
        if let Some(listed) = observation["models"].as_array() {
            let models: Vec<String> = listed
                .iter()
                .filter_map(|model| model.as_str())
                .filter(|model| !model.is_empty() && model.len() <= 256)
                .take(256)
                .map(String::from)
                .collect();
            let mut details = observation
                .get("modelDetails")
                .map(|value| {
                    serde_json::from_value::<
                        std::collections::BTreeMap<String, GatewayDiscoveredModel>,
                    >(value.clone())
                    .map_err(|_| {
                        Fault::new("model.nativeResponse", "Invalid model catalog metadata")
                    })
                })
                .transpose()?;
            if let Some(details) = &mut details {
                details.retain(|id, _| models.contains(id));
            }
            self.store
                .recordProbedModels(
                    &reference,
                    models,
                    details,
                    observation
                        .get("modelCapabilities")
                        .filter(|value| value.is_object())
                        .cloned(),
                    crate::MemoryIndexMaintenance::now(),
                )
                .await?;
        }
        Ok(observation)
    }
    pub(crate) fn startProbes(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        let shutdown = self.shutdown.clone();
        let intervals = self.config.intervals;
        self.tasks.spawn(async move {
            let mut timer = tokio::time::interval(crate::WakeTimers::period(intervals.probeMs));
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! { biased; _ = shutdown.cancelled() => break, _ = timer.tick() => {} }
                let Some(host) = weak.upgrade() else { break };
                if let Err(error) = host.probeDueInstances().await {
                    eprintln!("Gateway probe scheduler: {}", error.code);
                }
            }
        });
    }
    async fn probeDueInstances(&self) -> Result<()> {
        let mut afterId = None;
        loop {
            let page = self
                .store
                .gatewayConfigurations(&GatewayConfigListRequest {
                    kind: Kinds::INSTANCE_POLICIES.into(),
                    afterId,
                    limit: 200,
                })
                .await?;
            for entry in page.items {
                let GatewayConfiguration::InstancePolicies(policy) = entry else {
                    continue;
                };
                let Some(probe) = policy
                    .value
                    .probe
                    .as_ref()
                    .filter(|value| value.enabled && policy.value.enabled)
                else {
                    continue;
                };
                if self.shutdown.is_cancelled() {
                    return Ok(());
                }
                let now = crate::MemoryIndexMaintenance::now();
                let health = self
                    .store
                    .gatewayHealth(&policy.value.instance, now)
                    .await?;
                if health.state.probe.is_some()
                    || health.cooldownUntilMs.is_some_and(|until| until > now)
                    || health
                        .state
                        .lastProbeAtMs
                        .is_some_and(|last| now < last.saturating_add(probe.intervalSeconds * 1000))
                {
                    continue;
                }
                // Both manual and scheduled checks enter the same durable interval gate.
                if let Err(error) = self
                    .probeVersion(
                        &policy.value.instance.id,
                        policy.value.instance.revision,
                        false,
                    )
                    .await
                    && !matches!(
                        error.code.as_str(),
                        "gateway.probeInterval" | "gateway.cooldown" | "run.cancelled"
                    )
                {
                    eprintln!(
                        "Gateway instance probe {}: {}",
                        policy.value.instance.id, error.code
                    );
                }
            }
            afterId = page.nextId;
            if afterId.is_none() {
                return Ok(());
            }
        }
    }
}
