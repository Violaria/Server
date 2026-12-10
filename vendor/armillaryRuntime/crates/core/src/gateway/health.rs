//! Health transitions adapted from Nanako's Astra GatewayHealth.cpp
//! (Server 6c82522). The Rust Store persists these facts and owns trial admission.
use armillaryProtocol::GatewayCircuitPolicy;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum FailureKind {
    /// The adapter proves the HTTP request was never transmitted.
    BeforeRequest,
    /// The native API explicitly proves rejection before inference execution.
    RejectedBeforeExecution,
    Unknown,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DriverFailure {
    pub kind: FailureKind,
    pub retryAfterMs: Option<u64>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FailureRecord {
    pub evidence: DriverFailure,
    pub errorCode: String,
    pub atUnixMs: u64,
}
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Bucket {
    pub second: u64,
    pub ok: u64,
    pub failed: u64,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HealthState {
    pub buckets: Vec<Bucket>,
    pub openUntilMs: Option<u64>,
    pub trial: Option<String>,
    pub probe: Option<String>,
    pub lastProbeAtMs: Option<u64>,
    pub lastProbeOk: Option<bool>,
    /// Models the last successful probe listed, for the instance revision it probed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub probedModels: Option<ProbedModels>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ProbedModels {
    pub instanceRevision: u64,
    pub models: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details:
        Option<std::collections::BTreeMap<String, armillaryProtocol::GatewayDiscoveredModel>>,
    pub atMs: u64,
    /// The provider tools and media the probe reported per model:
    /// `{"<model>": {"nativeTools": {"web_search": true}, "media": {"imageInput": true}}}`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<serde_json::Value>,
}
impl Default for HealthState {
    fn default() -> Self {
        Self {
            buckets: vec![Bucket::default(); 60],
            openUntilMs: None,
            trial: None,
            probe: None,
            lastProbeAtMs: None,
            lastProbeOk: None,
            probedModels: None,
        }
    }
}
impl HealthState {
    pub fn rates(&self, timestamp: u64, window: u64) -> (u64, u64) {
        self.buckets
            .iter()
            .filter(|bucket| {
                bucket.second <= timestamp / 1000 && timestamp / 1000 - bucket.second < window
            })
            .fold((0, 0), |(ok, failed), bucket| {
                (
                    ok.saturating_add(bucket.ok),
                    failed.saturating_add(bucket.failed),
                )
            })
    }
    /// Neutral cancellation releases its own trial, never another caller's.
    pub fn outcome(
        &mut self,
        attempt: &str,
        ok: Option<bool>,
        timestamp: u64,
        conf: Option<&GatewayCircuitPolicy>,
    ) {
        let trial = self.trial.as_deref() == Some(attempt);
        if trial {
            self.trial = None;
        }
        let Some(ok) = ok else { return };
        if trial {
            if ok {
                self.openUntilMs = None;
                self.buckets.fill(Bucket::default());
            } else {
                self.openUntilMs = Some(
                    timestamp.saturating_add(conf.map_or(60000, |circuit| circuit.cooldownMs)),
                );
            }
            return;
        }
        let second = timestamp / 1000;
        let bucket = &mut self.buckets[(second % 60) as usize];
        if bucket.second != second {
            *bucket = Bucket {
                second,
                ..Bucket::default()
            };
        }
        if ok {
            bucket.ok = bucket.ok.saturating_add(1);
        } else {
            bucket.failed = bucket.failed.saturating_add(1);
        }
        if let Some(circuit) = conf.filter(|circuit| circuit.enabled) {
            let (oks, fails) = self.rates(timestamp, circuit.windowSeconds);
            let total = oks.saturating_add(fails);
            if self.openUntilMs.is_none()
                && total >= circuit.minimumSamples
                && u128::from(fails) * 100 >= u128::from(total) * u128::from(circuit.errorPercent)
            {
                self.openUntilMs = Some(timestamp.saturating_add(circuit.cooldownMs));
            }
        }
    }
    pub fn badge(&self, timestamp: u64) -> &'static str {
        if self.openUntilMs.is_some() || self.lastProbeOk == Some(false) {
            return "broken";
        }
        let (ok, fail) = self.rates(timestamp, 60);
        if fail > 0 {
            "degraded"
        } else if ok > 0 || self.lastProbeOk == Some(true) {
            "ok"
        } else {
            "unknown"
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HealthView {
    pub instanceId: String,
    pub circuitEnabled: bool,
    pub badge: String,
    pub state: HealthState,
    pub cooldownUntilMs: Option<u64>,
}
