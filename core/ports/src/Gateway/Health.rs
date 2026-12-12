//! Health transitions adapted from Nanako's Astra GatewayHealth.cpp
//! (Server 6c82522). The Rust Store persists these facts and owns trial admission.
use ArmillaryProtocol::GatewayCircuitPolicy;
use serde::{Deserialize, Serialize};

pub use ArmillaryKernel::{DriverFailure, FailureKind};
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FailureRecord {
    pub Evidence: DriverFailure,
    pub ErrorCode: String,
    pub AtUnixMs: u64,
}
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Bucket {
    pub Second: u64,
    pub Ok: u64,
    pub Failed: u64,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HealthState {
    pub Buckets: Vec<Bucket>,
    pub OpenUntilMs: Option<u64>,
    pub Trial: Option<String>,
    pub Probe: Option<String>,
    pub LastProbeAtMs: Option<u64>,
    pub LastProbeOk: Option<bool>,
    /// Models the last successful probe listed, for the instance revision it probed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ProbedModels: Option<ProbedModels>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ProbedModels {
    pub InstanceRevision: u64,
    pub Models: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub Details:
        Option<std::collections::BTreeMap<String, ArmillaryProtocol::GatewayDiscoveredModel>>,
    pub AtMs: u64,
    /// The provider tools and media the probe reported per model:
    /// `{"<model>": {"nativeTools": {"web_search": true}, "media": {"imageInput": true}}}`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub Capabilities: Option<serde_json::Value>,
}
impl Default for HealthState {
    fn default() -> Self {
        Self {
            Buckets: vec![Bucket::default(); 60],
            OpenUntilMs: None,
            Trial: None,
            Probe: None,
            LastProbeAtMs: None,
            LastProbeOk: None,
            ProbedModels: None,
        }
    }
}
impl HealthState {
    pub fn Rates(&self, Timestamp: u64, Window: u64) -> (u64, u64) {
        self.Buckets
            .iter()
            .filter(|Bucket| {
                Bucket.Second <= Timestamp / 1000 && Timestamp / 1000 - Bucket.Second < Window
            })
            .fold((0, 0), |(Succeeded, Failed), Bucket| {
                (
                    Succeeded.saturating_add(Bucket.Ok),
                    Failed.saturating_add(Bucket.Failed),
                )
            })
    }
    /// Neutral cancellation releases its own trial, never another caller's.
    pub fn Outcome(
        &mut self,
        Attempt: &str,
        Succeeded: Option<bool>,
        Timestamp: u64,
        Conf: Option<&GatewayCircuitPolicy>,
    ) {
        let Trial = self.Trial.as_deref() == Some(Attempt);
        if Trial {
            self.Trial = None;
        }
        let Some(Succeeded) = Succeeded else { return };
        if Trial {
            if Succeeded {
                self.OpenUntilMs = None;
                self.Buckets.fill(Bucket::default());
            } else {
                self.OpenUntilMs = Some(
                    Timestamp.saturating_add(Conf.map_or(60000, |Circuit| Circuit.CooldownMs)),
                );
            }
            return;
        }
        let Second = Timestamp / 1000;
        let Bucket = &mut self.Buckets[(Second % 60) as usize];
        if Bucket.Second != Second {
            *Bucket = Bucket {
                Second,
                ..Bucket::default()
            };
        }
        if Succeeded {
            Bucket.Ok = Bucket.Ok.saturating_add(1);
        } else {
            Bucket.Failed = Bucket.Failed.saturating_add(1);
        }
        if let Some(Circuit) = Conf.filter(|Circuit| Circuit.Enabled) {
            let (Oks, Fails) = self.Rates(Timestamp, Circuit.WindowSeconds);
            let Total = Oks.saturating_add(Fails);
            if self.OpenUntilMs.is_none()
                && Total >= Circuit.MinimumSamples
                && u128::from(Fails) * 100 >= u128::from(Total) * u128::from(Circuit.ErrorPercent)
            {
                self.OpenUntilMs = Some(Timestamp.saturating_add(Circuit.CooldownMs));
            }
        }
    }
    pub fn Badge(&self, Timestamp: u64) -> &'static str {
        if self.OpenUntilMs.is_some() || self.LastProbeOk == Some(false) {
            return "Broken";
        }
        let (Succeeded, Fail) = self.Rates(Timestamp, 60);
        if Fail > 0 {
            "Degraded"
        } else if Succeeded > 0 || self.LastProbeOk == Some(true) {
            "Ok"
        } else {
            "Unknown"
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HealthView {
    pub InstanceId: String,
    pub CircuitEnabled: bool,
    pub Badge: String,
    pub State: HealthState,
    pub CooldownUntilMs: Option<u64>,
}
