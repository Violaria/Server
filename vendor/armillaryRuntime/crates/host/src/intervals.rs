//! Timed wake-ups that remain: waits whose trigger is a clock, a lease or an
//! external service. Waits on Store state subscribe to its topics instead.
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// Milliseconds between wake-ups, one named entry per timed loop.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct Intervals {
    /// Parked workflows whose timer or deadline has passed.
    pub workflowWakeMs: u64,
    /// Session Cron occurrences and expirations.
    pub sessionCronMs: u64,
    /// Service trigger occurrences and pending fires.
    pub triggerScanMs: u64,
    /// Remote operations whose cleanup or retry time has passed.
    pub remoteCleanupMs: u64,
    /// Memory work whose lease expired or whose retry time has passed.
    pub memoryLeaseScanMs: u64,
    /// Upkeep of memory indexes: how long changes to an archive gather before
    /// the next generation takes them in.
    pub memoryIndexUpkeepMs: u64,
    /// Changes to the notes of knowledge bases kept in folders.
    pub noteScanMs: u64,
    /// Renewal of a held memory lease.
    pub leaseRenewalMs: u64,
    /// Expiry of buffered memory contributions.
    pub contributionExpiryMs: u64,
    /// Health probes of configured instances.
    pub probeMs: u64,
    /// A queue scan that failed and left work no change will announce.
    pub scanRetryMs: u64,
}
impl Default for Intervals {
    fn default() -> Self {
        Self {
            workflowWakeMs: 250,
            sessionCronMs: 500,
            triggerScanMs: 500,
            remoteCleanupMs: 500,
            memoryLeaseScanMs: 1_000,
            memoryIndexUpkeepMs: 5_000,
            noteScanMs: 3_000,
            leaseRenewalMs: 5_000,
            contributionExpiryMs: 1_000,
            probeMs: 60_000,
            scanRetryMs: 1_000,
        }
    }
}
impl Intervals {
    /// Every loop needs a positive period; an hour bounds a mistyped value.
    pub fn validate(&self) -> crate::Result<()> {
        let all = [
            self.workflowWakeMs,
            self.sessionCronMs,
            self.triggerScanMs,
            self.remoteCleanupMs,
            self.memoryLeaseScanMs,
            self.memoryIndexUpkeepMs,
            self.noteScanMs,
            self.leaseRenewalMs,
            self.contributionExpiryMs,
            self.probeMs,
            self.scanRetryMs,
        ];
        if all
            .iter()
            .any(|interval| !(1..=3_600_000).contains(interval))
        {
            return Err(crate::Fault::new(
                "config.intervals",
                "Every interval must be 1..3600000 milliseconds",
            ));
        }
        Ok(())
    }
}
pub(crate) fn period(milliseconds: u64) -> Duration {
    Duration::from_millis(milliseconds)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn omittedEntriesTakeTheirDefaultsAndZeroIsRefused() {
        let partial: Intervals = serde_json::from_str(r#"{"probeMs":1000}"#).unwrap();
        assert_eq!(
            partial,
            Intervals {
                probeMs: 1000,
                ..Intervals::default()
            }
        );
        partial.validate().unwrap();
        let zero: Intervals = serde_json::from_str(r#"{"sessionCronMs":0}"#).unwrap();
        assert_eq!(zero.validate().unwrap_err().code, "config.intervals");
        assert!(serde_json::from_str::<Intervals>(r#"{"unknownMs":1}"#).is_err());
    }

    #[test]
    fn hostConfigurationDefaultsAndValidatesItsIntervals() {
        let omitted: crate::HostConfig = serde_json::from_str(r#"{"dataDir":"/tmp/x"}"#).unwrap();
        assert_eq!(omitted.intervals, Intervals::default());
        omitted.validate().unwrap();
        let invalid: crate::HostConfig =
            serde_json::from_str(r#"{"dataDir":"/tmp/x","intervals":{"probeMs":0}}"#).unwrap();
        assert_eq!(invalid.validate().unwrap_err().code, "config.intervals");
    }
}
