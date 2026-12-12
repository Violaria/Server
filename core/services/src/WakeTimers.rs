//! Timed wake-ups that remain: waits whose trigger is a clock, a lease or an
//! external service. Waits on Store state subscribe to its topics instead.
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// Milliseconds between wake-ups, one named entry per timed loop.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Intervals {
    /// Parked workflows whose timer or deadline has passed.
    pub WorkflowWakeMs: u64,
    /// Session Cron occurrences and expirations.
    pub SessionCronMs: u64,
    /// Service trigger occurrences and pending fires.
    pub TriggerScanMs: u64,
    /// Remote operations whose cleanup or retry time has passed.
    pub RemoteCleanupMs: u64,
    /// Memory work whose lease expired or whose retry time has passed.
    pub MemoryLeaseScanMs: u64,
    /// Upkeep of memory indexes: how long changes to an archive gather before
    /// the next generation takes them in.
    pub MemoryIndexUpkeepMs: u64,
    /// Changes to the notes of knowledge bases kept in folders.
    pub NoteScanMs: u64,
    /// Renewal of a held memory lease.
    pub LeaseRenewalMs: u64,
    /// Expiry of buffered memory contributions.
    pub ContributionExpiryMs: u64,
    /// Health probes of configured instances.
    pub ProbeMs: u64,
    /// A queue scan that failed and left work no change will announce.
    pub ScanRetryMs: u64,
}
impl Default for Intervals {
    fn default() -> Self {
        Self {
            WorkflowWakeMs: 250,
            SessionCronMs: 500,
            TriggerScanMs: 500,
            RemoteCleanupMs: 500,
            MemoryLeaseScanMs: 1_000,
            MemoryIndexUpkeepMs: 5_000,
            NoteScanMs: 3_000,
            LeaseRenewalMs: 5_000,
            ContributionExpiryMs: 1_000,
            ProbeMs: 60_000,
            ScanRetryMs: 1_000,
        }
    }
}
impl Intervals {
    /// Every loop needs a positive period; an hour bounds a mistyped value.
    pub fn Validate(&self) -> crate::Result<()> {
        let All = [
            self.WorkflowWakeMs,
            self.SessionCronMs,
            self.TriggerScanMs,
            self.RemoteCleanupMs,
            self.MemoryLeaseScanMs,
            self.MemoryIndexUpkeepMs,
            self.NoteScanMs,
            self.LeaseRenewalMs,
            self.ContributionExpiryMs,
            self.ProbeMs,
            self.ScanRetryMs,
        ];
        if All
            .iter()
            .any(|Interval| !(1..=3_600_000).contains(Interval))
        {
            return Err(crate::Fault::New(
                "Config.Intervals",
                "Every interval must be 1..3600000 milliseconds",
            ));
        }
        Ok(())
    }
}
pub(crate) fn Period(Milliseconds: u64) -> Duration {
    Duration::from_millis(Milliseconds)
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn OmittedEntriesTakeTheirDefaultsAndZeroIsRefused() {
        let Partial: Intervals = serde_json::from_str(r#"{"ProbeMs":1000}"#).unwrap();
        assert_eq!(
            Partial,
            Intervals {
                ProbeMs: 1000,
                ..Intervals::default()
            }
        );
        Partial.Validate().unwrap();
        let Zero: Intervals = serde_json::from_str(r#"{"SessionCronMs":0}"#).unwrap();
        assert_eq!(Zero.Validate().unwrap_err().Code, "Config.Intervals");
        assert!(serde_json::from_str::<Intervals>(r#"{"UnknownMs":1}"#).is_err());
    }

    #[test]
    fn HostConfigurationDefaultsAndValidatesItsIntervals() {
        let Omitted: crate::HostConfig = serde_json::from_str(r#"{"DataDir":"/tmp/x"}"#).unwrap();
        assert_eq!(Omitted.Intervals, Intervals::default());
        Omitted.Validate().unwrap();
        let Invalid: crate::HostConfig =
            serde_json::from_str(r#"{"DataDir":"/tmp/x","Intervals":{"ProbeMs":0}}"#).unwrap();
        assert_eq!(Invalid.Validate().unwrap_err().Code, "Config.Intervals");
    }
}
