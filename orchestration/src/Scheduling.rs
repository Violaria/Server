//! Scheduling policy. Core owns wake sources, lease fences, cancellation and shutdown.
use crate::*;
use ArmillaryServerPorts::Orchestration::*;
use std::time::Duration;
use tokio::{sync::Mutex, time::Instant};
use tokio_util::sync::CancellationToken;

pub(super) struct Timers;
impl Schedule for Timers {
    fn SessionCrons(
        &self,
        Services: &mut BackgroundServices,
        Every: Duration,
        Scan: Arc<dyn BackgroundService>,
    ) -> Result<()> {
        Services.Register("Session Cron scan", Every, Scan)
    }
    fn Triggers(
        &self,
        Services: &mut BackgroundServices,
        Every: Duration,
        Scan: Arc<dyn BackgroundService>,
    ) -> Result<()> {
        Services.Register("Trigger scan", Every, Scan)
    }
    fn Memory(
        &self,
        Services: &mut BackgroundServices,
        Port: Arc<dyn Maintenance>,
        Scan: Duration,
        Upkeep: Duration,
        Signals: [Box<dyn ChangeSignal>; 3],
    ) -> Result<()> {
        let [CaptureSignal, IndexSignal, CleanupSignal] = Signals;
        Services.RegisterWithSignal(
            "Memory capture",
            Scan,
            Arc::new(Capture(Port.clone())),
            Some(CaptureSignal),
        )?;
        Services.RegisterWithSignal(
            "Memory index",
            Scan,
            Arc::new(Index {
                Port: Port.clone(),
                Upkeep,
                State: Mutex::default(),
            }),
            Some(IndexSignal),
        )?;
        Services.RegisterWithSignal(
            "Memory cleanup",
            Scan,
            Arc::new(Cleanup(Port)),
            Some(CleanupSignal),
        )
    }
    fn Due(&self, Trigger: &TriggerView, Now: u64) -> Result<Option<Occurrence>> {
        if Trigger.TimezoneDatabaseVersion != Calendar::TzdbVersion {
            return Err(Fault::New(
                "Trigger.TimezoneChanged",
                "Timezone database changed; publish a reviewed revision",
            ));
        }
        TriggerPolicy::NotExpired(&Trigger.Definition, Now)?;
        let TriggerSchedule::Cron(Schedule) = &Trigger.Definition.Schedule else {
            return Ok(None);
        };
        let (Some(Nominal), Some(Due)) = (Trigger.NextNominalUnixMs, Trigger.NextDueUnixMs) else {
            return Ok(None);
        };
        if Due > Now {
            return Ok(None);
        }
        let Missed = Now.saturating_sub(Due) > Schedule.GraceSeconds * 1000;
        let State = if Missed {
            match Schedule.MissedPolicy.as_str() {
                "Skip" => "Skipped",
                "Review" => "Missed",
                _ => "Pending",
            }
        } else {
            "Pending"
        };
        let Next = if Schedule.Recurring {
            TriggerPolicy::Next(&Trigger.Definition, Now)?
        } else {
            None
        };
        let Key = format!("cron:{Nominal}");
        let Hash = Digest(
            format!(
                "{}:{}:{Nominal}",
                Trigger.Definition.Id, Trigger.Definition.Revision
            )
            .as_bytes(),
        );
        Ok(Some(Occurrence {
            Nominal,
            State,
            Key,
            Hash,
            Next,
        }))
    }
}

struct Capture(Arc<dyn Maintenance>);
struct Cleanup(Arc<dyn Maintenance>);
#[derive(Default)]
struct IndexState {
    Maintained: Option<Instant>,
    Reported: String,
}
struct Index {
    Port: Arc<dyn Maintenance>,
    Upkeep: Duration,
    State: Mutex<IndexState>,
}

#[async_trait]
impl BackgroundService for Capture {
    async fn Wake(&self, Shutdown: CancellationToken) -> Result<()> {
        // Bound each batch so inference and journal writes can proceed.
        for _ in 0..8 {
            if Shutdown.is_cancelled() || !self.0.Capture().await? {
                break;
            }
        }
        Ok(())
    }
}
#[async_trait]
impl BackgroundService for Cleanup {
    async fn Wake(&self, Shutdown: CancellationToken) -> Result<()> {
        if Shutdown.is_cancelled() {
            return Ok(());
        }
        self.0.Cleanup(&Shutdown).await
    }
}

#[async_trait]
impl BackgroundService for Index {
    async fn Wake(&self, Shutdown: CancellationToken) -> Result<()> {
        while !Shutdown.is_cancelled() && self.Port.Generate(&Shutdown).await? {}
        if Shutdown.is_cancelled() {
            return Ok(());
        }
        let mut State = self.State.lock().await;
        if State
            .Maintained
            .is_none_or(|At| At.elapsed() >= self.Upkeep)
        {
            State.Maintained = Some(Instant::now());
            let Code = match self.Port.Upkeep().await {
                Ok(()) => String::new(),
                Err(Error) => Error.Code,
            };
            if Code != State.Reported && !Code.is_empty() {
                eprintln!("Memory index upkeep: {Code}");
            }
            State.Reported = Code;
        }
        Ok(())
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[derive(Default)]
    struct Counts {
        Captures: AtomicUsize,
        Generations: AtomicUsize,
        Upkeeps: AtomicUsize,
        Cleanups: AtomicUsize,
    }
    #[async_trait]
    impl Maintenance for Counts {
        async fn Capture(&self) -> Result<bool> {
            self.Captures.fetch_add(1, Ordering::SeqCst);
            Ok(true)
        }
        async fn Generate(&self, _: &CancellationToken) -> Result<bool> {
            Ok(self.Generations.fetch_add(1, Ordering::SeqCst) < 2)
        }
        async fn Upkeep(&self) -> Result<()> {
            self.Upkeeps.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn Cleanup(&self, _: &CancellationToken) -> Result<()> {
            self.Cleanups.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    #[tokio::test]
    async fn MemoryBatchesYieldAndRepeatedWakeupsShareTheUpkeepWindow() {
        let Counts = Arc::new(Counts::default());
        let Shutdown = CancellationToken::new();
        let Capturing = Capture(Counts.clone());
        let Cleaning = Cleanup(Counts.clone());
        let Index = Index {
            Port: Counts.clone(),
            Upkeep: Duration::from_secs(60),
            State: Mutex::default(),
        };
        Capturing.Wake(Shutdown.clone()).await.unwrap();
        Index.Wake(Shutdown.clone()).await.unwrap();
        Index.Wake(Shutdown.clone()).await.unwrap();
        Cleaning.Wake(Shutdown.clone()).await.unwrap();
        Shutdown.cancel();
        Capturing.Wake(Shutdown.clone()).await.unwrap();
        Index.Wake(Shutdown.clone()).await.unwrap();
        Cleaning.Wake(Shutdown).await.unwrap();
        assert_eq!(Counts.Captures.load(Ordering::SeqCst), 8);
        assert_eq!(Counts.Generations.load(Ordering::SeqCst), 4);
        assert_eq!(Counts.Upkeeps.load(Ordering::SeqCst), 1);
        assert_eq!(Counts.Cleanups.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn GraceAndMissedPoliciesPreserveTheOccurrenceIdentity() {
        let mut Trigger:TriggerView=serde_json::from_value(json!({
            "Definition": {
                "Id":"timer","Revision":1,"Recipe":{"Id":"r","Revision":1},"WorkspaceId":"work",
                "Schedule":{"Kind":"Cron","Expression":"* * * * *","Timezone":"UTC","Fold":"First",
                    "Gap":"Skip","Recurring":false,"MissedPolicy":"Review","GraceSeconds":1,"JitterSeconds":0},
                "Action":{"Kind":"Workflow","Workflow":"flow","Input":{},"EventPayload":false},
                "Overlap":"Defer","ExpiresAtUnixMs":0
            },
            "Version":1,"State":"Enabled","CreatedAt":"now","UpdatedAt":"now",
            "NextNominalUnixMs":1000,"NextDueUnixMs":1000,"DependencyDigest":"digest",
            "TimezoneDatabaseVersion":Calendar::TzdbVersion
        })).unwrap();
        assert!(Timers.Due(&Trigger, 999).unwrap().is_none());
        let OnTime = Timers.Due(&Trigger, 2000).unwrap().unwrap();
        assert_eq!(OnTime.State, "Pending");
        for (Policy, State) in [
            ("Review", "Missed"),
            ("Skip", "Skipped"),
            ("Once", "Pending"),
        ] {
            let TriggerSchedule::Cron(Schedule) = &mut Trigger.Definition.Schedule else {
                panic!()
            };
            Schedule.MissedPolicy = Policy.into();
            let Late = Timers.Due(&Trigger, 2001).unwrap().unwrap();
            assert_eq!(Late.State, State);
            assert_eq!(Late.Key, OnTime.Key);
            assert_eq!(Late.Hash, OnTime.Hash);
            assert!(Late.Next.is_none());
        }
    }
}
