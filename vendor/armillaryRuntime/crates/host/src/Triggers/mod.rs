//! The persistent service explicitly enables this supervisor. Foreground Hosts do not.
use crate::*;
use ArmillaryCore::{Calendar, Digest};
use ArmillaryStore::{PendingTriggerFire, TriggerAdmission, TriggerPublisher};
use serde::{Deserialize, Serialize};
use std::sync::Weak;
mod Api;
mod Validation;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TriggerConfig {
    pub MaxActive: u64,
}
pub(crate) struct TriggerManager {
    Host: Weak<Host>,
    Config: TriggerConfig,
    Gate: Mutex<()>,
    Tasks: TaskTracker,
    Shutdown: CancellationToken,
}
/// Whether a failed admission is the trigger's own fault and pauses it for
/// review. A lost revision race and a storage fault say nothing about it.
fn PausesTrigger(Error: &Fault) -> bool {
    Error.Code != "Trigger.Conflict" && !crate::Supervision::StorageFault(Error)
}
pub(crate) fn NowMs() -> Result<u64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|Duration| Duration.as_millis() as u64)
        .map_err(|Error| Fault::New("Trigger.Clock", Error.to_string()))
}
impl Host {
    pub fn StartServiceTriggers(self: &Arc<Self>, Config: TriggerConfig) -> Result<()> {
        if self.Shutdown.is_cancelled() {
            return Err(Fault::New("Server.Stopping", "Host is stopping"));
        }
        if !(1..=crate::Limits::TriggerActiveOccurrences).contains(&Config.MaxActive) {
            return Err(Fault::New(
                "Trigger.Config",
                format!(
                    "Active occurrence capacity must be 1..{}",
                    crate::Limits::TriggerActiveOccurrences
                ),
            ));
        }
        let Manager = Arc::new(TriggerManager {
            Host: Arc::downgrade(self),
            Config,
            Gate: Mutex::new(()),
            Tasks: TaskTracker::new(),
            Shutdown: CancellationToken::new(),
        });
        self.Triggers
            .set(Manager.clone())
            .map_err(|_| Fault::New("Trigger.Started", "Scheduler is already enabled"))?;
        Manager.Start();
        Ok(())
    }
    fn TriggerService(&self) -> Result<&Arc<TriggerManager>> {
        let Service = self.Triggers.get().ok_or_else(|| {
            Fault::New(
                "Trigger.Unavailable",
                "Service triggers require an explicitly configured persistent Host",
            )
        })?;
        if Service.Shutdown.is_cancelled() || self.Shutdown.is_cancelled() {
            return Err(Fault::New("Server.Stopping", "Host is stopping"));
        }
        Ok(Service)
    }
}
impl TriggerManager {
    fn Start(self: &Arc<Self>) {
        let Manager = self.clone();
        let Some(Every) = self
            .Host
            .upgrade()
            .map(|Host| crate::WakeTimers::Period(Host.Config.Intervals.TriggerScanMs))
        else {
            return;
        };
        self.Tasks.spawn(async move {
            let mut Ticks = tokio::time::interval(Every);
            Ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {biased; _=Manager.Shutdown.cancelled()=>break,_=Ticks.tick()=>{}}
                let Some(Host) = Manager.Host.upgrade() else {
                    break;
                };
                if let Err(Error) = Manager.Tick(&Host).await {
                    eprintln!("Trigger scan failed: {}", Error.Code);
                }
            }
        });
    }
    pub(crate) async fn Stop(&self) {
        self.Shutdown.cancel();
        self.Tasks.close();
        if tokio::time::timeout(Duration::from_secs(5), self.Tasks.wait())
            .await
            .is_err()
        {
            eprintln!("Trigger shutdown deadline reached; admissions remain durable");
        }
    }
    async fn Tick(&self, Host: &Arc<Host>) -> Result<()> {
        let _Gate = self.Gate.lock().await;
        if self.Shutdown.is_cancelled() {
            return Ok(());
        }
        let Now = NowMs()?;
        for Row in Host.Store.ScanTriggers().await? {
            if self.Shutdown.is_cancelled() {
                break;
            }
            // Each trigger is decided alone, and only a fault of the trigger itself
            // pauses it: an unreadable record or a storage fault leaves it as it is
            // for the next scan.
            let Settled = match &Row.Record {
                Err(Error) => Err(Error.clone()),
                Ok(Trigger) if Trigger.State != "Enabled" => Ok(()),
                Ok(Trigger) => match self.TickTrigger(Host, Trigger, Now).await {
                    Err(Error) if PausesTrigger(&Error) => {
                        Host.Store
                            .TriggerError(&Trigger.Definition.Id, Trigger.Version, &Error)
                            .await
                    }
                    Err(Error) if Error.Code == "Trigger.Conflict" => Ok(()),
                    Result => Result,
                },
            };
            if let Err(Error) = Settled {
                eprintln!("Trigger {} scan failed: {}", Row.Key, Error.Code);
            }
        }
        for Row in Host.Store.PendingTriggerFires().await? {
            if self.Shutdown.is_cancelled() {
                break;
            }
            let Settled = match &Row.Record {
                Err(Error) => Err(Error.clone()),
                Ok(Pending) => match self.Dispatch(Host, Pending).await {
                    Err(Error) if Error.Code == "Server.Stopping" => return Err(Error),
                    Err(Error) if !crate::Supervision::StorageFault(&Error) => {
                        Host.Store
                            .FinishTriggerFire(&Pending.View.Id, None, Some(&Error))
                            .await
                    }
                    Result => Result,
                },
            };
            if let Err(Error) = Settled {
                eprintln!("Trigger fire {} dispatch failed: {}", Row.Key, Error.Code);
            }
        }
        Ok(())
    }
    async fn TickTrigger(&self, Host: &Host, Trigger: &TriggerView, Now: u64) -> Result<()> {
        if Trigger.TimezoneDatabaseVersion != Calendar::TzdbVersion {
            return Err(Fault::New(
                "Trigger.TimezoneChanged",
                "Timezone database changed; publish a reviewed revision",
            ));
        }
        Validation::NotExpired(&Trigger.Definition, Now)?;
        let TriggerSchedule::Cron(Schedule) = &Trigger.Definition.Schedule else {
            return Ok(());
        };
        let (Some(Nominal), Some(Due)) = (Trigger.NextNominalUnixMs, Trigger.NextDueUnixMs) else {
            return Ok(());
        };
        if Due > Now {
            return Ok(());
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
            Validation::Next(&Trigger.Definition, Now)?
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
        Host.Store
            .AdmitTrigger(TriggerAdmission {
                Trigger,
                OccurrenceKey: &Key,
                RequestHash: &Hash,
                Payload: &Value::Null,
                NominalMs: Nominal,
                NowMs: Now,
                State,
                Next,
                MaxActive: self.Config.MaxActive,
            })
            .await?;
        Ok(())
    }
    async fn Dispatch(&self, Host: &Arc<Host>, Pending: &PendingTriggerFire) -> Result<()> {
        let Request = Validation::RunRequest(&Pending.Definition, &Pending.Payload)?;
        if let Some(Session) = &Pending.View.SessionId
            && let Some(Run) = Host
                .Store
                .LookupRun(Session, &Pending.View.Id, &Request)
                .await?
        {
            return Host
                .Store
                .FinishTriggerFire(&Pending.View.Id, Some(&Run.Id), None)
                .await;
        }
        let (_, Fingerprint) = Host
            .TriggerSnapshot(&Pending.Definition, "triggerDependency")
            .await?;
        if Fingerprint != Pending.DependencyDigest {
            return Err(Fault::New(
                "Trigger.DependencyChanged",
                "Published trigger dependencies changed; publish a reviewed revision",
            ));
        }
        let (Snapshot, _) = Host
            .TriggerSnapshot(&Pending.Definition, &Pending.SessionKey)
            .await?;
        let Caller = match &Pending.Publisher {
            Some(TriggerPublisher::LocalOwner) => Caller::LocalOwner,
            Some(TriggerPublisher::Key { PrincipalId, KeyId }) => {
                let (Caller, _) = Host.KeyCaller(KeyId).await?;
                if Caller.PrincipalId() != Some(PrincipalId.as_str()) {
                    return Err(Fault::New(
                        "Auth.KeyInvalid",
                        "Trigger publisher identity changed",
                    ));
                }
                Caller
            }
            None => {
                return Err(Fault::New(
                    "Trigger.Invalid",
                    "Republish this trigger to bind its execution authority",
                ));
            }
        };
        Host.AuthorizeTrigger(&Caller, &Pending.Definition).await?;
        let Session = Host.Store.CreateTriggerSession(Pending, &Snapshot).await?;
        if self.Shutdown.is_cancelled() {
            return Err(Fault::New("Server.Stopping", "Scheduler is stopping"));
        }
        let Run = Host
            .StartRunFrom(
                &Caller,
                ExecutionActor::Trigger(TriggerActor {
                    Kind: "Trigger".into(),
                    TriggerId: Pending.View.TriggerId.clone(),
                    Revision: Pending.View.Revision,
                    FireId: Pending.View.Id.clone(),
                }),
                &Session,
                &Pending.View.Id,
                Request,
            )
            .await?;
        Host.Store
            .FinishTriggerFire(&Pending.View.Id, Some(&Run.Id), None)
            .await
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn OnlyAFaultOfTheTriggerItselfPausesIt() {
        assert!(PausesTrigger(&Fault::New("Trigger.Expired", "late")));
        assert!(PausesTrigger(&Fault::New(
            "Trigger.TimezoneChanged",
            "tzdb"
        )));
        assert!(!PausesTrigger(&Fault::New("Trigger.Conflict", "raced")));
        assert!(!PausesTrigger(&Fault::New("Storage.Failure", "busy")));
    }
}
