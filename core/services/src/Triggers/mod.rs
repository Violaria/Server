//! The persistent service explicitly enables this supervisor. Foreground Hosts do not.
use crate::*;
use ArmillaryServerPorts::{Calendar, Digest};
use ArmillaryStore::{PendingTriggerFire, TriggerAdmission, TriggerPublisher};
use serde::{Deserialize, Serialize};
use std::sync::Weak;
mod Api;
mod Mail;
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
    /// When each mail trigger last asked its mailbox.
    MailPolls: std::sync::Mutex<std::collections::HashMap<String, u64>>,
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
impl ServerCore {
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
            Shutdown: self.Shutdown.child_token(),
            MailPolls: Default::default(),
        });
        let mut Services = ArmillaryServerPorts::Orchestration::BackgroundServices::default();
        self.Executors.Schedule.Triggers(
            &mut Services,
            WakeTimers::Period(self.Config.Intervals.TriggerScanMs),
            Manager.clone(),
        )?;
        self.Triggers
            .set(Manager.clone())
            .map_err(|_| Fault::New("Trigger.Started", "Scheduler is already enabled"))?;
        Background::Start(Services, &Manager.Tasks, &Manager.Shutdown);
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
#[async_trait::async_trait]
impl ArmillaryServerPorts::Orchestration::BackgroundService for TriggerManager {
    async fn Wake(&self, Shutdown: CancellationToken) -> Result<()> {
        if Shutdown.is_cancelled() {
            return Ok(());
        }
        if let Some(Host) = self.Host.upgrade() {
            self.Tick(&Host).await?;
        }
        Ok(())
    }
}
impl TriggerManager {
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
        if let TriggerSchedule::Mail(Schedule) = &Trigger.Definition.Schedule {
            return self.WatchMail(Host, Trigger, Schedule, Now).await;
        }
        let Some(ArmillaryServerPorts::Orchestration::Occurrence {
            Nominal,
            State,
            Key,
            Hash,
            Next,
        }) = Host.Executors.Schedule.Due(Trigger, Now)?
        else {
            return Ok(());
        };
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
        let Caller = match &Pending.Publisher {
            Some(TriggerPublisher::LocalOwner) => Caller::LocalOwner,
            Some(TriggerPublisher::Key { PrincipalId, KeyId }) => {
                let (Caller, _) = Host.Identity.KeyCaller(KeyId).await?;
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
        let (_, Fingerprint) = Host
            .Configuration
            .TriggerSnapshotFor(&Pending.Definition, "triggerDependency", Caller.Owner())
            .await?;
        if Fingerprint != Pending.DependencyDigest {
            return Err(Fault::New(
                "Trigger.DependencyChanged",
                "Published trigger dependencies changed; publish a reviewed revision",
            ));
        }
        let (Snapshot, _) = Host
            .Configuration
            .TriggerSnapshotFor(&Pending.Definition, &Pending.SessionKey, Caller.Owner())
            .await?;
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
