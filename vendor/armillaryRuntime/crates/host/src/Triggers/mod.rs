//! The persistent service explicitly enables this supervisor. Foreground Hosts do not.
use crate::*;
use ArmillaryCore::{Calendar, digest};
use ArmillaryStore::{PendingTriggerFire, TriggerAdmission, TriggerPublisher};
use serde::{Deserialize, Serialize};
use std::sync::Weak;
mod Api;
mod Validation;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TriggerConfig {
    pub maxActive: u64,
}
pub(crate) struct TriggerManager {
    host: Weak<Host>,
    config: TriggerConfig,
    gate: Mutex<()>,
    tasks: TaskTracker,
    shutdown: CancellationToken,
}
/// Whether a failed admission is the trigger's own fault and pauses it for
/// review. A lost revision race and a storage fault say nothing about it.
fn pausesTrigger(error: &Fault) -> bool {
    error.code != "trigger.conflict" && !crate::Supervision::storageFault(error)
}
pub(crate) fn nowMs() -> Result<u64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .map_err(|error| Fault::new("trigger.clock", error.to_string()))
}
impl Host {
    pub fn startServiceTriggers(self: &Arc<Self>, config: TriggerConfig) -> Result<()> {
        if self.shutdown.is_cancelled() {
            return Err(Fault::new("server.stopping", "Host is stopping"));
        }
        if !(1..=crate::Limits::TRIGGER_ACTIVE_OCCURRENCES).contains(&config.maxActive) {
            return Err(Fault::new(
                "trigger.config",
                format!(
                    "Active occurrence capacity must be 1..{}",
                    crate::Limits::TRIGGER_ACTIVE_OCCURRENCES
                ),
            ));
        }
        let manager = Arc::new(TriggerManager {
            host: Arc::downgrade(self),
            config,
            gate: Mutex::new(()),
            tasks: TaskTracker::new(),
            shutdown: CancellationToken::new(),
        });
        self.triggers
            .set(manager.clone())
            .map_err(|_| Fault::new("trigger.started", "Scheduler is already enabled"))?;
        manager.start();
        Ok(())
    }
    fn triggerService(&self) -> Result<&Arc<TriggerManager>> {
        let service = self.triggers.get().ok_or_else(|| {
            Fault::new(
                "trigger.unavailable",
                "Service triggers require an explicitly configured persistent Host",
            )
        })?;
        if service.shutdown.is_cancelled() || self.shutdown.is_cancelled() {
            return Err(Fault::new("server.stopping", "Host is stopping"));
        }
        Ok(service)
    }
}
impl TriggerManager {
    fn start(self: &Arc<Self>) {
        let manager = self.clone();
        let Some(every) = self
            .host
            .upgrade()
            .map(|host| crate::WakeTimers::period(host.config.intervals.triggerScanMs))
        else {
            return;
        };
        self.tasks.spawn(async move {
            let mut ticks = tokio::time::interval(every);
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {biased; _=manager.shutdown.cancelled()=>break,_=ticks.tick()=>{}}
                let Some(host) = manager.host.upgrade() else {
                    break;
                };
                if let Err(error) = manager.tick(&host).await {
                    eprintln!("Trigger scan failed: {}", error.code);
                }
            }
        });
    }
    pub(crate) async fn stop(&self) {
        self.shutdown.cancel();
        self.tasks.close();
        if tokio::time::timeout(Duration::from_secs(5), self.tasks.wait())
            .await
            .is_err()
        {
            eprintln!("Trigger shutdown deadline reached; admissions remain durable");
        }
    }
    async fn tick(&self, host: &Arc<Host>) -> Result<()> {
        let _gate = self.gate.lock().await;
        if self.shutdown.is_cancelled() {
            return Ok(());
        }
        let now = nowMs()?;
        for row in host.store.scanTriggers().await? {
            if self.shutdown.is_cancelled() {
                break;
            }
            // Each trigger is decided alone, and only a fault of the trigger itself
            // pauses it: an unreadable record or a storage fault leaves it as it is
            // for the next scan.
            let settled = match &row.record {
                Err(error) => Err(error.clone()),
                Ok(trigger) if trigger.state != "enabled" => Ok(()),
                Ok(trigger) => match self.tickTrigger(host, trigger, now).await {
                    Err(error) if pausesTrigger(&error) => {
                        host.store
                            .triggerError(&trigger.definition.id, trigger.version, &error)
                            .await
                    }
                    Err(error) if error.code == "trigger.conflict" => Ok(()),
                    result => result,
                },
            };
            if let Err(error) = settled {
                eprintln!("Trigger {} scan failed: {}", row.key, error.code);
            }
        }
        for row in host.store.pendingTriggerFires().await? {
            if self.shutdown.is_cancelled() {
                break;
            }
            let settled = match &row.record {
                Err(error) => Err(error.clone()),
                Ok(pending) => match self.dispatch(host, pending).await {
                    Err(error) if error.code == "server.stopping" => return Err(error),
                    Err(error) if !crate::Supervision::storageFault(&error) => {
                        host.store
                            .finishTriggerFire(&pending.view.id, None, Some(&error))
                            .await
                    }
                    result => result,
                },
            };
            if let Err(error) = settled {
                eprintln!("Trigger fire {} dispatch failed: {}", row.key, error.code);
            }
        }
        Ok(())
    }
    async fn tickTrigger(&self, host: &Host, trigger: &TriggerView, now: u64) -> Result<()> {
        if trigger.timezoneDatabaseVersion != Calendar::TZDB_VERSION {
            return Err(Fault::new(
                "trigger.timezoneChanged",
                "Timezone database changed; publish a reviewed revision",
            ));
        }
        Validation::notExpired(&trigger.definition, now)?;
        let TriggerSchedule::Cron(schedule) = &trigger.definition.schedule else {
            return Ok(());
        };
        let (Some(nominal), Some(due)) = (trigger.nextNominalUnixMs, trigger.nextDueUnixMs) else {
            return Ok(());
        };
        if due > now {
            return Ok(());
        }
        let missed = now.saturating_sub(due) > schedule.graceSeconds * 1000;
        let state = if missed {
            match schedule.missedPolicy.as_str() {
                "skip" => "skipped",
                "review" => "missed",
                _ => "pending",
            }
        } else {
            "pending"
        };
        let next = if schedule.recurring {
            Validation::next(&trigger.definition, now)?
        } else {
            None
        };
        let key = format!("cron:{nominal}");
        let hash = digest(
            format!(
                "{}:{}:{nominal}",
                trigger.definition.id, trigger.definition.revision
            )
            .as_bytes(),
        );
        host.store
            .admitTrigger(TriggerAdmission {
                trigger,
                occurrenceKey: &key,
                requestHash: &hash,
                payload: &Value::Null,
                nominalMs: nominal,
                nowMs: now,
                state,
                next,
                maxActive: self.config.maxActive,
            })
            .await?;
        Ok(())
    }
    async fn dispatch(&self, host: &Arc<Host>, pending: &PendingTriggerFire) -> Result<()> {
        let request = Validation::runRequest(&pending.definition, &pending.payload)?;
        if let Some(session) = &pending.view.sessionId
            && let Some(run) = host
                .store
                .lookupRun(session, &pending.view.id, &request)
                .await?
        {
            return host
                .store
                .finishTriggerFire(&pending.view.id, Some(&run.id), None)
                .await;
        }
        let (_, fingerprint) = host
            .triggerSnapshot(&pending.definition, "triggerDependency")
            .await?;
        if fingerprint != pending.dependencyDigest {
            return Err(Fault::new(
                "trigger.dependencyChanged",
                "Published trigger dependencies changed; publish a reviewed revision",
            ));
        }
        let (snapshot, _) = host
            .triggerSnapshot(&pending.definition, &pending.sessionKey)
            .await?;
        let caller = match &pending.publisher {
            Some(TriggerPublisher::LocalOwner) => Caller::LocalOwner,
            Some(TriggerPublisher::Key { principalId, keyId }) => {
                let (caller, _) = host.keyCaller(keyId).await?;
                if caller.principalId() != Some(principalId.as_str()) {
                    return Err(Fault::new(
                        "auth.keyInvalid",
                        "Trigger publisher identity changed",
                    ));
                }
                caller
            }
            None => {
                return Err(Fault::new(
                    "trigger.invalid",
                    "Republish this trigger to bind its execution authority",
                ));
            }
        };
        host.authorizeTrigger(&caller, &pending.definition).await?;
        let session = host.store.createTriggerSession(pending, &snapshot).await?;
        if self.shutdown.is_cancelled() {
            return Err(Fault::new("server.stopping", "Scheduler is stopping"));
        }
        let run = host
            .startRunFrom(
                &caller,
                ExecutionActor::Trigger(TriggerActor {
                    kind: "trigger".into(),
                    triggerId: pending.view.triggerId.clone(),
                    revision: pending.view.revision,
                    fireId: pending.view.id.clone(),
                }),
                &session,
                &pending.view.id,
                request,
            )
            .await?;
        host.store
            .finishTriggerFire(&pending.view.id, Some(&run.id), None)
            .await
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn onlyAFaultOfTheTriggerItselfPausesIt() {
        assert!(pausesTrigger(&Fault::new("trigger.expired", "late")));
        assert!(pausesTrigger(&Fault::new(
            "trigger.timezoneChanged",
            "tzdb"
        )));
        assert!(!pausesTrigger(&Fault::new("trigger.conflict", "raced")));
        assert!(!pausesTrigger(&Fault::new("storage.failure", "busy")));
    }
}
