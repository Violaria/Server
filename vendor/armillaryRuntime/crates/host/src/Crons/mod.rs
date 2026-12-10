use crate::*;
use serde::{Deserialize, Serialize};
mod Tools;
pub(crate) use Tools::CronTools;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SessionCronConfig {
    pub descriptions: BTreeMap<String, String>,
}
impl SessionCronConfig {
    pub fn validate(&self) -> Result<()> {
        let names = ["CronCreate", "CronList", "CronDelete"];
        if self.descriptions.len() != 3
            || names.iter().any(|name| {
                self.descriptions.get(*name).is_none_or(|value| {
                    value.trim().is_empty() || value.len() > crate::Limits::DESCRIPTION_BYTES
                })
            })
        {
            return Err(Fault::new(
                "cron.config",
                "Configure bounded descriptions for CronCreate, CronList and CronDelete",
            ));
        }
        Ok(())
    }
}
fn nowMs() -> Result<u64> {
    super::Triggers::nowMs()
}
impl Host {
    pub async fn crons(&self, caller: &Caller, session: &str) -> Result<SessionCronList> {
        self.reach(caller, session).await?;
        self.store.crons(session).await
    }
    pub async fn cron(
        &self,
        caller: &Caller,
        session: &str,
        task: &str,
    ) -> Result<SessionCronView> {
        self.reach(caller, session).await?;
        self.store.cron(session, task).await
    }
    pub async fn createCron(
        &self,
        caller: &Caller,
        session: &str,
        key: &str,
        request: SessionCronRequest,
    ) -> Result<SessionCronView> {
        self.reach(caller, session).await?;
        if key.starts_with("tool:") {
            return Err(Fault::new(
                "idempotency.reserved",
                "Tool submission keys are reserved",
            ));
        }
        if self.shutdown.is_cancelled() {
            return Err(Fault::new("server.stopping", "Host is stopping"));
        }
        // Confirm an uncertain original receipt even if configuration was disabled afterward.
        if let Some(view) = self.store.lookupCron(session, key, &request).await? {
            return Ok(view);
        }
        if self.config.sessionCron.is_none() {
            return Err(Fault::new(
                "cron.unavailable",
                "Session Cron tools are not configured",
            ));
        }
        self.store
            .createCronFrom(session, key, &request, nowMs()?, None, Some(caller))
            .await
    }
    pub async fn deleteCron(
        &self,
        caller: &Caller,
        session: &str,
        task: &str,
    ) -> Result<SessionCronView> {
        self.reach(caller, session).await?;
        self.store.deleteCron(session, task, None).await
    }
    pub async fn decideCron(
        &self,
        caller: &Caller,
        session: &str,
        task: &str,
        request: SessionCronDecision,
    ) -> Result<SessionCronView> {
        self.reach(caller, session).await?;
        self.store
            .decideCron(session, task, &request, nowMs()?)
            .await
    }
    pub async fn cronFires(
        &self,
        caller: &Caller,
        session: &str,
        task: &str,
        before: Option<u64>,
    ) -> Result<SessionCronFirePage> {
        self.reach(caller, session).await?;
        self.store.cronFires(session, task, before).await
    }
    pub(crate) fn startSessionCrons(self: &Arc<Self>) {
        if self.config.sessionCron.is_none() {
            return;
        }
        let weak = Arc::downgrade(self);
        let shutdown = self.shutdown.clone();
        let intervals = self.config.intervals;
        self.tasks.spawn(async move {
            let mut ticks =
                tokio::time::interval(crate::WakeTimers::period(intervals.sessionCronMs));
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {biased;_=shutdown.cancelled()=>break,_=ticks.tick()=>{}}
                let Some(host) = weak.upgrade() else { break };
                match nowMs() {
                    Ok(now) => {
                        if let Err(error) = host.store.tickCrons(now).await {
                            eprintln!("Session Cron scan: {}", error.code);
                        }
                    }
                    Err(error) => eprintln!("Session Cron clock: {}", error.code),
                }
            }
        });
    }
}
