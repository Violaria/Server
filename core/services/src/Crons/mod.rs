use crate::*;
use serde::{Deserialize, Serialize};
mod Tools;
pub(crate) use Tools::CronTools;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionCronConfig {
    pub Descriptions: BTreeMap<String, String>,
}
impl SessionCronConfig {
    pub fn Validate(&self) -> Result<()> {
        let Names = ["CronCreate", "CronList", "CronDelete"];
        if self.Descriptions.len() != 3
            || Names.iter().any(|Name| {
                self.Descriptions.get(*Name).is_none_or(|Value| {
                    Value.trim().is_empty() || Value.len() > crate::Limits::DescriptionBytes
                })
            })
        {
            return Err(Fault::New(
                "Cron.Config",
                "Configure bounded descriptions for CronCreate, CronList and CronDelete",
            ));
        }
        Ok(())
    }
}
fn NowMs() -> Result<u64> {
    super::Triggers::NowMs()
}
impl ServerCore {
    pub async fn Crons(&self, Caller: &Caller, Session: &str) -> Result<SessionCronList> {
        self.Identity.Reach(Caller, Session).await?;
        self.Store.Crons(Session).await
    }
    pub async fn Cron(
        &self,
        Caller: &Caller,
        Session: &str,
        Task: &str,
    ) -> Result<SessionCronView> {
        self.Identity.Reach(Caller, Session).await?;
        self.Store.Cron(Session, Task).await
    }
    pub async fn CreateCron(
        &self,
        Caller: &Caller,
        Session: &str,
        Key: &str,
        Request: SessionCronRequest,
    ) -> Result<SessionCronView> {
        self.Identity.Reach(Caller, Session).await?;
        if Key.starts_with("tool:") {
            return Err(Fault::New(
                "Idempotency.Reserved",
                "Tool submission keys are reserved",
            ));
        }
        if self.Shutdown.is_cancelled() {
            return Err(Fault::New("Server.Stopping", "Host is stopping"));
        }
        // Confirm an uncertain original receipt even if configuration was disabled afterward.
        if let Some(View) = self.Store.LookupCron(Session, Key, &Request).await? {
            return Ok(View);
        }
        if self.Config.SessionCron.is_none() {
            return Err(Fault::New(
                "Cron.Unavailable",
                "Session Cron tools are not configured",
            ));
        }
        self.Store
            .CreateCronFrom(Session, Key, &Request, NowMs()?, None, Some(Caller))
            .await
    }
    pub async fn DeleteCron(
        &self,
        Caller: &Caller,
        Session: &str,
        Task: &str,
    ) -> Result<SessionCronView> {
        self.Identity.Reach(Caller, Session).await?;
        self.Store.DeleteCron(Session, Task, None).await
    }
    pub async fn DecideCron(
        &self,
        Caller: &Caller,
        Session: &str,
        Task: &str,
        Request: SessionCronDecision,
    ) -> Result<SessionCronView> {
        self.Identity.Reach(Caller, Session).await?;
        self.Store
            .DecideCron(Session, Task, &Request, NowMs()?)
            .await
    }
    pub async fn CronFires(
        &self,
        Caller: &Caller,
        Session: &str,
        Task: &str,
        Before: Option<u64>,
    ) -> Result<SessionCronFirePage> {
        self.Identity.Reach(Caller, Session).await?;
        self.Store.CronFires(Session, Task, Before).await
    }
}

pub(super) struct SessionCrons(pub(super) Store);
#[async_trait::async_trait]
impl ArmillaryServerPorts::Orchestration::BackgroundService for SessionCrons {
    async fn Wake(&self, Shutdown: CancellationToken) -> Result<()> {
        if Shutdown.is_cancelled() {
            return Ok(());
        }
        self.0.TickCrons(NowMs()?).await
    }
}
