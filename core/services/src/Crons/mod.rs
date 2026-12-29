use crate::*;
use serde::{Deserialize, Serialize};
mod Tools;
pub(crate) use Tools::CronTools;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionCronConfig {
    /// Exact Recipe IDs for both Session and service timers. An omitted list preserves existing installations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub AllowedRecipes: Option<Vec<String>>,
    pub Descriptions: BTreeMap<String, String>,
}
impl SessionCronConfig {
    pub(super) fn RequireTimer(&self, Recipe: &str) -> Result<()> {
        if self
            .AllowedRecipes
            .as_ref()
            .is_some_and(|Ids| !Ids.iter().any(|Id| Id == Recipe))
        {
            return Err(Fault::New(
                "Cron.Unavailable",
                "Timed wakeups are disabled for this Recipe",
            ));
        }
        Ok(())
    }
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
        let Owner = self.Identity.Reach(Caller, Session).await?;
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
        self.Config
            .SessionCron
            .as_ref()
            .ok_or_else(|| Fault::New("Cron.Unavailable", "Session Cron tools are not configured"))?
            .RequireTimer(&Owner.Recipe.Id)?;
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
        let Owner = self.Identity.Reach(Caller, Session).await?;
        if Request.Action == "Run"
            && let Some(Config) = &self.Config.SessionCron
        {
            Config.RequireTimer(&Owner.Recipe.Id)?;
        }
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

pub(super) struct SessionCrons(pub(super) Store, pub(super) Option<Vec<String>>);
#[async_trait::async_trait]
impl ArmillaryServerPorts::Orchestration::BackgroundService for SessionCrons {
    async fn Wake(&self, Shutdown: CancellationToken) -> Result<()> {
        if Shutdown.is_cancelled() {
            return Ok(());
        }
        self.0.TickScopedCrons(NowMs()?, self.1.as_deref()).await
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn TimerGrantsAreExactAndOptional() {
        let mut Policy = SessionCronConfig {
            Descriptions: BTreeMap::new(),
            AllowedRecipes: None,
        };
        assert!(Policy.RequireTimer("Other").is_ok());
        Policy.AllowedRecipes = Some(vec!["Butler".into()]);
        assert!(Policy.RequireTimer("Butler").is_ok());
        assert!(Policy.RequireTimer("Butler@Branch").is_err());
        assert!(Policy.RequireTimer("Other").is_err());
        Policy.AllowedRecipes = Some(vec![]);
        assert!(Policy.RequireTimer("Butler").is_err());
    }
}
