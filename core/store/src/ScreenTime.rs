//! How long the Sessions of an owner listened to speech and operated phones
//! and computer screens, and the allowances that end both.
use super::*;
use ArmillaryProtocol::{
    ScreenPicturesCleared, ScreenTime, ScreenTimeScope, ScreenTimeUpdate, ScreenTimeUse,
};
use std::time::Duration;

const Hour: u64 = 3_600_000;
const Week: u64 = 7 * 24;
/// Hours an entry is kept after it left every allowance.
const Kept: u64 = 5 * Week;
const Minute: u64 = 60_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScreenActivity {
    Listen,
    Operate,
}
impl ScreenActivity {
    fn Name(self) -> &'static str {
        match self {
            Self::Listen => "Listen",
            Self::Operate => "Operate",
        }
    }
}
fn Now() -> u64 {
    crate::MemoryFederation::NowMs() / Hour
}
fn Count(Value: i64) -> Result<u64> {
    u64::try_from(Value)
        .map_err(|_| Fault::New("ScreenTime.Invalid", "A stored screen time is invalid"))
}

impl Store {
    /// Time of a Session that is gone counts for its owner alone.
    pub async fn ChargeScreenTime(
        &self,
        Owner: &str,
        Session: &str,
        Kind: ScreenActivity,
        Spent: Duration,
    ) -> Result<()> {
        let Spent = i64::try_from(Spent.as_millis()).map_err(Database)?;
        if Spent == 0 {
            return Ok(());
        }
        let Now = Now();
        let mut Tx = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        sqlx::query("INSERT INTO ScreenTime(Owner,SessionId,Kind,Hour,Milliseconds) VALUES(?,COALESCE((SELECT Id FROM Sessions WHERE Id=?),''),?,?,?) ON CONFLICT(Owner,SessionId,Kind,Hour) DO UPDATE SET Milliseconds=Milliseconds+excluded.Milliseconds")
            .bind(Owner)
            .bind(Session)
            .bind(Kind.Name())
            .bind(Now as i64)
            .bind(Spent)
            .execute(&mut **Tx)
            .await
            .map_err(Database)?;
        sqlx::query("DELETE FROM ScreenTime WHERE Hour<?")
            .bind(Now.saturating_sub(Kept) as i64)
            .execute(&mut **Tx)
            .await
            .map_err(Database)?;
        Tx.Commit().await.map_err(Database)?;
        Ok(())
    }
    /// The allowances of an owner with what the last seven days used.
    pub async fn ScreenTime(&self, Owner: &str) -> Result<ScreenTime> {
        let Row = sqlx::query(
            "SELECT Revision,WeekMinutes,SessionMinutes FROM ScreenAllowances WHERE Owner=?",
        )
        .bind(Owner)
        .fetch_optional(&self.Pool)
        .await
        .map_err(Database)?;
        let Used = |Kind: ScreenActivity| {
            sqlx::query_scalar::<_, i64>("SELECT COALESCE(SUM(Milliseconds),0) FROM ScreenTime WHERE Owner=? AND Kind=? AND Hour>?")
                .bind(Owner)
                .bind(Kind.Name())
                .bind(Now().saturating_sub(Week) as i64)
                .fetch_one(&self.Pool)
        };
        let Minutes = |Name: &str| {
            Row.as_ref()
                .and_then(|Row| Row.get::<Option<i64>, _>(Name))
                .map(Count)
                .transpose()
        };
        Ok(ScreenTime {
            Revision: Row
                .as_ref()
                .map_or(Ok(0), |Row| Count(Row.get("Revision")))?,
            WeekMinutes: Minutes("WeekMinutes")?,
            SessionMinutes: Minutes("SessionMinutes")?,
            ListenMs: Count(Used(ScreenActivity::Listen).await.map_err(Database)?)?,
            OperateMs: Count(Used(ScreenActivity::Operate).await.map_err(Database)?)?,
        })
    }
    pub async fn SetScreenTime(
        &self,
        Owner: &str,
        Update: &ScreenTimeUpdate,
    ) -> Result<ScreenTime> {
        let mut Tx = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Current: Option<i64> =
            sqlx::query_scalar("SELECT Revision FROM ScreenAllowances WHERE Owner=?")
                .bind(Owner)
                .fetch_optional(&mut **Tx)
                .await
                .map_err(Database)?;
        let Current = Current.map_or(Ok(0), Count)?;
        if Current != Update.ExpectedRevision {
            return Err(Fault::New(
                "ScreenTime.RevisionConflict",
                "The allowances changed since they were read",
            )
            .Param("CurrentRevision", Current));
        }
        sqlx::query("INSERT OR REPLACE INTO ScreenAllowances(Owner,Revision,WeekMinutes,SessionMinutes) VALUES(?,?,?,?)")
            .bind(Owner)
            .bind((Current + 1) as i64)
            .bind(Update.WeekMinutes.map(|Minutes| Minutes as i64))
            .bind(Update.SessionMinutes.map(|Minutes| Minutes as i64))
            .execute(&mut **Tx)
            .await
            .map_err(Database)?;
        Tx.Commit().await.map_err(Database)?;
        self.ScreenTime(Owner).await
    }
    /// The allowance nearest to its end, when the owner set one.
    pub async fn ScreenAllowance(
        &self,
        Owner: &str,
        Session: &str,
    ) -> Result<Option<ScreenTimeUse>> {
        let Time = self.ScreenTime(Owner).await?;
        let mut Uses = Vec::new();
        if let Some(Minutes) = Time.WeekMinutes {
            Uses.push(ScreenTimeUse {
                Scope: ScreenTimeScope::Week,
                UsedMs: Time.ListenMs + Time.OperateMs,
                LimitMs: Minutes * Minute,
            });
        }
        if let Some(Minutes) = Time.SessionMinutes {
            let Used: i64 = sqlx::query_scalar(
                "SELECT COALESCE(SUM(Milliseconds),0) FROM ScreenTime WHERE Owner=? AND SessionId=?",
            )
            .bind(Owner)
            .bind(Session)
            .fetch_one(&self.Pool)
            .await
            .map_err(Database)?;
            Uses.push(ScreenTimeUse {
                Scope: ScreenTimeScope::Session,
                UsedMs: Count(Used)?,
                LimitMs: Minutes * Minute,
            });
        }
        Ok(Uses
            .into_iter()
            .min_by_key(|Use| Use.LimitMs.saturating_sub(Use.UsedMs)))
    }
    /// Deletes the pictures of phones and computer screens a Session kept. Its
    /// messages keep naming them and its record of actions stays.
    pub async fn ClearScreenPictures(&self, Session: &str) -> Result<ScreenPicturesCleared> {
        if !self.SessionExists(Session).await? {
            return Err(Fault::New("Session.NotFound", "Session does not exist"));
        }
        let mut Tx = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Removed = sqlx::query("DELETE FROM Artifacts WHERE SessionId=? AND (json_extract(Body,'$.Metadata.Origin') GLOB 'Phone*' OR json_extract(Body,'$.Metadata.Origin') GLOB 'Screen*')")
            .bind(Session)
            .execute(&mut **Tx)
            .await
            .map_err(Database)?
            .rows_affected();
        Tx.Commit().await.map_err(Database)?;
        if Removed > 0 {
            self.CollectOrphans(Duration::from_secs(60)).await?;
        }
        Ok(ScreenPicturesCleared { Count: Removed })
    }
}
