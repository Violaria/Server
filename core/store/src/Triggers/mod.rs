//! Transactional occurrence admission. The Host owns policy and execution.
use super::*;
mod Admission;
mod Fires;
pub use Admission::TriggerAdmission;

const ViewQuery: &str = "SELECT t.*,d.Body,d.DependencyDigest,d.TzdbVersion FROM Triggers t JOIN TriggerDefinitions d ON d.TriggerId=t.Id AND d.Revision=t.Revision";

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(tag = "Kind", deny_unknown_fields)]
pub enum TriggerPublisher {
    LocalOwner,
    Key { PrincipalId: String, KeyId: String },
}
impl TriggerPublisher {
    pub fn PrincipalId(&self) -> Option<&str> {
        match self {
            Self::LocalOwner => None,
            Self::Key { PrincipalId, .. } => Some(PrincipalId),
        }
    }
}

pub struct PendingTriggerFire {
    pub Publisher: Option<TriggerPublisher>,
    pub View: TriggerFireView,
    pub Definition: TriggerDefinition,
    pub DependencyDigest: String,
    pub Payload: Value,
    pub SessionKey: String,
}

fn Missing() -> Fault {
    Fault::New("Trigger.NotFound", "Trigger or owned occurrence is absent")
}
fn Conflict() -> Fault {
    Fault::New("Trigger.Conflict", "Trigger version or lifecycle changed")
}
fn View(Row: &SqliteRow) -> Result<TriggerView> {
    Ok(TriggerView {
        Definition: Decode(Row.get("Body"))?,
        Version: Row.get::<i64, _>("Version") as u64,
        State: Row.get("State"),
        CreatedAt: Row.get("CreatedAt"),
        UpdatedAt: Row.get("UpdatedAt"),
        NextNominalUnixMs: Row
            .get::<Option<i64>, _>("NextNominalMs")
            .map(|Number| Number as u64),
        NextDueUnixMs: Row
            .get::<Option<i64>, _>("NextDueMs")
            .map(|Number| Number as u64),
        DependencyDigest: Row.get("DependencyDigest"),
        TimezoneDatabaseVersion: Row.get("TzdbVersion"),
        Error: Row
            .get::<Option<String>, _>("Error")
            .map(|Encoded| Decode(&Encoded))
            .transpose()?,
    })
}
pub(super) fn FireView(Row: &SqliteRow) -> Result<TriggerFireView> {
    Ok(TriggerFireView {
        Id: Row.get("Id"),
        TriggerId: Row.get("TriggerId"),
        Revision: Row.get::<i64, _>("Revision") as u64,
        OccurrenceKey: Row.get("OccurrenceKey"),
        State: Row.get("State"),
        NominalUnixMs: Row.get::<i64, _>("NominalMs") as u64,
        CreatedAt: Row.get("CreatedAt"),
        UpdatedAt: Row.get("UpdatedAt"),
        SessionId: Row.get("SessionId"),
        RunId: Row.get("RunId"),
        Error: Row
            .get::<Option<String>, _>("Error")
            .map(|Encoded| Decode(&Encoded))
            .transpose()?,
        Run: None,
        Jobs: None,
    })
}

impl Store {
    pub async fn TriggerOwner(&self, Id: &str) -> Result<String> {
        sqlx::query_scalar::<_, Option<String>>("SELECT PrincipalId FROM Triggers WHERE Id=?")
            .bind(Id)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)?
            .ok_or_else(Missing)
            .map(|Owner| {
                Owner.unwrap_or_else(|| ArmillaryServerPorts::Principals::LocalOwner.to_string())
            })
    }
    pub async fn RequireTriggerOwner(
        &self,
        Id: &str,
        Caller: &ArmillaryServerPorts::Principals::Caller,
    ) -> Result<()> {
        if let Some(Principal) = Caller.PrincipalId() {
            let Visible: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM Triggers WHERE Id=? AND PrincipalId=?)",
            )
            .bind(Id)
            .bind(Principal)
            .fetch_one(&self.Pool)
            .await
            .map_err(Database)?;
            if !Visible {
                return Err(Missing());
            }
        }
        Ok(())
    }
    pub async fn Trigger(&self, Key: &str) -> Result<TriggerView> {
        let Row = sqlx::query(&format!("{ViewQuery} WHERE t.Id=?"))
            .bind(Key)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)?
            .ok_or_else(Missing)?;
        View(&Row)
    }
    pub async fn Triggers(&self) -> Result<TriggerList> {
        let Rows = sqlx::query(&format!(
            "{ViewQuery} WHERE t.State!='Deleted' ORDER BY t.Id LIMIT 50"
        ))
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?;
        Ok(TriggerList {
            Items: Rows.iter().map(View).collect::<Result<_>>()?,
        })
    }
    /// The triggers `triggers` lists, each decoded on its own and keyed by
    /// trigger ID, for the scheduler's scan.
    pub async fn ScanTriggers(&self) -> Result<Vec<ScanRow<TriggerView>>> {
        let Rows = sqlx::query(&format!(
            "{ViewQuery} WHERE t.State!='Deleted' ORDER BY t.Id LIMIT 50"
        ))
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?;
        Ok(Rows
            .iter()
            .map(|Row| ScanRow {
                Key: Row.get("Id"),
                Record: View(Row),
            })
            .collect())
    }
    pub async fn PublishTrigger(
        &self,
        Request: &TriggerPublishRequest,
        Dependency: &str,
        Tzdb: &str,
        Publisher: &TriggerPublisher,
    ) -> Result<TriggerView> {
        ValidateDocument("TriggerPublishRequest", &json!(Request))
            .map_err(|Error| Fault::New("Trigger.Invalid", Error))?;
        let Definition = &Request.Definition;
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Current =
            sqlx::query("SELECT Revision,Version,State,PrincipalId FROM Triggers WHERE Id=?")
                .bind(&Definition.Id)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?;
        if let Some(Row) = Current {
            if Publisher.PrincipalId().is_some()
                && Publisher.PrincipalId() != Row.get::<Option<&str>, _>("PrincipalId")
            {
                return Err(Missing());
            }
            if Row.get::<i64, _>("Version") as u64 != Request.ExpectedVersion
                || Row.get::<&str, _>("State") != "Paused"
                || Definition.Revision != Row.get::<i64, _>("Revision") as u64 + 1
            {
                return Err(Conflict());
            }
            sqlx::query("UPDATE Triggers SET Revision=?,Version=Version+1,PrincipalId=?,NextNominalMs=NULL,NextDueMs=NULL,Error=NULL,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=?")
                .bind(Definition.Revision as i64).bind(Publisher.PrincipalId()).bind(&Definition.Id).execute(&mut **Transaction).await.map_err(Database)?;
        } else {
            if Request.ExpectedVersion != 0 || Definition.Revision != 1 {
                return Err(Conflict());
            }
            let Count: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM Triggers WHERE State!='Deleted'")
                    .fetch_one(&mut **Transaction)
                    .await
                    .map_err(Database)?;
            if Count >= 50 {
                return Err(Fault::New(
                    "Trigger.Capacity",
                    "Trigger definition capacity reached",
                ));
            }
            sqlx::query("INSERT INTO Triggers(Id,Revision,Version,State,PrincipalId) VALUES(?,1,1,'Paused',?)")
                .bind(&Definition.Id)
                .bind(Publisher.PrincipalId())
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
        }
        sqlx::query("INSERT INTO TriggerDefinitions(TriggerId,Revision,Body,DependencyDigest,TzdbVersion,Publisher) VALUES(?,?,?,?,?,?)")
            .bind(&Definition.Id).bind(Definition.Revision as i64).bind(Encode(Definition)?).bind(Dependency).bind(Tzdb).bind(Encode(Publisher)?).execute(&mut **Transaction).await.map_err(Database)?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.Trigger(&Definition.Id).await
    }
    pub async fn SetTriggerState(
        &self,
        Key: &str,
        Request: &TriggerStateRequest,
        Next: Option<(u64, u64)>,
    ) -> Result<TriggerView> {
        ValidateDocument("TriggerStateRequest", &json!(Request))
            .map_err(|Error| Fault::New("Trigger.Invalid", Error))?;
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Row = sqlx::query("SELECT * FROM Triggers WHERE Id=?")
            .bind(Key)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
            .ok_or_else(Missing)?;
        let Version = Row.get::<i64, _>("Version") as u64;
        if Version == Request.ExpectedVersion + 1 && Row.get::<&str, _>("State") == Request.State {
            return self.Trigger(Key).await;
        }
        if Version != Request.ExpectedVersion || Row.get::<&str, _>("State") == "Deleted" {
            return Err(Conflict());
        }
        sqlx::query("UPDATE Triggers SET State=?,Version=Version+1,NextNominalMs=COALESCE(NextNominalMs,?),NextDueMs=COALESCE(NextDueMs,?),Error=NULL,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=?")
            .bind(&Request.State).bind(Next.map(|Times|Times.0 as i64)).bind(Next.map(|Times|Times.1 as i64)).bind(Key).execute(&mut **Transaction).await.map_err(Database)?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.Trigger(Key).await
    }
    pub async fn TriggerError(&self, Key: &str, Version: u64, Error: &Fault) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        sqlx::query("UPDATE Triggers SET State='Paused',Version=Version+1,Error=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=? AND Version=? AND State='Enabled'")
            .bind(Encode(&Error.ErrorInfo(Key))?).bind(Key).bind(Version as i64).execute(&mut **Transaction).await.map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}
