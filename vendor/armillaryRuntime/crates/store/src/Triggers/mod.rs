//! Transactional occurrence admission. The Host owns policy and execution.
use super::*;
mod Admission;
mod Fires;
pub use Admission::TriggerAdmission;

const VIEW: &str = "SELECT t.*,d.Body,d.DependencyDigest,d.TzdbVersion FROM Triggers t JOIN TriggerDefinitions d ON d.TriggerId=t.Id AND d.Revision=t.Revision";

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
pub enum TriggerPublisher {
    LocalOwner,
    Key { principalId: String, keyId: String },
}
impl TriggerPublisher {
    pub fn principalId(&self) -> Option<&str> {
        match self {
            Self::LocalOwner => None,
            Self::Key { principalId, .. } => Some(principalId),
        }
    }
}

pub struct PendingTriggerFire {
    pub publisher: Option<TriggerPublisher>,
    pub view: TriggerFireView,
    pub definition: TriggerDefinition,
    pub dependencyDigest: String,
    pub payload: Value,
    pub sessionKey: String,
}

fn missing() -> Fault {
    Fault::new("trigger.notFound", "Trigger or owned occurrence is absent")
}
fn conflict() -> Fault {
    Fault::new("trigger.conflict", "Trigger version or lifecycle changed")
}
fn view(row: &SqliteRow) -> Result<TriggerView> {
    Ok(TriggerView {
        definition: decode(row.get("Body"))?,
        version: row.get::<i64, _>("Version") as u64,
        state: row.get("State"),
        createdAt: row.get("CreatedAt"),
        updatedAt: row.get("UpdatedAt"),
        nextNominalUnixMs: row
            .get::<Option<i64>, _>("NextNominalMs")
            .map(|number| number as u64),
        nextDueUnixMs: row
            .get::<Option<i64>, _>("NextDueMs")
            .map(|number| number as u64),
        dependencyDigest: row.get("DependencyDigest"),
        timezoneDatabaseVersion: row.get("TzdbVersion"),
        error: row
            .get::<Option<String>, _>("Error")
            .map(|encoded| decode(&encoded))
            .transpose()?,
    })
}
pub(super) fn fireView(row: &SqliteRow) -> Result<TriggerFireView> {
    Ok(TriggerFireView {
        id: row.get("Id"),
        triggerId: row.get("TriggerId"),
        revision: row.get::<i64, _>("Revision") as u64,
        occurrenceKey: row.get("OccurrenceKey"),
        state: row.get("State"),
        nominalUnixMs: row.get::<i64, _>("NominalMs") as u64,
        createdAt: row.get("CreatedAt"),
        updatedAt: row.get("UpdatedAt"),
        sessionId: row.get("SessionId"),
        runId: row.get("RunId"),
        error: row
            .get::<Option<String>, _>("Error")
            .map(|encoded| decode(&encoded))
            .transpose()?,
        run: None,
        jobs: None,
    })
}

impl Store {
    pub async fn requireTriggerOwner(
        &self,
        id: &str,
        caller: &ArmillaryCore::Principals::Caller,
    ) -> Result<()> {
        if let Some(principal) = caller.principalId() {
            let visible: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM Triggers WHERE Id=? AND PrincipalId=?)",
            )
            .bind(id)
            .bind(principal)
            .fetch_one(&self.pool)
            .await
            .map_err(database)?;
            if !visible {
                return Err(missing());
            }
        }
        Ok(())
    }
    pub async fn trigger(&self, key: &str) -> Result<TriggerView> {
        let row = sqlx::query(&format!("{VIEW} WHERE t.Id=?"))
            .bind(key)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)?
            .ok_or_else(missing)?;
        view(&row)
    }
    pub async fn triggers(&self) -> Result<TriggerList> {
        let rows = sqlx::query(&format!(
            "{VIEW} WHERE t.State!='deleted' ORDER BY t.Id LIMIT 50"
        ))
        .fetch_all(&self.pool)
        .await
        .map_err(database)?;
        Ok(TriggerList {
            items: rows.iter().map(view).collect::<Result<_>>()?,
        })
    }
    /// The triggers `triggers` lists, each decoded on its own and keyed by
    /// trigger ID, for the scheduler's scan.
    pub async fn scanTriggers(&self) -> Result<Vec<ScanRow<TriggerView>>> {
        let rows = sqlx::query(&format!(
            "{VIEW} WHERE t.State!='deleted' ORDER BY t.Id LIMIT 50"
        ))
        .fetch_all(&self.pool)
        .await
        .map_err(database)?;
        Ok(rows
            .iter()
            .map(|row| ScanRow {
                key: row.get("Id"),
                record: view(row),
            })
            .collect())
    }
    pub async fn publishTrigger(
        &self,
        request: &TriggerPublishRequest,
        dependency: &str,
        tzdb: &str,
        publisher: &TriggerPublisher,
    ) -> Result<TriggerView> {
        ValidateDocument("TriggerPublishRequest", &json!(request))
            .map_err(|error| Fault::new("trigger.invalid", error))?;
        let definition = &request.definition;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let current =
            sqlx::query("SELECT Revision,Version,State,PrincipalId FROM Triggers WHERE Id=?")
                .bind(&definition.id)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?;
        if let Some(row) = current {
            if publisher.principalId().is_some()
                && publisher.principalId() != row.get::<Option<&str>, _>("PrincipalId")
            {
                return Err(missing());
            }
            if row.get::<i64, _>("Version") as u64 != request.expectedVersion
                || row.get::<&str, _>("State") != "paused"
                || definition.revision != row.get::<i64, _>("Revision") as u64 + 1
            {
                return Err(conflict());
            }
            sqlx::query("UPDATE Triggers SET Revision=?,Version=Version+1,PrincipalId=?,NextNominalMs=NULL,NextDueMs=NULL,Error=NULL,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=?")
                .bind(definition.revision as i64).bind(publisher.principalId()).bind(&definition.id).execute(&mut **transaction).await.map_err(database)?;
        } else {
            if request.expectedVersion != 0 || definition.revision != 1 {
                return Err(conflict());
            }
            let count: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM Triggers WHERE State!='deleted'")
                    .fetch_one(&mut **transaction)
                    .await
                    .map_err(database)?;
            if count >= 50 {
                return Err(Fault::new(
                    "trigger.capacity",
                    "Trigger definition capacity reached",
                ));
            }
            sqlx::query("INSERT INTO Triggers(Id,Revision,Version,State,PrincipalId) VALUES(?,1,1,'paused',?)")
                .bind(&definition.id)
                .bind(publisher.principalId())
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
        }
        sqlx::query("INSERT INTO TriggerDefinitions(TriggerId,Revision,Body,DependencyDigest,TzdbVersion,Publisher) VALUES(?,?,?,?,?,?)")
            .bind(&definition.id).bind(definition.revision as i64).bind(encode(definition)?).bind(dependency).bind(tzdb).bind(encode(publisher)?).execute(&mut **transaction).await.map_err(database)?;
        let _guard = transaction.commit().await.map_err(database)?;
        self.trigger(&definition.id).await
    }
    pub async fn setTriggerState(
        &self,
        key: &str,
        request: &TriggerStateRequest,
        next: Option<(u64, u64)>,
    ) -> Result<TriggerView> {
        ValidateDocument("TriggerStateRequest", &json!(request))
            .map_err(|error| Fault::new("trigger.invalid", error))?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let row = sqlx::query("SELECT * FROM Triggers WHERE Id=?")
            .bind(key)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
            .ok_or_else(missing)?;
        let version = row.get::<i64, _>("Version") as u64;
        if version == request.expectedVersion + 1 && row.get::<&str, _>("State") == request.state {
            return self.trigger(key).await;
        }
        if version != request.expectedVersion || row.get::<&str, _>("State") == "deleted" {
            return Err(conflict());
        }
        sqlx::query("UPDATE Triggers SET State=?,Version=Version+1,NextNominalMs=COALESCE(NextNominalMs,?),NextDueMs=COALESCE(NextDueMs,?),Error=NULL,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=?")
            .bind(&request.state).bind(next.map(|times|times.0 as i64)).bind(next.map(|times|times.1 as i64)).bind(key).execute(&mut **transaction).await.map_err(database)?;
        let _guard = transaction.commit().await.map_err(database)?;
        self.trigger(key).await
    }
    pub async fn triggerError(&self, key: &str, version: u64, error: &Fault) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        sqlx::query("UPDATE Triggers SET State='paused',Version=Version+1,Error=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=? AND Version=? AND State='enabled'")
            .bind(encode(&error.errorInfo(key))?).bind(key).bind(version as i64).execute(&mut **transaction).await.map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}
