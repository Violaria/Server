//! Transactional occurrence admission. The Host owns policy and execution.
use super::*;
mod admission;
mod fires;
pub use admission::TriggerAdmission;

const VIEW: &str = "SELECT t.*,d.body,d.dependencyDigest,d.tzdbVersion FROM triggers t JOIN triggerDefinitions d ON d.triggerId=t.id AND d.revision=t.revision";

pub struct PendingTriggerFire {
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
        definition: decode(row.get("body"))?,
        version: row.get::<i64, _>("version") as u64,
        state: row.get("state"),
        createdAt: row.get("createdAt"),
        updatedAt: row.get("updatedAt"),
        nextNominalUnixMs: row
            .get::<Option<i64>, _>("nextNominalMs")
            .map(|number| number as u64),
        nextDueUnixMs: row
            .get::<Option<i64>, _>("nextDueMs")
            .map(|number| number as u64),
        dependencyDigest: row.get("dependencyDigest"),
        timezoneDatabaseVersion: row.get("tzdbVersion"),
        error: row
            .get::<Option<String>, _>("error")
            .map(|encoded| decode(&encoded))
            .transpose()?,
    })
}
pub(super) fn fireView(row: &SqliteRow) -> Result<TriggerFireView> {
    Ok(TriggerFireView {
        id: row.get("id"),
        triggerId: row.get("triggerId"),
        revision: row.get::<i64, _>("revision") as u64,
        occurrenceKey: row.get("occurrenceKey"),
        state: row.get("state"),
        nominalUnixMs: row.get::<i64, _>("nominalMs") as u64,
        createdAt: row.get("createdAt"),
        updatedAt: row.get("updatedAt"),
        sessionId: row.get("sessionId"),
        runId: row.get("runId"),
        error: row
            .get::<Option<String>, _>("error")
            .map(|encoded| decode(&encoded))
            .transpose()?,
        run: None,
        jobs: None,
    })
}

impl Store {
    pub async fn trigger(&self, key: &str) -> Result<TriggerView> {
        let row = sqlx::query(&format!("{VIEW} WHERE t.id=?"))
            .bind(key)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)?
            .ok_or_else(missing)?;
        view(&row)
    }
    pub async fn triggers(&self) -> Result<TriggerList> {
        let rows = sqlx::query(&format!(
            "{VIEW} WHERE t.state!='deleted' ORDER BY t.id LIMIT 50"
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
            "{VIEW} WHERE t.state!='deleted' ORDER BY t.id LIMIT 50"
        ))
        .fetch_all(&self.pool)
        .await
        .map_err(database)?;
        Ok(rows
            .iter()
            .map(|row| ScanRow {
                key: row.get("id"),
                record: view(row),
            })
            .collect())
    }
    pub async fn publishTrigger(
        &self,
        request: &TriggerPublishRequest,
        dependency: &str,
        tzdb: &str,
        principal: Option<&str>,
    ) -> Result<TriggerView> {
        validate("TriggerPublishRequest", &json!(request))
            .map_err(|error| Fault::new("trigger.invalid", error))?;
        let definition = &request.definition;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let current = sqlx::query("SELECT revision,version,state FROM triggers WHERE id=?")
            .bind(&definition.id)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
        if let Some(row) = current {
            if row.get::<i64, _>("version") as u64 != request.expectedVersion
                || row.get::<&str, _>("state") != "paused"
                || definition.revision != row.get::<i64, _>("revision") as u64 + 1
            {
                return Err(conflict());
            }
            sqlx::query("UPDATE triggers SET revision=?,version=version+1,principalId=?,nextNominalMs=NULL,nextDueMs=NULL,error=NULL,updatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=?")
                .bind(definition.revision as i64).bind(principal).bind(&definition.id).execute(&mut **transaction).await.map_err(database)?;
        } else {
            if request.expectedVersion != 0 || definition.revision != 1 {
                return Err(conflict());
            }
            let count: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM triggers WHERE state!='deleted'")
                    .fetch_one(&mut **transaction)
                    .await
                    .map_err(database)?;
            if count >= 50 {
                return Err(Fault::new(
                    "trigger.capacity",
                    "Trigger definition capacity reached",
                ));
            }
            sqlx::query("INSERT INTO triggers(id,revision,version,state,principalId) VALUES(?,1,1,'paused',?)")
                .bind(&definition.id)
                .bind(principal)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
        }
        sqlx::query("INSERT INTO triggerDefinitions(triggerId,revision,body,dependencyDigest,tzdbVersion) VALUES(?,?,?,?,?)")
            .bind(&definition.id).bind(definition.revision as i64).bind(encode(definition)?).bind(dependency).bind(tzdb).execute(&mut **transaction).await.map_err(database)?;
        let _guard = transaction.commit().await.map_err(database)?;
        self.trigger(&definition.id).await
    }
    pub async fn setTriggerState(
        &self,
        key: &str,
        request: &TriggerStateRequest,
        next: Option<(u64, u64)>,
    ) -> Result<TriggerView> {
        validate("TriggerStateRequest", &json!(request))
            .map_err(|error| Fault::new("trigger.invalid", error))?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let row = sqlx::query("SELECT * FROM triggers WHERE id=?")
            .bind(key)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
            .ok_or_else(missing)?;
        let version = row.get::<i64, _>("version") as u64;
        if version == request.expectedVersion + 1 && row.get::<&str, _>("state") == request.state {
            return self.trigger(key).await;
        }
        if version != request.expectedVersion || row.get::<&str, _>("state") == "deleted" {
            return Err(conflict());
        }
        sqlx::query("UPDATE triggers SET state=?,version=version+1,nextNominalMs=COALESCE(nextNominalMs,?),nextDueMs=COALESCE(nextDueMs,?),error=NULL,updatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=?")
            .bind(&request.state).bind(next.map(|times|times.0 as i64)).bind(next.map(|times|times.1 as i64)).bind(key).execute(&mut **transaction).await.map_err(database)?;
        let _guard = transaction.commit().await.map_err(database)?;
        self.trigger(key).await
    }
    pub async fn triggerError(&self, key: &str, version: u64, error: &Fault) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        sqlx::query("UPDATE triggers SET state='paused',version=version+1,error=?,updatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=? AND version=? AND state='enabled'")
            .bind(encode(&error.errorInfo(key))?).bind(key).bind(version as i64).execute(&mut **transaction).await.map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}
