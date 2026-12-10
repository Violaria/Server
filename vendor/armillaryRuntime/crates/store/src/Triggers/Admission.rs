use super::*;

pub struct TriggerAdmission<'a> {
    pub trigger: &'a TriggerView,
    pub occurrenceKey: &'a str,
    pub requestHash: &'a str,
    pub payload: &'a Value,
    pub nominalMs: u64,
    pub nowMs: u64,
    pub state: &'a str,
    pub next: Option<(u64, u64)>,
    pub maxActive: u64,
}

// A completed main Run may still own active, parked or unreconciled Jobs.
const BUSY: &str = "f.State='pending' OR (f.SessionId IS NOT NULL AND EXISTS(SELECT 1 FROM Sessions s WHERE s.Id=f.SessionId AND s.State!='closed') AND (EXISTS(SELECT 1 FROM Runs r WHERE r.SessionId=f.SessionId AND (r.State IN ('queued','running','awaitingPermission','reconcileRequired') OR (r.State='interrupted' AND r.rowid=(SELECT MAX(latest.rowid) FROM Runs latest WHERE latest.SessionId=r.SessionId)))) OR EXISTS(SELECT 1 FROM Jobs j WHERE j.SessionId=f.SessionId AND j.State IN ('queued','running','waiting','interrupted','reconcileRequired'))))";

impl Store {
    pub async fn triggerRetry(
        &self,
        trigger: &str,
        key: &str,
        hash: &str,
    ) -> Result<Option<TriggerFireView>> {
        let row = sqlx::query("SELECT * FROM TriggerFires WHERE TriggerId=? AND OccurrenceKey=?")
            .bind(trigger)
            .bind(key)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)?;
        row.map(|row| {
            if row.get::<&str, _>("RequestHash") != hash {
                return Err(Fault::new(
                    "trigger.idempotencyConflict",
                    "Occurrence key already has different content",
                ));
            }
            fireView(&row)
        })
        .transpose()
    }
    pub async fn admitTrigger(
        &self,
        admission: TriggerAdmission<'_>,
    ) -> Result<Option<TriggerFireView>> {
        let key = &admission.trigger.definition.id;
        if !["pending", "missed", "skipped"].contains(&admission.state) {
            return Err(Fault::new("trigger.invalid", "Invalid admission state"));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        if let Some(row) =
            sqlx::query("SELECT * FROM TriggerFires WHERE TriggerId=? AND OccurrenceKey=?")
                .bind(key)
                .bind(admission.occurrenceKey)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?
        {
            if row.get::<&str, _>("RequestHash") != admission.requestHash {
                return Err(Fault::new(
                    "trigger.idempotencyConflict",
                    "Occurrence key already has different content",
                ));
            }
            return Ok(Some(fireView(&row)?));
        }
        let row = sqlx::query("SELECT * FROM Triggers WHERE Id=?")
            .bind(key)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
            .ok_or_else(missing)?;
        if row.get::<i64, _>("Version") as u64 != admission.trigger.version
            || row.get::<&str, _>("State") != "enabled"
        {
            return Err(conflict());
        }
        let expires = admission.trigger.definition.expiresAtUnixMs;
        if expires != 0 && admission.nowMs >= expires {
            return Err(Fault::new(
                "trigger.expired",
                "Trigger expiration has passed",
            ));
        }
        if matches!(
            admission.trigger.definition.schedule,
            TriggerSchedule::Cron(_)
        ) && (row.get::<Option<i64>, _>("NextNominalMs") != Some(admission.nominalMs as i64)
            || row
                .get::<Option<i64>, _>("NextDueMs")
                .is_none_or(|due| due > admission.nowMs as i64))
        {
            return Err(conflict());
        }
        let mut state = admission.state;
        if state != "skipped" {
            let busy: i64 = sqlx::query_scalar(&format!(
                "SELECT COUNT(*) FROM TriggerFires f WHERE f.TriggerId=? AND (f.State='missed' OR {BUSY})"
            ))
            .bind(key)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
            if busy > 0 {
                if admission.trigger.definition.overlap == "defer" {
                    return Ok(None);
                }
                state = "skipped";
            }
        }
        if state == "pending" {
            let active: i64 =
                sqlx::query_scalar(&format!("SELECT COUNT(*) FROM TriggerFires f WHERE {BUSY}"))
                    .fetch_one(&mut **transaction)
                    .await
                    .map_err(database)?;
            if active as u64 >= admission.maxActive {
                return Ok(None);
            }
        }
        let fire = id();
        let reason = match state {
            "missed" => Some(Fault::new(
                "trigger.missed",
                "Occurrence missed its grace window and requires review",
            )),
            "skipped" if state != admission.state => Some(Fault::new(
                "trigger.overlap",
                "Occurrence skipped because earlier owned work is active",
            )),
            "skipped" => Some(Fault::new(
                "trigger.missed",
                "Occurrence skipped according to its missed-tick policy",
            )),
            _ => None,
        };
        sqlx::query("INSERT INTO TriggerFires(Id,TriggerId,Revision,OccurrenceKey,RequestHash,Payload,State,NominalMs,SessionKey,Error) VALUES(?,?,?,?,?,?,?,?,?,?)")
            .bind(&fire).bind(key).bind(admission.trigger.definition.revision as i64).bind(admission.occurrenceKey).bind(admission.requestHash).bind(encode(admission.payload)?).bind(state).bind(admission.nominalMs as i64).bind(id()).bind(reason.as_ref().map(|error|encode(&error.errorInfo(&fire))).transpose()?).execute(&mut **transaction).await.map_err(database)?;
        if matches!(
            admission.trigger.definition.schedule,
            TriggerSchedule::Cron(_)
        ) {
            sqlx::query("UPDATE Triggers SET NextNominalMs=?,NextDueMs=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=?")
                .bind(admission.next.map(|times|times.0 as i64)).bind(admission.next.map(|times|times.1 as i64)).bind(key).execute(&mut **transaction).await.map_err(database)?;
        }
        let _guard = transaction.commit().await.map_err(database)?;
        Ok(Some(self.triggerFire(key, &fire).await?))
    }
    pub async fn decideTriggerFire(
        &self,
        key: &str,
        fire: &str,
        decision: &str,
        maxActive: u64,
    ) -> Result<TriggerFireView> {
        if !["run", "skip"].contains(&decision) {
            return Err(Fault::new(
                "trigger.decision",
                "Unknown occurrence decision",
            ));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let row = sqlx::query("SELECT * FROM TriggerFires WHERE TriggerId=? AND Id=?")
            .bind(key)
            .bind(fire)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
            .ok_or_else(missing)?;
        let current = row.get::<&str, _>("State");
        if (decision == "run" && ["pending", "submitted", "failed"].contains(&current))
            || (decision == "skip" && current == "skipped")
        {
            return self.triggerFire(key, fire).await;
        }
        if current != "missed" {
            return Err(conflict());
        }
        let state: String = sqlx::query_scalar("SELECT State FROM Triggers WHERE Id=?")
            .bind(key)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        if state == "deleted" && decision == "run" {
            return Err(conflict());
        }
        if decision == "run" {
            let busy: i64 = sqlx::query_scalar(&format!(
                "SELECT COUNT(*) FROM TriggerFires f WHERE f.TriggerId=? AND f.Id!=? AND (f.State='missed' OR {BUSY})"
            ))
            .bind(key)
            .bind(fire)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
            let active: i64 = sqlx::query_scalar(&format!(
                "SELECT COUNT(*) FROM TriggerFires f WHERE f.Id!=? AND (f.State='missed' OR {BUSY})"
            ))
            .bind(fire)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
            if busy > 0 || active as u64 >= maxActive {
                return Err(Fault::new(
                    "trigger.busy",
                    "Previous owned work or service capacity blocks this occurrence",
                ));
            }
        }
        sqlx::query("UPDATE TriggerFires SET State=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=?")
            .bind(if decision=="run" {"pending"} else {"skipped"}).bind(fire).execute(&mut **transaction).await.map_err(database)?;
        let _guard = transaction.commit().await.map_err(database)?;
        self.triggerFire(key, fire).await
    }
}
