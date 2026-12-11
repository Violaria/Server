use super::*;

pub struct TriggerAdmission<'a> {
    pub Trigger: &'a TriggerView,
    pub OccurrenceKey: &'a str,
    pub RequestHash: &'a str,
    pub Payload: &'a Value,
    pub NominalMs: u64,
    pub NowMs: u64,
    pub State: &'a str,
    pub Next: Option<(u64, u64)>,
    pub MaxActive: u64,
}

// A completed main Run may still own active, parked or unreconciled Jobs.
const BusyCondition: &str = "f.State='Pending' OR (f.SessionId IS NOT NULL AND EXISTS(SELECT 1 FROM Sessions s WHERE s.Id=f.SessionId AND s.State!='Closed') AND (EXISTS(SELECT 1 FROM Runs r WHERE r.SessionId=f.SessionId AND (r.State IN ('Queued','Running','AwaitingPermission','ReconcileRequired') OR (r.State='Interrupted' AND r.rowid=(SELECT MAX(latest.rowid) FROM Runs latest WHERE latest.SessionId=r.SessionId)))) OR EXISTS(SELECT 1 FROM Jobs j WHERE j.SessionId=f.SessionId AND j.State IN ('Queued','Running','Waiting','Interrupted','ReconcileRequired'))))";

impl Store {
    pub async fn TriggerRetry(
        &self,
        Trigger: &str,
        Key: &str,
        Hash: &str,
    ) -> Result<Option<TriggerFireView>> {
        let Row = sqlx::query("SELECT * FROM TriggerFires WHERE TriggerId=? AND OccurrenceKey=?")
            .bind(Trigger)
            .bind(Key)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)?;
        Row.map(|Row| {
            if Row.get::<&str, _>("RequestHash") != Hash {
                return Err(Fault::New(
                    "Trigger.IdempotencyConflict",
                    "Occurrence key already has different content",
                ));
            }
            FireView(&Row)
        })
        .transpose()
    }
    pub async fn AdmitTrigger(
        &self,
        Admission: TriggerAdmission<'_>,
    ) -> Result<Option<TriggerFireView>> {
        let Key = &Admission.Trigger.Definition.Id;
        if !["Pending", "Missed", "Skipped"].contains(&Admission.State) {
            return Err(Fault::New("Trigger.Invalid", "Invalid admission state"));
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        if let Some(Row) =
            sqlx::query("SELECT * FROM TriggerFires WHERE TriggerId=? AND OccurrenceKey=?")
                .bind(Key)
                .bind(Admission.OccurrenceKey)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?
        {
            if Row.get::<&str, _>("RequestHash") != Admission.RequestHash {
                return Err(Fault::New(
                    "Trigger.IdempotencyConflict",
                    "Occurrence key already has different content",
                ));
            }
            return Ok(Some(FireView(&Row)?));
        }
        let Row = sqlx::query("SELECT * FROM Triggers WHERE Id=?")
            .bind(Key)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
            .ok_or_else(Missing)?;
        if Row.get::<i64, _>("Version") as u64 != Admission.Trigger.Version
            || Row.get::<&str, _>("State") != "Enabled"
        {
            return Err(Conflict());
        }
        let Expires = Admission.Trigger.Definition.ExpiresAtUnixMs;
        if Expires != 0 && Admission.NowMs >= Expires {
            return Err(Fault::New(
                "Trigger.Expired",
                "Trigger expiration has passed",
            ));
        }
        if matches!(
            Admission.Trigger.Definition.Schedule,
            TriggerSchedule::Cron(_)
        ) && (Row.get::<Option<i64>, _>("NextNominalMs") != Some(Admission.NominalMs as i64)
            || Row
                .get::<Option<i64>, _>("NextDueMs")
                .is_none_or(|Due| Due > Admission.NowMs as i64))
        {
            return Err(Conflict());
        }
        let mut State = Admission.State;
        if State != "Skipped" {
            let Busy: i64 = sqlx::query_scalar(&format!(
                "SELECT COUNT(*) FROM TriggerFires f WHERE f.TriggerId=? AND (f.State='Missed' OR {BusyCondition})"
            ))
            .bind(Key)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
            if Busy > 0 {
                if Admission.Trigger.Definition.Overlap == "Defer" {
                    return Ok(None);
                }
                State = "Skipped";
            }
        }
        if State == "Pending" {
            let Active: i64 = sqlx::query_scalar(&format!(
                "SELECT COUNT(*) FROM TriggerFires f WHERE {BusyCondition}"
            ))
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
            if Active as u64 >= Admission.MaxActive {
                return Ok(None);
            }
        }
        let Fire = Id();
        let Reason = match State {
            "Missed" => Some(Fault::New(
                "Trigger.Missed",
                "Occurrence missed its grace window and requires review",
            )),
            "Skipped" if State != Admission.State => Some(Fault::New(
                "Trigger.Overlap",
                "Occurrence skipped because earlier owned work is active",
            )),
            "Skipped" => Some(Fault::New(
                "Trigger.Missed",
                "Occurrence skipped according to its missed-tick policy",
            )),
            _ => None,
        };
        sqlx::query("INSERT INTO TriggerFires(Id,TriggerId,Revision,OccurrenceKey,RequestHash,Payload,State,NominalMs,SessionKey,Error) VALUES(?,?,?,?,?,?,?,?,?,?)")
            .bind(&Fire).bind(Key).bind(Admission.Trigger.Definition.Revision as i64).bind(Admission.OccurrenceKey).bind(Admission.RequestHash).bind(Encode(Admission.Payload)?).bind(State).bind(Admission.NominalMs as i64).bind(Id()).bind(Reason.as_ref().map(|Error|Encode(&Error.ErrorInfo(&Fire))).transpose()?).execute(&mut **Transaction).await.map_err(Database)?;
        if matches!(
            Admission.Trigger.Definition.Schedule,
            TriggerSchedule::Cron(_)
        ) {
            sqlx::query("UPDATE Triggers SET NextNominalMs=?,NextDueMs=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=?")
                .bind(Admission.Next.map(|Times|Times.0 as i64)).bind(Admission.Next.map(|Times|Times.1 as i64)).bind(Key).execute(&mut **Transaction).await.map_err(Database)?;
        }
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        Ok(Some(self.TriggerFire(Key, &Fire).await?))
    }
    pub async fn DecideTriggerFire(
        &self,
        Key: &str,
        Fire: &str,
        Decision: &str,
        MaxActive: u64,
    ) -> Result<TriggerFireView> {
        if !["Run", "Skip"].contains(&Decision) {
            return Err(Fault::New(
                "Trigger.Decision",
                "Unknown occurrence decision",
            ));
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Row = sqlx::query("SELECT * FROM TriggerFires WHERE TriggerId=? AND Id=?")
            .bind(Key)
            .bind(Fire)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
            .ok_or_else(Missing)?;
        let Current = Row.get::<&str, _>("State");
        if (Decision == "Run" && ["Pending", "Submitted", "Failed"].contains(&Current))
            || (Decision == "Skip" && Current == "Skipped")
        {
            return self.TriggerFire(Key, Fire).await;
        }
        if Current != "Missed" {
            return Err(Conflict());
        }
        let State: String = sqlx::query_scalar("SELECT State FROM Triggers WHERE Id=?")
            .bind(Key)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        if State == "Deleted" && Decision == "Run" {
            return Err(Conflict());
        }
        if Decision == "Run" {
            let Busy: i64 = sqlx::query_scalar(&format!(
                "SELECT COUNT(*) FROM TriggerFires f WHERE f.TriggerId=? AND f.Id!=? AND (f.State='Missed' OR {BusyCondition})"
            ))
            .bind(Key)
            .bind(Fire)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
            let Active: i64 = sqlx::query_scalar(&format!(
                "SELECT COUNT(*) FROM TriggerFires f WHERE f.Id!=? AND (f.State='Missed' OR {BusyCondition})"
            ))
            .bind(Fire)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
            if Busy > 0 || Active as u64 >= MaxActive {
                return Err(Fault::New(
                    "Trigger.Busy",
                    "Previous owned work or service capacity blocks this occurrence",
                ));
            }
        }
        sqlx::query("UPDATE TriggerFires SET State=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=?")
            .bind(if Decision=="Run" {"Pending"} else {"Skipped"}).bind(Fire).execute(&mut **Transaction).await.map_err(Database)?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.TriggerFire(Key, Fire).await
    }
}
