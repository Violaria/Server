use super::*;

impl Store {
    /// Scan uses a supplied clock for deterministic scheduling and restart tests.
    pub async fn TickCrons(&self, Now: u64) -> Result<()> {
        self.TickScopedCrons(Now, None).await
    }
    pub async fn TickScopedCrons(&self, Now: u64, Allowed: Option<&[String]>) -> Result<()> {
        let Now = i64::try_from(Now)
            .map_err(|_| Fault::New("Cron.Time", "Timestamp exceeds storage bounds"))?;
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Expired=sqlx::query("SELECT * FROM SessionCrons WHERE State IN ('Scheduled','Missed','Blocked') AND ExpiresMs>0 AND ExpiresMs<=?")
            .bind(Now).fetch_all(&mut **Transaction).await.map_err(Database)?;
        for Row in Expired {
            let (Id, Session): (String, String) = (Row.get("Id"), Row.get("SessionId"));
            sqlx::query("UPDATE SessionCrons SET State='Expired',NextMs=NULL WHERE Id=?")
                .bind(&Id)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
            StateEvent(&mut Transaction, &Session, &Id, "Expired").await?;
        }
        // Exclude busy owners before LIMIT so they cannot starve other Sessions.
        let Rows=sqlx::query("SELECT c.*,json_extract(s.Snapshot,'$.Recipe.Id') AS TimerRecipe FROM SessionCrons c JOIN Sessions s ON s.Id=c.SessionId WHERE c.State='Scheduled' AND c.NextMs<=? AND s.State='Active' AND NOT EXISTS(SELECT 1 FROM Folders f WHERE f.Id=s.WorkspaceId AND f.Unmounted=1) AND NOT EXISTS(SELECT 1 FROM Runs r WHERE r.SessionId=s.Id AND r.State IN ('Queued','Running','AwaitingPermission')) AND NOT EXISTS(SELECT 1 FROM InputQueueBlocks b WHERE b.SessionId=s.Id) AND NOT EXISTS(SELECT 1 FROM SessionInputs i WHERE i.SessionId=s.Id AND i.State='Pending' AND json_extract(i.Source,'$.TaskId')=c.Id) AND (SELECT COUNT(*) FROM SessionInputs i WHERE i.SessionId=s.Id AND i.State='Pending')<100 ORDER BY c.NextMs,c.Ordinal LIMIT 100")
            .bind(Now).fetch_all(&mut **Transaction).await.map_err(Database)?;
        for Row in Rows {
            let (Id, Session): (String, String) = (Row.get("Id"), Row.get("SessionId"));
            // Each task is decided alone: one whose record cannot be read is
            // blocked with that fault and the remaining tasks still fire.
            let Blocked = match RowView(&Row) {
                Err(Unreadable) => Unreadable,
                Ok(_)
                    if Allowed.is_some_and(|Ids| {
                        !Row.try_get::<String, _>("TimerRecipe")
                            .is_ok_and(|Id| Ids.contains(&Id))
                    }) =>
                {
                    Fault::New(
                        "Cron.Unavailable",
                        "Timed wakeups are disabled for this Recipe",
                    )
                }
                Ok(Task) => match FireTransaction(&mut Transaction, &Task, Now as u64).await {
                    Ok(()) => continue,
                    Err(Error) if Error.Code == "Input.Capacity" => continue,
                    Err(Error) if Error.Code.starts_with("Storage.") => return Err(Error),
                    Err(Error) => Error,
                },
            };
            sqlx::query("UPDATE SessionCrons SET State='Blocked',Error=? WHERE Id=?")
                .bind(Encode(&Blocked.ErrorInfo(&Id))?)
                .bind(&Id)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
            StateEvent(&mut Transaction, &Session, &Id, "Blocked").await?;
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    pub async fn DecideCron(
        &self,
        Session: &str,
        Task: &str,
        Request: &SessionCronDecision,
        Now: u64,
    ) -> Result<SessionCronView> {
        ValidateDocument("SessionCronDecision", &json!(Request))
            .map_err(|Error| Fault::New("Cron.Decision", Error))?;
        let Guard = self.Write.Lock().await;
        let View = self.Cron(Session, Task).await?;
        if let Some(Decision) = &View.Decision {
            if Decision == &Request.Action {
                return Ok(View);
            }
            return Err(Fault::New(
                "Cron.DecisionConflict",
                "Task already has another review decision",
            ));
        }
        if View.State != "Missed" {
            return Err(Fault::New(
                "Cron.StateConflict",
                "Only missed one-shot tasks accept review",
            ));
        }
        let mut Transaction = Guard.Begin(&self.Pool).await.map_err(Database)?;
        let State: String = sqlx::query_scalar("SELECT State FROM Sessions WHERE Id=?")
            .bind(Session)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        if !matches!(State.as_str(), "Active" | "Paused" | "Pausing") {
            return Err(Fault::New("Session.NotActive", "Owner Session is closed"));
        }
        if View.ExpiresAtUnixMs != 0 && View.ExpiresAtUnixMs <= Now {
            return Err(Fault::New("Cron.Expired", "Task has expired"));
        }
        if Request.Action == "Run" {
            FireTransaction(&mut Transaction, &View, Now).await?;
        } else {
            sqlx::query("UPDATE SessionCrons SET State='Deleted',NextMs=NULL WHERE Id=?")
                .bind(Task)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
            StateEvent(&mut Transaction, Session, Task, "Deleted").await?;
        }
        sqlx::query("UPDATE SessionCrons SET Decision=? WHERE Id=?")
            .bind(&Request.Action)
            .bind(Task)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.Cron(Session, Task).await
    }
}
async fn FireTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Task: &SessionCronView,
    Now: u64,
) -> Result<()> {
    if Task.TimezoneDatabaseVersion != Calendar::TzdbVersion {
        return Err(Fault::New(
            "Cron.TimezoneChanged",
            "Timezone database changed; review and recreate task",
        ));
    }
    let Nominal = Task
        .NextDueUnixMs
        .ok_or_else(|| Fault::New("Cron.StateConflict", "Task has no pending occurrence"))?;
    let Next = if Task.Recurring {
        Calendar::Next(&Task.Request.Cron, &Task.Request.Timezone, &Task.Fold, Now)?
    } else {
        None
    };
    let Count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM SessionInputs WHERE SessionId=? AND State='Pending'",
    )
    .bind(&Task.SessionId)
    .fetch_one(&mut **Transaction)
    .await
    .map_err(Database)?;
    if Count >= crate::Limits::SessionPendingInputs {
        return Err(crate::Inputs::Capacity());
    }
    let Input = Id();
    let Request = SessionInputRequest {
        TimeZone: None,
        Skill: Task.Request.Skill.clone(),
        Input: Task.Request.Prompt.clone(),
        Attachments: None,
        Priority: InputPriority::Later,
        CompactionWindow: None,
        WhenOnline: None,
    };
    let Source = InputSource {
        Kind: "SessionCron".into(),
        TaskId: Task.Id.clone(),
        NominalUnixMs: Nominal,
        SessionId: None,
        InReplyTo: None,
    };
    sqlx::query("INSERT INTO SessionInputs(Id,SessionId,IdemKey,Request,State,Source,Actor,Authority,AdmittedAccess) SELECT ?,?,?,?,'Pending',?,?,Authority,AdmittedAccess FROM SessionCrons WHERE Id=?")
        .bind(&Input).bind(&Task.SessionId).bind(format!("cron:{}:{Nominal}",Task.Id)).bind(Encode(&Request)?).bind(Encode(&Source)?).bind(Encode(&ExecutionActor::Host(HostActor {Kind:"Host".into(),Task:"SessionCron".into()}))?).bind(&Task.Id)
        .execute(&mut **Transaction).await.map_err(Database)?;
    sqlx::query("INSERT INTO SessionCronFires(Id,SessionId,TaskId,NominalMs,AcceptedMs,InputId) VALUES(?,?,?,?,?,?)")
        .bind(Id()).bind(&Task.SessionId).bind(&Task.Id).bind(Nominal as i64).bind(Now as i64).bind(&Input).execute(&mut **Transaction).await.map_err(Database)?;
    let (State, Error) = if !Task.Recurring {
        ("Completed", None)
    } else if Next.is_some() {
        ("Scheduled", None)
    } else {
        (
            "Blocked",
            Some(Fault::New(
                "Cron.NoMatch",
                format!(
                    "No next match within {} elapsed days",
                    ArmillaryServerPorts::Calendar::HorizonDays
                ),
            )),
        )
    };
    sqlx::query(
        "UPDATE SessionCrons SET State=?,NextMs=?,LastFiredMs=?,LastInputId=?,Error=? WHERE Id=?",
    )
    .bind(State)
    .bind(Next.map(|Value| Value as i64))
    .bind(Now as i64)
    .bind(&Input)
    .bind(
        Error
            .as_ref()
            .map(|Error| Encode(&Error.ErrorInfo(&Task.Id)))
            .transpose()?,
    )
    .bind(&Task.Id)
    .execute(&mut **Transaction)
    .await
    .map_err(Database)?;
    EventTransaction(
        Transaction,
        &Task.SessionId,
        None,
        None,
        "Extension.Input.Accepted",
        json!({"InputId":Input,"Priority":"Later","Source":Source}),
    )
    .await?;
    StateEvent(Transaction, &Task.SessionId, &Task.Id, State).await
}
