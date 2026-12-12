use super::*;
use ArmillaryServerPorts::{Calendar, SessionCron};
mod Dispatch;
mod Recovery;

fn RowView(Row: &SqliteRow) -> Result<SessionCronView> {
    Ok(SessionCronView {
        Id: Row.get("Id"),
        SessionId: Row.get("SessionId"),
        Request: Decode(&Row.get::<String, _>("Request"))?,
        State: Row.get("State"),
        Recurring: Row.get::<i64, _>("Recurring") != 0,
        Durable: Row.get::<i64, _>("Durable") != 0,
        Fold: Row.get("Fold"),
        ExpiresAtUnixMs: Row.get::<i64, _>("ExpiresMs") as u64,
        CreatedAtUnixMs: Row.get::<i64, _>("CreatedMs") as u64,
        TimezoneDatabaseVersion: Row.get("TzdbVersion"),
        NextDueUnixMs: Row
            .get::<Option<i64>, _>("NextMs")
            .map(|Number| Number as u64),
        LastFiredAtUnixMs: Row
            .get::<Option<i64>, _>("LastFiredMs")
            .map(|Number| Number as u64),
        LastInputId: Row.get("LastInputId"),
        Decision: Row.get("Decision"),
        Error: Row
            .get::<Option<String>, _>("Error")
            .map(|Encoded| Decode(&Encoded))
            .transpose()?,
    })
}
async fn StateEvent(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Task: &str,
    State: &str,
) -> Result<()> {
    EventTransaction(
        Transaction,
        Session,
        None,
        None,
        "Extension.Cron.State",
        json!({"TaskId":Task,"State":State}),
    )
    .await
}
impl Store {
    pub async fn Cron(&self, Session: &str, Task: &str) -> Result<SessionCronView> {
        let Row = sqlx::query("SELECT * FROM SessionCrons WHERE SessionId=? AND Id=?")
            .bind(Session)
            .bind(Task)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)?
            .ok_or_else(|| Fault::New("Cron.NotFound", "Task does not exist in this Session"))?;
        RowView(&Row)
    }
    pub async fn Crons(&self, Session: &str) -> Result<SessionCronList> {
        self.Session(Session).await?;
        let Items=sqlx::query("SELECT * FROM SessionCrons WHERE SessionId=? AND State IN ('Scheduled','Missed','Blocked') ORDER BY Ordinal")
            .bind(Session).fetch_all(&self.Pool).await.map_err(Database)?.iter().map(RowView).collect::<Result<_>>()?;
        let Recent=sqlx::query("SELECT * FROM SessionCrons WHERE SessionId=? AND State NOT IN ('Scheduled','Missed','Blocked') ORDER BY Ordinal DESC LIMIT 50")
            .bind(Session).fetch_all(&self.Pool).await.map_err(Database)?.iter().map(RowView).collect::<Result<_>>()?;
        Ok(SessionCronList { Items, Recent })
    }
    pub async fn LookupCron(
        &self,
        Session: &str,
        Key: &str,
        Request: &SessionCronRequest,
    ) -> Result<Option<SessionCronView>> {
        crate::RequireIdempotencyKey(Key)?;
        sqlx::query("SELECT * FROM SessionCrons WHERE SessionId=? AND IdemKey=?")
            .bind(Session)
            .bind(Key)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)?
            .map(|Row| {
                let View = RowView(&Row)?;
                if &View.Request != Request {
                    return Err(Fault::New(
                        "Idempotency.Conflict",
                        "Cron key already belongs to another request",
                    ));
                }
                Ok(View)
            })
            .transpose()
    }
    pub async fn CreateCron(
        &self,
        Session: &str,
        Key: &str,
        Request: &SessionCronRequest,
        Now: u64,
        Run: Option<&str>,
    ) -> Result<SessionCronView> {
        self.CreateCronFrom(Session, Key, Request, Now, Run, None)
            .await
    }
    pub async fn CreateCronFrom(
        &self,
        Session: &str,
        Key: &str,
        Request: &SessionCronRequest,
        Now: u64,
        Run: Option<&str>,
        Caller: Option<&ArmillaryServerPorts::Principals::Caller>,
    ) -> Result<SessionCronView> {
        let Guard = self.Write.Lock().await;
        if self.AnonymousSession(Session).await? {
            return Err(crate::SessionRemoval::AnonymousRefusal());
        }
        if let Some(View) = self.LookupCron(Session, Key, Request).await? {
            return Ok(View);
        }
        let Snapshot = self.SessionSnapshot(Session).await?;
        ArmillaryServerPorts::Skills::Selected(
            &Snapshot,
            &Request.Prompt,
            Request.Skill.as_ref(),
            Session,
            true,
        )?;
        let Timing = SessionCron::Resolve(Request, Now)?;
        if Timing.Expires > i64::MAX as u64 {
            return Err(Fault::New("Cron.Time", "Expiry is outside storage bounds"));
        }
        let mut Transaction = Guard.Begin(&self.Pool).await.map_err(Database)?;
        let State: Option<String> = sqlx::query_scalar("SELECT State FROM Sessions WHERE Id=?")
            .bind(Session)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
        match State.as_deref() {
            None => return Err(Fault::New("Session.NotFound", "Session does not exist")),
            Some("Active" | "Paused" | "Pausing") => (),
            _ => {
                return Err(Fault::New(
                    "Session.NotActive",
                    "Session is closing or closed",
                ));
            }
        }
        if let Some(Run) = Run {
            ActiveRun(&mut Transaction, Session, Run).await?;
        }
        let Count:i64=sqlx::query_scalar("SELECT COUNT(*) FROM SessionCrons WHERE SessionId=? AND State IN ('Scheduled','Missed','Blocked')")
            .bind(Session).fetch_one(&mut **Transaction).await.map_err(Database)?;
        if Count >= 50 {
            return Err(Fault::New(
                "Cron.Capacity",
                "Session already has 50 live Cron tasks",
            ));
        }
        let (Authority, Access) = if let Some(Run) = Run {
            let Row =
                sqlx::query("SELECT Authority,AdmittedAccess FROM Runs WHERE Id=? AND SessionId=?")
                    .bind(Run)
                    .bind(Session)
                    .fetch_one(&mut **Transaction)
                    .await
                    .map_err(Database)?;
            (Row.get("Authority"), Row.get("AdmittedAccess"))
        } else {
            (
                Caller.map(|C| Encode(&C.Actor())).transpose()?,
                Caller.and_then(|C| C.Access()).map(Encode).transpose()?,
            )
        };
        let Id = Id();
        sqlx::query("INSERT INTO SessionCrons(Id,SessionId,IdemKey,Request,State,Recurring,Durable,Fold,ExpiresMs,CreatedMs,NextMs,TzdbVersion,Authority,AdmittedAccess) VALUES(?,?,?,?,'Scheduled',?,?,?,?,?,?,?,?,?)")
            .bind(&Id).bind(Session).bind(Key).bind(Encode(Request)?).bind(Timing.Recurring).bind(Timing.Durable).bind(&Timing.Fold)
            .bind(Timing.Expires as i64).bind(Now as i64).bind(Timing.Next as i64).bind(Calendar::TzdbVersion).bind(Authority).bind(Access)
            .execute(&mut **Transaction).await.map_err(Database)?;
        StateEvent(&mut Transaction, Session, &Id, "Scheduled").await?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.Cron(Session, &Id).await
    }
    pub async fn DeleteCron(
        &self,
        Session: &str,
        Task: &str,
        Run: Option<&str>,
    ) -> Result<SessionCronView> {
        let Guard = self.Write.Lock().await;
        let View = self.Cron(Session, Task).await?;
        if !matches!(View.State.as_str(), "Scheduled" | "Missed" | "Blocked") {
            return Ok(View);
        }
        let mut Transaction = Guard.Begin(&self.Pool).await.map_err(Database)?;
        if let Some(Run) = Run {
            ActiveRun(&mut Transaction, Session, Run).await?;
        }
        sqlx::query("UPDATE SessionCrons SET State='Deleted',NextMs=NULL WHERE Id=?")
            .bind(Task)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        StateEvent(&mut Transaction, Session, Task, "Deleted").await?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.Cron(Session, Task).await
    }
    pub async fn CronFires(
        &self,
        Session: &str,
        Task: &str,
        Before: Option<u64>,
    ) -> Result<SessionCronFirePage> {
        self.Cron(Session, Task).await?;
        let Before = BeforeBound(Before);
        let Rows=sqlx::query("SELECT * FROM SessionCronFires WHERE SessionId=? AND TaskId=? AND Ordinal<? ORDER BY Ordinal DESC LIMIT ?")
            .bind(Session).bind(Task).bind(Before).bind(crate::Limits::HistoryPage as i64 + 1).fetch_all(&self.Pool).await.map_err(Database)?;
        let More = Rows.len() > crate::Limits::HistoryPage;
        let Items: Vec<SessionCronFire> = Rows
            .iter()
            .take(crate::Limits::HistoryPage)
            .map(|Row| SessionCronFire {
                Id: Row.get("Id"),
                SessionId: Row.get("SessionId"),
                TaskId: Row.get("TaskId"),
                NominalUnixMs: Row.get::<i64, _>("NominalMs") as u64,
                AcceptedAtUnixMs: Row.get::<i64, _>("AcceptedMs") as u64,
                InputId: Row.get("InputId"),
                Cursor: Row.get::<i64, _>("Ordinal").to_string(),
            })
            .collect();
        let Before = if More {
            Items.last().map(|Value| Value.Cursor.clone())
        } else {
            None
        };
        Ok(SessionCronFirePage { Items, Before })
    }
}
async fn ActiveRun(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Run: &str,
) -> Result<()> {
    let Valid:i64=sqlx::query_scalar("SELECT COUNT(*) FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.Id=? AND r.SessionId=? AND r.State='Running' AND s.State='Active' AND NOT EXISTS(SELECT 1 FROM RunCancelIntents ci WHERE ci.RunId=r.Id)")
        .bind(Run).bind(Session).fetch_one(&mut **Transaction).await.map_err(Database)?;
    if Valid == 0 {
        return Err(Fault::New(
            "Cron.OwnerInactive",
            "Cron mutation requires its active main Run",
        ));
    }
    Ok(())
}
pub(super) async fn CloseCronsTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
) -> Result<()> {
    let Tasks:Vec<String>=sqlx::query_scalar("SELECT Id FROM SessionCrons WHERE SessionId=? AND State IN ('Scheduled','Missed','Blocked')")
        .bind(Session).fetch_all(&mut **Transaction).await.map_err(Database)?;
    sqlx::query("UPDATE SessionCrons SET State='Deleted',NextMs=NULL WHERE SessionId=? AND State IN ('Scheduled','Missed','Blocked')")
        .bind(Session).execute(&mut **Transaction).await.map_err(Database)?;
    for Task in Tasks {
        StateEvent(Transaction, Session, &Task, "Deleted").await?;
    }
    Ok(())
}

/// Records a cancel intent for every Run matched by `$scope` that can still
/// act: an active Run, or an interrupted or failed Run that still owns a
/// provider attempt or summary program which may be executing.
macro_rules! CancelRuns {
    ($Scope:literal) => {
        concat!(
            "INSERT OR IGNORE INTO RunCancelIntents(RunId) SELECT Id FROM Runs WHERE ",
            $Scope,
            "=? AND (State IN ('Queued','Running','AwaitingPermission') OR (State IN ('Interrupted','Failed') AND (EXISTS(SELECT 1 FROM GatewayCalls c JOIN GatewayAttempts a ON a.CallId=c.Id WHERE c.OwnerRun=Runs.Id AND a.State IN ('Dispatched','Streaming','Uncertain')) OR EXISTS(SELECT 1 FROM SummaryPrograms p WHERE p.RunId=Runs.Id AND p.State='Active'))))"
        )
    };
}

impl Store {
    /// Serialize cancellation with schedules and remote inference recovery.
    /// An interrupted/failed Run can still own a possibly executing provider job.
    pub async fn RequestRunCancel(&self, Run: &str) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let View = self.Run(Run).await?;
        let Changed = sqlx::query(CancelRuns!("Id"))
            .bind(Run)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        if Changed.rows_affected() == 1 {
            EventTransaction(
                &mut Transaction,
                &View.SessionId,
                Some(Run),
                None,
                "Extension.Run.CancelRequested",
                json!({}),
            )
            .await?;
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    pub async fn RequestSessionRunCancel(&self, Session: &str) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        sqlx::query(CancelRuns!("SessionId"))
            .bind(Session)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}
