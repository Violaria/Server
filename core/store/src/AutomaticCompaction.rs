use super::*;

pub(crate) async fn Status(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
) -> Result<Option<AutomaticCompactionState>> {
    let Row=sqlx::query("SELECT s.ConsecutiveFailures,a.Body FROM AutomaticCompactionState s JOIN AutomaticCompactionAttempts a ON a.SessionId=s.SessionId WHERE s.SessionId=? ORDER BY a.Ordinal DESC LIMIT 1")
        .bind(Session).fetch_optional(&mut **Transaction).await.map_err(Database)?;
    Row.map(|Row| {
        Ok(AutomaticCompactionState {
            ConsecutiveFailures: Row.get::<i64, _>("ConsecutiveFailures") as u64,
            LastAttempt: Decode(Row.get("Body"))?,
        })
    })
    .transpose()
}
pub(crate) async fn EmitStatus(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Run: &str,
) -> Result<()> {
    if let Some(State) = Status(Transaction, Session).await? {
        EventTransaction(
            Transaction,
            Session,
            Some(Run),
            None,
            "Extension.Compaction.Automatic",
            json!(State),
        )
        .await?;
    }
    Ok(())
}
pub(crate) async fn Attempt(
    Transaction: &mut Transaction<'_, Sqlite>,
    Run: &str,
    Id: &str,
) -> Result<AutomaticCompactionAttempt> {
    let Body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM AutomaticCompactionAttempts WHERE Id=? AND RunId=?")
            .bind(Id)
            .bind(Run)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    Decode(
        &Body
            .ok_or_else(|| Fault::New("Compaction.Attempt", "Automatic attempt does not exist"))?,
    )
}
pub(crate) async fn Save(
    Transaction: &mut Transaction<'_, Sqlite>,
    Attempt: &AutomaticCompactionAttempt,
) -> Result<()> {
    sqlx::query("UPDATE AutomaticCompactionAttempts SET State=?,Body=? WHERE Id=?")
        .bind(&Attempt.State)
        .bind(Encode(Attempt)?)
        .bind(&Attempt.Id)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Ok(())
}
pub(crate) async fn Fail(
    Transaction: &mut Transaction<'_, Sqlite>,
    Run: &str,
    Id: &str,
    Error: &Fault,
    Interrupted: bool,
) -> Result<()> {
    let mut Attempt = Attempt(Transaction, Run, Id).await?;
    if Attempt.State != "Started" {
        return Ok(());
    }
    crate::SummaryJournal::Abandon(Transaction, Run).await?;
    Attempt.State = if Interrupted { "Interrupted" } else { "Failed" }.into();
    Attempt.ErrorCode = Some(Error.Code.clone());
    let Account = format!("summary:{}", Attempt.Id);
    crate::Budgets::State(Transaction, &Account).await?;
    crate::Budgets::Close(Transaction, &Account).await?;
    Attempt.ChargedOutputTokens = crate::Budgets::State(Transaction, &Account)
        .await?
        .ChargedTokens();
    Save(Transaction, &Attempt).await?;
    sqlx::query("UPDATE AutomaticCompactionState SET ConsecutiveFailures=MIN(ConsecutiveFailures+1,9007199254740991) WHERE SessionId=?")
        .bind(&Attempt.SessionId).execute(&mut **Transaction).await.map_err(Database)?;
    EmitStatus(Transaction, &Attempt.SessionId, Run).await
}
/// Run terminal transitions also settle any interrupted automatic reservation.
pub(crate) async fn SettleRun(Transaction: &mut Transaction<'_, Sqlite>, Run: &str) -> Result<()> {
    let Ids:Vec<String>=sqlx::query_scalar("SELECT Id FROM AutomaticCompactionAttempts WHERE RunId=? AND State='Started' ORDER BY Ordinal")
        .bind(Run).fetch_all(&mut **Transaction).await.map_err(Database)?;
    for Id in Ids {
        Fail(
            Transaction,
            Run,
            &Id,
            &Fault::New(
                "Run.Interrupted",
                "Run ended before automatic sampling settled",
            ),
            true,
        )
        .await?;
    }
    Ok(())
}
impl StoreJournal {
    pub(crate) async fn BeginAutomatic(
        &self,
        Attempt: &AutomaticCompactionAttempt,
    ) -> Result<bool> {
        ValidateDocument("AutomaticCompactionAttempt", &json!(Attempt))
            .map_err(|Error| Fault::New("Compaction.Attempt", Error))?;
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        let Row=sqlx::query("SELECT r.State,r.Snapshot,r.Request,s.State AS SessionState,EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=r.Id) AS Cancelled FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.Id=? AND r.SessionId=?")
            .bind(&self.RunId).bind(&self.SessionId).fetch_one(&mut **Transaction).await.map_err(Database)?;
        if matches!(Row.get::<&str, _>("SessionState"), "Paused" | "Pausing")
            && Row.get::<i64, _>("Cancelled") == 0
        {
            return Err(Fault::New(
                "Compaction.Paused",
                "Session paused before automatic reservation",
            ));
        }
        if Row.get::<i64, _>("Cancelled") != 0 || Row.get::<String, _>("SessionState") != "Active" {
            return Err(Fault::Cancelled());
        }
        let Snapshot: SessionSnapshot = Decode(Row.get("Snapshot"))?;
        let Snapshot = crate::Compaction::SelectedSnapshot(
            &mut Transaction,
            &Snapshot,
            &self.SessionId,
            &self.RunId,
            Attempt.ModelSelectionId.as_deref(),
        )
        .await?;
        let Request: RunRequest = Decode(Row.get("Request"))?;
        let Policy = Snapshot
            .Recipe
            .Compaction
            .as_ref()
            .and_then(|Policy| Policy.Automatic.as_ref())
            .ok_or_else(|| Fault::New("Compaction.Disabled", "Session has no automatic policy"))?;
        if Row.get::<String, _>("State") != "Running"
            || Attempt.RunId != self.RunId
            || Attempt.SessionId != self.SessionId
            || Attempt.State != "Started"
            || Attempt.ChargedOutputTokens != Attempt.ReservedOutputTokens
            || Attempt.ReservedOutputTokens
                > ArmillaryServerPorts::Compaction::SummaryBudget(
                    &Snapshot,
                    Snapshot.Recipe.Budget.MaxOutputTokens,
                    true,
                )
            || Attempt.InputTokens < Attempt.ThresholdTokens
            || Request.Workflow.is_some()
            || Request.Compaction.is_some()
        {
            return Err(Fault::New(
                "Compaction.State",
                "Automatic attempt does not own a normal running Session",
            ));
        }
        let Failures: Option<i64> = sqlx::query_scalar(
            "SELECT ConsecutiveFailures FROM AutomaticCompactionState WHERE SessionId=?",
        )
        .bind(&self.SessionId)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?;
        let Count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM AutomaticCompactionAttempts WHERE RunId=?")
                .bind(&self.RunId)
                .fetch_one(&mut **Transaction)
                .await
                .map_err(Database)?;
        // A Session without a state row has not failed yet.
        if match Failures {
            Some(Explicit) => Explicit,
            // A first attempt has no prior failures.
            None => 0,
        } as u64
            >= Policy.MaxConsecutiveFailures
            || Count as u64 >= Policy.MaxAttemptsPerRun
        {
            return Ok(false);
        }
        let Started:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AutomaticCompactionAttempts WHERE RunId=? AND State='Started')")
            .bind(&self.RunId).fetch_one(&mut **Transaction).await.map_err(Database)?;
        if Started {
            return Err(Fault::New(
                "Compaction.Attempt",
                "Automatic sampling is already pending",
            ));
        }
        let Source = Compaction::Projection(&mut Transaction, &self.SessionId).await?;
        if ArmillaryServerPorts::Compaction::SourceDigest(&Source) != Attempt.SourceDigest {
            return Err(Fault::New(
                "Compaction.Stale",
                "Automatic source changed before reservation",
            ));
        }
        sqlx::query("INSERT OR IGNORE INTO AutomaticCompactionState(SessionId) VALUES(?)")
            .bind(&self.SessionId)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        sqlx::query("INSERT INTO AutomaticCompactionAttempts(Id,SessionId,RunId,State,Body) VALUES(?,?,?,'Started',?)")
            .bind(&Attempt.Id).bind(&self.SessionId).bind(&self.RunId).bind(Encode(Attempt)?).execute(&mut **Transaction).await.map_err(Database)?;
        let Parent =
            crate::Budgets::RunAccount(&mut Transaction, &self.SessionId, &self.RunId).await?;
        let Deadline = crate::Budgets::State(&mut Transaction, &Parent)
            .await?
            .DeadlineAt;
        crate::Budgets::Delegate(
            &mut Transaction,
            &Parent,
            &format!("summary:{}", Attempt.Id),
            &self.SessionId,
            Attempt.ReservedOutputTokens,
            0,
            Deadline,
        )
        .await?;
        EmitStatus(&mut Transaction, &self.SessionId, &self.RunId).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(true)
    }
    pub(crate) async fn FailAutomatic(&self, Id: &str, Error: &Fault) -> Result<()> {
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        Fail(&mut Transaction, &self.RunId, Id, Error, false).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}
