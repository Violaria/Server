//! Known remote main turns can resume the original Run, never create a replacement.
use super::*;
use ArmillaryServerPorts::SamplingReservation;
fn Conflict() -> Fault {
    Fault::New(
        "Run.RecoveryConflict",
        "Original Run no longer matches its remote operation checkpoint",
    )
}
async fn Pending(
    Transaction: &mut Transaction<'_, Sqlite>,
    Run: &str,
) -> Result<Option<(SamplingReservation, String)>> {
    let Rows = sqlx::query("SELECT b.Id,b.ReservedTokens,a.Id AS AttemptId,EXISTS(SELECT 1 FROM GatewayRemoteOperations o JOIN GatewayOperationContexts c ON c.AttemptId=o.AttemptId JOIN GatewayOperationRequests q ON q.AttemptId=o.AttemptId WHERE o.AttemptId=a.Id AND json_extract(o.Body,'$.CancelReason') IS NULL) AS Known FROM BudgetSamples b LEFT JOIN GatewayAttempts a ON a.BudgetAccount=b.AccountId AND a.BudgetSample=b.Id WHERE b.Owner=? AND b.Kind='Main' AND b.OutputTokens IS NULL LIMIT 2")
        .bind(format!("run:{Run}")).fetch_all(&mut **Transaction).await.map_err(Database)?;
    if Rows.len() != 1 || !Rows[0].get::<bool, _>("Known") {
        return Ok(None);
    }
    let Row = &Rows[0];
    Ok(Some((
        SamplingReservation {
            Id: Row.get("Id"),
            Tokens: Row.get::<i64, _>("ReservedTokens") as u64,
        },
        Row.get("AttemptId"),
    )))
}
impl StoreJournal {
    pub(crate) async fn PendingRemoteSample(&self) -> Result<Option<SamplingReservation>> {
        let mut Transaction = self.Store.Pool.begin().await.map_err(Database)?;
        let Sample = Pending(&mut Transaction, &self.RunId).await?;
        Transaction.rollback().await.map_err(Database)?;
        Ok(Sample.map(|Sample| Sample.0))
    }
}
impl Store {
    /// Bounded scan. Claim rechecks the complete state under the write lock.
    pub async fn RecoverableRemoteRuns(
        &self,
        After: i64,
        Limit: u64,
    ) -> Result<Vec<(i64, String, String)>> {
        if After < 0 || !(1..=100).contains(&Limit) {
            return Err(Invalid("Invalid remote recovery page"));
        }
        sqlx::query_as("SELECT r.rowid,r.SessionId,r.Id FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.rowid>? AND (EXISTS(SELECT 1 FROM RunApprovalTurns t WHERE t.RunId=r.Id AND t.NeedsWorker=1 AND t.RunId IN (SELECT RunId FROM RecoverableApprovalTurns)) OR (s.State='Active' AND r.State='Interrupted' AND (EXISTS(SELECT 1 FROM BudgetSamples b JOIN GatewayAttempts a ON a.BudgetAccount=b.AccountId AND a.BudgetSample=b.Id JOIN GatewayRemoteOperations o ON o.AttemptId=a.Id JOIN GatewayOperationContexts c ON c.AttemptId=a.Id JOIN GatewayOperationRequests q ON q.AttemptId=a.Id WHERE b.Owner='run:'||r.Id AND b.Kind='Main' AND b.OutputTokens IS NULL AND json_extract(o.Body,'$.CancelReason') IS NULL AND c.DeadlineMs>?) OR EXISTS(SELECT 1 FROM SummaryPrograms p WHERE p.RunId=r.Id AND p.State='Active')))) ORDER BY r.rowid LIMIT ?")
            .bind(After).bind(crate::MemoryFederation::NowMs() as i64).bind(Limit as i64).fetch_all(&self.Pool).await.map_err(Database)
    }
    pub async fn RecoverRemoteRun(&self, Session: &str, Run: &str) -> Result<RunView> {
        let mut Transaction = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        let Row = sqlx::query(concat!(
            "SELECT ",
            RunColumns!(),
            ", (SELECT State FROM Sessions WHERE Id=Runs.SessionId) AS SessionState",
            " FROM Runs WHERE Id=? AND SessionId=?"
        ))
        .bind(Run)
        .bind(Session)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?
        .ok_or_else(Conflict)?;
        let Parked = sqlx::query("UPDATE RunApprovalTurns SET NeedsWorker=0 WHERE NeedsWorker=1 AND RunId=? AND RunId IN (SELECT t.RunId FROM RecoverableApprovalTurns t WHERE t.SessionId=?)")
            .bind(Run).bind(Session).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
        if Parked == 1 {
            sqlx::query("UPDATE Runs SET State='Queued',Error=NULL WHERE Id=?")
                .bind(Run)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
            EventTransaction(
                &mut Transaction,
                Session,
                Some(Run),
                None,
                "Run.State",
                json!({"RunId":Run,"State":"Queued","Reason":"ApprovalRecovery"}),
            )
            .await?;
            let mut Claimed = RunRow(&Row)?;
            Claimed.State = RunState::Queued;
            Claimed.Error = None;
            Transaction.Commit().await.map_err(Database)?;
            return Ok(Claimed);
        }
        let Original: RunRequest = Decode(Row.get("Request"))?;
        let Summary = SummaryCheckpoint(&mut Transaction, Session, Run).await?;
        if Row.get::<&str, _>("State") != "Interrupted"
            || Row.get::<&str, _>("SessionState") != "Active"
            || Original.Workflow.is_some()
            || (Original.Compaction.is_some() && !Summary)
        {
            return Err(Conflict());
        }
        let Latest: String =
            sqlx::query_scalar("SELECT Id FROM Runs WHERE SessionId=? ORDER BY rowid DESC LIMIT 1")
                .bind(Session)
                .fetch_one(&mut **Transaction)
                .await
                .map_err(Database)?;
        let Blocked: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Runs WHERE SessionId=? AND State IN ('Queued','Running','AwaitingPermission','ReconcileRequired')) OR EXISTS(SELECT 1 FROM Jobs WHERE SessionId=? AND State='ReconcileRequired') OR EXISTS(SELECT 1 FROM Calls WHERE RunId=? AND Result IS NULL) OR EXISTS(SELECT 1 FROM AgentExecutions WHERE SessionId=? AND State='ReconcileRequired') OR EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=?)")
            .bind(Session).bind(Session).bind(Run).bind(Session).bind(Run).fetch_one(&mut **Transaction).await.map_err(Database)?;
        if Latest != Run || Blocked {
            return Err(Conflict());
        }
        let mut RecoveredAttempt = None;
        if Summary {
            if Pending(&mut Transaction, Run).await?.is_some() {
                return Err(Conflict());
            }
        } else {
            let (_, Id) = Pending(&mut Transaction, Run).await?.ok_or_else(Conflict)?;
            let Attempt = AttemptTransaction(&mut Transaction, &Id).await?;
            let Call = CallTransaction(&mut Transaction, &Attempt.CallId).await?;
            if Call.Spec.Intent.Purpose != GatewayPurpose::Generate
                || !matches!(&Call.Spec.Intent.Owner, GatewayCallOwner::Run(Owner) if Owner.SessionId == Session && Owner.RunId == Run)
                || !matches!(
                    Attempt.State,
                    GatewayAttemptState::Dispatched
                        | GatewayAttemptState::Streaming
                        | GatewayAttemptState::Uncertain
                )
            {
                return Err(Conflict());
            }
            let Terminal: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM GatewayResponses WHERE AttemptId=? AND json_type(Body,'$.Payload.RemoteTermination') IS NOT NULL)")
            .bind(&Id).fetch_one(&mut **Transaction).await.map_err(Database)?;
            if Terminal {
                return Err(Conflict());
            }
            OperationContext::Check(&mut Transaction, &Call, &Attempt)
                .await?
                .ok_or_else(Conflict)?;
            Execution::CheckWorkspace(&mut Transaction, &Call).await?;
            CurrentTarget(&mut Transaction, &Attempt.Decision).await?;
            RecoveredAttempt = Some(Id);
        }
        let Account = crate::Budgets::RunAccount(&mut Transaction, Session, Run).await?;
        crate::Budgets::State(&mut Transaction, &Account)
            .await?
            .Deadline()?;
        let Closed: bool = sqlx::query_scalar("SELECT Closed FROM AgentBudgetAccounts WHERE Id=?")
            .bind(Account)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        if Closed {
            return Err(Conflict());
        }
        sqlx::query("UPDATE Runs SET State='Queued',Error=NULL WHERE Id=?")
            .bind(Run)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        EventTransaction(&mut Transaction, Session, Some(Run), None, "Run.State", json!({"RunId":Run,"State":"Queued","Reason":if Summary {"SummaryProgramRecovery"} else {"RemoteOperationRecovery"},"AttemptId":RecoveredAttempt})).await?;
        let mut View = RunRow(&Row)?;
        View.State = RunState::Queued;
        View.Error = None;
        Transaction.Commit().await.map_err(Database)?;
        Ok(View)
    }
}

async fn SummaryCheckpoint(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Run: &str,
) -> Result<bool> {
    let Body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM SummaryPrograms WHERE RunId=? AND State='Active'")
            .bind(Run)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    let Some(Body) = Body else { return Ok(false) };
    let Program: ArmillaryServerPorts::SummaryProgram = Decode(&Body)?;
    if Program.Original.SessionId != Session
        || Program.Original.RunId != Run
        || Program.SourceDigest
            != ArmillaryServerPorts::Compaction::SourceDigest(
                &crate::Compaction::Projection(Transaction, Session).await?,
            )
    {
        return Err(Conflict());
    }
    if let Some(Id) = &Program.AutomaticId {
        let Open: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AutomaticCompactionAttempts s JOIN AgentBudgetAccounts a ON a.Id='summary:'||s.Id WHERE s.Id=? AND s.RunId=? AND s.State='Started' AND a.Closed=0)")
            .bind(Id).bind(Run).fetch_one(&mut **Transaction).await.map_err(Database)?;
        if !Open {
            return Err(Conflict());
        }
    }
    if let Some(Step) = &Program.Pending {
        let Row = sqlx::query("SELECT b.OutputTokens,a.Id AS AttemptId FROM BudgetSamples b LEFT JOIN GatewayAttempts a ON a.BudgetAccount=b.AccountId AND a.BudgetSample=b.Id WHERE b.Owner=? AND b.Id=? AND b.Kind='Summary' AND b.ReservedTokens=?")
            .bind(format!("run:{Run}")).bind(&Step.SampleId).bind(Step.Tokens as i64).fetch_optional(&mut **Transaction).await.map_err(Database)?.ok_or_else(Conflict)?;
        if let Some(Id) = Row.get::<Option<String>, _>("AttemptId") {
            let Attempt = AttemptTransaction(Transaction, &Id).await?;
            if Attempt.State == GatewayAttemptState::Cancelled
                && Attempt.DispatchedAtUnixMs.is_none()
                && Row.get::<Option<i64>, _>("OutputTokens") == Some(0)
            {
                return Ok(true);
            }
            if Attempt.State == GatewayAttemptState::Prepared
                && Attempt.DispatchedAtUnixMs.is_none()
            {
                return Ok(true);
            }
            let Known: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM GatewayRemoteOperations o JOIN GatewayOperationContexts c ON c.AttemptId=o.AttemptId JOIN GatewayOperationRequests q ON q.AttemptId=o.AttemptId WHERE o.AttemptId=? AND json_extract(o.Body,'$.CancelReason') IS NULL) AND NOT EXISTS(SELECT 1 FROM GatewayResponses WHERE AttemptId=? AND json_type(Body,'$.Payload.RemoteTermination') IS NOT NULL)")
                .bind(&Id).bind(&Id).fetch_one(&mut **Transaction).await.map_err(Database)?;
            if !Known || Row.get::<Option<i64>, _>("OutputTokens").is_some() {
                return Err(Conflict());
            }
            let Call = CallTransaction(Transaction, &Attempt.CallId).await?;
            if Call.Spec.Intent.Purpose != GatewayPurpose::Summarize
                || !matches!(&Call.Spec.Intent.Owner,GatewayCallOwner::Run(Owner) if Owner.SessionId==Session && Owner.RunId==Run)
            {
                return Err(Conflict());
            }
            OperationContext::Check(Transaction, &Call, &Attempt)
                .await?
                .ok_or_else(Conflict)?;
            Execution::CheckWorkspace(Transaction, &Call).await?;
            CurrentTarget(Transaction, &Attempt.Decision).await?;
        } else if Row.get::<Option<i64>, _>("OutputTokens").is_some() {
            return Err(Conflict());
        }
    }
    Ok(true)
}
