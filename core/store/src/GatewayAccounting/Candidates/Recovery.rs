use super::*;
use ArmillaryServerPorts::{Compaction::SourceDigest, SamplingReservation};

fn Rejected() -> Fault {
    Fault::New(
        "Run.RecoveryConflict",
        "Run no longer matches its unpublished candidate checkpoint",
    )
}
fn Fingerprint(Run: &str, Key: &str, Request: &RunCandidateRecoveryRequest) -> Result<String> {
    crate::RequireIdempotencyKey(Key)?;
    ValidateDocument("RunCandidateRecoveryRequest", &json!(Request))
        .map_err(|_| Fault::New("Request.Invalid", "Invalid candidate recovery request"))?;
    Ok(Digest(
        Encode(&json!({"RunId":Run,"Request":Request}))?.as_bytes(),
    ))
}
async fn Prior(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Key: &str,
    Hash: &str,
) -> Result<Option<RunView>> {
    let Row = sqlx::query(
        "SELECT RequestHash,Body FROM RunCandidateRecoveries WHERE SessionId=? AND OperationId=?",
    )
    .bind(Session)
    .bind(Key)
    .fetch_optional(&mut **Transaction)
    .await
    .map_err(Database)?;
    Row.map(|Row| {
        if Row.get::<&str, _>("RequestHash") != Hash {
            return Err(Fault::New(
                "Idempotency.Conflict",
                "Recovery key belongs to another request",
            ));
        }
        Decode(Row.get("Body"))
    })
    .transpose()
}
async fn Pending(
    Transaction: &mut Transaction<'_, Sqlite>,
    Run: &str,
) -> Result<Option<(SamplingReservation, String)>> {
    let Rows = sqlx::query("SELECT b.Id,b.ReservedTokens,a.Id AS AttemptId,s.AttemptId AS CandidateAttempt FROM BudgetSamples b LEFT JOIN GatewayAttempts a ON a.BudgetAccount=b.AccountId AND a.BudgetSample=b.Id LEFT JOIN ModelCandidateSelections s ON s.AttemptId=a.Id WHERE b.Owner=? AND b.Kind='Main' AND b.OutputTokens IS NULL LIMIT 2")
        .bind(format!("run:{Run}")).fetch_all(&mut **Transaction).await.map_err(Database)?;
    if Rows.len() > 1 {
        return Err(Rejected());
    }
    Rows.first()
        .map(|Rows| {
            let Attempt: Option<String> = Rows.get("CandidateAttempt");
            Ok((
                SamplingReservation {
                    Id: Rows.get("Id"),
                    Tokens: Rows.get::<i64, _>("ReservedTokens") as u64,
                },
                Attempt.ok_or_else(Rejected)?,
            ))
        })
        .transpose()
}

impl StoreJournal {
    pub(crate) async fn PendingCandidateSample(&self) -> Result<Option<SamplingReservation>> {
        let mut Transaction = self.Store.Pool.begin().await.map_err(Database)?;
        Ok(Pending(&mut Transaction, &self.RunId)
            .await?
            .map(|Value| Value.0))
    }
}

impl Store {
    pub async fn LookupRunCandidateRecovery(
        &self,
        Session: &str,
        Run: &str,
        Key: &str,
        Request: &RunCandidateRecoveryRequest,
    ) -> Result<Option<RunView>> {
        let Hash = Fingerprint(Run, Key, Request)?;
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        Prior(&mut Transaction, Session, Key, &Hash).await
    }
    pub async fn RunRequest(&self, Session: &str, Run: &str) -> Result<RunRequest> {
        let Body: Option<String> =
            sqlx::query_scalar("SELECT Request FROM Runs WHERE SessionId=? AND Id=?")
                .bind(Session)
                .bind(Run)
                .fetch_optional(&self.Pool)
                .await
                .map_err(Database)?;
        Decode(
            &Body
                .ok_or_else(|| Fault::New("Run.NotFound", "Run does not exist in this Session"))?,
        )
    }
    /// Resume only a captured candidate turn. This does not create input, refill a
    /// budget, change a model, or make an unknown external effect repeatable.
    pub async fn RecoverRunCandidates(
        &self,
        Session: &str,
        Run: &str,
        Key: &str,
        Request: &RunCandidateRecoveryRequest,
    ) -> Result<(RunView, bool)> {
        let Hash = Fingerprint(Run, Key, Request)?;
        let mut Transaction = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        if let Some(Saved) = Prior(&mut Transaction, Session, Key, &Hash).await? {
            return Ok((Saved, false));
        }
        let Row = sqlx::query(concat!(
            "SELECT ", RunColumns!(),
            ", (SELECT State FROM Sessions WHERE Id=Runs.SessionId) AS SessionState, EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=Runs.Id) AS Cancelled",
            " FROM Runs WHERE Id=? AND SessionId=?"
        ))
            .bind(Run).bind(Session).fetch_optional(&mut **Transaction).await.map_err(Database)?.ok_or_else(|| Fault::New("Run.NotFound", "Run does not exist in this Session"))?;
        if Row.get::<&str, _>("State") != "Interrupted"
            || Row.get::<&str, _>("SessionState") != "Active"
            || Row.get::<bool, _>("Cancelled")
        {
            return Err(Rejected());
        }
        let Original: RunRequest = Decode(Row.get("Request"))?;
        if Original.Workflow.is_some() || Original.Compaction.is_some() {
            return Err(Rejected());
        }
        let Latest: String =
            sqlx::query_scalar("SELECT Id FROM Runs WHERE SessionId=? ORDER BY rowid DESC LIMIT 1")
                .bind(Session)
                .fetch_one(&mut **Transaction)
                .await
                .map_err(Database)?;
        let Blocked: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Runs WHERE SessionId=? AND State IN ('Queued','Running','AwaitingPermission','ReconcileRequired')) OR EXISTS(SELECT 1 FROM Jobs WHERE SessionId=? AND State='ReconcileRequired') OR EXISTS(SELECT 1 FROM Calls WHERE RunId=? AND Result IS NULL) OR EXISTS(SELECT 1 FROM AgentExecutions WHERE SessionId=? AND State='ReconcileRequired')")
            .bind(Session).bind(Session).bind(Run).bind(Session).fetch_one(&mut **Transaction).await.map_err(Database)?;
        if Latest != Run || Blocked {
            return Err(Rejected());
        }
        let Account = crate::Budgets::RunAccount(&mut Transaction, Session, Run).await?;
        crate::Budgets::State(&mut Transaction, &Account)
            .await?
            .Deadline()?;
        let (_, Attempt) = Pending(&mut Transaction, Run).await?.ok_or_else(Rejected)?;
        if Attempt != Request.AttemptId {
            return Err(Rejected());
        }
        let Selection = Load(&mut Transaction, &Attempt)
            .await?
            .ok_or_else(Rejected)?;
        if Selection.ResultDigest != Request.ResultDigest {
            return Err(Conflict());
        }
        let Anchor: Option<String> = sqlx::query_scalar(
            "SELECT SourceDigest FROM ModelCandidateRunAnchors WHERE AttemptId=? AND RunId=?",
        )
        .bind(&Attempt)
        .bind(Run)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?;
        let Source = crate::Compaction::Projection(&mut Transaction, Session).await?;
        if Anchor.as_deref() != Some(SourceDigest(&Source).as_str()) {
            return Err(Rejected());
        }
        // A missing or modified response cannot turn recovery into fresh inference.
        let Outcome = Receipt(&mut Transaction, &Attempt).await?;
        if ResponseDigest(&Outcome.Receipt())? != Request.ResultDigest {
            return Err(Conflict());
        }
        sqlx::query("UPDATE Runs SET State='Queued',Error=NULL WHERE Id=?")
            .bind(Run)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        let mut View = RunRow(&Row)?;
        View.State = RunState::Queued;
        View.Error = None;
        sqlx::query("INSERT INTO RunCandidateRecoveries(SessionId,OperationId,RequestHash,Body) VALUES(?,?,?,?)")
            .bind(Session).bind(Key).bind(Hash).bind(Encode(&View)?).execute(&mut **Transaction).await.map_err(Database)?;
        EventTransaction(
            &mut Transaction,
            Session,
            Some(Run),
            None,
            "Run.State",
            json!({"RunId":Run,"State":"Queued","Reason":"CandidateRecovery","AttemptId":Attempt}),
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok((View, true))
    }
}
