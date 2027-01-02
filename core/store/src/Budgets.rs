//! One transaction ledger for main Runs, summary scopes and delegated executions.
//! Accounts record only their own samples; parents hold child allowances/costs.
use super::*;
use ArmillaryServerPorts::{BudgetState, ModelOutput, SamplingKind, SamplingReservation};
use chrono::{DateTime, SecondsFormat, Utc};

fn Now() -> DateTime<Utc> {
    std::time::SystemTime::now().into()
}
fn KindName(Kind: SamplingKind) -> &'static str {
    match Kind {
        SamplingKind::Main => "Main",
        // The ledger knows one kind beside the main conversation.
        SamplingKind::Summary | SamplingKind::Judgment => "Summary",
    }
}
pub(crate) async fn State(
    Transaction: &mut Transaction<'_, Sqlite>,
    Account: &str,
) -> Result<BudgetState> {
    let Row = sqlx::query("SELECT * FROM AgentBudgetAccounts WHERE Id=?")
        .bind(Account)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?
        .ok_or_else(|| Fault::New("Budget.Missing", "Execution has no durable budget account"))?;
    let (WorkflowTokens, WorkflowTurns): (i64, i64) = sqlx::query_as("SELECT coalesce(sum(coalesce(OutputTokens,ReservedTokens)),0),coalesce(sum(Turns),0) FROM WorkflowAccountSamples WHERE AccountId=?")
        .bind(Account).fetch_one(&mut **Transaction).await.map_err(Database)?;
    Ok(BudgetState {
        LimitTokens: Row.get::<i64, _>("LimitTokens") as u64,
        OwnTokens: Row.get::<i64, _>("OwnTokens") as u64,
        ReservedTokens: Row.get::<i64, _>("ReservedTokens") as u64,
        DelegatedTokens: (Row.get::<i64, _>("DelegatedTokens") + WorkflowTokens) as u64,
        Turns: (Row.get::<i64, _>("Turns") + WorkflowTurns) as u64,
        MaxTurns: Row.get::<i64, _>("MaxTurns") as u64,
        DeadlineAt: DateTime::parse_from_rfc3339(Row.get("DeadlineAt"))
            .map_err(Database)?
            .with_timezone(&Utc),
    })
}
pub(crate) async fn RunAccount(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Run: &str,
) -> Result<String> {
    sqlx::query_scalar("SELECT l.AccountId FROM RunBudgetLinks l JOIN AgentBudgetAccounts a ON a.Id=l.AccountId JOIN Runs r ON r.Id=l.RunId WHERE l.RunId=? AND a.SessionId=? AND r.SessionId=?")
        .bind(Run).bind(Session).bind(Session).fetch_optional(&mut **Transaction).await.map_err(Database)?
        .ok_or_else(|| Fault::New("Budget.Missing", "Run has no durable budget account"))
}
pub(crate) async fn CreateAccount(
    Transaction: &mut Transaction<'_, Sqlite>,
    Account: &str,
    Session: &str,
    Tokens: u64,
    Turns: u64,
    Deadline: DateTime<Utc>,
) -> Result<()> {
    sqlx::query("INSERT INTO AgentBudgetAccounts(Id,SessionId,LimitTokens,MaxTurns,DeadlineAt) VALUES(?,?,?,?,?)")
        .bind(Account).bind(Session).bind(Tokens as i64).bind(Turns as i64)
        .bind(Deadline.to_rfc3339_opts(SecondsFormat::Millis,true)).execute(&mut **Transaction).await.map_err(Database)?;
    Ok(())
}
pub(crate) async fn AdmitRun(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Run: &str,
    Budget: &Budget,
    Prior: Option<&str>,
) -> Result<()> {
    let Account = if let Some(Prior) = Prior {
        let Account = RunAccount(Transaction, Session, Prior).await?;
        // Explicit retry carries the original account, including unknown samples,
        // live background holds and its original deadline. No refill on attachment.
        State(Transaction, &Account).await?.Deadline()?;
        Account
    } else {
        let Account = format!("run:{Run}");
        CreateAccount(
            Transaction,
            &Account,
            Session,
            Budget.MaxOutputTokens,
            Budget.MaxTurns,
            Now() + chrono::Duration::seconds(Budget.TimeoutSeconds as i64),
        )
        .await?;
        Account
    };
    sqlx::query("INSERT INTO RunBudgetLinks(RunId,AccountId) VALUES(?,?)")
        .bind(Run)
        .bind(Account)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Ok(())
}
/// Reserve a child's whole envelope once. Its own sampling never charges parent
/// own_tokens again; terminal settlement replaces this hold with the actual cost.
pub(crate) async fn Delegate(
    Transaction: &mut Transaction<'_, Sqlite>,
    Parent: &str,
    Child: &str,
    Session: &str,
    Tokens: u64,
    Turns: u64,
    Deadline: DateTime<Utc>,
) -> Result<DateTime<Utc>> {
    let Original = State(Transaction, Parent).await?;
    if Tokens > Original.RemainingTokens() {
        return Err(Fault::New(
            "Agent.Budget",
            "Origin lacks unreserved delegation budget",
        ));
    }
    let Deadline = Deadline.min(Original.DeadlineAt);
    if Deadline <= Now() {
        return Err(Fault::New("Agent.Budget", "Origin deadline has expired"));
    }
    let Changed = sqlx::query("UPDATE AgentBudgetAccounts SET DelegatedTokens=DelegatedTokens+? WHERE Id=? AND SessionId=? AND Closed=0 AND OwnTokens+ReservedTokens+DelegatedTokens+?<=LimitTokens")
        .bind(Tokens as i64).bind(Parent).bind(Session).bind(Tokens as i64).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
    if Changed != 1 {
        return Err(Fault::New(
            "Agent.Budget",
            "Origin lacks unreserved delegation budget",
        ));
    }
    CreateAccount(Transaction, Child, Session, Tokens, Turns, Deadline).await?;
    sqlx::query("INSERT INTO BudgetHolds(ChildAccount,ParentAccount,Allowance) VALUES(?,?,?)")
        .bind(Child)
        .bind(Parent)
        .bind(Tokens as i64)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Ok(Deadline)
}
pub(crate) async fn Reserve(
    Transaction: &mut Transaction<'_, Sqlite>,
    Account: &str,
    Owner: &str,
    Id: &str,
    Kind: SamplingKind,
    Tokens: u64,
) -> Result<()> {
    let Current = State(Transaction, Account).await?;
    Current.Deadline()?;
    if Tokens == 0 || Tokens > Current.RemainingTokens() {
        return Err(Fault::New(
            "Budget.Output",
            "Sampling exceeds the unreserved output budget",
        ));
    }
    let Turn = if Kind == SamplingKind::Main { 1i64 } else { 0 };
    if Turn == 1 && Current.Turns >= Current.MaxTurns {
        return Err(Fault::New(
            "Budget.Turns",
            "Execution exhausted its persisted turn budget",
        ));
    }
    let Changed=sqlx::query("UPDATE AgentBudgetAccounts SET ReservedTokens=ReservedTokens+?,Turns=Turns+? WHERE Id=? AND Closed=0 AND OwnTokens+ReservedTokens+DelegatedTokens+?<=LimitTokens")
        .bind(Tokens as i64).bind(Turn).bind(Account).bind(Tokens as i64).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
    if Changed != 1 {
        return Err(Fault::New(
            "Budget.Closed",
            "Budget account no longer accepts sampling",
        ));
    }
    sqlx::query(
        "INSERT INTO BudgetSamples(AccountId,Id,Owner,Kind,ReservedTokens) VALUES(?,?,?,?,?)",
    )
    .bind(Account)
    .bind(Id)
    .bind(Owner)
    .bind(KindName(Kind))
    .bind(Tokens as i64)
    .execute(&mut **Transaction)
    .await
    .map_err(Database)?;
    Ok(())
}
/// Resolve a known receipt even after its account/ancestor holds were sealed.
/// The caller must atomically verify and mark the individual sampling receipt;
/// this helper alone is not idempotent and never reopens execution authority.
pub(crate) async fn ChargeKnownReservation(
    Transaction: &mut Transaction<'_, Sqlite>,
    Account: &str,
    Reserved: u64,
    Actual: u64,
) -> Result<()> {
    if Actual > Reserved || Reserved > i64::MAX as u64 {
        return Err(Fault::New(
            "Budget.Output",
            "Known cost exceeds its reservation",
        ));
    }
    let Changed = sqlx::query("UPDATE AgentBudgetAccounts SET ReservedTokens=ReservedTokens-?,OwnTokens=OwnTokens+? WHERE Id=? AND ReservedTokens>=?")
        .bind(Reserved as i64).bind(Actual as i64).bind(Account).bind(Reserved as i64)
        .execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
    if Changed != 1 {
        return Err(Database("Execution reservation is inconsistent"));
    }
    let Refund = (Reserved - Actual) as i64;
    let mut Account = Account.to_owned();
    for _ in 0..64 {
        let Parent: Option<String> = sqlx::query_scalar(
            "SELECT ParentAccount FROM BudgetHolds WHERE ChildAccount=? AND Settled=1",
        )
        .bind(&Account)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?;
        let Some(Parent) = Parent else {
            return Ok(());
        };
        let Changed = sqlx::query("UPDATE AgentBudgetAccounts SET DelegatedTokens=DelegatedTokens-? WHERE Id=? AND DelegatedTokens>=?")
            .bind(Refund).bind(&Parent).bind(Refund).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
        if Changed != 1 {
            return Err(Database("Settled ancestor reservation is inconsistent"));
        }
        Account = Parent;
    }
    Err(Database("Budget ancestry exceeds bound"))
}

pub(crate) async fn Confirm(
    Transaction: &mut Transaction<'_, Sqlite>,
    Account: &str,
    Owner: &str,
    Reservation: &SamplingReservation,
    Output: &ModelOutput,
) -> Result<bool> {
    crate::GatewayAccounting::GuardRemoteAccountCommit(Transaction, Account, &Reservation.Id)
        .await?;
    if Output.Message.Native.is_some() {
        let Session: String =
            sqlx::query_scalar("SELECT SessionId FROM AgentBudgetAccounts WHERE Id=?")
                .bind(Account)
                .fetch_one(&mut **Transaction)
                .await
                .map_err(Database)?;
        crate::Native::ValidateTransaction(Transaction, &Session, &Output.Message).await?;
    }
    ValidateDocument("Message", &json!(Output.Message))
        .map_err(|Error| Fault::New("Model.InvalidMessage", Error))?;
    if Output.Message.Role != "Assistant" {
        return Err(Fault::New(
            "Model.InvalidMessage",
            "Model must return an assistant message",
        ));
    }
    let Receipt = Encode(&json!({"Message":Output.Message,"OutputTokens":Output.OutputTokens}))?;
    let Fingerprint = Digest(Receipt.as_bytes());
    let Row=sqlx::query("SELECT ReservedTokens,OutputTokens,ResultDigest FROM BudgetSamples WHERE AccountId=? AND Owner=? AND Id=?")
        .bind(Account).bind(Owner).bind(&Reservation.Id).fetch_optional(&mut **Transaction).await.map_err(Database)?
        .ok_or_else(||Fault::New("Budget.Reservation", "Sampling reservation does not belong to this execution"))?;
    let Reserved = Row.get::<i64, _>("ReservedTokens") as u64;
    if Reservation.Tokens != Reserved || Output.OutputTokens > Reserved {
        return Err(Fault::New(
            "Budget.Output",
            "Receipt exceeds or changes its sampling reservation",
        ));
    }
    if let Some(Saved) = Row.get::<Option<String>, _>("ResultDigest") {
        if Saved == Fingerprint {
            return Ok(false);
        }
        return Err(Fault::New(
            "Budget.ReceiptConflict",
            "Sampling has a different confirmed receipt",
        ));
    }
    let Changed=sqlx::query("UPDATE AgentBudgetAccounts SET ReservedTokens=ReservedTokens-?,OwnTokens=OwnTokens+? WHERE Id=? AND Closed=0 AND ReservedTokens>=?")
        .bind(Reserved as i64).bind(Output.OutputTokens as i64).bind(Account).bind(Reserved as i64).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
    if Changed != 1 {
        return Err(Fault::New(
            "Budget.Closed",
            "Sampling account is already settled",
        ));
    }
    sqlx::query(
        "UPDATE BudgetSamples SET OutputTokens=?,ResultDigest=? WHERE AccountId=? AND Id=?",
    )
    .bind(Output.OutputTokens as i64)
    .bind(Fingerprint)
    .bind(Account)
    .bind(&Reservation.Id)
    .execute(&mut **Transaction)
    .await
    .map_err(Database)?;
    crate::GatewayAccounting::ConfirmedAccount(Transaction, Account, &Reservation.Id, Output)
        .await?;
    Ok(true)
}
/// Sealing prevents a late sample from changing a hold already returned upstream.
/// Unknown reservations remain charged. A completed parent waits for live children
/// before its own hold can settle; their final refund propagates to the root once.
pub(crate) async fn Close(Transaction: &mut Transaction<'_, Sqlite>, Account: &str) -> Result<()> {
    sqlx::query("UPDATE AgentBudgetAccounts SET Closed=1 WHERE Id=?")
        .bind(Account)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    let mut Account = Account.to_owned();
    for _ in 0..64 {
        let Closed: bool = sqlx::query_scalar("SELECT Closed FROM AgentBudgetAccounts WHERE Id=?")
            .bind(&Account)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        let Live: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM BudgetHolds WHERE ParentAccount=? AND Settled=0)",
        )
        .bind(&Account)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
        if !Closed || Live {
            return Ok(());
        }
        let Hold = sqlx::query(
            "SELECT ParentAccount,Allowance FROM BudgetHolds WHERE ChildAccount=? AND Settled=0",
        )
        .bind(&Account)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?;
        let Some(Hold) = Hold else {
            return Ok(());
        };
        let Charged = State(Transaction, &Account).await?.ChargedTokens();
        let Allowance = Hold.get::<i64, _>("Allowance") as u64;
        let Refund = Allowance
            .checked_sub(Charged)
            .ok_or_else(|| Database("Delegation account exceeds its hold"))?;
        let Parent: String = Hold.get("ParentAccount");
        let Changed=sqlx::query("UPDATE AgentBudgetAccounts SET DelegatedTokens=DelegatedTokens-? WHERE Id=? AND DelegatedTokens>=?")
            .bind(Refund as i64).bind(&Parent).bind(Refund as i64).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
        if Changed != 1 {
            return Err(Database("Parent delegation hold is inconsistent"));
        }
        sqlx::query("UPDATE BudgetHolds SET Settled=1 WHERE ChildAccount=? AND Settled=0")
            .bind(&Account)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Account = Parent;
    }
    Err(Database("Budget ancestry exceeds its bound"))
}

impl StoreJournal {
    pub(crate) async fn SamplingState(&self) -> Result<BudgetState> {
        let mut Transaction = self.Store.Pool.begin().await.map_err(Database)?;
        let Account = RunAccount(&mut Transaction, &self.SessionId, &self.RunId).await?;
        State(&mut Transaction, &Account).await
    }
    pub(crate) async fn SamplingGuard(
        &self,
        Transaction: &mut Transaction<'_, Sqlite>,
        Dispatch: bool,
    ) -> Result<SessionSnapshot> {
        let Row=sqlx::query("SELECT r.State,r.Snapshot,s.State AS SessionState,EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=r.Id) AS Cancelled FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.Id=? AND r.SessionId=?")
            .bind(&self.RunId).bind(&self.SessionId).fetch_one(&mut **Transaction).await.map_err(Database)?;
        if Row.get::<&str, _>("State") != "Running" {
            return Err(Fault::New("Budget.Owner", "Run no longer owns sampling"));
        }
        if Dispatch {
            if Row.get::<i64, _>("Cancelled") != 0
                || matches!(Row.get::<&str, _>("SessionState"), "Closing" | "Closed")
            {
                return Err(Fault::Cancelled());
            }
            if Row.get::<&str, _>("SessionState") != "Active" {
                return Err(Fault::New(
                    "Budget.Paused",
                    "Session paused before sampling",
                ));
            }
        }
        Decode(Row.get("Snapshot"))
    }
    pub(crate) async fn ReserveSample(
        &self,
        Kind: SamplingKind,
        Tokens: u64,
        Selection: Option<&str>,
    ) -> Result<SamplingReservation> {
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        let SampleId = Id();
        let Reference = self
            .ReserveSampleTransaction(&mut Transaction, Kind, Tokens, &SampleId, Selection)
            .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(SamplingReservation {
            Id: Reference.ReservationId,
            Tokens,
        })
    }
    pub(crate) async fn ReserveSampleTransaction(
        &self,
        Transaction: &mut Transaction<'_, Sqlite>,
        Kind: SamplingKind,
        Tokens: u64,
        SampleId: &str,
        Selection: Option<&str>,
    ) -> Result<GatewayExecutionBudgetRef> {
        let Snapshot = self.SamplingGuard(Transaction, true).await?;
        let Snapshot = crate::Compaction::SelectedSnapshot(
            Transaction,
            &Snapshot,
            &self.SessionId,
            &self.RunId,
            Selection,
        )
        .await?;
        let mut Account = RunAccount(Transaction, &self.SessionId, &self.RunId).await?;
        let Owner = format!("run:{}", self.RunId);
        let Cap = match Kind {
            SamplingKind::Main | SamplingKind::Judgment => Snapshot.Binding.MaxOutputTokens,
            SamplingKind::Summary => {
                let Policy = Snapshot.Recipe.Compaction.as_ref().ok_or_else(|| {
                    Fault::New("Compaction.Disabled", "Session has no summary policy")
                })?;
                let Active: Option<String> = sqlx::query_scalar(
                    "SELECT Id FROM AutomaticCompactionAttempts WHERE RunId=? AND State='Started'",
                )
                .bind(&self.RunId)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?;
                if let Some(Id) = Active {
                    Account = format!("summary:{Id}");
                }
                Policy
                    .MaxSummaryTokens
                    .min(Snapshot.Binding.MaxOutputTokens)
            }
        };
        if Tokens > Cap {
            return Err(Fault::New(
                "Budget.Output",
                "Sampling exceeds its configured per-call limit",
            ));
        }
        Reserve(Transaction, &Account, &Owner, SampleId, Kind, Tokens).await?;
        if Kind == SamplingKind::Main {
            crate::ModelSelectors::Sampling::Reserve(
                Transaction,
                &Snapshot,
                &self.InferenceAuthority()?.Owner,
                &SamplingReservation {
                    Id: SampleId.into(),
                    Tokens,
                },
                crate::ModelSelectors::Sampling::OwnerBudget::Account(&Account),
            )
            .await?;
        }
        Ok(GatewayExecutionBudgetRef {
            AccountId: Account,
            ReservationId: SampleId.into(),
            ReservedOutputTokens: Tokens,
        })
    }
    /// A step an external client decided: one turn of the budget and the
    /// assistant message its call belongs to. No model produced it.
    pub(crate) async fn CommitStep(&self, Call: &ToolCall) -> Result<()> {
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        self.SamplingGuard(&mut Transaction, true).await?;
        let Account = RunAccount(&mut Transaction, &self.SessionId, &self.RunId).await?;
        let Owner = format!("run:{}", self.RunId);
        let Reservation = SamplingReservation {
            Id: Id(),
            Tokens: 1,
        };
        Reserve(
            &mut Transaction,
            &Account,
            &Owner,
            &Reservation.Id,
            SamplingKind::Main,
            Reservation.Tokens,
        )
        .await?;
        let mut Message = TextMessage("Assistant", "");
        Message.Id = format!("step:{}:{}", self.RunId, Reservation.Id);
        for Block in &mut Message.Blocks {
            Block.Kind = "ToolCall".into();
            Block.Text = None;
            Block.ToolCall = Some(Call.clone());
        }
        let Output = ModelOutput {
            Message,
            OutputTokens: 0,
        };
        Confirm(&mut Transaction, &Account, &Owner, &Reservation, &Output).await?;
        MessageTransaction(
            &mut Transaction,
            &self.SessionId,
            &self.RunId,
            &Output.Message,
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    pub(crate) async fn CommitSample(
        &self,
        Reservation: &SamplingReservation,
        Output: &ModelOutput,
    ) -> Result<()> {
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        self.SamplingGuard(&mut Transaction, false).await?;
        let Owner = format!("run:{}", self.RunId);
        let Row = sqlx::query("SELECT AccountId,Kind FROM BudgetSamples WHERE Owner=? AND Id=?")
            .bind(&Owner)
            .bind(&Reservation.Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
            .ok_or_else(|| Fault::New("Budget.Reservation", "Sampling reservation is absent"))?;
        if Confirm(
            &mut Transaction,
            Row.get("AccountId"),
            &Owner,
            Reservation,
            Output,
        )
        .await?
            && Row.get::<&str, _>("Kind") == "Main"
        {
            let mut Message = Output.Message.clone();
            Message.Id = format!("model:{}:{}", self.RunId, Reservation.Id);
            MessageTransaction(&mut Transaction, &self.SessionId, &self.RunId, &Message).await?;
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}

/// Finish refunds whose child account closed before its hold settled.
pub(crate) async fn Recover(Store: &Store) -> Result<()> {
    let mut Transaction = Store.Write.Begin(&Store.Pool).await.map_err(Database)?;
    let Accounts:Vec<String>=sqlx::query_scalar("SELECT h.ChildAccount FROM BudgetHolds h JOIN AgentBudgetAccounts a ON a.Id=h.ChildAccount WHERE a.Closed=1 AND h.Settled=0")
        .fetch_all(&mut **Transaction).await.map_err(Database)?;
    for Account in Accounts {
        Close(&mut Transaction, &Account).await?;
    }
    Transaction.Commit().await.map_err(Database)?;
    Ok(())
}
