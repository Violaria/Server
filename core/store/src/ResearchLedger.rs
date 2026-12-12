//! Durable web request allowances share the accepted execution's root account.
use crate::*;
use ArmillaryServerPorts::{Gateway::Ledger::DispatchAuthority, Research::Ledger::*};

fn Fault(Code: &str, Message: &str) -> Fault {
    Fault::New(Code, Message)
}
fn Session(Authority: &DispatchAuthority) -> Result<&str> {
    match &Authority.Owner {
        GatewayCallOwner::Run(Owner) => Ok(&Owner.SessionId),
        GatewayCallOwner::Agent(Owner) => Ok(&Owner.SessionId),
        GatewayCallOwner::Workflow(Owner) => Ok(&Owner.SessionId),
        _ => Err(Fault(
            "Research.Owner",
            "Research requires an accepted Agent or workflow execution",
        )),
    }
}
async fn RootAccount(
    Transaction: &mut Transaction<'_, Sqlite>,
    Authority: &DispatchAuthority,
) -> Result<String> {
    let Session = Session(Authority)?;
    let mut Account = match &Authority.Owner {
        GatewayCallOwner::Run(Owner) => {
            Budgets::RunAccount(Transaction, Session, &Owner.RunId).await?
        }
        GatewayCallOwner::Agent(Owner) => format!("agent:{}", Owner.ExecutionId),
        GatewayCallOwner::Workflow(Owner) => {
            let Run: String =
                sqlx::query_scalar("SELECT RunId FROM Jobs WHERE Id=? AND SessionId=?")
                    .bind(&Owner.JobId)
                    .bind(Session)
                    .fetch_one(&mut **Transaction)
                    .await
                    .map_err(Database)?;
            Budgets::RunAccount(Transaction, Session, &Run).await?
        }
        _ => unreachable!("session validated owner"),
    };
    for _ in 0..64 {
        let Belongs: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM AgentBudgetAccounts WHERE Id=? AND SessionId=?)",
        )
        .bind(&Account)
        .bind(Session)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
        if !Belongs {
            return Err(Fault(
                "Research.Owner",
                "Research account belongs to another Session",
            ));
        }
        // Settled holds still establish ancestry. Closing a parent does not refill
        // a background child or workflow's allowance.
        let Parent: Option<String> =
            sqlx::query_scalar("SELECT ParentAccount FROM BudgetHolds WHERE ChildAccount=?")
                .bind(&Account)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?;
        match Parent {
            Some(Parent) => Account = Parent,
            None => return Ok(Account),
        }
    }
    Err(Fault(
        "Research.Owner",
        "Execution ancestry exceeds the supported depth",
    ))
}

async fn Policy(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Operation: &Operation,
) -> Result<(ResearchBudget, ResearchScope)> {
    let Text: String = sqlx::query_scalar("SELECT Snapshot FROM Sessions WHERE Id=?")
        .bind(Session)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
    let Snapshot: SessionSnapshot = Decode(&Text)?;
    let Binding = Snapshot
        .Recipe
        .Research
        .as_ref()
        .ok_or_else(|| Fault("Research.Disabled", "Session has no research binding"))?;
    let Resolved = Snapshot.Research.as_ref().ok_or_else(|| {
        Fault(
            "Research.Binding",
            "Session has no frozen research configuration",
        )
    })?;
    let Scope = match Operation {
        Operation::Search { Binding: Alias } if Binding.Search.contains_key(Alias) => {
            Resolved.Search.get(Alias).map(|Search| &Search.Scope)
        }
        Operation::Fetch if Binding.FetchScope.is_some() => Resolved.FetchScope.as_ref(),
        _ => None,
    }
    .ok_or_else(|| {
        Fault(
            "Research.Binding",
            "Research operation is not bound in this Session",
        )
    })?;
    ValidateDocument("ResearchBudget", &json!(Binding.Budget))
        .map_err(|Error| Fault("Research.Budget", &Error))?;
    ValidateDocument("ResearchScope", &json!(Scope))
        .map_err(|Error| Fault("Research.Scope", &Error))?;
    Ok((Binding.Budget.clone(), Scope.clone()))
}

async fn Row(
    Transaction: &mut Transaction<'_, Sqlite>,
    Authority: &DispatchAuthority,
    Reservation: &Reservation,
) -> Result<SqliteRow> {
    let Row = sqlx::query("SELECT * FROM ResearchRequests WHERE Id=?")
        .bind(&Reservation.Id)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?
        .ok_or_else(|| {
            Fault(
                "Research.Reservation",
                "Research reservation is unavailable",
            )
        })?;
    if Row.get::<String, _>("Owner") != Encode(&Authority.Owner)?
        || Row.get::<String, _>("Reservation") != Encode(Reservation)?
        || Row.get::<String, _>("Fence") != Encode(&Authority.Fence)?
    {
        return Err(Fault(
            "Research.Reservation",
            "Research reservation identity or worker fence changed",
        ));
    }
    Ok(Row)
}

impl Store {
    pub async fn ReserveResearch(
        &self,
        Authority: &DispatchAuthority,
        Request: &Request,
    ) -> Result<Admission> {
        if Request.CallId.is_empty()
            || Request.CallId.len() > 128
            || Request.InputDigest.len() != 64
            || !Request
                .InputDigest
                .bytes()
                .all(|Byte| Byte.is_ascii_digit() || (b'a'..=b'f').contains(&Byte))
        {
            return Err(Fault(
                "Research.Request",
                "Research request requires a bounded identity and digest",
            ));
        }
        let Session = Session(Authority)?;
        let Owner = Encode(&Authority.Owner)?;
        let Body = Encode(Request)?;
        if Body.len() > 4096 {
            return Err(Fault(
                "Research.Request",
                "Research request exceeds its limit",
            ));
        }
        let mut Transaction = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        GatewayAccounting::AuthorizeDispatch(&mut Transaction, Authority).await?;
        let (Budget, Scope) = Policy(&mut Transaction, Session, &Request.Operation).await?;
        if let Some(Existing) =
            sqlx::query("SELECT * FROM ResearchRequests WHERE Owner=? AND CallId=?")
                .bind(&Owner)
                .bind(&Request.CallId)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?
        {
            if Existing.get::<String, _>("Request") != Body {
                return Err(Fault(
                    "Research.RequestConflict",
                    "Research call identity was reused for different input",
                ));
            }
            let Admission = match Existing.get::<&str, _>("State") {
                "Settled" => Admission::Saved(Decode(Existing.get("Result"))?),
                "Reserved" => {
                    sqlx::query("UPDATE ResearchRequests SET Fence=? WHERE Id=?")
                        .bind(Encode(&Authority.Fence)?)
                        .bind(Existing.get::<&str, _>("Id"))
                        .execute(&mut **Transaction)
                        .await
                        .map_err(Database)?;
                    Admission::Reserved(Decode(Existing.get("Reservation"))?)
                }
                "Released" => {
                    return Err(Fault(
                        "Research.NotDispatched",
                        "Research reservation was released before dispatch",
                    ));
                }
                _ => {
                    return Err(Fault(
                        "Research.Uncertain",
                        "Request may have executed; no durable result permits replay",
                    ));
                }
            };
            Transaction.Commit().await.map_err(Database)?;
            return Ok(Admission);
        }
        let Account = RootAccount(&mut Transaction, Authority).await?;
        sqlx::query("INSERT OR IGNORE INTO ResearchAccounts(AccountId,SessionId,RequestLimit,ByteLimit) VALUES(?,?,?,?)")
            .bind(&Account).bind(Session).bind(Budget.MaxRequests as i64).bind(Budget.MaxTotalBytes as i64)
            .execute(&mut **Transaction).await.map_err(Database)?;
        let Balance = sqlx::query("SELECT * FROM ResearchAccounts WHERE AccountId=?")
            .bind(&Account)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        if Balance.get::<String, _>("SessionId") != Session
            || Balance.get::<i64, _>("RequestLimit") != Budget.MaxRequests as i64
            || Balance.get::<i64, _>("ByteLimit") != Budget.MaxTotalBytes as i64
        {
            return Err(Fault(
                "Research.BudgetChanged",
                "Frozen research budget does not match its root account",
            ));
        }
        let Remaining = Balance.get::<i64, _>("ByteLimit")
            - Balance.get::<i64, _>("UsedBytes")
            - Balance.get::<i64, _>("ReservedBytes");
        if Balance.get::<i64, _>("Requests") >= Budget.MaxRequests as i64 || Remaining < 1024 {
            return Err(Fault(
                "Research.BudgetExhausted",
                "Shared execution research allowance is exhausted",
            ));
        }
        let Bytes = Scope
            .MaxWireBytes
            .max(Scope.MaxDecodedBytes)
            .min(Remaining as u64);
        let Reservation = Reservation {
            Id: Id(),
            SessionId: Session.into(),
            AccountId: Account.clone(),
            Request: Request.clone(),
            MaxWireBytes: Scope.MaxWireBytes.min(Bytes),
            MaxDecodedBytes: Scope.MaxDecodedBytes.min(Bytes),
        };
        sqlx::query("UPDATE ResearchAccounts SET Requests=Requests+1,ReservedBytes=ReservedBytes+? WHERE AccountId=?")
            .bind(Bytes as i64).bind(&Account).execute(&mut **Transaction).await.map_err(Database)?;
        sqlx::query("INSERT INTO ResearchRequests(Id,AccountId,SessionId,Owner,CallId,Request,Reservation,Fence,State,ReservedBytes) VALUES(?,?,?,?,?,?,?,?,'Reserved',?)")
            .bind(&Reservation.Id).bind(&Account).bind(Session).bind(Owner).bind(&Request.CallId).bind(Body)
            .bind(Encode(&Reservation)?).bind(Encode(&Authority.Fence)?).bind(Bytes as i64).execute(&mut **Transaction).await.map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Admission::Reserved(Reservation))
    }

    /// Only the successful transition owner may enter a network adapter.
    pub async fn DispatchResearch(
        &self,
        Authority: &DispatchAuthority,
        Reservation: &Reservation,
    ) -> Result<()> {
        let mut Transaction = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        GatewayAccounting::AuthorizeDispatch(&mut Transaction, Authority).await?;
        let Record = Row(&mut Transaction, Authority, Reservation).await?;
        if Record.get::<&str, _>("State") != "Reserved" {
            return Err(Fault(
                "Research.Uncertain",
                "Research reservation cannot be dispatched again",
            ));
        }
        sqlx::query("UPDATE ResearchRequests SET State='Dispatched' WHERE Id=?")
            .bind(&Reservation.Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }

    /// Store bounded evidence references, not native response bytes. Settlement
    /// remains possible after cancellation so an accepted response is not lost;
    /// its original dispatch identity and fence must still match exactly.
    pub async fn SettleResearch(
        &self,
        Authority: &DispatchAuthority,
        Reservation: &Reservation,
        WireBytes: u64,
        DecodedBytes: u64,
        Result: &Value,
    ) -> Result<Value> {
        self.SettleResearchInner(
            Authority,
            Reservation,
            (WireBytes, DecodedBytes),
            Result,
            None,
        )
        .await
    }

    /// Atomically accept both network accounting and the owning tool journal.
    /// A crash after this commit cannot leave an accepted response unresolved.
    pub async fn SettleResearchTool(
        &self,
        Authority: &DispatchAuthority,
        Reservation: &Reservation,
        WireBytes: u64,
        DecodedBytes: u64,
        Result: &ToolResult,
    ) -> Result<Value> {
        let Some(EffectReceipt::Research(Receipt)) = &Result.Receipt else {
            return Err(Fault(
                "Research.Receipt",
                "A confirmed research receipt is required",
            ));
        };
        if Receipt.Research.RequestId != Reservation.Id
            || Result.CallId != Reservation.Request.CallId
            || Receipt.Research.Preview.Digest() != Reservation.Request.InputDigest
            || Receipt.Research.Evidence.Owner
                != ArmillaryServerPorts::SessionArtifacts(&Reservation.SessionId)
            || Receipt.Research.WireBytes != WireBytes
            || Receipt.Research.DecodedBytes != DecodedBytes
        {
            return Err(Fault(
                "Research.Receipt",
                "Research receipt does not match its reservation",
            ));
        }
        self.SettleResearchInner(
            Authority,
            Reservation,
            (WireBytes, DecodedBytes),
            &json!(Result),
            Some(Result),
        )
        .await
    }
    async fn SettleResearchInner(
        &self,
        Authority: &DispatchAuthority,
        Reservation: &Reservation,
        Bytes: (u64, u64),
        Result: &Value,
        Tool: Option<&ToolResult>,
    ) -> Result<Value> {
        let (WireBytes, DecodedBytes) = Bytes;
        if WireBytes > Reservation.MaxWireBytes || DecodedBytes > Reservation.MaxDecodedBytes {
            return Err(Fault(
                "Research.ByteLimit",
                "Research result exceeds its reserved transport or decoding limit",
            ));
        }
        let Body = Encode(Result)?;
        if Body.len() > crate::Limits::ResearchReceiptBytes {
            return Err(Fault(
                "Research.ResultLimit",
                &format!(
                    "Research receipt exceeds {}; store payloads as artifacts",
                    ArmillaryServerPorts::Limits::ByteSize(crate::Limits::ResearchReceiptBytes)
                ),
            ));
        }
        let Used = WireBytes.max(DecodedBytes);
        let mut Transaction = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        let Record = Row(&mut Transaction, Authority, Reservation).await?;
        match Record.get::<&str, _>("State") {
            "Settled"
                if Record.get::<&str, _>("Result") == Body
                    && Record.get::<i64, _>("UsedBytes") == Used as i64 =>
            {
                return Ok(Result.clone());
            }
            "Dispatched" => {}
            _ => {
                return Err(Fault(
                    "Research.ResultConflict",
                    "Research receipt was already settled differently or never dispatched",
                ));
            }
        }
        sqlx::query("UPDATE ResearchAccounts SET ReservedBytes=ReservedBytes-?,UsedBytes=UsedBytes+? WHERE AccountId=?")
            .bind(Record.get::<i64,_>("ReservedBytes")).bind(Used as i64).bind(&Reservation.AccountId).execute(&mut **Transaction).await.map_err(Database)?;
        sqlx::query("UPDATE ResearchRequests SET State='Settled',UsedBytes=?,Result=? WHERE Id=?")
            .bind(Used as i64)
            .bind(Body)
            .bind(&Reservation.Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        if let Some(Tool) = Tool {
            CommitTool(&mut Transaction, Authority, Tool).await?;
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(Result.clone())
    }

    pub async fn ReleaseResearch(
        &self,
        Authority: &DispatchAuthority,
        Reservation: &Reservation,
    ) -> Result<()> {
        let mut Transaction = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        let Record = Row(&mut Transaction, Authority, Reservation).await?;
        match Record.get::<&str, _>("State") {
            "Released" => return Ok(()),
            "Reserved" => {}
            _ => {
                return Err(Fault(
                    "Research.Uncertain",
                    "A potentially dispatched request cannot refund its allowance",
                ));
            }
        }
        sqlx::query("UPDATE ResearchAccounts SET Requests=Requests-1,ReservedBytes=ReservedBytes-? WHERE AccountId=?")
            .bind(Record.get::<i64,_>("ReservedBytes")).bind(&Reservation.AccountId).execute(&mut **Transaction).await.map_err(Database)?;
        sqlx::query("UPDATE ResearchRequests SET State='Released' WHERE Id=?")
            .bind(&Reservation.Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}

/// Called under Host startup ownership, before dispatch resumes. No network call
/// may enter an adapter until its dispatched marker has been committed.
async fn CommitTool(
    Transaction: &mut Transaction<'_, Sqlite>,
    Authority: &DispatchAuthority,
    Result: &ToolResult,
) -> Result<()> {
    use crate::ActivityLog::ActivityScope;
    let (Scope, Event, mut Payload, Current) = match &Authority.Owner {
        GatewayCallOwner::Run(Owner) => {
            return SaveResultTransaction(Transaction, &Owner.SessionId, &Owner.RunId, Result)
                .await;
        }
        GatewayCallOwner::Agent(Owner) => {
            let Current: Option<i64> = sqlx::query_scalar(
                "SELECT Epoch FROM AgentExecutions WHERE Id=? AND AgentId=? AND SessionId=?",
            )
            .bind(&Owner.ExecutionId)
            .bind(&Owner.AgentId)
            .bind(&Owner.SessionId)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
            (
                ActivityScope::Agent {
                    Agent: &Owner.AgentId,
                    Execution: &Owner.ExecutionId,
                },
                "Extension.Agent.Activity",
                json!({"AgentId":Owner.AgentId,"ExecutionId":Owner.ExecutionId}),
                Current,
            )
        }
        GatewayCallOwner::Workflow(Owner) => {
            let Current: Option<i64> = sqlx::query_scalar("SELECT w.Attempt FROM WorkflowSteps w JOIN Jobs j ON j.Id=w.JobId WHERE w.JobId=? AND w.StepPath=? AND j.SessionId=?")
                .bind(&Owner.JobId).bind(&Owner.StepId).bind(&Owner.SessionId).fetch_optional(&mut **Transaction).await.map_err(Database)?;
            (
                ActivityScope::Workflow {
                    Job: &Owner.JobId,
                    Path: &Owner.StepId,
                },
                "Extension.Job.WorkflowActivity",
                json!({"JobId":Owner.JobId,"StepPath":Owner.StepId}),
                Current,
            )
        }
        _ => return Err(Fault("Research.Owner", "Unsupported research journal")),
    };
    if Current.map(|Value| Value as u64) != Authority.Fence.as_ref().map(|Fence| Fence.Epoch)
        || Current.is_none()
    {
        return Err(Fault(
            "Research.StaleExecution",
            "Research journal ownership changed",
        ));
    }
    if Scope.SaveResult(Transaction, Result).await? {
        let Row = Scope
            .Row(Transaction, "Tool", &Result.CallId)
            .await?
            .expect("saved activity");
        Payload["Sequence"] = json!(Row.get::<i64, _>("Sequence").to_string());
        EventTransaction(Transaction, Session(Authority)?, None, None, Event, Payload).await?;
    }
    Ok(())
}

pub(crate) async fn Recover(Store: &Store) -> Result<()> {
    let mut Transaction = Store
        .Write
        .BeginImmediate(&Store.Pool)
        .await
        .map_err(Database)?;
    sqlx::query("UPDATE ResearchAccounts SET Requests=Requests-(SELECT count(*) FROM ResearchRequests r WHERE r.AccountId=ResearchAccounts.AccountId AND r.State='Reserved'),ReservedBytes=ReservedBytes-coalesce((SELECT sum(ReservedBytes) FROM ResearchRequests r WHERE r.AccountId=ResearchAccounts.AccountId AND r.State='Reserved'),0)")
        .execute(&mut **Transaction).await.map_err(Database)?;
    sqlx::query("UPDATE ResearchRequests SET State='Released' WHERE State='Reserved'")
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Transaction.Commit().await.map_err(Database)?;
    Ok(())
}
