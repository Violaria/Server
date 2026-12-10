//! Durable web request allowances share the accepted execution's root account.
use crate::*;
use ArmillaryCore::{Gateway::Ledger::DispatchAuthority, Research::Ledger::*};

fn fault(code: &str, message: &str) -> Fault {
    Fault::new(code, message)
}
fn session(authority: &DispatchAuthority) -> Result<&str> {
    match &authority.owner {
        GatewayCallOwner::Run(owner) => Ok(&owner.sessionId),
        GatewayCallOwner::Agent(owner) => Ok(&owner.sessionId),
        GatewayCallOwner::Workflow(owner) => Ok(&owner.sessionId),
        _ => Err(fault(
            "research.owner",
            "Research requires an accepted Agent or workflow execution",
        )),
    }
}
async fn rootAccount(
    transaction: &mut Transaction<'_, Sqlite>,
    authority: &DispatchAuthority,
) -> Result<String> {
    let session = session(authority)?;
    let mut account = match &authority.owner {
        GatewayCallOwner::Run(owner) => {
            Budgets::runAccount(transaction, session, &owner.runId).await?
        }
        GatewayCallOwner::Agent(owner) => format!("agent:{}", owner.executionId),
        GatewayCallOwner::Workflow(owner) => {
            let run: String =
                sqlx::query_scalar("SELECT RunId FROM Jobs WHERE Id=? AND SessionId=?")
                    .bind(&owner.jobId)
                    .bind(session)
                    .fetch_one(&mut **transaction)
                    .await
                    .map_err(database)?;
            Budgets::runAccount(transaction, session, &run).await?
        }
        _ => unreachable!("session validated owner"),
    };
    for _ in 0..64 {
        let belongs: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM AgentBudgetAccounts WHERE Id=? AND SessionId=?)",
        )
        .bind(&account)
        .bind(session)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        if !belongs {
            return Err(fault(
                "research.owner",
                "Research account belongs to another Session",
            ));
        }
        // Settled holds still establish ancestry. Closing a parent does not refill
        // a background child or workflow's allowance.
        let parent: Option<String> =
            sqlx::query_scalar("SELECT ParentAccount FROM BudgetHolds WHERE ChildAccount=?")
                .bind(&account)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?;
        match parent {
            Some(parent) => account = parent,
            None => return Ok(account),
        }
    }
    Err(fault(
        "research.owner",
        "Execution ancestry exceeds the supported depth",
    ))
}

async fn policy(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    operation: &Operation,
) -> Result<(ResearchBudget, ResearchScope)> {
    let text: String = sqlx::query_scalar("SELECT Snapshot FROM Sessions WHERE Id=?")
        .bind(session)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
    let snapshot: SessionSnapshot = decode(&text)?;
    let binding = snapshot
        .recipe
        .research
        .as_ref()
        .ok_or_else(|| fault("research.disabled", "Session has no research binding"))?;
    let resolved = snapshot.research.as_ref().ok_or_else(|| {
        fault(
            "research.binding",
            "Session has no frozen research configuration",
        )
    })?;
    let scope = match operation {
        Operation::Search { binding: alias } if binding.search.contains_key(alias) => {
            resolved.search.get(alias).map(|search| &search.scope)
        }
        Operation::Fetch if binding.fetchScope.is_some() => resolved.fetchScope.as_ref(),
        _ => None,
    }
    .ok_or_else(|| {
        fault(
            "research.binding",
            "Research operation is not bound in this Session",
        )
    })?;
    ValidateDocument("ResearchBudget", &json!(binding.budget))
        .map_err(|error| fault("research.budget", &error))?;
    ValidateDocument("ResearchScope", &json!(scope)).map_err(|error| fault("research.scope", &error))?;
    Ok((binding.budget.clone(), scope.clone()))
}

async fn row(
    transaction: &mut Transaction<'_, Sqlite>,
    authority: &DispatchAuthority,
    reservation: &Reservation,
) -> Result<SqliteRow> {
    let row = sqlx::query("SELECT * FROM ResearchRequests WHERE Id=?")
        .bind(&reservation.id)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?
        .ok_or_else(|| {
            fault(
                "research.reservation",
                "Research reservation is unavailable",
            )
        })?;
    if row.get::<String, _>("Owner") != encode(&authority.owner)?
        || row.get::<String, _>("Reservation") != encode(reservation)?
        || row.get::<String, _>("Fence") != encode(&authority.fence)?
    {
        return Err(fault(
            "research.reservation",
            "Research reservation identity or worker fence changed",
        ));
    }
    Ok(row)
}

impl Store {
    pub async fn reserveResearch(
        &self,
        authority: &DispatchAuthority,
        request: &Request,
    ) -> Result<Admission> {
        if request.callId.is_empty()
            || request.callId.len() > 128
            || request.inputDigest.len() != 64
            || !request
                .inputDigest
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(fault(
                "research.request",
                "Research request requires a bounded identity and digest",
            ));
        }
        let session = session(authority)?;
        let owner = encode(&authority.owner)?;
        let body = encode(request)?;
        if body.len() > 4096 {
            return Err(fault(
                "research.request",
                "Research request exceeds its limit",
            ));
        }
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        GatewayAccounting::authorizeDispatch(&mut transaction, authority).await?;
        let (budget, scope) = policy(&mut transaction, session, &request.operation).await?;
        if let Some(existing) =
            sqlx::query("SELECT * FROM ResearchRequests WHERE Owner=? AND CallId=?")
                .bind(&owner)
                .bind(&request.callId)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?
        {
            if existing.get::<String, _>("Request") != body {
                return Err(fault(
                    "research.requestConflict",
                    "Research call identity was reused for different input",
                ));
            }
            let admission = match existing.get::<&str, _>("State") {
                "settled" => Admission::Saved(decode(existing.get("Result"))?),
                "reserved" => {
                    sqlx::query("UPDATE ResearchRequests SET Fence=? WHERE Id=?")
                        .bind(encode(&authority.fence)?)
                        .bind(existing.get::<&str, _>("Id"))
                        .execute(&mut **transaction)
                        .await
                        .map_err(database)?;
                    Admission::Reserved(decode(existing.get("Reservation"))?)
                }
                "released" => {
                    return Err(fault(
                        "research.notDispatched",
                        "Research reservation was released before dispatch",
                    ));
                }
                _ => {
                    return Err(fault(
                        "research.uncertain",
                        "Request may have executed; no durable result permits replay",
                    ));
                }
            };
            transaction.commit().await.map_err(database)?;
            return Ok(admission);
        }
        let account = rootAccount(&mut transaction, authority).await?;
        sqlx::query("INSERT OR IGNORE INTO ResearchAccounts(AccountId,SessionId,RequestLimit,ByteLimit) VALUES(?,?,?,?)")
            .bind(&account).bind(session).bind(budget.maxRequests as i64).bind(budget.maxTotalBytes as i64)
            .execute(&mut **transaction).await.map_err(database)?;
        let balance = sqlx::query("SELECT * FROM ResearchAccounts WHERE AccountId=?")
            .bind(&account)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        if balance.get::<String, _>("SessionId") != session
            || balance.get::<i64, _>("RequestLimit") != budget.maxRequests as i64
            || balance.get::<i64, _>("ByteLimit") != budget.maxTotalBytes as i64
        {
            return Err(fault(
                "research.budgetChanged",
                "Frozen research budget does not match its root account",
            ));
        }
        let remaining = balance.get::<i64, _>("ByteLimit")
            - balance.get::<i64, _>("UsedBytes")
            - balance.get::<i64, _>("ReservedBytes");
        if balance.get::<i64, _>("Requests") >= budget.maxRequests as i64 || remaining < 1024 {
            return Err(fault(
                "research.budgetExhausted",
                "Shared execution research allowance is exhausted",
            ));
        }
        let bytes = scope
            .maxWireBytes
            .max(scope.maxDecodedBytes)
            .min(remaining as u64);
        let reservation = Reservation {
            id: id(),
            sessionId: session.into(),
            accountId: account.clone(),
            request: request.clone(),
            maxWireBytes: scope.maxWireBytes.min(bytes),
            maxDecodedBytes: scope.maxDecodedBytes.min(bytes),
        };
        sqlx::query("UPDATE ResearchAccounts SET Requests=Requests+1,ReservedBytes=ReservedBytes+? WHERE AccountId=?")
            .bind(bytes as i64).bind(&account).execute(&mut **transaction).await.map_err(database)?;
        sqlx::query("INSERT INTO ResearchRequests(Id,AccountId,SessionId,Owner,CallId,Request,Reservation,Fence,State,ReservedBytes) VALUES(?,?,?,?,?,?,?,?,'reserved',?)")
            .bind(&reservation.id).bind(&account).bind(session).bind(owner).bind(&request.callId).bind(body)
            .bind(encode(&reservation)?).bind(encode(&authority.fence)?).bind(bytes as i64).execute(&mut **transaction).await.map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(Admission::Reserved(reservation))
    }

    /// Only the successful transition owner may enter a network adapter.
    pub async fn dispatchResearch(
        &self,
        authority: &DispatchAuthority,
        reservation: &Reservation,
    ) -> Result<()> {
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        GatewayAccounting::authorizeDispatch(&mut transaction, authority).await?;
        let record = row(&mut transaction, authority, reservation).await?;
        if record.get::<&str, _>("State") != "reserved" {
            return Err(fault(
                "research.uncertain",
                "Research reservation cannot be dispatched again",
            ));
        }
        sqlx::query("UPDATE ResearchRequests SET State='dispatched' WHERE Id=?")
            .bind(&reservation.id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }

    /// Store bounded evidence references, not native response bytes. Settlement
    /// remains possible after cancellation so an accepted response is not lost;
    /// its original dispatch identity and fence must still match exactly.
    pub async fn settleResearch(
        &self,
        authority: &DispatchAuthority,
        reservation: &Reservation,
        wireBytes: u64,
        decodedBytes: u64,
        result: &Value,
    ) -> Result<Value> {
        self.settleResearchInner(
            authority,
            reservation,
            (wireBytes, decodedBytes),
            result,
            None,
        )
        .await
    }

    /// Atomically accept both network accounting and the owning tool journal.
    /// A crash after this commit cannot leave an accepted response unresolved.
    pub async fn settleResearchTool(
        &self,
        authority: &DispatchAuthority,
        reservation: &Reservation,
        wireBytes: u64,
        decodedBytes: u64,
        result: &ToolResult,
    ) -> Result<Value> {
        let Some(EffectReceipt::Research(receipt)) = &result.receipt else {
            return Err(fault(
                "research.receipt",
                "A confirmed research receipt is required",
            ));
        };
        if receipt.research.requestId != reservation.id
            || result.callId != reservation.request.callId
            || receipt.research.preview.Digest() != reservation.request.inputDigest
            || receipt.research.evidence.owner
                != ArmillaryCore::sessionArtifacts(&reservation.sessionId)
            || receipt.research.wireBytes != wireBytes
            || receipt.research.decodedBytes != decodedBytes
        {
            return Err(fault(
                "research.receipt",
                "Research receipt does not match its reservation",
            ));
        }
        self.settleResearchInner(
            authority,
            reservation,
            (wireBytes, decodedBytes),
            &json!(result),
            Some(result),
        )
        .await
    }
    async fn settleResearchInner(
        &self,
        authority: &DispatchAuthority,
        reservation: &Reservation,
        bytes: (u64, u64),
        result: &Value,
        tool: Option<&ToolResult>,
    ) -> Result<Value> {
        let (wireBytes, decodedBytes) = bytes;
        if wireBytes > reservation.maxWireBytes || decodedBytes > reservation.maxDecodedBytes {
            return Err(fault(
                "research.byteLimit",
                "Research result exceeds its reserved transport or decoding limit",
            ));
        }
        let body = encode(result)?;
        if body.len() > crate::Limits::RESEARCH_RECEIPT_BYTES {
            return Err(fault(
                "research.resultLimit",
                &format!(
                    "Research receipt exceeds {}; store payloads as artifacts",
                    ArmillaryCore::Limits::byteSize(crate::Limits::RESEARCH_RECEIPT_BYTES)
                ),
            ));
        }
        let used = wireBytes.max(decodedBytes);
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        let record = row(&mut transaction, authority, reservation).await?;
        match record.get::<&str, _>("State") {
            "settled"
                if record.get::<&str, _>("Result") == body
                    && record.get::<i64, _>("UsedBytes") == used as i64 =>
            {
                return Ok(result.clone());
            }
            "dispatched" => {}
            _ => {
                return Err(fault(
                    "research.resultConflict",
                    "Research receipt was already settled differently or never dispatched",
                ));
            }
        }
        sqlx::query("UPDATE ResearchAccounts SET ReservedBytes=ReservedBytes-?,UsedBytes=UsedBytes+? WHERE AccountId=?")
            .bind(record.get::<i64,_>("ReservedBytes")).bind(used as i64).bind(&reservation.accountId).execute(&mut **transaction).await.map_err(database)?;
        sqlx::query("UPDATE ResearchRequests SET State='settled',UsedBytes=?,Result=? WHERE Id=?")
            .bind(used as i64)
            .bind(body)
            .bind(&reservation.id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        if let Some(tool) = tool {
            commitTool(&mut transaction, authority, tool).await?;
        }
        transaction.commit().await.map_err(database)?;
        Ok(result.clone())
    }

    pub async fn releaseResearch(
        &self,
        authority: &DispatchAuthority,
        reservation: &Reservation,
    ) -> Result<()> {
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        let record = row(&mut transaction, authority, reservation).await?;
        match record.get::<&str, _>("State") {
            "released" => return Ok(()),
            "reserved" => {}
            _ => {
                return Err(fault(
                    "research.uncertain",
                    "A potentially dispatched request cannot refund its allowance",
                ));
            }
        }
        sqlx::query("UPDATE ResearchAccounts SET Requests=Requests-1,ReservedBytes=ReservedBytes-? WHERE AccountId=?")
            .bind(record.get::<i64,_>("ReservedBytes")).bind(&reservation.accountId).execute(&mut **transaction).await.map_err(database)?;
        sqlx::query("UPDATE ResearchRequests SET State='released' WHERE Id=?")
            .bind(&reservation.id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
}

/// Called under Host startup ownership, before dispatch resumes. No network call
/// may enter an adapter until its dispatched marker has been committed.
async fn commitTool(
    transaction: &mut Transaction<'_, Sqlite>,
    authority: &DispatchAuthority,
    result: &ToolResult,
) -> Result<()> {
    use crate::ActivityLog::ActivityScope;
    let (scope, event, mut payload, current) = match &authority.owner {
        GatewayCallOwner::Run(owner) => {
            return saveResultTransaction(transaction, &owner.sessionId, &owner.runId, result)
                .await;
        }
        GatewayCallOwner::Agent(owner) => {
            let current: Option<i64> = sqlx::query_scalar(
                "SELECT Epoch FROM AgentExecutions WHERE Id=? AND AgentId=? AND SessionId=?",
            )
            .bind(&owner.executionId)
            .bind(&owner.agentId)
            .bind(&owner.sessionId)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
            (
                ActivityScope::Agent {
                    agent: &owner.agentId,
                    execution: &owner.executionId,
                },
                "extension.agent.activity",
                json!({"agentId":owner.agentId,"executionId":owner.executionId}),
                current,
            )
        }
        GatewayCallOwner::Workflow(owner) => {
            let current: Option<i64> = sqlx::query_scalar("SELECT w.Attempt FROM WorkflowSteps w JOIN Jobs j ON j.Id=w.JobId WHERE w.JobId=? AND w.StepPath=? AND j.SessionId=?")
                .bind(&owner.jobId).bind(&owner.stepId).bind(&owner.sessionId).fetch_optional(&mut **transaction).await.map_err(database)?;
            (
                ActivityScope::Workflow {
                    job: &owner.jobId,
                    path: &owner.stepId,
                },
                "extension.job.workflowActivity",
                json!({"jobId":owner.jobId,"stepPath":owner.stepId}),
                current,
            )
        }
        _ => return Err(fault("research.owner", "Unsupported research journal")),
    };
    if current.map(|value| value as u64) != authority.fence.as_ref().map(|fence| fence.epoch)
        || current.is_none()
    {
        return Err(fault(
            "research.staleExecution",
            "Research journal ownership changed",
        ));
    }
    if scope.saveResult(transaction, result).await? {
        let row = scope
            .row(transaction, "tool", &result.callId)
            .await?
            .expect("saved activity");
        payload["sequence"] = json!(row.get::<i64, _>("Sequence").to_string());
        eventTransaction(transaction, session(authority)?, None, None, event, payload).await?;
    }
    Ok(())
}

pub(crate) async fn recover(store: &Store) -> Result<()> {
    let mut transaction = store
        .write
        .beginImmediate(&store.pool)
        .await
        .map_err(database)?;
    sqlx::query("UPDATE ResearchAccounts SET Requests=Requests-(SELECT count(*) FROM ResearchRequests r WHERE r.AccountId=ResearchAccounts.AccountId AND r.State='reserved'),ReservedBytes=ReservedBytes-coalesce((SELECT sum(ReservedBytes) FROM ResearchRequests r WHERE r.AccountId=ResearchAccounts.AccountId AND r.State='reserved'),0)")
        .execute(&mut **transaction).await.map_err(database)?;
    sqlx::query("UPDATE ResearchRequests SET State='released' WHERE State='reserved'")
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    transaction.commit().await.map_err(database)?;
    Ok(())
}
