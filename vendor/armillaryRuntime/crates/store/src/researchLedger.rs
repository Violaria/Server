//! Durable web request allowances share the accepted execution's root account.
use crate::*;
use armillaryCore::{gateway::ledger::DispatchAuthority, research::ledger::*};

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
            budgets::runAccount(transaction, session, &owner.runId).await?
        }
        GatewayCallOwner::Agent(owner) => format!("agent:{}", owner.executionId),
        GatewayCallOwner::Workflow(owner) => {
            let run: String =
                sqlx::query_scalar("SELECT runId FROM jobs WHERE id=? AND sessionId=?")
                    .bind(&owner.jobId)
                    .bind(session)
                    .fetch_one(&mut **transaction)
                    .await
                    .map_err(database)?;
            budgets::runAccount(transaction, session, &run).await?
        }
        _ => unreachable!("session validated owner"),
    };
    for _ in 0..64 {
        let belongs: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM agentBudgetAccounts WHERE id=? AND sessionId=?)",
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
            sqlx::query_scalar("SELECT parentAccount FROM budgetHolds WHERE childAccount=?")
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
    let text: String = sqlx::query_scalar("SELECT snapshot FROM sessions WHERE id=?")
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
    validate("ResearchBudget", &json!(binding.budget))
        .map_err(|error| fault("research.budget", &error))?;
    validate("ResearchScope", &json!(scope)).map_err(|error| fault("research.scope", &error))?;
    Ok((binding.budget.clone(), scope.clone()))
}

async fn row(
    transaction: &mut Transaction<'_, Sqlite>,
    authority: &DispatchAuthority,
    reservation: &Reservation,
) -> Result<SqliteRow> {
    let row = sqlx::query("SELECT * FROM researchRequests WHERE id=?")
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
    if row.get::<String, _>("owner") != encode(&authority.owner)?
        || row.get::<String, _>("reservation") != encode(reservation)?
        || row.get::<String, _>("fence") != encode(&authority.fence)?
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
        gatewayLedger::authorizeDispatch(&mut transaction, authority).await?;
        let (budget, scope) = policy(&mut transaction, session, &request.operation).await?;
        if let Some(existing) =
            sqlx::query("SELECT * FROM researchRequests WHERE owner=? AND callId=?")
                .bind(&owner)
                .bind(&request.callId)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?
        {
            if existing.get::<String, _>("request") != body {
                return Err(fault(
                    "research.requestConflict",
                    "Research call identity was reused for different input",
                ));
            }
            let admission = match existing.get::<&str, _>("state") {
                "settled" => Admission::Saved(decode(existing.get("result"))?),
                "reserved" => {
                    sqlx::query("UPDATE researchRequests SET fence=? WHERE id=?")
                        .bind(encode(&authority.fence)?)
                        .bind(existing.get::<&str, _>("id"))
                        .execute(&mut **transaction)
                        .await
                        .map_err(database)?;
                    Admission::Reserved(decode(existing.get("reservation"))?)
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
        sqlx::query("INSERT OR IGNORE INTO researchAccounts(accountId,sessionId,requestLimit,byteLimit) VALUES(?,?,?,?)")
            .bind(&account).bind(session).bind(budget.maxRequests as i64).bind(budget.maxTotalBytes as i64)
            .execute(&mut **transaction).await.map_err(database)?;
        let balance = sqlx::query("SELECT * FROM researchAccounts WHERE accountId=?")
            .bind(&account)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        if balance.get::<String, _>("sessionId") != session
            || balance.get::<i64, _>("requestLimit") != budget.maxRequests as i64
            || balance.get::<i64, _>("byteLimit") != budget.maxTotalBytes as i64
        {
            return Err(fault(
                "research.budgetChanged",
                "Frozen research budget does not match its root account",
            ));
        }
        let remaining = balance.get::<i64, _>("byteLimit")
            - balance.get::<i64, _>("usedBytes")
            - balance.get::<i64, _>("reservedBytes");
        if balance.get::<i64, _>("requests") >= budget.maxRequests as i64 || remaining < 1024 {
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
        sqlx::query("UPDATE researchAccounts SET requests=requests+1,reservedBytes=reservedBytes+? WHERE accountId=?")
            .bind(bytes as i64).bind(&account).execute(&mut **transaction).await.map_err(database)?;
        sqlx::query("INSERT INTO researchRequests(id,accountId,sessionId,owner,callId,request,reservation,fence,state,reservedBytes) VALUES(?,?,?,?,?,?,?,?,'reserved',?)")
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
        gatewayLedger::authorizeDispatch(&mut transaction, authority).await?;
        let record = row(&mut transaction, authority, reservation).await?;
        if record.get::<&str, _>("state") != "reserved" {
            return Err(fault(
                "research.uncertain",
                "Research reservation cannot be dispatched again",
            ));
        }
        sqlx::query("UPDATE researchRequests SET state='dispatched' WHERE id=?")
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
            || receipt.research.preview.digest() != reservation.request.inputDigest
            || receipt.research.evidence.owner
                != armillaryCore::sessionArtifacts(&reservation.sessionId)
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
        if body.len() > crate::limits::RESEARCH_RECEIPT_BYTES {
            return Err(fault(
                "research.resultLimit",
                &format!(
                    "Research receipt exceeds {}; store payloads as artifacts",
                    armillaryCore::limits::byteSize(crate::limits::RESEARCH_RECEIPT_BYTES)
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
        match record.get::<&str, _>("state") {
            "settled"
                if record.get::<&str, _>("result") == body
                    && record.get::<i64, _>("usedBytes") == used as i64 =>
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
        sqlx::query("UPDATE researchAccounts SET reservedBytes=reservedBytes-?,usedBytes=usedBytes+? WHERE accountId=?")
            .bind(record.get::<i64,_>("reservedBytes")).bind(used as i64).bind(&reservation.accountId).execute(&mut **transaction).await.map_err(database)?;
        sqlx::query("UPDATE researchRequests SET state='settled',usedBytes=?,result=? WHERE id=?")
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
        match record.get::<&str, _>("state") {
            "released" => return Ok(()),
            "reserved" => {}
            _ => {
                return Err(fault(
                    "research.uncertain",
                    "A potentially dispatched request cannot refund its allowance",
                ));
            }
        }
        sqlx::query("UPDATE researchAccounts SET requests=requests-1,reservedBytes=reservedBytes-? WHERE accountId=?")
            .bind(record.get::<i64,_>("reservedBytes")).bind(&reservation.accountId).execute(&mut **transaction).await.map_err(database)?;
        sqlx::query("UPDATE researchRequests SET state='released' WHERE id=?")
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
    use crate::activityLog::ActivityScope;
    let (scope, event, mut payload, current) = match &authority.owner {
        GatewayCallOwner::Run(owner) => {
            return saveResultTransaction(transaction, &owner.sessionId, &owner.runId, result)
                .await;
        }
        GatewayCallOwner::Agent(owner) => {
            let current: Option<i64> = sqlx::query_scalar(
                "SELECT epoch FROM agentExecutions WHERE id=? AND agentId=? AND sessionId=?",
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
            let current: Option<i64> = sqlx::query_scalar("SELECT w.attempt FROM workflowSteps w JOIN jobs j ON j.id=w.jobId WHERE w.jobId=? AND w.stepPath=? AND j.sessionId=?")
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
        payload["sequence"] = json!(row.get::<i64, _>("sequence").to_string());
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
    sqlx::query("UPDATE researchAccounts SET requests=requests-(SELECT count(*) FROM researchRequests r WHERE r.accountId=researchAccounts.accountId AND r.state='reserved'),reservedBytes=reservedBytes-coalesce((SELECT sum(reservedBytes) FROM researchRequests r WHERE r.accountId=researchAccounts.accountId AND r.state='reserved'),0)")
        .execute(&mut **transaction).await.map_err(database)?;
    sqlx::query("UPDATE researchRequests SET state='released' WHERE state='reserved'")
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    transaction.commit().await.map_err(database)?;
    Ok(())
}
