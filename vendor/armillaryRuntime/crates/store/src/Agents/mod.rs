//! Durable general Agent records. Dispatch remains a Host responsibility.
use super::*;
use ArmillaryCore::Agents;
use chrono::{DateTime, SecondsFormat, Utc};
mod Admission;
pub(crate) mod Approvals;
mod Controls;
mod Inbox;
mod AgentWrites;
pub(crate) mod Notifications;
mod Recovery;
mod Teams;
pub use Teams::TeamMember;

/// The Agent's model context: the summary of its latest compaction followed by the
/// messages after it, or the whole transcript before any compaction.
pub(crate) async fn projection(
    transaction: &mut Transaction<'_, Sqlite>,
    agent: &str,
) -> Result<Vec<Message>> {
    let latest: Option<(i64, String)> = sqlx::query_as(
        "SELECT ThroughOrdinal,Body FROM AgentCompactions WHERE AgentId=? ORDER BY Sequence DESC LIMIT 1",
    )
    .bind(agent)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?;
    let (through, mut messages) = match latest {
        Some((through, body)) => (through, crate::Compaction::afterCompaction(&decode(&body)?)),
        None => (0, vec![]),
    };
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT Body FROM AgentMessages WHERE AgentId=? AND Ordinal>? ORDER BY Ordinal",
    )
    .bind(agent)
    .bind(through)
    .fetch_all(&mut **transaction)
    .await
    .map_err(database)?;
    for row in rows {
        messages.push(decode(&row)?);
    }
    Ok(messages)
}

fn now() -> String {
    instant().to_rfc3339_opts(SecondsFormat::Millis, true)
}
fn instant() -> DateTime<Utc> {
    std::time::SystemTime::now().into()
}
fn notFound() -> Fault {
    Fault::new(
        "agent.notFound",
        "Agent record is absent or belongs to another Session",
    )
}
fn key(key: &str) -> Result<()> {
    if key.is_empty() || key.len() > crate::Limits::IDEMPOTENCY_KEY_BYTES {
        return Err(Agents::invalid(format!(
            "Idempotency key must contain 1 to {} bytes",
            crate::Limits::IDEMPOTENCY_KEY_BYTES
        )));
    }
    Ok(())
}
async fn originKey(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    origin: &AgentOrigin,
) -> Result<Option<String>> {
    Ok(match origin {
        AgentOrigin::Run(origin) => {
            Some(crate::Budgets::runAccount(transaction, session, &origin.runId).await?)
        }
        AgentOrigin::Execution(origin) => Some(format!("agent:{}", origin.executionId)),
        AgentOrigin::Host(_) => None,
    })
}
fn originParts(origin: &AgentOrigin) -> (&str, Option<&str>) {
    match origin {
        AgentOrigin::Run(origin) => ("run", Some(&origin.runId)),
        AgentOrigin::Execution(origin) => ("execution", Some(&origin.executionId)),
        AgentOrigin::Host(_) => ("host", None),
    }
}
fn cursor(value: u64) -> Result<i64> {
    i64::try_from(value)
        .map_err(|_| Fault::new("agent.cursor", "Cursor exceeds the storage sequence range"))
}
async fn sessionTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    active: bool,
) -> Result<SessionSnapshot> {
    let row = sqlx::query("SELECT State,Snapshot FROM Sessions WHERE Id=?")
        .bind(session)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?
        .ok_or_else(notFound)?;
    let state: String = row.get("State");
    if state == "closed" || state == "closing" || (active && state != "active") {
        return Err(Fault::new(
            "agent.state",
            "Session does not permit this Agent operation",
        ));
    }
    decode(row.get("Snapshot"))
}
async fn agentTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    agent: &str,
) -> Result<(AgentIdentity, SessionSnapshot)> {
    let row = sqlx::query("SELECT Body,Snapshot FROM Agents WHERE Id=? AND SessionId=?")
        .bind(agent)
        .bind(session)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?
        .ok_or_else(notFound)?;
    Ok((decode(row.get("Body"))?, decode(row.get("Snapshot"))?))
}
async fn executionTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    agent: &str,
    execution: &str,
) -> Result<AgentExecution> {
    let body: String = sqlx::query_scalar(
        "SELECT Body FROM AgentExecutions WHERE Id=? AND AgentId=? AND SessionId=?",
    )
    .bind(execution)
    .bind(agent)
    .bind(session)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?
    .ok_or_else(notFound)?;
    executionUsage(transaction, decode(&body)?).await
}
async fn executionUsage(
    transaction: &mut Transaction<'_, Sqlite>,
    mut view: AgentExecution,
) -> Result<AgentExecution> {
    let row = sqlx::query("SELECT Turns,OwnTokens,ReservedTokens,DelegatedTokens FROM AgentBudgetAccounts WHERE Id=? AND SessionId=?")
        .bind(format!("agent:{}", view.id)).bind(&view.sessionId).fetch_optional(&mut **transaction).await.map_err(database)?
        .ok_or_else(|| Fault::new("agent.budget", "Execution budget account is missing"))?;
    view.usage = AgentBudgetUsage {
        turns: row.get::<i64, _>("Turns") as u64,
        ownTokens: row.get::<i64, _>("OwnTokens") as u64,
        reservedTokens: row.get::<i64, _>("ReservedTokens") as u64,
        delegatedTokens: row.get::<i64, _>("DelegatedTokens") as u64,
    };
    let compaction: Option<String> = sqlx::query_scalar(
        "SELECT Body FROM AgentCompactions WHERE ExecutionId=? ORDER BY Sequence DESC LIMIT 1",
    )
    .bind(&view.id)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?;
    view.compaction = compaction.as_deref().map(decode).transpose()?;
    Ok(view)
}
async fn notice(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    kind: &str,
    body: Value,
) -> Result<()> {
    eventTransaction(
        transaction,
        session,
        None,
        None,
        &format!("extension.agent.{kind}"),
        body,
    )
    .await
}
pub(super) async fn appendMessage(
    transaction: &mut Transaction<'_, Sqlite>,
    agent: &str,
    execution: &str,
    message: &Message,
    limit: u64,
) -> Result<()> {
    ValidateDocument("Message", &json!(message)).map_err(Agents::invalid)?;
    if message.native.is_some() {
        let session: String = sqlx::query_scalar("SELECT SessionId FROM Agents WHERE Id=?")
            .bind(agent)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        crate::Native::validateTransaction(transaction, &session, message).await?;
    }
    let body = encode(message)?;
    let previous: Option<String> =
        sqlx::query_scalar("SELECT Body FROM AgentMessages WHERE AgentId=? AND Id=?")
            .bind(agent)
            .bind(&message.id)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    if let Some(previous) = previous {
        return if previous == body {
            Ok(())
        } else {
            Err(Agents::invalid("Agent message identity changed"))
        };
    }
    let used: i64 = sqlx::query_scalar(
        "SELECT coalesce(sum(length(CAST(Body AS BLOB))),0) FROM AgentMessages WHERE AgentId=?",
    )
    .bind(agent)
    .fetch_one(&mut **transaction)
    .await
    .map_err(database)?;
    if used as u64 + body.len() as u64 > limit {
        return Err(Fault::new(
            "agent.transcriptLimit",
            "Agent transcript exceeds its configured byte limit",
        ));
    }
    sqlx::query("INSERT INTO AgentMessages(AgentId,ExecutionId,Id,Body) VALUES(?,?,?,?)")
        .bind(agent)
        .bind(execution)
        .bind(&message.id)
        .bind(body)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    crate::PrivateMemory::agentMessage(transaction, agent, execution, message).await?;
    Ok(())
}

async fn requeueApprovalTurn(
    tx: &mut Transaction<'_, Sqlite>,
    view: &mut AgentExecution,
) -> Result<bool> {
    let eligible:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentApprovalTurns t JOIN AgentExecutions e ON e.Id=t.ExecutionId JOIN Sessions s ON s.Id=e.SessionId JOIN AgentApprovals a ON a.ExecutionId=e.Id AND a.CallId=t.CallId AND a.Epoch=e.Epoch WHERE t.ExecutionId=? AND e.State IN ('running','queued','paused','waitingApproval') AND s.State IN ('active','pausing','paused') AND a.State!='expired' AND NOT EXISTS(SELECT 1 FROM AgentStopIntents WHERE ExecutionId=e.Id) AND NOT EXISTS(SELECT 1 FROM AgentActivities x WHERE x.ExecutionId=e.Id AND x.Dispatched=1 AND x.Result IS NULL))")
        .bind(&view.id).fetch_one(&mut **tx).await.map_err(database)?;
    if !eligible || DateTime::parse_from_rfc3339(&view.deadlineAt).map_err(database)? <= instant() {
        return Ok(false);
    }
    view.state = AgentExecutionState::Queued;
    view.updatedAt = now();
    sqlx::query("UPDATE ExecutionApprovals SET Epoch=Epoch+1 WHERE ExecutionId=? AND Epoch=(SELECT Epoch FROM AgentExecutions WHERE Id=?) AND Consumed=0 AND State!='expired'").bind(&view.id).bind(&view.id).execute(&mut **tx).await.map_err(database)?;
    sqlx::query("UPDATE AgentExecutions SET State='queued',Body=?,Epoch=Epoch+1 WHERE Id=?")
        .bind(encode(view)?)
        .bind(&view.id)
        .execute(&mut **tx)
        .await
        .map_err(database)?;
    notice(tx,&view.sessionId,"state",json!({"agentId":view.agentId,"executionId":view.id,"state":"queued","reason":"approvalRecovery"})).await?;
    Ok(true)
}

impl Store {
    pub async fn hasParkedAgentTurn(&self, execution: &str) -> Result<bool> {
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentApprovalTurns WHERE ExecutionId=?)")
            .bind(execution)
            .fetch_one(&self.pool)
            .await
            .map_err(database)
    }
    /// Durable dispatch claim. The Host must then attach its cancellation control
    /// and journal before any model/tool call; this method alone does not execute.
    pub async fn claimAgentExecution(
        &self,
        session: &str,
        agent: &str,
        execution: &str,
    ) -> Result<AgentExecution> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let parked: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM AgentApprovalTurns WHERE ExecutionId=?)",
        )
        .bind(execution)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        sessionTransaction(&mut transaction, session, !parked).await?;
        let mut view = executionTransaction(&mut transaction, session, agent, execution).await?;
        Controls::originLive(&mut transaction, session, &view.origin).await?;
        let stopped: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentStopIntents WHERE ExecutionId=?)")
                .bind(execution)
                .fetch_one(&mut **transaction)
                .await
                .map_err(database)?;
        if stopped {
            return Err(Fault::cancelled());
        }
        if view.state != AgentExecutionState::Queued {
            return Err(Fault::new(
                "agent.state",
                "Execution is not queued for dispatch",
            ));
        }
        if DateTime::parse_from_rfc3339(&view.deadlineAt).map_err(database)? <= instant() {
            return Err(Fault::new("agent.budget", "Execution deadline has expired"));
        }
        let parentState: Option<String> = match &view.origin {
            AgentOrigin::Host(_) => None,
            AgentOrigin::Run(origin) => Some(sqlx::query_scalar("SELECT State FROM Runs WHERE Id=? AND SessionId=? AND NOT EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=Runs.Id)")
                .bind(&origin.runId).bind(session).fetch_optional(&mut **transaction).await.map_err(database)?.ok_or_else(notFound)?),
            AgentOrigin::Execution(origin) => Some(sqlx::query_scalar("SELECT State FROM AgentExecutions WHERE Id=? AND SessionId=?")
                .bind(&origin.executionId).bind(session).fetch_optional(&mut **transaction).await.map_err(database)?.ok_or_else(notFound)?),
        };
        if parentState.as_deref().is_some_and(|state| {
            !matches!(
                state,
                "running" | "completed" | "waitingApproval" | "awaitingPermission"
            )
        }) {
            return Err(Fault::new(
                "agent.state",
                "Origin no longer permits child dispatch",
            ));
        }
        view.state = AgentExecutionState::Running;
        view.updatedAt = now();
        sqlx::query(
            "UPDATE AgentExecutions SET State='running',Body=? WHERE Id=? AND State='queued'",
        )
        .bind(encode(&view)?)
        .bind(execution)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        notice(
            &mut transaction,
            session,
            "state",
            json!({"agentId":agent,"executionId":execution,"state":view.state}),
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok(view)
    }

    pub(super) async fn recoverAgentRecords(&self) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let rows = sqlx::query("SELECT e.Body,s.State AS SessionState FROM AgentExecutions e JOIN Sessions s ON s.Id=e.SessionId WHERE e.State IN ('queued','running','waitingApproval','paused')")
            .fetch_all(&mut **transaction).await.map_err(database)?;
        for row in rows {
            let mut view: AgentExecution = decode(row.get("Body"))?;
            if requeueApprovalTurn(&mut transaction, &mut view).await? {
                continue;
            }
            let unknown: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM UnresolvedToolAttempts WHERE OwnerKind='agent' AND OwnerId=?)")
                .bind(&view.id).fetch_one(&mut **transaction).await.map_err(database)?;
            sqlx::query("UPDATE AgentActivities SET State='interrupted',UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE ExecutionId=? AND State='running'").bind(&view.id).execute(&mut **transaction).await.map_err(database)?;
            sqlx::query("UPDATE ExecutionApprovals SET State='expired' WHERE OwnerKind='agent' AND ExecutionId=? AND Consumed=0 AND State IN ('pending','approved')").bind(&view.id).execute(&mut **transaction).await.map_err(database)?;
            let stopped: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM AgentStopIntents WHERE ExecutionId=?)",
            )
            .bind(&view.id)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
            view.state = if unknown {
                AgentExecutionState::ReconcileRequired
            } else if stopped
                || matches!(
                    row.get::<String, _>("SessionState").as_str(),
                    "closing" | "closed"
                )
            {
                AgentExecutionState::Cancelled
            } else if DateTime::parse_from_rfc3339(&view.deadlineAt).map_err(database)? <= instant()
            {
                let error = Fault::new(
                    "budget.timeout",
                    "Execution's original deadline has expired",
                );
                view.error = Some(error.errorInfo(&view.id));
                AgentExecutionState::Failed
            } else {
                AgentExecutionState::Interrupted
            };
            view.updatedAt = now();
            sqlx::query("UPDATE AgentExecutions SET State=?,Body=?,Epoch=Epoch+1 WHERE Id=?")
                .bind(wire(&view.state)?)
                .bind(encode(&view)?)
                .bind(&view.id)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            if matches!(
                view.state,
                AgentExecutionState::Cancelled | AgentExecutionState::Failed
            ) {
                crate::Budgets::close(&mut transaction, &format!("agent:{}", view.id)).await?;
            }
            Notifications::publish(&mut transaction, &view).await?;
            notice(
                &mut transaction,
                &view.sessionId,
                "state",
                json!({"agentId":view.agentId,"executionId":view.id,"state":view.state}),
            )
            .await?;
        }
        transaction.commit().await.map_err(database)?;
        Ok(())
    }

    pub async fn agent(&self, session: &str, agent: &str) -> Result<AgentView> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let (identity, _) = agentTransaction(&mut transaction, session, agent).await?;
        let execution: Option<String> = sqlx::query_scalar(
            "SELECT Body FROM AgentExecutions WHERE AgentId=? ORDER BY Ordinal DESC LIMIT 1",
        )
        .bind(agent)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(database)?;
        let execution = match execution {
            Some(body) => Some(executionUsage(&mut transaction, decode(&body)?).await?),
            None => None,
        };
        transaction.commit().await.map_err(database)?;
        Ok(AgentView {
            identity,
            execution,
        })
    }
    pub async fn agents(&self, session: &str) -> Result<AgentList> {
        self.session(session).await?;
        let ids: Vec<String> =
            sqlx::query_scalar("SELECT Id FROM Agents WHERE SessionId=? ORDER BY Id LIMIT 32")
                .bind(session)
                .fetch_all(&self.pool)
                .await
                .map_err(database)?;
        let mut items = Vec::new();
        for id in ids {
            items.push(self.agent(session, &id).await?);
        }
        Ok(AgentList { items })
    }
    pub async fn agentExecution(
        &self,
        session: &str,
        agent: &str,
        execution: &str,
    ) -> Result<AgentExecution> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let view = executionTransaction(&mut transaction, session, agent, execution).await?;
        transaction.commit().await.map_err(database)?;
        Ok(view)
    }
    pub async fn agentExecutions(
        &self,
        session: &str,
        agent: &str,
        after: u64,
    ) -> Result<AgentExecutionPage> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        agentTransaction(&mut transaction, session, agent).await?;
        let rows = sqlx::query("SELECT Ordinal,Body FROM AgentExecutions WHERE AgentId=? AND Ordinal>? ORDER BY Ordinal LIMIT 17")
            .bind(agent).bind(cursor(after)?).fetch_all(&mut *transaction).await.map_err(database)?;
        let mut items = Vec::new();
        for row in rows.iter().take(16) {
            items.push(executionUsage(&mut transaction, decode(row.get("Body"))?).await?);
        }
        let last = rows.iter().take(16).next_back();
        let nextCursor = pageCursor(
            last.map(|row| row.get::<i64, _>("Ordinal").to_string()),
            after,
        );
        transaction.commit().await.map_err(database)?;
        Ok(AgentExecutionPage {
            items,
            nextCursor,
            complete: rows.len() <= 16,
        })
    }
    pub async fn agentTranscript(
        &self,
        session: &str,
        agent: &str,
        execution: &str,
        after: u64,
    ) -> Result<AgentTranscriptPage> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        executionTransaction(&mut transaction, session, agent, execution).await?;
        let rows = sqlx::query("SELECT Ordinal,Body FROM AgentMessages WHERE AgentId=? AND ExecutionId=? AND Ordinal>? ORDER BY Ordinal LIMIT 33")
            .bind(agent).bind(execution).bind(cursor(after)?).fetch_all(&mut *transaction).await.map_err(database)?;
        let items = rows
            .iter()
            .take(32)
            .map(|row| decode(row.get("Body")))
            .collect::<Result<Vec<_>>>()?;
        let last = rows.iter().take(32).next_back();
        let nextCursor = pageCursor(
            last.map(|row| row.get::<i64, _>("Ordinal").to_string()),
            after,
        );
        transaction.commit().await.map_err(database)?;
        Ok(AgentTranscriptPage {
            items,
            nextCursor,
            complete: rows.len() <= 32,
        })
    }
}

/// Gateway uses the same lineage/deadline semantics as the owning Agent journal.
pub(crate) async fn authorizeGateway(
    transaction: &mut Transaction<'_, Sqlite>,
    owner: &GatewayAgentOwner,
    epoch: u64,
) -> Result<()> {
    let actual: i64 = sqlx::query_scalar(
        "SELECT Epoch FROM AgentExecutions WHERE Id=? AND AgentId=? AND SessionId=?",
    )
    .bind(&owner.executionId)
    .bind(&owner.agentId)
    .bind(&owner.sessionId)
    .fetch_one(&mut **transaction)
    .await
    .map_err(database)?;
    if actual as u64 != epoch {
        return Err(Fault::new(
            "gateway.executionFence",
            "Agent execution epoch has changed",
        ));
    }
    let view = executionTransaction(
        transaction,
        &owner.sessionId,
        &owner.agentId,
        &owner.executionId,
    )
    .await?;
    Controls::originLive(transaction, &owner.sessionId, &view.origin).await?;
    if DateTime::parse_from_rfc3339(&view.deadlineAt).map_err(database)? <= instant() {
        return Err(Fault::new("agent.budget", "Execution deadline expired"));
    }
    Ok(())
}
