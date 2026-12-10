use super::*;

pub(super) async fn controlReceipt(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    keyValue: &str,
    request: &Value,
) -> Result<Option<Value>> {
    key(keyValue)?;
    if sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM AgentAcceptances WHERE SessionId=? AND IdemKey=?)",
    )
    .bind(session)
    .bind(keyValue)
    .fetch_one(&mut **transaction)
    .await
    .map_err(database)?
    {
        return Err(Fault::new(
            "agent.idempotencyConflict",
            "Key already belongs to an Agent acceptance",
        ));
    }
    let row =
        sqlx::query("SELECT RequestHash,Body FROM AgentControls WHERE SessionId=? AND IdemKey=?")
            .bind(session)
            .bind(keyValue)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    row.map(|row| {
        if row.get::<String, _>("RequestHash") != digest(encode(request)?.as_bytes()) {
            return Err(Fault::new(
                "agent.idempotencyConflict",
                "Control key has another operation or payload",
            ));
        }
        decode(row.get("Body"))
    })
    .transpose()
}
pub(super) async fn saveControl(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    key: &str,
    request: &Value,
    result: &Value,
) -> Result<()> {
    sqlx::query("INSERT INTO AgentControls(SessionId,IdemKey,RequestHash,Body) VALUES(?,?,?,?)")
        .bind(session)
        .bind(key)
        .bind(digest(encode(request)?.as_bytes()))
        .bind(encode(result)?)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    Ok(())
}

pub(super) async fn originLive(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    origin: &AgentOrigin,
) -> Result<()> {
    let permitted = match origin {
        AgentOrigin::Host(_) => true,
        AgentOrigin::Run(origin) => sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT 1 FROM Runs WHERE Id=? AND SessionId=? AND State IN ('running','completed','awaitingPermission') AND NOT EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=Runs.Id))")
            .bind(&origin.runId).bind(session).fetch_one(&mut **transaction).await.map_err(database)?,
        AgentOrigin::Execution(origin) => sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT 1 FROM AgentExecutions WHERE Id=? AND SessionId=? AND State IN ('running','completed','waitingApproval') AND NOT EXISTS(SELECT 1 FROM AgentStopIntents WHERE ExecutionId=AgentExecutions.Id))")
            .bind(&origin.executionId).bind(session).fetch_one(&mut **transaction).await.map_err(database)?,
    };
    if !permitted {
        return Err(Fault::new(
            "agent.state",
            "Origin no longer permits child execution",
        ));
    }
    Ok(())
}

impl Store {
    pub async fn lookupAgentRecovery(
        &self,
        session: &str,
        agent: &str,
        execution: &str,
        key: &str,
    ) -> Result<Option<AgentExecution>> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        executionTransaction(&mut transaction, session, agent, execution).await?;
        controlReceipt(
            &mut transaction,
            session,
            key,
            &json!({"operation":"recover","agent":agent,"execution":execution}),
        )
        .await?
        .map(|value| serde_json::from_value(value).map_err(database))
        .transpose()
    }
    /// Explicit recovery reuses the execution/account. It never treats a message
    /// as permission to clear interruption, a stop intent or an unknown effect.
    pub async fn recoverAgentExecution(
        &self,
        session: &str,
        agent: &str,
        execution: &str,
        key: &str,
    ) -> Result<AgentExecution> {
        let request = json!({"operation":"recover","agent":agent,"execution":execution});
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        executionTransaction(&mut transaction, session, agent, execution).await?;
        if let Some(receipt) = controlReceipt(&mut transaction, session, key, &request).await? {
            return serde_json::from_value(receipt).map_err(database);
        }
        sessionTransaction(&mut transaction, session, true).await?;
        let mut view = executionTransaction(&mut transaction, session, agent, execution).await?;
        if view.state == AgentExecutionState::ReconcileRequired {
            return Err(Fault::new(
                "agent.reconcileRequired",
                "Reconcile unknown effects before recovery",
            ));
        }
        if view.state != AgentExecutionState::Interrupted {
            return Err(Fault::new(
                "agent.state",
                "Only an interrupted execution can be recovered",
            ));
        }
        originLive(&mut transaction, session, &view.origin).await?;
        let stopped: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentStopIntents WHERE ExecutionId=?)")
                .bind(execution)
                .fetch_one(&mut **transaction)
                .await
                .map_err(database)?;
        if stopped {
            return Err(Fault::new(
                "agent.state",
                "Stopped execution cannot be recovered",
            ));
        }
        let budget = crate::Budgets::state(&mut transaction, &format!("agent:{execution}")).await?;
        budget.deadline()?;
        // Confirmed final replies/tools may finish even when all tokens were used.
        view.state = AgentExecutionState::Queued;
        view.updatedAt = now();
        sqlx::query("UPDATE AgentExecutions SET State='queued',Body=?,Epoch=Epoch+1 WHERE Id=?")
            .bind(encode(&view)?)
            .bind(execution)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        saveControl(&mut transaction, session, key, &request, &json!(view)).await?;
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

    /// Record the entire execution tree before touching in-memory controls.
    /// Failed/closed origins remain fenced across process exit.
    pub async fn requestAgentStop(
        &self,
        session: &str,
        agent: &str,
        key: &str,
    ) -> Result<Vec<String>> {
        let request = json!({"operation":"stop","agent":agent});
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        agentTransaction(&mut transaction, session, agent).await?;
        if let Some(receipt) = controlReceipt(&mut transaction, session, key, &request).await? {
            return serde_json::from_value(receipt).map_err(database);
        }
        let roots: Vec<String> =
            sqlx::query_scalar("SELECT Id FROM AgentExecutions WHERE AgentId=?")
                .bind(agent)
                .fetch_all(&mut **transaction)
                .await
                .map_err(database)?;
        let mut affected = Vec::new();
        for root in roots {
            affected.extend(stopTree(&mut transaction, session, "execution", &root, true).await?);
        }
        affected.sort();
        affected.dedup();
        saveControl(&mut transaction, session, key, &request, &json!(affected)).await?;
        transaction.commit().await.map_err(database)?;
        Ok(affected)
    }
    pub async fn stopOriginAgents(
        &self,
        session: &str,
        kind: &str,
        origin: &str,
    ) -> Result<Vec<String>> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let ids = stopTree(&mut transaction, session, kind, origin, false).await?;
        transaction.commit().await.map_err(database)?;
        Ok(ids)
    }
    pub async fn stopSessionAgents(&self, session: &str) -> Result<Vec<String>> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        self.session(session).await?;
        let ids: Vec<String> = sqlx::query_scalar("SELECT Id FROM AgentExecutions WHERE SessionId=? AND State NOT IN ('completed','failed','cancelled')")
            .bind(session).fetch_all(&mut **transaction).await.map_err(database)?;
        for id in &ids {
            recordStop(&mut transaction, id).await?;
        }
        transaction.commit().await.map_err(database)?;
        Ok(ids)
    }
    pub async fn agentExecutionStopped(&self, execution: &str) -> Result<bool> {
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentStopIntents WHERE ExecutionId=?)")
            .bind(execution)
            .fetch_one(&self.pool)
            .await
            .map_err(database)
    }
    /// Queued executions in admission order, keyed by execution ID.
    pub async fn queuedAgents(&self) -> Result<Vec<ScanRow<AgentExecution>>> {
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT Id,Body FROM AgentExecutions WHERE State='queued' ORDER BY Ordinal LIMIT 128",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(database)?;
        Ok(rows
            .into_iter()
            .map(|(key, body)| ScanRow {
                key,
                record: decode(&body),
            })
            .collect())
    }
    pub async fn agentExecutionSnapshot(
        &self,
        session: &str,
        agent: &str,
        execution: &str,
    ) -> Result<SessionSnapshot> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let (_, mut snapshot) = agentTransaction(&mut transaction, session, agent).await?;
        let view = executionTransaction(&mut transaction, session, agent, execution).await?;
        snapshot.recipe.budget = Budget {
            maxTurns: view.budget.maxTurns,
            maxOutputTokens: view.budget.maxOutputTokens,
            timeoutSeconds: view.budget.timeoutSeconds,
        };
        ArmillaryCore::MemoryAccessRules::agent(&mut snapshot, agent, execution);
        Ok(snapshot)
    }
}
async fn recordStop(transaction: &mut Transaction<'_, Sqlite>, execution: &str) -> Result<()> {
    sqlx::query("INSERT OR IGNORE INTO AgentStopIntents(ExecutionId) VALUES(?)")
        .bind(execution)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    Ok(())
}
async fn stopTree(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    kind: &str,
    root: &str,
    includeRoot: bool,
) -> Result<Vec<String>> {
    let ids: Vec<String> = sqlx::query_scalar("WITH RECURSIVE tree(Id) AS (SELECT Id FROM AgentExecutions WHERE SessionId=? AND ((OriginKind=? AND OriginId=?) OR (? AND Id=?)) UNION SELECT e.Id FROM AgentExecutions e JOIN tree t ON e.OriginKind='execution' AND e.OriginId=t.Id WHERE e.SessionId=?) SELECT e.Id FROM AgentExecutions e JOIN tree t ON e.Id=t.Id WHERE e.State NOT IN ('completed','failed','cancelled')")
        .bind(session).bind(kind).bind(root).bind(includeRoot).bind(root).bind(session)
        .fetch_all(&mut **transaction).await.map_err(database)?;
    for id in &ids {
        recordStop(transaction, id).await?;
    }
    Ok(ids)
}
