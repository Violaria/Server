use super::*;
use crate::ActivityLog::ActivityScope;

impl Store {
    pub async fn agentActivities(
        &self,
        session: &str,
        agent: &str,
        execution: &str,
        after: u64,
    ) -> Result<AgentActivityPage> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        executionTransaction(&mut transaction, session, agent, execution).await?;
        let rows = sqlx::query("SELECT * FROM AgentActivities WHERE AgentId=? AND ExecutionId=? AND Sequence>? ORDER BY Sequence LIMIT 9")
            .bind(agent).bind(execution).bind(cursor(after)?).fetch_all(&mut *transaction).await.map_err(database)?;
        let mut items = Vec::new();
        for row in rows.iter().take(8) {
            items.push(self.agentActivityView(session, agent, row).await?);
        }
        let nextCursor = pageCursor(items.last().map(|value| value.sequence.clone()), after);
        transaction.commit().await.map_err(database)?;
        Ok(AgentActivityPage {
            items,
            nextCursor,
            complete: rows.len() <= 8,
        })
    }
    async fn agentActivityView(
        &self,
        session: &str,
        agent: &str,
        row: &SqliteRow,
    ) -> Result<AgentActivity> {
        let kind: String = row.get("Kind");
        let state: String = row.get("State");
        let effect: String = row.get("SideEffect");
        let execution: String = row.get("ExecutionId");
        let approval = if let Some(id) = row.get::<Option<String>, _>("ApprovalId") {
            Some(self.agentApproval(session, agent, &execution, &id).await?)
        } else {
            None
        };
        Ok(AgentActivity {
            sequence: row.get::<i64, _>("Sequence").to_string(),
            id: row.get("Id"),
            executionId: execution,
            kind: decode(&encode(&kind)?)?,
            state: decode(&encode(&state)?)?,
            request: decode(row.get("Request"))?,
            result: row
                .get::<Option<String>, _>("Result")
                .map(|value| decode(&value))
                .transpose()?,
            reservedTokens: (kind == "model").then(|| row.get::<i64, _>("ReservedTokens") as u64),
            outputTokens: row
                .get::<Option<i64>, _>("OutputTokens")
                .map(|value| value as u64),
            startedAt: row.get("StartedAt"),
            updatedAt: row.get("UpdatedAt"),
            sideEffect: (kind == "tool")
                .then(|| decode(&encode(&effect)?))
                .transpose()?,
            preview: row
                .get::<Option<String>, _>("Preview")
                .map(|value| decode(&value))
                .transpose()?,
            approval,
            reconciliationRequired: (state == "interrupted"
                && effect != "none"
                && row.get::<i64, _>("Dispatched") == 1
                && row.get::<Option<String>, _>("Result").is_none())
            .then_some(true),
            reconciliationNote: row.get("ReconciliationNote"),
        })
    }
    pub async fn reconcileAgentActivity(
        &self,
        session: &str,
        agent: &str,
        execution: &str,
        request: &AgentReconcileRequest,
    ) -> Result<AgentActivity> {
        self.reconcileAgentActivityInner(session, agent, execution, None, request)
            .await
    }
    pub async fn reconcileAgentActivityKeyed(
        &self,
        session: &str,
        agent: &str,
        execution: &str,
        key: &str,
        request: &AgentReconcileRequest,
    ) -> Result<AgentActivity> {
        self.reconcileAgentActivityInner(session, agent, execution, Some(key), request)
            .await
    }
    async fn reconcileAgentActivityInner(
        &self,
        session: &str,
        agent: &str,
        execution: &str,
        key: Option<&str>,
        request: &AgentReconcileRequest,
    ) -> Result<AgentActivity> {
        ValidateDocument("AgentReconcileRequest", &json!(request)).map_err(Agents::invalid)?;
        if request.note.trim().is_empty() {
            return Err(Fault::new(
                "agent.invalid",
                "An investigation note is required",
            ));
        }
        for reference in &request.result.artifacts {
            let owned = self
                .storedArtifact(&self.pool, session, &reference.id)
                .await?;
            if &owned != reference {
                return Err(Fault::new(
                    "artifact.mismatch",
                    "Result artifact differs from stored identity",
                ));
            }
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let mut executionView =
            executionTransaction(&mut transaction, session, agent, execution).await?;
        let controlRequest =
            json!({"operation":"reconcile","agent":agent,"execution":execution,"request":request});
        if let Some(key) = key
            && let Some(receipt) =
                Controls::controlReceipt(&mut transaction, session, key, &controlRequest).await?
        {
            let sequence = receipt
                .as_i64()
                .ok_or_else(|| database("Invalid reconciliation receipt"))?;
            let row = sqlx::query(
                "SELECT * FROM AgentActivities WHERE Sequence=? AND AgentId=? AND ExecutionId=?",
            )
            .bind(sequence)
            .bind(agent)
            .bind(execution)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
            let _guard = transaction.commit().await.map_err(database)?;
            return self.agentActivityView(session, agent, &row).await;
        }

        if executionView.state != AgentExecutionState::ReconcileRequired {
            return Err(Fault::new(
                "agent.reconcileRequired",
                "Execution must require reconciliation",
            ));
        }
        let scope = ActivityScope::Agent { agent, execution };
        let row = scope
            .row(&mut transaction, "tool", &request.activityId)
            .await?
            .ok_or_else(notFound)?;
        let unresolved:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM UnresolvedToolAttempts WHERE OwnerKind='agent' AND OwnerId=? AND CallId=?)")
            .bind(execution).bind(&request.activityId).fetch_one(&mut **transaction).await.map_err(database)?;
        if !unresolved {
            return Err(Fault::new(
                "agent.state",
                "Activity does not require reconciliation",
            ));
        }
        ActivityScope::validateReceipt(&row, &request.result)?;
        scope.saveResult(&mut transaction, &request.result).await?;
        let sequence: i64 = row.get("Sequence");
        sqlx::query("UPDATE AgentActivities SET ReconciliationNote=? WHERE Sequence=?")
            .bind(&request.note)
            .bind(sequence)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        notice(
            &mut transaction,
            session,
            "activity",
            json!({"agentId":agent,"executionId":execution,"sequence":sequence.to_string(),"reconciliationNote":request.note}),
        )
        .await?;
        let unresolved: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM UnresolvedToolAttempts WHERE OwnerKind='agent' AND OwnerId=?)").bind(execution).fetch_one(&mut **transaction).await.map_err(database)?;
        if !unresolved {
            let closed: bool =
                sqlx::query_scalar("SELECT State IN ('closing','closed') OR EXISTS(SELECT 1 FROM AgentStopIntents WHERE ExecutionId=?) FROM Sessions WHERE Id=?")
                    .bind(execution)
                    .bind(session)
                    .fetch_one(&mut **transaction)
                    .await
                    .map_err(database)?;
            executionView.state = if closed {
                AgentExecutionState::Cancelled
            } else {
                AgentExecutionState::Interrupted
            };
            executionView.updatedAt = now();
            sqlx::query("UPDATE AgentExecutions SET State=?,Body=? WHERE Id=?")
                .bind(wire(&executionView.state)?)
                .bind(encode(&executionView)?)
                .bind(execution)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            if executionView.state == AgentExecutionState::Cancelled {
                crate::Budgets::close(&mut transaction, &format!("agent:{}", executionView.id))
                    .await?;
            }
            Notifications::publish(&mut transaction, &executionView).await?;
            notice(
                &mut transaction,
                session,
                "state",
                json!({"agentId":agent,"executionId":execution,"state":executionView.state}),
            )
            .await?;
        }
        let saved = sqlx::query("SELECT * FROM AgentActivities WHERE Sequence=?")
            .bind(sequence)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        if let Some(key) = key {
            Controls::saveControl(
                &mut transaction,
                session,
                key,
                &controlRequest,
                &json!(sequence),
            )
            .await?;
        }
        let _guard = transaction.commit().await.map_err(database)?;
        self.agentActivityView(session, agent, &saved).await
    }
}
