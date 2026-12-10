use super::*;
use crate::activityLog::ActivityScope;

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
        let rows = sqlx::query("SELECT * FROM agentActivities WHERE agentId=? AND executionId=? AND sequence>? ORDER BY sequence LIMIT 9")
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
        let kind: String = row.get("kind");
        let state: String = row.get("state");
        let effect: String = row.get("sideEffect");
        let execution: String = row.get("executionId");
        let approval = if let Some(id) = row.get::<Option<String>, _>("approvalId") {
            Some(self.agentApproval(session, agent, &execution, &id).await?)
        } else {
            None
        };
        Ok(AgentActivity {
            sequence: row.get::<i64, _>("sequence").to_string(),
            id: row.get("id"),
            executionId: execution,
            kind: decode(&encode(&kind)?)?,
            state: decode(&encode(&state)?)?,
            request: decode(row.get("request"))?,
            result: row
                .get::<Option<String>, _>("result")
                .map(|value| decode(&value))
                .transpose()?,
            reservedTokens: (kind == "model").then(|| row.get::<i64, _>("reservedTokens") as u64),
            outputTokens: row
                .get::<Option<i64>, _>("outputTokens")
                .map(|value| value as u64),
            startedAt: row.get("startedAt"),
            updatedAt: row.get("updatedAt"),
            sideEffect: (kind == "tool")
                .then(|| decode(&encode(&effect)?))
                .transpose()?,
            preview: row
                .get::<Option<String>, _>("preview")
                .map(|value| decode(&value))
                .transpose()?,
            approval,
            reconciliationRequired: (state == "interrupted"
                && effect != "none"
                && row.get::<i64, _>("dispatched") == 1
                && row.get::<Option<String>, _>("result").is_none())
            .then_some(true),
            reconciliationNote: row.get("reconciliationNote"),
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
        validate("AgentReconcileRequest", &json!(request)).map_err(agents::invalid)?;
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
                controls::controlReceipt(&mut transaction, session, key, &controlRequest).await?
        {
            let sequence = receipt
                .as_i64()
                .ok_or_else(|| database("Invalid reconciliation receipt"))?;
            let row = sqlx::query(
                "SELECT * FROM agentActivities WHERE sequence=? AND agentId=? AND executionId=?",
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
        let unresolved:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM unresolvedToolAttempts WHERE ownerKind='agent' AND ownerId=? AND callId=?)")
            .bind(execution).bind(&request.activityId).fetch_one(&mut **transaction).await.map_err(database)?;
        if !unresolved {
            return Err(Fault::new(
                "agent.state",
                "Activity does not require reconciliation",
            ));
        }
        ActivityScope::validateReceipt(&row, &request.result)?;
        scope.saveResult(&mut transaction, &request.result).await?;
        let sequence: i64 = row.get("sequence");
        sqlx::query("UPDATE agentActivities SET reconciliationNote=? WHERE sequence=?")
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
        let unresolved: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM unresolvedToolAttempts WHERE ownerKind='agent' AND ownerId=?)").bind(execution).fetch_one(&mut **transaction).await.map_err(database)?;
        if !unresolved {
            let closed: bool =
                sqlx::query_scalar("SELECT state IN ('closing','closed') OR EXISTS(SELECT 1 FROM agentStopIntents WHERE executionId=?) FROM sessions WHERE id=?")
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
            sqlx::query("UPDATE agentExecutions SET state=?,body=? WHERE id=?")
                .bind(wire(&executionView.state)?)
                .bind(encode(&executionView)?)
                .bind(execution)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            if executionView.state == AgentExecutionState::Cancelled {
                crate::budgets::close(&mut transaction, &format!("agent:{}", executionView.id))
                    .await?;
            }
            notifications::publish(&mut transaction, &executionView).await?;
            notice(
                &mut transaction,
                session,
                "state",
                json!({"agentId":agent,"executionId":execution,"state":executionView.state}),
            )
            .await?;
        }
        let saved = sqlx::query("SELECT * FROM agentActivities WHERE sequence=?")
            .bind(sequence)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        if let Some(key) = key {
            controls::saveControl(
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
