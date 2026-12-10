use super::journal::SessionAgentJournal;
use super::*;

pub(crate) fn view(row: &SqliteRow) -> Result<AgentApprovalView> {
    let body: Value = decode(row.get("body"))?;
    let decider = crate::approvalModes::rowDecider(row)?;
    let (call, status) = (decode(row.get("body"))?, row.get::<String, _>("state"));
    let (preview, hook) = (storedPreview(&body)?, crate::hooks::rowNotice(row)?);
    let request = crate::permissionRules::Request {
        call: &call,
        preview: preview.as_ref(),
        hook: hook.as_ref(),
    };
    Ok(AgentApprovalView {
        suggestedRules: request.suggestion(&status),
        id: row.get("id"),
        sessionId: row.get("sessionId"),
        agentId: row.get("agentId"),
        executionId: row.get("executionId"),
        epoch: row.get::<i64, _>("epoch") as u64,
        call,
        status,
        preview,
        decider,
        hook,
    })
}
impl Store {
    pub async fn agentApproval(
        &self,
        session: &str,
        agent: &str,
        execution: &str,
        id: &str,
    ) -> Result<AgentApprovalView> {
        let row = sqlx::query("SELECT * FROM agentApprovals WHERE id=? AND sessionId=? AND agentId=? AND executionId=?")
            .bind(id).bind(session).bind(agent).bind(execution).fetch_optional(&self.pool).await.map_err(database)?.ok_or_else(notFound)?;
        view(&row)
    }
    pub async fn decideAgentApproval(
        &self,
        session: &str,
        agent: &str,
        execution: &str,
        id: &str,
        request: &ApprovalDecision,
        grant: Option<&RuleGrant<'_>>,
    ) -> Result<AgentApprovalView> {
        let decision = request.decision.as_str();
        let previewDigest = request.previewDigest.as_deref();
        if !["approve", "deny"].contains(&decision) {
            return Err(Fault::new("approval.decision", "Expected approve or deny"));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        sessionTransaction(&mut transaction, session, false).await?;
        let executionView =
            executionTransaction(&mut transaction, session, agent, execution).await?;
        if !matches!(
            executionView.state,
            AgentExecutionState::Running | AgentExecutionState::Queued
        ) || DateTime::parse_from_rfc3339(&executionView.deadlineAt).map_err(database)?
            <= instant()
        {
            return Err(Fault::new(
                "approval.expired",
                "Approval execution is inactive or expired",
            ));
        }
        let row = sqlx::query("SELECT a.* FROM agentApprovals a JOIN agentExecutions e ON e.id=a.executionId AND e.agentId=a.agentId AND e.sessionId=a.sessionId AND e.epoch=a.epoch WHERE a.id=? AND a.sessionId=? AND a.agentId=? AND a.executionId=? AND a.state='pending' AND a.consumed=0 AND NOT EXISTS(SELECT 1 FROM agentStopIntents WHERE executionId=e.id) AND (e.state='running' OR EXISTS(SELECT 1 FROM agentApprovalTurns t WHERE t.executionId=e.id AND t.callId=a.callId))")
            .bind(id).bind(session).bind(agent).bind(execution).fetch_optional(&mut **transaction).await.map_err(database)?.ok_or_else(|| Fault::new("approval.expired", "Approval no longer belongs to this live execution"))?;
        let mut value = view(&row)?;
        if decision == "approve"
            && value
                .preview
                .as_ref()
                .is_some_and(|preview| Some(preview.digest()) != previewDigest)
        {
            return Err(Fault::new(
                "approval.previewMismatch",
                "Approval must acknowledge the displayed preview digest",
            ));
        }
        let suggestion = value.suggestedRules.take();
        value.status = if decision == "approve" {
            "approved"
        } else {
            "denied"
        }
        .into();
        value.decider = crate::approvalModes::manualDecider()?;
        sqlx::query(
            "UPDATE executionApprovals SET decider=?,state=? WHERE ownerKind='agent' AND id=?",
        )
        .bind(value.decider.as_ref().map(encode).transpose()?)
        .bind(&value.status)
        .bind(id)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        notice(&mut transaction, session, "approval.decided", json!(value)).await?;
        if let Some(grant) = grant.filter(|_| decision == "approve") {
            crate::permissionRules::grantTransaction(&mut transaction, session, suggestion, grant)
                .await?;
        }
        transaction.commit().await.map_err(database)?;
        Ok(value)
    }
}
impl SessionAgentJournal {
    pub(super) async fn requestApproval(
        &self,
        call: &ToolCall,
        preview: Option<&ToolPreview>,
        attributes: &ToolAttributes,
        hook: Option<&HookNotice>,
        cancel: &CancellationToken,
        turn: Option<(&SessionSnapshot, &[ToolCall])>,
    ) -> Result<bool> {
        attributes.requireDelegable(&call.name)?;
        let body = preparedBody(call, preview)?;
        armillaryCore::workflow::bounded(&body)?;
        let effect = &self
            .snapshot
            .toolDefinitions
            .iter()
            .find(|definition| definition.name == call.name)
            .ok_or_else(|| Fault::new("agent.permission", "Tool is not pinned"))?
            .sideEffect;
        if attributes.gatesDelegatedEffect(effect) && preview.is_none() {
            return Err(Fault::new(
                "agent.preview",
                "Effect requires a prepared preview",
            ));
        }
        let key = loop {
            self.ready().await?;
            let mut transaction = self
                .store
                .write
                .begin(&self.store.pool)
                .await
                .map_err(database)?;
            if let Err(error) = self.guard(&mut transaction).await {
                if error.code == "agent.paused" {
                    continue;
                }
                return Err(error);
            }
            if self
                .scope()
                .ensureCall(&mut transaction, call, self.epoch, attributes.capture)
                .await?
                .is_some()
            {
                return Err(Fault::new(
                    "agent.state",
                    "Confirmed tool result must be reused without approval",
                ));
            }
            if let Some((snapshot, calls)) = turn {
                sqlx::query("INSERT INTO agentApprovalTurns(executionId,callId,calls,snapshot) VALUES(?,?,?,?) ON CONFLICT(executionId) DO UPDATE SET callId=excluded.callId,calls=excluded.calls,snapshot=excluded.snapshot")
                    .bind(&self.execution).bind(&call.id).bind(encode(&calls)?).bind(encode(snapshot)?).execute(&mut **transaction).await.map_err(database)?;
            }
            let prior=sqlx::query("SELECT id,body,state,hook FROM agentApprovals WHERE agentId=? AND executionId=? AND callId=? AND epoch=? AND state!='expired'")
                .bind(&self.agent).bind(&self.execution).bind(&call.id).bind(self.epoch as i64).fetch_optional(&mut **transaction).await.map_err(database)?;
            let stale = prior.is_some();
            if let Some(row) = prior {
                let key: String = row.get("id");
                if row.get::<&str, _>("state") == "denied"
                    || (row.get::<String, _>("body") == encode(&body)?
                        && crate::hooks::rowNotice(&row)?.as_ref() == hook)
                {
                    transaction.commit().await.map_err(database)?;
                    break key;
                }
                sqlx::query(
                    "UPDATE executionApprovals SET state='expired' WHERE id=? AND consumed=0",
                )
                .bind(&key)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            }
            let key = id();
            let request = crate::permissionRules::Request {
                call,
                preview,
                hook,
            };
            let decider = if stale {
                None
            } else {
                crate::approvalModes::automaticDecider(&mut transaction, &self.session, &request)
                    .await?
            };
            let state = if decider.is_some() {
                "approved"
            } else {
                "pending"
            };
            sqlx::query("INSERT INTO executionApprovals(ownerKind,id,sessionId,agentId,executionId,epoch,callId,body,state,decider,hook) VALUES('agent',?,?,?,?,?,?,?,?,?,?)")
                .bind(&key).bind(&self.session).bind(&self.agent).bind(&self.execution).bind(self.epoch as i64).bind(&call.id).bind(encode(&body)?).bind(state).bind(decider.as_ref().map(encode).transpose()?).bind(hook.map(encode).transpose()?).execute(&mut **transaction).await.map_err(database)?;
            sqlx::query("UPDATE agentActivities SET sideEffect=?,preview=?,approvalId=?,attempt=?,state='running' WHERE agentId=? AND executionId=? AND kind='tool' AND id=? AND dispatched=0 AND result IS NULL")
                .bind(wire(effect)?).bind(preview.map(encode).transpose()?).bind(&key).bind(self.epoch as i64).bind(&self.agent).bind(&self.execution).bind(&call.id).execute(&mut **transaction).await.map_err(database)?;
            let value = AgentApprovalView {
                id: key.clone(),
                sessionId: self.session.clone(),
                agentId: self.agent.clone(),
                executionId: self.execution.clone(),
                epoch: self.epoch,
                call: call.clone(),
                status: state.into(),
                preview: preview.cloned(),
                decider,
                hook: hook.cloned(),
                suggestedRules: request.suggestion(state),
            };
            notice(
                &mut transaction,
                &self.session,
                "approval.requested",
                json!(value),
            )
            .await?;
            self.activityNotice(&mut transaction, "tool", &call.id)
                .await?;
            transaction.commit().await.map_err(database)?;
            break key;
        };
        let mut approvals = self.store.subscribe(Topic::Approvals).await?;
        loop {
            // Also checks owner epoch and deadline; paused Sessions may still approve but cannot dispatch.
            let mut transaction = self.store.pool.begin().await.map_err(database)?;
            match self.guard(&mut transaction).await {
                Ok(_) => {}
                Err(error) if error.code == "agent.paused" => {}
                Err(error) => return Err(error),
            }
            drop(transaction);
            match self
                .store
                .agentApproval(&self.session, &self.agent, &self.execution, &key)
                .await?
                .status
                .as_str()
            {
                "approved" => return Ok(true),
                "denied" => return Ok(false),
                "pending" => {}
                _ => return Err(Fault::new("approval.expired", "Agent approval expired")),
            }
            tokio::select! { _=cancel.cancelled()=>return Err(Fault::cancelled()), _=self.cancel.cancelled()=>return Err(Fault::cancelled()), _=approvals.changed()=>{}, _=tokio::time::sleep(journal::GUARD_RECHECK)=>{} }
        }
    }
}
