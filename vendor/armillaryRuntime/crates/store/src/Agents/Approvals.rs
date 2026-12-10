use super::AgentWrites::SessionAgentJournal;
use super::*;

pub(crate) fn view(row: &SqliteRow) -> Result<AgentApprovalView> {
    let body: Value = decode(row.get("Body"))?;
    let (decider, judgment) = crate::ApprovalModes::rowDecision(row)?;
    let (call, status) = (decode(row.get("Body"))?, row.get::<String, _>("State"));
    let (preview, hook) = (storedPreview(&body)?, crate::Hooks::rowNotice(row)?);
    let request = crate::PermissionRules::Request {
        call: &call,
        preview: preview.as_ref(),
        hook: hook.as_ref(),
    };
    Ok(AgentApprovalView {
        suggestedRules: request.suggestion(&status),
        id: row.get("Id"),
        sessionId: row.get("SessionId"),
        agentId: row.get("AgentId"),
        executionId: row.get("ExecutionId"),
        epoch: row.get::<i64, _>("Epoch") as u64,
        call,
        status,
        preview,
        decider,
        judgment,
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
        let row = sqlx::query("SELECT * FROM AgentApprovals WHERE Id=? AND SessionId=? AND AgentId=? AND ExecutionId=?")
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
        let row = sqlx::query("SELECT a.* FROM AgentApprovals a JOIN AgentExecutions e ON e.Id=a.ExecutionId AND e.AgentId=a.AgentId AND e.SessionId=a.SessionId AND e.Epoch=a.Epoch WHERE a.Id=? AND a.SessionId=? AND a.AgentId=? AND a.ExecutionId=? AND a.State='pending' AND a.Consumed=0 AND NOT EXISTS(SELECT 1 FROM AgentStopIntents WHERE ExecutionId=e.Id) AND (e.State='running' OR EXISTS(SELECT 1 FROM AgentApprovalTurns t WHERE t.ExecutionId=e.Id AND t.CallId=a.CallId))")
            .bind(id).bind(session).bind(agent).bind(execution).fetch_optional(&mut **transaction).await.map_err(database)?.ok_or_else(|| Fault::new("approval.expired", "Approval no longer belongs to this live execution"))?;
        let mut value = view(&row)?;
        if decision == "approve"
            && value
                .preview
                .as_ref()
                .is_some_and(|preview| Some(preview.Digest()) != previewDigest)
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
        value.decider = crate::ApprovalModes::manualDecider()?;
        sqlx::query(
            "UPDATE ExecutionApprovals SET Decider=?,State=? WHERE OwnerKind='agent' AND Id=?",
        )
        .bind(value.decider.as_ref().map(encode).transpose()?)
        .bind(&value.status)
        .bind(id)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        notice(&mut transaction, session, "approval.decided", json!(value)).await?;
        if let Some(grant) = grant.filter(|_| decision == "approve") {
            crate::PermissionRules::grantTransaction(&mut transaction, session, suggestion, grant)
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
        notes: ArmillaryCore::ApprovalNotes<'_>,
        cancel: &CancellationToken,
        turn: Option<(&SessionSnapshot, &[ToolCall])>,
    ) -> Result<bool> {
        let hook = notes.hook;
        attributes.requireDelegable(&call.name)?;
        let body = preparedBody(call, preview)?;
        ArmillaryCore::Workflow::bounded(&body)?;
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
                sqlx::query("INSERT INTO AgentApprovalTurns(ExecutionId,CallId,Calls,Snapshot) VALUES(?,?,?,?) ON CONFLICT(ExecutionId) DO UPDATE SET CallId=excluded.CallId,Calls=excluded.Calls,Snapshot=excluded.Snapshot")
                    .bind(&self.execution).bind(&call.id).bind(encode(&calls)?).bind(encode(snapshot)?).execute(&mut **transaction).await.map_err(database)?;
            }
            let prior=sqlx::query("SELECT Id,Body,State,Hook FROM AgentApprovals WHERE AgentId=? AND ExecutionId=? AND CallId=? AND Epoch=? AND State!='expired'")
                .bind(&self.agent).bind(&self.execution).bind(&call.id).bind(self.epoch as i64).fetch_optional(&mut **transaction).await.map_err(database)?;
            let stale = prior.is_some();
            if let Some(row) = prior {
                let key: String = row.get("Id");
                if row.get::<&str, _>("State") == "denied"
                    || (row.get::<String, _>("Body") == encode(&body)?
                        && crate::Hooks::rowNotice(&row)?.as_ref() == hook)
                {
                    transaction.commit().await.map_err(database)?;
                    break key;
                }
                sqlx::query(
                    "UPDATE ExecutionApprovals SET State='expired' WHERE Id=? AND Consumed=0",
                )
                .bind(&key)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            }
            let key = id();
            let request = crate::PermissionRules::Request {
                call,
                preview,
                hook,
            };
            let raised = crate::ApprovalModes::raised(
                &mut transaction,
                &self.session,
                &request,
                notes.judgment,
                stale,
            )
            .await?;
            let state = raised.state();
            sqlx::query("INSERT INTO ExecutionApprovals(OwnerKind,Id,SessionId,AgentId,ExecutionId,Epoch,CallId,Body,State,Decider,Hook) VALUES('agent',?,?,?,?,?,?,?,?,?,?)")
                .bind(&key).bind(&self.session).bind(&self.agent).bind(&self.execution).bind(self.epoch as i64).bind(&call.id).bind(encode(&body)?).bind(state).bind(raised.decider.as_ref().map(encode).transpose()?).bind(hook.map(encode).transpose()?).execute(&mut **transaction).await.map_err(database)?;
            sqlx::query("UPDATE AgentActivities SET SideEffect=?,Preview=?,ApprovalId=?,Attempt=?,State='running' WHERE AgentId=? AND ExecutionId=? AND Kind='tool' AND Id=? AND Dispatched=0 AND Result IS NULL")
                .bind(wire(effect)?).bind(preview.map(encode).transpose()?).bind(&key).bind(self.epoch as i64).bind(&self.agent).bind(&self.execution).bind(&call.id).execute(&mut **transaction).await.map_err(database)?;
            let (decider, judgment) = raised.shown();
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
                judgment,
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
            tokio::select! { _=cancel.cancelled()=>return Err(Fault::cancelled()), _=self.cancel.cancelled()=>return Err(Fault::cancelled()), _=approvals.changed()=>{}, _=tokio::time::sleep(AgentWrites::GUARD_RECHECK)=>{} }
        }
    }
}
