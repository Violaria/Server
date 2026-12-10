use super::*;

pub(crate) fn approvalRow(row: &SqliteRow) -> Result<ApprovalView> {
    let decider = crate::approvalModes::rowDecider(row)?;
    let body: Value = decode(row.get("body"))?;
    let (call, status) = (decode(row.get("body"))?, row.get::<String, _>("state"));
    let (preview, hook) = (storedPreview(&body)?, crate::hooks::rowNotice(row)?);
    let request = crate::permissionRules::Request {
        call: &call,
        preview: preview.as_ref(),
        hook: hook.as_ref(),
    };
    Ok(ApprovalView {
        suggestedRules: request.suggestion(&status),
        id: row.get("id"),
        sessionId: row.get("sessionId"),
        runId: row.get("runId"),
        call,
        status,
        preview,
        workflow: Some(WorkflowApprovalScope {
            jobId: row.get("jobId"),
            stepPath: row.get("stepPath"),
            attempt: row.get::<i64, _>("attempt") as u64,
        }),
        decider,
        hook,
    })
}

impl Store {
    pub(super) async fn workflowApproval(&self, id: &str) -> Result<ApprovalView> {
        let row = sqlx::query("SELECT * FROM workflowApprovals WHERE id=?")
            .bind(id)
            .fetch_one(&self.pool)
            .await
            .map_err(database)?;
        approvalRow(&row)
    }
    pub(crate) async fn decideWorkflowApproval(
        &self,
        id: &str,
        decision: &str,
        previewDigest: Option<&str>,
        grant: Option<&RuleGrant<'_>>,
    ) -> Result<ApprovalView> {
        if !["approve", "deny"].contains(&decision) {
            return Err(Fault::new("approval.decision", "Expected approve or deny"));
        }
        let status = if decision == "approve" {
            "approved"
        } else {
            "denied"
        };
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let row=sqlx::query("SELECT a.* FROM workflowApprovals a JOIN jobs j ON j.id=a.jobId JOIN workflowSteps w ON w.jobId=a.jobId AND w.stepPath=a.stepPath JOIN sessions s ON s.id=a.sessionId WHERE a.id=? AND a.state='pending' AND a.consumed=0 AND j.sessionId=a.sessionId AND j.runId=a.runId AND j.state='running' AND j.cancelRequested=0 AND w.attempt=a.attempt AND w.state='running' AND s.state IN ('active','paused','pausing')").bind(id).fetch_optional(&mut **transaction).await.map_err(database)?.ok_or_else(||Fault::new("approval.expired","Approval no longer belongs to a live workflow attempt"))?;
        let mut view = approvalRow(&row)?;
        if decision == "approve"
            && view
                .preview
                .as_ref()
                .is_some_and(|preview| Some(preview.digest()) != previewDigest)
        {
            return Err(Fault::new(
                "approval.previewMismatch",
                "Approval must acknowledge the displayed preview digest",
            ));
        }
        sqlx::query("UPDATE workflowApprovals SET state=? WHERE id=?")
            .bind(status)
            .bind(id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        view.status = status.into();
        let suggestion = view.suggestedRules.take();
        eventTransaction(
            &mut transaction,
            &view.sessionId,
            None,
            Some(&view.call.id),
            "approval.decided",
            json!(view),
        )
        .await?;
        if let Some(grant) = grant.filter(|_| decision == "approve") {
            crate::permissionRules::grantTransaction(
                &mut transaction,
                &view.sessionId,
                suggestion,
                grant,
            )
            .await?;
        }
        transaction.commit().await.map_err(database)?;
        Ok(view)
    }
}

pub(crate) async fn expireApprovals(
    transaction: &mut Transaction<'_, Sqlite>,
    job: Option<&str>,
    path: Option<&str>,
) -> Result<()> {
    let rows=sqlx::query("SELECT * FROM workflowApprovals WHERE consumed=0 AND state IN ('pending','approved') AND (? IS NULL OR jobId=?) AND (? IS NULL OR stepPath=?)").bind(job).bind(job).bind(path).bind(path).fetch_all(&mut **transaction).await.map_err(database)?;
    for row in rows {
        let mut view = approvalRow(&row)?;
        sqlx::query("UPDATE workflowApprovals SET state='expired' WHERE id=?")
            .bind(&view.id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        view.status = "expired".into();
        view.suggestedRules = None;
        eventTransaction(
            transaction,
            &view.sessionId,
            None,
            Some(&view.call.id),
            "approval.decided",
            json!(view),
        )
        .await?;
    }
    Ok(())
}

impl StepJournal {
    pub(super) async fn requestApproval(
        &self,
        call: &ToolCall,
        preview: Option<&ToolPreview>,
        attributes: &ToolAttributes,
        hook: Option<&HookNotice>,
        cancel: &CancellationToken,
    ) -> Result<bool> {
        let body = preparedBody(call, preview)?;
        armillaryCore::workflow::bounded(&body)?;
        let effect = self
            .context
            .session
            .snapshot
            .toolDefinitions
            .iter()
            .find(|definition| definition.name == call.name)
            .ok_or_else(|| Fault::new("workflow.tool", "Tool is not pinned"))?
            .sideEffect
            .clone();
        if effect != SideEffect::None && preview.is_none() {
            return Err(Fault::new(
                "workflow.preview",
                "Effect tool requires a preview",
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
                if error.code == "workflow.paused" {
                    continue;
                }
                return Err(error);
            }
            self.ensureCall(&mut transaction, call, attributes.capture)
                .await?;
            if let Some(row)=sqlx::query("SELECT * FROM workflowApprovals WHERE jobId=? AND stepPath=? AND callId=? AND attempt=?").bind(&self.context.workflowId).bind(&self.context.stepPath).bind(&call.id).bind(self.context.attempt as i64).fetch_optional(&mut **transaction).await.map_err(database)? {
                if row.get::<String,_>("body")!=encode(&body)? {return Err(Fault::new("approval.previewMismatch","A prepared call changed within the same attempt"));}
                break row.get::<String,_>("id");
            }
            let key = id();
            let request = crate::permissionRules::Request {
                call,
                preview,
                hook,
            };
            let decider = crate::approvalModes::automaticDecider(
                &mut transaction,
                &self.context.session.sessionId,
                &request,
            )
            .await?;
            let state = if decider.is_some() {
                "approved"
            } else {
                "pending"
            };
            sqlx::query("INSERT INTO workflowApprovals(id,sessionId,runId,jobId,stepPath,attempt,callId,body,state,decider,hook) VALUES(?,?,?,?,?,?,?,?,?,?,?)").bind(&key).bind(&self.context.session.sessionId).bind(&self.context.session.runId).bind(&self.context.workflowId).bind(&self.context.stepPath).bind(self.context.attempt as i64).bind(&call.id).bind(encode(&body)?).bind(state).bind(decider.as_ref().map(encode).transpose()?).bind(hook.map(encode).transpose()?).execute(&mut **transaction).await.map_err(database)?;
            sqlx::query("UPDATE workflowActivities SET sideEffect=?,preview=?,approvalId=?,attempt=?,state='running' WHERE jobId=? AND stepPath=? AND kind='tool' AND id=? AND dispatched=0 AND result IS NULL").bind(wire(&effect)?).bind(preview.map(encode).transpose()?).bind(&key).bind(self.context.attempt as i64).bind(&self.context.workflowId).bind(&self.context.stepPath).bind(&call.id).execute(&mut **transaction).await.map_err(database)?;
            let view = ApprovalView {
                id: key.clone(),
                sessionId: self.context.session.sessionId.clone(),
                runId: self.context.session.runId.clone(),
                call: call.clone(),
                status: state.into(),
                preview: preview.cloned(),
                workflow: Some(WorkflowApprovalScope {
                    jobId: self.context.workflowId.clone(),
                    stepPath: self.context.stepPath.clone(),
                    attempt: self.context.attempt,
                }),
                decider,
                hook: hook.cloned(),
                suggestedRules: request.suggestion(state),
            };
            eventTransaction(
                &mut transaction,
                &view.sessionId,
                None,
                Some(&call.id),
                "approval.requested",
                json!(view),
            )
            .await?;
            self.notice(&mut transaction, "tool", &call.id).await?;
            transaction.commit().await.map_err(database)?;
            break key;
        };
        let mut approvals = self.store.subscribe(Topic::Approvals).await?;
        loop {
            match self.store.workflowApproval(&key).await?.status.as_str() {
                "approved" => return Ok(true),
                "denied" => return Ok(false),
                "pending" => {}
                _ => return Err(Fault::new("approval.expired", "Workflow approval expired")),
            }
            tokio::select! {_=cancel.cancelled()=>return Err(Fault::cancelled()),_=approvals.changed()=>{}}
        }
    }
}
