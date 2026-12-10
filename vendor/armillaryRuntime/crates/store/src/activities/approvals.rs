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

pub(crate) async fn wakeApproval(
    transaction: &mut Transaction<'_, Sqlite>,
    row: &SqliteRow,
) -> Result<()> {
    sqlx::query("UPDATE workflowWaits SET state='ready' WHERE jobId=? AND stepPath=? AND kind='approval' AND state='waiting'")
            .bind(row.get::<&str,_>("jobId")).bind(row.get::<&str,_>("stepPath")).execute(&mut **transaction).await.map_err(database)?;
    Ok(())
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
        let row=sqlx::query("SELECT a.* FROM workflowApprovals a JOIN jobs j ON j.id=a.jobId JOIN workflowSteps w ON w.jobId=a.jobId AND w.stepPath=a.stepPath JOIN sessions s ON s.id=a.sessionId WHERE a.id=? AND a.state='pending' AND a.consumed=0 AND j.sessionId=a.sessionId AND j.runId=a.runId AND j.state IN ('queued','running','waiting') AND j.cancelRequested=0 AND w.attempt=a.attempt AND w.state IN ('running','waiting') AND s.state IN ('active','paused','pausing') AND EXISTS(SELECT 1 FROM workflowWaits t WHERE t.jobId=a.jobId AND t.stepPath=a.stepPath AND t.kind='approval' AND json_extract(t.config,'$.approvalId')=a.id AND t.state='waiting' AND ? BETWEEN t.createdMs AND t.deadlineMs-1)").bind(id).bind(crate::waits::nowMs()?).fetch_optional(&mut **transaction).await.map_err(database)?.ok_or_else(||Fault::new("approval.expired","Approval no longer belongs to a live workflow attempt"))?;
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
        view.decider = crate::approvalModes::manualDecider()?;
        sqlx::query(
            "UPDATE executionApprovals SET decider=?,state=? WHERE ownerKind='workflow' AND id=?",
        )
        .bind(view.decider.as_ref().map(encode).transpose()?)
        .bind(status)
        .bind(id)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        wakeApproval(&mut transaction, &row).await?;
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
    let rows=sqlx::query("SELECT * FROM workflowApprovals WHERE consumed=0 AND state IN ('pending','approved') AND (? IS NULL OR jobId=?) AND (? IS NULL OR stepPath=?) AND (? IS NOT NULL OR NOT EXISTS(SELECT 1 FROM jobs j JOIN workflowSteps w ON w.jobId=j.id JOIN workflowWaits t ON t.jobId=j.id AND t.stepPath=w.stepPath WHERE j.id=workflowApprovals.jobId AND w.stepPath=workflowApprovals.stepPath AND w.attempt=workflowApprovals.attempt AND j.state IN ('waiting','queued') AND j.cancelRequested=0 AND w.state='waiting' AND t.kind='approval' AND t.state IN ('waiting','ready') AND json_extract(t.config,'$.approvalId')=workflowApprovals.id))").bind(job).bind(job).bind(path).bind(path).bind(job).fetch_all(&mut **transaction).await.map_err(database)?;
    for row in rows {
        let mut view = approvalRow(&row)?;
        sqlx::query(
            "UPDATE executionApprovals SET state='expired' WHERE ownerKind='workflow' AND id=?",
        )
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
        loop {
            if cancel.is_cancelled() {
                return Err(Fault::cancelled());
            }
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
            let prior=sqlx::query("SELECT * FROM workflowApprovals WHERE jobId=? AND stepPath=? AND callId=? AND attempt=? AND state!='expired'")
                .bind(&self.context.workflowId).bind(&self.context.stepPath).bind(&call.id).bind(self.context.attempt as i64).fetch_optional(&mut **transaction).await.map_err(database)?;
            let mut replacedDeadline: Option<i64> = None;
            let mut stale = false;
            if let Some(row) = prior {
                let oldKey = row.get::<&str, _>("id");
                if row.get::<&str, _>("state") != "denied"
                    && (row.get::<String, _>("body") != encode(&body)?
                        || crate::hooks::rowNotice(&row)?.as_ref() != hook)
                {
                    if row.get::<bool, _>("consumed") {
                        return Err(Fault::new("approval.expired", "Approval already consumed"));
                    }
                    stale = true;
                    sqlx::query("UPDATE executionApprovals SET state='expired' WHERE id=?")
                        .bind(oldKey)
                        .execute(&mut **transaction)
                        .await
                        .map_err(database)?;
                    replacedDeadline=sqlx::query_scalar("UPDATE workflowWaits SET state='expired' WHERE jobId=? AND stepPath=? AND kind='approval' AND json_extract(config,'$.approvalId')=? RETURNING deadlineMs")
                        .bind(&self.context.workflowId).bind(&self.context.stepPath).bind(oldKey).fetch_optional(&mut **transaction).await.map_err(database)?;
                } else {
                    match row.get::<&str, _>("state") {
                        "approved" | "denied" => {
                            let approved = row.get::<&str, _>("state") == "approved";
                            sqlx::query("UPDATE workflowWaits SET state='completed' WHERE jobId=? AND stepPath=? AND kind='approval' AND state='ready' AND json_extract(config,'$.approvalId')=?")
                            .bind(&self.context.workflowId).bind(&self.context.stepPath).bind(row.get::<&str,_>("id")).execute(&mut **transaction).await.map_err(database)?;
                            transaction.commit().await.map_err(database)?;
                            return Ok(approved);
                        }
                        "pending" => {
                            return Err(Fault::new(
                                "workflow.waiting",
                                "Workflow is awaiting approval",
                            ));
                        }
                        _ => return Err(Fault::new("approval.expired", "This approval is closed")),
                    }
                }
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
                crate::approvalModes::automaticDecider(
                    &mut transaction,
                    &self.context.session.sessionId,
                    &request,
                )
                .await?
            };
            let state = if decider.is_some() {
                "approved"
            } else {
                "pending"
            };
            sqlx::query("INSERT INTO executionApprovals(ownerKind,id,sessionId,runId,jobId,stepPath,attempt,callId,body,state,decider,hook) VALUES('workflow',?,?,?,?,?,?,?,?,?,?,?)").bind(&key).bind(&self.context.session.sessionId).bind(&self.context.session.runId).bind(&self.context.workflowId).bind(&self.context.stepPath).bind(self.context.attempt as i64).bind(&call.id).bind(encode(&body)?).bind(state).bind(decider.as_ref().map(encode).transpose()?).bind(hook.map(encode).transpose()?).execute(&mut **transaction).await.map_err(database)?;
            sqlx::query("UPDATE workflowActivities SET sideEffect=?,preview=?,approvalId=?,attempt=?,state='running' WHERE jobId=? AND stepPath=? AND kind='tool' AND id=? AND dispatched=0 AND result IS NULL").bind(wire(&effect)?).bind(preview.map(encode).transpose()?).bind(&key).bind(self.context.attempt as i64).bind(&self.context.workflowId).bind(&self.context.stepPath).bind(&call.id).execute(&mut **transaction).await.map_err(database)?;
            if state == "pending" {
                let now = crate::waits::nowMs()?;
                let remaining = self
                    .context
                    .deadline
                    .saturating_duration_since(tokio::time::Instant::now());
                let deadline =
                    now.saturating_add(i64::try_from(remaining.as_millis()).map_err(database)?);
                let deadline = replacedDeadline.map_or(deadline, |old| old.min(deadline));
                if deadline <= now {
                    return Err(Fault::new(
                        "budget.timeout",
                        "Original approval deadline expired",
                    ));
                }
                let inserted = sqlx::query("INSERT INTO workflowWaits(jobId,stepPath,kind,state,config,input,createdMs,deadlineMs) VALUES(?,?,'approval','waiting',?,'null',?,?) ON CONFLICT(jobId,stepPath) DO UPDATE SET kind='approval',state='waiting',config=excluded.config,input='null',createdMs=excluded.createdMs,deadlineMs=excluded.deadlineMs,wakeMs=NULL,signal=NULL,idempotencyKey=NULL,payload=NULL WHERE workflowWaits.state IN ('completed','expired','cancelled')")
                .bind(&self.context.workflowId).bind(&self.context.stepPath).bind(encode(&json!({"approvalId":key}))?).bind(now).bind(deadline).execute(&mut **transaction).await.map_err(database)?.rows_affected();
                if inserted != 1 {
                    return Err(Fault::new(
                        "approval.pending",
                        "Step already has a durable wait",
                    ));
                }
            }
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
            if state == "approved" {
                return Ok(true);
            }
            return Err(Fault::new(
                "workflow.waiting",
                "Workflow is awaiting approval",
            ));
        }
    }
}
