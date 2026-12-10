use super::*;

pub(crate) fn approvalRow(row: &SqliteRow) -> Result<ApprovalView> {
    let (decider, judgment) = crate::ApprovalModes::rowDecision(row)?;
    let body: Value = decode(row.get("Body"))?;
    let (call, status) = (decode(row.get("Body"))?, row.get::<String, _>("State"));
    let (preview, hook) = (storedPreview(&body)?, crate::Hooks::rowNotice(row)?);
    let request = crate::PermissionRules::Request {
        call: &call,
        preview: preview.as_ref(),
        hook: hook.as_ref(),
    };
    Ok(ApprovalView {
        suggestedRules: request.suggestion(&status),
        id: row.get("Id"),
        sessionId: row.get("SessionId"),
        runId: row.get("RunId"),
        call,
        status,
        preview,
        workflow: Some(WorkflowApprovalScope {
            jobId: row.get("JobId"),
            stepPath: row.get("StepPath"),
            attempt: row.get::<i64, _>("Attempt") as u64,
        }),
        decider,
        judgment,
        hook,
    })
}

pub(crate) async fn wakeApproval(
    transaction: &mut Transaction<'_, Sqlite>,
    row: &SqliteRow,
) -> Result<()> {
    sqlx::query("UPDATE WorkflowWaits SET State='ready' WHERE JobId=? AND StepPath=? AND Kind='approval' AND State='waiting'")
            .bind(row.get::<&str,_>("JobId")).bind(row.get::<&str,_>("StepPath")).execute(&mut **transaction).await.map_err(database)?;
    Ok(())
}
impl Store {
    pub(super) async fn workflowApproval(&self, id: &str) -> Result<ApprovalView> {
        let row = sqlx::query("SELECT * FROM WorkflowApprovals WHERE Id=?")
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
        let row=sqlx::query("SELECT a.* FROM WorkflowApprovals a JOIN Jobs j ON j.Id=a.JobId JOIN WorkflowSteps w ON w.JobId=a.JobId AND w.StepPath=a.StepPath JOIN Sessions s ON s.Id=a.SessionId WHERE a.Id=? AND a.State='pending' AND a.Consumed=0 AND j.SessionId=a.SessionId AND j.RunId=a.RunId AND j.State IN ('queued','running','waiting') AND j.CancelRequested=0 AND w.Attempt=a.Attempt AND w.State IN ('running','waiting') AND s.State IN ('active','paused','pausing') AND EXISTS(SELECT 1 FROM WorkflowWaits t WHERE t.JobId=a.JobId AND t.StepPath=a.StepPath AND t.Kind='approval' AND json_extract(t.Config,'$.approvalId')=a.Id AND t.State='waiting' AND ? BETWEEN t.CreatedMs AND t.DeadlineMs-1)").bind(id).bind(crate::Waits::nowMs()?).fetch_optional(&mut **transaction).await.map_err(database)?.ok_or_else(||Fault::new("approval.expired","Approval no longer belongs to a live workflow attempt"))?;
        let mut view = approvalRow(&row)?;
        if decision == "approve"
            && view
                .preview
                .as_ref()
                .is_some_and(|preview| Some(preview.Digest()) != previewDigest)
        {
            return Err(Fault::new(
                "approval.previewMismatch",
                "Approval must acknowledge the displayed preview digest",
            ));
        }
        view.decider = crate::ApprovalModes::manualDecider()?;
        sqlx::query(
            "UPDATE ExecutionApprovals SET Decider=?,State=? WHERE OwnerKind='workflow' AND Id=?",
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
            crate::PermissionRules::grantTransaction(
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
    let rows=sqlx::query("SELECT * FROM WorkflowApprovals WHERE Consumed=0 AND State IN ('pending','approved') AND (? IS NULL OR JobId=?) AND (? IS NULL OR StepPath=?) AND (? IS NOT NULL OR NOT EXISTS(SELECT 1 FROM Jobs j JOIN WorkflowSteps w ON w.JobId=j.Id JOIN WorkflowWaits t ON t.JobId=j.Id AND t.StepPath=w.StepPath WHERE j.Id=WorkflowApprovals.JobId AND w.StepPath=WorkflowApprovals.StepPath AND w.Attempt=WorkflowApprovals.Attempt AND j.State IN ('waiting','queued') AND j.CancelRequested=0 AND w.State='waiting' AND t.Kind='approval' AND t.State IN ('waiting','ready') AND json_extract(t.Config,'$.approvalId')=WorkflowApprovals.Id))").bind(job).bind(job).bind(path).bind(path).bind(job).fetch_all(&mut **transaction).await.map_err(database)?;
    for row in rows {
        let mut view = approvalRow(&row)?;
        sqlx::query(
            "UPDATE ExecutionApprovals SET State='expired' WHERE OwnerKind='workflow' AND Id=?",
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
        ArmillaryCore::Workflow::bounded(&body)?;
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
            let prior=sqlx::query("SELECT * FROM WorkflowApprovals WHERE JobId=? AND StepPath=? AND CallId=? AND Attempt=? AND State!='expired'")
                .bind(&self.context.workflowId).bind(&self.context.stepPath).bind(&call.id).bind(self.context.attempt as i64).fetch_optional(&mut **transaction).await.map_err(database)?;
            let mut replacedDeadline: Option<i64> = None;
            let mut stale = false;
            if let Some(row) = prior {
                let oldKey = row.get::<&str, _>("Id");
                if row.get::<&str, _>("State") != "denied"
                    && (row.get::<String, _>("Body") != encode(&body)?
                        || crate::Hooks::rowNotice(&row)?.as_ref() != hook)
                {
                    if row.get::<bool, _>("Consumed") {
                        return Err(Fault::new("approval.expired", "Approval already consumed"));
                    }
                    stale = true;
                    sqlx::query("UPDATE ExecutionApprovals SET State='expired' WHERE Id=?")
                        .bind(oldKey)
                        .execute(&mut **transaction)
                        .await
                        .map_err(database)?;
                    replacedDeadline=sqlx::query_scalar("UPDATE WorkflowWaits SET State='expired' WHERE JobId=? AND StepPath=? AND Kind='approval' AND json_extract(Config,'$.approvalId')=? RETURNING DeadlineMs")
                        .bind(&self.context.workflowId).bind(&self.context.stepPath).bind(oldKey).fetch_optional(&mut **transaction).await.map_err(database)?;
                } else {
                    match row.get::<&str, _>("State") {
                        "approved" | "denied" => {
                            let approved = row.get::<&str, _>("State") == "approved";
                            sqlx::query("UPDATE WorkflowWaits SET State='completed' WHERE JobId=? AND StepPath=? AND Kind='approval' AND State='ready' AND json_extract(Config,'$.approvalId')=?")
                            .bind(&self.context.workflowId).bind(&self.context.stepPath).bind(row.get::<&str,_>("Id")).execute(&mut **transaction).await.map_err(database)?;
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
            let request = crate::PermissionRules::Request {
                call,
                preview,
                hook,
            };
            let decider = if stale {
                None
            } else {
                crate::ApprovalModes::automaticDecider(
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
            sqlx::query("INSERT INTO ExecutionApprovals(OwnerKind,Id,SessionId,RunId,JobId,StepPath,Attempt,CallId,Body,State,Decider,Hook) VALUES('workflow',?,?,?,?,?,?,?,?,?,?,?)").bind(&key).bind(&self.context.session.sessionId).bind(&self.context.session.runId).bind(&self.context.workflowId).bind(&self.context.stepPath).bind(self.context.attempt as i64).bind(&call.id).bind(encode(&body)?).bind(state).bind(decider.as_ref().map(encode).transpose()?).bind(hook.map(encode).transpose()?).execute(&mut **transaction).await.map_err(database)?;
            sqlx::query("UPDATE WorkflowActivities SET SideEffect=?,Preview=?,ApprovalId=?,Attempt=?,State='running' WHERE JobId=? AND StepPath=? AND Kind='tool' AND Id=? AND Dispatched=0 AND Result IS NULL").bind(wire(&effect)?).bind(preview.map(encode).transpose()?).bind(&key).bind(self.context.attempt as i64).bind(&self.context.workflowId).bind(&self.context.stepPath).bind(&call.id).execute(&mut **transaction).await.map_err(database)?;
            if state == "pending" {
                let now = crate::Waits::nowMs()?;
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
                let inserted = sqlx::query("INSERT INTO WorkflowWaits(JobId,StepPath,Kind,State,Config,Input,CreatedMs,DeadlineMs) VALUES(?,?,'approval','waiting',?,'null',?,?) ON CONFLICT(JobId,StepPath) DO UPDATE SET Kind='approval',State='waiting',Config=excluded.Config,Input='null',CreatedMs=excluded.CreatedMs,DeadlineMs=excluded.DeadlineMs,WakeMs=NULL,Signal=NULL,IdempotencyKey=NULL,Payload=NULL WHERE WorkflowWaits.State IN ('completed','expired','cancelled')")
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
                judgment: None,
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
