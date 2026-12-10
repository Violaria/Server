//! Atomic acceptance is independent of eventual execution. Output has its own bounded cursor.
use super::*;
use armillaryCore::SessionContext;

pub(super) fn summary(row: &SqliteRow) -> Result<JobSummary> {
    Ok(JobSummary {
        id: row.get("id"),
        sessionId: row.get("sessionId"),
        runId: row.get("runId"),
        callId: row.get("callId"),
        kind: row.get("kind"),
        state: decode(&encode(&row.get::<String, _>("state"))?)?,
        createdAt: row.get("createdAt"),
        updatedAt: row.get("updatedAt"),
        outputCursor: row.get::<i64, _>("outputCursor").to_string(),
        outputTruncated: row.get::<i64, _>("outputTruncated") != 0,
        cancelRequested: row.get::<i64, _>("cancelRequested") != 0,
        admission: row
            .get::<Option<String>, _>("admission")
            .map(|encoded| decode(&encoded))
            .transpose()?,
    })
}
fn view(row: &SqliteRow) -> Result<JobView> {
    Ok(JobView {
        workflowSteps: None,
        workflowWaits: None,
        workflowIterations: None,
        workflowBudget: None,
        summary: summary(row)?,
        preview: decode(row.get("preview"))?,
        outcome: row
            .get::<Option<String>, _>("outcome")
            .map(|encoded| decode(&encoded))
            .transpose()?,
        error: row
            .get::<Option<String>, _>("error")
            .map(|encoded| decode(&encoded))
            .transpose()?,
        note: row.get("note"),
    })
}
fn receipt(call: &ToolCall, id: &str, preview: &JobToolPreview) -> ToolResult {
    ToolResult {
        skill: None,
        callId: call.id.clone(),
        name: call.name.clone(),
        content: json!({"jobId":id,"accepted":true}),
        isError: false,
        artifacts: vec![],
        receipt: Some(
            JobSubmissionReceipt {
                jobId: id.into(),
                preview: ToolPreview::Job(preview.clone()),
            }
            .into(),
        ),
    }
}
pub(crate) async fn stateEvent(
    transaction: &mut Transaction<'_, Sqlite>,
    id: &str,
) -> Result<JobView> {
    let row = sqlx::query("SELECT * FROM jobs WHERE id=?")
        .bind(id)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
    let job = view(&row)?;
    eventTransaction(
        transaction,
        &job.summary.sessionId,
        Some(&job.summary.runId),
        Some(&job.summary.callId),
        "extension.job.state",
        json!(job.summary),
    )
    .await?;
    Ok(job)
}
impl Store {
    pub async fn acceptJob(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        preview: &JobToolPreview,
        maxActive: u64,
    ) -> Result<(JobView, ToolResult, bool)> {
        armillaryCore::validatePreview(&ToolPreview::Job(preview.clone()))?;
        if encode(preview)?.len() > crate::limits::JOB_PLAN_BYTES {
            return Err(Fault::new(
                "job.planLimit",
                format!(
                    "Job plan exceeds {}",
                    armillaryCore::limits::byteSize(crate::limits::JOB_PLAN_BYTES)
                ),
            ));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        if let Some(row) = sqlx::query("SELECT * FROM jobs WHERE runId=? AND callId=?")
            .bind(&context.runId)
            .bind(&call.id)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
        {
            let job = view(&row)?;
            if job.summary.sessionId != context.sessionId || job.preview != *preview {
                return Err(Fault::new(
                    "job.conflict",
                    "A different job was accepted for this call",
                ));
            }
            let result = receipt(call, &job.summary.id, preview);
            saveResultTransaction(
                &mut transaction,
                &context.sessionId,
                &context.runId,
                &result,
            )
            .await?;
            transaction.commit().await.map_err(database)?;
            return Ok((job, result, false));
        }
        let state: Option<String> = sqlx::query_scalar("SELECT s.state FROM sessions s JOIN runs r ON r.sessionId=s.id WHERE s.id=? AND r.id=? AND r.state IN ('running','awaitingPermission')")
            .bind(&context.sessionId).bind(&context.runId).fetch_optional(&mut **transaction).await.map_err(database)?;
        if state.as_deref() != Some("active") {
            return Err(Fault::new(
                "job.ownerInactive",
                "Job submission requires an active Session and Run",
            ));
        }
        let active:i64 = sqlx::query_scalar("SELECT COUNT(*) FROM jobs WHERE sessionId=? AND state IN ('queued','running','waiting','reconcileRequired')").bind(&context.sessionId).fetch_one(&mut **transaction).await.map_err(database)?;
        if active as u64 >= maxActive {
            return Err(Fault::new("job.capacity", "Session job capacity reached"));
        }
        let id = id();
        sqlx::query("INSERT INTO jobs(id,sessionId,runId,callId,kind,state,preview) VALUES(?,?,?,?,?,'queued',?)")
            .bind(&id).bind(&context.sessionId).bind(&context.runId).bind(&call.id).bind(&preview.job.kind).bind(encode(preview)?).execute(&mut **transaction).await.map_err(database)?;
        crate::workflowBudgets::admit(&mut transaction, &id, &preview.job).await?;
        let result = receipt(call, &id, preview);
        saveResultTransaction(
            &mut transaction,
            &context.sessionId,
            &context.runId,
            &result,
        )
        .await?;
        let job = stateEvent(&mut transaction, &id).await?;
        transaction.commit().await.map_err(database)?;
        Ok((job, result, true))
    }
    pub async fn job(&self, session: &str, id: &str) -> Result<JobView> {
        let row = sqlx::query("SELECT * FROM jobs WHERE sessionId=? AND id=?")
            .bind(session)
            .bind(id)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)?
            .ok_or_else(|| {
                Fault::new(
                    "job.notFound",
                    "Job is absent or belongs to another Session",
                )
            })?;
        let mut job = view(&row)?;
        if job.summary.kind == "escapement" {
            job.workflowSteps = Some(self.workflowSteps(session, id).await?);
            job.workflowWaits = Some(self.workflowWaits(session, id).await?);
            job.workflowIterations = Some(self.workflowIterations(session, id).await?);
            job.workflowBudget = self.workflowBudget(session, id).await?;
        }
        Ok(job)
    }
    pub async fn jobs(&self, session: &str, before: Option<u64>) -> Result<JobList> {
        self.session(session).await?;
        let bound = beforeBound(before);
        let mut rows = sqlx::query(
            "SELECT * FROM jobs WHERE sessionId=? AND ordinal<? ORDER BY ordinal DESC LIMIT ?",
        )
        .bind(session)
        .bind(bound)
        .bind(crate::limits::HISTORY_PAGE as i64 + 1)
        .fetch_all(&self.pool)
        .await
        .map_err(database)?;
        let more = rows.len() > crate::limits::HISTORY_PAGE;
        rows.truncate(crate::limits::HISTORY_PAGE);
        Ok(JobList {
            nextCursor: if more {
                rows.last()
                    .map(|rows| rows.get::<i64, _>("ordinal").to_string())
            } else {
                None
            },
            items: rows.iter().map(summary).collect::<Result<_>>()?,
        })
    }
    pub async fn startJob(&self, session: &str, id: &str) -> Result<bool> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let updated=sqlx::query("UPDATE jobs SET state='running',updatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=? AND sessionId=? AND state='queued' AND cancelRequested=0 AND EXISTS(SELECT 1 FROM sessions WHERE id=jobs.sessionId AND state='active') AND EXISTS(SELECT 1 FROM runs WHERE id=jobs.runId AND (state IN ('running','awaitingPermission','completed') OR (jobs.kind='escapement' AND state='interrupted')))")
            .bind(id).bind(session).execute(&mut **transaction).await.map_err(database)?.rows_affected()>0;
        if updated {
            stateEvent(&mut transaction, id).await?;
        }
        transaction.commit().await.map_err(database)?;
        Ok(updated)
    }
    /// The Principal that owns a Session; None for Sessions of the embedded Host.
    pub async fn sessionPrincipal(&self, session: &str) -> Result<Option<String>> {
        sqlx::query_scalar("SELECT principalId FROM sessions WHERE id=?")
            .bind(session)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)?
            .ok_or_else(|| Fault::new("session.notFound", "Session does not exist"))
    }
    /// Records why a queued Job waits. Only a changed reason is written and
    /// published; a Job that left `queued` keeps no reason.
    pub async fn setJobAdmission(
        &self,
        session: &str,
        id: &str,
        admission: Option<&JobAdmission>,
    ) -> Result<bool> {
        if let Some(reason) = admission {
            validateAdmission(reason)?;
        }
        let encoded = admission.map(encode).transpose()?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let updated = sqlx::query("UPDATE jobs SET admission=? WHERE id=? AND sessionId=? AND state='queued' AND admission IS NOT ?")
            .bind(&encoded)
            .bind(id)
            .bind(session)
            .bind(&encoded)
            .execute(&mut **transaction)
            .await
            .map_err(database)?
            .rows_affected()
            > 0;
        if updated {
            stateEvent(&mut transaction, id).await?;
        }
        transaction.commit().await.map_err(database)?;
        Ok(updated)
    }
    pub async fn finishJob(
        &self,
        session: &str,
        id: &str,
        state: JobState,
        outcome: Option<&JobOutcome>,
        error: Option<&Fault>,
    ) -> Result<JobView> {
        if !matches!(
            state,
            JobState::Completed
                | JobState::Failed
                | JobState::Cancelled
                | JobState::Interrupted
                | JobState::ReconcileRequired
        ) {
            return Err(Fault::new("job.state", "Expected terminal execution state"));
        }
        if let Some(result) = outcome {
            validateOutcome(result)?;
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let mut state = state;
        let workflow: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM jobs WHERE id=? AND sessionId=? AND kind='escapement')",
        )
        .bind(id)
        .bind(session)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        if workflow {
            // Closing ownership is durable before the supervisor can deliver its
            // in-memory cancellation token. A step may observe that close first.
            // Classify that exact race from durable intent, keeping unknown effects
            // subject to the reconciliation check below.
            if state == JobState::Failed
                && error.is_some_and(|error| error.code == "workflow.ownerInactive")
            {
                let cancelled:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM jobs j JOIN sessions s ON s.id=j.sessionId JOIN runs r ON r.id=j.runId WHERE j.id=? AND (j.cancelRequested=1 OR s.state IN ('closing','closed') OR r.state='cancelled'))")
                    .bind(id).fetch_one(&mut **transaction).await.map_err(database)?;
                if cancelled {
                    state = JobState::Cancelled;
                }
            }
            if error.is_some_and(|error| {
                matches!(
                    error.code.as_str(),
                    "workflow.timeout" | "workflow.stepTimeout" | "workflow.waitTimeout"
                )
            }) {
                sqlx::query("UPDATE workflowWaits SET state='expired' WHERE jobId=? AND state IN ('waiting','ready')").bind(id).execute(&mut **transaction).await.map_err(database)?;
            }
            activities::expireApprovals(&mut transaction, Some(id), None).await?;
            let unresolved:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM workflowActivities WHERE jobId=? AND dispatched=1 AND sideEffect!='none' AND result IS NULL)").bind(id).fetch_one(&mut **transaction).await.map_err(database)?;
            if unresolved {
                state = JobState::ReconcileRequired;
            } else if state == JobState::ReconcileRequired {
                state = JobState::Interrupted;
            }
        }
        let updated=sqlx::query("UPDATE jobs SET state=?,outcome=?,error=?,outputTruncated=CASE WHEN ? THEN 1 ELSE outputTruncated END,updatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE sessionId=? AND id=? AND state IN ('queued','running','waiting')")
            .bind(wire(&state)?).bind(outcome.map(encode).transpose()?).bind(error.map(|error|encode(&error.errorInfo(id))).transpose()?).bind(error.is_some()).bind(session).bind(id).execute(&mut **transaction).await.map_err(database)?.rows_affected()>0;
        if updated {
            sqlx::query("UPDATE workflowWaits SET state='cancelled' WHERE jobId=? AND state IN ('waiting','ready') AND EXISTS(SELECT 1 FROM jobs WHERE id=? AND (cancelRequested=1 OR state IN ('completed','cancelled')))").bind(id).bind(id).execute(&mut **transaction).await.map_err(database)?;
            sqlx::query("UPDATE workflowSteps SET state='interrupted',updatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE jobId=? AND state='waiting' AND EXISTS(SELECT 1 FROM jobs WHERE id=? AND (cancelRequested=1 OR (state='failed' AND EXISTS(SELECT 1 FROM workflowWaits WHERE jobId=jobs.id AND state='expired'))))").bind(id).bind(id).execute(&mut **transaction).await.map_err(database)?;
            stateEvent(&mut transaction, id).await?;
        }
        let _guard = transaction.commit().await.map_err(database)?;
        self.job(session, id).await
    }
    pub async fn requestJobCancel(&self, session: &str, id: &str) -> Result<JobView> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let updated=sqlx::query("UPDATE jobs SET cancelRequested=1,state=CASE WHEN state IN ('queued','waiting') THEN 'cancelled' ELSE state END,updatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE sessionId=? AND id=? AND (state IN ('queued','running','waiting') OR (state='reconcileRequired' AND EXISTS(SELECT 1 FROM jobBindings WHERE jobId=jobs.id))) AND cancelRequested=0")
            .bind(session).bind(id).execute(&mut **transaction).await.map_err(database)?.rows_affected()>0;
        if updated {
            activities::expireApprovals(&mut transaction, Some(id), None).await?;
            sqlx::query("UPDATE workflowWaits SET state='cancelled' WHERE jobId=? AND state IN ('waiting','ready') AND EXISTS(SELECT 1 FROM jobs WHERE id=? AND (cancelRequested=1 OR state IN ('completed','cancelled')))").bind(id).bind(id).execute(&mut **transaction).await.map_err(database)?;
            sqlx::query("UPDATE workflowSteps SET state='interrupted',updatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE jobId=? AND state='waiting' AND EXISTS(SELECT 1 FROM jobs WHERE id=? AND (cancelRequested=1 OR (state='failed' AND EXISTS(SELECT 1 FROM workflowWaits WHERE jobId=jobs.id AND state='expired'))))").bind(id).bind(id).execute(&mut **transaction).await.map_err(database)?;
            stateEvent(&mut transaction, id).await?;
        }
        let _guard = transaction.commit().await.map_err(database)?;
        self.job(session, id).await
    }
    pub async fn activeJobs(
        &self,
        session: Option<&str>,
        run: Option<&str>,
    ) -> Result<Vec<JobSummary>> {
        let rows=sqlx::query("SELECT * FROM jobs WHERE state IN ('queued','running','waiting') AND (? IS NULL OR sessionId=?) AND (? IS NULL OR runId=?) ORDER BY ordinal")
            .bind(session).bind(session).bind(run).bind(run).fetch_all(&self.pool).await.map_err(database)?;
        rows.iter().map(summary).collect()
    }
    pub async fn appendJobOutput(
        &self,
        session: &str,
        id: &str,
        stream: &str,
        text: &str,
        truncated: bool,
    ) -> Result<()> {
        if !["stdout", "stderr"].contains(&stream) {
            return Err(Fault::new("job.outputStream", "Unknown output stream"));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let row = sqlx::query("SELECT * FROM jobs WHERE sessionId=? AND id=?")
            .bind(session)
            .bind(id)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
            .ok_or_else(|| Fault::new("job.notFound", "Job is absent"))?;
        if row.get::<String, _>("state") != "running" {
            return Err(Fault::new(
                "job.notRunning",
                "Output requires a running job",
            ));
        }
        let mut sequence = row.get::<i64, _>("outputCursor");
        let mut used = row.get::<i64, _>("outputBytes") as usize;
        let wasTruncated = row.get::<i64, _>("outputTruncated") != 0;
        let mut clipped = truncated || wasTruncated;
        let mut rest = text;
        while !rest.is_empty() && sequence < 256 && used < 393216 {
            let mut end = rest.len().min(4096).min(393216 - used);
            while end > 0 && !rest.is_char_boundary(end) {
                end -= 1;
            }
            if end == 0 {
                break;
            }
            let chunk = &rest[..end];
            sequence += 1;
            used += end;
            sqlx::query("INSERT INTO jobOutput(jobId,sequence,stream,text) VALUES(?,?,?,?)")
                .bind(id)
                .bind(sequence)
                .bind(stream)
                .bind(chunk)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            rest = &rest[end..];
        }
        clipped |= !rest.is_empty();
        if sequence != row.get::<i64, _>("outputCursor") || clipped != wasTruncated {
            sqlx::query("UPDATE jobs SET outputCursor=?,outputBytes=?,outputTruncated=?,updatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=?")
                .bind(sequence).bind(used as i64).bind(clipped).bind(id).execute(&mut **transaction).await.map_err(database)?;
            eventTransaction(
                &mut transaction,
                session,
                Some(row.get("runId")),
                None,
                "extension.job.output",
                json!({"jobId":id,"cursor":sequence.to_string(),"truncated":clipped}),
            )
            .await?;
        }
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    pub async fn jobOutput(&self, session: &str, id: &str, after: u64) -> Result<JobOutputPage> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let row = sqlx::query("SELECT * FROM jobs WHERE sessionId=? AND id=?")
            .bind(session)
            .bind(id)
            .fetch_optional(&mut *transaction)
            .await
            .map_err(database)?
            .ok_or_else(|| {
                Fault::new(
                    "job.notFound",
                    "Job is absent or belongs to another Session",
                )
            })?;
        let cursor = row.get::<i64, _>("outputCursor") as u64;
        if after > cursor {
            return Err(Fault::new(
                "job.outputCursor",
                "Output cursor is ahead of this job",
            ));
        }
        let rows = sqlx::query(
            "SELECT * FROM jobOutput WHERE jobId=? AND sequence>? ORDER BY sequence LIMIT 128",
        )
        .bind(id)
        .bind(after as i64)
        .fetch_all(&mut *transaction)
        .await
        .map_err(database)?;
        let mut entries = Vec::new();
        let mut size = 0;
        let mut next = after;
        for row in rows {
            let chunk = JobOutputChunk {
                sequence: row.get::<i64, _>("sequence").to_string(),
                stream: row.get("stream"),
                text: row.get("text"),
            };
            let bytes = encode(&chunk)?.len();
            if size + bytes > 65536 {
                break;
            }
            size += bytes;
            next = chunk.sequence.parse().map_err(database)?;
            entries.push(chunk);
        }
        transaction.commit().await.map_err(database)?;
        Ok(JobOutputPage {
            jobId: id.into(),
            entries,
            nextCursor: next.to_string(),
            hasMore: next < cursor,
            complete: !matches!(
                row.get::<String, _>("state").as_str(),
                "queued" | "running" | "waiting" | "reconcileRequired" | "interrupted"
            ),
            truncated: row.get::<i64, _>("outputTruncated") != 0,
        })
    }
    pub async fn reconcileJob(
        &self,
        session: &str,
        id: &str,
        request: &JobReconcileRequest,
    ) -> Result<JobView> {
        validate("JobReconcileRequest", &json!(request))
            .map_err(|error| Fault::new("request.invalid", error))?;
        validateOutcome(&request.outcome)?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let state = if request.outcome.isError {
            "failed"
        } else {
            "completed"
        };
        let updated=sqlx::query("UPDATE jobs SET state=?,outcome=?,error=NULL,note=?,updatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE sessionId=? AND id=? AND state='reconcileRequired' AND kind!='escapement'")
            .bind(state).bind(encode(&request.outcome)?).bind(&request.note).bind(session).bind(id).execute(&mut **transaction).await.map_err(database)?.rows_affected()>0;
        if !updated {
            return Err(Fault::new(
                "job.reconcileState",
                "Job must require reconciliation",
            ));
        }
        let job = stateEvent(&mut transaction, id).await?;
        transaction.commit().await.map_err(database)?;
        Ok(job)
    }
    pub async fn recoverJobs(&self) -> Result<()> {
        for summary in self.activeJobs(None, None).await? {
            if summary.state == JobState::Waiting {
                // Closing ownership is committed before cancellation is drained.
                // A process exit between those writes must not strand a parked Job.
                let owner = self.session(&summary.sessionId).await?;
                let parent = self.run(&summary.runId).await?;
                if summary.cancelRequested
                    || matches!(owner.state, SessionState::Closing | SessionState::Closed)
                    || matches!(parent.state, RunState::Failed | RunState::Cancelled)
                {
                    self.requestJobCancel(&summary.sessionId, &summary.id)
                        .await?;
                }
                continue;
            }
            let job = self.job(&summary.sessionId, &summary.id).await?;
            let state = if summary.state == JobState::Running
                && job.preview.job.sideEffect == SideEffect::Reconcile
            {
                JobState::ReconcileRequired
            } else {
                JobState::Interrupted
            };
            self.finishJob(
                &summary.sessionId,
                &summary.id,
                state,
                None,
                Some(&Fault::new(
                    "job.interrupted",
                    "Host stopped before this job finished",
                )),
            )
            .await?;
        }
        Ok(())
    }
    pub async fn settleSession(&self, id: &str) -> Result<()> {
        let state = self.session(id).await?.state;
        if !matches!(state, SessionState::Closing | SessionState::Pausing) {
            return Ok(());
        }
        let active:i64=sqlx::query_scalar("SELECT COUNT(*) FROM runs WHERE sessionId=? AND state IN ('queued','running','awaitingPermission')").bind(id).fetch_one(&self.pool).await.map_err(database)?;
        if active == 0
            && (state == SessionState::Pausing
                || (self.activeJobs(Some(id), None).await?.is_empty()
                    && !sqlx::query_scalar::<_, bool>("SELECT EXISTS(SELECT 1 FROM agentExecutions WHERE sessionId=? AND state IN ('queued','running','waitingApproval','paused'))")
                        .bind(id).fetch_one(&self.pool).await.map_err(database)?))
        {
            self.setSessionState(
                id,
                if state == SessionState::Pausing {
                    SessionState::Paused
                } else {
                    SessionState::Closed
                },
            )
            .await?;
        }
        Ok(())
    }
}
fn validateOutcome(outcome: &JobOutcome) -> Result<()> {
    validate("JobOutcome", &json!(outcome)).map_err(|error| Fault::new("job.outcome", error))?;
    if encode(outcome)?.len() > crate::limits::JOB_OUTCOME_BYTES {
        return Err(Fault::new(
            "job.outcomeLimit",
            format!(
                "Job outcome exceeds {}; use artifacts",
                armillaryCore::limits::byteSize(crate::limits::JOB_OUTCOME_BYTES)
            ),
        ));
    }
    Ok(())
}
fn validateAdmission(admission: &JobAdmission) -> Result<()> {
    validate("JobAdmission", &json!(admission))
        .map_err(|error| Fault::new("job.admission", error))?;
    if admission.holderJobId.is_some() != (admission.holder == Some(JobAdmissionHolder::Job)) {
        return Err(Fault::new(
            "job.admission",
            "A holding Job is named only for a Job of the same Session",
        ));
    }
    Ok(())
}
