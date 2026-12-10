//! Atomic acceptance is independent of eventual execution. Output has its own bounded cursor.
use super::*;
use ArmillaryCore::{ExecutionClass, SessionContext};

pub(super) fn summary(row: &SqliteRow) -> Result<JobSummary> {
    Ok(JobSummary {
        id: row.get("Id"),
        sessionId: row.get("SessionId"),
        runId: row.get("RunId"),
        callId: row.get("CallId"),
        kind: row.get("Kind"),
        state: decode(&encode(&row.get::<String, _>("State"))?)?,
        createdAt: row.get("CreatedAt"),
        updatedAt: row.get("UpdatedAt"),
        outputCursor: row.get::<i64, _>("OutputCursor").to_string(),
        outputTruncated: row.get::<i64, _>("OutputTruncated") != 0,
        cancelRequested: row.get::<i64, _>("CancelRequested") != 0,
        admission: row
            .get::<Option<String>, _>("Admission")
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
        preview: decode(row.get("Preview"))?,
        outcome: row
            .get::<Option<String>, _>("Outcome")
            .map(|encoded| decode(&encoded))
            .transpose()?,
        error: row
            .get::<Option<String>, _>("Error")
            .map(|encoded| decode(&encoded))
            .transpose()?,
        note: row.get("Note"),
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
    let row = sqlx::query("SELECT * FROM Jobs WHERE Id=?")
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
        self.AcceptRegisteredJob(
            context, call, preview, maxActive, ExecutionClass::ForLegacyKind(&preview.job.kind),
        ).await
    }
    pub async fn JobClass(&self, Session: &str, Job: &str) -> Result<ExecutionClass> {
        let Name: String = sqlx::query_scalar("SELECT ExecutionClass FROM Jobs WHERE SessionId=? AND Id=?")
            .bind(Session).bind(Job).fetch_optional(&self.pool).await.map_err(database)?
            .ok_or_else(|| Fault::new("job.notFound", "Job is absent or belongs to another Session"))?;
        ExecutionClass::FromStored(&Name)
    }
    pub async fn AcceptRegisteredJob(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        preview: &JobToolPreview,
        maxActive: u64,
        Class: ExecutionClass,
    ) -> Result<(JobView, ToolResult, bool)> {
        ArmillaryCore::validatePreview(&ToolPreview::Job(preview.clone()))?;
        if encode(preview)?.len() > crate::Limits::JOB_PLAN_BYTES {
            return Err(Fault::new(
                "job.planLimit",
                format!(
                    "Job plan exceeds {}",
                    ArmillaryCore::Limits::byteSize(crate::Limits::JOB_PLAN_BYTES)
                ),
            ));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        if let Some(row) = sqlx::query("SELECT * FROM Jobs WHERE RunId=? AND CallId=?")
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
        let state: Option<String> = sqlx::query_scalar("SELECT s.State FROM Sessions s JOIN Runs r ON r.SessionId=s.Id WHERE s.Id=? AND r.Id=? AND r.State IN ('running','awaitingPermission')")
            .bind(&context.sessionId).bind(&context.runId).fetch_optional(&mut **transaction).await.map_err(database)?;
        if state.as_deref() != Some("active") {
            return Err(Fault::new(
                "job.ownerInactive",
                "Job submission requires an active Session and Run",
            ));
        }
        let active:i64 = sqlx::query_scalar("SELECT COUNT(*) FROM Jobs WHERE SessionId=? AND State IN ('queued','running','waiting','reconcileRequired')").bind(&context.sessionId).fetch_one(&mut **transaction).await.map_err(database)?;
        if active as u64 >= maxActive {
            return Err(Fault::new("job.capacity", "Session job capacity reached"));
        }
        let id = id();
        sqlx::query("INSERT INTO Jobs(Id,SessionId,RunId,CallId,Kind,ExecutionClass,State,Preview) VALUES(?,?,?,?,?,?,'queued',?)")
            .bind(&id).bind(&context.sessionId).bind(&context.runId).bind(&call.id).bind(&preview.job.kind).bind(Class.StoredName()).bind(encode(preview)?).execute(&mut **transaction).await.map_err(database)?;
        if Class == ExecutionClass::Workflow {
            crate::WorkflowBudgets::admit(&mut transaction, &id, &preview.job).await?;
        }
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
        let row = sqlx::query("SELECT * FROM Jobs WHERE SessionId=? AND Id=?")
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
        if ExecutionClass::FromStored(row.get("ExecutionClass"))? == ExecutionClass::Workflow {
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
            "SELECT * FROM Jobs WHERE SessionId=? AND Ordinal<? ORDER BY Ordinal DESC LIMIT ?",
        )
        .bind(session)
        .bind(bound)
        .bind(crate::Limits::HISTORY_PAGE as i64 + 1)
        .fetch_all(&self.pool)
        .await
        .map_err(database)?;
        let more = rows.len() > crate::Limits::HISTORY_PAGE;
        rows.truncate(crate::Limits::HISTORY_PAGE);
        Ok(JobList {
            nextCursor: if more {
                rows.last()
                    .map(|rows| rows.get::<i64, _>("Ordinal").to_string())
            } else {
                None
            },
            items: rows.iter().map(summary).collect::<Result<_>>()?,
        })
    }
    pub async fn jobPermitOwners(
        &self,
    ) -> Result<Vec<(String, String, Option<String>, Option<i64>)>> {
        sqlx::query_as("SELECT j.SessionId,j.Id,p.ResourceGroup,p.Capacity FROM JobExecutionPermits p JOIN Jobs j ON j.Id=p.JobId ORDER BY j.Ordinal")
            .fetch_all(&self.pool).await.map_err(database)
    }
    pub async fn holdsJobPermit(&self, job: &str) -> Result<bool> {
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM JobExecutionPermits WHERE JobId=?)")
            .bind(job)
            .fetch_one(&self.pool)
            .await
            .map_err(database)
    }
    pub async fn startJob(&self, session: &str, id: &str) -> Result<bool> {
        self.startJobWithPermit(session, id, None).await
    }
    pub async fn startJobWithPermit(
        &self,
        session: &str,
        id: &str,
        resource: Option<(&str, u64)>,
    ) -> Result<bool> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let updated=sqlx::query("UPDATE Jobs SET State='running',UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=? AND SessionId=? AND State='queued' AND CancelRequested=0 AND EXISTS(SELECT 1 FROM Sessions WHERE Id=Jobs.SessionId AND State='active') AND EXISTS(SELECT 1 FROM Runs WHERE Id=Jobs.RunId AND (State IN ('running','awaitingPermission','completed') OR (Jobs.ExecutionClass='Workflow' AND State='interrupted')))")
            .bind(id).bind(session).execute(&mut **transaction).await.map_err(database)?.rows_affected()>0;
        if updated {
            sqlx::query(
                "INSERT INTO JobExecutionPermits(JobId,ResourceGroup,Capacity) VALUES(?,?,?)",
            )
            .bind(id)
            .bind(resource.map(|r| r.0))
            .bind(resource.map(|r| r.1 as i64))
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
            stateEvent(&mut transaction, id).await?;
        }
        transaction.commit().await.map_err(database)?;
        Ok(updated)
    }
    /// The Principal that owns a Session; None for Sessions of the embedded Host.
    pub async fn sessionPrincipal(&self, session: &str) -> Result<Option<String>> {
        sqlx::query_scalar("SELECT PrincipalId FROM Sessions WHERE Id=?")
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
        let updated = sqlx::query("UPDATE Jobs SET Admission=? WHERE Id=? AND SessionId=? AND State='queued' AND Admission IS NOT ?")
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
            "SELECT EXISTS(SELECT 1 FROM Jobs WHERE Id=? AND SessionId=? AND ExecutionClass='Workflow')",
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
                let cancelled:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Jobs j JOIN Sessions s ON s.Id=j.SessionId JOIN Runs r ON r.Id=j.RunId WHERE j.Id=? AND (j.CancelRequested=1 OR s.State IN ('closing','closed') OR r.State='cancelled'))")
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
                sqlx::query("UPDATE WorkflowWaits SET State='expired' WHERE JobId=? AND State IN ('waiting','ready')").bind(id).execute(&mut **transaction).await.map_err(database)?;
            }
            Activities::expireApprovals(&mut transaction, Some(id), None).await?;
            let unresolved:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM UnresolvedToolAttempts WHERE OwnerKind='workflow' AND OwnerId=?)").bind(id).fetch_one(&mut **transaction).await.map_err(database)?;
            if unresolved {
                state = JobState::ReconcileRequired;
            } else if state == JobState::ReconcileRequired {
                state = JobState::Interrupted;
            }
        }
        let updated=sqlx::query("UPDATE Jobs SET State=?,Outcome=?,Error=?,OutputTruncated=CASE WHEN ? THEN 1 ELSE OutputTruncated END,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE SessionId=? AND Id=? AND State IN ('queued','running','waiting')")
            .bind(wire(&state)?).bind(outcome.map(encode).transpose()?).bind(error.map(|error|encode(&error.errorInfo(id))).transpose()?).bind(error.is_some()).bind(session).bind(id).execute(&mut **transaction).await.map_err(database)?.rows_affected()>0;
        if updated {
            sqlx::query("UPDATE WorkflowWaits SET State='cancelled' WHERE JobId=? AND State IN ('waiting','ready') AND EXISTS(SELECT 1 FROM Jobs WHERE Id=? AND (CancelRequested=1 OR State IN ('completed','cancelled')))").bind(id).bind(id).execute(&mut **transaction).await.map_err(database)?;
            sqlx::query("UPDATE WorkflowSteps SET State='interrupted',UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE JobId=? AND State='waiting' AND EXISTS(SELECT 1 FROM Jobs WHERE Id=? AND (CancelRequested=1 OR (State='failed' AND EXISTS(SELECT 1 FROM WorkflowWaits WHERE JobId=Jobs.Id AND State='expired'))))").bind(id).bind(id).execute(&mut **transaction).await.map_err(database)?;
            stateEvent(&mut transaction, id).await?;
        }
        let _guard = transaction.commit().await.map_err(database)?;
        self.job(session, id).await
    }
    pub async fn requestJobCancel(&self, session: &str, id: &str) -> Result<JobView> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let updated=sqlx::query("UPDATE Jobs SET CancelRequested=1,State=CASE WHEN State IN ('queued','waiting') THEN 'cancelled' ELSE State END,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE SessionId=? AND Id=? AND (State IN ('queued','running','waiting') OR (State='reconcileRequired' AND EXISTS(SELECT 1 FROM JobBindings WHERE JobId=Jobs.Id))) AND CancelRequested=0")
            .bind(session).bind(id).execute(&mut **transaction).await.map_err(database)?.rows_affected()>0;
        if updated {
            Activities::expireApprovals(&mut transaction, Some(id), None).await?;
            sqlx::query("UPDATE WorkflowWaits SET State='cancelled' WHERE JobId=? AND State IN ('waiting','ready') AND EXISTS(SELECT 1 FROM Jobs WHERE Id=? AND (CancelRequested=1 OR State IN ('completed','cancelled')))").bind(id).bind(id).execute(&mut **transaction).await.map_err(database)?;
            sqlx::query("UPDATE WorkflowSteps SET State='interrupted',UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE JobId=? AND State='waiting' AND EXISTS(SELECT 1 FROM Jobs WHERE Id=? AND (CancelRequested=1 OR (State='failed' AND EXISTS(SELECT 1 FROM WorkflowWaits WHERE JobId=Jobs.Id AND State='expired'))))").bind(id).bind(id).execute(&mut **transaction).await.map_err(database)?;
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
        let rows=sqlx::query("SELECT * FROM Jobs WHERE State IN ('queued','running','waiting') AND (? IS NULL OR SessionId=?) AND (? IS NULL OR RunId=?) ORDER BY Ordinal")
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
        let row = sqlx::query("SELECT * FROM Jobs WHERE SessionId=? AND Id=?")
            .bind(session)
            .bind(id)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
            .ok_or_else(|| Fault::new("job.notFound", "Job is absent"))?;
        if row.get::<String, _>("State") != "running" {
            return Err(Fault::new(
                "job.notRunning",
                "Output requires a running job",
            ));
        }
        let mut sequence = row.get::<i64, _>("OutputCursor");
        let mut used = row.get::<i64, _>("OutputBytes") as usize;
        let wasTruncated = row.get::<i64, _>("OutputTruncated") != 0;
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
            sqlx::query("INSERT INTO JobOutput(JobId,Sequence,Stream,Text) VALUES(?,?,?,?)")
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
        if sequence != row.get::<i64, _>("OutputCursor") || clipped != wasTruncated {
            sqlx::query("UPDATE Jobs SET OutputCursor=?,OutputBytes=?,OutputTruncated=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=?")
                .bind(sequence).bind(used as i64).bind(clipped).bind(id).execute(&mut **transaction).await.map_err(database)?;
            eventTransaction(
                &mut transaction,
                session,
                Some(row.get("RunId")),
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
        let row = sqlx::query("SELECT * FROM Jobs WHERE SessionId=? AND Id=?")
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
        let cursor = row.get::<i64, _>("OutputCursor") as u64;
        if after > cursor {
            return Err(Fault::new(
                "job.outputCursor",
                "Output cursor is ahead of this job",
            ));
        }
        let rows = sqlx::query(
            "SELECT * FROM JobOutput WHERE JobId=? AND Sequence>? ORDER BY Sequence LIMIT 128",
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
                sequence: row.get::<i64, _>("Sequence").to_string(),
                stream: row.get("Stream"),
                text: row.get("Text"),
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
                row.get::<String, _>("State").as_str(),
                "queued" | "running" | "waiting" | "reconcileRequired" | "interrupted"
            ),
            truncated: row.get::<i64, _>("OutputTruncated") != 0,
        })
    }
    pub async fn reconcileJob(
        &self,
        session: &str,
        id: &str,
        request: &JobReconcileRequest,
    ) -> Result<JobView> {
        ValidateDocument("JobReconcileRequest", &json!(request))
            .map_err(|error| Fault::new("request.invalid", error))?;
        validateOutcome(&request.outcome)?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let state = if request.outcome.isError {
            "failed"
        } else {
            "completed"
        };
        let updated=sqlx::query("UPDATE Jobs SET State=?,Outcome=?,Error=NULL,Note=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE SessionId=? AND Id=? AND State='reconcileRequired' AND ExecutionClass!='Workflow'")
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
        let active:i64=sqlx::query_scalar("SELECT COUNT(*) FROM Runs WHERE SessionId=? AND State IN ('queued','running','awaitingPermission')").bind(id).fetch_one(&self.pool).await.map_err(database)?;
        if active == 0
            && (state == SessionState::Pausing
                || (self.activeJobs(Some(id), None).await?.is_empty()
                    && !sqlx::query_scalar::<_, bool>("SELECT EXISTS(SELECT 1 FROM AgentExecutions WHERE SessionId=? AND State IN ('queued','running','waitingApproval','paused'))")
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
    ValidateDocument("JobOutcome", &json!(outcome)).map_err(|error| Fault::new("job.outcome", error))?;
    if encode(outcome)?.len() > crate::Limits::JOB_OUTCOME_BYTES {
        return Err(Fault::new(
            "job.outcomeLimit",
            format!(
                "Job outcome exceeds {}; use artifacts",
                ArmillaryCore::Limits::byteSize(crate::Limits::JOB_OUTCOME_BYTES)
            ),
        ));
    }
    Ok(())
}
fn validateAdmission(admission: &JobAdmission) -> Result<()> {
    ValidateDocument("JobAdmission", &json!(admission))
        .map_err(|error| Fault::new("job.admission", error))?;
    if admission.holderJobId.is_some() != (admission.holder == Some(JobAdmissionHolder::Job)) {
        return Err(Fault::new(
            "job.admission",
            "A holding Job is named only for a Job of the same Session",
        ));
    }
    Ok(())
}
