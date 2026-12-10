//! Node-local activity and conversation, separate from the owning Session Run.
use super::*;
use ArmillaryCore::{AgentJournal, AgentState, ModelOutput, Workflow::NodeContext};
pub(crate) mod Approvals;
mod StepWrites;
mod Model;
mod Reconcile;
pub(super) use Approvals::{approvalRow, expireApprovals};

pub struct StepJournal {
    store: Store,
    context: NodeContext,
    modelRequest: Value,
}
impl Store {
    pub async fn workflowJournal(
        &self,
        context: NodeContext,
        input: Option<&str>,
        modelRequest: Value,
    ) -> Result<Arc<StepJournal>> {
        let journal = Arc::new(StepJournal {
            store: self.clone(),
            context,
            modelRequest,
        });
        journal.ready().await?;
        {
            let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
            journal.guard(&mut transaction).await?;
            let session = &journal.context.session;
            crate::PrivateMemory::register(
                &mut transaction,
                &session.snapshot,
                &session.sessionId,
                &session.runId,
            )
            .await?;
            transaction.commit().await.map_err(database)?;
        }
        if let Some(input) = input {
            let message = Message {
                native: None,
                skill: None,
                source: None,
                id: "input".into(),
                role: "user".into(),
                blocks: vec![ContentBlock {
                    kind: "text".into(),
                    text: Some(input.into()),
                    toolCall: None,
                    toolResult: None,
                    artifact: None,
                    nativeTool: None,
                }],
            };
            journal.appendMessage(&message).await?;
        }
        Ok(journal)
    }
    pub async fn workflowActivities(
        &self,
        session: &str,
        job: &str,
        path: &str,
        after: u64,
    ) -> Result<WorkflowActivityPage> {
        let after = i64::try_from(after)
            .map_err(|_| Fault::new("workflow.cursor", "Activity cursor is out of range"))?;
        let owner: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM WorkflowSteps w JOIN Jobs j ON j.Id=w.JobId WHERE j.Id=? AND j.SessionId=? AND j.ExecutionClass='Workflow' AND w.StepPath=?)").bind(job).bind(session).bind(path).fetch_one(&self.pool).await.map_err(database)?;
        if !owner {
            return Err(Fault::new(
                "workflow.notFound",
                "Workflow step is absent or belongs to another Session",
            ));
        }
        let rows = sqlx::query("SELECT * FROM WorkflowActivities WHERE JobId=? AND StepPath=? AND Sequence>? ORDER BY Sequence LIMIT 9").bind(job).bind(path).bind(after).fetch_all(&self.pool).await.map_err(database)?;
        let mut items = Vec::new();
        for row in rows.iter().take(8) {
            items.push(self.activityView(row).await?);
        }
        let cursor = pageCursor(items.last().map(|value| value.sequence.clone()), after);
        Ok(WorkflowActivityPage {
            items,
            nextCursor: cursor,
            complete: rows.len() <= 8,
        })
    }
    pub async fn workflowTranscript(
        &self,
        session: &str,
        job: &str,
        path: &str,
    ) -> Result<Vec<Message>> {
        self.workflowActivities(session, job, path, 0).await?;
        transcript(&self.pool, job, path).await
    }
    async fn activityView(&self, row: &SqliteRow) -> Result<WorkflowActivity> {
        let mut view = activity(row)?;
        if let Some(id) = row.get::<Option<String>, _>("ApprovalId") {
            view.approval = Some(self.workflowApproval(&id).await?);
        }
        Ok(view)
    }
}
fn activity(row: &SqliteRow) -> Result<WorkflowActivity> {
    Ok(WorkflowActivity {
        sequence: row.get::<i64, _>("Sequence").to_string(),
        id: row.get("Id"),
        stepPath: row.get("StepPath"),
        attempt: row.get::<i64, _>("Attempt") as u64,
        kind: decode(&encode(&row.get::<String, _>("Kind"))?)?,
        state: decode(&encode(&row.get::<String, _>("State"))?)?,
        request: decode(row.get("Request"))?,
        result: row
            .get::<Option<String>, _>("Result")
            .map(|encoded| decode(&encoded))
            .transpose()?,
        reservedTokens: (row.get::<String, _>("Kind") == "model")
            .then(|| row.get::<i64, _>("ReservedTokens") as u64),
        outputTokens: row
            .get::<Option<i64>, _>("OutputTokens")
            .map(|value| value as u64),
        startedAt: row.get("StartedAt"),
        updatedAt: row.get("UpdatedAt"),
        sideEffect: (row.get::<String, _>("Kind") == "tool")
            .then(|| decode(&encode(&row.get::<String, _>("SideEffect"))?))
            .transpose()?,
        preview: row
            .get::<Option<String>, _>("Preview")
            .map(|value| decode(&value))
            .transpose()?,
        approval: None,
        reconciliationRequired: (row.get::<String, _>("State") == "interrupted"
            && row.get::<String, _>("SideEffect") != "none"
            && row.get::<i64, _>("Dispatched") == 1
            && row.get::<Option<String>, _>("Result").is_none())
        .then_some(true),
        reconciliationNote: row.get("ReconciliationNote"),
    })
}
async fn transcript(pool: &SqlitePool, job: &str, path: &str) -> Result<Vec<Message>> {
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT Body FROM WorkflowMessages WHERE JobId=? AND StepPath=? ORDER BY Ordinal",
    )
    .bind(job)
    .bind(path)
    .fetch_all(pool)
    .await
    .map_err(database)?;
    rows.iter().map(|encoded| decode(encoded)).collect()
}
impl StepJournal {
    pub fn gatewayAuthority(&self) -> ArmillaryCore::Gateway::Ledger::DispatchAuthority {
        ArmillaryCore::Gateway::Ledger::DispatchAuthority {
            owner: GatewayCallOwner::Workflow(GatewayWorkflowOwner {
                kind: "workflow".into(),
                sessionId: self.context.session.sessionId.clone(),
                jobId: self.context.workflowId.clone(),
                stepId: self.context.stepPath.clone(),
            }),
            fence: Some(GatewayExecutionFence {
                kind: "workflow".into(),
                epoch: self.context.attempt,
            }),
        }
    }

    fn scope(&self) -> crate::ActivityLog::ActivityScope<'_> {
        crate::ActivityLog::ActivityScope::Workflow {
            job: &self.context.workflowId,
            path: &self.context.stepPath,
        }
    }
    async fn ready(&self) -> Result<()> {
        // Readiness is a function of the Session state and the Job record.
        let mut session = self
            .store
            .subscribe(Topic::Session(self.context.session.sessionId.clone()))
            .await?;
        let mut jobs = self.store.subscribe(Topic::Jobs).await?;
        loop {
            if self.context.session.control.cancel.is_cancelled() {
                return Err(Fault::cancelled());
            }
            if self
                .store
                .workflowReady(&self.context.session.sessionId, &self.context.workflowId)
                .await?
            {
                return Ok(());
            }
            tokio::select! {_=session.changed()=>{},_=jobs.changed()=>{},_=self.context.session.control.cancel.cancelled()=>return Err(Fault::cancelled())}
        }
    }
    async fn guard(&self, transaction: &mut Transaction<'_, Sqlite>) -> Result<()> {
        if self.context.session.control.cancel.is_cancelled() {
            return Err(Fault::cancelled());
        }
        let state:Option<String> = sqlx::query_scalar("SELECT s.State FROM Sessions s JOIN Jobs j ON j.SessionId=s.Id JOIN WorkflowSteps w ON w.JobId=j.Id WHERE s.Id=? AND j.Id=? AND j.State='running' AND j.CancelRequested=0 AND w.StepPath=? AND w.Attempt=? AND w.State='running'")
            .bind(&self.context.session.sessionId).bind(&self.context.workflowId).bind(&self.context.stepPath).bind(self.context.attempt as i64).fetch_optional(&mut **transaction).await.map_err(database)?;
        match state.as_deref() {
            Some("active") => Ok(()),
            Some("paused" | "pausing") => Err(Fault::new("workflow.paused", "Session is paused")),
            _ => Err(Fault::new(
                "workflow.ownerInactive",
                "Workflow step cannot dispatch",
            )),
        }
    }
    async fn recordMessage(
        &self,
        transaction: &mut Transaction<'_, Sqlite>,
        message: &Message,
    ) -> Result<()> {
        crate::Native::validateTransaction(transaction, &self.context.session.sessionId, message)
            .await?;
        ArmillaryProtocol::ValidateDocument("Message", &json!(message))
            .map_err(|error| Fault::new("workflow.message", error))?;
        let body = encode(message)?;
        if let Some(saved) = sqlx::query_scalar::<_, String>(
            "SELECT Body FROM WorkflowMessages WHERE JobId=? AND StepPath=? AND Id=?",
        )
        .bind(&self.context.workflowId)
        .bind(&self.context.stepPath)
        .bind(&message.id)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?
        {
            if saved == body {
                return Ok(());
            }
            return Err(Fault::new(
                "workflow.messageConflict",
                "Agent message identity changed",
            ));
        }
        let used:i64=sqlx::query_scalar("SELECT coalesce(sum(length(CAST(Body AS BLOB))),0) FROM WorkflowMessages WHERE JobId=? AND StepPath=?").bind(&self.context.workflowId).bind(&self.context.stepPath).fetch_one(&mut **transaction).await.map_err(database)?;
        if used as usize + body.len() > crate::Limits::AGENT_TRANSCRIPT_BYTES {
            return Err(Fault::new(
                "workflow.transcriptLimit",
                format!(
                    "Agent transcript exceeds {}",
                    ArmillaryCore::Limits::byteSize(crate::Limits::AGENT_TRANSCRIPT_BYTES)
                ),
            ));
        }
        sqlx::query("INSERT INTO WorkflowMessages(JobId,StepPath,Id,Body) VALUES(?,?,?,?)")
            .bind(&self.context.workflowId)
            .bind(&self.context.stepPath)
            .bind(&message.id)
            .bind(body)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        let session = &self.context.session;
        crate::PrivateMemory::message(
            transaction,
            &session.snapshot,
            &session.workspaceId,
            &session.sessionId,
            &session.runId,
            message,
        )
        .await?;
        Ok(())
    }
    async fn notice(
        &self,
        transaction: &mut Transaction<'_, Sqlite>,
        kind: &str,
        id: &str,
    ) -> Result<()> {
        let sequence:i64=sqlx::query_scalar("SELECT Sequence FROM WorkflowActivities WHERE JobId=? AND StepPath=? AND Kind=? AND Id=?").bind(&self.context.workflowId).bind(&self.context.stepPath).bind(kind).bind(id).fetch_one(&mut **transaction).await.map_err(database)?;
        eventTransaction(transaction,&self.context.session.sessionId,None,None,"extension.job.workflowActivity",json!({"jobId":self.context.workflowId,"stepPath":self.context.stepPath,"sequence":sequence.to_string()})).await?;
        Ok(())
    }
}
