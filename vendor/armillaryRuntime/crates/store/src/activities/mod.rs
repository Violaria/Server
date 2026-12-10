//! Node-local activity and conversation, separate from the owning Session Run.
use super::*;
use armillaryCore::{AgentJournal, AgentState, ModelOutput, workflow::NodeContext};
pub(crate) mod approvals;
mod journal;
mod model;
mod reconcile;
pub(super) use approvals::{approvalRow, expireApprovals};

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
            crate::privateMemory::register(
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
        let owner: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM workflowSteps w JOIN jobs j ON j.id=w.jobId WHERE j.id=? AND j.sessionId=? AND j.kind='escapement' AND w.stepPath=?)").bind(job).bind(session).bind(path).fetch_one(&self.pool).await.map_err(database)?;
        if !owner {
            return Err(Fault::new(
                "workflow.notFound",
                "Workflow step is absent or belongs to another Session",
            ));
        }
        let rows = sqlx::query("SELECT * FROM workflowActivities WHERE jobId=? AND stepPath=? AND sequence>? ORDER BY sequence LIMIT 9").bind(job).bind(path).bind(after).fetch_all(&self.pool).await.map_err(database)?;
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
        if let Some(id) = row.get::<Option<String>, _>("approvalId") {
            view.approval = Some(self.workflowApproval(&id).await?);
        }
        Ok(view)
    }
}
fn activity(row: &SqliteRow) -> Result<WorkflowActivity> {
    Ok(WorkflowActivity {
        sequence: row.get::<i64, _>("sequence").to_string(),
        id: row.get("id"),
        stepPath: row.get("stepPath"),
        attempt: row.get::<i64, _>("attempt") as u64,
        kind: decode(&encode(&row.get::<String, _>("kind"))?)?,
        state: decode(&encode(&row.get::<String, _>("state"))?)?,
        request: decode(row.get("request"))?,
        result: row
            .get::<Option<String>, _>("result")
            .map(|encoded| decode(&encoded))
            .transpose()?,
        reservedTokens: (row.get::<String, _>("kind") == "model")
            .then(|| row.get::<i64, _>("reservedTokens") as u64),
        outputTokens: row
            .get::<Option<i64>, _>("outputTokens")
            .map(|value| value as u64),
        startedAt: row.get("startedAt"),
        updatedAt: row.get("updatedAt"),
        sideEffect: (row.get::<String, _>("kind") == "tool")
            .then(|| decode(&encode(&row.get::<String, _>("sideEffect"))?))
            .transpose()?,
        preview: row
            .get::<Option<String>, _>("preview")
            .map(|value| decode(&value))
            .transpose()?,
        approval: None,
        reconciliationRequired: (row.get::<String, _>("state") == "interrupted"
            && row.get::<String, _>("sideEffect") != "none"
            && row.get::<i64, _>("dispatched") == 1
            && row.get::<Option<String>, _>("result").is_none())
        .then_some(true),
        reconciliationNote: row.get("reconciliationNote"),
    })
}
async fn transcript(pool: &SqlitePool, job: &str, path: &str) -> Result<Vec<Message>> {
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT body FROM workflowMessages WHERE jobId=? AND stepPath=? ORDER BY ordinal",
    )
    .bind(job)
    .bind(path)
    .fetch_all(pool)
    .await
    .map_err(database)?;
    rows.iter().map(|encoded| decode(encoded)).collect()
}
impl StepJournal {
    pub fn gatewayAuthority(&self) -> armillaryCore::gateway::ledger::DispatchAuthority {
        armillaryCore::gateway::ledger::DispatchAuthority {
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

    fn scope(&self) -> crate::activityLog::ActivityScope<'_> {
        crate::activityLog::ActivityScope::Workflow {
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
        let state:Option<String> = sqlx::query_scalar("SELECT s.state FROM sessions s JOIN jobs j ON j.sessionId=s.id JOIN workflowSteps w ON w.jobId=j.id WHERE s.id=? AND j.id=? AND j.state='running' AND j.cancelRequested=0 AND w.stepPath=? AND w.attempt=? AND w.state='running'")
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
        crate::native::validateTransaction(transaction, &self.context.session.sessionId, message)
            .await?;
        armillaryProtocol::validate("Message", &json!(message))
            .map_err(|error| Fault::new("workflow.message", error))?;
        let body = encode(message)?;
        if let Some(saved) = sqlx::query_scalar::<_, String>(
            "SELECT body FROM workflowMessages WHERE jobId=? AND stepPath=? AND id=?",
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
        let used:i64=sqlx::query_scalar("SELECT coalesce(sum(length(CAST(body AS BLOB))),0) FROM workflowMessages WHERE jobId=? AND stepPath=?").bind(&self.context.workflowId).bind(&self.context.stepPath).fetch_one(&mut **transaction).await.map_err(database)?;
        if used as usize + body.len() > crate::limits::AGENT_TRANSCRIPT_BYTES {
            return Err(Fault::new(
                "workflow.transcriptLimit",
                format!(
                    "Agent transcript exceeds {}",
                    armillaryCore::limits::byteSize(crate::limits::AGENT_TRANSCRIPT_BYTES)
                ),
            ));
        }
        sqlx::query("INSERT INTO workflowMessages(jobId,stepPath,id,body) VALUES(?,?,?,?)")
            .bind(&self.context.workflowId)
            .bind(&self.context.stepPath)
            .bind(&message.id)
            .bind(body)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        let session = &self.context.session;
        crate::privateMemory::message(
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
        let sequence:i64=sqlx::query_scalar("SELECT sequence FROM workflowActivities WHERE jobId=? AND stepPath=? AND kind=? AND id=?").bind(&self.context.workflowId).bind(&self.context.stepPath).bind(kind).bind(id).fetch_one(&mut **transaction).await.map_err(database)?;
        eventTransaction(transaction,&self.context.session.sessionId,None,None,"extension.job.workflowActivity",json!({"jobId":self.context.workflowId,"stepPath":self.context.stepPath,"sequence":sequence.to_string()})).await?;
        Ok(())
    }
}
