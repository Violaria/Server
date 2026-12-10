use super::*;

impl Store {
    pub async fn reconcileWorkflowActivity(
        &self,
        session: &str,
        job: &str,
        sequence: u64,
        request: &WorkflowReconcileRequest,
    ) -> Result<WorkflowActivity> {
        ValidateDocument("WorkflowReconcileRequest", &json!(request))
            .map_err(|error| Fault::new("request.invalid", error))?;
        ArmillaryCore::Workflow::bounded(&json!(request.result))?;
        if request.note.trim().is_empty() {
            return Err(Fault::new(
                "workflow.reconcileNote",
                "An investigation note is required",
            ));
        }
        let sequence = i64::try_from(sequence)
            .map_err(|_| Fault::new("workflow.cursor", "Activity cursor is out of range"))?;
        for reference in &request.result.artifacts {
            let owned = self
                .storedArtifact(&self.pool, session, &reference.id)
                .await?;
            if &owned != reference {
                return Err(Fault::new(
                    "artifact.mismatch",
                    "Result artifact differs from its stored identity",
                ));
            }
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let row=sqlx::query("SELECT a.* FROM WorkflowActivities a JOIN Jobs j ON j.Id=a.JobId WHERE a.Sequence=? AND j.Id=? AND j.SessionId=? AND j.ExecutionClass='Workflow' AND j.State='reconcileRequired' AND a.Sequence IN (SELECT Sequence FROM UnresolvedToolAttempts WHERE OwnerKind='workflow' AND OwnerId=j.Id)").bind(sequence).bind(job).bind(session).fetch_optional(&mut **transaction).await.map_err(database)?.ok_or_else(||Fault::new("workflow.reconcileState","Owned activity must require reconciliation"))?;
        let call: ToolCall = decode(row.get("Request"))?;
        crate::ActivityLog::ActivityScope::validateReceipt(&row, &request.result)?;
        sqlx::query("UPDATE WorkflowActivities SET Result=?,ReconciliationNote=?,State='completed',UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Sequence=?").bind(encode(&request.result)?).bind(&request.note).bind(sequence).execute(&mut **transaction).await.map_err(database)?;
        eventTransaction(&mut transaction,session,None,Some(&call.id),"extension.job.workflowActivity",json!({"jobId":job,"stepPath":row.get::<String,_>("StepPath"),"sequence":sequence.to_string(),"reconciliationNote":request.note})).await?;
        let unresolved:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM UnresolvedToolAttempts WHERE OwnerKind='workflow' AND OwnerId=?)").bind(job).fetch_one(&mut **transaction).await.map_err(database)?;
        if !unresolved {
            sqlx::query("UPDATE Jobs SET State=CASE WHEN CancelRequested=1 OR EXISTS(SELECT 1 FROM Sessions WHERE Id=Jobs.SessionId AND State IN ('closing','closed')) THEN 'cancelled' ELSE 'interrupted' END,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=?").bind(job).execute(&mut **transaction).await.map_err(database)?;
            crate::Jobs::stateEvent(&mut transaction, job).await?;
        }
        let _guard = transaction.commit().await.map_err(database)?;
        let row = sqlx::query("SELECT * FROM WorkflowActivities WHERE Sequence=?")
            .bind(sequence)
            .fetch_one(&self.pool)
            .await
            .map_err(database)?;
        self.activityView(&row).await
    }
}
