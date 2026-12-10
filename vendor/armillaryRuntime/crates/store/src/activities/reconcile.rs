use super::*;

impl Store {
    pub async fn reconcileWorkflowActivity(
        &self,
        session: &str,
        job: &str,
        sequence: u64,
        request: &WorkflowReconcileRequest,
    ) -> Result<WorkflowActivity> {
        validate("WorkflowReconcileRequest", &json!(request))
            .map_err(|error| Fault::new("request.invalid", error))?;
        armillaryCore::workflow::bounded(&json!(request.result))?;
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
        let row=sqlx::query("SELECT a.* FROM workflowActivities a JOIN jobs j ON j.id=a.jobId WHERE a.sequence=? AND j.id=? AND j.sessionId=? AND j.kind='escapement' AND j.state='reconcileRequired' AND a.sequence IN (SELECT sequence FROM unresolvedToolAttempts WHERE ownerKind='workflow' AND ownerId=j.id)").bind(sequence).bind(job).bind(session).fetch_optional(&mut **transaction).await.map_err(database)?.ok_or_else(||Fault::new("workflow.reconcileState","Owned activity must require reconciliation"))?;
        let call: ToolCall = decode(row.get("request"))?;
        crate::activityLog::ActivityScope::validateReceipt(&row, &request.result)?;
        sqlx::query("UPDATE workflowActivities SET result=?,reconciliationNote=?,state='completed',updatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE sequence=?").bind(encode(&request.result)?).bind(&request.note).bind(sequence).execute(&mut **transaction).await.map_err(database)?;
        eventTransaction(&mut transaction,session,None,Some(&call.id),"extension.job.workflowActivity",json!({"jobId":job,"stepPath":row.get::<String,_>("stepPath"),"sequence":sequence.to_string(),"reconciliationNote":request.note})).await?;
        let unresolved:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM unresolvedToolAttempts WHERE ownerKind='workflow' AND ownerId=?)").bind(job).fetch_one(&mut **transaction).await.map_err(database)?;
        if !unresolved {
            sqlx::query("UPDATE jobs SET state=CASE WHEN cancelRequested=1 OR EXISTS(SELECT 1 FROM sessions WHERE id=jobs.sessionId AND state IN ('closing','closed')) THEN 'cancelled' ELSE 'interrupted' END,updatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=?").bind(job).execute(&mut **transaction).await.map_err(database)?;
            crate::jobs::stateEvent(&mut transaction, job).await?;
        }
        let _guard = transaction.commit().await.map_err(database)?;
        let row = sqlx::query("SELECT * FROM workflowActivities WHERE sequence=?")
            .bind(sequence)
            .fetch_one(&self.pool)
            .await
            .map_err(database)?;
        self.activityView(&row).await
    }
}
