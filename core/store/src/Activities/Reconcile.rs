use super::*;

impl Store {
    pub async fn ReconcileWorkflowActivity(
        &self,
        Session: &str,
        Job: &str,
        Sequence: u64,
        Request: &WorkflowReconcileRequest,
    ) -> Result<WorkflowActivity> {
        ValidateDocument("WorkflowReconcileRequest", &json!(Request))
            .map_err(|Error| Fault::New("Request.Invalid", Error))?;
        ArmillaryServerPorts::Workflow::Bounded(&json!(Request.Result))?;
        if Request.Note.trim().is_empty() {
            return Err(Fault::New(
                "Workflow.ReconcileNote",
                "An investigation note is required",
            ));
        }
        let Sequence = i64::try_from(Sequence)
            .map_err(|_| Fault::New("Workflow.Cursor", "Activity cursor is out of range"))?;
        for Reference in &Request.Result.Artifacts {
            let Owned = self
                .StoredArtifact(&self.Pool, Session, &Reference.Id)
                .await?;
            if &Owned != Reference {
                return Err(Fault::New(
                    "Artifact.Mismatch",
                    "Result artifact differs from its stored identity",
                ));
            }
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Row=sqlx::query("SELECT a.* FROM WorkflowActivities a JOIN Jobs j ON j.Id=a.JobId WHERE a.Sequence=? AND j.Id=? AND j.SessionId=? AND j.ExecutionClass='Workflow' AND j.State='ReconcileRequired' AND a.Sequence IN (SELECT Sequence FROM UnresolvedToolAttempts WHERE OwnerKind='Workflow' AND OwnerId=j.Id)").bind(Sequence).bind(Job).bind(Session).fetch_optional(&mut **Transaction).await.map_err(Database)?.ok_or_else(||Fault::New("Workflow.ReconcileState","Owned activity must require reconciliation"))?;
        let Call: ToolCall = Decode(Row.get("Request"))?;
        crate::ActivityLog::ActivityScope::ValidateReceipt(&Row, &Request.Result)?;
        sqlx::query("UPDATE WorkflowActivities SET Result=?,ReconciliationNote=?,State='Completed',UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Sequence=?").bind(Encode(&Request.Result)?).bind(&Request.Note).bind(Sequence).execute(&mut **Transaction).await.map_err(Database)?;
        EventTransaction(&mut Transaction,Session,None,Some(&Call.Id),"Extension.Job.WorkflowActivity",json!({"JobId":Job,"StepPath":Row.get::<String,_>("StepPath"),"Sequence":Sequence.to_string(),"ReconciliationNote":Request.Note})).await?;
        let Unresolved:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM UnresolvedToolAttempts WHERE OwnerKind='Workflow' AND OwnerId=?)").bind(Job).fetch_one(&mut **Transaction).await.map_err(Database)?;
        if !Unresolved {
            sqlx::query("UPDATE Jobs SET State=CASE WHEN CancelRequested=1 OR EXISTS(SELECT 1 FROM Sessions WHERE Id=Jobs.SessionId AND State IN ('Closing','Closed')) THEN 'Cancelled' ELSE 'Interrupted' END,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=?").bind(Job).execute(&mut **Transaction).await.map_err(Database)?;
            crate::Jobs::StateEvent(&mut Transaction, Job).await?;
        }
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        let Row = sqlx::query("SELECT * FROM WorkflowActivities WHERE Sequence=?")
            .bind(Sequence)
            .fetch_one(&self.Pool)
            .await
            .map_err(Database)?;
        self.ActivityView(&Row).await
    }
}
