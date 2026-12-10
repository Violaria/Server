//! Explicit retries of a direct workflow submission reuse its accepted Job receipt.
//! They never create a second Job or implicitly resume the first Job's effects.
use super::*;

fn known(row: &SqliteRow, call: &ToolCall) -> Result<Option<ToolResult>> {
    let mut intent: Value = decode(row.get("intent"))?;
    intent
        .as_object_mut()
        .ok_or_else(|| database("Invalid call intent"))?
        .remove("preview");
    if intent != json!(call) {
        return Err(Fault::new(
            "tool.callConflict",
            "Saved call has different arguments",
        ));
    }
    row.get::<Option<String>, _>("result")
        .map(|encoded| decode(&encoded))
        .transpose()
}
impl StoreJournal {
    pub(crate) async fn savedSubmissionOrCall(
        &self,
        call: &ToolCall,
    ) -> Result<Option<ToolResult>> {
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        if let Some(row) =
            sqlx::query("SELECT intent,result,effect FROM calls WHERE runId=? AND callId=?")
                .bind(&self.runId)
                .bind(&call.id)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?
        {
            return known(&row, call);
        }
        if call.id != armillaryCore::engine::WORKFLOW_SUBMISSION {
            return Ok(None);
        }
        let body: String =
            sqlx::query_scalar("SELECT request FROM runs WHERE id=? AND sessionId=?")
                .bind(&self.runId)
                .bind(&self.sessionId)
                .fetch_one(&mut **transaction)
                .await
                .map_err(database)?;
        let request: RunRequest = decode(&body)?;
        if request.workflow.is_none() {
            return Ok(None);
        }
        let mut parent = request.attemptOf.clone();
        for _ in 0..256 {
            let Some(key) = parent else {
                return Ok(None);
            };
            let body: String =
                sqlx::query_scalar("SELECT request FROM runs WHERE id=? AND sessionId=?")
                    .bind(&key)
                    .bind(&self.sessionId)
                    .fetch_one(&mut **transaction)
                    .await
                    .map_err(database)?;
            let prior: RunRequest = decode(&body)?;
            if prior.workflow != request.workflow {
                return Err(Fault::new(
                    "workflow.attemptSelector",
                    "Workflow retry selector differs from its ancestor",
                ));
            }
            let row = sqlx::query(
                "SELECT intent,result,effect,capture,dispatchRunId FROM calls WHERE runId=? AND callId=?",
            )
            .bind(&key)
            .bind(&call.id)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
            if let Some(row) = row {
                let Some(result) = known(&row, call)? else {
                    return Err(Fault::new(
                        "tool.pendingEffect",
                        "Prior submission has an unresolved intent",
                    ));
                };
                if result.isError {
                    if row.get::<Option<String>, _>("dispatchRunId").is_some()
                        || row.get::<String, _>("effect") != "none"
                    {
                        return Err(Fault::new(
                            "tool.pendingEffect",
                            "A failed dispatched submission requires investigation",
                        ));
                    }
                    parent = prior.attemptOf;
                    continue;
                }
                let receipt = result
                    .receipt
                    .as_ref()
                    .and_then(|receipt| {
                        if let EffectReceipt::JobSubmission(receipt) = receipt {
                            Some(&receipt.jobSubmission)
                        } else {
                            None
                        }
                    })
                    .ok_or_else(|| {
                        Fault::new("workflow.receipt", "Accepted submission has no Job receipt")
                    })?;
                let owned: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM jobs WHERE id=? AND sessionId=?)",
                )
                .bind(&receipt.jobId)
                .bind(&self.sessionId)
                .fetch_one(&mut **transaction)
                .await
                .map_err(database)?;
                if !owned {
                    return Err(Fault::new("workflow.receipt", "Job receipt owner differs"));
                }
                sqlx::query(
                    "INSERT INTO calls(runId,callId,intent,effect,capture,dispatchRunId) VALUES(?,?,?,?,?,?)",
                )
                .bind(&self.runId)
                .bind(&call.id)
                .bind(row.get::<String, _>("intent"))
                .bind(row.get::<String, _>("effect"))
                .bind(row.get::<bool, _>("capture"))
                .bind(row.get::<Option<String>, _>("dispatchRunId"))
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
                saveResultTransaction(&mut transaction, &self.sessionId, &self.runId, &result)
                    .await?;
                transaction.commit().await.map_err(database)?;
                return Ok(Some(result));
            }
            parent = prior.attemptOf;
        }
        Err(Fault::new(
            "workflow.recoveryLimit",
            "Workflow retry ancestry exceeds the recovery limit",
        ))
    }
}
