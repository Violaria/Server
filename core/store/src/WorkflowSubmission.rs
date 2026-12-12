//! Explicit retries of a direct workflow submission reuse its accepted Job receipt.
//! They never create a second Job or implicitly resume the first Job's effects.
use super::*;

fn Known(Row: &SqliteRow, Call: &ToolCall) -> Result<Option<ToolResult>> {
    let mut Intent: Value = Decode(Row.get("Intent"))?;
    Intent
        .as_object_mut()
        .ok_or_else(|| Database("Invalid call intent"))?
        .remove("Preview");
    if Intent != json!(Call) {
        return Err(Fault::New(
            "Tool.CallConflict",
            "Saved call has different arguments",
        ));
    }
    Row.get::<Option<String>, _>("Result")
        .map(|Encoded| Decode(&Encoded))
        .transpose()
}
impl StoreJournal {
    pub(crate) async fn SavedSubmissionOrCall(
        &self,
        Call: &ToolCall,
    ) -> Result<Option<ToolResult>> {
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        if let Some(Row) =
            sqlx::query("SELECT Intent,Result,Effect FROM Calls WHERE RunId=? AND CallId=?")
                .bind(&self.RunId)
                .bind(&Call.Id)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?
        {
            return Known(&Row, Call);
        }
        if Call.Id != ArmillaryServerPorts::RunPolicy::WorkflowSubmission {
            return Ok(None);
        }
        let Body: String =
            sqlx::query_scalar("SELECT Request FROM Runs WHERE Id=? AND SessionId=?")
                .bind(&self.RunId)
                .bind(&self.SessionId)
                .fetch_one(&mut **Transaction)
                .await
                .map_err(Database)?;
        let Request: RunRequest = Decode(&Body)?;
        if Request.Workflow.is_none() {
            return Ok(None);
        }
        let mut Parent = Request.AttemptOf.clone();
        for _ in 0..256 {
            let Some(Key) = Parent else {
                return Ok(None);
            };
            let Body: String =
                sqlx::query_scalar("SELECT Request FROM Runs WHERE Id=? AND SessionId=?")
                    .bind(&Key)
                    .bind(&self.SessionId)
                    .fetch_one(&mut **Transaction)
                    .await
                    .map_err(Database)?;
            let Prior: RunRequest = Decode(&Body)?;
            if Prior.Workflow != Request.Workflow {
                return Err(Fault::New(
                    "Workflow.AttemptSelector",
                    "Workflow retry selector differs from its ancestor",
                ));
            }
            let Row = sqlx::query(
                "SELECT Intent,Result,Effect,Capture,DispatchRunId FROM Calls WHERE RunId=? AND CallId=?",
            )
            .bind(&Key)
            .bind(&Call.Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
            if let Some(Row) = Row {
                let Some(Result) = Known(&Row, Call)? else {
                    return Err(Fault::New(
                        "Tool.PendingEffect",
                        "Prior submission has an unresolved intent",
                    ));
                };
                if Result.IsError {
                    if Row.get::<Option<String>, _>("DispatchRunId").is_some()
                        || Row.get::<String, _>("Effect") != "None"
                    {
                        return Err(Fault::New(
                            "Tool.PendingEffect",
                            "A failed dispatched submission requires investigation",
                        ));
                    }
                    Parent = Prior.AttemptOf;
                    continue;
                }
                let Receipt = Result
                    .Receipt
                    .as_ref()
                    .and_then(|Receipt| {
                        if let EffectReceipt::JobSubmission(Receipt) = Receipt {
                            Some(&Receipt.JobSubmission)
                        } else {
                            None
                        }
                    })
                    .ok_or_else(|| {
                        Fault::New("Workflow.Receipt", "Accepted submission has no Job receipt")
                    })?;
                let Owned: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM Jobs WHERE Id=? AND SessionId=?)",
                )
                .bind(&Receipt.JobId)
                .bind(&self.SessionId)
                .fetch_one(&mut **Transaction)
                .await
                .map_err(Database)?;
                if !Owned {
                    return Err(Fault::New("Workflow.Receipt", "Job receipt owner differs"));
                }
                sqlx::query(
                    "INSERT INTO Calls(RunId,CallId,Intent,Effect,Capture,DispatchRunId) VALUES(?,?,?,?,?,?)",
                )
                .bind(&self.RunId)
                .bind(&Call.Id)
                .bind(Row.get::<String, _>("Intent"))
                .bind(Row.get::<String, _>("Effect"))
                .bind(Row.get::<bool, _>("Capture"))
                .bind(Row.get::<Option<String>, _>("DispatchRunId"))
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
                SaveResultTransaction(&mut Transaction, &self.SessionId, &self.RunId, &Result)
                    .await?;
                Transaction.Commit().await.map_err(Database)?;
                return Ok(Some(Result));
            }
            Parent = Prior.AttemptOf;
        }
        Err(Fault::New(
            "Workflow.RecoveryLimit",
            "Workflow retry ancestry exceeds the recovery limit",
        ))
    }
}
