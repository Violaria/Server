//! Iteration state and continuation decisions commit under the existing Job owner.
use super::*;
use ArmillaryCore::Workflow::NodeContext;

async fn guard(transaction: &mut Transaction<'_, Sqlite>, context: &NodeContext) -> Result<()> {
    let owned:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Jobs j JOIN Sessions s ON s.Id=j.SessionId JOIN WorkflowSteps w ON w.JobId=j.Id WHERE j.Id=? AND j.SessionId=? AND j.State='running' AND j.CancelRequested=0 AND s.State IN ('active','paused','pausing') AND w.StepPath=? AND w.Attempt=? AND w.State='running')")
        .bind(&context.workflowId).bind(&context.session.sessionId).bind(&context.stepPath).bind(context.attempt as i64)
        .fetch_one(&mut **transaction).await.map_err(database)?;
    if !owned {
        return Err(Fault::new(
            "workflow.ownerInactive",
            "Iteration no longer has an executing owner",
        ));
    }
    Ok(())
}
fn observation(row: &SqliteRow) -> Result<WorkflowIteration> {
    let output = row
        .get::<Option<String>, _>("Output")
        .map(|value| decode::<Value>(&value))
        .transpose()?;
    Ok(WorkflowIteration {
        loopPath: row.get("LoopPath"),
        iteration: row.get::<i64, _>("Iteration") as u64,
        state: row.get("State"),
        inputDigest: row.get("InputDigest"),
        stateDigest: row.get("StateDigest"),
        done: output
            .as_ref()
            .map(|value| {
                value["done"]
                    .as_bool()
                    .ok_or_else(|| database("Invalid committed iteration decision"))
            })
            .transpose()?,
        updatedAt: row.get("UpdatedAt"),
    })
}
impl Store {
    pub async fn beginWorkflowIteration(
        &self,
        context: &NodeContext,
        iteration: u64,
        input: &Value,
    ) -> Result<Option<Value>> {
        ArmillaryCore::Workflow::bounded(input)?;
        if iteration >= LimitWorkflowIterations {
            return Err(Fault::new(
                "workflow.expansionLimit",
                "Iteration limit exceeded",
            ));
        }
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        guard(&mut transaction, context).await?;
        let existing = sqlx::query(
            "SELECT * FROM WorkflowIterations WHERE JobId=? AND LoopPath=? AND Iteration=?",
        )
        .bind(&context.workflowId)
        .bind(&context.stepPath)
        .bind(iteration as i64)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?;
        if let Some(row) = existing {
            if decode::<Value>(row.get("Input"))? != *input {
                return Err(Fault::new(
                    "workflow.iterationConflict",
                    "Iteration input changed",
                ));
            }
            return row
                .get::<Option<String>, _>("Output")
                .map(|value| decode(&value))
                .transpose();
        }
        if iteration > 0 {
            let previous:Option<String>=sqlx::query_scalar("SELECT Output FROM WorkflowIterations WHERE JobId=? AND LoopPath=? AND Iteration=? AND State='completed'")
                .bind(&context.workflowId).bind(&context.stepPath).bind((iteration-1) as i64).fetch_optional(&mut **transaction).await.map_err(database)?;
            let previous: Value = decode(&previous.ok_or_else(|| {
                Fault::new(
                    "workflow.iterationConflict",
                    "Previous iteration has not committed",
                )
            })?)?;
            if previous["done"] != false || previous["state"] != input["state"] {
                return Err(Fault::new(
                    "workflow.iterationConflict",
                    "Next state differs from the committed continuation",
                ));
            }
        } else {
            let initial: String = sqlx::query_scalar(
                "SELECT Input FROM WorkflowSteps WHERE JobId=? AND StepPath=? AND Attempt=?",
            )
            .bind(&context.workflowId)
            .bind(&context.stepPath)
            .bind(context.attempt as i64)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
            if decode::<Value>(&initial)? != input["state"] {
                return Err(Fault::new(
                    "workflow.iterationConflict",
                    "Initial state differs from the accepted step",
                ));
            }
        }
        let count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM WorkflowIterations WHERE JobId=?")
                .bind(&context.workflowId)
                .fetch_one(&mut **transaction)
                .await
                .map_err(database)?;
        if count >= LimitWorkflowExpandedNodes as i64 {
            return Err(Fault::new(
                "workflow.expansionLimit",
                "Iteration checkpoints exceed the Job limit",
            ));
        }
        sqlx::query("INSERT INTO WorkflowIterations(JobId,LoopPath,Iteration,State,Input,InputDigest) VALUES(?,?,?,'running',?,?)")
            .bind(&context.workflowId).bind(&context.stepPath).bind(iteration as i64).bind(encode(input)?).bind(ArmillaryCore::StableJson::digest(input))
            .execute(&mut **transaction).await.map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(None)
    }
    pub async fn commitWorkflowIteration(
        &self,
        context: &NodeContext,
        iteration: u64,
        input: &Value,
        output: &Value,
    ) -> Result<()> {
        ArmillaryCore::Workflow::bounded(output)?;
        ValidateDocument("WorkflowLoopBodyOutput", output)
            .map_err(|error| Fault::new("workflow.loopOutput", error))?;
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        guard(&mut transaction, context).await?;
        let changed=sqlx::query("UPDATE WorkflowIterations SET State='completed',Output=?,StateDigest=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE JobId=? AND LoopPath=? AND Iteration=? AND State='running' AND InputDigest=?")
            .bind(encode(output)?).bind(ArmillaryCore::StableJson::digest(&output["state"]))
            .bind(&context.workflowId).bind(&context.stepPath).bind(iteration as i64).bind(ArmillaryCore::StableJson::digest(input))
            .execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if changed != 1 {
            return Err(Fault::new(
                "workflow.iterationConflict",
                "Iteration changed before its decision committed",
            ));
        }
        eventTransaction(&mut transaction,&context.session.sessionId,None,None,"extension.job.workflowIteration",json!({"jobId":context.workflowId,"loopPath":context.stepPath,"iteration":iteration,"done":output["done"]})).await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    pub async fn workflowIterations(
        &self,
        session: &str,
        job: &str,
    ) -> Result<Vec<WorkflowIteration>> {
        let owned: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Jobs WHERE Id=? AND SessionId=?)")
                .bind(job)
                .bind(session)
                .fetch_one(&self.pool)
                .await
                .map_err(database)?;
        if !owned {
            return Err(Fault::new("job.notFound", "Workflow owner is absent"));
        }
        sqlx::query(
            "SELECT * FROM WorkflowIterations WHERE JobId=? ORDER BY LoopPath,Iteration LIMIT ?",
        )
        .bind(job)
        .bind(LimitWorkflowExpandedNodes as i64)
        .fetch_all(&self.pool)
        .await
        .map_err(database)?
        .iter()
        .map(observation)
        .collect()
    }
}
