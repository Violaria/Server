//! Iteration state and continuation decisions commit under the existing Job owner.
use super::*;
use armillaryCore::workflow::NodeContext;

async fn guard(transaction: &mut Transaction<'_, Sqlite>, context: &NodeContext) -> Result<()> {
    let owned:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM jobs j JOIN sessions s ON s.id=j.sessionId JOIN workflowSteps w ON w.jobId=j.id WHERE j.id=? AND j.sessionId=? AND j.state='running' AND j.cancelRequested=0 AND s.state IN ('active','paused','pausing') AND w.stepPath=? AND w.attempt=? AND w.state='running')")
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
        .get::<Option<String>, _>("output")
        .map(|value| decode::<Value>(&value))
        .transpose()?;
    Ok(WorkflowIteration {
        loopPath: row.get("loopPath"),
        iteration: row.get::<i64, _>("iteration") as u64,
        state: row.get("state"),
        inputDigest: row.get("inputDigest"),
        stateDigest: row.get("stateDigest"),
        done: output
            .as_ref()
            .map(|value| {
                value["done"]
                    .as_bool()
                    .ok_or_else(|| database("Invalid committed iteration decision"))
            })
            .transpose()?,
        updatedAt: row.get("updatedAt"),
    })
}
impl Store {
    pub async fn beginWorkflowIteration(
        &self,
        context: &NodeContext,
        iteration: u64,
        input: &Value,
    ) -> Result<Option<Value>> {
        armillaryCore::workflow::bounded(input)?;
        if iteration >= LIMIT_WORKFLOW_ITERATIONS {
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
            "SELECT * FROM workflowIterations WHERE jobId=? AND loopPath=? AND iteration=?",
        )
        .bind(&context.workflowId)
        .bind(&context.stepPath)
        .bind(iteration as i64)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?;
        if let Some(row) = existing {
            if decode::<Value>(row.get("input"))? != *input {
                return Err(Fault::new(
                    "workflow.iterationConflict",
                    "Iteration input changed",
                ));
            }
            return row
                .get::<Option<String>, _>("output")
                .map(|value| decode(&value))
                .transpose();
        }
        if iteration > 0 {
            let previous:Option<String>=sqlx::query_scalar("SELECT output FROM workflowIterations WHERE jobId=? AND loopPath=? AND iteration=? AND state='completed'")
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
                "SELECT input FROM workflowSteps WHERE jobId=? AND stepPath=? AND attempt=?",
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
            sqlx::query_scalar("SELECT count(*) FROM workflowIterations WHERE jobId=?")
                .bind(&context.workflowId)
                .fetch_one(&mut **transaction)
                .await
                .map_err(database)?;
        if count >= LIMIT_WORKFLOW_EXPANDED_NODES as i64 {
            return Err(Fault::new(
                "workflow.expansionLimit",
                "Iteration checkpoints exceed the Job limit",
            ));
        }
        sqlx::query("INSERT INTO workflowIterations(jobId,loopPath,iteration,state,input,inputDigest) VALUES(?,?,?,'running',?,?)")
            .bind(&context.workflowId).bind(&context.stepPath).bind(iteration as i64).bind(encode(input)?).bind(armillaryCore::stableJson::digest(input))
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
        armillaryCore::workflow::bounded(output)?;
        validate("WorkflowLoopBodyOutput", output)
            .map_err(|error| Fault::new("workflow.loopOutput", error))?;
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        guard(&mut transaction, context).await?;
        let changed=sqlx::query("UPDATE workflowIterations SET state='completed',output=?,stateDigest=?,updatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE jobId=? AND loopPath=? AND iteration=? AND state='running' AND inputDigest=?")
            .bind(encode(output)?).bind(armillaryCore::stableJson::digest(&output["state"]))
            .bind(&context.workflowId).bind(&context.stepPath).bind(iteration as i64).bind(armillaryCore::stableJson::digest(input))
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
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM jobs WHERE id=? AND sessionId=?)")
                .bind(job)
                .bind(session)
                .fetch_one(&self.pool)
                .await
                .map_err(database)?;
        if !owned {
            return Err(Fault::new("job.notFound", "Workflow owner is absent"));
        }
        sqlx::query(
            "SELECT * FROM workflowIterations WHERE jobId=? ORDER BY loopPath,iteration LIMIT ?",
        )
        .bind(job)
        .bind(LIMIT_WORKFLOW_EXPANDED_NODES as i64)
        .fetch_all(&self.pool)
        .await
        .map_err(database)?
        .iter()
        .map(observation)
        .collect()
    }
}
