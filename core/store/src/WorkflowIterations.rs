//! Iteration state and continuation decisions commit under the existing Job owner.
use super::*;
use ArmillaryServerPorts::Workflow::NodeContext;

async fn Guard(Transaction: &mut Transaction<'_, Sqlite>, Context: &NodeContext) -> Result<()> {
    let Owned:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Jobs j JOIN Sessions s ON s.Id=j.SessionId JOIN WorkflowSteps w ON w.JobId=j.Id WHERE j.Id=? AND j.SessionId=? AND j.State='Running' AND j.CancelRequested=0 AND s.State IN ('Active','Paused','Pausing') AND w.StepPath=? AND w.Attempt=? AND w.State='Running')")
        .bind(&Context.WorkflowId).bind(&Context.Session.SessionId).bind(&Context.StepPath).bind(Context.Attempt as i64)
        .fetch_one(&mut **Transaction).await.map_err(Database)?;
    if !Owned {
        return Err(Fault::New(
            "Workflow.OwnerInactive",
            "Iteration no longer has an executing owner",
        ));
    }
    Ok(())
}
fn Observation(Row: &SqliteRow) -> Result<WorkflowIteration> {
    let Output = Row
        .get::<Option<String>, _>("Output")
        .map(|Value| Decode::<Value>(&Value))
        .transpose()?;
    Ok(WorkflowIteration {
        LoopPath: Row.get("LoopPath"),
        Iteration: Row.get::<i64, _>("Iteration") as u64,
        State: Row.get("State"),
        InputDigest: Row.get("InputDigest"),
        StateDigest: Row.get("StateDigest"),
        Done: Output
            .as_ref()
            .map(|Value| {
                Value["Done"]
                    .as_bool()
                    .ok_or_else(|| Database("Invalid committed iteration decision"))
            })
            .transpose()?,
        UpdatedAt: Row.get("UpdatedAt"),
    })
}
impl Store {
    pub async fn BeginWorkflowIteration(
        &self,
        Context: &NodeContext,
        Iteration: u64,
        Input: &Value,
    ) -> Result<Option<Value>> {
        ArmillaryServerPorts::Workflow::Bounded(Input)?;
        if Iteration >= LimitWorkflowIterations {
            return Err(Fault::New(
                "Workflow.ExpansionLimit",
                "Iteration limit exceeded",
            ));
        }
        let mut Transaction = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        Guard(&mut Transaction, Context).await?;
        let Existing = sqlx::query(
            "SELECT * FROM WorkflowIterations WHERE JobId=? AND LoopPath=? AND Iteration=?",
        )
        .bind(&Context.WorkflowId)
        .bind(&Context.StepPath)
        .bind(Iteration as i64)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?;
        if let Some(Row) = Existing {
            if Decode::<Value>(Row.get("Input"))? != *Input {
                return Err(Fault::New(
                    "Workflow.IterationConflict",
                    "Iteration input changed",
                ));
            }
            return Row
                .get::<Option<String>, _>("Output")
                .map(|Value| Decode(&Value))
                .transpose();
        }
        if Iteration > 0 {
            let Previous:Option<String>=sqlx::query_scalar("SELECT Output FROM WorkflowIterations WHERE JobId=? AND LoopPath=? AND Iteration=? AND State='Completed'")
                .bind(&Context.WorkflowId).bind(&Context.StepPath).bind((Iteration-1) as i64).fetch_optional(&mut **Transaction).await.map_err(Database)?;
            let Previous: Value = Decode(&Previous.ok_or_else(|| {
                Fault::New(
                    "Workflow.IterationConflict",
                    "Previous iteration has not committed",
                )
            })?)?;
            if Previous["Done"] != false || Previous["State"] != Input["State"] {
                return Err(Fault::New(
                    "Workflow.IterationConflict",
                    "Next state differs from the committed continuation",
                ));
            }
        } else {
            let Initial: String = sqlx::query_scalar(
                "SELECT Input FROM WorkflowSteps WHERE JobId=? AND StepPath=? AND Attempt=?",
            )
            .bind(&Context.WorkflowId)
            .bind(&Context.StepPath)
            .bind(Context.Attempt as i64)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
            if Decode::<Value>(&Initial)? != Input["State"] {
                return Err(Fault::New(
                    "Workflow.IterationConflict",
                    "Initial state differs from the accepted step",
                ));
            }
        }
        let Count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM WorkflowIterations WHERE JobId=?")
                .bind(&Context.WorkflowId)
                .fetch_one(&mut **Transaction)
                .await
                .map_err(Database)?;
        if Count >= LimitWorkflowExpandedNodes as i64 {
            return Err(Fault::New(
                "Workflow.ExpansionLimit",
                "Iteration checkpoints exceed the Job limit",
            ));
        }
        sqlx::query("INSERT INTO WorkflowIterations(JobId,LoopPath,Iteration,State,Input,InputDigest) VALUES(?,?,?,'Running',?,?)")
            .bind(&Context.WorkflowId).bind(&Context.StepPath).bind(Iteration as i64).bind(Encode(Input)?).bind(ArmillaryServerPorts::StableJson::Digest(Input))
            .execute(&mut **Transaction).await.map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(None)
    }
    pub async fn CommitWorkflowIteration(
        &self,
        Context: &NodeContext,
        Iteration: u64,
        Input: &Value,
        Output: &Value,
    ) -> Result<()> {
        ArmillaryServerPorts::Workflow::Bounded(Output)?;
        ValidateDocument("WorkflowLoopBodyOutput", Output)
            .map_err(|Error| Fault::New("Workflow.LoopOutput", Error))?;
        let mut Transaction = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        Guard(&mut Transaction, Context).await?;
        let Changed=sqlx::query("UPDATE WorkflowIterations SET State='Completed',Output=?,StateDigest=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE JobId=? AND LoopPath=? AND Iteration=? AND State='Running' AND InputDigest=?")
            .bind(Encode(Output)?).bind(ArmillaryServerPorts::StableJson::Digest(&Output["State"]))
            .bind(&Context.WorkflowId).bind(&Context.StepPath).bind(Iteration as i64).bind(ArmillaryServerPorts::StableJson::Digest(Input))
            .execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
        if Changed != 1 {
            return Err(Fault::New(
                "Workflow.IterationConflict",
                "Iteration changed before its decision committed",
            ));
        }
        EventTransaction(&mut Transaction,&Context.Session.SessionId,None,None,"Extension.Job.WorkflowIteration",json!({"JobId":Context.WorkflowId,"LoopPath":Context.StepPath,"Iteration":Iteration,"Done":Output["Done"]})).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    pub async fn WorkflowIterations(
        &self,
        Session: &str,
        Job: &str,
    ) -> Result<Vec<WorkflowIteration>> {
        let Owned: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Jobs WHERE Id=? AND SessionId=?)")
                .bind(Job)
                .bind(Session)
                .fetch_one(&self.Pool)
                .await
                .map_err(Database)?;
        if !Owned {
            return Err(Fault::New("Job.NotFound", "Workflow owner is absent"));
        }
        sqlx::query(
            "SELECT * FROM WorkflowIterations WHERE JobId=? ORDER BY LoopPath,Iteration LIMIT ?",
        )
        .bind(Job)
        .bind(LimitWorkflowExpandedNodes as i64)
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?
        .iter()
        .map(Observation)
        .collect()
    }
}
