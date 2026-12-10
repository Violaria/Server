//! Escapement checkpoints share the owning Job's transaction and Session lifetime.
use super::*;
fn step(row: &SqliteRow) -> Result<WorkflowStepRun> {
    let path: String = row.get("StepPath");
    let iteration = path
        .rsplit_once("/iterations/")
        .and_then(|(parent, suffix)| {
            suffix
                .split_once('/')
                .and_then(|(index, _)| index.parse::<u64>().ok())
                .map(|index| (parent.to_owned(), index))
        });
    Ok(WorkflowStepRun {
        nodeId: row.get("NodeId"),
        stepPath: (row.get::<String, _>("StepPath") != row.get::<String, _>("NodeId"))
            .then(|| row.get("StepPath")),
        attempt: row.get::<i64, _>("Attempt") as u64,
        state: decode(&encode(&row.get::<String, _>("State"))?)?,
        input: decode(row.get("Input"))?,
        output: row
            .get::<Option<String>, _>("Output")
            .map(|encoded| decode(&encoded))
            .transpose()?,
        error: row
            .get::<Option<String>, _>("Error")
            .map(|encoded| decode(&encoded))
            .transpose()?,
        startedAt: row.get("StartedAt"),
        updatedAt: row.get("UpdatedAt"),
        retry: row
            .get::<Option<String>, _>("Retry")
            .map(|value| decode(&value))
            .transpose()?,
        loopPath: iteration.as_ref().map(|(parent, _)| parent.clone()),
        iteration: iteration.map(|(_, index)| index),
    })
}
async fn event(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    job: &str,
    node: &str,
    attempt: u64,
) -> Result<()> {
    let row = sqlx::query("SELECT * FROM WorkflowSteps WHERE JobId=? AND StepPath=? AND Attempt=?")
        .bind(job)
        .bind(node)
        .bind(attempt as i64)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
    eventTransaction(
        transaction,
        session,
        None,
        None,
        "extension.job.workflowStep",
        json!({"jobId":job,"step":step(&row)?}),
    )
    .await?;
    Ok(())
}
impl Store {
    pub async fn workflowSecondsRemaining(
        &self,
        session: &str,
        job: &str,
        budget: u64,
    ) -> Result<u64> {
        let elapsed:Option<i64>=sqlx::query_scalar("SELECT CAST(strftime('%s','now') AS INTEGER)-CAST(strftime('%s',CreatedAt) AS INTEGER) FROM Jobs WHERE Id=? AND SessionId=? AND ExecutionClass='Workflow'").bind(job).bind(session).fetch_optional(&self.pool).await.map_err(database)?;
        let elapsed =
            elapsed.ok_or_else(|| Fault::new("workflow.notFound", "Workflow Job not found"))?;
        if elapsed < 0 || elapsed as u64 >= budget {
            return Err(Fault::new(
                "workflow.timeout",
                "Workflow acceptance deadline expired or the clock moved backwards",
            ));
        }
        Ok(budget - elapsed as u64)
    }
    pub async fn workflowSteps(&self, session: &str, job: &str) -> Result<Vec<WorkflowStepRun>> {
        let owner: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM Jobs WHERE Id=? AND SessionId=? AND ExecutionClass='Workflow')",
        )
        .bind(job)
        .bind(session)
        .fetch_one(&self.pool)
        .await
        .map_err(database)?;
        if !owner {
            return Err(Fault::new(
                "workflow.notFound",
                "Workflow Job is absent or belongs to another Session",
            ));
        }
        sqlx::query("SELECT * FROM WorkflowSteps WHERE JobId=? ORDER BY StepPath,Attempt")
            .bind(job)
            .fetch_all(&self.pool)
            .await
            .map_err(database)?
            .iter()
            .map(step)
            .collect()
    }
    pub async fn workflowReady(&self, session: &str, job: &str) -> Result<bool> {
        let state:Option<String>=sqlx::query_scalar("SELECT s.State FROM Sessions s JOIN Jobs j ON j.SessionId=s.Id WHERE s.Id=? AND j.Id=? AND j.ExecutionClass='Workflow' AND j.State='running' AND j.CancelRequested=0").bind(session).bind(job).fetch_optional(&self.pool).await.map_err(database)?;
        match state.as_deref() {
            Some("active") => Ok(true),
            Some("paused" | "pausing") => Ok(false),
            _ => Err(Fault::new(
                "workflow.ownerInactive",
                "Workflow no longer has an active owner",
            )),
        }
    }
    pub async fn beginWorkflowStep(
        &self,
        session: &str,
        job: &str,
        path: &str,
        node: &WorkflowNode,
        input: &Value,
        skipped: bool,
    ) -> Result<WorkflowStepRun> {
        ArmillaryCore::Workflow::bounded(input)?;
        let identity = json!({"nodeId":node.id,"stepPath":path,"attempt":1,"state":"running","input":null,"startedAt":"pending","updatedAt":"pending"});
        ArmillaryProtocol::ValidateDocument("WorkflowStepRun", &identity)
            .map_err(|error| Fault::new("workflow.path", error))?;
        if path.rsplit('/').next() != Some(node.id.as_str()) {
            return Err(Fault::new(
                "workflow.path",
                "Step path must end with the local node ID",
            ));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let state:Option<String>=sqlx::query_scalar("SELECT s.State FROM Sessions s JOIN Jobs j ON j.SessionId=s.Id WHERE s.Id=? AND j.Id=? AND j.ExecutionClass='Workflow' AND j.State='running' AND j.CancelRequested=0").bind(session).bind(job).fetch_optional(&mut **transaction).await.map_err(database)?;
        match state.as_deref() {
            Some("active") => {}
            Some("paused" | "pausing") => {
                return Err(Fault::new("workflow.paused", "Session is paused"));
            }
            _ => {
                return Err(Fault::new(
                    "workflow.ownerInactive",
                    "Workflow owner cannot dispatch",
                ));
            }
        }
        let previous=sqlx::query("SELECT * FROM WorkflowSteps WHERE JobId=? AND StepPath=? ORDER BY Attempt DESC LIMIT 1").bind(job).bind(path).fetch_optional(&mut **transaction).await.map_err(database)?.as_ref().map(step).transpose()?;
        if let Some(previous) = &previous
            && previous.state == WorkflowStepState::Waiting
            && previous.input == *input
            && !skipped
        {
            sqlx::query("UPDATE WorkflowSteps SET State='running',Error=NULL,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE JobId=? AND StepPath=? AND Attempt=?").bind(job).bind(path).bind(previous.attempt as i64).execute(&mut **transaction).await.map_err(database)?;
            event(&mut transaction, session, job, path, previous.attempt).await?;
            transaction.commit().await.map_err(database)?;
            let mut resumed = previous.clone();
            resumed.state = WorkflowStepState::Running;
            resumed.error = None;
            return Ok(resumed);
        }
        let attempt = if let Some(previous) = previous {
            if !matches!(
                previous.state,
                WorkflowStepState::Failed | WorkflowStepState::Interrupted
            ) || previous.input != *input
            {
                return Err(Fault::new(
                    "workflow.checkpoint",
                    "Step is already reserved or its input changed",
                ));
            }
            previous.attempt + 1
        } else {
            1
        };
        crate::WorkflowRetries::claim(&mut transaction, job, path, attempt).await?;
        if attempt > node.maxAttempts || attempt > LimitWorkflowAttempts {
            return Err(Fault::new(
                "workflow.attempts",
                "Step attempt budget exhausted",
            ));
        }
        sqlx::query("INSERT INTO WorkflowSteps(JobId,NodeId,StepPath,Attempt,State,Input,Output) VALUES(?,?,?,?,?,?,?)").bind(job).bind(&node.id).bind(path).bind(attempt as i64).bind(if skipped{"skipped"}else{"running"}).bind(encode(input)?).bind(if skipped{Some("null")}else{None}).execute(&mut **transaction).await.map_err(database)?;
        event(&mut transaction, session, job, path, attempt).await?;
        let _guard = transaction.commit().await.map_err(database)?;
        self.workflowSteps(session, job)
            .await?
            .into_iter()
            .find(|step| ArmillaryCore::Workflow::stepPath(step) == path && step.attempt == attempt)
            .ok_or_else(|| database("Reserved step missing"))
    }
    pub async fn finishWorkflowStep(
        &self,
        session: &str,
        job: &str,
        node: &str,
        attempt: u64,
        result: &Result<Value>,
    ) -> Result<()> {
        self.finishWorkflowStepWithRetry(session, job, node, attempt, result, None)
            .await
    }
    pub(crate) async fn finishWorkflowStepWithRetry(
        &self,
        session: &str,
        job: &str,
        node: &str,
        attempt: u64,
        result: &Result<Value>,
        retry: Option<(
            &ArmillaryCore::Workflow::NodeContext,
            &WorkflowRetryObservation,
        )>,
    ) -> Result<()> {
        if let Ok(value) = result {
            ArmillaryCore::Workflow::bounded(value)?;
        }
        let error = result
            .as_ref()
            .err()
            .map(|error| error.errorInfo(format!("{job}:{node}:{attempt}")));
        let state = if result.is_ok() {
            "completed"
        } else if error
            .as_ref()
            .is_some_and(|error| error.code == "workflow.waiting")
        {
            "waiting"
        } else if error
            .as_ref()
            .is_some_and(|error| error.code == "workflow.interrupted")
        {
            "interrupted"
        } else {
            "failed"
        };
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let changed=sqlx::query("UPDATE WorkflowSteps SET State=?,Output=?,Error=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE JobId=? AND StepPath=? AND Attempt=? AND State='running' AND EXISTS(SELECT 1 FROM Jobs WHERE Id=WorkflowSteps.JobId AND SessionId=?)").bind(state).bind(result.as_ref().ok().map(encode).transpose()?).bind(error.as_ref().map(encode).transpose()?).bind(job).bind(node).bind(attempt as i64).bind(session).execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if changed != 1 {
            return Err(Fault::new(
                "workflow.checkpoint",
                "Step owner or attempt changed",
            ));
        }
        sqlx::query("UPDATE WorkflowActivities SET State='interrupted',UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE JobId=? AND StepPath=? AND State='running'").bind(job).bind(node).execute(&mut **transaction).await.map_err(database)?;
        if state != "waiting" {
            Activities::expireApprovals(&mut transaction, Some(job), Some(node)).await?;
            sqlx::query("UPDATE WorkflowWaits SET State='expired' WHERE JobId=? AND StepPath=? AND Kind='approval' AND State IN ('waiting','ready')").bind(job).bind(node).execute(&mut **transaction).await.map_err(database)?;
        }
        if let Some((context, observation)) = retry {
            crate::WorkflowRetries::schedule(&mut transaction, context, observation).await?;
        }
        event(&mut transaction, session, job, node, attempt).await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    /// Settles every running step of one Job as interrupted in one
    /// transaction and returns those steps as stored. Each step is treated as
    /// `finish_workflow_step` treats a `workflow.interrupted` result: its
    /// running activities become interrupted, its open approvals expire and
    /// its step event is appended. A dispatched effect without a result keeps
    /// its activity record and still requires reconciliation.
    pub async fn interruptWorkflowSteps(
        &self,
        session: &str,
        job: &str,
        reason: &str,
    ) -> Result<Vec<WorkflowStepRun>> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let owned: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Jobs WHERE Id=? AND SessionId=?)")
                .bind(job)
                .bind(session)
                .fetch_one(&mut **transaction)
                .await
                .map_err(database)?;
        if !owned {
            return Err(Fault::new("job.notFound", "Job does not exist"));
        }
        let running: Vec<(String, i64)> = sqlx::query_as("SELECT StepPath,Attempt FROM WorkflowSteps WHERE JobId=? AND State='running' ORDER BY StepPath,Attempt")
            .bind(job).fetch_all(&mut **transaction).await.map_err(database)?;
        let mut interrupted = Vec::with_capacity(running.len());
        for (path, attempt) in running {
            let error = Fault::new("workflow.interrupted", reason)
                .errorInfo(format!("{job}:{path}:{attempt}"));
            sqlx::query("UPDATE WorkflowSteps SET State='interrupted',Output=NULL,Error=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE JobId=? AND StepPath=? AND Attempt=?").bind(encode(&error)?).bind(job).bind(&path).bind(attempt).execute(&mut **transaction).await.map_err(database)?;
            sqlx::query("UPDATE WorkflowActivities SET State='interrupted',UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE JobId=? AND StepPath=? AND State='running'").bind(job).bind(&path).execute(&mut **transaction).await.map_err(database)?;
            Activities::expireApprovals(&mut transaction, Some(job), Some(&path)).await?;
            event(&mut transaction, session, job, &path, attempt as u64).await?;
            let row = sqlx::query(
                "SELECT * FROM WorkflowSteps WHERE JobId=? AND StepPath=? AND Attempt=?",
            )
            .bind(job)
            .bind(&path)
            .bind(attempt)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
            interrupted.push(step(&row)?);
        }
        transaction.commit().await.map_err(database)?;
        Ok(interrupted)
    }
    pub async fn recoverWorkflowSteps(&self) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        Activities::expireApprovals(&mut transaction, None, None).await?;
        sqlx::query("UPDATE WorkflowActivities SET State='interrupted',UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE State='running'").execute(&mut **transaction).await.map_err(database)?;
        let rows=sqlx::query("SELECT w.*,j.SessionId FROM WorkflowSteps w JOIN Jobs j ON j.Id=w.JobId WHERE w.State='running'").fetch_all(&mut **transaction).await.map_err(database)?;
        for row in rows {
            let job: String = row.get("JobId");
            let session: String = row.get("SessionId");
            let node: String = row.get("StepPath");
            let attempt: i64 = row.get("Attempt");
            let error = Fault::new(
                "workflow.interrupted",
                "Host stopped before the step result was committed",
            )
            .errorInfo(format!("{job}:{node}:{attempt}"));
            sqlx::query("UPDATE WorkflowSteps SET State='interrupted',Error=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE JobId=? AND StepPath=? AND Attempt=?").bind(encode(&error)?).bind(&job).bind(&node).bind(attempt).execute(&mut **transaction).await.map_err(database)?;
            event(&mut transaction, &session, &job, &node, attempt as u64).await?;
        }
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    pub async fn queueWorkflowResume(
        &self,
        session: &str,
        job: &str,
        maxActive: u64,
    ) -> Result<JobView> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let active:i64=sqlx::query_scalar("SELECT count(*) FROM Jobs WHERE SessionId=? AND State IN ('queued','running','waiting','reconcileRequired')").bind(session).fetch_one(&mut **transaction).await.map_err(database)?;
        if active as u64 >= maxActive {
            return Err(Fault::new("job.capacity", "Session job capacity reached"));
        }
        let changed=sqlx::query("UPDATE Jobs SET State='queued',Error=NULL,Outcome=NULL,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=? AND SessionId=? AND ExecutionClass='Workflow' AND State IN ('interrupted','failed') AND CancelRequested=0 AND EXISTS(SELECT 1 FROM Sessions WHERE Id=Jobs.SessionId AND State='active') AND EXISTS(SELECT 1 FROM Runs WHERE Id=Jobs.RunId AND State IN ('completed','interrupted')) AND NOT EXISTS(SELECT 1 FROM WorkflowSteps WHERE JobId=Jobs.Id AND State='running') AND NOT EXISTS(SELECT 1 FROM UnresolvedToolAttempts WHERE OwnerKind='workflow' AND OwnerId=Jobs.Id)").bind(job).bind(session).execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if changed != 1 {
            return Err(Fault::new(
                "workflow.resumeState",
                "Workflow cannot be resumed in its current owner or execution state",
            ));
        }
        eventTransaction(
            &mut transaction,
            session,
            None,
            None,
            "extension.job.resumed",
            json!({"jobId":job}),
        )
        .await?;
        let _guard = transaction.commit().await.map_err(database)?;
        self.job(session, job).await
    }
}
