//! Escapement checkpoints share the owning Job's transaction and Session lifetime.
use super::*;
fn Step(Row: &SqliteRow) -> Result<WorkflowStepRun> {
    let Path: String = Row.get("StepPath");
    let Iteration = Path
        .rsplit_once("/Iterations/")
        .and_then(|(Parent, Suffix)| {
            Suffix
                .split_once('/')
                .and_then(|(Index, _)| Index.parse::<u64>().ok())
                .map(|Index| (Parent.to_owned(), Index))
        });
    Ok(WorkflowStepRun {
        NodeId: Row.get("NodeId"),
        StepPath: (Row.get::<String, _>("StepPath") != Row.get::<String, _>("NodeId"))
            .then(|| Row.get("StepPath")),
        Attempt: Row.get::<i64, _>("Attempt") as u64,
        State: Decode(&Encode(&Row.get::<String, _>("State"))?)?,
        Input: Decode(Row.get("Input"))?,
        Output: Row
            .get::<Option<String>, _>("Output")
            .map(|Encoded| Decode(&Encoded))
            .transpose()?,
        Error: Row
            .get::<Option<String>, _>("Error")
            .map(|Encoded| Decode(&Encoded))
            .transpose()?,
        StartedAt: Row.get("StartedAt"),
        UpdatedAt: Row.get("UpdatedAt"),
        Retry: Row
            .get::<Option<String>, _>("Retry")
            .map(|Value| Decode(&Value))
            .transpose()?,
        LoopPath: Iteration.as_ref().map(|(Parent, _)| Parent.clone()),
        Iteration: Iteration.map(|(_, Index)| Index),
    })
}
async fn Event(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Job: &str,
    Node: &str,
    Attempt: u64,
) -> Result<()> {
    let Row = sqlx::query("SELECT * FROM WorkflowSteps WHERE JobId=? AND StepPath=? AND Attempt=?")
        .bind(Job)
        .bind(Node)
        .bind(Attempt as i64)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
    EventTransaction(
        Transaction,
        Session,
        None,
        None,
        "Extension.Job.WorkflowStep",
        json!({"JobId":Job,"Step":Step(&Row)?}),
    )
    .await?;
    Ok(())
}
impl Store {
    pub async fn WorkflowSecondsRemaining(
        &self,
        Session: &str,
        Job: &str,
        Budget: u64,
    ) -> Result<u64> {
        let Elapsed:Option<i64>=sqlx::query_scalar("SELECT CAST(strftime('%s','now') AS INTEGER)-CAST(strftime('%s',CreatedAt) AS INTEGER) FROM Jobs WHERE Id=? AND SessionId=? AND ExecutionClass='Workflow'").bind(Job).bind(Session).fetch_optional(&self.Pool).await.map_err(Database)?;
        let Elapsed =
            Elapsed.ok_or_else(|| Fault::New("Workflow.NotFound", "Workflow Job not found"))?;
        if Elapsed < 0 || Elapsed as u64 >= Budget {
            return Err(Fault::New(
                "Workflow.Timeout",
                "Workflow acceptance deadline expired or the clock moved backwards",
            ));
        }
        Ok(Budget - Elapsed as u64)
    }
    pub async fn WorkflowSteps(&self, Session: &str, Job: &str) -> Result<Vec<WorkflowStepRun>> {
        let Owner: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM Jobs WHERE Id=? AND SessionId=? AND ExecutionClass='Workflow')",
        )
        .bind(Job)
        .bind(Session)
        .fetch_one(&self.Pool)
        .await
        .map_err(Database)?;
        if !Owner {
            return Err(Fault::New(
                "Workflow.NotFound",
                "Workflow Job is absent or belongs to another Session",
            ));
        }
        sqlx::query("SELECT * FROM WorkflowSteps WHERE JobId=? ORDER BY StepPath,Attempt")
            .bind(Job)
            .fetch_all(&self.Pool)
            .await
            .map_err(Database)?
            .iter()
            .map(Step)
            .collect()
    }
    pub async fn WorkflowReady(&self, Session: &str, Job: &str) -> Result<bool> {
        let State:Option<String>=sqlx::query_scalar("SELECT s.State FROM Sessions s JOIN Jobs j ON j.SessionId=s.Id WHERE s.Id=? AND j.Id=? AND j.ExecutionClass='Workflow' AND j.State='Running' AND j.CancelRequested=0").bind(Session).bind(Job).fetch_optional(&self.Pool).await.map_err(Database)?;
        match State.as_deref() {
            Some("Active") => Ok(true),
            Some("Paused" | "Pausing") => Ok(false),
            _ => Err(Fault::New(
                "Workflow.OwnerInactive",
                "Workflow no longer has an active owner",
            )),
        }
    }
    pub async fn BeginWorkflowStep(
        &self,
        Session: &str,
        Job: &str,
        Path: &str,
        Node: &WorkflowNode,
        Input: &Value,
        Skipped: bool,
    ) -> Result<WorkflowStepRun> {
        ArmillaryServerPorts::Workflow::Bounded(Input)?;
        let Identity = json!({"NodeId":Node.Id,"StepPath":Path,"Attempt":1,"State":"Running","Input":null,"StartedAt":"Pending","UpdatedAt":"Pending"});
        ArmillaryProtocol::ValidateDocument("WorkflowStepRun", &Identity)
            .map_err(|Error| Fault::New("Workflow.Path", Error))?;
        if Path.rsplit('/').next() != Some(Node.Id.as_str()) {
            return Err(Fault::New(
                "Workflow.Path",
                "Step path must end with the local node ID",
            ));
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let State:Option<String>=sqlx::query_scalar("SELECT s.State FROM Sessions s JOIN Jobs j ON j.SessionId=s.Id WHERE s.Id=? AND j.Id=? AND j.ExecutionClass='Workflow' AND j.State='Running' AND j.CancelRequested=0").bind(Session).bind(Job).fetch_optional(&mut **Transaction).await.map_err(Database)?;
        match State.as_deref() {
            Some("Active") => {}
            Some("Paused" | "Pausing") => {
                return Err(Fault::New("Workflow.Paused", "Session is paused"));
            }
            _ => {
                return Err(Fault::New(
                    "Workflow.OwnerInactive",
                    "Workflow owner cannot dispatch",
                ));
            }
        }
        let Previous=sqlx::query("SELECT * FROM WorkflowSteps WHERE JobId=? AND StepPath=? ORDER BY Attempt DESC LIMIT 1").bind(Job).bind(Path).fetch_optional(&mut **Transaction).await.map_err(Database)?.as_ref().map(Step).transpose()?;
        if let Some(Previous) = &Previous
            && Previous.State == WorkflowStepState::Waiting
            && Previous.Input == *Input
            && !Skipped
        {
            sqlx::query("UPDATE WorkflowSteps SET State='Running',Error=NULL,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE JobId=? AND StepPath=? AND Attempt=?").bind(Job).bind(Path).bind(Previous.Attempt as i64).execute(&mut **Transaction).await.map_err(Database)?;
            Event(&mut Transaction, Session, Job, Path, Previous.Attempt).await?;
            Transaction.Commit().await.map_err(Database)?;
            let mut Resumed = Previous.clone();
            Resumed.State = WorkflowStepState::Running;
            Resumed.Error = None;
            return Ok(Resumed);
        }
        let Attempt = if let Some(Previous) = Previous {
            if !matches!(
                Previous.State,
                WorkflowStepState::Failed | WorkflowStepState::Interrupted
            ) || Previous.Input != *Input
            {
                return Err(Fault::New(
                    "Workflow.Checkpoint",
                    "Step is already reserved or its input changed",
                ));
            }
            Previous.Attempt + 1
        } else {
            1
        };
        crate::WorkflowRetries::Claim(&mut Transaction, Job, Path, Attempt).await?;
        if Attempt > Node.MaxAttempts || Attempt > LimitWorkflowAttempts {
            return Err(Fault::New(
                "Workflow.Attempts",
                "Step attempt budget exhausted",
            ));
        }
        sqlx::query("INSERT INTO WorkflowSteps(JobId,NodeId,StepPath,Attempt,State,Input,Output) VALUES(?,?,?,?,?,?,?)").bind(Job).bind(&Node.Id).bind(Path).bind(Attempt as i64).bind(if Skipped{"Skipped"}else{"Running"}).bind(Encode(Input)?).bind(if Skipped{Some("null")}else{None}).execute(&mut **Transaction).await.map_err(Database)?;
        Event(&mut Transaction, Session, Job, Path, Attempt).await?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.WorkflowSteps(Session, Job)
            .await?
            .into_iter()
            .find(|Step| {
                ArmillaryServerPorts::Workflow::StepPath(Step) == Path && Step.Attempt == Attempt
            })
            .ok_or_else(|| Database("Reserved step missing"))
    }
    pub async fn FinishWorkflowStep(
        &self,
        Session: &str,
        Job: &str,
        Node: &str,
        Attempt: u64,
        Result: &Result<Value>,
    ) -> Result<()> {
        self.FinishWorkflowStepWithRetry(Session, Job, Node, Attempt, Result, None)
            .await
    }
    pub(crate) async fn FinishWorkflowStepWithRetry(
        &self,
        Session: &str,
        Job: &str,
        Node: &str,
        Attempt: u64,
        Result: &Result<Value>,
        Retry: Option<(
            &ArmillaryServerPorts::Workflow::NodeContext,
            &WorkflowRetryObservation,
        )>,
    ) -> Result<()> {
        if let Ok(Value) = Result {
            ArmillaryServerPorts::Workflow::Bounded(Value)?;
        }
        let Error = Result
            .as_ref()
            .err()
            .map(|Error| Error.ErrorInfo(format!("{Job}:{Node}:{Attempt}")));
        let State = if Result.is_ok() {
            "Completed"
        } else if Error
            .as_ref()
            .is_some_and(|Error| Error.Code == "Workflow.Waiting")
        {
            "Waiting"
        } else if Error
            .as_ref()
            .is_some_and(|Error| Error.Code == "Workflow.Interrupted")
        {
            "Interrupted"
        } else {
            "Failed"
        };
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Changed=sqlx::query("UPDATE WorkflowSteps SET State=?,Output=?,Error=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE JobId=? AND StepPath=? AND Attempt=? AND State='Running' AND EXISTS(SELECT 1 FROM Jobs WHERE Id=WorkflowSteps.JobId AND SessionId=?)").bind(State).bind(Result.as_ref().ok().map(Encode).transpose()?).bind(Error.as_ref().map(Encode).transpose()?).bind(Job).bind(Node).bind(Attempt as i64).bind(Session).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
        if Changed != 1 {
            return Err(Fault::New(
                "Workflow.Checkpoint",
                "Step owner or attempt changed",
            ));
        }
        sqlx::query("UPDATE WorkflowActivities SET State='Interrupted',UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE JobId=? AND StepPath=? AND State='Running'").bind(Job).bind(Node).execute(&mut **Transaction).await.map_err(Database)?;
        if State != "Waiting" {
            Activities::ExpireApprovals(&mut Transaction, Some(Job), Some(Node)).await?;
            sqlx::query("UPDATE WorkflowWaits SET State='Expired' WHERE JobId=? AND StepPath=? AND Kind='Approval' AND State IN ('Waiting','Ready')").bind(Job).bind(Node).execute(&mut **Transaction).await.map_err(Database)?;
        }
        if let Some((Context, Observation)) = Retry {
            crate::WorkflowRetries::Schedule(&mut Transaction, Context, Observation).await?;
        }
        Event(&mut Transaction, Session, Job, Node, Attempt).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    /// Settles every running step of one Job as interrupted in one
    /// transaction and returns those steps as stored. Each step is treated as
    /// `finish_workflow_step` treats a `workflow.interrupted` result: its
    /// running activities become interrupted, its open approvals expire and
    /// its step event is appended. A dispatched effect without a result keeps
    /// its activity record and still requires reconciliation.
    pub async fn InterruptWorkflowSteps(
        &self,
        Session: &str,
        Job: &str,
        Reason: &str,
    ) -> Result<Vec<WorkflowStepRun>> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Owned: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Jobs WHERE Id=? AND SessionId=?)")
                .bind(Job)
                .bind(Session)
                .fetch_one(&mut **Transaction)
                .await
                .map_err(Database)?;
        if !Owned {
            return Err(Fault::New("Job.NotFound", "Job does not exist"));
        }
        let Running: Vec<(String, i64)> = sqlx::query_as("SELECT StepPath,Attempt FROM WorkflowSteps WHERE JobId=? AND State='Running' ORDER BY StepPath,Attempt")
            .bind(Job).fetch_all(&mut **Transaction).await.map_err(Database)?;
        let mut Interrupted = Vec::with_capacity(Running.len());
        for (Path, Attempt) in Running {
            let Error = Fault::New("Workflow.Interrupted", Reason)
                .ErrorInfo(format!("{Job}:{Path}:{Attempt}"));
            sqlx::query("UPDATE WorkflowSteps SET State='Interrupted',Output=NULL,Error=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE JobId=? AND StepPath=? AND Attempt=?").bind(Encode(&Error)?).bind(Job).bind(&Path).bind(Attempt).execute(&mut **Transaction).await.map_err(Database)?;
            sqlx::query("UPDATE WorkflowActivities SET State='Interrupted',UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE JobId=? AND StepPath=? AND State='Running'").bind(Job).bind(&Path).execute(&mut **Transaction).await.map_err(Database)?;
            Activities::ExpireApprovals(&mut Transaction, Some(Job), Some(&Path)).await?;
            Event(&mut Transaction, Session, Job, &Path, Attempt as u64).await?;
            let Row = sqlx::query(
                "SELECT * FROM WorkflowSteps WHERE JobId=? AND StepPath=? AND Attempt=?",
            )
            .bind(Job)
            .bind(&Path)
            .bind(Attempt)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
            Interrupted.push(Step(&Row)?);
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(Interrupted)
    }
    pub async fn RecoverWorkflowSteps(&self) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        Activities::ExpireApprovals(&mut Transaction, None, None).await?;
        sqlx::query("UPDATE WorkflowActivities SET State='Interrupted',UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE State='Running'").execute(&mut **Transaction).await.map_err(Database)?;
        let Rows=sqlx::query("SELECT w.*,j.SessionId FROM WorkflowSteps w JOIN Jobs j ON j.Id=w.JobId WHERE w.State='Running'").fetch_all(&mut **Transaction).await.map_err(Database)?;
        for Row in Rows {
            let Job: String = Row.get("JobId");
            let Session: String = Row.get("SessionId");
            let Node: String = Row.get("StepPath");
            let Attempt: i64 = Row.get("Attempt");
            let Error = Fault::New(
                "Workflow.Interrupted",
                "Host stopped before the step result was committed",
            )
            .ErrorInfo(format!("{Job}:{Node}:{Attempt}"));
            sqlx::query("UPDATE WorkflowSteps SET State='Interrupted',Error=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE JobId=? AND StepPath=? AND Attempt=?").bind(Encode(&Error)?).bind(&Job).bind(&Node).bind(Attempt).execute(&mut **Transaction).await.map_err(Database)?;
            Event(&mut Transaction, &Session, &Job, &Node, Attempt as u64).await?;
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    pub async fn QueueWorkflowResume(
        &self,
        Session: &str,
        Job: &str,
        MaxActive: u64,
    ) -> Result<JobView> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Active:i64=sqlx::query_scalar("SELECT count(*) FROM Jobs WHERE SessionId=? AND State IN ('Queued','Running','Waiting','ReconcileRequired')").bind(Session).fetch_one(&mut **Transaction).await.map_err(Database)?;
        if Active as u64 >= MaxActive {
            return Err(Fault::New("Job.Capacity", "Session job capacity reached"));
        }
        let Changed=sqlx::query("UPDATE Jobs SET State='Queued',Error=NULL,Outcome=NULL,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=? AND SessionId=? AND ExecutionClass='Workflow' AND State IN ('Interrupted','Failed') AND CancelRequested=0 AND EXISTS(SELECT 1 FROM Sessions WHERE Id=Jobs.SessionId AND State='Active') AND EXISTS(SELECT 1 FROM Runs WHERE Id=Jobs.RunId AND State IN ('Completed','Interrupted')) AND NOT EXISTS(SELECT 1 FROM WorkflowSteps WHERE JobId=Jobs.Id AND State='Running') AND NOT EXISTS(SELECT 1 FROM UnresolvedToolAttempts WHERE OwnerKind='Workflow' AND OwnerId=Jobs.Id)").bind(Job).bind(Session).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
        if Changed != 1 {
            return Err(Fault::New(
                "Workflow.ResumeState",
                "Workflow cannot be resumed in its current owner or execution state",
            ));
        }
        EventTransaction(
            &mut Transaction,
            Session,
            None,
            None,
            "Extension.Job.Resumed",
            json!({"JobId":Job}),
        )
        .await?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.Job(Session, Job).await
    }
}
