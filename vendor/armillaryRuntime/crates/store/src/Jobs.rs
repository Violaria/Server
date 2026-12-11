//! Atomic acceptance is independent of eventual execution. Output has its own bounded cursor.
use super::*;
use ArmillaryCore::{ExecutionClass, SessionContext};

pub(super) fn Summary(Row: &SqliteRow) -> Result<JobSummary> {
    Ok(JobSummary {
        Id: Row.get("Id"),
        SessionId: Row.get("SessionId"),
        RunId: Row.get("RunId"),
        CallId: Row.get("CallId"),
        Kind: Row.get("Kind"),
        State: Decode(&Encode(&Row.get::<String, _>("State"))?)?,
        CreatedAt: Row.get("CreatedAt"),
        UpdatedAt: Row.get("UpdatedAt"),
        OutputCursor: Row.get::<i64, _>("OutputCursor").to_string(),
        OutputTruncated: Row.get::<i64, _>("OutputTruncated") != 0,
        CancelRequested: Row.get::<i64, _>("CancelRequested") != 0,
        Admission: Row
            .get::<Option<String>, _>("Admission")
            .map(|Encoded| Decode(&Encoded))
            .transpose()?,
    })
}
fn View(Row: &SqliteRow) -> Result<JobView> {
    Ok(JobView {
        WorkflowSteps: None,
        WorkflowWaits: None,
        WorkflowIterations: None,
        WorkflowBudget: None,
        Summary: Summary(Row)?,
        Preview: Decode(Row.get("Preview"))?,
        Outcome: Row
            .get::<Option<String>, _>("Outcome")
            .map(|Encoded| Decode(&Encoded))
            .transpose()?,
        Error: Row
            .get::<Option<String>, _>("Error")
            .map(|Encoded| Decode(&Encoded))
            .transpose()?,
        Note: Row.get("Note"),
    })
}
fn Receipt(Call: &ToolCall, Id: &str, Preview: &JobToolPreview) -> ToolResult {
    ToolResult {
        Skill: None,
        CallId: Call.Id.clone(),
        Name: Call.Name.clone(),
        Content: json!({"JobId":Id,"Accepted":true}),
        IsError: false,
        Artifacts: vec![],
        Receipt: Some(
            JobSubmissionReceipt {
                JobId: Id.into(),
                Preview: ToolPreview::Job(Preview.clone()),
            }
            .into(),
        ),
    }
}
pub(crate) async fn StateEvent(
    Transaction: &mut Transaction<'_, Sqlite>,
    Id: &str,
) -> Result<JobView> {
    let Row = sqlx::query("SELECT * FROM Jobs WHERE Id=?")
        .bind(Id)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
    let Job = View(&Row)?;
    EventTransaction(
        Transaction,
        &Job.Summary.SessionId,
        Some(&Job.Summary.RunId),
        Some(&Job.Summary.CallId),
        "Extension.Job.State",
        json!(Job.Summary),
    )
    .await?;
    crate::JobNotices::Record(Transaction, &Job).await?;
    Ok(Job)
}
impl Store {
    pub async fn AcceptJob(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Preview: &JobToolPreview,
        MaxActive: u64,
    ) -> Result<(JobView, ToolResult, bool)> {
        self.AcceptRegisteredJob(
            Context,
            Call,
            Preview,
            MaxActive,
            ExecutionClass::ForLegacyKind(&Preview.Job.Kind),
        )
        .await
    }
    pub async fn JobClass(&self, Session: &str, Job: &str) -> Result<ExecutionClass> {
        let Name: String =
            sqlx::query_scalar("SELECT ExecutionClass FROM Jobs WHERE SessionId=? AND Id=?")
                .bind(Session)
                .bind(Job)
                .fetch_optional(&self.Pool)
                .await
                .map_err(Database)?
                .ok_or_else(|| {
                    Fault::New(
                        "Job.NotFound",
                        "Job is absent or belongs to another Session",
                    )
                })?;
        ExecutionClass::FromStored(&Name)
    }
    pub async fn AcceptRegisteredJob(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Preview: &JobToolPreview,
        MaxActive: u64,
        Class: ExecutionClass,
    ) -> Result<(JobView, ToolResult, bool)> {
        ArmillaryCore::ValidatePreview(&ToolPreview::Job(Preview.clone()))?;
        if Encode(Preview)?.len() > crate::Limits::JobPlanBytes {
            return Err(Fault::New(
                "Job.PlanLimit",
                format!(
                    "Job plan exceeds {}",
                    ArmillaryCore::Limits::ByteSize(crate::Limits::JobPlanBytes)
                ),
            ));
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        if let Some(Row) = sqlx::query("SELECT * FROM Jobs WHERE RunId=? AND CallId=?")
            .bind(&Context.RunId)
            .bind(&Call.Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
        {
            let Job = View(&Row)?;
            if Job.Summary.SessionId != Context.SessionId || Job.Preview != *Preview {
                return Err(Fault::New(
                    "Job.Conflict",
                    "A different job was accepted for this call",
                ));
            }
            let Result = Receipt(Call, &Job.Summary.Id, Preview);
            SaveResultTransaction(
                &mut Transaction,
                &Context.SessionId,
                &Context.RunId,
                &Result,
            )
            .await?;
            Transaction.Commit().await.map_err(Database)?;
            return Ok((Job, Result, false));
        }
        let State: Option<String> = sqlx::query_scalar("SELECT s.State FROM Sessions s JOIN Runs r ON r.SessionId=s.Id WHERE s.Id=? AND r.Id=? AND r.State IN ('Running','AwaitingPermission')")
            .bind(&Context.SessionId).bind(&Context.RunId).fetch_optional(&mut **Transaction).await.map_err(Database)?;
        if State.as_deref() != Some("Active") {
            return Err(Fault::New(
                "Job.OwnerInactive",
                "Job submission requires an active Session and Run",
            ));
        }
        let Active:i64 = sqlx::query_scalar("SELECT COUNT(*) FROM Jobs WHERE SessionId=? AND State IN ('Queued','Running','Waiting','ReconcileRequired')").bind(&Context.SessionId).fetch_one(&mut **Transaction).await.map_err(Database)?;
        if Active as u64 >= MaxActive {
            return Err(Fault::New("Job.Capacity", "Session job capacity reached"));
        }
        let Id = Id();
        sqlx::query("INSERT INTO Jobs(Id,SessionId,RunId,CallId,Kind,ExecutionClass,State,Preview) VALUES(?,?,?,?,?,?,'Queued',?)")
            .bind(&Id).bind(&Context.SessionId).bind(&Context.RunId).bind(&Call.Id).bind(&Preview.Job.Kind).bind(Class.StoredName()).bind(Encode(Preview)?).execute(&mut **Transaction).await.map_err(Database)?;
        if Class == ExecutionClass::Workflow {
            crate::WorkflowBudgets::Admit(&mut Transaction, &Id, &Preview.Job).await?;
        }
        let Result = Receipt(Call, &Id, Preview);
        SaveResultTransaction(
            &mut Transaction,
            &Context.SessionId,
            &Context.RunId,
            &Result,
        )
        .await?;
        let Job = StateEvent(&mut Transaction, &Id).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok((Job, Result, true))
    }
    pub async fn Job(&self, Session: &str, Id: &str) -> Result<JobView> {
        let Row = sqlx::query("SELECT * FROM Jobs WHERE SessionId=? AND Id=?")
            .bind(Session)
            .bind(Id)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)?
            .ok_or_else(|| {
                Fault::New(
                    "Job.NotFound",
                    "Job is absent or belongs to another Session",
                )
            })?;
        let mut Job = View(&Row)?;
        if ExecutionClass::FromStored(Row.get("ExecutionClass"))? == ExecutionClass::Workflow {
            Job.WorkflowSteps = Some(self.WorkflowSteps(Session, Id).await?);
            Job.WorkflowWaits = Some(self.WorkflowWaits(Session, Id).await?);
            Job.WorkflowIterations = Some(self.WorkflowIterations(Session, Id).await?);
            Job.WorkflowBudget = self.WorkflowBudget(Session, Id).await?;
        }
        Ok(Job)
    }
    pub async fn Jobs(&self, Session: &str, Before: Option<u64>) -> Result<JobList> {
        self.Session(Session).await?;
        let Bound = BeforeBound(Before);
        let mut Rows = sqlx::query(
            "SELECT * FROM Jobs WHERE SessionId=? AND Ordinal<? ORDER BY Ordinal DESC LIMIT ?",
        )
        .bind(Session)
        .bind(Bound)
        .bind(crate::Limits::HistoryPage as i64 + 1)
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?;
        let More = Rows.len() > crate::Limits::HistoryPage;
        Rows.truncate(crate::Limits::HistoryPage);
        Ok(JobList {
            NextCursor: if More {
                Rows.last()
                    .map(|Rows| Rows.get::<i64, _>("Ordinal").to_string())
            } else {
                None
            },
            Items: Rows.iter().map(Summary).collect::<Result<_>>()?,
        })
    }
    pub async fn JobPermitOwners(
        &self,
    ) -> Result<Vec<(String, String, Option<String>, Option<i64>)>> {
        sqlx::query_as("SELECT j.SessionId,j.Id,p.ResourceGroup,p.Capacity FROM JobExecutionPermits p JOIN Jobs j ON j.Id=p.JobId ORDER BY j.Ordinal")
            .fetch_all(&self.Pool).await.map_err(Database)
    }
    pub async fn HoldsJobPermit(&self, Job: &str) -> Result<bool> {
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM JobExecutionPermits WHERE JobId=?)")
            .bind(Job)
            .fetch_one(&self.Pool)
            .await
            .map_err(Database)
    }
    pub async fn StartJob(&self, Session: &str, Id: &str) -> Result<bool> {
        self.StartJobWithPermit(Session, Id, None).await
    }
    pub async fn StartJobWithPermit(
        &self,
        Session: &str,
        Id: &str,
        Resource: Option<(&str, u64)>,
    ) -> Result<bool> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Updated=sqlx::query("UPDATE Jobs SET State='Running',UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=? AND SessionId=? AND State='Queued' AND CancelRequested=0 AND EXISTS(SELECT 1 FROM Sessions WHERE Id=Jobs.SessionId AND State='Active') AND EXISTS(SELECT 1 FROM Runs WHERE Id=Jobs.RunId AND (State IN ('Running','AwaitingPermission','Completed') OR (Jobs.ExecutionClass='Workflow' AND State='Interrupted')))")
            .bind(Id).bind(Session).execute(&mut **Transaction).await.map_err(Database)?.rows_affected()>0;
        if Updated {
            sqlx::query(
                "INSERT INTO JobExecutionPermits(JobId,ResourceGroup,Capacity) VALUES(?,?,?)",
            )
            .bind(Id)
            .bind(Resource.map(|R| R.0))
            .bind(Resource.map(|R| R.1 as i64))
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
            StateEvent(&mut Transaction, Id).await?;
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(Updated)
    }
    /// The Principal that owns a Session; None for Sessions of the embedded Host.
    pub async fn SessionPrincipal(&self, Session: &str) -> Result<Option<String>> {
        sqlx::query_scalar("SELECT PrincipalId FROM Sessions WHERE Id=?")
            .bind(Session)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)?
            .ok_or_else(|| Fault::New("Session.NotFound", "Session does not exist"))
    }
    /// Records why a queued Job waits. Only a changed reason is written and
    /// published; a Job that left `queued` keeps no reason.
    pub async fn SetJobAdmission(
        &self,
        Session: &str,
        Id: &str,
        Admission: Option<&JobAdmission>,
    ) -> Result<bool> {
        if let Some(Reason) = Admission {
            ValidateAdmission(Reason)?;
        }
        let Encoded = Admission.map(Encode).transpose()?;
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Updated = sqlx::query("UPDATE Jobs SET Admission=? WHERE Id=? AND SessionId=? AND State='Queued' AND Admission IS NOT ?")
            .bind(&Encoded)
            .bind(Id)
            .bind(Session)
            .bind(&Encoded)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?
            .rows_affected()
            > 0;
        if Updated {
            StateEvent(&mut Transaction, Id).await?;
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(Updated)
    }
    pub async fn FinishJob(
        &self,
        Session: &str,
        Id: &str,
        State: JobState,
        Outcome: Option<&JobOutcome>,
        Error: Option<&Fault>,
    ) -> Result<JobView> {
        if !matches!(
            State,
            JobState::Completed
                | JobState::Failed
                | JobState::Cancelled
                | JobState::Interrupted
                | JobState::ReconcileRequired
        ) {
            return Err(Fault::New("Job.State", "Expected terminal execution state"));
        }
        if let Some(Result) = Outcome {
            ValidateOutcome(Result)?;
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let mut State = State;
        let Workflow: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM Jobs WHERE Id=? AND SessionId=? AND ExecutionClass='Workflow')",
        )
        .bind(Id)
        .bind(Session)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
        if Workflow {
            // Closing ownership is durable before the supervisor can deliver its
            // in-memory cancellation token. A step may observe that close first.
            // Classify that exact race from durable intent, keeping unknown effects
            // subject to the reconciliation check below.
            if State == JobState::Failed
                && Error.is_some_and(|Error| Error.Code == "Workflow.OwnerInactive")
            {
                let Cancelled:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Jobs j JOIN Sessions s ON s.Id=j.SessionId JOIN Runs r ON r.Id=j.RunId WHERE j.Id=? AND (j.CancelRequested=1 OR s.State IN ('Closing','Closed') OR r.State='Cancelled'))")
                    .bind(Id).fetch_one(&mut **Transaction).await.map_err(Database)?;
                if Cancelled {
                    State = JobState::Cancelled;
                }
            }
            if Error.is_some_and(|Error| {
                matches!(
                    Error.Code.as_str(),
                    "Workflow.Timeout" | "Workflow.StepTimeout" | "Workflow.WaitTimeout"
                )
            }) {
                sqlx::query("UPDATE WorkflowWaits SET State='Expired' WHERE JobId=? AND State IN ('Waiting','Ready')").bind(Id).execute(&mut **Transaction).await.map_err(Database)?;
            }
            Activities::ExpireApprovals(&mut Transaction, Some(Id), None).await?;
            let Unresolved:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM UnresolvedToolAttempts WHERE OwnerKind='Workflow' AND OwnerId=?)").bind(Id).fetch_one(&mut **Transaction).await.map_err(Database)?;
            if Unresolved {
                State = JobState::ReconcileRequired;
            } else if State == JobState::ReconcileRequired {
                State = JobState::Interrupted;
            }
        }
        let Updated=sqlx::query("UPDATE Jobs SET State=?,Outcome=?,Error=?,OutputTruncated=CASE WHEN ? THEN 1 ELSE OutputTruncated END,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE SessionId=? AND Id=? AND State IN ('Queued','Running','Waiting')")
            .bind(Wire(&State)?).bind(Outcome.map(Encode).transpose()?).bind(Error.map(|Error|Encode(&Error.ErrorInfo(Id))).transpose()?).bind(Error.is_some()).bind(Session).bind(Id).execute(&mut **Transaction).await.map_err(Database)?.rows_affected()>0;
        if Updated {
            sqlx::query("UPDATE WorkflowWaits SET State='Cancelled' WHERE JobId=? AND State IN ('Waiting','Ready') AND EXISTS(SELECT 1 FROM Jobs WHERE Id=? AND (CancelRequested=1 OR State IN ('Completed','Cancelled')))").bind(Id).bind(Id).execute(&mut **Transaction).await.map_err(Database)?;
            sqlx::query("UPDATE WorkflowSteps SET State='Interrupted',UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE JobId=? AND State='Waiting' AND EXISTS(SELECT 1 FROM Jobs WHERE Id=? AND (CancelRequested=1 OR (State='Failed' AND EXISTS(SELECT 1 FROM WorkflowWaits WHERE JobId=Jobs.Id AND State='Expired'))))").bind(Id).bind(Id).execute(&mut **Transaction).await.map_err(Database)?;
            StateEvent(&mut Transaction, Id).await?;
        }
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.Job(Session, Id).await
    }
    pub async fn RequestJobCancel(&self, Session: &str, Id: &str) -> Result<JobView> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Updated=sqlx::query("UPDATE Jobs SET CancelRequested=1,State=CASE WHEN State IN ('Queued','Waiting') THEN 'Cancelled' ELSE State END,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE SessionId=? AND Id=? AND (State IN ('Queued','Running','Waiting') OR (State='ReconcileRequired' AND EXISTS(SELECT 1 FROM JobBindings WHERE JobId=Jobs.Id))) AND CancelRequested=0")
            .bind(Session).bind(Id).execute(&mut **Transaction).await.map_err(Database)?.rows_affected()>0;
        if Updated {
            Activities::ExpireApprovals(&mut Transaction, Some(Id), None).await?;
            sqlx::query("UPDATE WorkflowWaits SET State='Cancelled' WHERE JobId=? AND State IN ('Waiting','Ready') AND EXISTS(SELECT 1 FROM Jobs WHERE Id=? AND (CancelRequested=1 OR State IN ('Completed','Cancelled')))").bind(Id).bind(Id).execute(&mut **Transaction).await.map_err(Database)?;
            sqlx::query("UPDATE WorkflowSteps SET State='Interrupted',UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE JobId=? AND State='Waiting' AND EXISTS(SELECT 1 FROM Jobs WHERE Id=? AND (CancelRequested=1 OR (State='Failed' AND EXISTS(SELECT 1 FROM WorkflowWaits WHERE JobId=Jobs.Id AND State='Expired'))))").bind(Id).bind(Id).execute(&mut **Transaction).await.map_err(Database)?;
            StateEvent(&mut Transaction, Id).await?;
        }
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.Job(Session, Id).await
    }
    pub async fn ActiveJobs(
        &self,
        Session: Option<&str>,
        Run: Option<&str>,
    ) -> Result<Vec<JobSummary>> {
        let Rows=sqlx::query("SELECT * FROM Jobs WHERE State IN ('Queued','Running','Waiting') AND (? IS NULL OR SessionId=?) AND (? IS NULL OR RunId=?) ORDER BY Ordinal")
            .bind(Session).bind(Session).bind(Run).bind(Run).fetch_all(&self.Pool).await.map_err(Database)?;
        Rows.iter().map(Summary).collect()
    }
    pub async fn AppendJobOutput(
        &self,
        Session: &str,
        Id: &str,
        Stream: &str,
        Text: &str,
        Truncated: bool,
    ) -> Result<()> {
        if !["Stdout", "Stderr"].contains(&Stream) {
            return Err(Fault::New("Job.OutputStream", "Unknown output stream"));
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Row = sqlx::query("SELECT * FROM Jobs WHERE SessionId=? AND Id=?")
            .bind(Session)
            .bind(Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
            .ok_or_else(|| Fault::New("Job.NotFound", "Job is absent"))?;
        if Row.get::<String, _>("State") != "Running" {
            return Err(Fault::New(
                "Job.NotRunning",
                "Output requires a running job",
            ));
        }
        let mut Sequence = Row.get::<i64, _>("OutputCursor");
        let mut Used = Row.get::<i64, _>("OutputBytes") as usize;
        let WasTruncated = Row.get::<i64, _>("OutputTruncated") != 0;
        let mut Clipped = Truncated || WasTruncated;
        let mut Rest = Text;
        while !Rest.is_empty() && Sequence < 256 && Used < 393216 {
            let mut End = Rest.len().min(4096).min(393216 - Used);
            while End > 0 && !Rest.is_char_boundary(End) {
                End -= 1;
            }
            if End == 0 {
                break;
            }
            let Chunk = &Rest[..End];
            Sequence += 1;
            Used += End;
            sqlx::query("INSERT INTO JobOutput(JobId,Sequence,Stream,Text) VALUES(?,?,?,?)")
                .bind(Id)
                .bind(Sequence)
                .bind(Stream)
                .bind(Chunk)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
            Rest = &Rest[End..];
        }
        Clipped |= !Rest.is_empty();
        if Sequence != Row.get::<i64, _>("OutputCursor") || Clipped != WasTruncated {
            sqlx::query("UPDATE Jobs SET OutputCursor=?,OutputBytes=?,OutputTruncated=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=?")
                .bind(Sequence).bind(Used as i64).bind(Clipped).bind(Id).execute(&mut **Transaction).await.map_err(Database)?;
            EventTransaction(
                &mut Transaction,
                Session,
                Some(Row.get("RunId")),
                None,
                "Extension.Job.Output",
                json!({"JobId":Id,"Cursor":Sequence.to_string(),"Truncated":Clipped}),
            )
            .await?;
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    pub async fn JobOutput(&self, Session: &str, Id: &str, After: u64) -> Result<JobOutputPage> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Row = sqlx::query("SELECT * FROM Jobs WHERE SessionId=? AND Id=?")
            .bind(Session)
            .bind(Id)
            .fetch_optional(&mut *Transaction)
            .await
            .map_err(Database)?
            .ok_or_else(|| {
                Fault::New(
                    "Job.NotFound",
                    "Job is absent or belongs to another Session",
                )
            })?;
        let Cursor = Row.get::<i64, _>("OutputCursor") as u64;
        if After > Cursor {
            return Err(Fault::New(
                "Job.OutputCursor",
                "Output cursor is ahead of this job",
            ));
        }
        let Rows = sqlx::query(
            "SELECT * FROM JobOutput WHERE JobId=? AND Sequence>? ORDER BY Sequence LIMIT 128",
        )
        .bind(Id)
        .bind(After as i64)
        .fetch_all(&mut *Transaction)
        .await
        .map_err(Database)?;
        let mut Entries = Vec::new();
        let mut Size = 0;
        let mut Next = After;
        for Row in Rows {
            let Chunk = JobOutputChunk {
                Sequence: Row.get::<i64, _>("Sequence").to_string(),
                Stream: Row.get("Stream"),
                Text: Row.get("Text"),
            };
            let Bytes = Encode(&Chunk)?.len();
            if Size + Bytes > 65536 {
                break;
            }
            Size += Bytes;
            Next = Chunk.Sequence.parse().map_err(Database)?;
            Entries.push(Chunk);
        }
        Transaction.commit().await.map_err(Database)?;
        Ok(JobOutputPage {
            JobId: Id.into(),
            Entries,
            NextCursor: Next.to_string(),
            HasMore: Next < Cursor,
            Complete: !matches!(
                Row.get::<String, _>("State").as_str(),
                "Queued" | "Running" | "Waiting" | "ReconcileRequired" | "Interrupted"
            ),
            Truncated: Row.get::<i64, _>("OutputTruncated") != 0,
        })
    }
    pub async fn ReconcileJob(
        &self,
        Session: &str,
        Id: &str,
        Request: &JobReconcileRequest,
    ) -> Result<JobView> {
        ValidateDocument("JobReconcileRequest", &json!(Request))
            .map_err(|Error| Fault::New("Request.Invalid", Error))?;
        ValidateOutcome(&Request.Outcome)?;
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let State = if Request.Outcome.IsError {
            "Failed"
        } else {
            "Completed"
        };
        let Updated=sqlx::query("UPDATE Jobs SET State=?,Outcome=?,Error=NULL,Note=?,UpdatedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE SessionId=? AND Id=? AND State='ReconcileRequired' AND ExecutionClass!='Workflow'")
            .bind(State).bind(Encode(&Request.Outcome)?).bind(&Request.Note).bind(Session).bind(Id).execute(&mut **Transaction).await.map_err(Database)?.rows_affected()>0;
        if !Updated {
            return Err(Fault::New(
                "Job.ReconcileState",
                "Job must require reconciliation",
            ));
        }
        let Job = StateEvent(&mut Transaction, Id).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Job)
    }
    pub async fn RecoverJobs(&self) -> Result<()> {
        for Summary in self.ActiveJobs(None, None).await? {
            if Summary.State == JobState::Waiting {
                // Closing ownership is committed before cancellation is drained.
                // A process exit between those writes must not strand a parked Job.
                let Owner = self.Session(&Summary.SessionId).await?;
                let Parent = self.Run(&Summary.RunId).await?;
                if Summary.CancelRequested
                    || matches!(Owner.State, SessionState::Closing | SessionState::Closed)
                    || matches!(Parent.State, RunState::Failed | RunState::Cancelled)
                {
                    self.RequestJobCancel(&Summary.SessionId, &Summary.Id)
                        .await?;
                }
                continue;
            }
            let Job = self.Job(&Summary.SessionId, &Summary.Id).await?;
            let State = if Summary.State == JobState::Running
                && Job.Preview.Job.SideEffect == SideEffect::Reconcile
            {
                JobState::ReconcileRequired
            } else {
                JobState::Interrupted
            };
            self.FinishJob(
                &Summary.SessionId,
                &Summary.Id,
                State,
                None,
                Some(&Fault::New(
                    "Job.Interrupted",
                    "Host stopped before this job finished",
                )),
            )
            .await?;
        }
        Ok(())
    }
    pub async fn SettleSession(&self, Id: &str) -> Result<()> {
        let State = self.Session(Id).await?.State;
        if !matches!(State, SessionState::Closing | SessionState::Pausing) {
            return Ok(());
        }
        let Active:i64=sqlx::query_scalar("SELECT COUNT(*) FROM Runs WHERE SessionId=? AND State IN ('Queued','Running','AwaitingPermission')").bind(Id).fetch_one(&self.Pool).await.map_err(Database)?;
        if Active == 0
            && (State == SessionState::Pausing
                || (self.ActiveJobs(Some(Id), None).await?.is_empty()
                    && !sqlx::query_scalar::<_, bool>("SELECT EXISTS(SELECT 1 FROM AgentExecutions WHERE SessionId=? AND State IN ('Queued','Running','WaitingApproval','Paused'))")
                        .bind(Id).fetch_one(&self.Pool).await.map_err(Database)?))
        {
            self.SetSessionState(
                Id,
                if State == SessionState::Pausing {
                    SessionState::Paused
                } else {
                    SessionState::Closed
                },
            )
            .await?;
        }
        Ok(())
    }
}
fn ValidateOutcome(Outcome: &JobOutcome) -> Result<()> {
    ValidateDocument("JobOutcome", &json!(Outcome))
        .map_err(|Error| Fault::New("Job.Outcome", Error))?;
    if Encode(Outcome)?.len() > crate::Limits::JobOutcomeBytes {
        return Err(Fault::New(
            "Job.OutcomeLimit",
            format!(
                "Job outcome exceeds {}; use artifacts",
                ArmillaryCore::Limits::ByteSize(crate::Limits::JobOutcomeBytes)
            ),
        ));
    }
    Ok(())
}
fn ValidateAdmission(Admission: &JobAdmission) -> Result<()> {
    ValidateDocument("JobAdmission", &json!(Admission))
        .map_err(|Error| Fault::New("Job.Admission", Error))?;
    if Admission.HolderJobId.is_some() != (Admission.Holder == Some(JobAdmissionHolder::Job)) {
        return Err(Fault::New(
            "Job.Admission",
            "A holding Job is named only for a Job of the same Session",
        ));
    }
    Ok(())
}
