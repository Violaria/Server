//! Node-local activity and conversation, separate from the owning Session Run.
use super::*;
use ArmillaryServerPorts::{AgentJournal, AgentState, ModelOutput, Workflow::NodeContext};
pub(crate) mod Approvals;
mod Model;
mod Reconcile;
mod StepWrites;
pub(super) use Approvals::{ApprovalRow, ExpireApprovals};

pub struct StepJournal {
    Store: Store,
    Context: NodeContext,
    ModelRequest: Value,
}
impl Store {
    /// Step progress belongs to the workflow Job.
    ///
    /// ```compile_fail,E0277
    /// async fn Parent(Store: &ArmillaryStore::Store, Context: ArmillaryServerPorts::Workflow::NodeContext) {
    ///     let Step = Store.WorkflowJournal(Context, None, serde_json::Value::Null).await.unwrap();
    ///     let _: &dyn ArmillaryServerPorts::RunJournal = Step.as_ref();
    /// }
    /// ```
    ///
    /// ```compile_fail,E0277
    /// async fn Compact(Store: &ArmillaryStore::Store, Context: ArmillaryServerPorts::Workflow::NodeContext) {
    ///     let Step = Store.WorkflowJournal(Context, None, serde_json::Value::Null).await.unwrap();
    ///     let _: &dyn ArmillaryServerPorts::CompactionJournal = Step.as_ref();
    /// }
    /// ```
    pub async fn WorkflowJournal(
        &self,
        Context: NodeContext,
        Input: Option<&str>,
        ModelRequest: Value,
    ) -> Result<Arc<StepJournal>> {
        let Journal = Arc::new(StepJournal {
            Store: self.clone(),
            Context,
            ModelRequest,
        });
        Journal.Ready().await?;
        {
            let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
            Journal.Guard(&mut Transaction).await?;
            let Session = &Journal.Context.Session;
            crate::PrivateMemory::Register(
                &mut Transaction,
                &Session.Snapshot,
                &Session.SessionId,
                &Session.RunId,
            )
            .await?;
            Transaction.Commit().await.map_err(Database)?;
        }
        if let Some(Input) = Input {
            let Message = Message {
                Native: None,
                Skill: None,
                Source: None,
                Id: "Input".into(),
                Role: "User".into(),
                Blocks: vec![ContentBlock {
                    Kind: "Text".into(),
                    Text: Some(Input.into()),
                    ToolCall: None,
                    ToolResult: None,
                    Artifact: None,
                    NativeTool: None,
                }],
            };
            Journal.AppendMessage(&Message).await?;
        }
        Ok(Journal)
    }
    pub async fn WorkflowActivities(
        &self,
        Session: &str,
        Job: &str,
        Path: &str,
        After: u64,
    ) -> Result<WorkflowActivityPage> {
        let After = i64::try_from(After)
            .map_err(|_| Fault::New("Workflow.Cursor", "Activity cursor is out of range"))?;
        let Owner: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM WorkflowSteps w JOIN Jobs j ON j.Id=w.JobId WHERE j.Id=? AND j.SessionId=? AND j.ExecutionClass='Workflow' AND w.StepPath=?)").bind(Job).bind(Session).bind(Path).fetch_one(&self.Pool).await.map_err(Database)?;
        if !Owner {
            return Err(Fault::New(
                "Workflow.NotFound",
                "Workflow step is absent or belongs to another Session",
            ));
        }
        let Rows = sqlx::query("SELECT * FROM WorkflowActivities WHERE JobId=? AND StepPath=? AND Sequence>? ORDER BY Sequence LIMIT 9").bind(Job).bind(Path).bind(After).fetch_all(&self.Pool).await.map_err(Database)?;
        let mut Items = Vec::new();
        for Row in Rows.iter().take(8) {
            Items.push(self.ActivityView(Row).await?);
        }
        let Cursor = PageCursor(Items.last().map(|Value| Value.Sequence.clone()), After);
        Ok(WorkflowActivityPage {
            Items,
            NextCursor: Cursor,
            Complete: Rows.len() <= 8,
        })
    }
    pub async fn WorkflowTranscript(
        &self,
        Session: &str,
        Job: &str,
        Path: &str,
    ) -> Result<Vec<Message>> {
        self.WorkflowActivities(Session, Job, Path, 0).await?;
        Transcript(&self.Pool, Job, Path).await
    }
    async fn ActivityView(&self, Row: &SqliteRow) -> Result<WorkflowActivity> {
        let mut View = Activity(Row)?;
        if let Some(Id) = Row.get::<Option<String>, _>("ApprovalId") {
            View.Approval = Some(self.WorkflowApproval(&Id).await?);
        }
        Ok(View)
    }
}
fn Activity(Row: &SqliteRow) -> Result<WorkflowActivity> {
    Ok(WorkflowActivity {
        Sequence: Row.get::<i64, _>("Sequence").to_string(),
        Id: Row.get("Id"),
        StepPath: Row.get("StepPath"),
        Attempt: Row.get::<i64, _>("Attempt") as u64,
        Kind: Decode(&Encode(&Row.get::<String, _>("Kind"))?)?,
        State: Decode(&Encode(&Row.get::<String, _>("State"))?)?,
        Request: Decode(Row.get("Request"))?,
        Result: Row
            .get::<Option<String>, _>("Result")
            .map(|Encoded| Decode(&Encoded))
            .transpose()?,
        ReservedTokens: (Row.get::<String, _>("Kind") == "Model")
            .then(|| Row.get::<i64, _>("ReservedTokens") as u64),
        OutputTokens: Row
            .get::<Option<i64>, _>("OutputTokens")
            .map(|Value| Value as u64),
        StartedAt: Row.get("StartedAt"),
        UpdatedAt: Row.get("UpdatedAt"),
        SideEffect: (Row.get::<String, _>("Kind") == "Tool")
            .then(|| Decode(&Encode(&Row.get::<String, _>("SideEffect"))?))
            .transpose()?,
        Preview: Row
            .get::<Option<String>, _>("Preview")
            .map(|Value| Decode(&Value))
            .transpose()?,
        Approval: None,
        ReconciliationRequired: (Row.get::<String, _>("State") == "Interrupted"
            && Row.get::<String, _>("SideEffect") != "None"
            && Row.get::<i64, _>("Dispatched") == 1
            && Row.get::<Option<String>, _>("Result").is_none())
        .then_some(true),
        ReconciliationNote: Row.get("ReconciliationNote"),
    })
}
async fn Transcript(Pool: &SqlitePool, Job: &str, Path: &str) -> Result<Vec<Message>> {
    let Rows: Vec<String> = sqlx::query_scalar(
        "SELECT Body FROM WorkflowMessages WHERE JobId=? AND StepPath=? ORDER BY Ordinal",
    )
    .bind(Job)
    .bind(Path)
    .fetch_all(Pool)
    .await
    .map_err(Database)?;
    Rows.iter().map(|Encoded| Decode(Encoded)).collect()
}
impl StepJournal {
    pub fn GatewayAuthority(&self) -> ArmillaryServerPorts::Gateway::Ledger::DispatchAuthority {
        ArmillaryServerPorts::Gateway::Ledger::DispatchAuthority {
            Owner: GatewayCallOwner::Workflow(GatewayWorkflowOwner {
                Kind: "Workflow".into(),
                SessionId: self.Context.Session.SessionId.clone(),
                JobId: self.Context.WorkflowId.clone(),
                StepId: self.Context.StepPath.clone(),
            }),
            Fence: Some(GatewayExecutionFence {
                Kind: "Workflow".into(),
                Epoch: self.Context.Attempt,
            }),
        }
    }

    fn Scope(&self) -> crate::ActivityLog::ActivityScope<'_> {
        crate::ActivityLog::ActivityScope::Workflow {
            Job: &self.Context.WorkflowId,
            Path: &self.Context.StepPath,
        }
    }
    async fn Ready(&self) -> Result<()> {
        // Readiness is a function of the Session state and the Job record.
        let mut Session = self
            .Store
            .Subscribe(Topic::Session(self.Context.Session.SessionId.clone()))
            .await?;
        let mut Jobs = self.Store.Subscribe(Topic::Jobs).await?;
        loop {
            if self.Context.Session.Control.Cancel.is_cancelled() {
                return Err(Fault::Cancelled());
            }
            if self
                .Store
                .WorkflowReady(&self.Context.Session.SessionId, &self.Context.WorkflowId)
                .await?
            {
                return Ok(());
            }
            tokio::select! {_=Session.Changed()=>{},_=Jobs.Changed()=>{},_=self.Context.Session.Control.Cancel.cancelled()=>return Err(Fault::Cancelled())}
        }
    }
    async fn Guard(&self, Transaction: &mut Transaction<'_, Sqlite>) -> Result<()> {
        if self.Context.Session.Control.Cancel.is_cancelled() {
            return Err(Fault::Cancelled());
        }
        let State:Option<String> = sqlx::query_scalar("SELECT s.State FROM Sessions s JOIN Jobs j ON j.SessionId=s.Id JOIN WorkflowSteps w ON w.JobId=j.Id WHERE s.Id=? AND j.Id=? AND j.State='Running' AND j.CancelRequested=0 AND w.StepPath=? AND w.Attempt=? AND w.State='Running'")
            .bind(&self.Context.Session.SessionId).bind(&self.Context.WorkflowId).bind(&self.Context.StepPath).bind(self.Context.Attempt as i64).fetch_optional(&mut **Transaction).await.map_err(Database)?;
        match State.as_deref() {
            Some("Active") => Ok(()),
            Some("Paused" | "Pausing") => Err(Fault::New("Workflow.Paused", "Session is paused")),
            _ => Err(Fault::New(
                "Workflow.OwnerInactive",
                "Workflow step cannot dispatch",
            )),
        }
    }
    async fn RecordMessage(
        &self,
        Transaction: &mut Transaction<'_, Sqlite>,
        Message: &Message,
    ) -> Result<()> {
        crate::Native::ValidateTransaction(Transaction, &self.Context.Session.SessionId, Message)
            .await?;
        ArmillaryProtocol::ValidateDocument("Message", &json!(Message))
            .map_err(|Error| Fault::New("Workflow.Message", Error))?;
        let Body = Encode(Message)?;
        if let Some(Saved) = sqlx::query_scalar::<_, String>(
            "SELECT Body FROM WorkflowMessages WHERE JobId=? AND StepPath=? AND Id=?",
        )
        .bind(&self.Context.WorkflowId)
        .bind(&self.Context.StepPath)
        .bind(&Message.Id)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?
        {
            if Saved == Body {
                return Ok(());
            }
            return Err(Fault::New(
                "Workflow.MessageConflict",
                "Agent message identity changed",
            ));
        }
        let Used:i64=sqlx::query_scalar("SELECT coalesce(sum(length(CAST(Body AS BLOB))),0) FROM WorkflowMessages WHERE JobId=? AND StepPath=?").bind(&self.Context.WorkflowId).bind(&self.Context.StepPath).fetch_one(&mut **Transaction).await.map_err(Database)?;
        if Used as usize + Body.len() > crate::Limits::AgentTranscriptBytes {
            return Err(Fault::New(
                "Workflow.TranscriptLimit",
                format!(
                    "Agent transcript exceeds {}",
                    ArmillaryServerPorts::Limits::ByteSize(crate::Limits::AgentTranscriptBytes)
                ),
            ));
        }
        sqlx::query("INSERT INTO WorkflowMessages(JobId,StepPath,Id,Body) VALUES(?,?,?,?)")
            .bind(&self.Context.WorkflowId)
            .bind(&self.Context.StepPath)
            .bind(&Message.Id)
            .bind(Body)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Ok(())
    }
    async fn Notice(
        &self,
        Transaction: &mut Transaction<'_, Sqlite>,
        Kind: &str,
        Id: &str,
    ) -> Result<()> {
        let Sequence:i64=sqlx::query_scalar("SELECT Sequence FROM WorkflowActivities WHERE JobId=? AND StepPath=? AND Kind=? AND Id=?").bind(&self.Context.WorkflowId).bind(&self.Context.StepPath).bind(Kind).bind(Id).fetch_one(&mut **Transaction).await.map_err(Database)?;
        EventTransaction(Transaction,&self.Context.Session.SessionId,None,None,"Extension.Job.WorkflowActivity",json!({"JobId":self.Context.WorkflowId,"StepPath":self.Context.StepPath,"Sequence":Sequence.to_string()})).await?;
        Ok(())
    }
}
