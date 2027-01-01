//! Session records, their consistent snapshot and their event log.
use super::*;

impl Store {
    pub async fn CreateSession(
        &self,
        Key: &str,
        Workspace: &str,
        Snapshot: &SessionSnapshot,
        Terms: &SessionTerms,
    ) -> Result<SessionView> {
        self.CreateBoundSession(Key, Workspace, Snapshot, Terms, None)
            .await
    }
    pub async fn CreateBoundSession(
        &self,
        Key: &str,
        Workspace: &str,
        Snapshot: &SessionSnapshot,
        Terms: &SessionTerms,
        Binding: Option<&SandboxBinding>,
    ) -> Result<SessionView> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        InsertSession(&mut Transaction, Key, Workspace, Snapshot, Terms, Binding).await?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.Session(Key).await
    }
    /// Whether a Session still holds work that needs a decision: an approval,
    /// or a Run, Job or Agent execution awaiting reconciliation.
    pub async fn SessionAwaitsDecision(&self, Key: &str) -> Result<bool> {
        sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM Runs WHERE SessionId=?1 AND State IN ('AwaitingPermission','ReconcileRequired'))
               OR EXISTS(SELECT 1 FROM Jobs WHERE SessionId=?1 AND State='ReconcileRequired')
               OR EXISTS(SELECT 1 FROM AgentExecutions WHERE SessionId=?1 AND State IN ('WaitingApproval','ReconcileRequired'))",
        )
        .bind(Key)
        .fetch_one(&self.Pool)
        .await
        .map_err(Database)
    }
    pub async fn SessionExists(&self, Key: &str) -> Result<bool> {
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Sessions WHERE Id=?)")
            .bind(Key)
            .fetch_one(&self.Pool)
            .await
            .map_err(Database)
    }
    pub async fn Session(&self, Key: &str) -> Result<SessionView> {
        let mut Connection = self.Pool.acquire().await.map_err(Database)?;
        self.SessionWithin(&mut Connection, Key).await
    }
    pub(crate) async fn SessionWithin(
        &self,
        Connection: &mut sqlx::SqliteConnection,
        Key: &str,
    ) -> Result<SessionView> {
        let Row = sqlx::query(concat!(
            "SELECT ",
            SessionColumns!(),
            " FROM Sessions WHERE Id=?"
        ))
        .bind(Key)
        .fetch_optional(Connection)
        .await
        .map_err(Database)?
        .ok_or_else(|| Fault::New("Session.NotFound", "Session does not exist"))?;
        self.SessionView(&Row)
    }
    fn SessionView(&self, Row: &SqliteRow) -> Result<SessionView> {
        let mut View = SessionRow(Row)?;
        if let Some(Place) = &mut View.Folder {
            Place.Online = self.Online(&Place.Folder.DeviceId);
        }
        Ok(View)
    }
    pub async fn Sessions(&self) -> Result<Vec<SessionView>> {
        sqlx::query(concat!(
            "SELECT ",
            SessionColumns!(),
            " FROM Sessions ORDER BY CreatedAt,Id"
        ))
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?
        .iter()
        .map(|Row| self.SessionView(Row))
        .collect()
    }
    pub async fn SessionSnapshot(&self, Key: &str) -> Result<SessionSnapshot> {
        let Body: Option<String> = sqlx::query_scalar("SELECT Snapshot FROM Sessions WHERE Id=?")
            .bind(Key)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)?;
        Decode(&Body.ok_or_else(|| Fault::New("Session.NotFound", "Session does not exist"))?)
    }
    pub async fn Snapshot(&self, Key: &str) -> Result<Value> {
        // One read transaction pins a consistent state/event prefix under WAL.
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Row = sqlx::query(concat!(
            "SELECT ",
            SessionColumns!(),
            ",Snapshot FROM Sessions WHERE Id=?"
        ))
        .bind(Key)
        .fetch_optional(&mut *Transaction)
        .await
        .map_err(Database)?
        .ok_or_else(|| Fault::New("Session.NotFound", "Session does not exist"))?;
        let Session = self.SessionView(&Row)?;
        let Runs = sqlx::query(concat!(
            "SELECT ",
            RunColumns!(),
            " FROM Runs WHERE SessionId=? ORDER BY CreatedAt,Id"
        ))
        .bind(Key)
        .fetch_all(&mut *Transaction)
        .await
        .map_err(Database)?;
        let Runs: Vec<_> = Runs.iter().map(RunRow).collect::<Result<_>>()?;
        let Messages: Vec<String> =
            sqlx::query_scalar("SELECT Body FROM Messages WHERE SessionId=? ORDER BY Ordinal")
                .bind(Key)
                .fetch_all(&mut *Transaction)
                .await
                .map_err(Database)?;
        let Messages: Vec<Value> = Messages
            .iter()
            .map(|Encoded| Decode(Encoded))
            .collect::<Result<_>>()?;
        let Approvals = sqlx::query(
            "SELECT Id,SessionId,RunId,Body,State,Decider,Hook FROM Approvals WHERE SessionId=? ORDER BY Id",
        )
        .bind(Key)
        .fetch_all(&mut *Transaction)
        .await
        .map_err(Database)?;
        let mut Approvals: Vec<_> = Approvals.iter().map(ApprovalRow).collect::<Result<_>>()?;
        let Rows = sqlx::query("SELECT Id,SessionId,RunId,Body,State,Decider,Hook,JobId,StepPath,Attempt FROM WorkflowApprovals WHERE SessionId=? ORDER BY Id")
            .bind(Key)
            .fetch_all(&mut *Transaction)
            .await
            .map_err(Database)?;
        Approvals.extend(
            Rows.iter()
                .map(Activities::ApprovalRow)
                .collect::<Result<Vec<_>>>()?,
        );
        let mut Config: Value = Decode(Row.get("Snapshot"))?;
        let Jobs =
            sqlx::query("SELECT Id,SessionId,RunId,CallId,Kind,State,CreatedAt,UpdatedAt,OutputCursor,OutputTruncated,CancelRequested,Admission FROM Jobs WHERE SessionId=? ORDER BY Ordinal DESC LIMIT 100")
                .bind(Key)
                .fetch_all(&mut *Transaction)
                .await
                .map_err(Database)?;
        let Jobs: Vec<_> = Jobs.iter().map(Jobs::Summary).collect::<Result<_>>()?;
        let Measurement: Option<(String, Option<String>)> = sqlx::query_as(
            "SELECT measured.Payload, (SELECT composition.Payload FROM Events composition
                WHERE composition.SessionId=measured.SessionId AND composition.Kind=?2
                  AND composition.Sequence<measured.Sequence
                  AND json_extract(composition.Payload,'$.RequestId')=json_extract(measured.Payload,'$.RequestId')
                ORDER BY composition.Sequence DESC LIMIT 1)
             FROM Events measured WHERE measured.SessionId=?1 AND measured.Kind='Extension.Context.Measured'
             ORDER BY measured.Sequence DESC LIMIT 1",
        )
        .bind(Key)
        .bind(ArmillaryServerPorts::Context::InputCompositionEvent)
        .fetch_optional(&mut *Transaction)
        .await
        .map_err(Database)?;
        let SourceContext: Option<String> = sqlx::query_scalar("SELECT json_extract(Snapshot,'$.SourceMemoryContext') FROM Runs WHERE SessionId=? AND json_type(Snapshot,'$.SourceMemoryContext')='object' ORDER BY rowid DESC LIMIT 1")
            .bind(Key).fetch_optional(&mut *Transaction).await.map_err(Database)?;
        let Compaction = Compaction::Latest(&mut Transaction, Key).await?;
        let Automatic = AutomaticCompaction::Status(&mut Transaction, Key).await?;
        let Settings =
            crate::StoredSessionSettings::SettingsTransaction(&mut Transaction, Key).await?;
        if let Some(Sources) = Config.get_mut("Settings").filter(|Field| !Field.is_null()) {
            let mut Layers = serde_json::from_value(Sources.take()).map_err(Database)?;
            ArmillaryServerPorts::Layers::RecordSession(&mut Layers, Key, &Settings);
            *Sources = json!(Layers);
        }
        let TaskMemo = crate::StoredTaskMemos::Latest(&mut Transaction, Key).await?;
        // Each spoken reply the user cut short, on the Run's last assistant message.
        let Cuts: Vec<(String, Option<String>)> = sqlx::query_as(
            "SELECT e.Payload, (SELECT m.Id FROM Messages m WHERE m.SessionId=e.SessionId AND m.RunId=e.RunId
                AND json_extract(m.Body,'$.Role')='Assistant' ORDER BY m.Ordinal DESC LIMIT 1)
             FROM Events e WHERE e.SessionId=? AND e.Kind='Extension.Voice.Interrupted' ORDER BY e.Sequence",
        )
        .bind(Key)
        .fetch_all(&mut *Transaction)
        .await
        .map_err(Database)?;
        Transaction.commit().await.map_err(Database)?;
        let mut Value = json!({"Cursor":Session.Cursor,"Session":Session,"Runs":Runs,"Messages":Messages,"Approvals":Approvals,"ConfigSnapshot":Config,"Settings":Settings});
        if let Some(Context) = SourceContext {
            Value["SourceMemoryContext"] = Decode::<Value>(&Context)?;
        }
        if let Some(State) = Automatic {
            Value["AutomaticCompaction"] = json!(State);
        }
        if let Some(Memo) = TaskMemo {
            Value["TaskMemo"] = json!(Memo);
        }
        if let Some((Checkpoint, _)) = Compaction {
            Value["Compaction"] = json!(Checkpoint);
        }
        if !Jobs.is_empty() {
            Value["Jobs"] = json!(Jobs);
        }
        let mut VoiceCuts = vec![];
        for (Payload, Message) in Cuts {
            let mut Cut: Value = Decode(&Payload)?;
            if let Some(Message) = Message {
                Cut["MessageId"] = json!(Message);
                VoiceCuts.push(Cut);
            }
        }
        if !VoiceCuts.is_empty() {
            Value["VoiceCuts"] = json!(VoiceCuts);
        }
        if let Some((Measurement, Composition)) = Measurement {
            Value["ContextMeasurement"] = Decode::<Value>(&Measurement)?;
            if let Some(Composition) = Composition {
                Value["ContextInputComposition"] =
                    json!(Decode::<ContextInputComposition>(&Composition)?);
            }
        }
        Ok(Value)
    }
    pub async fn SetSessionState(&self, Key: &str, State: SessionState) -> Result<SessionView> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Current: Option<String> = sqlx::query_scalar("SELECT State FROM Sessions WHERE Id=?")
            .bind(Key)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
        let Current =
            Current.ok_or_else(|| Fault::New("Session.NotFound", "Session does not exist"))?;
        let Next = Wire(&State)?;
        let Allowed = Current == Next
            || match Current.as_str() {
                "Active" => ["Pausing", "Paused", "Closing"].contains(&Next.as_str()),
                "Pausing" => ["Paused", "Active", "Closing"].contains(&Next.as_str()),
                "Paused" => ["Active", "Closing"].contains(&Next.as_str()),
                "Closing" => Next == "Closed",
                _ => false,
            };
        if !Allowed {
            return Err(Fault::New(
                "Session.InvalidTransition",
                "Session state transition is not allowed",
            )
            .Param("State", Current));
        }
        if Next == "Closing" || Next == "Closed" {
            Crons::CloseCronsTransaction(&mut Transaction, Key).await?;
            Inputs::WithdrawPendingTransaction(&mut Transaction, Key).await?;
        }
        if Current != Next {
            sqlx::query("UPDATE Sessions SET State=? WHERE Id=?")
                .bind(&Next)
                .bind(Key)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
            EventTransaction(
                &mut Transaction,
                Key,
                None,
                None,
                "Session.State",
                json!({"State":Next}),
            )
            .await?;
        }
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.Session(Key).await
    }
    pub async fn Events(&self, Session: &str, After: u64, Limit: u32) -> Result<Vec<Event>> {
        let Row = sqlx::query("SELECT Seq,RetainedAfter FROM Sessions WHERE Id=?")
            .bind(Session)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)?
            .ok_or_else(|| Fault::New("Session.NotFound", "Session does not exist"))?;
        if After < Row.get::<i64, _>("RetainedAfter") as u64 {
            return Err(Fault::New(
                "Events.ResetRequired",
                "Event cursor has expired; fetch a new snapshot",
            ));
        }
        if After > Row.get::<i64, _>("Seq") as u64 {
            return Err(Fault::New(
                "Events.InvalidCursor",
                "Event cursor is ahead of the Session",
            ));
        }
        let Rows = sqlx::query(
            "SELECT SessionId,Sequence,RunId,CallId,Kind,Payload,Actor FROM Events WHERE SessionId=? AND Sequence>? ORDER BY Sequence LIMIT ?",
        )
        .bind(Session)
        .bind(i64::try_from(After).map_err(Database)?)
        .bind(Limit.min(LimitEventPage as u32))
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?;
        Rows.iter().map(EventRow).collect()
    }
    pub async fn PruneEvents(&self, Session: &str, Through: u64) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Seq: i64 = sqlx::query_scalar("SELECT Seq FROM Sessions WHERE Id=?")
            .bind(Session)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        if Through > Seq as u64 {
            return Err(Fault::New(
                "Events.InvalidCursor",
                "Cannot prune beyond current cursor",
            ));
        }
        sqlx::query("DELETE FROM Events WHERE SessionId=? AND Sequence<=?")
            .bind(Session)
            .bind(Through as i64)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        sqlx::query("UPDATE Sessions SET RetainedAfter=MAX(RetainedAfter,?) WHERE Id=?")
            .bind(Through as i64)
            .bind(Session)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}
pub(crate) fn SessionRow(Row: &SqliteRow) -> Result<SessionView> {
    Ok(SessionView {
        Archived: Some(Row.get("Archived")),
        Anonymous: Row
            .try_get::<bool, _>("Anonymous")
            .ok()
            .filter(|Anonymous| *Anonymous),
        Id: Row.get("Id"),
        State: Decode(&Encode(&Row.get::<String, _>("State"))?)?,
        Recipe: VersionRef {
            Id: Row.try_get("RecipeId").map_err(Database)?,
            Revision: u64::try_from(Row.try_get::<i64, _>("RecipeRevision").map_err(Database)?)
                .map_err(Database)?,
        },
        WorkspaceId: Row.get("WorkspaceId"),
        CreatedAt: Row.get("CreatedAt"),
        Cursor: Row.get::<i64, _>("Seq").to_string(),
        Lifetime: Decode(&Encode(&Row.get::<String, _>("Lifetime"))?)?,
        Activity: Decode(&Encode(&Row.get::<String, _>("Activity"))?)?,
        Model: Row
            .get::<Option<String>, _>("Model")
            .map(|Text| Decode(&Text))
            .transpose()?,
        Controls: Row
            .get::<Option<String>, _>("Controls")
            .map(|Text| Decode(&Text))
            .transpose()?,
        Name: Row.get("Name"),
        Messages: Row
            .try_get::<String, _>("MessageMode")
            .ok()
            .map(|Mode| Decode(&Encode(&Mode)?))
            .transpose()?,
        Tags: Row
            .get::<Option<String>, _>("Tags")
            .map(|Text| Decode(&Text))
            .transpose()?,
        Folder: Row
            .get::<Option<String>, _>("Folder")
            .map(|Text| Decode(&Text))
            .transpose()?,
        Worktree: Row
            .get::<Option<String>, _>("Worktree")
            .map(|Text| Decode(&Text))
            .transpose()?,
        ApprovalMode: Some(
            Row.try_get::<Option<String>, _>("ApprovalMode")
                .ok()
                .flatten()
                .map(|Text| Decode(&Text))
                .transpose()?
                .unwrap_or_else(crate::ApprovalModes::AskMode),
        ),
    })
}
pub(crate) fn EventRow(Row: &SqliteRow) -> Result<Event> {
    let Sequence = Row.get::<i64, _>("Sequence").to_string();
    let Session: String = Row.get("SessionId");
    Ok(Event {
        Actor: Row
            .get::<Option<&str>, _>("Actor")
            .map(Decode)
            .transpose()?,
        ProtocolVersion: ProtocolVersion::V3Dot0,
        EventId: format!("{Session}:{Sequence}"),
        SessionId: Session,
        RunId: Row.get("RunId"),
        CallId: Row.get("CallId"),
        Sequence,
        Type: Row.get("Kind"),
        Payload: Decode(Row.get("Payload"))?,
    })
}

/// What a Session is created with besides its frozen configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct SessionTerms {
    pub Lifetime: SessionLifetime,
    /// The Route a client chose as the primary model.
    pub Model: Option<VersionRef>,
    /// Control values stated at creation.
    pub Controls: Option<ArmillaryServerPorts::ModelControls::ControlValues>,
    /// The principal that created the Session; absent for the local owner.
    pub PrincipalId: Option<String>,
    /// The worktree the Session takes as its directory.
    pub WorktreeId: Option<String>,
    /// The Session is hidden from lists and deleted when it closes.
    pub Anonymous: bool,
}
impl SessionTerms {
    /// A Session that stays open until closed, with the Recipe's own model.
    pub fn Persistent() -> Self {
        Self {
            Lifetime: SessionLifetime::Persistent,
            Model: None,
            Controls: None,
            PrincipalId: None,
            WorktreeId: None,
            Anonymous: false,
        }
    }
}

/// Records a new active Session and its state event inside the caller's
/// write transaction.
pub(crate) async fn InsertSession(
    Transaction: &mut Transaction<'_, Sqlite>,
    Key: &str,
    Workspace: &str,
    Snapshot: &SessionSnapshot,
    Terms: &SessionTerms,
    Binding: Option<&SandboxBinding>,
) -> Result<()> {
    if let Some(Worktree) = &Terms.WorktreeId {
        crate::Worktrees::TakeWorktree(Transaction, Worktree, Workspace).await?;
    }
    sqlx::query("INSERT INTO Sessions(Id,State,WorkspaceId,Snapshot,Lifetime,Model,Controls,PrincipalId,WorktreeId,Anonymous) VALUES(?,'Active',?,?,?,?,?,?,?,?)")
        .bind(Key)
        .bind(Workspace)
        .bind(Encode(Snapshot)?)
        .bind(Wire(&Terms.Lifetime)?)
        .bind(Terms.Model.as_ref().map(Encode).transpose()?)
        .bind(Terms.Controls.as_ref().map(Encode).transpose()?)
        .bind(&Terms.PrincipalId)
        .bind(&Terms.WorktreeId)
        .bind(Terms.Anonymous)
        .execute(&mut **Transaction)
        .await
        .map_err(crate::Worktrees::HolderFault)?;
    SandboxSessions::Admit(Transaction, Key, Workspace, Binding).await?;
    EventTransaction(
        Transaction,
        Key,
        None,
        None,
        "Session.State",
        json!({"State":"Active"}),
    )
    .await
}
