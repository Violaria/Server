use super::*;

fn InputRow(Row: &SqliteRow) -> Result<SessionInput> {
    Ok(SessionInput {
        Actor: Row
            .get::<Option<&str>, _>("Actor")
            .map(Decode)
            .transpose()?,
        Id: Row.get("Id"),
        SessionId: Row.get("SessionId"),
        Request: Decode(&Row.get::<String, _>("Request"))?,
        State: Decode(&format!("\"{}\"", Row.get::<String, _>("State")))?,
        CreatedAt: Row.get("CreatedAt"),
        Source: Row
            .get::<Option<String>, _>("Source")
            .map(|Encoded| Decode(&Encoded))
            .transpose()?,
        RunId: Row.get("RunId"),
        MessageId: Row.get("MessageId"),
    })
}
impl Store {
    pub async fn Input(&self, Session: &str, Id: &str) -> Result<SessionInput> {
        let Row = sqlx::query("SELECT * FROM SessionInputs WHERE SessionId=? AND Id=?")
            .bind(Session)
            .bind(Id)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)?
            .ok_or_else(|| Fault::New("Input.NotFound", "Input does not exist in this Session"))?;
        InputRow(&Row)
    }
    pub async fn Inputs(&self, Session: &str) -> Result<SessionInputList> {
        // One snapshot: a Run that starts between two reads would take the pending
        // message and then count among the Runs that make it wait.
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let View = self.SessionWithin(&mut Transaction, Session).await?;
        let Pending = sqlx::query(
            "SELECT * FROM SessionInputs WHERE SessionId=? AND State='Pending' ORDER BY Ordinal",
        )
        .bind(Session)
        .fetch_all(&mut *Transaction)
        .await
        .map_err(Database)?
        .iter()
        .map(InputRow)
        .collect::<Result<Vec<_>>>()?;
        let Recent = sqlx::query("SELECT * FROM SessionInputs WHERE SessionId=? AND State!='Pending' ORDER BY Ordinal DESC LIMIT 50")
            .bind(Session).fetch_all(&mut *Transaction).await.map_err(Database)?.iter().map(InputRow).collect::<Result<Vec<_>>>()?;
        let mut BlockedReason =
            if matches!(View.State, SessionState::Paused | SessionState::Pausing) {
                Some("Session.Paused".into())
            } else {
                sqlx::query_scalar("SELECT Reason FROM InputQueueBlocks WHERE SessionId=?")
                    .bind(Session)
                    .fetch_optional(&mut *Transaction)
                    .await
                    .map_err(Database)?
            };
        if BlockedReason.is_none()
            && !Pending.is_empty()
            && Pending.iter().all(crate::IsMessage)
            && View.Activity == ArmillaryProtocol::SessionActivity::Idle
        {
            BlockedReason = crate::SessionMessages::WaitWithin(&mut Transaction, Session)
                .await?
                .map(Into::into);
        }
        Ok(SessionInputList {
            Pending,
            Recent,
            BlockedReason,
        })
    }
    pub async fn LookupInput(
        &self,
        Session: &str,
        Key: &str,
        Request: &SessionInputRequest,
    ) -> Result<Option<SessionInput>> {
        crate::RequireIdempotencyKey(Key)?;
        let Row = sqlx::query("SELECT * FROM SessionInputs WHERE SessionId=? AND IdemKey=?")
            .bind(Session)
            .bind(Key)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)?;
        Row.map(|Row| {
            let Item = InputRow(&Row)?;
            if &Item.Request != Request {
                return Err(Fault::New(
                    "Idempotency.Conflict",
                    "Input key was used with a different request",
                ));
            }
            Ok(Item)
        })
        .transpose()
    }
    pub async fn EnqueueInput(
        &self,
        Session: &str,
        Key: &str,
        Request: &SessionInputRequest,
    ) -> Result<SessionInput> {
        self.EnqueueInputWithSnapshot(Session, Key, Request, None, None)
            .await
    }
    pub async fn EnqueueInputWithSnapshot(
        &self,
        Session: &str,
        Key: &str,
        Request: &SessionInputRequest,
        Current: Option<&SessionSnapshot>,
        Caller: Option<&ArmillaryServerPorts::Principals::Caller>,
    ) -> Result<SessionInput> {
        ValidateDocument(
            "SessionInputRequest",
            &serde_json::to_value(Request).map_err(Database)?,
        )
        .map_err(|Error| Fault::New("Request.Invalid", Error))?;
        if Request.Input.trim().is_empty() || Request.Input.len() > crate::Limits::SessionInputBytes
        {
            return Err(Fault::New(
                "Input.Invalid",
                format!(
                    "Input must be nonblank and at most {} UTF-8 bytes",
                    crate::Limits::SessionInputBytes
                ),
            ));
        }
        let Guard = self.Write.Lock().await;
        if let Some(Item) = self.LookupInput(Session, Key, Request).await? {
            return Ok(Item);
        }
        let Pinned;
        let Snapshot = match Current {
            Some(Snapshot) => Snapshot,
            None => {
                Pinned = self.SessionSnapshot(Session).await?;
                &Pinned
            }
        };
        ArmillaryServerPorts::Skills::Selected(
            Snapshot,
            &Request.Input,
            Request.Skill.as_ref(),
            Session,
            false,
        )?;
        let mut Transaction = Guard.Begin(&self.Pool).await.map_err(Database)?;
        let State: Option<String> = sqlx::query_scalar("SELECT State FROM Sessions WHERE Id=?")
            .bind(Session)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
        match State.as_deref() {
            None => return Err(Fault::New("Session.NotFound", "Session does not exist")),
            Some("Active" | "Paused" | "Pausing") => (),
            _ => {
                return Err(Fault::New(
                    "Session.NotActive",
                    "Session is closing or closed",
                ));
            }
        }
        let Count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM SessionInputs WHERE SessionId=? AND State='Pending'",
        )
        .bind(Session)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
        if Count >= crate::Limits::SessionPendingInputs {
            return Err(Capacity());
        }
        // Attachments are checked when queued so a foreign or unsupported artifact fails now, not at dispatch.
        crate::Artifacts::AttachmentBlocks(&mut Transaction, Session, Request.Attachments.as_ref())
            .await?;
        let Id = Id();
        sqlx::query("INSERT INTO SessionInputs(Id,SessionId,IdemKey,Request,State,Actor,Authority,AdmittedAccess) VALUES(?,?,?,?,'Pending',?5,?5,?6)")
            .bind(&Id).bind(Session).bind(Key).bind(Encode(Request)?).bind(Caller.map(|C| Encode(&C.Actor())).transpose()?).bind(Caller.and_then(|C| C.Access()).map(Encode).transpose()?).execute(&mut **Transaction).await.map_err(Database)?;
        EventTransaction(
            &mut Transaction,
            Session,
            None,
            None,
            "Extension.Input.Accepted",
            json!({"InputId":Id,"Priority":Request.Priority}),
        )
        .await?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.Input(Session, &Id).await
    }
    pub async fn WithdrawInput(&self, Session: &str, Id: &str) -> Result<SessionInput> {
        let Guard = self.Write.Lock().await;
        let Item = self.Input(Session, Id).await?;
        if Item.Source.is_some() {
            return Err(Fault::New(
                "Input.NotEditable",
                "Producer notification cannot be restored as a human draft",
            ));
        }
        if Item.State == InputState::Consumed {
            return Err(
                Fault::New("Input.ConsumedConflict", "Input already belongs to a Run")
                    .Param("Input", serde_json::to_value(Item).map_err(Database)?),
            );
        }
        if Item.State == InputState::Withdrawn {
            return Ok(Item);
        }
        let mut Transaction = Guard.Begin(&self.Pool).await.map_err(Database)?;
        sqlx::query("UPDATE SessionInputs SET State='Withdrawn' WHERE Id=?")
            .bind(Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        EventTransaction(
            &mut Transaction,
            Session,
            None,
            None,
            "Extension.Input.State",
            json!({"InputId":Id,"State":"Withdrawn"}),
        )
        .await?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.Input(Session, Id).await
    }
    pub async fn EnqueueJobNotice(
        &self,
        Session: &str,
        Job: &str,
        Now: u64,
        Caller: &ArmillaryServerPorts::Principals::Caller,
    ) -> Result<SessionInput> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Row = sqlx::query("SELECT j.State,j.UpdatedAt,s.State AS SessionState FROM Jobs j JOIN Sessions s ON s.Id=j.SessionId WHERE j.SessionId=? AND j.Id=?")
            .bind(Session).bind(Job).fetch_optional(&mut **Transaction).await.map_err(Database)?
            .ok_or_else(|| Fault::New("Job.NotFound", "Job does not exist in this Session"))?;
        let State: String = Row.get("State");
        if !matches!(
            State.as_str(),
            "Completed" | "Failed" | "Interrupted" | "Cancelled"
        ) {
            return Err(Fault::New(
                "Job.State",
                "An unsettled Job cannot be added as a notification",
            ));
        }
        let Key = format!(
            "job-notice:{}",
            ArmillaryServerPorts::Digest(
                &ArmillaryServerPorts::StableJson::ToVec(&json!([
                    Job,
                    State,
                    Row.get::<String, _>("UpdatedAt")
                ]))
                .expect("JSON"),
            )
        );
        let Existing = sqlx::query("SELECT * FROM SessionInputs WHERE SessionId=? AND IdemKey=?")
            .bind(Session)
            .bind(&Key)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
        if let Some(Existing) = Existing {
            return InputRow(&Existing);
        }
        if !matches!(
            Row.get::<&str, _>("SessionState"),
            "Active" | "Paused" | "Pausing"
        ) {
            return Err(Fault::New(
                "Session.NotActive",
                "Session is closing or closed",
            ));
        }
        let Count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM SessionInputs WHERE SessionId=? AND State='Pending'",
        )
        .bind(Session)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
        if Count >= crate::Limits::SessionPendingInputs {
            return Err(Capacity());
        }
        let Identifier = Id();
        let Request = SessionInputRequest {
            TimeZone: None,
            Input: format!("Job {Job} reached the {State} state."),
            Skill: None,
            Attachments: None,
            Priority: InputPriority::Later,
            CompactionWindow: None,
            WhenOnline: None,
        };
        let Source = InputSource {
            Kind: "JobNotice".into(),
            TaskId: Job.into(),
            NominalUnixMs: Now,
            SessionId: None,
            InReplyTo: None,
        };
        sqlx::query("INSERT INTO SessionInputs(Id,SessionId,IdemKey,Request,State,Source,Actor,Authority,AdmittedAccess) VALUES(?,?,?,?,'Pending',?5,?6,?6,?7)")
            .bind(&Identifier).bind(Session).bind(&Key).bind(Encode(&Request)?).bind(Encode(&Source)?).bind(Encode(&Caller.Actor())?).bind(Caller.Access().map(Encode).transpose()?)
            .execute(&mut **Transaction).await.map_err(Database)?;
        EventTransaction(
            &mut Transaction,
            Session,
            None,
            None,
            "Extension.Input.Accepted",
            json!({"InputId":Identifier,"Priority":"Later","Source":Source}),
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        self.Input(Session, &Identifier).await
    }
    /// Keep input ordering while batching only submissions with identical credential and grant ceilings.
    pub async fn NextInputBatch(
        &self,
        Session: &str,
    ) -> Result<Option<(ArmillaryServerPorts::Principals::Caller, Vec<SessionInput>)>> {
        let mut Tx = self.Pool.begin().await.map_err(Database)?;
        let Rows = sqlx::query("SELECT i.*,s.PrincipalId AS Owner,s.WorkspaceId,json_extract(s.Snapshot,'$.Recipe.Id') AS Recipe FROM SessionInputs i JOIN Sessions s ON s.Id=i.SessionId WHERE i.SessionId=? AND i.State='Pending' ORDER BY i.Ordinal")
            .bind(Session).fetch_all(&mut *Tx).await.map_err(Database)?;
        let Some(First) = Rows.first() else {
            return Ok(None);
        };
        let Caller = crate::RunEffects::SessionAuthority(&mut Tx, First).await?;
        let Same = |Row: &SqliteRow| {
            ["Authority", "AdmittedAccess"]
                .iter()
                .all(|Col| Row.get::<Option<&str>, _>(*Col) == First.get::<Option<&str>, _>(*Col))
        };
        let Items = Rows
            .iter()
            .take_while(|Row| Same(Row))
            .map(InputRow)
            .collect::<Result<Vec<_>>>()?;
        Ok(Some((Caller, Items)))
    }
    pub async fn InputSessions(&self) -> Result<Vec<String>> {
        sqlx::query_scalar("SELECT s.Id FROM Sessions s WHERE s.State='Active' AND EXISTS(SELECT 1 FROM SessionInputs i WHERE i.SessionId=s.Id AND i.State='Pending') AND NOT EXISTS(SELECT 1 FROM InputQueueBlocks b WHERE b.SessionId=s.Id) AND NOT EXISTS(SELECT 1 FROM Folders f WHERE f.Id=s.WorkspaceId AND f.Unmounted=1) ORDER BY s.rowid")
            .fetch_all(&self.Pool).await.map_err(Database)
    }
    pub async fn BlockInputs(&self, Session: &str, Reason: Option<&str>) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Prior: Option<String> =
            sqlx::query_scalar("SELECT Reason FROM InputQueueBlocks WHERE SessionId=?")
                .bind(Session)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?;
        if Prior.as_deref() == Reason {
            return Ok(());
        }
        if let Some(Reason) = Reason {
            sqlx::query("INSERT INTO InputQueueBlocks(SessionId,Reason) VALUES(?,?) ON CONFLICT(SessionId) DO UPDATE SET Reason=excluded.Reason").bind(Session).bind(Reason).execute(&mut **Transaction).await.map_err(Database)?;
        } else {
            sqlx::query("DELETE FROM InputQueueBlocks WHERE SessionId=?")
                .bind(Session)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
        }
        EventTransaction(
            &mut Transaction,
            Session,
            None,
            None,
            "Extension.Input.Blocked",
            json!({"Reason":Reason}),
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    pub(crate) async fn RecoverInputs(&self) -> Result<()> {
        let Sessions:Vec<String> = sqlx::query_scalar("SELECT s.Id FROM Sessions s WHERE s.State='Active' AND EXISTS(SELECT 1 FROM SessionInputs i WHERE i.SessionId=s.Id AND i.State='Pending' AND json_extract(i.Request,'$.WhenOnline') IS NOT 1)")
            .fetch_all(&self.Pool).await.map_err(Database)?;
        for Session in Sessions {
            self.SetSessionState(&Session, SessionState::Paused).await?;
        }
        Ok(())
    }
    /// Whether the device of a Session's folder is offline.
    pub async fn DeviceAway(&self, Session: &str) -> Result<bool> {
        let Device: Option<String> = sqlx::query_scalar(
            "SELECT f.DeviceId FROM Folders f JOIN Sessions s ON s.WorkspaceId=f.Id WHERE s.Id=?",
        )
        .bind(Session)
        .fetch_optional(&self.Pool)
        .await
        .map_err(Database)?;
        Ok(Device.is_some_and(|Device| !self.Online(&Device)))
    }
    pub async fn AcceptInputBatch(
        &self,
        Session: &str,
        Items: &[SessionInput],
    ) -> Result<(RunView, bool)> {
        let First = Items
            .first()
            .ok_or_else(|| Fault::New("Input.Empty", "Input batch is empty"))?;
        self.AcceptRunSelected(
            Session,
            &format!("queue:{}", First.Id),
            &RunRequest {
                TimeZone: None,
                Controls: None,
                Compaction: None,
                CompactionWindow: First.Request.CompactionWindow.clone(),
                Skill: First.Request.Skill.clone(),
                Input: First.Request.Input.clone(),
                Attachments: First.Request.Attachments.clone(),
                AttemptOf: None,
                Driven: None,
                Workflow: None,
            },
            RunAdmission {
                Inputs: Some(Items),
                ..RunAdmission::default()
            },
        )
        .await
    }
}

pub(super) async fn ConsumeInputTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Run: &str,
    Item: &SessionInput,
) -> Result<()> {
    let Changed=sqlx::query("UPDATE SessionInputs SET State='Consumed',RunId=? WHERE Id=? AND SessionId=? AND State='Pending'")
        .bind(Run).bind(&Item.Id).bind(Session).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
    if Changed != 1 {
        return Err(Fault::New(
            "Input.ChangedConflict",
            "Input batch changed before admission",
        ));
    }
    let mut Message = TextMessage("User", &Item.Request.Input);
    Message.Blocks.extend(
        crate::Artifacts::AttachmentBlocks(Transaction, Session, Item.Request.Attachments.as_ref())
            .await?,
    );
    let Frozen: String = sqlx::query_scalar("SELECT Snapshot FROM Sessions WHERE Id=?")
        .bind(Session)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
    Message.Skill = ArmillaryServerPorts::Skills::Selected(
        &Decode(&Frozen)?,
        &Item.Request.Input,
        Item.Request.Skill.as_ref(),
        Session,
        Item.Source.is_some(),
    )?;
    Message.Id = Item.Id.clone();
    Message.Source = Item.Source.clone();
    MessageTransaction(Transaction, Session, Run, &Message).await?;
    sqlx::query("UPDATE SessionInputs SET MessageId=? WHERE Id=?")
        .bind(&Message.Id)
        .bind(&Item.Id)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    EventTransaction(
        Transaction,
        Session,
        Some(Run),
        None,
        "Extension.Input.State",
        json!({"InputId":Item.Id,"State":"Consumed","RunId":Run,"MessageId":Message.Id}),
    )
    .await
}

pub(super) async fn WithdrawPendingTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
) -> Result<()> {
    let Ids: Vec<String> = sqlx::query_scalar(
        "SELECT Id FROM SessionInputs WHERE SessionId=? AND State='Pending' ORDER BY Ordinal",
    )
    .bind(Session)
    .fetch_all(&mut **Transaction)
    .await
    .map_err(Database)?;
    sqlx::query("UPDATE SessionInputs SET State='Withdrawn' WHERE SessionId=? AND State='Pending'")
        .bind(Session)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    for Id in Ids {
        EventTransaction(
            Transaction,
            Session,
            None,
            None,
            "Extension.Input.State",
            json!({"InputId":Id,"State":"Withdrawn"}),
        )
        .await?;
    }
    Ok(())
}

impl StoreJournal {
    pub(super) async fn ConsumeNextInputs(&self, Woke: bool) -> Result<()> {
        let Away = self.Store.DeviceAway(&self.SessionId).await?;
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        let Eligible:i64=sqlx::query_scalar("SELECT COUNT(*) FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.Id=? AND r.State='Running' AND s.State='Active' AND json_extract(r.Request,'$.Workflow') IS NULL AND NOT EXISTS(SELECT 1 FROM InputQueueBlocks b WHERE b.SessionId=s.Id)")
            .bind(&self.RunId).fetch_one(&mut **Transaction).await.map_err(Database)?;
        if Eligible == 0 {
            return Ok(());
        }
        let Rows = sqlx::query(
            "SELECT i.*, json_extract(i.Request,'$.Priority') AS Priority, ((i.Authority IS r.Authority OR
                (i.Authority IS NULL AND json_extract(r.Authority,'$.Kind')='LocalOwner' AND s.PrincipalId IS NULL))
                AND i.AdmittedAccess IS r.AdmittedAccess) AS SameAuthority
             FROM SessionInputs i JOIN Sessions s ON s.Id=i.SessionId
             JOIN Runs r ON r.Id=? AND r.SessionId=i.SessionId
             WHERE i.SessionId=? AND i.State='Pending'
             AND NOT (? AND json_extract(i.Request,'$.WhenOnline') IS 1) ORDER BY i.Ordinal",
        )
        .bind(&self.RunId)
        .bind(&self.SessionId)
        .bind(Away)
        .fetch_all(&mut **Transaction)
        .await
        .map_err(Database)?;
        // Keep an earlier input from another credential ahead of later inputs from this Run.
        if Rows
            .iter()
            .any(|Row| Row.get::<&str, _>("Priority") == "Now")
        {
            return Ok(());
        }
        let Items = Rows
            .iter()
            .take_while(|Row| Row.get::<bool, _>("SameAuthority"))
            .map(InputRow)
            .collect::<Result<Vec<_>>>()?;
        for Index in ArmillaryServerPorts::Inputs::SelectBatch(&Items, true, Woke) {
            ConsumeInputTransaction(
                &mut Transaction,
                &self.SessionId,
                &self.RunId,
                &Items[Index],
            )
            .await?;
        }
        crate::Agents::Notifications::Consume(
            &mut Transaction,
            &self.SessionId,
            "Run",
            &self.RunId,
            None,
        )
        .await?;
        crate::JobNotices::Deliver(
            &mut Transaction,
            &self.SessionId,
            crate::JobNotices::Recipient::Run(&self.RunId),
            0,
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}
/// The fault for an input that arrives while its Session holds a full queue.
pub(crate) fn Capacity() -> Fault {
    Fault::New(
        "Input.Capacity",
        format!(
            "Session already has {} pending inputs",
            crate::Limits::SessionPendingInputs
        ),
    )
}

/// The zone named by the newest Run request or queued input of any Session of
/// the person who holds `?1`.
const ReportedZone: &str = "SELECT Zone FROM (
  SELECT json_extract(R.Request, '$.TimeZone') AS Zone, R.CreatedAt AS At
  FROM Runs R JOIN Sessions S ON S.Id = R.SessionId
  WHERE S.PrincipalId = (SELECT PrincipalId FROM Sessions WHERE Id = ?1)
  UNION ALL
  SELECT json_extract(I.Request, '$.TimeZone'), I.CreatedAt
  FROM SessionInputs I JOIN Sessions S ON S.Id = I.SessionId
  WHERE S.PrincipalId = (SELECT PrincipalId FROM Sessions WHERE Id = ?1)
) WHERE Zone IS NOT NULL ORDER BY At DESC LIMIT 1";

impl Store {
    /// The time zone the person of `Session` last reported from a client.
    pub async fn ReportedTimeZone(&self, Session: &str) -> Result<Option<String>> {
        sqlx::query_scalar::<_, String>(ReportedZone)
            .bind(Session)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)
    }
}
