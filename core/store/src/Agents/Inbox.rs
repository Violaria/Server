use super::*;
impl Store {
    pub async fn SendAgentMessage(
        &self,
        Session: &str,
        Agent: &str,
        KeyValue: &str,
        Source: &AgentOrigin,
        Request: &AgentMessageRequest,
    ) -> Result<AgentInboxMessage> {
        Key(KeyValue)?;
        ValidateDocument("AgentMessageRequest", &json!(Request)).map_err(Agents::Invalid)?;
        ValidateDocument("AgentOrigin", &json!(Source)).map_err(Agents::Invalid)?;
        if Request.Input.len() > crate::Limits::AgentInputBytes {
            return Err(Agents::Invalid(format!(
                "Agent message exceeds {} UTF-8 bytes",
                crate::Limits::AgentInputBytes
            )));
        }
        let Hash = Digest(Encode(&json!({"Source":Source,"Request":Request}))?.as_bytes());
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        AgentTransaction(&mut Transaction, Session, Agent).await?;
        if let Some(Row) =
            sqlx::query("SELECT RequestHash,Body FROM AgentInbox WHERE AgentId=? AND IdemKey=?")
                .bind(Agent)
                .bind(KeyValue)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?
        {
            if Row.get::<String, _>("RequestHash") != Hash {
                return Err(Fault::New(
                    "Agent.IdempotencyConflict",
                    "Message key has another payload or sender",
                ));
            }
            return Decode(Row.get("Body"));
        }
        let Root = SessionTransaction(&mut Transaction, Session, false).await?;
        Admission::Source(&mut Transaction, Session, Source, &Root).await?;
        let Policy = Agents::Policy(&Root)?;
        let (Count, Bytes): (i64,i64) = sqlx::query_as("SELECT count(*),coalesce(sum(Bytes),0) FROM AgentInbox WHERE AgentId=? AND State='Queued'")
            .bind(Agent).fetch_one(&mut **Transaction).await.map_err(Database)?;
        if Count >= Policy.MaxInboxMessages as i64
            || Bytes as u64 + Request.Input.len() as u64 > Policy.MaxInboxBytes
        {
            return Err(Fault::New(
                "Agent.InboxFull",
                "Agent inbox capacity is exhausted",
            ));
        }
        let mut Message = AgentInboxMessage {
            Id: Id(),
            AgentId: Agent.into(),
            SessionId: Session.into(),
            Sequence: "0".into(),
            Source: Source.clone(),
            Input: Request.Input.clone(),
            State: AgentInboxState::Queued,
            CreatedAt: Now(),
            ExecutionId: None,
            MessageId: None,
        };
        let Sequence: i64 = sqlx::query_scalar("INSERT INTO AgentInbox(SessionId,AgentId,Id,IdemKey,RequestHash,Bytes,State,Body) VALUES(?,?,?,?,?,?,'Queued',?) RETURNING Sequence")
            .bind(Session).bind(Agent).bind(&Message.Id).bind(KeyValue).bind(Hash).bind(Request.Input.len() as i64).bind(Encode(&Message)?)
            .fetch_one(&mut **Transaction).await.map_err(Database)?;
        Message.Sequence = Sequence.to_string();
        sqlx::query("UPDATE AgentInbox SET Body=? WHERE Id=?")
            .bind(Encode(&Message)?)
            .bind(&Message.Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Notice(
            &mut Transaction,
            Session,
            "Message",
            json!({"AgentId":Agent,"MessageId":Message.Id,"Sequence":Message.Sequence}),
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Message)
    }
    pub async fn AcceptedAgentMessage(
        &self,
        Session: &str,
        Agent: &str,
        KeyValue: &str,
    ) -> Result<Option<AgentInboxMessage>> {
        Key(KeyValue)?;
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        AgentTransaction(&mut Transaction, Session, Agent).await?;
        let Body: Option<String> =
            sqlx::query_scalar("SELECT Body FROM AgentInbox WHERE AgentId=? AND IdemKey=?")
                .bind(Agent)
                .bind(KeyValue)
                .fetch_optional(&mut *Transaction)
                .await
                .map_err(Database)?;
        Transaction.commit().await.map_err(Database)?;
        Body.map(|Encoded| Decode(&Encoded)).transpose()
    }
    pub async fn AgentInbox(
        &self,
        Session: &str,
        Agent: &str,
        After: u64,
    ) -> Result<AgentInboxPage> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        AgentTransaction(&mut Transaction, Session, Agent).await?;
        let Rows = sqlx::query(
            "SELECT Body FROM AgentInbox WHERE AgentId=? AND Sequence>? ORDER BY Sequence LIMIT 17",
        )
        .bind(Agent)
        .bind(Cursor(After)?)
        .fetch_all(&mut *Transaction)
        .await
        .map_err(Database)?;
        let Items: Vec<AgentInboxMessage> = Rows
            .iter()
            .take(16)
            .map(|Row| Decode(Row.get("Body")))
            .collect::<Result<_>>()?;
        let NextCursor = PageCursor(Items.last().map(|Item| Item.Sequence.clone()), After);
        Transaction.commit().await.map_err(Database)?;
        Ok(AgentInboxPage {
            Items,
            NextCursor,
            Complete: Rows.len() <= 16,
        })
    }

    /// Called by the execution journal only at a complete tool-round boundary.
    /// Persisting input and its receipt is one transaction, including size failure.
    pub async fn ConsumeAgentMessages(
        &self,
        Session: &str,
        Agent: &str,
        Execution: &str,
    ) -> Result<usize> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Root = SessionTransaction(&mut Transaction, Session, true).await?;
        let View = ExecutionTransaction(&mut Transaction, Session, Agent, Execution).await?;
        if View.State != AgentExecutionState::Running {
            return Err(Fault::New(
                "Agent.State",
                "Only a running execution can consume input",
            ));
        }
        let Count = ConsumeTransaction(
            &mut Transaction,
            Session,
            Agent,
            Execution,
            Agents::Policy(&Root)?.MaxTranscriptBytes,
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Count)
    }
}

pub(super) async fn ConsumeTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Agent: &str,
    Execution: &str,
    Limit: u64,
) -> Result<usize> {
    let Messages: Vec<String> =
        sqlx::query_scalar("SELECT Body FROM AgentMessages WHERE AgentId=? ORDER BY Ordinal")
            .bind(Agent)
            .fetch_all(&mut **Transaction)
            .await
            .map_err(Database)?;
    let mut Pending = std::collections::HashSet::new();
    for Body in Messages {
        let Message: Message = Decode(&Body)?;
        for Block in Message.Blocks {
            if let Some(Call) = Block.ToolCall {
                Pending.insert(Call.Id);
            }
            if let Some(Result) = Block.ToolResult {
                Pending.remove(&Result.CallId);
            }
        }
    }
    if !Pending.is_empty() {
        return Err(Fault::New(
            "Agent.RoundPending",
            "Inbox consumption requires a complete tool round",
        ));
    }
    let Rows: Vec<String> = sqlx::query_scalar(
        "SELECT Body FROM AgentInbox WHERE AgentId=? AND State='Queued' ORDER BY Sequence LIMIT 16",
    )
    .bind(Agent)
    .fetch_all(&mut **Transaction)
    .await
    .map_err(Database)?;
    for Body in &Rows {
        let mut Input: AgentInboxMessage = Decode(Body)?;
        let mut Message = TextMessage("User", &Input.Input);
        Message.Id = format!("inbox:{}", Input.Id);
        AppendMessage(Transaction, Agent, Execution, &Message, Limit).await?;
        Input.State = AgentInboxState::Consumed;
        Input.ExecutionId = Some(Execution.into());
        Input.MessageId = Some(Message.Id.clone());
        sqlx::query("UPDATE AgentInbox SET State='Consumed',Body=? WHERE Id=? AND State='Queued'")
            .bind(Encode(&Input)?)
            .bind(&Input.Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Notice(Transaction, Session, "Consumed", json!({"AgentId":Agent,"ExecutionId":Execution,"MessageId":Input.Id,"JournalMessageId":Message.Id})).await?;
    }
    let Notifications = super::Notifications::Consume(
        Transaction,
        Session,
        "Execution",
        Execution,
        Some((Agent, Limit)),
    )
    .await?;
    let Jobs = crate::JobNotices::Deliver(
        Transaction,
        Session,
        crate::JobNotices::Recipient::Agent { Agent, Execution },
        Limit,
    )
    .await?;
    Ok(Rows.len() + Notifications + Jobs)
}
