use super::*;
impl Store {
    pub async fn sendAgentMessage(
        &self,
        session: &str,
        agent: &str,
        keyValue: &str,
        source: &AgentOrigin,
        request: &AgentMessageRequest,
    ) -> Result<AgentInboxMessage> {
        key(keyValue)?;
        ValidateDocument("AgentMessageRequest", &json!(request)).map_err(Agents::invalid)?;
        ValidateDocument("AgentOrigin", &json!(source)).map_err(Agents::invalid)?;
        if request.input.len() > crate::Limits::AGENT_INPUT_BYTES {
            return Err(Agents::invalid(format!(
                "Agent message exceeds {} UTF-8 bytes",
                crate::Limits::AGENT_INPUT_BYTES
            )));
        }
        let hash = digest(encode(&json!({"source":source,"request":request}))?.as_bytes());
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        agentTransaction(&mut transaction, session, agent).await?;
        if let Some(row) =
            sqlx::query("SELECT RequestHash,Body FROM AgentInbox WHERE AgentId=? AND IdemKey=?")
                .bind(agent)
                .bind(keyValue)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?
        {
            if row.get::<String, _>("RequestHash") != hash {
                return Err(Fault::new(
                    "agent.idempotencyConflict",
                    "Message key has another payload or sender",
                ));
            }
            return decode(row.get("Body"));
        }
        let root = sessionTransaction(&mut transaction, session, false).await?;
        Admission::source(&mut transaction, session, source, &root).await?;
        let policy = Agents::policy(&root)?;
        let (count, bytes): (i64,i64) = sqlx::query_as("SELECT count(*),coalesce(sum(Bytes),0) FROM AgentInbox WHERE AgentId=? AND State='queued'")
            .bind(agent).fetch_one(&mut **transaction).await.map_err(database)?;
        if count >= policy.maxInboxMessages as i64
            || bytes as u64 + request.input.len() as u64 > policy.maxInboxBytes
        {
            return Err(Fault::new(
                "agent.inboxFull",
                "Agent inbox capacity is exhausted",
            ));
        }
        let mut message = AgentInboxMessage {
            id: id(),
            agentId: agent.into(),
            sessionId: session.into(),
            sequence: "0".into(),
            source: source.clone(),
            input: request.input.clone(),
            state: AgentInboxState::Queued,
            createdAt: now(),
            executionId: None,
            messageId: None,
        };
        let sequence: i64 = sqlx::query_scalar("INSERT INTO AgentInbox(SessionId,AgentId,Id,IdemKey,RequestHash,Bytes,State,Body) VALUES(?,?,?,?,?,?,'queued',?) RETURNING Sequence")
            .bind(session).bind(agent).bind(&message.id).bind(keyValue).bind(hash).bind(request.input.len() as i64).bind(encode(&message)?)
            .fetch_one(&mut **transaction).await.map_err(database)?;
        message.sequence = sequence.to_string();
        sqlx::query("UPDATE AgentInbox SET Body=? WHERE Id=?")
            .bind(encode(&message)?)
            .bind(&message.id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        notice(
            &mut transaction,
            session,
            "message",
            json!({"agentId":agent,"messageId":message.id,"sequence":message.sequence}),
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok(message)
    }
    pub async fn acceptedAgentMessage(
        &self,
        session: &str,
        agent: &str,
        keyValue: &str,
    ) -> Result<Option<AgentInboxMessage>> {
        key(keyValue)?;
        let mut transaction = self.pool.begin().await.map_err(database)?;
        agentTransaction(&mut transaction, session, agent).await?;
        let body: Option<String> =
            sqlx::query_scalar("SELECT Body FROM AgentInbox WHERE AgentId=? AND IdemKey=?")
                .bind(agent)
                .bind(keyValue)
                .fetch_optional(&mut *transaction)
                .await
                .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        body.map(|encoded| decode(&encoded)).transpose()
    }
    pub async fn agentInbox(
        &self,
        session: &str,
        agent: &str,
        after: u64,
    ) -> Result<AgentInboxPage> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        agentTransaction(&mut transaction, session, agent).await?;
        let rows = sqlx::query(
            "SELECT Body FROM AgentInbox WHERE AgentId=? AND Sequence>? ORDER BY Sequence LIMIT 17",
        )
        .bind(agent)
        .bind(cursor(after)?)
        .fetch_all(&mut *transaction)
        .await
        .map_err(database)?;
        let items: Vec<AgentInboxMessage> = rows
            .iter()
            .take(16)
            .map(|row| decode(row.get("Body")))
            .collect::<Result<_>>()?;
        let nextCursor = pageCursor(items.last().map(|item| item.sequence.clone()), after);
        transaction.commit().await.map_err(database)?;
        Ok(AgentInboxPage {
            items,
            nextCursor,
            complete: rows.len() <= 16,
        })
    }

    /// Called by the execution journal only at a complete tool-round boundary.
    /// Persisting input and its receipt is one transaction, including size failure.
    pub async fn consumeAgentMessages(
        &self,
        session: &str,
        agent: &str,
        execution: &str,
    ) -> Result<usize> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let root = sessionTransaction(&mut transaction, session, true).await?;
        let view = executionTransaction(&mut transaction, session, agent, execution).await?;
        if view.state != AgentExecutionState::Running {
            return Err(Fault::new(
                "agent.state",
                "Only a running execution can consume input",
            ));
        }
        let count = consumeTransaction(
            &mut transaction,
            session,
            agent,
            execution,
            Agents::policy(&root)?.maxTranscriptBytes,
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok(count)
    }
}

pub(super) async fn consumeTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    agent: &str,
    execution: &str,
    limit: u64,
) -> Result<usize> {
    let messages: Vec<String> =
        sqlx::query_scalar("SELECT Body FROM AgentMessages WHERE AgentId=? ORDER BY Ordinal")
            .bind(agent)
            .fetch_all(&mut **transaction)
            .await
            .map_err(database)?;
    let mut pending = std::collections::HashSet::new();
    for body in messages {
        let message: Message = decode(&body)?;
        for block in message.blocks {
            if let Some(call) = block.toolCall {
                pending.insert(call.id);
            }
            if let Some(result) = block.toolResult {
                pending.remove(&result.callId);
            }
        }
    }
    if !pending.is_empty() {
        return Err(Fault::new(
            "agent.roundPending",
            "Inbox consumption requires a complete tool round",
        ));
    }
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT Body FROM AgentInbox WHERE AgentId=? AND State='queued' ORDER BY Sequence LIMIT 16",
    )
    .bind(agent)
    .fetch_all(&mut **transaction)
    .await
    .map_err(database)?;
    for body in &rows {
        let mut input: AgentInboxMessage = decode(body)?;
        let mut message = textMessage("user", &input.input);
        message.id = format!("inbox:{}", input.id);
        appendMessage(transaction, agent, execution, &message, limit).await?;
        input.state = AgentInboxState::Consumed;
        input.executionId = Some(execution.into());
        input.messageId = Some(message.id.clone());
        sqlx::query("UPDATE AgentInbox SET State='consumed',Body=? WHERE Id=? AND State='queued'")
            .bind(encode(&input)?)
            .bind(&input.id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        notice(transaction, session, "consumed", json!({"agentId":agent,"executionId":execution,"messageId":input.id,"journalMessageId":message.id})).await?;
    }
    let notifications = super::Notifications::consume(
        transaction,
        session,
        "execution",
        execution,
        Some((agent, limit)),
    )
    .await?;
    Ok(rows.len() + notifications)
}
