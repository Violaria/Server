use super::*;

/// A stable result reference, committed with the terminal state. Contents stay
/// in the child's transcript; a slow parent cannot block child finalization.
pub(super) async fn publish(
    transaction: &mut Transaction<'_, Sqlite>,
    view: &AgentExecution,
) -> Result<()> {
    if !matches!(
        view.state,
        AgentExecutionState::Completed
            | AgentExecutionState::Failed
            | AgentExecutionState::Cancelled
    ) {
        return Ok(());
    }
    let (kind, origin) = originParts(&view.origin);
    let body = json!({"notificationId":format!("agentResult:{}", view.id),"agentId":view.agentId,"executionId":view.id,"state":view.state,"origin":view.origin});
    let inserted = sqlx::query("INSERT OR IGNORE INTO AgentNotifications(ExecutionId,SessionId,OriginKind,OriginId,Body) VALUES(?,?,?,?,?)")
        .bind(&view.id).bind(&view.sessionId).bind(kind).bind(origin).bind(encode(&body)?)
        .execute(&mut **transaction).await.map_err(database)?.rows_affected();
    if inserted == 1 {
        notice(transaction, &view.sessionId, "result", body).await?;
    }
    Ok(())
}

pub(crate) async fn consume(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    kind: &str,
    recipient: &str,
    agent: Option<(&str, u64)>,
) -> Result<usize> {
    let rows = sqlx::query("SELECT ExecutionId,Body FROM AgentNotifications WHERE SessionId=? AND OriginKind=? AND OriginId=? AND Consumed=0 ORDER BY rowid LIMIT 16")
        .bind(session).bind(kind).bind(recipient).fetch_all(&mut **transaction).await.map_err(database)?;
    for row in &rows {
        let execution: String = row.get("ExecutionId");
        let mut message = textMessage("user", row.get::<String, _>("Body"));
        message.id = format!("agentResult:{execution}");
        if let Some((agent, limit)) = agent {
            appendMessage(transaction, agent, recipient, &message, limit).await?;
        } else {
            messageTransaction(transaction, session, recipient, &message).await?;
        }
        sqlx::query("UPDATE AgentNotifications SET Consumed=1 WHERE ExecutionId=?")
            .bind(&execution)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        notice(
            transaction,
            session,
            "resultConsumed",
            json!({"notificationId":message.id,"recipientKind":kind,"recipientId":recipient}),
        )
        .await?;
    }
    Ok(rows.len())
}
