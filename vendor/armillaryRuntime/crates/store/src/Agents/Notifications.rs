use super::*;

/// A stable result reference, committed with the terminal state. Contents stay
/// in the child's transcript; a slow parent cannot block child finalization.
pub(super) async fn Publish(
    Transaction: &mut Transaction<'_, Sqlite>,
    View: &AgentExecution,
) -> Result<()> {
    if !matches!(
        View.State,
        AgentExecutionState::Completed
            | AgentExecutionState::Failed
            | AgentExecutionState::Cancelled
    ) {
        return Ok(());
    }
    let (Kind, Origin) = OriginParts(&View.Origin);
    let Body = json!({"NotificationId":format!("agentResult:{}", View.Id),"AgentId":View.AgentId,"ExecutionId":View.Id,"State":View.State,"Origin":View.Origin});
    let Inserted = sqlx::query("INSERT OR IGNORE INTO AgentNotifications(ExecutionId,SessionId,OriginKind,OriginId,Body) VALUES(?,?,?,?,?)")
        .bind(&View.Id).bind(&View.SessionId).bind(Kind).bind(Origin).bind(Encode(&Body)?)
        .execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
    if Inserted == 1 {
        Notice(Transaction, &View.SessionId, "Result", Body).await?;
    }
    Ok(())
}

pub(crate) async fn Consume(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Kind: &str,
    Recipient: &str,
    Agent: Option<(&str, u64)>,
) -> Result<usize> {
    let Rows = sqlx::query("SELECT ExecutionId,Body FROM AgentNotifications WHERE SessionId=? AND OriginKind=? AND OriginId=? AND Consumed=0 ORDER BY rowid LIMIT 16")
        .bind(Session).bind(Kind).bind(Recipient).fetch_all(&mut **Transaction).await.map_err(Database)?;
    for Row in &Rows {
        let Execution: String = Row.get("ExecutionId");
        let mut Message = TextMessage("User", Row.get::<String, _>("Body"));
        Message.Id = format!("agentResult:{Execution}");
        if let Some((Agent, Limit)) = Agent {
            AppendMessage(Transaction, Agent, Recipient, &Message, Limit).await?;
        } else {
            MessageTransaction(Transaction, Session, Recipient, &Message).await?;
        }
        sqlx::query("UPDATE AgentNotifications SET Consumed=1 WHERE ExecutionId=?")
            .bind(&Execution)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Notice(
            Transaction,
            Session,
            "ResultConsumed",
            json!({"NotificationId":Message.Id,"RecipientKind":Kind,"RecipientId":Recipient}),
        )
        .await?;
    }
    Ok(Rows.len())
}
