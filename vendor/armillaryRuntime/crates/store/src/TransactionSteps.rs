//! Steps that run inside the write transaction of their caller.
use super::*;

pub(crate) fn storedPreview(body: &Value) -> Result<Option<ToolPreview>> {
    body.get("preview")
        .map(|value| {
            let preview: ToolPreview = serde_json::from_value(value.clone())
                .map_err(|error| Fault::new("tool.invalidPreview", error.to_string()))?;
            ArmillaryCore::validatePreview(&preview)?;
            Ok(preview)
        })
        .transpose()
}
pub(crate) fn preparedBody(call: &ToolCall, preview: Option<&ToolPreview>) -> Result<Value> {
    let mut body = json!(call);
    if let Some(preview) = preview {
        ArmillaryCore::validatePreview(preview)?;
        body["preview"] = json!(preview);
    }
    Ok(body)
}
pub(crate) async fn eventTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    run: Option<&str>,
    call: Option<&str>,
    kind: &str,
    payload: Value,
) -> Result<()> {
    let encoded = encode(&payload)?;
    if encoded.len() > 1_047_000 {
        return Err(Fault::new(
            "storage.eventLimit",
            "Event payload exceeds the wire limit; publish large results as artifacts",
        ));
    }
    let sequence: i64 =
        sqlx::query_scalar("UPDATE Sessions SET Seq=Seq+1 WHERE Id=? RETURNING Seq")
            .bind(session)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
    sqlx::query(
        "INSERT INTO Events(SessionId,Sequence,RunId,CallId,Kind,Payload,Actor) VALUES(?,?,?,?,?,?,?)",
    )
    .bind(session)
    .bind(sequence)
    .bind(run)
    .bind(call)
    .bind(kind)
    .bind(encoded)
    .bind(commandActor().as_ref().map(encode).transpose()?)
    .execute(&mut **transaction)
    .await
    .map_err(database)?;
    Ok(())
}
pub(crate) async fn saveResultTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    run: &str,
    result: &ToolResult,
) -> Result<()> {
    let row = sqlx::query("SELECT Intent,Result,Capture FROM Calls WHERE RunId=? AND CallId=?")
        .bind(run)
        .bind(&result.callId)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?
        .ok_or_else(|| {
            Fault::new(
                "tool.missingIntent",
                "Result requires a durable call record",
            )
        })?;
    let call: ToolCall = decode(&row.get::<String, _>("Intent"))?;
    validateResult(&call, result)?;
    if let Some(receipt) = &result.receipt {
        let body: Value = decode(&row.get::<String, _>("Intent"))?;
        if storedPreview(&body)?.as_ref() != Some(receipt.Preview()) {
            return Err(Fault::new(
                "tool.receiptMismatch",
                "Receipt does not match the prepared intent",
            ));
        }
    }
    if let Some(saved) = row.get::<Option<String>, _>("Result") {
        if saved != encode(result)? {
            return Err(Fault::new(
                "tool.resultConflict",
                "A different result is already committed",
            ));
        }
        return Ok(());
    }
    sqlx::query("UPDATE Calls SET Result=? WHERE RunId=? AND CallId=?")
        .bind(encode(result)?)
        .bind(run)
        .bind(&result.callId)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    if row.get::<bool, _>("Capture") {
        MemoryCapture::toolTransaction(transaction, session, run, &call, result).await?;
    }
    eventTransaction(
        transaction,
        session,
        Some(run),
        Some(&result.callId),
        "tool.result",
        json!(result),
    )
    .await?;
    Ok(())
}

pub(crate) fn validateResult(call: &ToolCall, result: &ToolResult) -> Result<()> {
    if result.callId != call.id || result.name != call.name {
        return Err(Fault::new(
            "tool.resultMismatch",
            "Result does not match the recorded tool call",
        ));
    }
    ArmillaryProtocol::ValidateDocument("ToolResult", &json!(result))
        .map_err(|error| Fault::new("tool.invalidResult", error))
}

/// `capture` is what the call's tool declares about verbatim memory capture.
pub(crate) async fn rejectResultTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    run: &str,
    call: &ToolCall,
    result: &ToolResult,
    capture: bool,
) -> Result<()> {
    validateResult(call, result)?;
    if !result.isError {
        return Err(Fault::new(
            "tool.invalidRejection",
            "A rejection must be an error result",
        ));
    }
    if let Some(row) = sqlx::query("SELECT Intent,Result FROM Calls WHERE RunId=? AND CallId=?")
        .bind(run)
        .bind(&call.id)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?
    {
        if row.get::<String, _>("Intent") == encode(call)?
            && row.get::<Option<String>, _>("Result") == Some(encode(result)?)
        {
            return Ok(());
        }
        return Err(Fault::new(
            "tool.callConflict",
            "A rejection cannot replace an existing call",
        ));
    }
    // No tool.intent event: the executor was never admitted. The `intent` column
    // stores call identity for both dispatched and explicitly rejected calls.
    sqlx::query("INSERT INTO Calls(RunId,CallId,Intent,Effect,Capture) VALUES(?,?,?,'none',?)")
        .bind(run)
        .bind(&call.id)
        .bind(encode(call)?)
        .bind(capture)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    saveResultTransaction(transaction, session, run, result).await
}

pub(crate) async fn finishResultTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    run: &str,
    result: &ToolResult,
) -> Result<()> {
    saveResultTransaction(transaction, session, run, result).await?;
    let exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Messages, json_each(Messages.Body,'$.blocks') AS Block WHERE RunId=? AND SessionId=? AND json_extract(block.value,'$.toolResult.callId')=?)")
        .bind(run).bind(session).bind(&result.callId).fetch_one(&mut **transaction).await.map_err(database)?;
    if exists {
        return Ok(());
    }
    let message = Message {
        native: None,
        skill: None,
        source: None,
        id: id(),
        role: "tool".into(),
        blocks: vec![ContentBlock {
            kind: "toolResult".into(),
            text: None,
            toolCall: None,
            toolResult: Some(result.clone()),
            artifact: None,
            nativeTool: None,
        }],
    };
    messageTransaction(transaction, session, run, &message).await
}
pub(crate) async fn repairResultsTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    run: &str,
) -> Result<()> {
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT Body FROM Messages WHERE RunId=? AND SessionId=? ORDER BY Ordinal",
    )
    .bind(run)
    .bind(session)
    .fetch_all(&mut **transaction)
    .await
    .map_err(database)?;
    let messages: Vec<Message> = rows
        .iter()
        .map(|encoded| decode(encoded))
        .collect::<Result<_>>()?;
    let answered: std::collections::HashSet<_> = messages
        .iter()
        .flat_map(|message| &message.blocks)
        .filter_map(|block| {
            block
                .toolResult
                .as_ref()
                .map(|result| result.callId.clone())
        })
        .collect();
    for call in messages
        .iter()
        .flat_map(|message| &message.blocks)
        .filter_map(|block| block.toolCall.as_ref())
    {
        if answered.contains(&call.id) {
            continue;
        }
        let saved: Option<Option<String>> =
            sqlx::query_scalar("SELECT Result FROM Calls WHERE RunId=? AND CallId=?")
                .bind(run)
                .bind(&call.id)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?;
        let result = if let Some(Some(saved)) = &saved {
            decode(saved)?
        } else {
            ToolResult {
                skill: None,
                callId: call.id.clone(),
                name: call.name.clone(),
                content: json!({"error":{"code":"tool.interrupted","message":"No confirmed result; this call was not replayed"}}),
                isError: true,
                artifacts: vec![],
                receipt: None,
            }
        };
        if saved.is_none() {
            // A call that never reached the journal carries no declaration, and
            // its placeholder is this store's statement, not tool output.
            rejectResultTransaction(transaction, session, run, call, &result, false).await?;
        }
        finishResultTransaction(transaction, session, run, &result).await?;
    }
    Ok(())
}
/// Opens a nested scope inside `tx`. Every scope is closed by `end_savepoint`.
pub(crate) async fn savepoint(transaction: &mut Transaction<'_, Sqlite>, name: &str) -> Result<()> {
    sqlx::query(&format!("SAVEPOINT {name}"))
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    Ok(())
}
/// Closes the scope opened by `savepoint`: its writes persist only when
/// `outcome` succeeded. The outcome is handed back so a caller can record a
/// failed derived step in the enclosing transaction instead of losing it.
pub(crate) async fn endSavepoint<T>(
    transaction: &mut Transaction<'_, Sqlite>,
    name: &str,
    outcome: Result<T>,
) -> Result<Result<T>> {
    if outcome.is_err() {
        sqlx::query(&format!("ROLLBACK TO {name}"))
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
    }
    sqlx::query(&format!("RELEASE {name}"))
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    Ok(outcome)
}
/// Moves a Run into `target` only from a state that may enter it. Completed,
/// failed, cancelled, interrupted and reconcile_required have no exit here, so
/// a late writer cannot return a finished Run to an active state.
pub(crate) async fn enterRunState(
    transaction: &mut Transaction<'_, Sqlite>,
    run: &str,
    target: &RunState,
    error: Option<String>,
) -> Result<()> {
    let sources = match target {
        RunState::Queued => "",
        RunState::Running => "'queued','awaitingPermission'",
        RunState::AwaitingPermission => "'running'",
        RunState::Completed
        | RunState::Failed
        | RunState::Cancelled
        | RunState::Interrupted
        | RunState::ReconcileRequired => "'queued','running','awaitingPermission'",
    };
    let next = wire(target)?;
    let changed = sqlx::query(&format!(
        "UPDATE Runs SET State=?,Error=? WHERE Id=? AND State IN ({sources})"
    ))
    .bind(&next)
    .bind(error)
    .bind(run)
    .execute(&mut **transaction)
    .await
    .map_err(database)?
    .rows_affected();
    if changed != 1 {
        return Err(Fault::new(
            "run.invalidTransition",
            "Run state transition is not allowed",
        )
        .param("state", next));
    }
    Ok(())
}
pub(crate) async fn messageTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    run: &str,
    message: &Message,
) -> Result<()> {
    Native::validateTransaction(transaction, session, message).await?;
    sqlx::query("INSERT INTO Messages(Id,SessionId,RunId,Body) VALUES(?,?,?,?)")
        .bind(&message.id)
        .bind(session)
        .bind(run)
        .bind(encode(message)?)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    MemoryCapture::messageTransaction(transaction, session, run, message).await?;
    eventTransaction(
        transaction,
        session,
        Some(run),
        None,
        "message.committed",
        json!(message),
    )
    .await
}
