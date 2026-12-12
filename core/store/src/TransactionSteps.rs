//! Steps that run inside the write transaction of their caller.
use super::*;

pub(crate) fn StoredPreview(Body: &Value) -> Result<Option<ToolPreview>> {
    Body.get("Preview")
        .map(|Value| {
            let Preview: ToolPreview = serde_json::from_value(Value.clone())
                .map_err(|Error| Fault::New("Tool.InvalidPreview", Error.to_string()))?;
            ArmillaryServerPorts::ValidatePreview(&Preview)?;
            Ok(Preview)
        })
        .transpose()
}
pub(crate) fn PreparedBody(Call: &ToolCall, Preview: Option<&ToolPreview>) -> Result<Value> {
    let mut Body = json!(Call);
    if let Some(Preview) = Preview {
        ArmillaryServerPorts::ValidatePreview(Preview)?;
        Body["Preview"] = json!(Preview);
    }
    Ok(Body)
}
pub(crate) async fn EventTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Run: Option<&str>,
    Call: Option<&str>,
    Kind: &str,
    Payload: Value,
) -> Result<()> {
    let Encoded = Encode(&Payload)?;
    if Encoded.len() > 1_047_000 {
        return Err(Fault::New(
            "Storage.EventLimit",
            "Event payload exceeds the wire limit; publish large results as artifacts",
        ));
    }
    let Sequence: i64 =
        sqlx::query_scalar("UPDATE Sessions SET Seq=Seq+1 WHERE Id=? RETURNING Seq")
            .bind(Session)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
    sqlx::query(
        "INSERT INTO Events(SessionId,Sequence,RunId,CallId,Kind,Payload,Actor) VALUES(?,?,?,?,?,?,?)",
    )
    .bind(Session)
    .bind(Sequence)
    .bind(Run)
    .bind(Call)
    .bind(Kind)
    .bind(Encoded)
    .bind(CommandActor().as_ref().map(Encode).transpose()?)
    .execute(&mut **Transaction)
    .await
    .map_err(Database)?;
    Ok(())
}
pub(crate) async fn SaveResultTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Run: &str,
    Result: &ToolResult,
) -> Result<()> {
    let Row = sqlx::query("SELECT Intent,Result,Capture FROM Calls WHERE RunId=? AND CallId=?")
        .bind(Run)
        .bind(&Result.CallId)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?
        .ok_or_else(|| {
            Fault::New(
                "Tool.MissingIntent",
                "Result requires a durable call record",
            )
        })?;
    let Call: ToolCall = Decode(&Row.get::<String, _>("Intent"))?;
    ValidateResult(&Call, Result)?;
    if let Some(Receipt) = &Result.Receipt {
        let Body: Value = Decode(&Row.get::<String, _>("Intent"))?;
        if StoredPreview(&Body)?.as_ref() != Some(Receipt.Preview()) {
            return Err(Fault::New(
                "Tool.ReceiptMismatch",
                "Receipt does not match the prepared intent",
            ));
        }
    }
    if let Some(Saved) = Row.get::<Option<String>, _>("Result") {
        if Saved != Encode(Result)? {
            return Err(Fault::New(
                "Tool.ResultConflict",
                "A different result is already committed",
            ));
        }
        return Ok(());
    }
    sqlx::query("UPDATE Calls SET Result=? WHERE RunId=? AND CallId=?")
        .bind(Encode(Result)?)
        .bind(Run)
        .bind(&Result.CallId)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    if Row.get::<bool, _>("Capture") {
        MemoryCapture::ToolTransaction(Transaction, Session, Run, &Call, Result).await?;
    }
    EventTransaction(
        Transaction,
        Session,
        Some(Run),
        Some(&Result.CallId),
        "Tool.Result",
        json!(Result),
    )
    .await?;
    Ok(())
}

pub(crate) fn ValidateResult(Call: &ToolCall, Result: &ToolResult) -> Result<()> {
    if Result.CallId != Call.Id || Result.Name != Call.Name {
        return Err(Fault::New(
            "Tool.ResultMismatch",
            "Result does not match the recorded tool call",
        ));
    }
    ArmillaryProtocol::ValidateDocument("ToolResult", &json!(Result))
        .map_err(|Error| Fault::New("Tool.InvalidResult", Error))
}

/// `capture` is what the call's tool declares about verbatim memory capture.
pub(crate) async fn RejectResultTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Run: &str,
    Call: &ToolCall,
    Result: &ToolResult,
    Capture: bool,
) -> Result<()> {
    ValidateResult(Call, Result)?;
    if !Result.IsError {
        return Err(Fault::New(
            "Tool.InvalidRejection",
            "A rejection must be an error result",
        ));
    }
    if let Some(Row) = sqlx::query("SELECT Intent,Result FROM Calls WHERE RunId=? AND CallId=?")
        .bind(Run)
        .bind(&Call.Id)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?
    {
        if Row.get::<String, _>("Intent") == Encode(Call)?
            && Row.get::<Option<String>, _>("Result") == Some(Encode(Result)?)
        {
            return Ok(());
        }
        return Err(Fault::New(
            "Tool.CallConflict",
            "A rejection cannot replace an existing call",
        ));
    }
    // No tool.intent event: the executor was never admitted. The `intent` column
    // stores call identity for both dispatched and explicitly rejected calls.
    sqlx::query("INSERT INTO Calls(RunId,CallId,Intent,Effect,Capture) VALUES(?,?,?,'None',?)")
        .bind(Run)
        .bind(&Call.Id)
        .bind(Encode(Call)?)
        .bind(Capture)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    SaveResultTransaction(Transaction, Session, Run, Result).await
}

pub(crate) async fn FinishResultTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Run: &str,
    Result: &ToolResult,
) -> Result<()> {
    SaveResultTransaction(Transaction, Session, Run, Result).await?;
    let Exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Messages, json_each(Messages.Body,'$.Blocks') AS Block WHERE RunId=? AND SessionId=? AND json_extract(block.value,'$.ToolResult.CallId')=?)")
        .bind(Run).bind(Session).bind(&Result.CallId).fetch_one(&mut **Transaction).await.map_err(Database)?;
    if Exists {
        return Ok(());
    }
    let Message = Message {
        Native: None,
        Skill: None,
        Source: None,
        Id: Id(),
        Role: "Tool".into(),
        Blocks: vec![ContentBlock {
            Kind: "ToolResult".into(),
            Text: None,
            ToolCall: None,
            ToolResult: Some(Result.clone()),
            Artifact: None,
            NativeTool: None,
        }],
    };
    MessageTransaction(Transaction, Session, Run, &Message).await
}
pub(crate) async fn RepairResultsTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Run: &str,
) -> Result<()> {
    let Rows: Vec<String> = sqlx::query_scalar(
        "SELECT Body FROM Messages WHERE RunId=? AND SessionId=? ORDER BY Ordinal",
    )
    .bind(Run)
    .bind(Session)
    .fetch_all(&mut **Transaction)
    .await
    .map_err(Database)?;
    let Messages: Vec<Message> = Rows
        .iter()
        .map(|Encoded| Decode(Encoded))
        .collect::<Result<_>>()?;
    let Answered: std::collections::HashSet<_> = Messages
        .iter()
        .flat_map(|Message| &Message.Blocks)
        .filter_map(|Block| {
            Block
                .ToolResult
                .as_ref()
                .map(|Result| Result.CallId.clone())
        })
        .collect();
    for Call in Messages
        .iter()
        .flat_map(|Message| &Message.Blocks)
        .filter_map(|Block| Block.ToolCall.as_ref())
    {
        if Answered.contains(&Call.Id) {
            continue;
        }
        let Saved: Option<Option<String>> =
            sqlx::query_scalar("SELECT Result FROM Calls WHERE RunId=? AND CallId=?")
                .bind(Run)
                .bind(&Call.Id)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?;
        let Result = if let Some(Some(Saved)) = &Saved {
            Decode(Saved)?
        } else {
            ToolResult {
                Skill: None,
                CallId: Call.Id.clone(),
                Name: Call.Name.clone(),
                Content: json!({"Error":{"Code":"Tool.Interrupted","Message":"No confirmed result; this call was not replayed"}}),
                IsError: true,
                Artifacts: vec![],
                Receipt: None,
            }
        };
        if Saved.is_none() {
            // A call that never reached the journal carries no declaration, and
            // its placeholder is this store's statement, not tool output.
            RejectResultTransaction(Transaction, Session, Run, Call, &Result, false).await?;
        }
        FinishResultTransaction(Transaction, Session, Run, &Result).await?;
    }
    Ok(())
}
/// Opens a nested scope inside `tx`. Every scope is closed by `end_savepoint`.
pub(crate) async fn Savepoint(Transaction: &mut Transaction<'_, Sqlite>, Name: &str) -> Result<()> {
    sqlx::query(&format!("SAVEPOINT {Name}"))
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Ok(())
}
/// Closes the scope opened by `Savepoint`: its writes persist only when
/// `outcome` succeeded. The outcome is handed back so a caller can record a
/// failed derived step in the enclosing transaction instead of losing it.
pub(crate) async fn EndSavepoint<T>(
    Transaction: &mut Transaction<'_, Sqlite>,
    Name: &str,
    Outcome: Result<T>,
) -> Result<Result<T>> {
    if Outcome.is_err() {
        sqlx::query(&format!("ROLLBACK TO {Name}"))
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
    }
    sqlx::query(&format!("RELEASE {Name}"))
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Ok(Outcome)
}
/// Moves a Run into `target` only from a state that may enter it. Completed,
/// failed, cancelled, interrupted and reconcile_required have no exit here, so
/// a late writer cannot return a finished Run to an active state.
pub(crate) async fn EnterRunState(
    Transaction: &mut Transaction<'_, Sqlite>,
    Run: &str,
    Target: &RunState,
    Error: Option<String>,
) -> Result<()> {
    let Sources = match Target {
        RunState::Queued => "",
        RunState::Running => "'Queued','AwaitingPermission'",
        RunState::AwaitingPermission => "'Running'",
        RunState::Completed
        | RunState::Failed
        | RunState::Cancelled
        | RunState::Interrupted
        | RunState::ReconcileRequired => "'Queued','Running','AwaitingPermission'",
    };
    let Next = Wire(Target)?;
    let Changed = sqlx::query(&format!(
        "UPDATE Runs SET State=?,Error=? WHERE Id=? AND State IN ({Sources})"
    ))
    .bind(&Next)
    .bind(Error)
    .bind(Run)
    .execute(&mut **Transaction)
    .await
    .map_err(Database)?
    .rows_affected();
    if Changed != 1 {
        return Err(Fault::New(
            "Run.InvalidTransition",
            "Run state transition is not allowed",
        )
        .Param("State", Next));
    }
    Ok(())
}
pub(crate) async fn MessageTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Run: &str,
    Message: &Message,
) -> Result<()> {
    Native::ValidateTransaction(Transaction, Session, Message).await?;
    sqlx::query("INSERT INTO Messages(Id,SessionId,RunId,Body) VALUES(?,?,?,?)")
        .bind(&Message.Id)
        .bind(Session)
        .bind(Run)
        .bind(Encode(Message)?)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    MessageText::IndexTransaction(Transaction, Session, Message).await?;
    EventTransaction(
        Transaction,
        Session,
        Some(Run),
        None,
        "Message.Committed",
        json!(Message),
    )
    .await
}
