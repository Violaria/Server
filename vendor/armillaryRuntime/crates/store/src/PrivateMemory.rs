//! Private execution/step records share the archive queue and query receipts.
use super::*;
use ArmillaryCore::{MemoryCapture as capture, MemoryAccessRules, SourceContext};

fn scope(snapshot: &SessionSnapshot) -> Result<&MemoryExecutionScope> {
    snapshot.sourceMemoryExecution.as_ref().ok_or_else(|| {
        Fault::new(
            "memory.executionScope",
            "Private memory has no execution identity",
        )
    })
}

pub(super) async fn register(
    transaction: &mut Transaction<'_, Sqlite>,
    snapshot: &SessionSnapshot,
    session: &str,
    run: &str,
) -> Result<()> {
    if snapshot.recipe.sourceMemory.is_none() {
        return Ok(());
    }
    let scope = scope(snapshot)?;
    MemoryAccessRules::validateExecution(scope, run)?;
    let (kind, owner, path) = match scope {
        MemoryExecutionScope::Agent(execution) => (
            "agent",
            execution.agentId.as_str(),
            execution.executionId.as_str(),
        ),
        MemoryExecutionScope::Workflow(execution) => (
            "workflow",
            execution.jobId.as_str(),
            execution.stepPath.as_str(),
        ),
    };
    let memoryDigest = digest(
        encode(&json!([
            snapshot.recipe.sourceMemory,
            snapshot.recipe.prompts.get("sourceMemory"),
            snapshot.prompts.get("sourceMemory"),
            snapshot.memoryArchives,
            scope
        ]))?
        .as_bytes(),
    );
    let old: Option<String> = sqlx::query_scalar(
        "SELECT MemoryDigest FROM MemoryPrivateBindings WHERE Kind=? AND OwnerId=? AND OwnerPath=?",
    )
    .bind(kind)
    .bind(owner)
    .bind(path)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?;
    if let Some(old) = old {
        if old != memoryDigest {
            return Err(Fault::new(
                "memory.roleConflict",
                "Private execution memory binding changed",
            ));
        }
        return Ok(());
    }
    let mut saved = snapshot.clone();
    saved.sourceMemoryContext = None;
    sqlx::query("INSERT INTO MemoryPrivateBindings(SessionId,OwnerKey,RunId,Kind,OwnerId,OwnerPath,Snapshot,MemoryDigest) VALUES(?,?,?,?,?,?,?,?)")
        .bind(session).bind(MemoryAccessRules::identity(session,run,scope)).bind(run).bind(kind).bind(owner).bind(path).bind(encode(&saved)?).bind(memoryDigest)
        .execute(&mut **transaction).await.map_err(database)?;
    Ok(())
}

pub(super) async fn agentMessage(
    transaction: &mut Transaction<'_, Sqlite>,
    agent: &str,
    execution: &str,
    message: &Message,
) -> Result<()> {
    if message.id.starts_with("fork:") || message.id.starts_with("agentResult:") {
        return Ok(());
    }
    let row=sqlx::query("SELECT a.Snapshot,a.SessionId,s.WorkspaceId FROM Agents a JOIN Sessions s ON s.Id=a.SessionId JOIN AgentExecutions e ON e.AgentId=a.Id WHERE a.Id=? AND e.Id=?")
        .bind(agent).bind(execution).fetch_one(&mut **transaction).await.map_err(database)?;
    let mut snapshot: SessionSnapshot = decode(row.get("Snapshot"))?;
    MemoryAccessRules::agent(&mut snapshot, agent, execution);
    let session: &str = row.get("SessionId");
    register(transaction, &snapshot, session, execution).await?;
    self::message(
        transaction,
        &snapshot,
        row.get("WorkspaceId"),
        session,
        execution,
        message,
    )
    .await
}

pub(super) async fn committedTool(
    transaction: &mut Transaction<'_, Sqlite>,
    scope: &crate::ActivityLog::ActivityScope<'_>,
    call: &ToolCall,
    result: &ToolResult,
) -> Result<()> {
    let (kind, owner, path) = match scope {
        crate::ActivityLog::ActivityScope::Agent { agent, execution } => {
            ("agent", *agent, *execution)
        }
        crate::ActivityLog::ActivityScope::Workflow { job, path } => ("workflow", *job, *path),
    };
    let row=sqlx::query("SELECT b.Snapshot,b.SessionId,b.RunId,s.WorkspaceId FROM MemoryPrivateBindings b JOIN Sessions s ON s.Id=b.SessionId WHERE b.Kind=? AND b.OwnerId=? AND b.OwnerPath=?")
        .bind(kind).bind(owner).bind(path).fetch_optional(&mut **transaction).await.map_err(database)?;
    if let Some(row) = row {
        tool(
            transaction,
            &decode(row.get("Snapshot"))?,
            row.get("WorkspaceId"),
            row.get("SessionId"),
            row.get("RunId"),
            call,
            result,
        )
        .await?;
    }
    Ok(())
}

pub(super) async fn loadContext(
    transaction: &mut Transaction<'_, Sqlite>,
    snapshot: &SessionSnapshot,
    session: &str,
    run: &str,
) -> Result<Option<SourceMemoryContext>> {
    let scope = scope(snapshot)?;
    MemoryAccessRules::validateExecution(scope, run)?;
    let body: Option<String> = sqlx::query_scalar(
        "SELECT Body FROM MemoryPrivateContexts WHERE SessionId=? AND OwnerKey=?",
    )
    .bind(session)
    .bind(MemoryAccessRules::identity(session, run, scope))
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?;
    let context = body
        .map(|encoded| decode::<SourceMemoryContext>(&encoded))
        .transpose()?;
    if let Some(context) = &context {
        SourceContext::validateContext(context, snapshot, session, run)?;
    }
    Ok(context)
}

pub(super) async fn freezeContext(
    transaction: &mut Transaction<'_, Sqlite>,
    snapshot: &SessionSnapshot,
    workspace: &str,
    context: &SourceMemoryContext,
    message: Message,
) -> Result<SourceMemoryContext> {
    if let Some(saved) =
        loadContext(transaction, snapshot, &context.sessionId, &context.runId).await?
    {
        return Ok(saved);
    }
    crate::SourceContext::validateSelection(transaction, snapshot, workspace, context, message)
        .await?;
    sqlx::query("INSERT INTO MemoryPrivateContexts(SessionId,OwnerKey,Body) VALUES(?,?,?)")
        .bind(&context.sessionId)
        .bind(MemoryAccessRules::identity(
            &context.sessionId,
            &context.runId,
            scope(snapshot)?,
        ))
        .bind(encode(context)?)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    Ok(context.clone())
}

async fn enqueue(
    transaction: &mut Transaction<'_, Sqlite>,
    snapshot: &SessionSnapshot,
    workspace: &str,
    mut input: MemorySourceWrite,
) -> Result<()> {
    let Some(policy) = &snapshot.recipe.sourceMemory else {
        return Ok(());
    };
    capture::validatePolicy(snapshot, Some(workspace), None)?;
    let scope = scope(snapshot)?;
    input.provenance.execution = Some(scope.clone());
    input.sourceId = format!(
        "{}:{}",
        match input.provenance.kind {
            MemorySourceKind::Message => "message",
            _ => "toolResult",
        },
        digest(encode(&json!([input.sourceId, scope]))?.as_bytes())
    );
    input.operationId = format!("capture:{}", input.sourceId);
    let payload = encode(&input)?;
    for (alias, binding) in &policy.bindings {
        let collect = match input.provenance.kind {
            MemorySourceKind::Message => {
                binding.policy.visibleMessages
                    && (input.actor != MemorySourceActor::Assistant || binding.policy.assistantText)
            }
            MemorySourceKind::ToolResult => binding.policy.toolResults,
            _ => false,
        };
        if !collect {
            continue;
        }
        let archive = &snapshot.memoryArchives.as_ref().expect("validated")[alias];
        let key = digest(encode(&json!([archive.identity, input.sourceId]))?.as_bytes());
        sqlx::query("INSERT INTO MemoryCaptures(Id,Authority,SpaceId,SourceId,WorkspaceId,Archive,Policy,Provenance,ScopedInput,State) VALUES(?,?,?,?,?,?,?,?,?,'pending') ON CONFLICT(Authority,SpaceId,SourceId) DO NOTHING")
            .bind(key).bind(&archive.identity.authority).bind(&archive.identity.spaceId).bind(&input.sourceId).bind(workspace)
            .bind(encode(archive)?).bind(encode(&binding.policy)?).bind(encode(&input.provenance)?).bind(&payload)
            .execute(&mut **transaction).await.map_err(database)?;
    }
    Ok(())
}

pub(super) async fn message(
    transaction: &mut Transaction<'_, Sqlite>,
    snapshot: &SessionSnapshot,
    workspace: &str,
    session: &str,
    run: &str,
    message: &Message,
) -> Result<()> {
    // Forked history is supplied context, not a newly committed private fact.
    // Notifications can quote another Agent's memory and are not recursively captured.
    if crate::SessionRemoval::anonymousTransaction(transaction, session).await? {
        return Ok(());
    }
    if snapshot.recipe.sourceMemory.is_none()
        || message.id.starts_with("fork:")
        || message.id.starts_with("agentResult:")
    {
        return Ok(());
    }
    for index in 0..message.blocks.len() {
        if let Some(mut input) = capture::messageSource(session, run, message, index) {
            // Delegated inputs are instructions from execution, not verified human statements.
            if message.role == "user" {
                input.actor = MemorySourceActor::Derived;
            }
            enqueue(transaction, snapshot, workspace, input).await?;
        }
    }
    Ok(())
}

/// Enqueues the result of a call whose tool declares capture.
pub(super) async fn tool(
    transaction: &mut Transaction<'_, Sqlite>,
    snapshot: &SessionSnapshot,
    workspace: &str,
    session: &str,
    run: &str,
    call: &ToolCall,
    result: &ToolResult,
) -> Result<()> {
    if crate::SessionRemoval::anonymousTransaction(transaction, session).await? {
        return Ok(());
    }
    if snapshot.recipe.sourceMemory.is_none() {
        return Ok(());
    }
    enqueue(
        transaction,
        snapshot,
        workspace,
        capture::toolSource(session, run, call, result)?,
    )
    .await
}
