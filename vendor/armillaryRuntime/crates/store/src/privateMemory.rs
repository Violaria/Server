//! Private execution/step records share the archive queue and query receipts.
use super::*;
use armillaryCore::{memoryCapture as capture, memoryScope, sourceContext};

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
    memoryScope::validateExecution(scope, run)?;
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
        "SELECT memoryDigest FROM memoryPrivateBindings WHERE kind=? AND ownerId=? AND ownerPath=?",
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
    sqlx::query("INSERT INTO memoryPrivateBindings(sessionId,ownerKey,runId,kind,ownerId,ownerPath,snapshot,memoryDigest) VALUES(?,?,?,?,?,?,?,?)")
        .bind(session).bind(memoryScope::identity(session,run,scope)).bind(run).bind(kind).bind(owner).bind(path).bind(encode(&saved)?).bind(memoryDigest)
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
    let row=sqlx::query("SELECT a.snapshot,a.sessionId,s.workspaceId FROM agents a JOIN sessions s ON s.id=a.sessionId JOIN agentExecutions e ON e.agentId=a.id WHERE a.id=? AND e.id=?")
        .bind(agent).bind(execution).fetch_one(&mut **transaction).await.map_err(database)?;
    let mut snapshot: SessionSnapshot = decode(row.get("snapshot"))?;
    memoryScope::agent(&mut snapshot, agent, execution);
    let session: &str = row.get("sessionId");
    register(transaction, &snapshot, session, execution).await?;
    self::message(
        transaction,
        &snapshot,
        row.get("workspaceId"),
        session,
        execution,
        message,
    )
    .await
}

pub(super) async fn committedTool(
    transaction: &mut Transaction<'_, Sqlite>,
    scope: &crate::activityLog::ActivityScope<'_>,
    call: &ToolCall,
    result: &ToolResult,
) -> Result<()> {
    let (kind, owner, path) = match scope {
        crate::activityLog::ActivityScope::Agent { agent, execution } => {
            ("agent", *agent, *execution)
        }
        crate::activityLog::ActivityScope::Workflow { job, path } => ("workflow", *job, *path),
    };
    let row=sqlx::query("SELECT b.snapshot,b.sessionId,b.runId,s.workspaceId FROM memoryPrivateBindings b JOIN sessions s ON s.id=b.sessionId WHERE b.kind=? AND b.ownerId=? AND b.ownerPath=?")
        .bind(kind).bind(owner).bind(path).fetch_optional(&mut **transaction).await.map_err(database)?;
    if let Some(row) = row {
        tool(
            transaction,
            &decode(row.get("snapshot"))?,
            row.get("workspaceId"),
            row.get("sessionId"),
            row.get("runId"),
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
    memoryScope::validateExecution(scope, run)?;
    let body: Option<String> = sqlx::query_scalar(
        "SELECT body FROM memoryPrivateContexts WHERE sessionId=? AND ownerKey=?",
    )
    .bind(session)
    .bind(memoryScope::identity(session, run, scope))
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?;
    let context = body
        .map(|encoded| decode::<SourceMemoryContext>(&encoded))
        .transpose()?;
    if let Some(context) = &context {
        sourceContext::validateContext(context, snapshot, session, run)?;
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
    crate::sourceContext::validateSelection(transaction, snapshot, workspace, context, message)
        .await?;
    sqlx::query("INSERT INTO memoryPrivateContexts(sessionId,ownerKey,body) VALUES(?,?,?)")
        .bind(&context.sessionId)
        .bind(memoryScope::identity(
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
        sqlx::query("INSERT INTO memoryCaptures(id,authority,spaceId,sourceId,workspaceId,archive,policy,provenance,scopedInput,state) VALUES(?,?,?,?,?,?,?,?,?,'pending') ON CONFLICT(authority,spaceId,sourceId) DO NOTHING")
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
    if crate::sessionRemoval::anonymousTransaction(transaction, session).await? {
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
    if crate::sessionRemoval::anonymousTransaction(transaction, session).await? {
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
