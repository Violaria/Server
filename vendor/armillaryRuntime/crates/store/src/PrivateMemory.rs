//! Private execution/step records share the archive queue and query receipts.
use super::*;
use ArmillaryCore::{MemoryAccessRules, MemoryCapture as capture, SourceContext};

fn Scope(Snapshot: &SessionSnapshot) -> Result<&MemoryExecutionScope> {
    Snapshot.SourceMemoryExecution.as_ref().ok_or_else(|| {
        Fault::New(
            "Memory.ExecutionScope",
            "Private memory has no execution identity",
        )
    })
}

pub(super) async fn Register(
    Transaction: &mut Transaction<'_, Sqlite>,
    Snapshot: &SessionSnapshot,
    Session: &str,
    Run: &str,
) -> Result<()> {
    if Snapshot.Recipe.SourceMemory.is_none() {
        return Ok(());
    }
    let Scope = Scope(Snapshot)?;
    MemoryAccessRules::ValidateExecution(Scope, Run)?;
    let (Kind, Owner, Path) = match Scope {
        MemoryExecutionScope::Agent(Execution) => (
            "Agent",
            Execution.AgentId.as_str(),
            Execution.ExecutionId.as_str(),
        ),
        MemoryExecutionScope::Workflow(Execution) => (
            "Workflow",
            Execution.JobId.as_str(),
            Execution.StepPath.as_str(),
        ),
    };
    let MemoryDigest = Digest(
        Encode(&json!([
            Snapshot.Recipe.SourceMemory,
            Snapshot.Recipe.Prompts.get("SourceMemory"),
            Snapshot.Prompts.get("SourceMemory"),
            Snapshot.MemoryArchives,
            Scope
        ]))?
        .as_bytes(),
    );
    let Old: Option<String> = sqlx::query_scalar(
        "SELECT MemoryDigest FROM MemoryPrivateBindings WHERE Kind=? AND OwnerId=? AND OwnerPath=?",
    )
    .bind(Kind)
    .bind(Owner)
    .bind(Path)
    .fetch_optional(&mut **Transaction)
    .await
    .map_err(Database)?;
    if let Some(Old) = Old {
        if Old != MemoryDigest {
            return Err(Fault::New(
                "Memory.RoleConflict",
                "Private execution memory binding changed",
            ));
        }
        return Ok(());
    }
    let mut Saved = Snapshot.clone();
    Saved.SourceMemoryContext = None;
    sqlx::query("INSERT INTO MemoryPrivateBindings(SessionId,OwnerKey,RunId,Kind,OwnerId,OwnerPath,Snapshot,MemoryDigest) VALUES(?,?,?,?,?,?,?,?)")
        .bind(Session).bind(MemoryAccessRules::Identity(Session,Run,Scope)).bind(Run).bind(Kind).bind(Owner).bind(Path).bind(Encode(&Saved)?).bind(MemoryDigest)
        .execute(&mut **Transaction).await.map_err(Database)?;
    Ok(())
}

pub(super) async fn AgentMessage(
    Transaction: &mut Transaction<'_, Sqlite>,
    Agent: &str,
    Execution: &str,
    Message: &Message,
) -> Result<()> {
    if Message.Id.starts_with("fork:") || Message.Id.starts_with("agentResult:") {
        return Ok(());
    }
    let Row=sqlx::query("SELECT a.Snapshot,a.SessionId,s.WorkspaceId FROM Agents a JOIN Sessions s ON s.Id=a.SessionId JOIN AgentExecutions e ON e.AgentId=a.Id WHERE a.Id=? AND e.Id=?")
        .bind(Agent).bind(Execution).fetch_one(&mut **Transaction).await.map_err(Database)?;
    let mut Snapshot: SessionSnapshot = Decode(Row.get("Snapshot"))?;
    MemoryAccessRules::Agent(&mut Snapshot, Agent, Execution);
    let Session: &str = Row.get("SessionId");
    Register(Transaction, &Snapshot, Session, Execution).await?;
    self::Message(
        Transaction,
        &Snapshot,
        Row.get("WorkspaceId"),
        Session,
        Execution,
        Message,
    )
    .await
}

pub(super) async fn CommittedTool(
    Transaction: &mut Transaction<'_, Sqlite>,
    Scope: &crate::ActivityLog::ActivityScope<'_>,
    Call: &ToolCall,
    Result: &ToolResult,
) -> Result<()> {
    let (Kind, Owner, Path) = match Scope {
        crate::ActivityLog::ActivityScope::Agent { Agent, Execution } => {
            ("Agent", *Agent, *Execution)
        }
        crate::ActivityLog::ActivityScope::Workflow { Job, Path } => ("Workflow", *Job, *Path),
    };
    let Row=sqlx::query("SELECT b.Snapshot,b.SessionId,b.RunId,s.WorkspaceId FROM MemoryPrivateBindings b JOIN Sessions s ON s.Id=b.SessionId WHERE b.Kind=? AND b.OwnerId=? AND b.OwnerPath=?")
        .bind(Kind).bind(Owner).bind(Path).fetch_optional(&mut **Transaction).await.map_err(Database)?;
    if let Some(Row) = Row {
        Tool(
            Transaction,
            &Decode(Row.get("Snapshot"))?,
            Row.get("WorkspaceId"),
            Row.get("SessionId"),
            Row.get("RunId"),
            Call,
            Result,
        )
        .await?;
    }
    Ok(())
}

pub(super) async fn LoadContext(
    Transaction: &mut Transaction<'_, Sqlite>,
    Snapshot: &SessionSnapshot,
    Session: &str,
    Run: &str,
) -> Result<Option<SourceMemoryContext>> {
    let Scope = Scope(Snapshot)?;
    MemoryAccessRules::ValidateExecution(Scope, Run)?;
    let Body: Option<String> = sqlx::query_scalar(
        "SELECT Body FROM MemoryPrivateContexts WHERE SessionId=? AND OwnerKey=?",
    )
    .bind(Session)
    .bind(MemoryAccessRules::Identity(Session, Run, Scope))
    .fetch_optional(&mut **Transaction)
    .await
    .map_err(Database)?;
    let Context = Body
        .map(|Encoded| Decode::<SourceMemoryContext>(&Encoded))
        .transpose()?;
    if let Some(Context) = &Context {
        SourceContext::ValidateContext(Context, Snapshot, Session, Run)?;
    }
    Ok(Context)
}

pub(super) async fn FreezeContext(
    Transaction: &mut Transaction<'_, Sqlite>,
    Snapshot: &SessionSnapshot,
    Workspace: &str,
    Context: &SourceMemoryContext,
    Message: Message,
) -> Result<SourceMemoryContext> {
    if let Some(Saved) =
        LoadContext(Transaction, Snapshot, &Context.SessionId, &Context.RunId).await?
    {
        return Ok(Saved);
    }
    crate::SourceContext::ValidateSelection(Transaction, Snapshot, Workspace, Context, Message)
        .await?;
    sqlx::query("INSERT INTO MemoryPrivateContexts(SessionId,OwnerKey,Body) VALUES(?,?,?)")
        .bind(&Context.SessionId)
        .bind(MemoryAccessRules::Identity(
            &Context.SessionId,
            &Context.RunId,
            Scope(Snapshot)?,
        ))
        .bind(Encode(Context)?)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Ok(Context.clone())
}

async fn Enqueue(
    Transaction: &mut Transaction<'_, Sqlite>,
    Snapshot: &SessionSnapshot,
    Workspace: &str,
    mut Input: MemorySourceWrite,
) -> Result<()> {
    let Some(Policy) = &Snapshot.Recipe.SourceMemory else {
        return Ok(());
    };
    capture::ValidatePolicy(Snapshot, Some(Workspace), None)?;
    let Scope = Scope(Snapshot)?;
    Input.Provenance.Agent = Some(Snapshot.Recipe.Id.clone());
    Input.Provenance.Execution = Some(Scope.clone());
    Input.SourceId = format!(
        "{}:{}",
        match Input.Provenance.Kind {
            MemorySourceKind::Message => "Message",
            _ => "ToolResult",
        },
        Digest(Encode(&json!([Input.SourceId, Scope]))?.as_bytes())
    );
    Input.OperationId = format!("capture:{}", Input.SourceId);
    let Payload = Encode(&Input)?;
    for (Alias, Binding) in &Policy.Bindings {
        let Collect = match Input.Provenance.Kind {
            MemorySourceKind::Message => {
                Binding.Policy.VisibleMessages
                    && (Input.Actor != MemorySourceActor::Assistant || Binding.Policy.AssistantText)
            }
            MemorySourceKind::ToolResult => Binding.Policy.ToolResults,
            _ => false,
        };
        if !Collect {
            continue;
        }
        let Archive = &Snapshot.MemoryArchives.as_ref().expect("validated")[Alias];
        let Key = Digest(Encode(&json!([Archive.Identity, Input.SourceId]))?.as_bytes());
        sqlx::query("INSERT INTO MemoryCaptures(Id,Authority,SpaceId,SourceId,WorkspaceId,Archive,Policy,Provenance,ScopedInput,State) VALUES(?,?,?,?,?,?,?,?,?,'Pending') ON CONFLICT(Authority,SpaceId,SourceId) DO NOTHING")
            .bind(Key).bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).bind(&Input.SourceId).bind(Workspace)
            .bind(Encode(Archive)?).bind(Encode(&Binding.Policy)?).bind(Encode(&Input.Provenance)?).bind(&Payload)
            .execute(&mut **Transaction).await.map_err(Database)?;
    }
    Ok(())
}

pub(super) async fn Message(
    Transaction: &mut Transaction<'_, Sqlite>,
    Snapshot: &SessionSnapshot,
    Workspace: &str,
    Session: &str,
    Run: &str,
    Message: &Message,
) -> Result<()> {
    // Forked history is supplied context, not a newly committed private fact.
    // Notifications can quote another Agent's memory and are not recursively captured.
    if crate::SessionRemoval::AnonymousTransaction(Transaction, Session).await? {
        return Ok(());
    }
    if Snapshot.Recipe.SourceMemory.is_none()
        || Message.Id.starts_with("fork:")
        || Message.Id.starts_with("agentResult:")
    {
        return Ok(());
    }
    for Index in 0..Message.Blocks.len() {
        if let Some(mut Input) = capture::MessageSource(Session, Run, Message, Index) {
            // Delegated inputs are instructions from execution, not verified human statements.
            if Input.Actor == MemorySourceActor::User {
                Input.Actor = MemorySourceActor::Derived;
            }
            Enqueue(Transaction, Snapshot, Workspace, Input).await?;
        }
    }
    Ok(())
}

/// Enqueues the result of a call whose tool declares capture.
pub(super) async fn Tool(
    Transaction: &mut Transaction<'_, Sqlite>,
    Snapshot: &SessionSnapshot,
    Workspace: &str,
    Session: &str,
    Run: &str,
    Call: &ToolCall,
    Result: &ToolResult,
) -> Result<()> {
    if crate::SessionRemoval::AnonymousTransaction(Transaction, Session).await? {
        return Ok(());
    }
    if Snapshot.Recipe.SourceMemory.is_none() {
        return Ok(());
    }
    Enqueue(
        Transaction,
        Snapshot,
        Workspace,
        capture::ToolSource(Session, Run, Call, Result)?,
    )
    .await
}
