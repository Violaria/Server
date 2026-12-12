use super::*;

async fn Accepted(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Key: &str,
    Hash: Option<&str>,
) -> Result<Option<AgentAcceptance>> {
    if Hash.is_some()
        && sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM AgentControls WHERE SessionId=? AND IdemKey=?)",
        )
        .bind(Session)
        .bind(Key)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?
    {
        return Err(Fault::New(
            "Agent.IdempotencyConflict",
            "Key already belongs to an Agent control",
        ));
    }
    let Row = sqlx::query(
        "SELECT RequestHash,Body FROM AgentAcceptances WHERE SessionId=? AND IdemKey=?",
    )
    .bind(Session)
    .bind(Key)
    .fetch_optional(&mut **Transaction)
    .await
    .map_err(Database)?;
    Row.map(|Row| {
        if Hash.is_some_and(|Hash| Hash != Row.get::<String, _>("RequestHash")) {
            return Err(Fault::New(
                "Agent.IdempotencyConflict",
                "Agent acceptance key has another request",
            ));
        }
        Decode(Row.get("Body"))
    })
    .transpose()
}

/// Source identity is supplied by the trusted Host/tool adapter, never inferred
/// from prompt text. Validate it again inside the accepting transaction.
pub(super) async fn Source(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Origin: &AgentOrigin,
    Root: &SessionSnapshot,
) -> Result<(SessionSnapshot, Option<AgentIdentity>)> {
    match Origin {
        AgentOrigin::Host(_) => Ok((Root.clone(), None)),
        AgentOrigin::Run(Run) => {
            let Row = sqlx::query("SELECT Snapshot FROM Runs WHERE Id=? AND SessionId=? AND State='Running' AND NOT EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=Runs.Id)")
                .bind(&Run.RunId).bind(Session).fetch_optional(&mut **Transaction).await.map_err(Database)?.ok_or_else(NotFound)?;
            Ok((Decode(Row.get("Snapshot"))?, None))
        }
        AgentOrigin::Execution(Execution) => {
            Controls::OriginLive(Transaction, Session, Origin).await?;
            let Row = sqlx::query("SELECT a.Body,a.Snapshot FROM Agents a JOIN AgentExecutions e ON e.AgentId=a.Id WHERE e.Id=? AND a.SessionId=? AND e.State='Running'")
                .bind(&Execution.ExecutionId).bind(Session).fetch_optional(&mut **Transaction).await.map_err(Database)?.ok_or_else(NotFound)?;
            Ok((Decode(Row.get("Snapshot"))?, Some(Decode(Row.get("Body"))?)))
        }
    }
}

async fn AgentAuthority(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Origin: &AgentOrigin,
    Caller: Option<&ArmillaryServerPorts::Principals::Caller>,
) -> Result<(Option<String>, Option<String>)> {
    let Row = match (Origin, Caller) {
        (AgentOrigin::Host(_), Some(Caller)) => {
            return Ok((
                Some(Encode(&Caller.Actor())?),
                Caller.Access().map(Encode).transpose()?,
            ));
        }
        (AgentOrigin::Host(_), None) => {
            let Principal: Option<String> =
                sqlx::query_scalar("SELECT PrincipalId FROM Sessions WHERE Id=?")
                    .bind(Session)
                    .fetch_one(&mut **Transaction)
                    .await
                    .map_err(Database)?;
            if Principal.is_some() {
                return Err(Fault::New(
                    "Auth.ScopeMissing",
                    "Operator admission requires a credential",
                ));
            }
            return Ok((
                Some(Encode(
                    &ArmillaryServerPorts::Principals::Caller::LocalOwner.Actor(),
                )?),
                None,
            ));
        }
        (AgentOrigin::Run(Parent), None) => {
            sqlx::query("SELECT Authority,AdmittedAccess FROM Runs WHERE Id=? AND SessionId=?")
                .bind(&Parent.RunId)
                .bind(Session)
                .fetch_one(&mut **Transaction)
                .await
                .map_err(Database)?
        }
        (AgentOrigin::Execution(Parent), None) => sqlx::query(
            "SELECT Authority,AdmittedAccess FROM AgentExecutions WHERE Id=? AND SessionId=?",
        )
        .bind(&Parent.ExecutionId)
        .bind(Session)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?,
        _ => {
            return Err(Fault::New(
                "Agent.Permission",
                "An operator cannot supply a parent execution",
            ));
        }
    };
    Ok((Row.get("Authority"), Row.get("AdmittedAccess")))
}

/// The definition revision the Session froze for the Agent alias.
fn FrozenDefinition(
    Root: &SessionSnapshot,
    Policy: &AgentPolicy,
    Alias: &str,
) -> Result<VersionRef> {
    Root.AgentDefinitions
        .as_ref()
        .and_then(|Definitions| Definitions.get(Alias))
        .filter(|_| Policy.Bindings.contains_key(Alias))
        .map(|Resolved| VersionRef {
            Id: Resolved.Definition.Id.clone(),
            Revision: Resolved.Definition.Revision,
        })
        .ok_or_else(|| Fault::New("Agent.Binding", "Agent alias is absent"))
}

impl Store {
    pub async fn AcceptedAgent(
        &self,
        Session: &str,
        KeyValue: &str,
    ) -> Result<Option<AgentAcceptance>> {
        Key(KeyValue)?;
        self.Session(Session).await?;
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Receipt = Accepted(&mut Transaction, Session, KeyValue, None).await?;
        Transaction.commit().await.map_err(Database)?;
        Ok(Receipt)
    }

    pub async fn AcceptAgent(
        &self,
        Session: &str,
        KeyValue: &str,
        Request: &AgentStartRequest,
    ) -> Result<AgentAcceptance> {
        self.AcceptAgentFrom(Session, KeyValue, Request, None).await
    }
    pub async fn AcceptAgentFrom(
        &self,
        Session: &str,
        KeyValue: &str,
        Request: &AgentStartRequest,
        Caller: Option<&ArmillaryServerPorts::Principals::Caller>,
    ) -> Result<AgentAcceptance> {
        Key(KeyValue)?;
        ValidateDocument("AgentStartRequest", &json!(Request)).map_err(Agents::Invalid)?;
        if Request.Input.len() > crate::Limits::AgentInputBytes {
            return Err(Agents::Invalid(format!(
                "Agent input exceeds {} UTF-8 bytes",
                crate::Limits::AgentInputBytes
            )));
        }
        let Hash = Digest(Encode(&json!({"Operation":"Start","Request":Request}))?.as_bytes());
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        if let Some(Receipt) = Accepted(&mut Transaction, Session, KeyValue, Some(&Hash)).await? {
            return Ok(Receipt);
        }
        let Root = SessionTransaction(&mut Transaction, Session, true).await?;
        Agents::ValidateSnapshot(&Root)?;
        let Policy = Agents::Policy(&Root)?;
        let (Parent, ParentIdentity) =
            Source(&mut Transaction, Session, &Request.Origin, &Root).await?;
        let Depth = ExecutionDepth(&mut Transaction, Session, &Request.Origin).await?;
        if Depth > Policy.MaxDepth {
            return Err(Fault::New(
                "Agent.Depth",
                "Agent depth exceeds the Session limit",
            ));
        }
        let Child = Agents::ChildSnapshot(&Parent, &Request.Agent, &Request.Budget)?;
        RequireAgentCapacity(&mut Transaction, Session, Request, Policy).await?;
        if let Some(Team) = &Request.Team {
            Teams::RequireTeam(&mut Transaction, Session, Team).await?;
        }
        let InputSkill = ArmillaryServerPorts::Skills::Selected(
            &Child,
            &Request.Input,
            Request.Skill.as_ref(),
            Session,
            !matches!(Request.Origin, AgentOrigin::Host(_)),
        )?;
        let mut SourceMessages = if Request.ContextMode == AgentContextMode::Fork {
            let Rows: Vec<String> = if let Some(Parent) = &ParentIdentity {
                sqlx::query_scalar(
                    "SELECT Body FROM AgentMessages WHERE AgentId=? ORDER BY Ordinal LIMIT 514",
                )
                .bind(&Parent.Id)
                .fetch_all(&mut **Transaction)
                .await
                .map_err(Database)?
            } else {
                sqlx::query_scalar(
                    "SELECT Body FROM Messages WHERE SessionId=? ORDER BY Ordinal LIMIT 514",
                )
                .bind(Session)
                .fetch_all(&mut **Transaction)
                .await
                .map_err(Database)?
            };
            // LIMIT detects oversize; never present a truncated prefix as a full fork.
            if Rows.len() > 513 {
                return Err(Fault::New(
                    "Agent.TranscriptLimit",
                    "Fork source exceeds the message bound",
                ));
            }
            let Messages = Rows
                .iter()
                .map(|Encoded| Decode(Encoded))
                .collect::<Result<Vec<_>>>()?;
            Agents::ForkContext(&Messages, Policy.MaxTranscriptBytes)?
        } else {
            vec![]
        };
        Agents::ScopeForkSkills(&mut SourceMessages, &Child);
        let CreatedAt = Now();
        let ExecutionId = Id();
        let Account = format!("agent:{ExecutionId}");
        let ParentAccount = OriginKey(&mut Transaction, Session, &Request.Origin).await?;
        let mut Deadline =
            Instant() + chrono::Duration::seconds(Request.Budget.TimeoutSeconds as i64);
        if let Some(Parent) = &ParentAccount {
            Deadline = crate::Budgets::Delegate(
                &mut Transaction,
                Parent,
                &Account,
                Session,
                Request.Budget.MaxOutputTokens,
                Request.Budget.MaxTurns,
                Deadline,
            )
            .await?;
        } else {
            crate::Budgets::CreateAccount(
                &mut Transaction,
                &Account,
                Session,
                Request.Budget.MaxOutputTokens,
                Request.Budget.MaxTurns,
                Deadline,
            )
            .await?;
        }
        let Identity = AgentIdentity {
            Id: Id(),
            SessionId: Session.into(),
            Name: Request.Name.clone(),
            Team: Request.Team.clone(),
            ParentAgentId: ParentIdentity.as_ref().map(|Parent| Parent.Id.clone()),
            Alias: Request.Agent.clone(),
            Definition: FrozenDefinition(&Root, Policy, &Request.Agent)?,
            Depth,
            Context: Agents::ContextEvidence(
                Request.ContextMode.clone(),
                (Request.ContextMode == AgentContextMode::Fork).then(|| Request.Origin.clone()),
                &SourceMessages,
            ),
            CreatedAt: CreatedAt.clone(),
        };
        let Execution = AgentExecution {
            Compaction: None,
            Id: ExecutionId,
            AgentId: Identity.Id.clone(),
            SessionId: Session.into(),
            Origin: Request.Origin.clone(),
            State: AgentExecutionState::Queued,
            Mode: Request.Mode.clone(),
            Budget: Request.Budget.clone(),
            Usage: AgentBudgetUsage {
                Turns: 0,
                OwnTokens: 0,
                DelegatedTokens: 0,
                ReservedTokens: 0,
            },
            CreatedAt: CreatedAt.clone(),
            DeadlineAt: Deadline.to_rfc3339_opts(SecondsFormat::Millis, true),
            UpdatedAt: CreatedAt,
            Result: None,
            ResultText: None,
            Error: None,
        };
        let Receipt = AgentAcceptance {
            AgentId: Identity.Id.clone(),
            ExecutionId: Execution.Id.clone(),
            RequestDigest: Hash.clone(),
        };
        sqlx::query(
            "INSERT INTO Agents(Id,SessionId,ParentAgentId,Name,Body,Snapshot) VALUES(?,?,?,?,?,?)",
        )
        .bind(&Identity.Id)
        .bind(Session)
        .bind(&Identity.ParentAgentId)
        .bind(&Identity.Name)
        .bind(Encode(&Identity)?)
        .bind(Encode(&Child)?)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
        let (Authority, Access) =
            AgentAuthority(&mut Transaction, Session, &Request.Origin, Caller).await?;
        let (Kind, Origin) = OriginParts(&Request.Origin);
        sqlx::query("INSERT INTO AgentExecutions(Id,AgentId,SessionId,State,OriginKind,OriginId,Body,Authority,AdmittedAccess) VALUES(?,?,?,'Queued',?,?,?,?,?)")
            .bind(&Execution.Id).bind(&Identity.Id).bind(Session).bind(Kind).bind(Origin).bind(Encode(&Execution)?).bind(Authority).bind(Access)
            .execute(&mut **Transaction).await.map_err(Database)?;
        for mut Message in SourceMessages {
            Message.Id = format!("fork:{}", Digest(Message.Id.as_bytes()));
            AppendMessage(
                &mut Transaction,
                &Identity.Id,
                &Execution.Id,
                &Message,
                Policy.MaxTranscriptBytes,
            )
            .await?;
        }
        let mut Input = TextMessage("User", &Request.Input);
        Input.Id = format!("input:{}", Execution.Id);
        Input.Skill = InputSkill;
        AppendMessage(
            &mut Transaction,
            &Identity.Id,
            &Execution.Id,
            &Input,
            Policy.MaxTranscriptBytes,
        )
        .await?;
        sqlx::query(
            "INSERT INTO AgentAcceptances(SessionId,IdemKey,RequestHash,Body) VALUES(?,?,?,?)",
        )
        .bind(Session)
        .bind(KeyValue)
        .bind(Hash)
        .bind(Encode(&Receipt)?)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
        Notice(&mut Transaction, Session, "Accepted", json!(Receipt)).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Receipt)
    }
}

pub(super) async fn ExecutionDepth(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Origin: &AgentOrigin,
) -> Result<u64> {
    let AgentOrigin::Execution(Parent) = Origin else {
        return Ok(1);
    };
    let Count:i64=sqlx::query_scalar("WITH RECURSIVE Lineage(Id,OriginKind,OriginId) AS (SELECT Id,OriginKind,OriginId FROM AgentExecutions WHERE Id=? AND SessionId=? UNION SELECT e.Id,e.OriginKind,e.OriginId FROM AgentExecutions e JOIN Lineage l ON l.OriginKind='Execution' AND l.OriginId=e.Id WHERE e.SessionId=?) SELECT count(*) FROM Lineage")
        .bind(&Parent.ExecutionId).bind(Session).bind(Session).fetch_one(&mut **Transaction).await.map_err(Database)?;
    Ok(Count as u64 + 1)
}

/// Refuses a new Agent when the Session has no capacity left or its name is already taken.
async fn RequireAgentCapacity(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Request: &AgentStartRequest,
    Policy: &AgentPolicy,
) -> Result<()> {
    let (Count, Executions, Active): (i64,i64,i64) = sqlx::query_as("SELECT (SELECT count(*) FROM Agents WHERE SessionId=?),(SELECT count(*) FROM AgentExecutions WHERE SessionId=?),(SELECT count(*) FROM AgentExecutions WHERE SessionId=? AND State IN ('Queued','Running','WaitingApproval','Paused','Interrupted','ReconcileRequired'))")
        .bind(Session).bind(Session).bind(Session).fetch_one(&mut **Transaction).await.map_err(Database)?;
    if Count >= Policy.MaxAgents as i64
        || Executions >= Policy.MaxExecutions as i64
        || Active >= Policy.MaxActiveExecutions as i64
    {
        return Err(Fault::New(
            "Agent.Capacity",
            "Session Agent capacity is exhausted",
        ));
    }
    if let Some(Name) = &Request.Name {
        let Taken: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Agents WHERE SessionId=? AND Name=?)")
                .bind(Session)
                .bind(Name)
                .fetch_one(&mut **Transaction)
                .await
                .map_err(Database)?;
        if Taken {
            return Err(Fault::New(
                "Agent.NameConflict",
                "Agent name is already registered in this Session",
            ));
        }
    }
    Ok(())
}

/// Refuses a continuation while the Agent is still executing or the Session has no execution capacity left.
async fn RequireExecutionCapacity(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Agent: &str,
    Policy: &AgentPolicy,
) -> Result<()> {
    let Active:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentExecutions WHERE AgentId=? AND State NOT IN ('Completed','Failed','Cancelled'))")
        .bind(Agent).fetch_one(&mut **Transaction).await.map_err(Database)?;
    if Active {
        return Err(Fault::New(
            "Agent.Busy",
            "Agent has an active, interrupted or unreconciled execution",
        ));
    }
    let (Executions,Active):(i64,i64)=sqlx::query_as("SELECT count(*),coalesce(sum(State NOT IN ('Completed','Failed','Cancelled')),0) FROM AgentExecutions WHERE SessionId=?")
        .bind(Session).fetch_one(&mut **Transaction).await.map_err(Database)?;
    if Executions >= Policy.MaxExecutions as i64 || Active >= Policy.MaxActiveExecutions as i64 {
        return Err(Fault::New(
            "Agent.Capacity",
            "Session execution capacity is exhausted",
        ));
    }
    Ok(())
}

/// Gives every tool call of the transcript a result before the next execution reads it.
async fn SettleUnansweredCalls(
    Transaction: &mut Transaction<'_, Sqlite>,
    Agent: &str,
    MaxTranscriptBytes: u64,
) -> Result<()> {
    // A cancelled batch can contain confirmed results not yet projected. Reuse
    // them, and mark never-dispatched/read-only abandoned calls as interrupted;
    // unknown effects were excluded by the capacity check and can never be silently repaired.
    let Rows: Vec<String> =
        sqlx::query_scalar("SELECT Body FROM AgentMessages WHERE AgentId=? ORDER BY Ordinal")
            .bind(Agent)
            .fetch_all(&mut **Transaction)
            .await
            .map_err(Database)?;
    let History: Vec<Message> = Rows
        .iter()
        .map(|Encoded| Decode(Encoded))
        .collect::<Result<_>>()?;
    let Answered: std::collections::HashSet<_> = History
        .iter()
        .flat_map(|Message| &Message.Blocks)
        .filter_map(|Block| {
            Block
                .ToolResult
                .as_ref()
                .map(|Result| Result.CallId.clone())
        })
        .collect();
    for Call in History
        .iter()
        .flat_map(|Message| &Message.Blocks)
        .filter_map(|Block| Block.ToolCall.as_ref())
        .filter(|Call| !Answered.contains(&Call.Id))
    {
        let Row=sqlx::query("SELECT ExecutionId,Result,Dispatched,SideEffect FROM AgentActivities WHERE AgentId=? AND Kind='Tool' AND Id=? ORDER BY Sequence DESC LIMIT 1")
            .bind(Agent).bind(&Call.Id).fetch_optional(&mut **Transaction).await.map_err(Database)?;
        if Row.as_ref().is_some_and(|Row| {
            Row.get::<i64, _>("Dispatched") == 1
                && Row.get::<String, _>("SideEffect") != "None"
                && Row.get::<Option<String>, _>("Result").is_none()
        }) {
            return Err(Fault::New(
                "Agent.ReconcileRequired",
                "Previous effect has no confirmed result",
            ));
        }
        let Result = if let Some(Body) = Row
            .as_ref()
            .and_then(|Row| Row.get::<Option<String>, _>("Result"))
        {
            Decode::<ToolResult>(&Body)?
        } else {
            ToolResult {
                Skill: None,
                CallId: Call.Id.clone(),
                Name: Call.Name.clone(),
                Content: json!({"Error":{"Code":"Tool.Interrupted","Message":"Previous execution stopped before this call completed"}}),
                IsError: true,
                Artifacts: vec![],
                Receipt: None,
            }
        };
        let Last: String = sqlx::query_scalar(
            "SELECT Id FROM AgentExecutions WHERE AgentId=? ORDER BY Ordinal DESC LIMIT 1",
        )
        .bind(Agent)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
        let Message = Message {
            Native: None,
            Id: format!("settled:{}", Digest(Call.Id.as_bytes())),
            Role: "Tool".into(),
            Skill: None,
            Source: None,
            Blocks: vec![ContentBlock {
                Kind: "ToolResult".into(),
                Text: None,
                ToolCall: None,
                ToolResult: Some(Result),
                Artifact: None,
                NativeTool: None,
            }],
        };
        AppendMessage(Transaction, Agent, &Last, &Message, MaxTranscriptBytes).await?;
    }
    Ok(())
}

impl Store {
    pub async fn ContinueAgent(
        &self,
        Session: &str,
        Agent: &str,
        KeyValue: &str,
        Request: &AgentContinueRequest,
    ) -> Result<AgentAcceptance> {
        self.ContinueAgentFrom(Session, Agent, KeyValue, Request, None)
            .await
    }
    pub async fn ContinueAgentFrom(
        &self,
        Session: &str,
        Agent: &str,
        KeyValue: &str,
        Request: &AgentContinueRequest,
        Caller: Option<&ArmillaryServerPorts::Principals::Caller>,
    ) -> Result<AgentAcceptance> {
        Key(KeyValue)?;
        ValidateDocument("AgentContinueRequest", &json!(Request)).map_err(Agents::Invalid)?;
        if Request.Input.len() > crate::Limits::AgentInputBytes {
            return Err(Agents::Invalid(format!(
                "Agent input exceeds {} UTF-8 bytes",
                crate::Limits::AgentInputBytes
            )));
        }
        let Hash = Digest(
            Encode(&json!({"Operation":"Continue","Agent":Agent,"Request":Request}))?.as_bytes(),
        );
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let (Identity, Original) = AgentTransaction(&mut Transaction, Session, Agent).await?;
        if let Some(Receipt) = Accepted(&mut Transaction, Session, KeyValue, Some(&Hash)).await? {
            return Ok(Receipt);
        }
        let Root = SessionTransaction(&mut Transaction, Session, true).await?;
        Agents::ValidateSnapshot(&Root)?;
        let Policy = Agents::Policy(&Root)?;
        let (Parent, _) = Source(&mut Transaction, Session, &Request.Origin, &Root).await?;
        if ExecutionDepth(&mut Transaction, Session, &Request.Origin).await? > Policy.MaxDepth {
            return Err(Fault::New(
                "Agent.Depth",
                "Execution ancestry exceeds the Session limit",
            ));
        }
        let Child = Agents::ChildSnapshot(&Parent, &Identity.Alias, &Request.Budget)?;
        // Frozen authority cannot be broadened by selecting a more privileged new parent.
        if Child.Binding != Original.Binding
            || Child.Prompts != Original.Prompts
            || Child.Recipe.Permissions != Original.Recipe.Permissions
            || Child.ToolDefinitions != Original.ToolDefinitions
            || Child.Recipe.Agents != Original.Recipe.Agents
        {
            return Err(Fault::New(
                "Agent.Permission",
                "Continuation must preserve frozen Agent authority",
            ));
        }
        RequireExecutionCapacity(&mut Transaction, Session, Agent, Policy).await?;
        SettleUnansweredCalls(&mut Transaction, Agent, Policy.MaxTranscriptBytes).await?;
        let ExecutionId = Id();
        let Account = format!("agent:{ExecutionId}");
        let mut Deadline =
            Instant() + chrono::Duration::seconds(Request.Budget.TimeoutSeconds as i64);
        if let Some(Parent) = OriginKey(&mut Transaction, Session, &Request.Origin).await? {
            Deadline = crate::Budgets::Delegate(
                &mut Transaction,
                &Parent,
                &Account,
                Session,
                Request.Budget.MaxOutputTokens,
                Request.Budget.MaxTurns,
                Deadline,
            )
            .await?;
        } else {
            crate::Budgets::CreateAccount(
                &mut Transaction,
                &Account,
                Session,
                Request.Budget.MaxOutputTokens,
                Request.Budget.MaxTurns,
                Deadline,
            )
            .await?;
        }
        let Execution = AgentExecution {
            Compaction: None,
            Id: ExecutionId,
            AgentId: Agent.into(),
            SessionId: Session.into(),
            Origin: Request.Origin.clone(),
            State: AgentExecutionState::Queued,
            Mode: Request.Mode.clone(),
            Budget: Request.Budget.clone(),
            Usage: AgentBudgetUsage {
                Turns: 0,
                OwnTokens: 0,
                ReservedTokens: 0,
                DelegatedTokens: 0,
            },
            CreatedAt: Now(),
            UpdatedAt: Now(),
            DeadlineAt: Deadline.to_rfc3339_opts(SecondsFormat::Millis, true),
            Result: None,
            ResultText: None,
            Error: None,
        };
        let (Authority, Access) =
            AgentAuthority(&mut Transaction, Session, &Request.Origin, Caller).await?;
        let (Kind, Origin) = OriginParts(&Request.Origin);
        sqlx::query("INSERT INTO AgentExecutions(Id,AgentId,SessionId,State,OriginKind,OriginId,Body,Authority,AdmittedAccess) VALUES(?,?,?,'Queued',?,?,?,?,?)")
            .bind(&Execution.Id).bind(Agent).bind(Session).bind(Kind).bind(Origin).bind(Encode(&Execution)?).bind(Authority).bind(Access).execute(&mut **Transaction).await.map_err(Database)?;
        // Queued messages predate this explicit continuation. Consume their
        // bounded pages in the acceptance transaction, before its new instruction.
        while super::Inbox::ConsumeTransaction(
            &mut Transaction,
            Session,
            Agent,
            &Execution.Id,
            Policy.MaxTranscriptBytes,
        )
        .await?
            > 0
        {}
        let mut Input = TextMessage("User", &Request.Input);
        Input.Id = format!("input:{}", Execution.Id);
        AppendMessage(
            &mut Transaction,
            Agent,
            &Execution.Id,
            &Input,
            Policy.MaxTranscriptBytes,
        )
        .await?;
        let Receipt = AgentAcceptance {
            AgentId: Agent.into(),
            ExecutionId: Execution.Id,
            RequestDigest: Hash.clone(),
        };
        sqlx::query(
            "INSERT INTO AgentAcceptances(SessionId,IdemKey,RequestHash,Body) VALUES(?,?,?,?)",
        )
        .bind(Session)
        .bind(KeyValue)
        .bind(Hash)
        .bind(Encode(&Receipt)?)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
        Notice(&mut Transaction, Session, "Accepted", json!(Receipt)).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Receipt)
    }
}
