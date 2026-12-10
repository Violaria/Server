use super::*;

async fn accepted(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    key: &str,
    hash: Option<&str>,
) -> Result<Option<AgentAcceptance>> {
    if hash.is_some()
        && sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM AgentControls WHERE SessionId=? AND IdemKey=?)",
        )
        .bind(session)
        .bind(key)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?
    {
        return Err(Fault::new(
            "agent.idempotencyConflict",
            "Key already belongs to an Agent control",
        ));
    }
    let row = sqlx::query(
        "SELECT RequestHash,Body FROM AgentAcceptances WHERE SessionId=? AND IdemKey=?",
    )
    .bind(session)
    .bind(key)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?;
    row.map(|row| {
        if hash.is_some_and(|hash| hash != row.get::<String, _>("RequestHash")) {
            return Err(Fault::new(
                "agent.idempotencyConflict",
                "Agent acceptance key has another request",
            ));
        }
        decode(row.get("Body"))
    })
    .transpose()
}

/// Source identity is supplied by the trusted Host/tool adapter, never inferred
/// from prompt text. Validate it again inside the accepting transaction.
pub(super) async fn source(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    origin: &AgentOrigin,
    root: &SessionSnapshot,
) -> Result<(SessionSnapshot, Option<AgentIdentity>)> {
    match origin {
        AgentOrigin::Host(_) => Ok((root.clone(), None)),
        AgentOrigin::Run(run) => {
            let row = sqlx::query("SELECT Snapshot FROM Runs WHERE Id=? AND SessionId=? AND State='running' AND NOT EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=Runs.Id)")
                .bind(&run.runId).bind(session).fetch_optional(&mut **transaction).await.map_err(database)?.ok_or_else(notFound)?;
            Ok((decode(row.get("Snapshot"))?, None))
        }
        AgentOrigin::Execution(execution) => {
            Controls::originLive(transaction, session, origin).await?;
            let row = sqlx::query("SELECT a.Body,a.Snapshot FROM Agents a JOIN AgentExecutions e ON e.AgentId=a.Id WHERE e.Id=? AND a.SessionId=? AND e.State='running'")
                .bind(&execution.executionId).bind(session).fetch_optional(&mut **transaction).await.map_err(database)?.ok_or_else(notFound)?;
            Ok((decode(row.get("Snapshot"))?, Some(decode(row.get("Body"))?)))
        }
    }
}

async fn agentAuthority(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    origin: &AgentOrigin,
    caller: Option<&ArmillaryCore::Principals::Caller>,
) -> Result<(Option<String>, Option<String>)> {
    let row = match (origin, caller) {
        (AgentOrigin::Host(_), Some(caller)) => {
            return Ok((
                Some(encode(&caller.actor())?),
                caller.access().map(encode).transpose()?,
            ));
        }
        (AgentOrigin::Host(_), None) => {
            let principal: Option<String> =
                sqlx::query_scalar("SELECT PrincipalId FROM Sessions WHERE Id=?")
                    .bind(session)
                    .fetch_one(&mut **transaction)
                    .await
                    .map_err(database)?;
            if principal.is_some() {
                return Err(Fault::new(
                    "auth.scopeMissing",
                    "Operator admission requires a credential",
                ));
            }
            return Ok((
                Some(encode(
                    &ArmillaryCore::Principals::Caller::LocalOwner.actor(),
                )?),
                None,
            ));
        }
        (AgentOrigin::Run(parent), None) => {
            sqlx::query("SELECT Authority,AdmittedAccess FROM Runs WHERE Id=? AND SessionId=?")
                .bind(&parent.runId)
                .bind(session)
                .fetch_one(&mut **transaction)
                .await
                .map_err(database)?
        }
        (AgentOrigin::Execution(parent), None) => sqlx::query(
            "SELECT Authority,AdmittedAccess FROM AgentExecutions WHERE Id=? AND SessionId=?",
        )
        .bind(&parent.executionId)
        .bind(session)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?,
        _ => {
            return Err(Fault::new(
                "agent.permission",
                "An operator cannot supply a parent execution",
            ));
        }
    };
    Ok((row.get("Authority"), row.get("AdmittedAccess")))
}

impl Store {
    pub async fn acceptedAgent(
        &self,
        session: &str,
        keyValue: &str,
    ) -> Result<Option<AgentAcceptance>> {
        key(keyValue)?;
        self.session(session).await?;
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let receipt = accepted(&mut transaction, session, keyValue, None).await?;
        transaction.commit().await.map_err(database)?;
        Ok(receipt)
    }

    pub async fn acceptAgent(
        &self,
        session: &str,
        keyValue: &str,
        request: &AgentStartRequest,
    ) -> Result<AgentAcceptance> {
        self.acceptAgentFrom(session, keyValue, request, None).await
    }
    pub async fn acceptAgentFrom(
        &self,
        session: &str,
        keyValue: &str,
        request: &AgentStartRequest,
        caller: Option<&ArmillaryCore::Principals::Caller>,
    ) -> Result<AgentAcceptance> {
        key(keyValue)?;
        ValidateDocument("AgentStartRequest", &json!(request)).map_err(Agents::invalid)?;
        if request.input.len() > crate::Limits::AGENT_INPUT_BYTES {
            return Err(Agents::invalid(format!(
                "Agent input exceeds {} UTF-8 bytes",
                crate::Limits::AGENT_INPUT_BYTES
            )));
        }
        let hash = digest(encode(&json!({"operation":"start","request":request}))?.as_bytes());
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        if let Some(receipt) = accepted(&mut transaction, session, keyValue, Some(&hash)).await? {
            return Ok(receipt);
        }
        let root = sessionTransaction(&mut transaction, session, true).await?;
        Agents::validateSnapshot(&root)?;
        let policy = Agents::policy(&root)?;
        let (parent, parentIdentity) =
            source(&mut transaction, session, &request.origin, &root).await?;
        let depth = executionDepth(&mut transaction, session, &request.origin).await?;
        if depth > policy.maxDepth {
            return Err(Fault::new(
                "agent.depth",
                "Agent depth exceeds the Session limit",
            ));
        }
        let child = Agents::childSnapshot(&parent, &request.agent, &request.budget)?;
        requireAgentCapacity(&mut transaction, session, request, policy).await?;
        if let Some(team) = &request.team {
            Teams::requireTeam(&mut transaction, session, team).await?;
        }
        let inputSkill = ArmillaryCore::Skills::selected(
            &child,
            &request.input,
            request.skill.as_ref(),
            session,
            !matches!(request.origin, AgentOrigin::Host(_)),
        )?;
        let mut sourceMessages = if request.contextMode == AgentContextMode::Fork {
            let rows: Vec<String> = if let Some(parent) = &parentIdentity {
                sqlx::query_scalar(
                    "SELECT Body FROM AgentMessages WHERE AgentId=? ORDER BY Ordinal LIMIT 514",
                )
                .bind(&parent.id)
                .fetch_all(&mut **transaction)
                .await
                .map_err(database)?
            } else {
                sqlx::query_scalar(
                    "SELECT Body FROM Messages WHERE SessionId=? ORDER BY Ordinal LIMIT 514",
                )
                .bind(session)
                .fetch_all(&mut **transaction)
                .await
                .map_err(database)?
            };
            // LIMIT detects oversize; never present a truncated prefix as a full fork.
            if rows.len() > 513 {
                return Err(Fault::new(
                    "agent.transcriptLimit",
                    "Fork source exceeds the message bound",
                ));
            }
            let messages = rows
                .iter()
                .map(|encoded| decode(encoded))
                .collect::<Result<Vec<_>>>()?;
            Agents::forkContext(&messages, policy.maxTranscriptBytes)?
        } else {
            vec![]
        };
        Agents::scopeForkSkills(&mut sourceMessages, &child);
        let createdAt = now();
        let executionId = id();
        let account = format!("agent:{executionId}");
        let parentAccount = originKey(&mut transaction, session, &request.origin).await?;
        let mut deadline =
            instant() + chrono::Duration::seconds(request.budget.timeoutSeconds as i64);
        if let Some(parent) = &parentAccount {
            deadline = crate::Budgets::delegate(
                &mut transaction,
                parent,
                &account,
                session,
                request.budget.maxOutputTokens,
                request.budget.maxTurns,
                deadline,
            )
            .await?;
        } else {
            crate::Budgets::createAccount(
                &mut transaction,
                &account,
                session,
                request.budget.maxOutputTokens,
                request.budget.maxTurns,
                deadline,
            )
            .await?;
        }
        let identity = AgentIdentity {
            id: id(),
            sessionId: session.into(),
            name: request.name.clone(),
            team: request.team.clone(),
            parentAgentId: parentIdentity.as_ref().map(|parent| parent.id.clone()),
            alias: request.agent.clone(),
            definition: policy
                .bindings
                .get(&request.agent)
                .ok_or_else(|| Fault::new("agent.binding", "Agent alias is absent"))?
                .clone(),
            depth,
            context: Agents::contextEvidence(
                request.contextMode.clone(),
                (request.contextMode == AgentContextMode::Fork).then(|| request.origin.clone()),
                &sourceMessages,
            ),
            createdAt: createdAt.clone(),
        };
        let execution = AgentExecution {
            compaction: None,
            id: executionId,
            agentId: identity.id.clone(),
            sessionId: session.into(),
            origin: request.origin.clone(),
            state: AgentExecutionState::Queued,
            mode: request.mode.clone(),
            budget: request.budget.clone(),
            usage: AgentBudgetUsage {
                turns: 0,
                ownTokens: 0,
                delegatedTokens: 0,
                reservedTokens: 0,
            },
            createdAt: createdAt.clone(),
            deadlineAt: deadline.to_rfc3339_opts(SecondsFormat::Millis, true),
            updatedAt: createdAt,
            result: None,
            resultText: None,
            error: None,
        };
        let receipt = AgentAcceptance {
            agentId: identity.id.clone(),
            executionId: execution.id.clone(),
            requestDigest: hash.clone(),
        };
        sqlx::query(
            "INSERT INTO Agents(Id,SessionId,ParentAgentId,Name,Body,Snapshot) VALUES(?,?,?,?,?,?)",
        )
        .bind(&identity.id)
        .bind(session)
        .bind(&identity.parentAgentId)
        .bind(&identity.name)
        .bind(encode(&identity)?)
        .bind(encode(&child)?)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        let (authority, access) =
            agentAuthority(&mut transaction, session, &request.origin, caller).await?;
        let (kind, origin) = originParts(&request.origin);
        sqlx::query("INSERT INTO AgentExecutions(Id,AgentId,SessionId,State,OriginKind,OriginId,Body,Authority,AdmittedAccess) VALUES(?,?,?,'queued',?,?,?,?,?)")
            .bind(&execution.id).bind(&identity.id).bind(session).bind(kind).bind(origin).bind(encode(&execution)?).bind(authority).bind(access)
            .execute(&mut **transaction).await.map_err(database)?;
        for mut message in sourceMessages {
            message.id = format!("fork:{}", digest(message.id.as_bytes()));
            appendMessage(
                &mut transaction,
                &identity.id,
                &execution.id,
                &message,
                policy.maxTranscriptBytes,
            )
            .await?;
        }
        let mut input = textMessage("user", &request.input);
        input.id = format!("input:{}", execution.id);
        input.skill = inputSkill;
        appendMessage(
            &mut transaction,
            &identity.id,
            &execution.id,
            &input,
            policy.maxTranscriptBytes,
        )
        .await?;
        sqlx::query(
            "INSERT INTO AgentAcceptances(SessionId,IdemKey,RequestHash,Body) VALUES(?,?,?,?)",
        )
        .bind(session)
        .bind(keyValue)
        .bind(hash)
        .bind(encode(&receipt)?)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        notice(&mut transaction, session, "accepted", json!(receipt)).await?;
        transaction.commit().await.map_err(database)?;
        Ok(receipt)
    }
}

pub(super) async fn executionDepth(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    origin: &AgentOrigin,
) -> Result<u64> {
    let AgentOrigin::Execution(parent) = origin else {
        return Ok(1);
    };
    let count:i64=sqlx::query_scalar("WITH RECURSIVE Lineage(Id,OriginKind,OriginId) AS (SELECT Id,OriginKind,OriginId FROM AgentExecutions WHERE Id=? AND SessionId=? UNION SELECT e.Id,e.OriginKind,e.OriginId FROM AgentExecutions e JOIN Lineage l ON l.OriginKind='execution' AND l.OriginId=e.Id WHERE e.SessionId=?) SELECT count(*) FROM Lineage")
        .bind(&parent.executionId).bind(session).bind(session).fetch_one(&mut **transaction).await.map_err(database)?;
    Ok(count as u64 + 1)
}

/// Refuses a new Agent when the Session has no capacity left or its name is already taken.
async fn requireAgentCapacity(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    request: &AgentStartRequest,
    policy: &AgentPolicy,
) -> Result<()> {
    let (count, executions, active): (i64,i64,i64) = sqlx::query_as("SELECT (SELECT count(*) FROM Agents WHERE SessionId=?),(SELECT count(*) FROM AgentExecutions WHERE SessionId=?),(SELECT count(*) FROM AgentExecutions WHERE SessionId=? AND State IN ('queued','running','waitingApproval','paused','interrupted','reconcileRequired'))")
        .bind(session).bind(session).bind(session).fetch_one(&mut **transaction).await.map_err(database)?;
    if count >= policy.maxAgents as i64
        || executions >= policy.maxExecutions as i64
        || active >= policy.maxActiveExecutions as i64
    {
        return Err(Fault::new(
            "agent.capacity",
            "Session Agent capacity is exhausted",
        ));
    }
    if let Some(name) = &request.name {
        let taken: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Agents WHERE SessionId=? AND Name=?)")
                .bind(session)
                .bind(name)
                .fetch_one(&mut **transaction)
                .await
                .map_err(database)?;
        if taken {
            return Err(Fault::new(
                "agent.nameConflict",
                "Agent name is already registered in this Session",
            ));
        }
    }
    Ok(())
}

/// Refuses a continuation while the Agent is still executing or the Session has no execution capacity left.
async fn requireExecutionCapacity(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    agent: &str,
    policy: &AgentPolicy,
) -> Result<()> {
    let active:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentExecutions WHERE AgentId=? AND State NOT IN ('completed','failed','cancelled'))")
        .bind(agent).fetch_one(&mut **transaction).await.map_err(database)?;
    if active {
        return Err(Fault::new(
            "agent.busy",
            "Agent has an active, interrupted or unreconciled execution",
        ));
    }
    let (executions,active):(i64,i64)=sqlx::query_as("SELECT count(*),coalesce(sum(State NOT IN ('completed','failed','cancelled')),0) FROM AgentExecutions WHERE SessionId=?")
        .bind(session).fetch_one(&mut **transaction).await.map_err(database)?;
    if executions >= policy.maxExecutions as i64 || active >= policy.maxActiveExecutions as i64 {
        return Err(Fault::new(
            "agent.capacity",
            "Session execution capacity is exhausted",
        ));
    }
    Ok(())
}

/// Gives every tool call of the transcript a result before the next execution reads it.
async fn settleUnansweredCalls(
    transaction: &mut Transaction<'_, Sqlite>,
    agent: &str,
    maxTranscriptBytes: u64,
) -> Result<()> {
    // A cancelled batch can contain confirmed results not yet projected. Reuse
    // them, and mark never-dispatched/read-only abandoned calls as interrupted;
    // unknown effects were excluded by the capacity check and can never be silently repaired.
    let rows: Vec<String> =
        sqlx::query_scalar("SELECT Body FROM AgentMessages WHERE AgentId=? ORDER BY Ordinal")
            .bind(agent)
            .fetch_all(&mut **transaction)
            .await
            .map_err(database)?;
    let history: Vec<Message> = rows
        .iter()
        .map(|encoded| decode(encoded))
        .collect::<Result<_>>()?;
    let answered: std::collections::HashSet<_> = history
        .iter()
        .flat_map(|message| &message.blocks)
        .filter_map(|block| {
            block
                .toolResult
                .as_ref()
                .map(|result| result.callId.clone())
        })
        .collect();
    for call in history
        .iter()
        .flat_map(|message| &message.blocks)
        .filter_map(|block| block.toolCall.as_ref())
        .filter(|call| !answered.contains(&call.id))
    {
        let row=sqlx::query("SELECT ExecutionId,Result,Dispatched,SideEffect FROM AgentActivities WHERE AgentId=? AND Kind='tool' AND Id=? ORDER BY Sequence DESC LIMIT 1")
            .bind(agent).bind(&call.id).fetch_optional(&mut **transaction).await.map_err(database)?;
        if row.as_ref().is_some_and(|row| {
            row.get::<i64, _>("Dispatched") == 1
                && row.get::<String, _>("SideEffect") != "none"
                && row.get::<Option<String>, _>("Result").is_none()
        }) {
            return Err(Fault::new(
                "agent.reconcileRequired",
                "Previous effect has no confirmed result",
            ));
        }
        let result = if let Some(body) = row
            .as_ref()
            .and_then(|row| row.get::<Option<String>, _>("Result"))
        {
            decode::<ToolResult>(&body)?
        } else {
            ToolResult {
                skill: None,
                callId: call.id.clone(),
                name: call.name.clone(),
                content: json!({"error":{"code":"tool.interrupted","message":"Previous execution stopped before this call completed"}}),
                isError: true,
                artifacts: vec![],
                receipt: None,
            }
        };
        let last: String = sqlx::query_scalar(
            "SELECT Id FROM AgentExecutions WHERE AgentId=? ORDER BY Ordinal DESC LIMIT 1",
        )
        .bind(agent)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        let message = Message {
            native: None,
            id: format!("settled:{}", digest(call.id.as_bytes())),
            role: "tool".into(),
            skill: None,
            source: None,
            blocks: vec![ContentBlock {
                kind: "toolResult".into(),
                text: None,
                toolCall: None,
                toolResult: Some(result),
                artifact: None,
                nativeTool: None,
            }],
        };
        appendMessage(transaction, agent, &last, &message, maxTranscriptBytes).await?;
    }
    Ok(())
}

impl Store {
    pub async fn continueAgent(
        &self,
        session: &str,
        agent: &str,
        keyValue: &str,
        request: &AgentContinueRequest,
    ) -> Result<AgentAcceptance> {
        self.continueAgentFrom(session, agent, keyValue, request, None)
            .await
    }
    pub async fn continueAgentFrom(
        &self,
        session: &str,
        agent: &str,
        keyValue: &str,
        request: &AgentContinueRequest,
        caller: Option<&ArmillaryCore::Principals::Caller>,
    ) -> Result<AgentAcceptance> {
        key(keyValue)?;
        ValidateDocument("AgentContinueRequest", &json!(request)).map_err(Agents::invalid)?;
        if request.input.len() > crate::Limits::AGENT_INPUT_BYTES {
            return Err(Agents::invalid(format!(
                "Agent input exceeds {} UTF-8 bytes",
                crate::Limits::AGENT_INPUT_BYTES
            )));
        }
        let hash = digest(
            encode(&json!({"operation":"continue","agent":agent,"request":request}))?.as_bytes(),
        );
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let (identity, original) = agentTransaction(&mut transaction, session, agent).await?;
        if let Some(receipt) = accepted(&mut transaction, session, keyValue, Some(&hash)).await? {
            return Ok(receipt);
        }
        let root = sessionTransaction(&mut transaction, session, true).await?;
        Agents::validateSnapshot(&root)?;
        let policy = Agents::policy(&root)?;
        let (parent, _) = source(&mut transaction, session, &request.origin, &root).await?;
        if executionDepth(&mut transaction, session, &request.origin).await? > policy.maxDepth {
            return Err(Fault::new(
                "agent.depth",
                "Execution ancestry exceeds the Session limit",
            ));
        }
        let child = Agents::childSnapshot(&parent, &identity.alias, &request.budget)?;
        // Frozen authority cannot be broadened by selecting a more privileged new parent.
        if child.binding != original.binding
            || child.prompts != original.prompts
            || child.recipe.permissions != original.recipe.permissions
            || child.toolDefinitions != original.toolDefinitions
            || child.recipe.agents != original.recipe.agents
        {
            return Err(Fault::new(
                "agent.permission",
                "Continuation must preserve frozen Agent authority",
            ));
        }
        requireExecutionCapacity(&mut transaction, session, agent, policy).await?;
        settleUnansweredCalls(&mut transaction, agent, policy.maxTranscriptBytes).await?;
        let executionId = id();
        let account = format!("agent:{executionId}");
        let mut deadline =
            instant() + chrono::Duration::seconds(request.budget.timeoutSeconds as i64);
        if let Some(parent) = originKey(&mut transaction, session, &request.origin).await? {
            deadline = crate::Budgets::delegate(
                &mut transaction,
                &parent,
                &account,
                session,
                request.budget.maxOutputTokens,
                request.budget.maxTurns,
                deadline,
            )
            .await?;
        } else {
            crate::Budgets::createAccount(
                &mut transaction,
                &account,
                session,
                request.budget.maxOutputTokens,
                request.budget.maxTurns,
                deadline,
            )
            .await?;
        }
        let execution = AgentExecution {
            compaction: None,
            id: executionId,
            agentId: agent.into(),
            sessionId: session.into(),
            origin: request.origin.clone(),
            state: AgentExecutionState::Queued,
            mode: request.mode.clone(),
            budget: request.budget.clone(),
            usage: AgentBudgetUsage {
                turns: 0,
                ownTokens: 0,
                reservedTokens: 0,
                delegatedTokens: 0,
            },
            createdAt: now(),
            updatedAt: now(),
            deadlineAt: deadline.to_rfc3339_opts(SecondsFormat::Millis, true),
            result: None,
            resultText: None,
            error: None,
        };
        let (authority, access) =
            agentAuthority(&mut transaction, session, &request.origin, caller).await?;
        let (kind, origin) = originParts(&request.origin);
        sqlx::query("INSERT INTO AgentExecutions(Id,AgentId,SessionId,State,OriginKind,OriginId,Body,Authority,AdmittedAccess) VALUES(?,?,?,'queued',?,?,?,?,?)")
            .bind(&execution.id).bind(agent).bind(session).bind(kind).bind(origin).bind(encode(&execution)?).bind(authority).bind(access).execute(&mut **transaction).await.map_err(database)?;
        // Queued messages predate this explicit continuation. Consume their
        // bounded pages in the acceptance transaction, before its new instruction.
        while super::Inbox::consumeTransaction(
            &mut transaction,
            session,
            agent,
            &execution.id,
            policy.maxTranscriptBytes,
        )
        .await?
            > 0
        {}
        let mut input = textMessage("user", &request.input);
        input.id = format!("input:{}", execution.id);
        appendMessage(
            &mut transaction,
            agent,
            &execution.id,
            &input,
            policy.maxTranscriptBytes,
        )
        .await?;
        let receipt = AgentAcceptance {
            agentId: agent.into(),
            executionId: execution.id,
            requestDigest: hash.clone(),
        };
        sqlx::query(
            "INSERT INTO AgentAcceptances(SessionId,IdemKey,RequestHash,Body) VALUES(?,?,?,?)",
        )
        .bind(session)
        .bind(keyValue)
        .bind(hash)
        .bind(encode(&receipt)?)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        notice(&mut transaction, session, "accepted", json!(receipt)).await?;
        transaction.commit().await.map_err(database)?;
        Ok(receipt)
    }
}
