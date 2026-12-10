use super::*;

pub(super) fn request(value: &Option<ExecutionReservation>) -> Value {
    match value {
        None => Value::Null,
        Some(ExecutionReservation::Selector {
            id,
            candidateAttempt,
            resultDigest,
        }) => {
            json!({"kind":"selector","id":id,"candidateAttempt":candidateAttempt,"resultDigest":resultDigest})
        }
        Some(ExecutionReservation::Account(value)) => json!({"kind":"account","reference":value}),
        Some(ExecutionReservation::Workflow(value)) => json!({"kind":"workflow","reference":value}),
        Some(ExecutionReservation::ReserveRun { kind, tokens }) => {
            json!({"kind":"reserveRun","sampling":if *kind==ArmillaryCore::SamplingKind::Main {"main"}else{"summary"},"tokens":tokens})
        }
    }
}
pub(super) async fn authorize(
    transaction: &mut Transaction<'_, Sqlite>,
    intent: &GatewayCallIntent,
    modelRoute: Option<&str>,
) -> Result<()> {
    let owner = &intent.owner;
    let fence = intent.executionFence.as_ref();
    let expected = match owner {
        GatewayCallOwner::Agent(_) => Some("agent"),
        GatewayCallOwner::Workflow(_) => Some("workflow"),
        GatewayCallOwner::SpaceJob(_) => Some("spaceJob"),
        _ => None,
    };
    match (expected, fence) {
        (None, None) => {}
        (Some("spaceJob"), Some(fence))
            if matches!(fence.kind.as_str(), "memoryGeneration" | "memoryQuery") => {}
        (Some(kind), Some(fence)) if kind == fence.kind => {}
        _ => {
            return Err(Fault::new(
                "gateway.executionFence",
                "Owner requires its actual worker fence",
            ));
        }
    }
    let allowed:bool=match owner {
        GatewayCallOwner::Run(owner)=>{
            if owner.agentExecutionId.is_some() {return Err(invalid("Use explicit agent ownership instead of borrowing a Run"));}
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.Id=? AND s.Id=? AND r.State='running' AND s.State='active' AND NOT EXISTS(SELECT 1 FROM RunCancelIntents c WHERE c.RunId=r.Id))").bind(&owner.runId).bind(&owner.sessionId).fetch_one(&mut **transaction).await.map_err(database)?
        }
        GatewayCallOwner::Agent(owner)=>sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentExecutions e JOIN Sessions s ON s.Id=e.SessionId WHERE e.Id=? AND e.AgentId=? AND s.Id=? AND e.State='running' AND s.State='active' AND NOT EXISTS(SELECT 1 FROM AgentStopIntents c WHERE c.ExecutionId=e.Id))").bind(&owner.executionId).bind(&owner.agentId).bind(&owner.sessionId).fetch_one(&mut **transaction).await.map_err(database)?,
        GatewayCallOwner::Workflow(owner)=>sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM WorkflowSteps w JOIN Jobs j ON j.Id=w.JobId JOIN Sessions s ON s.Id=j.SessionId WHERE w.JobId=? AND w.StepPath=? AND s.Id=? AND j.State='running' AND j.CancelRequested=0 AND w.State='running' AND s.State='active')").bind(&owner.jobId).bind(&owner.stepId).bind(&owner.sessionId).fetch_one(&mut **transaction).await.map_err(database)?,
        GatewayCallOwner::SpaceJob(owner)=>sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM MemoryGenerations WHERE Id=? AND Authority=? AND SpaceId=? AND State='running') OR EXISTS(SELECT 1 FROM MemoryQueries WHERE Id=? AND Authority=? AND SpaceId=? AND State='running')").bind(&owner.jobId).bind(&owner.authority).bind(&owner.spaceId).bind(&owner.jobId).bind(&owner.authority).bind(&owner.spaceId).fetch_one(&mut **transaction).await.map_err(database)?,
        GatewayCallOwner::Job(owner)=>sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Jobs j JOIN Sessions s ON s.Id=j.SessionId WHERE j.Id=? AND s.Id=? AND j.Kind='capability' AND j.State='running' AND j.CancelRequested=0 AND s.State='active')").bind(&owner.jobId).bind(&owner.sessionId).fetch_one(&mut **transaction).await.map_err(database)?,
        GatewayCallOwner::Client(owner)=>sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM ModelCalls WHERE Id=? AND PrincipalId=? AND Status='running')").bind(&owner.callId).bind(&owner.principalId).fetch_one(&mut **transaction).await.map_err(database)?,
        GatewayCallOwner::Host(_)=>true, // Internal Host port; public callers cannot supply this authority.
        // Only the settled calls of a deleted anonymous Session carry it.
        GatewayCallOwner::Anonymous(_)=>false,
    };
    if !allowed {
        return Err(Fault::new(
            "gateway.owner",
            "Inference owner is absent, paused, cancelled or no longer active",
        ));
    }
    standing(transaction, owner, modelRoute).await?;
    match owner {
        GatewayCallOwner::Agent(owner) => {
            crate::Agents::authorizeGateway(transaction, owner, fence.expect("checked").epoch)
                .await?
        }
        GatewayCallOwner::Workflow(owner) => {
            let valid:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM WorkflowSteps WHERE JobId=? AND StepPath=? AND Attempt=? AND State='running')")
                .bind(&owner.jobId).bind(&owner.stepId).bind(fence.expect("checked").epoch as i64).fetch_one(&mut **transaction).await.map_err(database)?;
            if !valid {
                return Err(Fault::new(
                    "gateway.executionFence",
                    "Workflow step attempt has changed",
                ));
            }
        }
        GatewayCallOwner::SpaceJob(owner) => {
            let fence = fence.expect("checked");
            let timestamp = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(database)?
                .as_millis() as u64;
            let space = if fence.kind == "memoryGeneration" {
                let build = crate::MemoryGeneration::leased(
                    transaction,
                    &ArmillaryCore::MemoryGeneration::GenerationLease {
                        id: owner.jobId.clone(),
                        epoch: fence.epoch,
                    },
                    timestamp,
                )
                .await?;
                build.target.space
            } else {
                let work = crate::MemoryQuery::leased(
                    transaction,
                    &ArmillaryCore::MemoryQuery::QueryLease {
                        id: owner.jobId.clone(),
                        epoch: fence.epoch,
                    },
                    timestamp,
                )
                .await?;
                work.view.space
            };
            if space.authority != owner.authority || space.spaceId != owner.spaceId {
                return Err(invalid("Lease belongs to another memory space"));
            }
        }
        _ => {}
    }
    Ok(())
}
pub(super) async fn workspace(
    transaction: &mut Transaction<'_, Sqlite>,
    intent: &GatewayCallIntent,
) -> Result<Option<String>> {
    let session = match &intent.owner {
        GatewayCallOwner::Run(owner) => Some(&owner.sessionId),
        GatewayCallOwner::Agent(owner) => Some(&owner.sessionId),
        GatewayCallOwner::Workflow(owner) => Some(&owner.sessionId),
        GatewayCallOwner::Job(owner) => Some(&owner.sessionId),
        _ => None,
    };
    if let Some(session) = session {
        return sqlx::query_scalar("SELECT WorkspaceId FROM Sessions WHERE Id=?")
            .bind(session)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database);
    }
    if let GatewayCallOwner::SpaceJob(owner) = &intent.owner {
        let sql = match intent
            .executionFence
            .as_ref()
            .map(|fence| fence.kind.as_str())
        {
            Some("memoryGeneration") => {
                "SELECT WorkspaceId FROM MemoryGenerations WHERE Id=? AND Authority=? AND SpaceId=?"
            }
            Some("memoryQuery") => {
                "SELECT WorkspaceId FROM MemoryQueries WHERE Id=? AND Authority=? AND SpaceId=?"
            }
            _ => return Err(invalid("Memory call requires a job fence")),
        };
        return sqlx::query_scalar(sql)
            .bind(&owner.jobId)
            .bind(&owner.authority)
            .bind(&owner.spaceId)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database);
    }
    Ok(None)
}
pub(super) async fn checkWorkspace(
    transaction: &mut Transaction<'_, Sqlite>,
    call: &CallRecord,
) -> Result<()> {
    if call.workspaceId != workspace(transaction, &call.spec.intent).await? {
        return Err(Fault::new(
            "gateway.workspaceChanged",
            "Accepted execution workspace has changed",
        ));
    }
    Ok(())
}
pub(super) async fn reserve(
    store: &Store,
    transaction: &mut Transaction<'_, Sqlite>,
    call: &CallRecord,
    request: &Option<ExecutionReservation>,
    decision: &GatewayRouteDecision,
) -> Result<(
    Option<GatewayExecutionBudgetRef>,
    Option<GatewayWorkflowBudgetRef>,
    Option<GatewaySelectorBudgetRef>,
)> {
    let Some(request) = request else {
        if matches!(
            call.spec.intent.owner,
            GatewayCallOwner::Run(_) | GatewayCallOwner::Agent(_) | GatewayCallOwner::Workflow(_)
        ) && matches!(
            call.spec.intent.purpose,
            GatewayPurpose::Generate | GatewayPurpose::Summarize
        ) {
            return Err(invalid("Generation requires its execution budget"));
        }
        return Ok((None, None, None));
    };
    match request {
        ExecutionReservation::Selector {
            id,
            candidateAttempt,
            resultDigest,
        } => Ok((
            None,
            None,
            Some(
                Selectors::admit(
                    transaction,
                    call,
                    decision,
                    id,
                    candidateAttempt,
                    resultDigest,
                )
                .await?,
            ),
        )),
        ExecutionReservation::ReserveRun { kind, tokens } => {
            let GatewayCallOwner::Run(owner) = &call.spec.intent.owner else {
                return Err(invalid("Run reservation requires a Run owner"));
            };
            if (*kind != ArmillaryCore::SamplingKind::Main)
                != (call.spec.intent.purpose == GatewayPurpose::Summarize)
            {
                return Err(invalid("Sampling kind differs from call purpose"));
            }
            let reference = store
                .journal(&owner.sessionId, &owner.runId)
                .reserveSampleTransaction(
                    transaction,
                    *kind,
                    *tokens,
                    &decision.attemptId,
                    call.spec.selectionId.as_deref(),
                )
                .await?;
            Ok((Some(reference), None, None))
        }
        ExecutionReservation::Account(reference) => {
            ValidateDocument("GatewayExecutionBudgetRef", &json!(reference)).map_err(invalid)?;
            let (owner, session, account) = match &call.spec.intent.owner {
                GatewayCallOwner::Run(owner) => {
                    (format!("run:{}", owner.runId), &owner.sessionId, None)
                }
                GatewayCallOwner::Agent(owner) => {
                    let account = format!("agent:{}", owner.executionId);
                    (account.clone(), &owner.sessionId, Some(account))
                }
                _ => {
                    return Err(invalid(
                        "Account reservation requires Run or Agent ownership",
                    ));
                }
            };
            let row=sqlx::query("SELECT b.Owner,b.ReservedTokens,b.ResultDigest,a.Closed,a.SessionId,b.Kind FROM BudgetSamples b JOIN AgentBudgetAccounts a ON a.Id=b.AccountId WHERE b.AccountId=? AND b.Id=?").bind(&reference.accountId).bind(&reference.reservationId).fetch_optional(&mut **transaction).await.map_err(database)?.ok_or_else(||Fault::new("gateway.budget","Execution reservation does not exist"))?;
            if row.get::<String, _>("Owner") != owner
                || row.get::<String, _>("SessionId") != *session
                || row.get::<i64, _>("Closed") != 0
                || row.get::<Option<String>, _>("ResultDigest").is_some()
                || row.get::<i64, _>("ReservedTokens") as u64 != reference.reservedOutputTokens
                || account.is_some_and(|account| account != reference.accountId)
            {
                return Err(Fault::new(
                    "gateway.budget",
                    "Execution reservation is closed or belongs to another owner",
                ));
            }
            let expectedKind = if call.spec.intent.purpose == GatewayPurpose::Summarize {
                "summary"
            } else {
                "main"
            };
            if row.get::<String, _>("Kind") != expectedKind {
                return Err(invalid(
                    "Sampling reservation kind differs from call purpose",
                ));
            }
            Budgets::state(transaction, &reference.accountId)
                .await?
                .deadline()?;
            Ok((Some(reference.clone()), None, None))
        }
        ExecutionReservation::Workflow(reference) => {
            ValidateDocument("GatewayWorkflowBudgetRef", &json!(reference)).map_err(invalid)?;
            let GatewayCallOwner::Workflow(owner) = &call.spec.intent.owner else {
                return Err(invalid("Workflow reservation requires workflow ownership"));
            };
            if owner.sessionId != reference.sessionId
                || owner.jobId != reference.jobId
                || owner.stepId != reference.stepId
            {
                return Err(invalid("Workflow budget ownership changed"));
            }
            crate::WorkflowBudgets::enforce(transaction, &reference.jobId).await?;
            let row=sqlx::query("SELECT ReservedTokens,Result,State FROM WorkflowActivities WHERE JobId=? AND StepPath=? AND Id=? AND Kind='model'").bind(&reference.jobId).bind(&reference.stepId).bind(&reference.reservationId).fetch_optional(&mut **transaction).await.map_err(database)?.ok_or_else(||Fault::new("gateway.budget","Workflow reservation is absent"))?;
            if row.get::<Option<String>, _>("Result").is_some()
                || row.get::<String, _>("State") != "running"
                || row.get::<i64, _>("ReservedTokens") as u64 != reference.reservedOutputTokens
            {
                return Err(Fault::new(
                    "gateway.budget",
                    "Workflow reservation is already confirmed or changed",
                ));
            }
            Ok((None, Some(reference.clone()), None))
        }
    }
}

pub(super) async fn releaseUnsent(
    transaction: &mut Transaction<'_, Sqlite>,
    attempt: &GatewayAttempt,
) -> Result<()> {
    if Selectors::releaseUnsent(transaction, attempt).await? {
        return Ok(());
    }
    if let Some(reference) = &attempt.executionBudget {
        let row = sqlx::query(
            "SELECT ReservedTokens,ResultDigest FROM BudgetSamples WHERE AccountId=? AND Id=?",
        )
        .bind(&reference.accountId)
        .bind(&reference.reservationId)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        if row.get::<Option<String>, _>("ResultDigest").is_some() {
            return Err(Fault::new(
                "gateway.budget",
                "Confirmed sample cannot become unsent",
            ));
        }
        let selectorRefund = crate::ModelSelectors::Sampling::releaseUnsent(
            transaction,
            Some(&reference.accountId),
            None,
            &reference.reservationId,
        )
        .await?;
        let refund = row.get::<i64, _>("ReservedTokens") + selectorRefund as i64;
        let changed=sqlx::query("UPDATE AgentBudgetAccounts SET ReservedTokens=ReservedTokens-? WHERE Id=? AND ReservedTokens>=?").bind(refund).bind(&reference.accountId).bind(refund).execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if changed != 1 {
            return Err(database("Execution reservation is inconsistent"));
        }
        sqlx::query(
            "UPDATE BudgetSamples SET OutputTokens=0,ResultDigest=? WHERE AccountId=? AND Id=?",
        )
        .bind(format!("notSent:{}", attempt.attemptId))
        .bind(&reference.accountId)
        .bind(&reference.reservationId)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        let call = callTransaction(transaction, &attempt.callId).await?;
        if let GatewayCallOwner::Agent(owner) = call.spec.intent.owner {
            sqlx::query("UPDATE AgentActivities SET OutputTokens=0,State='interrupted' WHERE AgentId=? AND ExecutionId=? AND Id=? AND Kind='model' AND Result IS NULL")
                .bind(owner.agentId).bind(owner.executionId).bind(&reference.reservationId).execute(&mut **transaction).await.map_err(database)?;
        }
        let mut account = reference.accountId.clone();
        for _ in 0..64 {
            let parent: Option<String> = sqlx::query_scalar(
                "SELECT ParentAccount FROM BudgetHolds WHERE ChildAccount=? AND Settled=1",
            )
            .bind(&account)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
            let Some(parent) = parent else { return Ok(()) };
            if sqlx::query("UPDATE AgentBudgetAccounts SET DelegatedTokens=DelegatedTokens-? WHERE Id=? AND DelegatedTokens>=?").bind(refund).bind(&parent).bind(refund).execute(&mut **transaction).await.map_err(database)?.rows_affected()!=1 {return Err(database("Settled ancestor reservation is inconsistent"));}
            account = parent;
        }
        return Err(database("Budget ancestry exceeds bound"));
    }
    if let Some(reference) = &attempt.workflowBudget {
        crate::ModelSelectors::Sampling::releaseUnsent(
            transaction,
            None,
            Some((&reference.jobId, &reference.stepId)),
            &reference.reservationId,
        )
        .await?;
        sqlx::query("UPDATE WorkflowActivities SET OutputTokens=0,State='interrupted' WHERE JobId=? AND StepPath=? AND Id=? AND Kind='model' AND Result IS NULL").bind(&reference.jobId).bind(&reference.stepId).bind(&reference.reservationId).execute(&mut **transaction).await.map_err(database)?;
    }
    Ok(())
}

/// Recheck the accepting execution, independently of who owns the Session or approved a wait.
async fn standing(
    tx: &mut Transaction<'_, Sqlite>,
    owner: &GatewayCallOwner,
    modelRoute: Option<&str>,
) -> Result<()> {
    use ArmillaryCore::Principals::Resource;
    let job = match owner {
        GatewayCallOwner::Job(owner) => Some(&owner.jobId),
        GatewayCallOwner::Workflow(owner) => Some(&owner.jobId),
        _ => None,
    };
    let caller = if let Some(job) = job {
        let run: String = sqlx::query_scalar("SELECT RunId FROM Jobs WHERE Id=?")
            .bind(job)
            .fetch_one(&mut **tx)
            .await
            .map_err(database)?;
        crate::RunEffects::runCaller(tx, &run).await?
    } else {
        match owner {
            GatewayCallOwner::Run(owner) => crate::RunEffects::runCaller(tx, &owner.runId).await?,
            GatewayCallOwner::Agent(owner) => {
                crate::RunEffects::agentCaller(tx, &owner.executionId).await?
            }
            GatewayCallOwner::Client(owner) => {
                let row = sqlx::query("SELECT Authority,AdmittedAccess,NULLIF(PrincipalId,?) AS Owner,Target FROM ModelCalls WHERE Id=? AND PrincipalId=?")
                    .bind(ArmillaryCore::Principals::LOCAL_OWNER).bind(&owner.callId).bind(&owner.principalId).fetch_one(&mut **tx).await.map_err(database)?;
                let caller = crate::RunEffects::currentCaller(tx, &row).await?;
                let target: ModelCallTarget = decode(row.get("Target"))?;
                if caller.owner() != owner.principalId
                    || !caller.hasScope(&Scope::CallsWrite)
                    || !caller.allows(Resource::Models, &target.route.id)
                {
                    return Err(Fault::new(
                        "auth.grantRevoked",
                        "The accepting key no longer permits this model call",
                    ));
                }
                caller
            }
            _ => return Ok(()),
        }
    };
    if let Some(route) = modelRoute
        && !caller.allows(Resource::Models, route)
    {
        return Err(Fault::new(
            "auth.grantRevoked",
            "The accepting key does not grant the selected model route",
        )
        .param("resource", route));
    }
    Ok(())
}

pub(super) async fn authorizeCall(tx: &mut Transaction<'_, Sqlite>, spec: &CallSpec) -> Result<()> {
    let model = matches!(
        spec.intent.purpose,
        GatewayPurpose::Generate | GatewayPurpose::Measure | GatewayPurpose::Summarize
    );
    if model
        && spec.route.is_none()
        && matches!(
            spec.intent.owner,
            GatewayCallOwner::Run(_) | GatewayCallOwner::Agent(_) | GatewayCallOwner::Workflow(_)
        )
    {
        return Err(Fault::new(
            "gateway.modelRoute",
            "Session model dispatch requires a configured route",
        ));
    }
    let route = spec
        .route
        .as_ref()
        .filter(|_| model)
        .map(|snapshot| snapshot.route.id.as_str());
    authorize(tx, &spec.intent, route).await
}
