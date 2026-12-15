use super::*;

pub(super) fn Request(Value: &Option<ExecutionReservation>) -> Value {
    match Value {
        None => Value::Null,
        Some(ExecutionReservation::Selector {
            Id,
            CandidateAttempt,
            ResultDigest,
        }) => {
            json!({"Kind":"Selector","Id":Id,"CandidateAttempt":CandidateAttempt,"ResultDigest":ResultDigest})
        }
        Some(ExecutionReservation::Account(Value)) => json!({"Kind":"Account","Reference":Value}),
        Some(ExecutionReservation::Workflow(Value)) => json!({"Kind":"Workflow","Reference":Value}),
        Some(ExecutionReservation::ReserveRun { Kind, Tokens }) => {
            json!({"Kind":"ReserveRun","Sampling":if *Kind==ArmillaryServerPorts::SamplingKind::Main {"Main"}else{"Summary"},"Tokens":Tokens})
        }
    }
}
pub(super) async fn Authorize(
    Transaction: &mut Transaction<'_, Sqlite>,
    Intent: &GatewayCallIntent,
    ModelRoute: Option<&str>,
) -> Result<()> {
    let Owner = &Intent.Owner;
    let Fence = Intent.ExecutionFence.as_ref();
    let Expected = match Owner {
        GatewayCallOwner::Agent(_) => Some("Agent"),
        GatewayCallOwner::Workflow(_) => Some("Workflow"),
        GatewayCallOwner::SpaceJob(_) => Some("SpaceJob"),
        _ => None,
    };
    match (Expected, Fence) {
        (None, None) => {}
        (Some("SpaceJob"), Some(Fence))
            if matches!(Fence.Kind.as_str(), "MemoryGeneration" | "MemoryQuery") => {}
        (Some(Kind), Some(Fence)) if Kind == Fence.Kind => {}
        _ => {
            return Err(Fault::New(
                "Gateway.ExecutionFence",
                "Owner requires its actual worker fence",
            ));
        }
    }
    let Allowed:bool=match Owner {
        GatewayCallOwner::Run(Owner)=>{
            if Owner.AgentExecutionId.is_some() {return Err(Invalid("Use explicit agent ownership instead of borrowing a Run"));}
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.Id=? AND s.Id=? AND r.State='Running' AND s.State='Active' AND NOT EXISTS(SELECT 1 FROM RunCancelIntents c WHERE c.RunId=r.Id))").bind(&Owner.RunId).bind(&Owner.SessionId).fetch_one(&mut **Transaction).await.map_err(Database)?
        }
        GatewayCallOwner::Agent(Owner)=>sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM AgentExecutions e JOIN Sessions s ON s.Id=e.SessionId WHERE e.Id=? AND e.AgentId=? AND s.Id=? AND e.State='Running' AND s.State='Active' AND NOT EXISTS(SELECT 1 FROM AgentStopIntents c WHERE c.ExecutionId=e.Id))").bind(&Owner.ExecutionId).bind(&Owner.AgentId).bind(&Owner.SessionId).fetch_one(&mut **Transaction).await.map_err(Database)?,
        GatewayCallOwner::Workflow(Owner)=>sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM WorkflowSteps w JOIN Jobs j ON j.Id=w.JobId JOIN Sessions s ON s.Id=j.SessionId WHERE w.JobId=? AND w.StepPath=? AND s.Id=? AND j.State='Running' AND j.CancelRequested=0 AND w.State='Running' AND s.State='Active')").bind(&Owner.JobId).bind(&Owner.StepId).bind(&Owner.SessionId).fetch_one(&mut **Transaction).await.map_err(Database)?,
        GatewayCallOwner::SpaceJob(Owner)=>sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM MemoryGenerations WHERE Id=? AND Authority=? AND SpaceId=? AND State='Running') OR EXISTS(SELECT 1 FROM MemoryQueries WHERE Id=? AND Authority=? AND SpaceId=? AND State='Running')").bind(&Owner.JobId).bind(&Owner.Authority).bind(&Owner.SpaceId).bind(&Owner.JobId).bind(&Owner.Authority).bind(&Owner.SpaceId).fetch_one(&mut **Transaction).await.map_err(Database)?,
        GatewayCallOwner::Job(Owner)=>sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Jobs j JOIN Sessions s ON s.Id=j.SessionId WHERE j.Id=? AND s.Id=? AND j.Kind='Capability' AND j.State='Running' AND j.CancelRequested=0 AND s.State='Active')").bind(&Owner.JobId).bind(&Owner.SessionId).fetch_one(&mut **Transaction).await.map_err(Database)?,
        GatewayCallOwner::Client(Owner)=>sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM ModelCalls WHERE Id=? AND PrincipalId=? AND Status='Running')").bind(&Owner.CallId).bind(&Owner.PrincipalId).fetch_one(&mut **Transaction).await.map_err(Database)?,
        GatewayCallOwner::Host(Owner)=>match &Owner.SessionId {
            Some(Session)=>sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Sessions WHERE Id=? AND State='Active')").bind(Session).fetch_one(&mut **Transaction).await.map_err(Database)?,
            None=>true,
        },
        // Only the settled calls of a deleted anonymous Session carry it.
        GatewayCallOwner::Anonymous(_)=>false,
    };
    if !Allowed {
        return Err(Fault::New(
            "Gateway.Owner",
            "Inference owner is absent, paused, cancelled or no longer active",
        ));
    }
    Standing(Transaction, Owner, ModelRoute).await?;
    match Owner {
        GatewayCallOwner::Agent(Owner) => {
            crate::Agents::AuthorizeGateway(Transaction, Owner, Fence.expect("checked").Epoch)
                .await?
        }
        GatewayCallOwner::Workflow(Owner) => {
            let Valid:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM WorkflowSteps WHERE JobId=? AND StepPath=? AND Attempt=? AND State='Running')")
                .bind(&Owner.JobId).bind(&Owner.StepId).bind(Fence.expect("checked").Epoch as i64).fetch_one(&mut **Transaction).await.map_err(Database)?;
            if !Valid {
                return Err(Fault::New(
                    "Gateway.ExecutionFence",
                    "Workflow step attempt has changed",
                ));
            }
        }
        GatewayCallOwner::SpaceJob(Owner) => {
            let Fence = Fence.expect("checked");
            let Timestamp = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(Database)?
                .as_millis() as u64;
            let Space = if Fence.Kind == "MemoryGeneration" {
                let Build = crate::MemoryGeneration::Leased(
                    Transaction,
                    &ArmillaryServerPorts::MemoryGeneration::GenerationLease {
                        Id: Owner.JobId.clone(),
                        Epoch: Fence.Epoch,
                    },
                    Timestamp,
                )
                .await?;
                Build.Target.Space
            } else {
                let Work = crate::MemoryQuery::Leased(
                    Transaction,
                    &ArmillaryServerPorts::MemoryQuery::QueryLease {
                        Id: Owner.JobId.clone(),
                        Epoch: Fence.Epoch,
                    },
                    Timestamp,
                )
                .await?;
                Work.View.Space
            };
            if Space.Authority != Owner.Authority || Space.SpaceId != Owner.SpaceId {
                return Err(Invalid("Lease belongs to another memory space"));
            }
        }
        _ => {}
    }
    Ok(())
}
pub(super) async fn Workspace(
    Transaction: &mut Transaction<'_, Sqlite>,
    Intent: &GatewayCallIntent,
) -> Result<Option<String>> {
    let Session = match &Intent.Owner {
        GatewayCallOwner::Run(Owner) => Some(&Owner.SessionId),
        GatewayCallOwner::Agent(Owner) => Some(&Owner.SessionId),
        GatewayCallOwner::Workflow(Owner) => Some(&Owner.SessionId),
        GatewayCallOwner::Job(Owner) => Some(&Owner.SessionId),
        GatewayCallOwner::Host(Owner) => Owner.SessionId.as_ref(),
        _ => None,
    };
    if let Some(Session) = Session {
        return sqlx::query_scalar("SELECT WorkspaceId FROM Sessions WHERE Id=?")
            .bind(Session)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database);
    }
    if let GatewayCallOwner::SpaceJob(Owner) = &Intent.Owner {
        let Sql = match Intent
            .ExecutionFence
            .as_ref()
            .map(|Fence| Fence.Kind.as_str())
        {
            Some("MemoryGeneration") => {
                "SELECT WorkspaceId FROM MemoryGenerations WHERE Id=? AND Authority=? AND SpaceId=?"
            }
            Some("MemoryQuery") => {
                "SELECT WorkspaceId FROM MemoryQueries WHERE Id=? AND Authority=? AND SpaceId=?"
            }
            _ => return Err(Invalid("Memory call requires a job fence")),
        };
        return sqlx::query_scalar(Sql)
            .bind(&Owner.JobId)
            .bind(&Owner.Authority)
            .bind(&Owner.SpaceId)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database);
    }
    Ok(None)
}
pub(super) async fn CheckWorkspace(
    Transaction: &mut Transaction<'_, Sqlite>,
    Call: &CallRecord,
) -> Result<()> {
    if Call.WorkspaceId != Workspace(Transaction, &Call.Spec.Intent).await? {
        return Err(Fault::New(
            "Gateway.WorkspaceChanged",
            "Accepted execution workspace has changed",
        ));
    }
    Ok(())
}
pub(super) async fn Reserve(
    Store: &Store,
    Transaction: &mut Transaction<'_, Sqlite>,
    Call: &CallRecord,
    Request: &Option<ExecutionReservation>,
    Decision: &GatewayRouteDecision,
) -> Result<(
    Option<GatewayExecutionBudgetRef>,
    Option<GatewayWorkflowBudgetRef>,
    Option<GatewaySelectorBudgetRef>,
)> {
    let Some(Request) = Request else {
        if matches!(
            Call.Spec.Intent.Owner,
            GatewayCallOwner::Run(_) | GatewayCallOwner::Agent(_) | GatewayCallOwner::Workflow(_)
        ) && matches!(
            Call.Spec.Intent.Purpose,
            GatewayPurpose::Generate | GatewayPurpose::Summarize
        ) {
            return Err(Invalid("Generation requires its execution budget"));
        }
        return Ok((None, None, None));
    };
    match Request {
        ExecutionReservation::Selector {
            Id,
            CandidateAttempt,
            ResultDigest,
        } => Ok((
            None,
            None,
            Some(
                Selectors::Admit(
                    Transaction,
                    Call,
                    Decision,
                    Id,
                    CandidateAttempt,
                    ResultDigest,
                )
                .await?,
            ),
        )),
        ExecutionReservation::ReserveRun { Kind, Tokens } => {
            let GatewayCallOwner::Run(Owner) = &Call.Spec.Intent.Owner else {
                return Err(Invalid("Run reservation requires a Run owner"));
            };
            if (*Kind != ArmillaryServerPorts::SamplingKind::Main)
                != (Call.Spec.Intent.Purpose == GatewayPurpose::Summarize)
            {
                return Err(Invalid("Sampling kind differs from call purpose"));
            }
            let Reference = Store
                .Journal(&Owner.SessionId, &Owner.RunId)
                .ReserveSampleTransaction(
                    Transaction,
                    *Kind,
                    *Tokens,
                    &Decision.AttemptId,
                    Call.Spec.SelectionId.as_deref(),
                )
                .await?;
            Ok((Some(Reference), None, None))
        }
        ExecutionReservation::Account(Reference) => {
            ValidateDocument("GatewayExecutionBudgetRef", &json!(Reference)).map_err(Invalid)?;
            let (Owner, Session, Account) = match &Call.Spec.Intent.Owner {
                GatewayCallOwner::Run(Owner) => {
                    (format!("run:{}", Owner.RunId), &Owner.SessionId, None)
                }
                GatewayCallOwner::Agent(Owner) => {
                    let Account = format!("agent:{}", Owner.ExecutionId);
                    (Account.clone(), &Owner.SessionId, Some(Account))
                }
                _ => {
                    return Err(Invalid(
                        "Account reservation requires Run or Agent ownership",
                    ));
                }
            };
            let Row=sqlx::query("SELECT b.Owner,b.ReservedTokens,b.ResultDigest,a.Closed,a.SessionId,b.Kind FROM BudgetSamples b JOIN AgentBudgetAccounts a ON a.Id=b.AccountId WHERE b.AccountId=? AND b.Id=?").bind(&Reference.AccountId).bind(&Reference.ReservationId).fetch_optional(&mut **Transaction).await.map_err(Database)?.ok_or_else(||Fault::New("Gateway.Budget","Execution reservation does not exist"))?;
            if Row.get::<String, _>("Owner") != Owner
                || Row.get::<String, _>("SessionId") != *Session
                || Row.get::<i64, _>("Closed") != 0
                || Row.get::<Option<String>, _>("ResultDigest").is_some()
                || Row.get::<i64, _>("ReservedTokens") as u64 != Reference.ReservedOutputTokens
                || Account.is_some_and(|Account| Account != Reference.AccountId)
            {
                return Err(Fault::New(
                    "Gateway.Budget",
                    "Execution reservation is closed or belongs to another owner",
                ));
            }
            let ExpectedKind = if Call.Spec.Intent.Purpose == GatewayPurpose::Summarize {
                "Summary"
            } else {
                "Main"
            };
            if Row.get::<String, _>("Kind") != ExpectedKind {
                return Err(Invalid(
                    "Sampling reservation kind differs from call purpose",
                ));
            }
            Budgets::State(Transaction, &Reference.AccountId)
                .await?
                .Deadline()?;
            Ok((Some(Reference.clone()), None, None))
        }
        ExecutionReservation::Workflow(Reference) => {
            ValidateDocument("GatewayWorkflowBudgetRef", &json!(Reference)).map_err(Invalid)?;
            let GatewayCallOwner::Workflow(Owner) = &Call.Spec.Intent.Owner else {
                return Err(Invalid("Workflow reservation requires workflow ownership"));
            };
            if Owner.SessionId != Reference.SessionId
                || Owner.JobId != Reference.JobId
                || Owner.StepId != Reference.StepId
            {
                return Err(Invalid("Workflow budget ownership changed"));
            }
            crate::WorkflowBudgets::Enforce(Transaction, &Reference.JobId).await?;
            let Row=sqlx::query("SELECT ReservedTokens,Result,State FROM WorkflowActivities WHERE JobId=? AND StepPath=? AND Id=? AND Kind='Model'").bind(&Reference.JobId).bind(&Reference.StepId).bind(&Reference.ReservationId).fetch_optional(&mut **Transaction).await.map_err(Database)?.ok_or_else(||Fault::New("Gateway.Budget","Workflow reservation is absent"))?;
            if Row.get::<Option<String>, _>("Result").is_some()
                || Row.get::<String, _>("State") != "Running"
                || Row.get::<i64, _>("ReservedTokens") as u64 != Reference.ReservedOutputTokens
            {
                return Err(Fault::New(
                    "Gateway.Budget",
                    "Workflow reservation is already confirmed or changed",
                ));
            }
            Ok((None, Some(Reference.clone()), None))
        }
    }
}

pub(super) async fn ReleaseUnsent(
    Transaction: &mut Transaction<'_, Sqlite>,
    Attempt: &GatewayAttempt,
) -> Result<()> {
    if Selectors::ReleaseUnsent(Transaction, Attempt).await? {
        return Ok(());
    }
    if let Some(Reference) = &Attempt.ExecutionBudget {
        let Row = sqlx::query(
            "SELECT ReservedTokens,ResultDigest FROM BudgetSamples WHERE AccountId=? AND Id=?",
        )
        .bind(&Reference.AccountId)
        .bind(&Reference.ReservationId)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
        if Row.get::<Option<String>, _>("ResultDigest").is_some() {
            return Err(Fault::New(
                "Gateway.Budget",
                "Confirmed sample cannot become unsent",
            ));
        }
        let SelectorRefund = crate::ModelSelectors::Sampling::ReleaseUnsent(
            Transaction,
            Some(&Reference.AccountId),
            None,
            &Reference.ReservationId,
        )
        .await?;
        let Refund = Row.get::<i64, _>("ReservedTokens") + SelectorRefund as i64;
        let Changed=sqlx::query("UPDATE AgentBudgetAccounts SET ReservedTokens=ReservedTokens-? WHERE Id=? AND ReservedTokens>=?").bind(Refund).bind(&Reference.AccountId).bind(Refund).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
        if Changed != 1 {
            return Err(Database("Execution reservation is inconsistent"));
        }
        sqlx::query(
            "UPDATE BudgetSamples SET OutputTokens=0,ResultDigest=? WHERE AccountId=? AND Id=?",
        )
        .bind(format!("notSent:{}", Attempt.AttemptId))
        .bind(&Reference.AccountId)
        .bind(&Reference.ReservationId)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
        let Call = CallTransaction(Transaction, &Attempt.CallId).await?;
        if let GatewayCallOwner::Agent(Owner) = Call.Spec.Intent.Owner {
            sqlx::query("UPDATE AgentActivities SET OutputTokens=0,State='Interrupted' WHERE AgentId=? AND ExecutionId=? AND Id=? AND Kind='Model' AND Result IS NULL")
                .bind(Owner.AgentId).bind(Owner.ExecutionId).bind(&Reference.ReservationId).execute(&mut **Transaction).await.map_err(Database)?;
        }
        let mut Account = Reference.AccountId.clone();
        for _ in 0..64 {
            let Parent: Option<String> = sqlx::query_scalar(
                "SELECT ParentAccount FROM BudgetHolds WHERE ChildAccount=? AND Settled=1",
            )
            .bind(&Account)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
            let Some(Parent) = Parent else { return Ok(()) };
            if sqlx::query("UPDATE AgentBudgetAccounts SET DelegatedTokens=DelegatedTokens-? WHERE Id=? AND DelegatedTokens>=?").bind(Refund).bind(&Parent).bind(Refund).execute(&mut **Transaction).await.map_err(Database)?.rows_affected()!=1 {return Err(Database("Settled ancestor reservation is inconsistent"));}
            Account = Parent;
        }
        return Err(Database("Budget ancestry exceeds bound"));
    }
    if let Some(Reference) = &Attempt.WorkflowBudget {
        crate::ModelSelectors::Sampling::ReleaseUnsent(
            Transaction,
            None,
            Some((&Reference.JobId, &Reference.StepId)),
            &Reference.ReservationId,
        )
        .await?;
        sqlx::query("UPDATE WorkflowActivities SET OutputTokens=0,State='Interrupted' WHERE JobId=? AND StepPath=? AND Id=? AND Kind='Model' AND Result IS NULL").bind(&Reference.JobId).bind(&Reference.StepId).bind(&Reference.ReservationId).execute(&mut **Transaction).await.map_err(Database)?;
    }
    Ok(())
}

/// Recheck the accepting execution, independently of who owns the Session or approved a wait.
async fn Standing(
    Tx: &mut Transaction<'_, Sqlite>,
    Owner: &GatewayCallOwner,
    ModelRoute: Option<&str>,
) -> Result<()> {
    use ArmillaryServerPorts::Principals::Resource;
    let Job = match Owner {
        GatewayCallOwner::Job(Owner) => Some(&Owner.JobId),
        GatewayCallOwner::Workflow(Owner) => Some(&Owner.JobId),
        _ => None,
    };
    let Caller = if let Some(Job) = Job {
        let Run: String = sqlx::query_scalar("SELECT RunId FROM Jobs WHERE Id=?")
            .bind(Job)
            .fetch_one(&mut **Tx)
            .await
            .map_err(Database)?;
        crate::RunEffects::RunCaller(Tx, &Run).await?
    } else {
        match Owner {
            GatewayCallOwner::Run(Owner) => crate::RunEffects::RunCaller(Tx, &Owner.RunId).await?,
            GatewayCallOwner::Agent(Owner) => {
                crate::RunEffects::AgentCaller(Tx, &Owner.ExecutionId).await?
            }
            GatewayCallOwner::Client(Owner) => {
                let Row = sqlx::query("SELECT Authority,AdmittedAccess,NULLIF(PrincipalId,?) AS Owner,Target FROM ModelCalls WHERE Id=? AND PrincipalId=?")
                    .bind(ArmillaryServerPorts::Principals::LocalOwner).bind(&Owner.CallId).bind(&Owner.PrincipalId).fetch_one(&mut **Tx).await.map_err(Database)?;
                let Caller = crate::RunEffects::CurrentCaller(Tx, &Row).await?;
                let Target: ModelCallTarget = Decode(Row.get("Target"))?;
                if Caller.Owner() != Owner.PrincipalId
                    || !Caller.HasScope(&Scope::CallsWrite)
                    || !Caller.Allows(Resource::Models, &Target.Route.Id)
                {
                    return Err(Fault::New(
                        "Auth.GrantRevoked",
                        "The accepting key no longer permits this model call",
                    ));
                }
                Caller
            }
            _ => return Ok(()),
        }
    };
    if let Some(Route) = ModelRoute
        && !Caller.Allows(Resource::Models, Route)
    {
        return Err(Fault::New(
            "Auth.GrantRevoked",
            "The accepting key does not grant the selected model route",
        )
        .Param("Resource", Route));
    }
    Ok(())
}

pub(super) async fn AuthorizeCall(Tx: &mut Transaction<'_, Sqlite>, Spec: &CallSpec) -> Result<()> {
    let Model = matches!(
        Spec.Intent.Purpose,
        GatewayPurpose::Generate | GatewayPurpose::Measure | GatewayPurpose::Summarize
    );
    if Model
        && Spec.Route.is_none()
        && matches!(
            Spec.Intent.Owner,
            GatewayCallOwner::Run(_) | GatewayCallOwner::Agent(_) | GatewayCallOwner::Workflow(_)
        )
    {
        return Err(Fault::New(
            "Gateway.ModelRoute",
            "Session model dispatch requires a configured route",
        ));
    }
    let Route = Spec
        .Route
        .as_ref()
        .filter(|_| Model)
        .map(|Snapshot| Snapshot.Route.Id.as_str());
    Authorize(Tx, &Spec.Intent, Route).await
}
