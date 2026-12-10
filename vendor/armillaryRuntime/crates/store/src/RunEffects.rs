//! Read the intent, approval and result from one SQLite snapshot.
use super::*;

tokio::task_local! { static COMMAND_ACTOR: ExecutionActor; }

/// Attribute writes made by this command. Independent workers spawned by it
/// receive their own execution identity at their admission boundary.
pub async fn withCommandActor<F: std::future::Future>(
    actor: ExecutionActor,
    command: F,
) -> F::Output {
    COMMAND_ACTOR.scope(actor, command).await
}
pub(crate) fn commandActor() -> Option<ExecutionActor> {
    COMMAND_ACTOR.try_with(Clone::clone).ok()
}

/// Keep live grants bounded by admission even when another key of the same principal is wider.
pub(crate) async fn currentCaller(
    tx: &mut Transaction<'_, Sqlite>,
    record: &SqliteRow,
) -> Result<ArmillaryCore::Principals::Caller> {
    use ArmillaryCore::Principals::{Caller, intersect};
    let actor: Option<ExecutionActor> = record
        .get::<Option<&str>, _>("Authority")
        .map(decode)
        .transpose()?;
    let operator = match actor {
        Some(ExecutionActor::Operator(operator)) => operator,
        Some(ExecutionActor::LocalOwner(_)) => return Ok(Caller::LocalOwner),
        None if record.get::<Option<&str>, _>("Owner").is_none() => return Ok(Caller::LocalOwner),
        _ => {
            return Err(Fault::new(
                "auth.scopeMissing",
                "The accepting credential cannot be established",
            ));
        }
    };
    let revoked = || {
        Fault::new(
            "auth.scopeMissing",
            "The accepting credential no longer permits dispatch",
        )
    };
    let admitted: PrincipalAccess = decode(
        record
            .get::<Option<&str>, _>("AdmittedAccess")
            .ok_or_else(revoked)?,
    )?;
    let current = sqlx::query("SELECT Access,Status FROM Principals WHERE Id=?")
        .bind(&operator.principalId)
        .fetch_optional(&mut **tx)
        .await
        .map_err(database)?
        .ok_or_else(revoked)?;
    if current.get::<&str, _>("Status") != "active" {
        return Err(Fault::new(
            "auth.principalDisabled",
            "The accepting principal is disabled",
        ));
    }
    let mut access = intersect(&admitted, &decode(current.get("Access"))?);
    if let Some(key) = &operator.keyId {
        let grant: String = sqlx::query_scalar("SELECT Access FROM PrincipalKeys WHERE KeyId=? AND PrincipalId=? AND RevokedAt IS NULL AND (ExpiresAt IS NULL OR julianday(ExpiresAt)>julianday('now'))")
            .bind(key).bind(&operator.principalId).fetch_optional(&mut **tx).await.map_err(database)?.ok_or_else(revoked)?;
        access = intersect(&access, &decode(&grant)?);
    }
    Ok(Caller::Principal {
        id: operator.principalId,
        keyId: operator.keyId,
        access,
    })
}

pub(crate) async fn sessionAuthority(
    tx: &mut Transaction<'_, Sqlite>,
    record: &SqliteRow,
) -> Result<ArmillaryCore::Principals::Caller> {
    use ArmillaryCore::Principals::Resource;
    let caller = currentCaller(tx, record).await?;
    if matches!(caller, ArmillaryCore::Principals::Caller::LocalOwner) {
        return Ok(caller);
    }
    if !caller.hasScope(&Scope::SessionsWrite)
        || !caller.allows(Resource::Recipes, record.get("Recipe"))
        || !caller.allows(Resource::Workspaces, record.get("WorkspaceId"))
    {
        return Err(Fault::new(
            "auth.scopeMissing",
            "Session authority no longer permits dispatch",
        ));
    }
    Ok(caller)
}

pub(crate) async fn runCaller(
    tx: &mut Transaction<'_, Sqlite>,
    run: &str,
) -> Result<ArmillaryCore::Principals::Caller> {
    let row = sqlx::query("SELECT r.Authority,r.AdmittedAccess,s.PrincipalId AS Owner,s.WorkspaceId,json_extract(r.Snapshot,'$.recipe.id') AS Recipe FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.Id=?")
        .bind(run).fetch_one(&mut **tx).await.map_err(database)?;
    sessionAuthority(tx, &row).await
}

pub(crate) async fn agentCaller(
    tx: &mut Transaction<'_, Sqlite>,
    execution: &str,
) -> Result<ArmillaryCore::Principals::Caller> {
    let row = sqlx::query("SELECT e.Authority,e.AdmittedAccess,s.PrincipalId AS Owner,s.WorkspaceId,json_extract(a.Snapshot,'$.recipe.id') AS Recipe FROM AgentExecutions e JOIN Agents a ON a.Id=e.AgentId JOIN Sessions s ON s.Id=e.SessionId WHERE e.Id=?")
        .bind(execution).fetch_one(&mut **tx).await.map_err(database)?;
    sessionAuthority(tx, &row).await
}

impl Store {
    pub async fn runDispatchCaller(&self, run: &str) -> Result<ArmillaryCore::Principals::Caller> {
        let mut tx = self.pool.begin().await.map_err(database)?;
        runCaller(&mut tx, run).await
    }

    pub async fn runEffect(&self, run: &str, callId: &str) -> Result<RunEffectReceipt> {
        let mut tx = self.pool.begin().await.map_err(database)?;
        let record = sqlx::query(
            "SELECT r.SessionId,r.Actor,r.Authority,s.WorkspaceId,l.AccountId,
             json_extract(r.Request,'$.workflow') IS NOT NULL AS Submission,
             json_extract(r.Snapshot,'$.recipe.id') AS RecipeId,
             json_extract(r.Snapshot,'$.recipe.revision') AS Revision
             FROM Runs r JOIN Sessions s ON s.Id=r.SessionId
             JOIN RunBudgetLinks l ON l.RunId=r.Id WHERE r.Id=?",
        )
        .bind(run)
        .fetch_optional(&mut *tx)
        .await
        .map_err(database)?
        .ok_or_else(|| Fault::new("run.notFound", "Run does not exist"))?;
        let approval = sqlx::query("SELECT * FROM ExecutionApprovals WHERE OwnerKind='run' AND RunId=? AND CallId=? ORDER BY rowid DESC LIMIT 1")
            .bind(run)
            .bind(callId)
            .fetch_optional(&mut *tx)
            .await
            .map_err(database)?
            .as_ref()
            .map(approvalRow)
            .transpose()?;
        let row = sqlx::query(
            "SELECT c.Intent,c.Result,c.DispatchRunId,c.OutcomeUnknown,r.State AS DispatchState FROM Calls c
             LEFT JOIN Runs r ON r.Id=c.DispatchRunId WHERE c.RunId=? AND c.CallId=?",
        )
        .bind(run)
        .bind(callId)
        .fetch_optional(&mut *tx)
        .await
        .map_err(database)?;
        let (call, preview, result, attempts) = if let Some(row) = row {
            let body: Value = decode(row.get("Intent"))?;
            let preview = storedPreview(&body)?;
            let call = decode(row.get("Intent"))?;
            let result = row
                .get::<Option<&str>, _>("Result")
                .map(decode)
                .transpose()?;
            let attempts = row
                .get::<Option<String>, _>("DispatchRunId")
                .map(|runId| {
                    let state = if row.get::<bool, _>("OutcomeUnknown") {
                        EffectAttemptState::Uncertain
                    } else if result.is_some() {
                        EffectAttemptState::Settled
                    } else if matches!(
                        row.get::<Option<&str>, _>("DispatchState"),
                        Some("running" | "queued" | "awaitingPermission")
                    ) {
                        EffectAttemptState::Dispatched
                    } else {
                        EffectAttemptState::Uncertain
                    };
                    RunEffectAttempt {
                        runId,
                        callId: callId.into(),
                        state,
                    }
                })
                .into_iter()
                .collect();
            (call, preview, result, attempts)
        } else if let Some(pending) = &approval {
            (
                pending.call.clone(),
                pending.preview.clone(),
                None,
                Vec::new(),
            )
        } else {
            return Err(Fault::new(
                "effect.notFound",
                "No recorded effect for this call",
            ));
        };
        let source: Option<ExecutionActor> = record
            .get::<Option<&str>, _>("Authority")
            .map(decode)
            .transpose()?;
        let (principalId, keyId) = match source {
            Some(ExecutionActor::Operator(operator)) => {
                (Some(operator.principalId), operator.keyId)
            }
            _ => (None, None),
        };
        let actor = if record.get::<bool, _>("Submission")
            && callId == ArmillaryCore::Engine::WORKFLOW_SUBMISSION
        {
            record
                .get::<Option<&str>, _>("Actor")
                .map(decode)
                .transpose()?
        } else {
            Some(ExecutionActor::Run(RunActor {
                kind: "run".into(),
                runId: run.into(),
                callId: callId.into(),
            }))
        };
        Ok(RunEffectReceipt {
            sessionId: record.get("SessionId"),
            runId: run.into(),
            accountId: record.get("AccountId"),
            actor,
            authority: ExecutionAuthorityRef {
                recipe: VersionRef {
                    id: record.get("RecipeId"),
                    revision: record.get::<i64, _>("Revision") as u64,
                },
                workspaceId: record.get("WorkspaceId"),
                principalId,
                keyId,
            },
            call,
            preview,
            result,
            attempts,
            approval,
        })
    }
}
