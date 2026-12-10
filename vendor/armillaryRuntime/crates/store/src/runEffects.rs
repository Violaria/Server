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
) -> Result<armillaryCore::principals::Caller> {
    use armillaryCore::principals::{Caller, intersect};
    let actor: Option<ExecutionActor> = record
        .get::<Option<&str>, _>("authority")
        .map(decode)
        .transpose()?;
    let operator = match actor {
        Some(ExecutionActor::Operator(operator)) => operator,
        Some(ExecutionActor::LocalOwner(_)) => return Ok(Caller::LocalOwner),
        None if record.get::<Option<&str>, _>("owner").is_none() => return Ok(Caller::LocalOwner),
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
            .get::<Option<&str>, _>("admittedAccess")
            .ok_or_else(revoked)?,
    )?;
    let current = sqlx::query("SELECT access,status FROM principals WHERE id=?")
        .bind(&operator.principalId)
        .fetch_optional(&mut **tx)
        .await
        .map_err(database)?
        .ok_or_else(revoked)?;
    if current.get::<&str, _>("status") != "active" {
        return Err(Fault::new(
            "auth.principalDisabled",
            "The accepting principal is disabled",
        ));
    }
    let mut access = intersect(&admitted, &decode(current.get("access"))?);
    if let Some(key) = &operator.keyId {
        let grant: String = sqlx::query_scalar("SELECT access FROM principalKeys WHERE keyId=? AND principalId=? AND revokedAt IS NULL AND (expiresAt IS NULL OR julianday(expiresAt)>julianday('now'))")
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
) -> Result<armillaryCore::principals::Caller> {
    use armillaryCore::principals::Resource;
    let caller = currentCaller(tx, record).await?;
    if matches!(caller, armillaryCore::principals::Caller::LocalOwner) {
        return Ok(caller);
    }
    if !caller.hasScope(&Scope::SessionsWrite)
        || !caller.allows(Resource::Recipes, record.get("recipe"))
        || !caller.allows(Resource::Workspaces, record.get("workspaceId"))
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
) -> Result<armillaryCore::principals::Caller> {
    let row = sqlx::query("SELECT r.authority,r.admittedAccess,s.principalId AS owner,s.workspaceId,json_extract(r.snapshot,'$.recipe.id') AS recipe FROM runs r JOIN sessions s ON s.id=r.sessionId WHERE r.id=?")
        .bind(run).fetch_one(&mut **tx).await.map_err(database)?;
    sessionAuthority(tx, &row).await
}

pub(crate) async fn agentCaller(
    tx: &mut Transaction<'_, Sqlite>,
    execution: &str,
) -> Result<armillaryCore::principals::Caller> {
    let row = sqlx::query("SELECT e.authority,e.admittedAccess,s.principalId AS owner,s.workspaceId,json_extract(a.snapshot,'$.recipe.id') AS recipe FROM agentExecutions e JOIN agents a ON a.id=e.agentId JOIN sessions s ON s.id=e.sessionId WHERE e.id=?")
        .bind(execution).fetch_one(&mut **tx).await.map_err(database)?;
    sessionAuthority(tx, &row).await
}

impl Store {
    pub async fn runDispatchCaller(&self, run: &str) -> Result<armillaryCore::principals::Caller> {
        let mut tx = self.pool.begin().await.map_err(database)?;
        runCaller(&mut tx, run).await
    }

    pub async fn runEffect(&self, run: &str, callId: &str) -> Result<RunEffectReceipt> {
        let mut tx = self.pool.begin().await.map_err(database)?;
        let record = sqlx::query(
            "SELECT r.sessionId,r.actor,r.authority,s.workspaceId,l.accountId,
             json_extract(r.request,'$.workflow') IS NOT NULL AS submission,
             json_extract(r.snapshot,'$.recipe.id') AS recipeId,
             json_extract(r.snapshot,'$.recipe.revision') AS revision
             FROM runs r JOIN sessions s ON s.id=r.sessionId
             JOIN runBudgetLinks l ON l.runId=r.id WHERE r.id=?",
        )
        .bind(run)
        .fetch_optional(&mut *tx)
        .await
        .map_err(database)?
        .ok_or_else(|| Fault::new("run.notFound", "Run does not exist"))?;
        let approval = sqlx::query("SELECT * FROM executionApprovals WHERE ownerKind='run' AND runId=? AND callId=? ORDER BY rowid DESC LIMIT 1")
            .bind(run)
            .bind(callId)
            .fetch_optional(&mut *tx)
            .await
            .map_err(database)?
            .as_ref()
            .map(approvalRow)
            .transpose()?;
        let row = sqlx::query(
            "SELECT c.intent,c.result,c.dispatchRunId,c.outcomeUnknown,r.state AS dispatchState FROM calls c
             LEFT JOIN runs r ON r.id=c.dispatchRunId WHERE c.runId=? AND c.callId=?",
        )
        .bind(run)
        .bind(callId)
        .fetch_optional(&mut *tx)
        .await
        .map_err(database)?;
        let (call, preview, result, attempts) = if let Some(row) = row {
            let body: Value = decode(row.get("intent"))?;
            let preview = storedPreview(&body)?;
            let call = decode(row.get("intent"))?;
            let result = row
                .get::<Option<&str>, _>("result")
                .map(decode)
                .transpose()?;
            let attempts = row
                .get::<Option<String>, _>("dispatchRunId")
                .map(|runId| {
                    let state = if row.get::<bool, _>("outcomeUnknown") {
                        EffectAttemptState::Uncertain
                    } else if result.is_some() {
                        EffectAttemptState::Settled
                    } else if matches!(
                        row.get::<Option<&str>, _>("dispatchState"),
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
            .get::<Option<&str>, _>("authority")
            .map(decode)
            .transpose()?;
        let (principalId, keyId) = match source {
            Some(ExecutionActor::Operator(operator)) => {
                (Some(operator.principalId), operator.keyId)
            }
            _ => (None, None),
        };
        let actor = if record.get::<bool, _>("submission")
            && callId == armillaryCore::engine::WORKFLOW_SUBMISSION
        {
            record
                .get::<Option<&str>, _>("actor")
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
            sessionId: record.get("sessionId"),
            runId: run.into(),
            accountId: record.get("accountId"),
            actor,
            authority: ExecutionAuthorityRef {
                recipe: VersionRef {
                    id: record.get("recipeId"),
                    revision: record.get::<i64, _>("revision") as u64,
                },
                workspaceId: record.get("workspaceId"),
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
