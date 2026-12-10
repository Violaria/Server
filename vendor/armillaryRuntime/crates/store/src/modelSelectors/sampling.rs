//! Independent selector holds committed in the transaction of their parent sample.
use super::*;
use armillaryCore::{SamplingReservation, modelResults::selectors::SelectorSampling};

pub(crate) enum OwnerBudget<'a> {
    Account(&'a str),
    Workflow {
        job: &'a str,
        path: &'a str,
        limit: u64,
        deadline: tokio::time::Instant,
    },
}
fn invalid() -> Fault {
    Fault::new(
        "model.selectorReservation",
        "Selector reservation differs from its owning sample",
    )
}
fn now() -> u64 {
    crate::memoryFederation::nowMs()
}

pub(crate) async fn reserve(
    transaction: &mut Transaction<'_, Sqlite>,
    snapshot: &SessionSnapshot,
    owner: &GatewayCallOwner,
    parent: &SamplingReservation,
    budget: OwnerBudget<'_>,
) -> Result<()> {
    let Some(selector) = selectors::frozen(snapshot)? else {
        return Ok(());
    };
    let tokens = selector.model.binding.maxOutputTokens;
    let (account, job, path, deadline) = match budget {
        OwnerBudget::Account(account) => {
            let state = crate::budgets::state(transaction, account).await?;
            state.deadline()?;
            if tokens > state.remainingTokens() {
                return Err(Fault::new(
                    "budget.output",
                    "Generation and selector exceed the shared output budget",
                ));
            }
            let changed = sqlx::query("UPDATE agentBudgetAccounts SET reservedTokens=reservedTokens+? WHERE id=? AND closed=0 AND ownTokens+reservedTokens+delegatedTokens+?<=limitTokens")
                .bind(tokens as i64).bind(account).bind(tokens as i64).execute(&mut **transaction).await.map_err(database)?.rows_affected();
            if changed != 1 {
                return Err(invalid());
            }
            (
                Some(account),
                None,
                None,
                u64::try_from(state.deadlineAt.timestamp_millis()).map_err(database)?,
            )
        }
        OwnerBudget::Workflow {
            job,
            path,
            limit,
            deadline,
        } => {
            let remaining = deadline
                .checked_duration_since(tokio::time::Instant::now())
                .filter(|duration| !duration.is_zero())
                .ok_or_else(|| {
                    Fault::new("budget.timeout", "Workflow selector deadline expired")
                })?;
            let (_, charged) = crate::activityLog::ActivityScope::Workflow { job, path }
                .modelUsage(transaction)
                .await?;
            if tokens > limit.saturating_sub(charged) {
                return Err(Fault::new(
                    "budget.output",
                    "Workflow generation and selector exceed the shared output budget",
                ));
            }
            (
                None,
                Some(job),
                Some(path),
                now()
                    .checked_add(u64::try_from(remaining.as_millis()).map_err(database)?)
                    .ok_or_else(invalid)?,
            )
        }
    };
    let id = format!(
        "selector:{}",
        armillaryCore::stableJson::digest(&json!([owner, parent.id]))
    );
    let value = SelectorSampling {
        id: id.clone(),
        parentId: parent.id.clone(),
        generationTokens: parent.tokens,
        owner: owner.clone(),
        selector,
        tokens,
        deadlineUnixMs: deadline,
    };
    sqlx::query("INSERT INTO modelSelectorSamples(id,owner,parentId,accountId,workflowJob,workflowStep,reservedTokens,body) VALUES(?,?,?,?,?,?,?,?)")
        .bind(id).bind(encode(owner)?).bind(&parent.id).bind(account).bind(job).bind(path).bind(tokens as i64).bind(encode(&value)?)
        .execute(&mut **transaction).await.map_err(database)?;
    Ok(())
}

/// Caller checks its current journal fence in this same transaction. Reading a
/// saved identity never reserves again, including the final already charged turn.
pub(crate) async fn load(
    transaction: &mut Transaction<'_, Sqlite>,
    owner: &GatewayCallOwner,
    parent: &SamplingReservation,
) -> Result<SelectorSampling> {
    let row =
        sqlx::query("SELECT body,released FROM modelSelectorSamples WHERE owner=? AND parentId=?")
            .bind(encode(owner)?)
            .bind(&parent.id)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
            .ok_or_else(|| {
                Fault::new(
                    "model.selectorReservation",
                    "Candidate generation has no selector reservation",
                )
            })?;
    let value: SelectorSampling = decode(row.get("body"))?;
    if value.owner != *owner
        || value.parentId != parent.id
        || value.generationTokens != parent.tokens
        || row.get::<i64, _>("released") != 0
    {
        return Err(invalid());
    }
    if value.deadlineUnixMs <= now() {
        return Err(Fault::new(
            "budget.timeout",
            "Original selector deadline expired",
        ));
    }
    Ok(value)
}

/// Only a proven-unsent parent can release its never-admitted selector. Any
/// separate selector attempt prevents this refund until its own reconciliation.
pub(crate) async fn releaseUnsent(
    transaction: &mut Transaction<'_, Sqlite>,
    account: Option<&str>,
    workflow: Option<(&str, &str)>,
    parent: &str,
) -> Result<u64> {
    let (job, path) = workflow.map_or((None, None), |(job, path)| (Some(job), Some(path)));
    let row = sqlx::query("SELECT id,reservedTokens,released FROM modelSelectorSamples WHERE parentId=? AND accountId IS ? AND workflowJob IS ? AND workflowStep IS ?")
        .bind(parent).bind(account).bind(job).bind(path).fetch_optional(&mut **transaction).await.map_err(database)?;
    let Some(row) = row else {
        return Ok(0);
    };
    if row.get::<i64, _>("released") != 0 {
        return Ok(0);
    }
    let id: String = row.get("id");
    let admitted: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM modelSelectorSamples WHERE id=? AND selectorAttempt IS NOT NULL)")
        .bind(&id).fetch_one(&mut **transaction).await.map_err(database)?;
    if admitted {
        return Err(Fault::new(
            "gateway.reconcileRequired",
            "Selector attempt needs independent reconciliation",
        ));
    }
    sqlx::query("UPDATE modelSelectorSamples SET released=1,outputTokens=0 WHERE id=?")
        .bind(id)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    Ok(row.get::<i64, _>("reservedTokens") as u64)
}
