//! Root limits constrain the existing activity ledger without duplicating charges.
use super::*;

pub(crate) async fn admit(
    transaction: &mut Transaction<'_, Sqlite>,
    job: &str,
    plan: &JobPlan,
) -> Result<()> {
    if plan.kind != "escapement" {
        return Ok(());
    }
    let value = plan.prepared.get("workflowBudget").ok_or_else(|| {
        Fault::new(
            "workflow.budget",
            "Accepted workflow must pin its root budget",
        )
    })?;
    validate("WorkflowBudget", value).map_err(|error| Fault::new("workflow.budget", error))?;
    let budget: WorkflowBudget = serde_json::from_value(value.clone()).map_err(database)?;
    sqlx::query("INSERT INTO workflowBudgets(jobId,maxTurns,maxOutputTokens) VALUES(?,?,?)")
        .bind(job)
        .bind(budget.maxTurns as i64)
        .bind(budget.maxOutputTokens as i64)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    Ok(())
}
pub(crate) async fn usage(
    transaction: &mut Transaction<'_, Sqlite>,
    job: &str,
) -> Result<WorkflowBudgetView> {
    let limits = sqlx::query("SELECT maxTurns,maxOutputTokens FROM workflowBudgets WHERE jobId=?")
        .bind(job)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?
        .ok_or_else(|| {
            Fault::new(
                "workflow.budget",
                "Workflow has no verifiable accepted root budget",
            )
        })?;
    let row=sqlx::query("SELECT count(*) AS turns,coalesce(sum(coalesce(outputTokens,reservedTokens)),0) AS tokens FROM workflowActivities WHERE jobId=? AND kind='model'")
        .bind(job).fetch_one(&mut **transaction).await.map_err(database)?;
    let selectors:i64=sqlx::query_scalar("SELECT coalesce(sum(coalesce(outputTokens,reservedTokens)),0) FROM modelSelectorSamples WHERE workflowJob=? AND released=0")
        .bind(job).fetch_one(&mut **transaction).await.map_err(database)?;
    Ok(WorkflowBudgetView {
        maxTurns: limits.get::<i64, _>("maxTurns") as u64,
        maxOutputTokens: limits.get::<i64, _>("maxOutputTokens") as u64,
        turns: row.get::<i64, _>("turns") as u64,
        chargedTokens: (row.get::<i64, _>("tokens") + selectors) as u64,
    })
}
pub(crate) async fn enforce(transaction: &mut Transaction<'_, Sqlite>, job: &str) -> Result<()> {
    let state = usage(transaction, job).await?;
    if state.turns > state.maxTurns || state.chargedTokens > state.maxOutputTokens {
        return Err(Fault::new(
            "workflow.budget",
            "Workflow root model budget exhausted",
        ));
    }
    Ok(())
}
impl Store {
    pub async fn workflowBudget(
        &self,
        session: &str,
        job: &str,
    ) -> Result<Option<WorkflowBudgetView>> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM jobs WHERE id=? AND sessionId=?)")
                .bind(job)
                .bind(session)
                .fetch_one(&mut *transaction)
                .await
                .map_err(database)?;
        if !exists {
            return Err(Fault::new("job.notFound", "Workflow owner is absent"));
        }
        let present: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM workflowBudgets WHERE jobId=?)")
                .bind(job)
                .fetch_one(&mut *transaction)
                .await
                .map_err(database)?;
        let result = if present {
            Some(usage(&mut transaction, job).await?)
        } else {
            None
        };
        transaction.commit().await.map_err(database)?;
        Ok(result)
    }
}
