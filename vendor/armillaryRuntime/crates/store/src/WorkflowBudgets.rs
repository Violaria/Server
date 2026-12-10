//! Root limits constrain the existing activity ledger without duplicating charges.
use super::*;

pub(crate) async fn admit(
    transaction: &mut Transaction<'_, Sqlite>,
    job: &str,
    plan: &JobPlan,
) -> Result<()> {
    let value = plan.prepared.get("workflowBudget").ok_or_else(|| {
        Fault::new(
            "workflow.budget",
            "Accepted workflow must pin its root budget",
        )
    })?;
    ValidateDocument("WorkflowBudget", value).map_err(|error| Fault::new("workflow.budget", error))?;
    let budget: WorkflowBudget = serde_json::from_value(value.clone()).map_err(database)?;
    sqlx::query("INSERT INTO WorkflowBudgets(JobId,MaxTurns,MaxOutputTokens) VALUES(?,?,?)")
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
    let limits = sqlx::query("SELECT MaxTurns,MaxOutputTokens FROM WorkflowBudgets WHERE JobId=?")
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
    let row=sqlx::query("SELECT count(*) AS Turns,coalesce(sum(coalesce(OutputTokens,ReservedTokens)),0) AS Tokens FROM WorkflowActivities WHERE JobId=? AND Kind='model'")
        .bind(job).fetch_one(&mut **transaction).await.map_err(database)?;
    let selectors:i64=sqlx::query_scalar("SELECT coalesce(sum(coalesce(OutputTokens,ReservedTokens)),0) FROM ModelSelectorSamples WHERE WorkflowJob=? AND Released=0")
        .bind(job).fetch_one(&mut **transaction).await.map_err(database)?;
    Ok(WorkflowBudgetView {
        maxTurns: limits.get::<i64, _>("MaxTurns") as u64,
        maxOutputTokens: limits.get::<i64, _>("MaxOutputTokens") as u64,
        turns: row.get::<i64, _>("Turns") as u64,
        chargedTokens: (row.get::<i64, _>("Tokens") + selectors) as u64,
    })
}
pub(crate) async fn parent(
    transaction: &mut Transaction<'_, Sqlite>,
    job: &str,
) -> Result<ArmillaryCore::BudgetState> {
    let account: String = sqlx::query_scalar(
        "SELECT l.AccountId FROM Jobs j JOIN RunBudgetLinks l ON l.RunId=j.RunId WHERE j.Id=?",
    )
    .bind(job)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?
    .ok_or_else(|| {
        Fault::new(
            "budget.missing",
            "Workflow has no verifiable parent account",
        )
    })?;
    crate::Budgets::state(transaction, &account).await
}
pub(crate) async fn enforce(transaction: &mut Transaction<'_, Sqlite>, job: &str) -> Result<()> {
    let state = usage(transaction, job).await?;
    if state.turns > state.maxTurns || state.chargedTokens > state.maxOutputTokens {
        return Err(Fault::new(
            "workflow.budget",
            "Workflow root model budget exhausted",
        ));
    }
    let parent = parent(transaction, job).await?;
    parent.deadline()?;
    if parent.chargedTokens() > parent.limitTokens || parent.turns > parent.maxTurns {
        return Err(Fault::new(
            "workflow.budget",
            "Workflow exceeds its parent Run budget",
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
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Jobs WHERE Id=? AND SessionId=?)")
                .bind(job)
                .bind(session)
                .fetch_one(&mut *transaction)
                .await
                .map_err(database)?;
        if !exists {
            return Err(Fault::new("job.notFound", "Workflow owner is absent"));
        }
        let present: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM WorkflowBudgets WHERE JobId=?)")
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
