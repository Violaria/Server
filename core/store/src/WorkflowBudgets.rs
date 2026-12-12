//! Root limits constrain the existing activity ledger without duplicating charges.
use super::*;

pub(crate) async fn Admit(
    Transaction: &mut Transaction<'_, Sqlite>,
    Job: &str,
    Plan: &JobPlan,
) -> Result<()> {
    let Value = Plan.Prepared.get("WorkflowBudget").ok_or_else(|| {
        Fault::New(
            "Workflow.Budget",
            "Accepted workflow must pin its root budget",
        )
    })?;
    ValidateDocument("WorkflowBudget", Value)
        .map_err(|Error| Fault::New("Workflow.Budget", Error))?;
    let Budget: WorkflowBudget = serde_json::from_value(Value.clone()).map_err(Database)?;
    sqlx::query("INSERT INTO WorkflowBudgets(JobId,MaxTurns,MaxOutputTokens) VALUES(?,?,?)")
        .bind(Job)
        .bind(Budget.MaxTurns as i64)
        .bind(Budget.MaxOutputTokens as i64)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Ok(())
}
pub(crate) async fn Usage(
    Transaction: &mut Transaction<'_, Sqlite>,
    Job: &str,
) -> Result<WorkflowBudgetView> {
    let Limits = sqlx::query("SELECT MaxTurns,MaxOutputTokens FROM WorkflowBudgets WHERE JobId=?")
        .bind(Job)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?
        .ok_or_else(|| {
            Fault::New(
                "Workflow.Budget",
                "Workflow has no verifiable accepted root budget",
            )
        })?;
    let Row=sqlx::query("SELECT count(*) AS Turns,coalesce(sum(coalesce(OutputTokens,ReservedTokens)),0) AS Tokens FROM WorkflowActivities WHERE JobId=? AND Kind='Model'")
        .bind(Job).fetch_one(&mut **Transaction).await.map_err(Database)?;
    let Selectors:i64=sqlx::query_scalar("SELECT coalesce(sum(coalesce(OutputTokens,ReservedTokens)),0) FROM ModelSelectorSamples WHERE WorkflowJob=? AND Released=0")
        .bind(Job).fetch_one(&mut **Transaction).await.map_err(Database)?;
    Ok(WorkflowBudgetView {
        MaxTurns: Limits.get::<i64, _>("MaxTurns") as u64,
        MaxOutputTokens: Limits.get::<i64, _>("MaxOutputTokens") as u64,
        Turns: Row.get::<i64, _>("Turns") as u64,
        ChargedTokens: (Row.get::<i64, _>("Tokens") + Selectors) as u64,
    })
}
pub(crate) async fn Parent(
    Transaction: &mut Transaction<'_, Sqlite>,
    Job: &str,
) -> Result<ArmillaryServerPorts::BudgetState> {
    let Account: String = sqlx::query_scalar(
        "SELECT l.AccountId FROM Jobs j JOIN RunBudgetLinks l ON l.RunId=j.RunId WHERE j.Id=?",
    )
    .bind(Job)
    .fetch_optional(&mut **Transaction)
    .await
    .map_err(Database)?
    .ok_or_else(|| {
        Fault::New(
            "Budget.Missing",
            "Workflow has no verifiable parent account",
        )
    })?;
    crate::Budgets::State(Transaction, &Account).await
}
pub(crate) async fn Enforce(Transaction: &mut Transaction<'_, Sqlite>, Job: &str) -> Result<()> {
    let State = Usage(Transaction, Job).await?;
    if State.Turns > State.MaxTurns || State.ChargedTokens > State.MaxOutputTokens {
        return Err(Fault::New(
            "Workflow.Budget",
            "Workflow root model budget exhausted",
        ));
    }
    let Parent = Parent(Transaction, Job).await?;
    Parent.Deadline()?;
    if Parent.ChargedTokens() > Parent.LimitTokens || Parent.Turns > Parent.MaxTurns {
        return Err(Fault::New(
            "Workflow.Budget",
            "Workflow exceeds its parent Run budget",
        ));
    }
    Ok(())
}
impl Store {
    pub async fn WorkflowBudget(
        &self,
        Session: &str,
        Job: &str,
    ) -> Result<Option<WorkflowBudgetView>> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Jobs WHERE Id=? AND SessionId=?)")
                .bind(Job)
                .bind(Session)
                .fetch_one(&mut *Transaction)
                .await
                .map_err(Database)?;
        if !Exists {
            return Err(Fault::New("Job.NotFound", "Workflow owner is absent"));
        }
        let Present: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM WorkflowBudgets WHERE JobId=?)")
                .bind(Job)
                .fetch_one(&mut *Transaction)
                .await
                .map_err(Database)?;
        let Result = if Present {
            Some(Usage(&mut Transaction, Job).await?)
        } else {
            None
        };
        Transaction.commit().await.map_err(Database)?;
        Ok(Result)
    }
}
