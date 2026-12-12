//! Independent selector holds committed in the transaction of their parent sample.
use super::*;
use ArmillaryServerPorts::{ModelResults::Selectors::SelectorSampling, SamplingReservation};

pub(crate) enum OwnerBudget<'a> {
    Account(&'a str),
    Workflow {
        Job: &'a str,
        Path: &'a str,
        Limit: u64,
        Deadline: tokio::time::Instant,
    },
}
fn Invalid() -> Fault {
    Fault::New(
        "Model.SelectorReservation",
        "Selector reservation differs from its owning sample",
    )
}
fn Now() -> u64 {
    crate::MemoryFederation::NowMs()
}

pub(crate) async fn Reserve(
    Transaction: &mut Transaction<'_, Sqlite>,
    Snapshot: &SessionSnapshot,
    Owner: &GatewayCallOwner,
    Parent: &SamplingReservation,
    Budget: OwnerBudget<'_>,
) -> Result<()> {
    let Some(Selector) = Selectors::Frozen(Snapshot)? else {
        return Ok(());
    };
    let Tokens = Selector.Model.Binding.MaxOutputTokens;
    let (Account, Job, Path, Deadline) = match Budget {
        OwnerBudget::Account(Account) => {
            let State = crate::Budgets::State(Transaction, Account).await?;
            State.Deadline()?;
            if Tokens > State.RemainingTokens() {
                return Err(Fault::New(
                    "Budget.Output",
                    "Generation and selector exceed the shared output budget",
                ));
            }
            let Changed = sqlx::query("UPDATE AgentBudgetAccounts SET ReservedTokens=ReservedTokens+? WHERE Id=? AND Closed=0 AND OwnTokens+ReservedTokens+DelegatedTokens+?<=LimitTokens")
                .bind(Tokens as i64).bind(Account).bind(Tokens as i64).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
            if Changed != 1 {
                return Err(Invalid());
            }
            (
                Some(Account),
                None,
                None,
                u64::try_from(State.DeadlineAt.timestamp_millis()).map_err(Database)?,
            )
        }
        OwnerBudget::Workflow {
            Job,
            Path,
            Limit,
            Deadline,
        } => {
            let Remaining = Deadline
                .checked_duration_since(tokio::time::Instant::now())
                .filter(|Duration| !Duration.is_zero())
                .ok_or_else(|| {
                    Fault::New("Budget.Timeout", "Workflow selector deadline expired")
                })?;
            let (_, Charged) = crate::ActivityLog::ActivityScope::Workflow { Job, Path }
                .ModelUsage(Transaction)
                .await?;
            if Tokens > Limit.saturating_sub(Charged) {
                return Err(Fault::New(
                    "Budget.Output",
                    "Workflow generation and selector exceed the shared output budget",
                ));
            }
            (
                None,
                Some(Job),
                Some(Path),
                Now()
                    .checked_add(u64::try_from(Remaining.as_millis()).map_err(Database)?)
                    .ok_or_else(Invalid)?,
            )
        }
    };
    let Id = format!(
        "selector:{}",
        ArmillaryServerPorts::StableJson::Digest(&json!([Owner, Parent.Id]))
    );
    let Value = SelectorSampling {
        Id: Id.clone(),
        ParentId: Parent.Id.clone(),
        GenerationTokens: Parent.Tokens,
        Owner: Owner.clone(),
        Selector,
        Tokens,
        DeadlineUnixMs: Deadline,
    };
    sqlx::query("INSERT INTO ModelSelectorSamples(Id,Owner,ParentId,AccountId,WorkflowJob,WorkflowStep,ReservedTokens,Body) VALUES(?,?,?,?,?,?,?,?)")
        .bind(Id).bind(Encode(Owner)?).bind(&Parent.Id).bind(Account).bind(Job).bind(Path).bind(Tokens as i64).bind(Encode(&Value)?)
        .execute(&mut **Transaction).await.map_err(Database)?;
    Ok(())
}

/// Caller checks its current journal fence in this same transaction. Reading a
/// saved identity never reserves again, including the final already charged turn.
pub(crate) async fn Load(
    Transaction: &mut Transaction<'_, Sqlite>,
    Owner: &GatewayCallOwner,
    Parent: &SamplingReservation,
) -> Result<SelectorSampling> {
    let Row =
        sqlx::query("SELECT Body,Released FROM ModelSelectorSamples WHERE Owner=? AND ParentId=?")
            .bind(Encode(Owner)?)
            .bind(&Parent.Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
            .ok_or_else(|| {
                Fault::New(
                    "Model.SelectorReservation",
                    "Candidate generation has no selector reservation",
                )
            })?;
    let Value: SelectorSampling = Decode(Row.get("Body"))?;
    if Value.Owner != *Owner
        || Value.ParentId != Parent.Id
        || Value.GenerationTokens != Parent.Tokens
        || Row.get::<i64, _>("Released") != 0
    {
        return Err(Invalid());
    }
    if Value.DeadlineUnixMs <= Now() {
        return Err(Fault::New(
            "Budget.Timeout",
            "Original selector deadline expired",
        ));
    }
    Ok(Value)
}

/// Only a proven-unsent parent can release its never-admitted selector. Any
/// separate selector attempt prevents this refund until its own reconciliation.
pub(crate) async fn ReleaseUnsent(
    Transaction: &mut Transaction<'_, Sqlite>,
    Account: Option<&str>,
    Workflow: Option<(&str, &str)>,
    Parent: &str,
) -> Result<u64> {
    let (Job, Path) = Workflow.map_or((None, None), |(Job, Path)| (Some(Job), Some(Path)));
    let Row = sqlx::query("SELECT Id,ReservedTokens,Released FROM ModelSelectorSamples WHERE ParentId=? AND AccountId IS ? AND WorkflowJob IS ? AND WorkflowStep IS ?")
        .bind(Parent).bind(Account).bind(Job).bind(Path).fetch_optional(&mut **Transaction).await.map_err(Database)?;
    let Some(Row) = Row else {
        return Ok(0);
    };
    if Row.get::<i64, _>("Released") != 0 {
        return Ok(0);
    }
    let Id: String = Row.get("Id");
    let Admitted: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM ModelSelectorSamples WHERE Id=? AND SelectorAttempt IS NOT NULL)")
        .bind(&Id).fetch_one(&mut **Transaction).await.map_err(Database)?;
    if Admitted {
        return Err(Fault::New(
            "Gateway.ReconcileRequired",
            "Selector attempt needs independent reconciliation",
        ));
    }
    sqlx::query("UPDATE ModelSelectorSamples SET Released=1,OutputTokens=0 WHERE Id=?")
        .bind(Id)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Ok(Row.get::<i64, _>("ReservedTokens") as u64)
}
