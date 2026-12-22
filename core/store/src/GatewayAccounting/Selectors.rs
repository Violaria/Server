//! Auxiliary inference has its own dispatch/receipt, never a conversation sample.
use super::*;
use ArmillaryServerPorts::{
    ModelOutcome,
    ModelResults::Selectors::{SelectedId, SelectorSampling},
};
fn Conflict() -> Fault {
    Fault::New(
        "Model.SelectorReservation",
        "Selector dispatch differs from its frozen parent and budget",
    )
}
async fn Row(Transaction: &mut Transaction<'_, Sqlite>, Id: &str) -> Result<Option<SqliteRow>> {
    sqlx::query("SELECT * FROM ModelSelectorSamples WHERE Id=?")
        .bind(Id)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)
}
async fn ValidateLink(
    Transaction: &mut Transaction<'_, Sqlite>,
    Row: &SqliteRow,
    Call: &CallRecord,
    Decision: &GatewayRouteDecision,
    Candidate: &str,
    Digest: &str,
) -> Result<SelectorSampling> {
    let Value: SelectorSampling = Decode(Row.get("Body"))?;
    let ExpectedConsumer = match &Value.Owner {
        GatewayCallOwner::Run(_) => "Deferent.Select",
        GatewayCallOwner::Agent(_) => "Epicycle.Select",
        GatewayCallOwner::Workflow(_) => "Escapement.Select",
        _ => return Err(Conflict()),
    };
    let Binding = &Value.Selector.Model.Binding;
    let GatewayTargetVersion::Model(Target) = &Decision.Target.Target else {
        return Err(Conflict());
    };
    if Value.Owner != Call.Spec.Intent.Owner
        || Call.Spec.Intent.Consumer != ExpectedConsumer
        || Call.Spec.Intent.Purpose != GatewayPurpose::Generate
        || Call.Spec.Route.is_none()
        || Call.Spec.SelectionId.is_none()
        || Target.Reference
            != (VersionRef {
                Id: Binding.Id.clone(),
                Revision: Binding.Revision,
            })
        || Decision.Target.Instance
            != (VersionRef {
                Id: Value.Selector.Model.Instance.Id.clone(),
                Revision: Value.Selector.Model.Instance.Revision,
            })
        || Decision.Target.Model.as_ref() != Some(&Binding.ProviderModel)
        || Decision.Target.Driver != Value.Selector.Model.Instance.Driver
        || !Decision
            .Target
            .Profile
            .as_deref()
            .is_some_and(ArmillaryServerPorts::SingleMessageProfile)
        || Row.get::<i64, _>("Released") != 0
        || Row.get::<Option<i64>, _>("OutputTokens").is_some()
    {
        return Err(Conflict());
    }
    if Value.DeadlineUnixMs <= crate::MemoryFederation::NowMs() {
        return Err(Fault::New(
            "Budget.Timeout",
            "Original selector deadline expired",
        ));
    }
    let Parent = AttemptTransaction(Transaction, Candidate).await?;
    let ParentCall = CallTransaction(Transaction, &Parent.CallId).await?;
    if !matches!(&Parent.Decision.Target.Target, GatewayTargetVersion::Model(Target) if Target.Reference == Value.Selector.SourceBinding)
    {
        return Err(Conflict());
    }
    let Linked = if let Some(Account) = Row.get::<Option<String>, _>("AccountId") {
        crate::Budgets::State(Transaction, &Account)
            .await?
            .Deadline()?;
        let Closed: bool = sqlx::query_scalar("SELECT Closed FROM AgentBudgetAccounts WHERE Id=?")
            .bind(&Account)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        !Closed
            && Parent.ExecutionBudget.as_ref().is_some_and(|Budget| {
                Budget.AccountId == Account
                    && Budget.ReservationId == Value.ParentId
                    && Budget.ReservedOutputTokens == Value.GenerationTokens
            })
    } else {
        Parent.WorkflowBudget.as_ref().is_some_and(|Budget| {
            Some(&Budget.JobId) == Row.get::<Option<String>, _>("WorkflowJob").as_ref()
                && Some(&Budget.StepId) == Row.get::<Option<String>, _>("WorkflowStep").as_ref()
                && Budget.ReservationId == Value.ParentId
                && Budget.ReservedOutputTokens == Value.GenerationTokens
        })
    };
    let Saved = Candidates::Load(Transaction, Candidate)
        .await?
        .ok_or_else(Conflict)?;
    if !Linked
        || ParentCall.Spec.Intent.Owner != Value.Owner
        || Saved.ResultDigest != Digest
        || Saved.CandidateId.is_some()
        || !matches!(&Saved.Policy, ModelCandidateSelection::Model(Selection)
            if Selection.Binding.Id == Binding.Id
                && ArmillaryServerPorts::Prompts::Names(&Selection.Prompt, Value.Selector.Prompt.Reference.as_ref()))
    {
        return Err(Conflict());
    }
    let Captured = Candidates::Receipt(Transaction, Candidate).await?;
    if ResponseDigest(&Captured.Receipt())? != Digest {
        return Err(Conflict());
    }
    Ok(Value)
}

pub(super) async fn Admit(
    Transaction: &mut Transaction<'_, Sqlite>,
    Call: &CallRecord,
    Decision: &GatewayRouteDecision,
    Id: &str,
    Candidate: &str,
    Digest: &str,
) -> Result<GatewaySelectorBudgetRef> {
    let Row = Row(Transaction, Id).await?.ok_or_else(Conflict)?;
    let Value = ValidateLink(Transaction, &Row, Call, Decision, Candidate, Digest).await?;
    if let Some(Prior) = Row.get::<Option<String>, _>("SelectorAttempt") {
        if Prior != Decision.AttemptId
            || Row.get::<Option<String>, _>("CandidateAttempt").as_deref() != Some(Candidate)
            || Row.get::<Option<String>, _>("CandidateDigest").as_deref() != Some(Digest)
        {
            return Err(Conflict());
        }
    } else {
        sqlx::query("UPDATE ModelSelectorSamples SET CandidateAttempt=?,CandidateDigest=?,SelectorAttempt=? WHERE Id=? AND SelectorAttempt IS NULL")
            .bind(Candidate).bind(Digest).bind(&Decision.AttemptId).bind(Id).execute(&mut **Transaction).await.map_err(Database)?;
    }
    Ok(GatewaySelectorBudgetRef {
        ReservationId: Id.into(),
        ReservedOutputTokens: Value.Tokens,
        CandidateAttemptId: Candidate.into(),
        ResultDigest: Digest.into(),
    })
}

/// Late captured responses still charge a sealed account and return the unused
/// allowance through already-settled ancestors. They never reopen an execution.
async fn Charge(
    Transaction: &mut Transaction<'_, Sqlite>,
    Row: &SqliteRow,
    Actual: u64,
) -> Result<()> {
    let Reserved = Row.get::<i64, _>("ReservedTokens") as u64;
    if Actual > Reserved
        || Row.get::<Option<i64>, _>("OutputTokens").is_some()
        || Row.get::<i64, _>("Released") != 0
    {
        return Err(Conflict());
    }
    if let Some(Account) = Row.get::<Option<String>, _>("AccountId") {
        crate::Budgets::ChargeKnownReservation(Transaction, &Account, Reserved, Actual).await?;
    }
    sqlx::query("UPDATE ModelSelectorSamples SET OutputTokens=? WHERE Id=?")
        .bind(Actual as i64)
        .bind(Row.get::<String, _>("Id"))
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Ok(())
}
pub(super) async fn ReleaseUnsent(
    Transaction: &mut Transaction<'_, Sqlite>,
    Attempt: &GatewayAttempt,
) -> Result<bool> {
    let Row = sqlx::query("SELECT * FROM ModelSelectorSamples WHERE SelectorAttempt=?")
        .bind(&Attempt.AttemptId)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?;
    let Some(Row) = Row else {
        return Ok(false);
    };
    Charge(Transaction, &Row, 0).await?;
    sqlx::query("UPDATE ModelSelectorSamples SET Released=1,SelectionError='Gateway.RecoveredUnsent' WHERE Id=?").bind(Row.get::<String,_>("Id")).execute(&mut **Transaction).await.map_err(Database)?;
    Ok(true)
}

/// Accept raw evidence, actual cost and choice/error in the response transaction.
/// Invalid selector text remains paid evidence, never an implicit first choice.
pub(super) async fn Accept(
    Transaction: &mut Transaction<'_, Sqlite>,
    Attempt: &GatewayAttempt,
    Response: &AcceptedResponse,
) -> Result<()> {
    let Row = sqlx::query("SELECT * FROM ModelSelectorSamples WHERE SelectorAttempt=?")
        .bind(&Attempt.AttemptId)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?;
    let Some(Row) = Row else {
        return Ok(());
    };
    let Value: SelectorSampling = Decode(Row.get("Body"))?;
    let Candidate: String = Row
        .get::<Option<String>, _>("CandidateAttempt")
        .ok_or_else(Conflict)?;
    let mut Selection = Candidates::Load(Transaction, &Candidate)
        .await?
        .ok_or_else(Conflict)?;
    if Some(&Selection.ResultDigest) != Row.get::<Option<String>, _>("CandidateDigest").as_ref()
        || Selection.CandidateId.is_some()
    {
        return Err(Conflict());
    }
    let Captured = Candidates::Receipt(Transaction, &Candidate).await?;
    let ModelInferenceResult::Candidates(Result) = &Captured.Result else {
        return Err(Conflict());
    };
    let Outcome = ModelOutcome::FromReceipt(&Response.Payload)?;
    ValidateDocument("ModelInferenceResult", &json!(Outcome.Result)).map_err(Invalid)?;
    Charge(Transaction, &Row, Outcome.OutputTokens).await?;
    let Choice = Outcome
        .IntoMessage()
        .and_then(|Output| SelectedId(&Output, Result));
    let (Kind, Error) = match Choice {
        Ok(Id) => {
            Selection.CandidateId = Some(Id);
            Selection.Output(&Captured)?;
            sqlx::query("UPDATE ModelCandidateSelections SET Body=? WHERE AttemptId=?")
                .bind(Bounded(
                    &Selection,
                    crate::Limits::GatewayCandidateSelectionBytes,
                )?)
                .bind(&Candidate)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
            ("Extension.Model.CandidateSelected", None)
        }
        Err(_) => (
            "Extension.Model.SelectionRequired",
            Some("Model.SelectorInvalid"),
        ),
    };
    sqlx::query("UPDATE ModelSelectorSamples SET SelectionError=? WHERE Id=?")
        .bind(Error)
        .bind(&Value.Id)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    sqlx::query("UPDATE GatewayAttempts SET ModelConfirmed=1 WHERE Id=?")
        .bind(&Attempt.AttemptId)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Candidates::Notice(Transaction, &Value.Owner, Kind, json!({"Owner":Value.Owner,"AttemptId":Candidate,"ResultId":Selection.ResultId,"ResultDigest":Selection.ResultDigest,"CandidateId":Selection.CandidateId,"SelectorAttemptId":Attempt.AttemptId,"ErrorCode":Error})).await?;
    // The receipt was inserted by the caller. Settlement and decision share the
    // transaction, including cancellation/late-response and recovery paths.
    Settlement::SettleTransaction(Transaction, &Response.Settlement).await?;
    Ok(())
}
