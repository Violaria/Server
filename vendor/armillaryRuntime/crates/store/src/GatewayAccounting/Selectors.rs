//! Auxiliary inference has its own dispatch/receipt, never a conversation sample.
use super::*;
use ArmillaryCore::{
    ModelOutcome,
    ModelResults::Selectors::{SelectorSampling, selectedId},
};
fn conflict() -> Fault {
    Fault::new(
        "model.selectorReservation",
        "Selector dispatch differs from its frozen parent and budget",
    )
}
async fn row(transaction: &mut Transaction<'_, Sqlite>, id: &str) -> Result<Option<SqliteRow>> {
    sqlx::query("SELECT * FROM ModelSelectorSamples WHERE Id=?")
        .bind(id)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)
}
async fn validateLink(
    transaction: &mut Transaction<'_, Sqlite>,
    row: &SqliteRow,
    call: &CallRecord,
    decision: &GatewayRouteDecision,
    candidate: &str,
    digest: &str,
) -> Result<SelectorSampling> {
    let value: SelectorSampling = decode(row.get("Body"))?;
    let expectedConsumer = match &value.owner {
        GatewayCallOwner::Run(_) => "deferent.select",
        GatewayCallOwner::Agent(_) => "epicycle.select",
        GatewayCallOwner::Workflow(_) => "escapement.select",
        _ => return Err(conflict()),
    };
    let binding = &value.selector.model.binding;
    let GatewayTargetRef::Model(target) = &decision.target.target else {
        return Err(conflict());
    };
    if value.owner != call.spec.intent.owner
        || call.spec.intent.consumer != expectedConsumer
        || call.spec.intent.purpose != GatewayPurpose::Generate
        || call.spec.route.is_none()
        || call.spec.selectionId.is_none()
        || target.reference
            != (VersionRef {
                id: binding.id.clone(),
                revision: binding.revision,
            })
        || decision.target.instance != binding.instance
        || decision.target.model.as_ref() != Some(&binding.providerModel)
        || decision.target.driver != value.selector.model.instance.driver
        || !decision
            .target
            .profile
            .as_deref()
            .is_some_and(ArmillaryCore::singleMessageProfile)
        || row.get::<i64, _>("Released") != 0
        || row.get::<Option<i64>, _>("OutputTokens").is_some()
    {
        return Err(conflict());
    }
    if value.deadlineUnixMs <= crate::MemoryFederation::nowMs() {
        return Err(Fault::new(
            "budget.timeout",
            "Original selector deadline expired",
        ));
    }
    let parent = attemptTransaction(transaction, candidate).await?;
    let parentCall = callTransaction(transaction, &parent.callId).await?;
    if !matches!(&parent.decision.target.target, GatewayTargetRef::Model(target) if target.reference == value.selector.sourceBinding)
    {
        return Err(conflict());
    }
    let linked = if let Some(account) = row.get::<Option<String>, _>("AccountId") {
        crate::Budgets::state(transaction, &account)
            .await?
            .deadline()?;
        let closed: bool = sqlx::query_scalar("SELECT Closed FROM AgentBudgetAccounts WHERE Id=?")
            .bind(&account)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        !closed
            && parent.executionBudget.as_ref().is_some_and(|budget| {
                budget.accountId == account
                    && budget.reservationId == value.parentId
                    && budget.reservedOutputTokens == value.generationTokens
            })
    } else {
        parent.workflowBudget.as_ref().is_some_and(|budget| {
            Some(&budget.jobId) == row.get::<Option<String>, _>("WorkflowJob").as_ref()
                && Some(&budget.stepId) == row.get::<Option<String>, _>("WorkflowStep").as_ref()
                && budget.reservationId == value.parentId
                && budget.reservedOutputTokens == value.generationTokens
        })
    };
    let saved = Candidates::load(transaction, candidate)
        .await?
        .ok_or_else(conflict)?;
    if !linked
        || parentCall.spec.intent.owner != value.owner
        || saved.resultDigest != digest
        || saved.candidateId.is_some()
        || !matches!(&saved.policy, ModelCandidateSelection::Model(selection) if selection.binding.id==binding.id && selection.binding.revision==binding.revision && selection.prompt==value.selector.prompt.reference)
    {
        return Err(conflict());
    }
    let captured = Candidates::receipt(transaction, candidate).await?;
    if responseDigest(&captured.receipt())? != digest {
        return Err(conflict());
    }
    Ok(value)
}

pub(super) async fn admit(
    transaction: &mut Transaction<'_, Sqlite>,
    call: &CallRecord,
    decision: &GatewayRouteDecision,
    id: &str,
    candidate: &str,
    digest: &str,
) -> Result<GatewaySelectorBudgetRef> {
    let row = row(transaction, id).await?.ok_or_else(conflict)?;
    let value = validateLink(transaction, &row, call, decision, candidate, digest).await?;
    if let Some(prior) = row.get::<Option<String>, _>("SelectorAttempt") {
        if prior != decision.attemptId
            || row.get::<Option<String>, _>("CandidateAttempt").as_deref() != Some(candidate)
            || row.get::<Option<String>, _>("CandidateDigest").as_deref() != Some(digest)
        {
            return Err(conflict());
        }
    } else {
        sqlx::query("UPDATE ModelSelectorSamples SET CandidateAttempt=?,CandidateDigest=?,SelectorAttempt=? WHERE Id=? AND SelectorAttempt IS NULL")
            .bind(candidate).bind(digest).bind(&decision.attemptId).bind(id).execute(&mut **transaction).await.map_err(database)?;
    }
    Ok(GatewaySelectorBudgetRef {
        reservationId: id.into(),
        reservedOutputTokens: value.tokens,
        candidateAttemptId: candidate.into(),
        resultDigest: digest.into(),
    })
}

/// Late captured responses still charge a sealed account and return the unused
/// allowance through already-settled ancestors. They never reopen an execution.
async fn charge(
    transaction: &mut Transaction<'_, Sqlite>,
    row: &SqliteRow,
    actual: u64,
) -> Result<()> {
    let reserved = row.get::<i64, _>("ReservedTokens") as u64;
    if actual > reserved
        || row.get::<Option<i64>, _>("OutputTokens").is_some()
        || row.get::<i64, _>("Released") != 0
    {
        return Err(conflict());
    }
    if let Some(account) = row.get::<Option<String>, _>("AccountId") {
        crate::Budgets::chargeKnownReservation(transaction, &account, reserved, actual).await?;
    }
    sqlx::query("UPDATE ModelSelectorSamples SET OutputTokens=? WHERE Id=?")
        .bind(actual as i64)
        .bind(row.get::<String, _>("Id"))
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    Ok(())
}
pub(super) async fn releaseUnsent(
    transaction: &mut Transaction<'_, Sqlite>,
    attempt: &GatewayAttempt,
) -> Result<bool> {
    let row = sqlx::query("SELECT * FROM ModelSelectorSamples WHERE SelectorAttempt=?")
        .bind(&attempt.attemptId)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?;
    let Some(row) = row else {
        return Ok(false);
    };
    charge(transaction, &row, 0).await?;
    sqlx::query("UPDATE ModelSelectorSamples SET Released=1,SelectionError='gateway.recoveredUnsent' WHERE Id=?").bind(row.get::<String,_>("Id")).execute(&mut **transaction).await.map_err(database)?;
    Ok(true)
}

/// Accept raw evidence, actual cost and choice/error in the response transaction.
/// Invalid selector text remains paid evidence, never an implicit first choice.
pub(super) async fn accept(
    transaction: &mut Transaction<'_, Sqlite>,
    attempt: &GatewayAttempt,
    response: &AcceptedResponse,
) -> Result<()> {
    let row = sqlx::query("SELECT * FROM ModelSelectorSamples WHERE SelectorAttempt=?")
        .bind(&attempt.attemptId)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?;
    let Some(row) = row else {
        return Ok(());
    };
    let value: SelectorSampling = decode(row.get("Body"))?;
    let candidate: String = row
        .get::<Option<String>, _>("CandidateAttempt")
        .ok_or_else(conflict)?;
    let mut selection = Candidates::load(transaction, &candidate)
        .await?
        .ok_or_else(conflict)?;
    if Some(&selection.resultDigest) != row.get::<Option<String>, _>("CandidateDigest").as_ref()
        || selection.candidateId.is_some()
    {
        return Err(conflict());
    }
    let captured = Candidates::receipt(transaction, &candidate).await?;
    let ModelInferenceResult::Candidates(result) = &captured.result else {
        return Err(conflict());
    };
    let outcome = ModelOutcome::fromReceipt(&response.payload)?;
    ValidateDocument("ModelInferenceResult", &json!(outcome.result)).map_err(invalid)?;
    charge(transaction, &row, outcome.outputTokens).await?;
    let choice = outcome
        .intoMessage()
        .and_then(|output| selectedId(&output, result));
    let (kind, error) = match choice {
        Ok(id) => {
            selection.candidateId = Some(id);
            selection.output(&captured)?;
            sqlx::query("UPDATE ModelCandidateSelections SET Body=? WHERE AttemptId=?")
                .bind(bounded(
                    &selection,
                    crate::Limits::GATEWAY_CANDIDATE_SELECTION_BYTES,
                )?)
                .bind(&candidate)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            ("extension.model.candidateSelected", None)
        }
        Err(_) => (
            "extension.model.selectionRequired",
            Some("model.selectorInvalid"),
        ),
    };
    sqlx::query("UPDATE ModelSelectorSamples SET SelectionError=? WHERE Id=?")
        .bind(error)
        .bind(&value.id)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    sqlx::query("UPDATE GatewayAttempts SET ModelConfirmed=1 WHERE Id=?")
        .bind(&attempt.attemptId)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    Candidates::notice(transaction, &value.owner, kind, json!({"owner":value.owner,"attemptId":candidate,"resultId":selection.resultId,"resultDigest":selection.resultDigest,"candidateId":selection.candidateId,"selectorAttemptId":attempt.attemptId,"errorCode":error})).await?;
    // The receipt was inserted by the caller. Settlement and decision share the
    // transaction, including cancellation/late-response and recovery paths.
    Settlement::settleTransaction(transaction, &response.settlement).await?;
    Ok(())
}
