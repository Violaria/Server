//! Candidate decisions never mutate accepted provider results or execute tools.
use super::*;
mod Api;
mod Recovery;
use ArmillaryCore::{
    ModelOutcome, ModelOutput,
    ModelResults::Selection::{CandidateSelection, conflict},
};

pub(super) async fn load(
    transaction: &mut Transaction<'_, Sqlite>,
    attempt: &str,
) -> Result<Option<CandidateSelection>> {
    let body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM ModelCandidateSelections WHERE AttemptId=?")
            .bind(attempt)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    body.as_deref().map(decode).transpose()
}

pub(super) async fn receipt(
    transaction: &mut Transaction<'_, Sqlite>,
    attempt: &str,
) -> Result<ModelOutcome> {
    let body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayResponses WHERE AttemptId=?")
            .bind(attempt)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
    let response: AcceptedResponse = decode(&body.ok_or_else(|| {
        Fault::new(
            "model.resultMissing",
            "Candidate selection requires an accepted response",
        )
    })?)?;
    if response.settlement.resultDigest.as_deref()
        != Some(responseDigest(&response.payload)?.as_str())
    {
        return Err(conflict());
    }
    let outcome = ModelOutcome::fromReceipt(&response.payload)?;
    if outcome.receipt() != response.payload {
        return Err(conflict());
    }
    ValidateDocument("ModelInferenceResult", &json!(outcome.result)).map_err(invalid)?;
    if !matches!(outcome.result, ModelInferenceResult::Candidates(_)) {
        return Err(conflict());
    }
    Ok(outcome)
}

async fn authorize(
    transaction: &mut Transaction<'_, Sqlite>,
    attemptId: &str,
    authority: &DispatchAuthority,
) -> Result<GatewayAttempt> {
    let attempt = attemptTransaction(transaction, attemptId).await?;
    let mut call = callTransaction(transaction, &attempt.callId).await?;
    if call.spec.intent.owner != authority.owner {
        return Err(Fault::new(
            "gateway.owner",
            "Candidate result belongs to another execution",
        ));
    }
    // Recovery may replace the worker epoch, but only its current journal can act.
    call.spec.intent.executionFence = authority.fence.clone();
    Execution::authorizeCall(transaction, &call.spec).await?;
    Execution::checkWorkspace(transaction, &call).await?;
    Ok(attempt)
}

pub(super) async fn notice(
    transaction: &mut Transaction<'_, Sqlite>,
    owner: &GatewayCallOwner,
    kind: &str,
    payload: Value,
) -> Result<()> {
    let (session, run) = match owner {
        GatewayCallOwner::Run(owner) => (&owner.sessionId, Some(owner.runId.as_str())),
        GatewayCallOwner::Agent(owner) => (&owner.sessionId, None),
        GatewayCallOwner::Workflow(owner) => (&owner.sessionId, None),
        _ => return Ok(()),
    };
    eventTransaction(transaction, session, run, None, kind, payload).await?;
    Ok(())
}

/// The response, pending decision and recovery source anchor share one commit.
pub(super) async fn ensure(
    transaction: &mut Transaction<'_, Sqlite>,
    attempt: &GatewayAttempt,
    acceptingResponse: bool,
) -> Result<CandidateSelection> {
    let attemptId = attempt.attemptId.as_str();
    let owner = callTransaction(transaction, &attempt.callId)
        .await?
        .spec
        .intent
        .owner;
    if let Some(saved) = load(transaction, attemptId).await? {
        return Ok(saved);
    }
    let outcome = receipt(transaction, attemptId).await?;
    let ModelInferenceResult::Candidates(result) = &outcome.result else {
        unreachable!()
    };
    let GatewayTargetRef::Model(target) = &attempt.decision.target.target else {
        return Err(conflict());
    };
    let body: Option<String> = sqlx::query_scalar(
        "SELECT Body FROM Configs WHERE Kind='bindings' AND Id=? AND Revision=?",
    )
    .bind(&target.reference.id)
    .bind(target.reference.revision as i64)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?;
    let binding: ModelBinding = decode(&body.ok_or_else(conflict)?)?;
    let recipe = binding.recipe.as_ref().ok_or_else(conflict)?;
    let policy = recipe.candidateSelection.as_ref().ok_or_else(conflict)?;
    if ArmillaryCore::singleMessageProfile(&recipe.profile)
        || attempt.decision.target.profile.as_ref() != Some(&recipe.profile)
        || binding.instance != attempt.decision.target.instance
        || attempt.decision.target.model.as_ref() != Some(&binding.providerModel)
    {
        return Err(conflict());
    }
    // Ambiguous candidate identities must not be made executable by a choice.
    let mut ids = std::collections::BTreeSet::new();
    let mut indices = std::collections::BTreeSet::new();
    let mut messages = std::collections::BTreeSet::new();
    for candidate in &result.candidates {
        if !ids.insert(&candidate.id)
            || !indices.insert(candidate.index)
            || !messages.insert(&candidate.message.id)
        {
            return Err(conflict());
        }
    }
    let saved = CandidateSelection {
        attemptId: attemptId.into(),
        resultId: result.id.clone(),
        resultDigest: responseDigest(&outcome.receipt())?,
        policy: policy.clone(),
        candidateId: None,
    };
    sqlx::query("INSERT INTO ModelCandidateSelections(AttemptId,Body) VALUES(?,?)")
        .bind(attemptId)
        .bind(bounded(
            &saved,
            crate::Limits::GATEWAY_CANDIDATE_SELECTION_BYTES,
        )?)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    if acceptingResponse && let GatewayCallOwner::Run(owner) = &owner {
        let source = crate::Compaction::projection(transaction, &owner.sessionId).await?;
        sqlx::query(
            "INSERT INTO ModelCandidateRunAnchors(AttemptId,RunId,SourceDigest) VALUES(?,?,?)",
        )
        .bind(attemptId)
        .bind(&owner.runId)
        .bind(ArmillaryCore::Compaction::sourceDigest(&source))
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
    }
    if matches!(policy, ModelCandidateSelection::Manual(_)) {
        notice(transaction, &owner, "extension.model.selectionRequired", json!({
            "owner":owner,"attemptId":attemptId,"resultId":saved.resultId,"resultDigest":saved.resultDigest,
            "candidates":result.candidates.iter().map(|candidate| json!({"id":candidate.id,"index":candidate.index})).collect::<Vec<_>>()
        })).await?;
    }
    Ok(saved)
}

impl Store {
    /// Internal execution port; public commands resolve ownership and authority on the server.
    pub async fn acceptCandidateSelection(
        &self,
        attemptId: &str,
        authority: &DispatchAuthority,
    ) -> Result<CandidateSelection> {
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        let attempt = authorize(&mut transaction, attemptId, authority).await?;
        let saved = ensure(&mut transaction, &attempt, false).await?;
        transaction.commit().await.map_err(database)?;
        Ok(saved)
    }

    pub async fn candidateSelection(
        &self,
        attemptId: &str,
        authority: &DispatchAuthority,
    ) -> Result<CandidateSelection> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        authorize(&mut transaction, attemptId, authority).await?;
        load(&mut transaction, attemptId).await?.ok_or_else(|| {
            Fault::new(
                "model.selectionMissing",
                "Candidate selection is not accepted",
            )
        })
    }

    /// Compare-and-set against the full result digest. Exact retries are idempotent;
    /// concurrent, stale and different choices never overwrite the first decision.
    pub async fn chooseCandidate(
        &self,
        attemptId: &str,
        resultDigest: &str,
        candidateId: &str,
        authority: &DispatchAuthority,
    ) -> Result<CandidateSelection> {
        let mut transaction = self
            .write
            .beginImmediate(&self.pool)
            .await
            .map_err(database)?;
        authorize(&mut transaction, attemptId, authority).await?;
        let mut saved = load(&mut transaction, attemptId).await?.ok_or_else(|| {
            Fault::new(
                "model.selectionMissing",
                "Candidate selection is not accepted",
            )
        })?;
        if saved.resultDigest != resultDigest
            || saved
                .candidateId
                .as_deref()
                .is_some_and(|id| id != candidateId)
        {
            return Err(conflict());
        }
        if matches!(saved.policy, ModelCandidateSelection::Model(_)) {
            return Err(Fault::new(
                "model.selectorEvidenceRequired",
                "Model selection requires a durable admitted selector result",
            ));
        }
        if saved.candidateId.is_some() {
            return Ok(saved);
        }
        saved.candidateId = Some(candidateId.into());
        saved.output(&receipt(&mut transaction, attemptId).await?)?;
        sqlx::query("UPDATE ModelCandidateSelections SET Body=? WHERE AttemptId=?")
            .bind(bounded(
                &saved,
                crate::Limits::GATEWAY_CANDIDATE_SELECTION_BYTES,
            )?)
            .bind(attemptId)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        notice(&mut transaction, &authority.owner, "extension.model.candidateSelected", json!({
            "owner":authority.owner,"attemptId":attemptId,"resultId":saved.resultId,"resultDigest":saved.resultDigest,"candidateId":candidateId
        })).await?;
        transaction.commit().await.map_err(database)?;
        Ok(saved)
    }
}

/// Inside the same transaction that publishes the chosen message and settles its
/// reservation. A forged branch or discounted token charge rolls back everything.
pub(super) async fn confirm(
    transaction: &mut Transaction<'_, Sqlite>,
    attempt: &str,
    outcome: &ModelOutcome,
    output: &ModelOutput,
) -> Result<()> {
    let saved = load(transaction, attempt).await?.ok_or_else(|| {
        Fault::new(
            "model.selectionRequired",
            "Candidate result has no durable decision",
        )
    })?;
    if saved.attemptId != attempt {
        return Err(conflict());
    }
    let selected = saved.output(outcome)?;
    if selected.message != output.message || selected.outputTokens != output.outputTokens {
        return Err(conflict());
    }
    Ok(())
}
