//! Candidate decisions never mutate accepted provider results or execute tools.
use super::*;
mod Api;
mod Recovery;
use ArmillaryServerPorts::{
    ModelOutcome, ModelOutput,
    ModelResults::Selection::{CandidateSelection, Conflict},
};

pub(super) async fn Load(
    Transaction: &mut Transaction<'_, Sqlite>,
    Attempt: &str,
) -> Result<Option<CandidateSelection>> {
    let Body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM ModelCandidateSelections WHERE AttemptId=?")
            .bind(Attempt)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    Body.as_deref().map(Decode).transpose()
}

pub(super) async fn Receipt(
    Transaction: &mut Transaction<'_, Sqlite>,
    Attempt: &str,
) -> Result<ModelOutcome> {
    let Body: Option<String> =
        sqlx::query_scalar("SELECT Body FROM GatewayResponses WHERE AttemptId=?")
            .bind(Attempt)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
    let Response: AcceptedResponse = Decode(&Body.ok_or_else(|| {
        Fault::New(
            "Model.ResultMissing",
            "Candidate selection requires an accepted response",
        )
    })?)?;
    if Response.Settlement.ResultDigest.as_deref()
        != Some(ResponseDigest(&Response.Payload)?.as_str())
    {
        return Err(Conflict());
    }
    let Outcome = ModelOutcome::FromReceipt(&Response.Payload)?;
    if Outcome.Receipt() != Response.Payload {
        return Err(Conflict());
    }
    ValidateDocument("ModelInferenceResult", &json!(Outcome.Result)).map_err(Invalid)?;
    if !matches!(Outcome.Result, ModelInferenceResult::Candidates(_)) {
        return Err(Conflict());
    }
    Ok(Outcome)
}

async fn Authorize(
    Transaction: &mut Transaction<'_, Sqlite>,
    AttemptId: &str,
    Authority: &DispatchAuthority,
) -> Result<GatewayAttempt> {
    let Attempt = AttemptTransaction(Transaction, AttemptId).await?;
    let mut Call = CallTransaction(Transaction, &Attempt.CallId).await?;
    if Call.Spec.Intent.Owner != Authority.Owner {
        return Err(Fault::New(
            "Gateway.Owner",
            "Candidate result belongs to another execution",
        ));
    }
    // Recovery may replace the worker epoch, but only its current journal can act.
    Call.Spec.Intent.ExecutionFence = Authority.Fence.clone();
    Execution::AuthorizeCall(Transaction, &Call.Spec).await?;
    Execution::CheckWorkspace(Transaction, &Call).await?;
    Ok(Attempt)
}

pub(super) async fn Notice(
    Transaction: &mut Transaction<'_, Sqlite>,
    Owner: &GatewayCallOwner,
    Kind: &str,
    Payload: Value,
) -> Result<()> {
    let (Session, Run) = match Owner {
        GatewayCallOwner::Run(Owner) => (&Owner.SessionId, Some(Owner.RunId.as_str())),
        GatewayCallOwner::Agent(Owner) => (&Owner.SessionId, None),
        GatewayCallOwner::Workflow(Owner) => (&Owner.SessionId, None),
        _ => return Ok(()),
    };
    EventTransaction(Transaction, Session, Run, None, Kind, Payload).await?;
    Ok(())
}

/// The response, pending decision and recovery source anchor share one commit.
pub(super) async fn Ensure(
    Transaction: &mut Transaction<'_, Sqlite>,
    Attempt: &GatewayAttempt,
    AcceptingResponse: bool,
) -> Result<CandidateSelection> {
    let AttemptId = Attempt.AttemptId.as_str();
    let Owner = CallTransaction(Transaction, &Attempt.CallId)
        .await?
        .Spec
        .Intent
        .Owner;
    if let Some(Saved) = Load(Transaction, AttemptId).await? {
        return Ok(Saved);
    }
    let Outcome = Receipt(Transaction, AttemptId).await?;
    let ModelInferenceResult::Candidates(Result) = &Outcome.Result else {
        unreachable!()
    };
    let GatewayTargetVersion::Model(Target) = &Attempt.Decision.Target.Target else {
        return Err(Conflict());
    };
    let Body: Option<String> = sqlx::query_scalar(
        "SELECT Body FROM Configs WHERE Kind='Bindings' AND Id=? AND Revision=?",
    )
    .bind(&Target.Reference.Id)
    .bind(Target.Reference.Revision as i64)
    .fetch_optional(&mut **Transaction)
    .await
    .map_err(Database)?;
    let Binding: ModelBinding = Decode(&Body.ok_or_else(Conflict)?)?;
    let Recipe = Binding.Recipe.as_ref().ok_or_else(Conflict)?;
    let Policy = Recipe.CandidateSelection.as_ref().ok_or_else(Conflict)?;
    if ArmillaryServerPorts::SingleMessageProfile(&Recipe.Profile)
        || Attempt.Decision.Target.Profile.as_ref() != Some(&Recipe.Profile)
        // A stored binding names its instance by ID; the decision records the revision it used.
        || Binding.Instance.Id != Attempt.Decision.Target.Instance.Id
        || Attempt.Decision.Target.Model.as_ref() != Some(&Binding.ProviderModel)
    {
        return Err(Conflict());
    }
    // Ambiguous candidate identities must not be made executable by a choice.
    let mut Ids = std::collections::BTreeSet::new();
    let mut Indices = std::collections::BTreeSet::new();
    let mut Messages = std::collections::BTreeSet::new();
    for Candidate in &Result.Candidates {
        if !Ids.insert(&Candidate.Id)
            || !Indices.insert(Candidate.Index)
            || !Messages.insert(&Candidate.Message.Id)
        {
            return Err(Conflict());
        }
    }
    let Saved = CandidateSelection {
        AttemptId: AttemptId.into(),
        ResultId: Result.Id.clone(),
        ResultDigest: ResponseDigest(&Outcome.Receipt())?,
        Policy: Policy.clone(),
        CandidateId: None,
    };
    sqlx::query("INSERT INTO ModelCandidateSelections(AttemptId,Body) VALUES(?,?)")
        .bind(AttemptId)
        .bind(Bounded(
            &Saved,
            crate::Limits::GatewayCandidateSelectionBytes,
        )?)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    if AcceptingResponse && let GatewayCallOwner::Run(Owner) = &Owner {
        let Source = crate::Compaction::Projection(Transaction, &Owner.SessionId).await?;
        sqlx::query(
            "INSERT INTO ModelCandidateRunAnchors(AttemptId,RunId,SourceDigest) VALUES(?,?,?)",
        )
        .bind(AttemptId)
        .bind(&Owner.RunId)
        .bind(ArmillaryServerPorts::Compaction::SourceDigest(&Source))
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    }
    if matches!(Policy, ModelCandidateSelection::Manual(_)) {
        Notice(Transaction, &Owner, "Extension.Model.SelectionRequired", json!({
            "Owner":Owner,"AttemptId":AttemptId,"ResultId":Saved.ResultId,"ResultDigest":Saved.ResultDigest,
            "Candidates":Result.Candidates.iter().map(|Candidate| json!({"Id":Candidate.Id,"Index":Candidate.Index})).collect::<Vec<_>>()
        })).await?;
    }
    Ok(Saved)
}

impl Store {
    /// Internal execution port; public commands resolve ownership and authority on the server.
    pub async fn AcceptCandidateSelection(
        &self,
        AttemptId: &str,
        Authority: &DispatchAuthority,
    ) -> Result<CandidateSelection> {
        let mut Transaction = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        let Attempt = Authorize(&mut Transaction, AttemptId, Authority).await?;
        let Saved = Ensure(&mut Transaction, &Attempt, false).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Saved)
    }

    pub async fn CandidateSelection(
        &self,
        AttemptId: &str,
        Authority: &DispatchAuthority,
    ) -> Result<CandidateSelection> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        Authorize(&mut Transaction, AttemptId, Authority).await?;
        Load(&mut Transaction, AttemptId).await?.ok_or_else(|| {
            Fault::New(
                "Model.SelectionMissing",
                "Candidate selection is not accepted",
            )
        })
    }

    /// Compare-and-set against the full result digest. Exact retries are idempotent;
    /// concurrent, stale and different choices never overwrite the first decision.
    pub async fn ChooseCandidate(
        &self,
        AttemptId: &str,
        ResultDigest: &str,
        CandidateId: &str,
        Authority: &DispatchAuthority,
    ) -> Result<CandidateSelection> {
        let mut Transaction = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        Authorize(&mut Transaction, AttemptId, Authority).await?;
        let mut Saved = Load(&mut Transaction, AttemptId).await?.ok_or_else(|| {
            Fault::New(
                "Model.SelectionMissing",
                "Candidate selection is not accepted",
            )
        })?;
        if Saved.ResultDigest != ResultDigest
            || Saved
                .CandidateId
                .as_deref()
                .is_some_and(|Id| Id != CandidateId)
        {
            return Err(Conflict());
        }
        if matches!(Saved.Policy, ModelCandidateSelection::Model(_)) {
            return Err(Fault::New(
                "Model.SelectorEvidenceRequired",
                "Model selection requires a durable admitted selector result",
            ));
        }
        if Saved.CandidateId.is_some() {
            return Ok(Saved);
        }
        Saved.CandidateId = Some(CandidateId.into());
        Saved.Output(&Receipt(&mut Transaction, AttemptId).await?)?;
        sqlx::query("UPDATE ModelCandidateSelections SET Body=? WHERE AttemptId=?")
            .bind(Bounded(
                &Saved,
                crate::Limits::GatewayCandidateSelectionBytes,
            )?)
            .bind(AttemptId)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Notice(&mut Transaction, &Authority.Owner, "Extension.Model.CandidateSelected", json!({
            "Owner":Authority.Owner,"AttemptId":AttemptId,"ResultId":Saved.ResultId,"ResultDigest":Saved.ResultDigest,"CandidateId":CandidateId
        })).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Saved)
    }
}

/// Inside the same transaction that publishes the chosen message and settles its
/// reservation. A forged branch or discounted token charge rolls back everything.
pub(super) async fn Confirm(
    Transaction: &mut Transaction<'_, Sqlite>,
    Attempt: &str,
    Outcome: &ModelOutcome,
    Output: &ModelOutput,
) -> Result<()> {
    let Saved = Load(Transaction, Attempt).await?.ok_or_else(|| {
        Fault::New(
            "Model.SelectionRequired",
            "Candidate result has no durable decision",
        )
    })?;
    if Saved.AttemptId != Attempt {
        return Err(Conflict());
    }
    let Selected = Saved.Output(Outcome)?;
    if Selected.Message != Output.Message || Selected.OutputTokens != Output.OutputTokens {
        return Err(Conflict());
    }
    Ok(())
}
