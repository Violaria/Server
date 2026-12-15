use super::*;

impl GovernedModel {
    pub(super) async fn ResolveCandidates(
        &self,
        Request: ModelRequest<'_>,
        Journal: &dyn InferenceJournal,
        Reservation: &SamplingReservation,
        Outcome: ModelOutcome,
    ) -> Result<ModelOutput> {
        let Context = Request.Context;
        let ModelInferenceResult::Candidates(Result) = &Outcome.Result else {
            return Outcome.IntoMessage();
        };
        let Authority = Journal.InferenceAuthority()?;
        let Attempt = format!(
            "sampling:{}:1",
            ArmillaryServerPorts::StableJson::Digest(&json!([Authority.Owner, Reservation.Id]))
        );
        let mut Saved = self
            .Store
            .AcceptCandidateSelection(&Attempt, &Authority)
            .await?;
        if !Context
            .Snapshot
            .Binding
            .Recipe
            .as_ref()
            .and_then(|Recipe| Recipe.CandidateSelection.as_ref())
            .is_some_and(|Frozen| Frozen == &Saved.Policy)
        {
            return Err(ArmillaryServerPorts::ModelResults::Selection::Conflict());
        }
        if Saved.CandidateId.is_none() {
            if let ModelCandidateSelection::Index(Policy) = &Saved.Policy {
                let Candidate = Result
                    .Candidates
                    .iter()
                    .find(|Candidate| Candidate.Index == Policy.Index)
                    .ok_or_else(|| {
                        Fault::New(
                            "Model.SelectionIndex",
                            "Configured candidate index was not returned",
                        )
                    })?;
                Saved = self
                    .Store
                    .ChooseCandidate(&Attempt, &Saved.ResultDigest, &Candidate.Id, &Authority)
                    .await?;
            } else {
                if matches!(Saved.Policy, ModelCandidateSelection::Model(_))
                    && let Err(Error) = self
                        .RunSelector(Request, Journal, Reservation, &Saved, Result)
                        .await
                {
                    if Error.Code == "Run.Cancelled" || Error.Code == "Budget.Timeout" {
                        return Err(Error);
                    }
                    // Keep captured candidates and their original hold. No retry,
                    // fallback branch or ordinary assistant text is created.
                    Journal
                        .Emit(
                            "Extension.Model.SelectorWaiting",
                            json!({"AttemptId":Attempt,"ErrorCode":Error.Code}),
                        )
                        .await?;
                }
                // The store publishes the waiting notice atomically, also for
                // child/workflow journals whose streaming sinks are intentionally empty.
                // Subscribed before the first read: a choice recorded in between
                // completes the wait.
                let mut Selections = self.Store.Subscribe(Topic::CandidateSelections).await?;
                loop {
                    Context.Control.SafePoint(Journal).await?;
                    Saved = self.Store.CandidateSelection(&Attempt, &Authority).await?;
                    if Saved.CandidateId.is_some() {
                        break;
                    }
                    tokio::select! {
                        biased;
                        _ = Context.Control.Cancel.cancelled() => return Err(Fault::Cancelled()),
                        _ = Selections.Changed() => {}
                    }
                }
            }
        }
        Saved.Output(&Outcome)
    }
}
