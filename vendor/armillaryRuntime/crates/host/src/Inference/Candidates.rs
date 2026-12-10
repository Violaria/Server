use super::*;

impl GovernedModel {
    pub(super) async fn resolveCandidates(
        &self,
        request: ModelRequest<'_>,
        journal: &dyn Journal,
        reservation: &SamplingReservation,
        outcome: ModelOutcome,
    ) -> Result<ModelOutput> {
        let context = request.context;
        let ModelInferenceResult::Candidates(result) = &outcome.result else {
            return outcome.intoMessage();
        };
        let authority = journal.inferenceAuthority()?;
        let attempt = format!(
            "sampling:{}:1",
            ArmillaryCore::StableJson::digest(&json!([authority.owner, reservation.id]))
        );
        let mut saved = self
            .store
            .acceptCandidateSelection(&attempt, &authority)
            .await?;
        if context
            .snapshot
            .binding
            .recipe
            .as_ref()
            .and_then(|recipe| recipe.candidateSelection.as_ref())
            != Some(&saved.policy)
        {
            return Err(ArmillaryCore::ModelResults::Selection::conflict());
        }
        if saved.candidateId.is_none() {
            if let ModelCandidateSelection::Index(policy) = &saved.policy {
                let candidate = result
                    .candidates
                    .iter()
                    .find(|candidate| candidate.index == policy.index)
                    .ok_or_else(|| {
                        Fault::new(
                            "model.selectionIndex",
                            "Configured candidate index was not returned",
                        )
                    })?;
                saved = self
                    .store
                    .chooseCandidate(&attempt, &saved.resultDigest, &candidate.id, &authority)
                    .await?;
            } else {
                if matches!(saved.policy, ModelCandidateSelection::Model(_))
                    && let Err(error) = self
                        .runSelector(request, journal, reservation, &saved, result)
                        .await
                {
                    if error.code == "run.cancelled" || error.code == "budget.timeout" {
                        return Err(error);
                    }
                    // Keep captured candidates and their original hold. No retry,
                    // fallback branch or ordinary assistant text is created.
                    journal
                        .emit(
                            "extension.model.selectorWaiting",
                            json!({"attemptId":attempt,"errorCode":error.code}),
                        )
                        .await?;
                }
                // The store publishes the waiting notice atomically, also for
                // child/workflow journals whose streaming sinks are intentionally empty.
                // Subscribed before the first read: a choice recorded in between
                // completes the wait.
                let mut selections = self.store.subscribe(Topic::CandidateSelections).await?;
                loop {
                    context.control.safePoint(journal).await?;
                    saved = self.store.candidateSelection(&attempt, &authority).await?;
                    if saved.candidateId.is_some() {
                        break;
                    }
                    tokio::select! {
                        biased;
                        _ = context.control.cancel.cancelled() => return Err(Fault::cancelled()),
                        _ = selections.changed() => {}
                    }
                }
            }
        }
        saved.output(&outcome)
    }
}
