use super::*;
use armillaryCore::modelResults::{selection::CandidateSelection, selectors};

struct PrivateEvents;
#[async_trait]
impl EventSink for PrivateEvents {
    async fn emit(&self, _: &str, _: Value) -> Result<()> {
        Ok(())
    }
}
impl GovernedModel {
    pub(super) async fn runSelector(
        &self,
        request: ModelRequest<'_>,
        journal: &dyn Journal,
        parent: &SamplingReservation,
        selection: &CandidateSelection,
        result: &ModelCandidatesResult,
    ) -> Result<()> {
        let sample = journal.selectorSampling(parent).await?;
        let authority = journal.inferenceAuthority()?;
        if authority.owner != sample.owner
            || selectors::frozen(&request.context.snapshot)?.as_ref() != Some(&sample.selector)
        {
            return Err(Fault::new(
                "model.selectorReservation",
                "Selector snapshot changed",
            ));
        }
        let context = selectors::context(request.context)?;
        let mut input = selectors::input(request.messages, result)?;
        input.id = format!("selectorInput:{}", selection.resultDigest);
        let mut system = armillaryCore::textMessage("system", &sample.selector.prompt.content);
        system.id = format!("selectorPrompt:{}", sample.selector.prompt.sha256);
        let messages = vec![system, input];
        let request = ModelRequest {
            context: &context,
            messages: &messages,
            tools: &[],
            remainingTokens: sample.tokens,
        };
        let context = self
            .select(request, journal, &format!("selector:{}", sample.id))
            .await?;
        let request = ModelRequest {
            context: &context,
            ..request
        };
        let (prepared, policy) = self.prepare(request).await?;
        let id = format!(
            "selector:{}",
            armillaryCore::stableJson::digest(&json!([sample.owner, sample.id]))
        );
        let attemptId = format!("{id}:1");
        if let Some(prior) = self.store.latestGatewayAttempt(&id).await? {
            // A received response already commits its cost and decision together.
            // Any other durable attempt needs reconciliation, never an automatic resend.
            let call = self.store.gatewayCall(&id).await?;
            if call.spec.intent.owner != authority.owner
                || call.spec.intent.requestDigest != prepared.requestDigest()
                || prior.selectorBudget.as_ref()
                    != Some(&GatewaySelectorBudgetRef {
                        reservationId: sample.id.clone(),
                        reservedOutputTokens: sample.tokens,
                        candidateAttemptId: selection.attemptId.clone(),
                        resultDigest: selection.resultDigest.clone(),
                    })
                || prior.decision.target != *prepared.target()
                || prior.effectiveRequestDigest.as_deref()
                    != Some(prepared.effectiveRequestDigest())
            {
                return Err(Fault::new(
                    "gateway.resultConflict",
                    "Selector replay differs from its frozen request",
                ));
            }
            return if self.store.gatewayResponse(&attemptId).await?.is_some() {
                Ok(())
            } else {
                Err(Fault::new(
                    "model.selectorReconciliation",
                    "Existing selector attempt requires reconciliation before further work",
                ))
            };
        }
        let measured = self
            .measure(request, &prepared, policy.clone(), &authority)
            .await?;
        armillaryCore::context::requireFit(&measured)?;
        let usage = self.drivers.measurementUsage(&context.inference())?;
        let attempt = self
            .admit(
                &prepared,
                policy,
                &authority,
                Operation {
                    id: &id,
                    purpose: GatewayPurpose::Generate,
                    execution: Some(ExecutionReservation::Selector {
                        id: sample.id,
                        candidateAttempt: selection.attemptId.clone(),
                        resultDigest: selection.resultDigest.clone(),
                    }),
                    outputLimit: measured.reservedOutputTokens,
                    contextLimit: measured.effectiveContextTokens,
                    measurementUsage: &usage,
                },
            )
            .await?;
        let grant = prepared
            .grantFor(
                Arc::new(self.store.clone()),
                &attempt.attemptId,
                ModelPhase::Generate,
                &authority,
            )
            .await?;
        prepared.generateResult(grant, &PrivateEvents).await?;
        Ok(())
    }
}
