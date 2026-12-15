use super::*;
use ArmillaryServerPorts::ModelResults::{Selection::CandidateSelection, Selectors};

struct PrivateEvents;
#[async_trait]
impl EventSink for PrivateEvents {
    async fn Emit(&self, _: &str, _: Value) -> Result<()> {
        Ok(())
    }
}
impl GovernedModel {
    pub(super) async fn RunSelector(
        &self,
        Request: ModelRequest<'_>,
        Journal: &dyn InferenceJournal,
        Parent: &SamplingReservation,
        Selection: &CandidateSelection,
        Result: &ModelCandidatesResult,
    ) -> Result<()> {
        let Sample = Journal.SelectorSampling(Parent).await?;
        let Authority = Journal.InferenceAuthority()?;
        if Authority.Owner != Sample.Owner
            || Selectors::Frozen(&Request.Context.Snapshot)?.as_ref() != Some(&Sample.Selector)
        {
            return Err(Fault::New(
                "Model.SelectorReservation",
                "Selector snapshot changed",
            ));
        }
        let Context = Selectors::Context(Request.Context)?;
        let mut Input = Selectors::Input(Request.Messages, Result)?;
        Input.Id = format!("selectorInput:{}", Selection.ResultDigest);
        let mut System =
            ArmillaryServerPorts::TextMessage("System", &Sample.Selector.Prompt.Content);
        System.Id = format!("selectorPrompt:{}", Sample.Selector.Prompt.Sha256);
        let Messages = vec![System, Input];
        let Request = ModelRequest {
            Context: &Context,
            Messages: &Messages,
            Tools: &[],
            RemainingTokens: Sample.Tokens,
        };
        let Context = self
            .Select(Request, Journal, &format!("selector:{}", Sample.Id))
            .await?;
        let Request = ModelRequest {
            Context: &Context,
            ..Request
        };
        let (Prepared, Policy) = self.Prepare(Request).await?;
        let Id = format!(
            "selector:{}",
            ArmillaryServerPorts::StableJson::Digest(&json!([Sample.Owner, Sample.Id]))
        );
        let AttemptId = format!("{Id}:1");
        if let Some(Prior) = self.Store.LatestGatewayAttempt(&Id).await? {
            // A received response already commits its cost and decision together.
            // Any other durable attempt needs reconciliation, never an automatic resend.
            let Call = self.Store.GatewayCall(&Id).await?;
            if Call.Spec.Intent.Owner != Authority.Owner
                || Call.Spec.Intent.RequestDigest != Prepared.RequestDigest()
                || Prior.SelectorBudget.as_ref()
                    != Some(&GatewaySelectorBudgetRef {
                        ReservationId: Sample.Id.clone(),
                        ReservedOutputTokens: Sample.Tokens,
                        CandidateAttemptId: Selection.AttemptId.clone(),
                        ResultDigest: Selection.ResultDigest.clone(),
                    })
                || Prior.Decision.Target != *Prepared.Target()
                || Prior.EffectiveRequestDigest.as_deref()
                    != Some(Prepared.EffectiveRequestDigest())
            {
                return Err(Fault::New(
                    "Gateway.ResultConflict",
                    "Selector replay differs from its frozen request",
                ));
            }
            return if self.Store.GatewayResponse(&AttemptId).await?.is_some() {
                Ok(())
            } else {
                Err(Fault::New(
                    "Model.SelectorReconciliation",
                    "Existing selector attempt requires reconciliation before further work",
                ))
            };
        }
        let Measured = self
            .Measure(Request, &Prepared, Policy.clone(), &Authority)
            .await?;
        ArmillaryServerPorts::Context::RequireFit(&Measured)?;
        let Usage = self.Drivers.MeasurementUsage(&Context.Inference())?;
        let Attempt = self
            .Admit(
                &Prepared,
                Policy,
                &Authority,
                Operation {
                    Id: &Id,
                    Purpose: GatewayPurpose::Generate,
                    Execution: Some(ExecutionReservation::Selector {
                        Id: Sample.Id,
                        CandidateAttempt: Selection.AttemptId.clone(),
                        ResultDigest: Selection.ResultDigest.clone(),
                    }),
                    OutputLimit: Measured.ReservedOutputTokens,
                    ContextLimit: Measured.EffectiveContextTokens,
                    MeasurementUsage: &Usage,
                },
            )
            .await?;
        let Grant = Prepared
            .GrantFor(
                Arc::new(self.Store.clone()),
                &Attempt.AttemptId,
                ModelPhase::Generate,
                &Authority,
            )
            .await?;
        Prepared.GenerateResult(Grant, &PrivateEvents).await?;
        Ok(())
    }
}
