//! A client's model call through the same gateway path as a Session turn:
//! admit the chosen candidate, measure the exact request, then generate under
//! a dispatch grant owned by the call.
use super::*;
use ArmillaryServerPorts::CallContext;

/// The response of one call and the attempt that produced it.
pub(crate) struct CallOutcome {
    pub Output: ModelOutput,
    pub Attempt: GatewayAttempt,
}

impl GovernedModel {
    /// Generates `input`, whose owner is `call`.
    pub(crate) async fn GenerateCall(
        &self,
        Call: &CallContext,
        Target: &GatewayFrozenModelTarget,
        Policy: &GatewayPolicy,
        Requirements: &GatewayNativeRequirements,
        Input: ModelInput<'_>,
        Events: &dyn EventSink,
    ) -> Result<CallOutcome> {
        let Prepared =
            PreparedModel::Admit(self.Drivers.clone(), Target, Policy, Requirements, Input)?;
        let InstancePolicy = Some(VersionRef {
            Id: Target.InstancePolicy.Id.clone(),
            Revision: Target.InstancePolicy.Revision,
        });
        let Authority = DispatchAuthority {
            Owner: GatewayCallOwner::Client(GatewayClientOwner {
                Kind: "Client".into(),
                PrincipalId: Call.PrincipalId.clone(),
                CallId: Call.CallId.clone(),
            }),
            Fence: None,
        };
        let Usage = self.Drivers.MeasurementUsage(&Call.Inference())?;
        let MeasureId = format!("measure:{}", Call.CallId);
        let Attempt = self
            .Admit(
                &Prepared,
                InstancePolicy.clone(),
                &Authority,
                Operation {
                    Id: &MeasureId,
                    Purpose: GatewayPurpose::Measure,
                    Execution: None,
                    OutputLimit: 0,
                    ContextLimit: Target.Model.Binding.ContextTokens,
                    MeasurementUsage: &Usage,
                },
            )
            .await?;
        let Grant = Prepared
            .GrantFor(
                Arc::new(self.Store.clone()),
                &Attempt.AttemptId,
                ModelPhase::Measure,
                &Authority,
            )
            .await?;
        let Measured = Prepared.Measure(Grant).await?;
        ArmillaryServerPorts::Context::RequireFit(&Measured)?;
        let GenerateId = format!("generate:{}", Call.CallId);
        let Attempt = self
            .Admit(
                &Prepared,
                InstancePolicy,
                &Authority,
                Operation {
                    Id: &GenerateId,
                    Purpose: GatewayPurpose::Generate,
                    Execution: None,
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
        let Output = Prepared
            .GenerateResult(Grant, Events)
            .await?
            .IntoMessage()?;
        let Attempt = self.Store.GatewayAttempt(&Attempt.AttemptId).await?;
        Ok(CallOutcome { Output, Attempt })
    }
}
