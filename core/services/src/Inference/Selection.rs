use super::*;
use ArmillaryGateway::{DecisionContext, RouteAdmission::AdmitModelRoute, SelectTarget};
use ArmillaryServerPorts::Gateway::{Selection::*, Snapshot::*};

impl GovernedModel {
    pub(super) async fn Select(
        &self,
        Request: ModelRequest<'_>,
        Journal: &dyn InferenceJournal,
        Slot: &str,
    ) -> Result<SessionContext> {
        let Context = Request.Context;
        let Route = RouteFor(&Context.Snapshot).ok_or_else(|| {
            Fault::New("Gateway.ModelRoute", "This model has no configured route")
        })?;
        let Authority = Journal.InferenceAuthority()?;
        let Anchor = Version(
            &Context.Snapshot.Binding.Id,
            Context.Snapshot.Binding.Revision,
        );
        let Id = format!(
            "selection:{}",
            ArmillaryServerPorts::StableJson::Digest(&json!([Authority.Owner, Slot, Anchor]))
        );
        let Prior = match self.Store.ModelSelection(&Id).await {
            Ok(Value) => Some(Value),
            Err(Error) if Error.Code == "Gateway.SelectionMissing" => None,
            Err(Error) => return Err(Error),
        };
        // Transcript projection and compaction can change between recovery points.
        // The immutable identity is the execution slot and its frozen configuration.
        let Intent = SelectionIntent {
            Id: Id.clone(),
            Owner: Authority.Owner.clone(),
            Slot: Slot.into(),
            RequestDigest: ArmillaryServerPorts::StableJson::Digest(&json!([
                Anchor,
                Route,
                Context.ModelControls
            ])),
            Route: Route.clone(),
            CreatedAtUnixMs: Prior
                .as_ref()
                .map_or_else(Now, |Value| Value.Intent.CreatedAtUnixMs),
        };
        let mut Selected = self.Store.AcceptModelSelection(&Intent, &Authority).await?;
        if Selected.Choice.is_none() {
            let mut Pool = AdmitModelRoute(
                self.Drivers.clone(),
                Route,
                ModelInput {
                    Owner: ArmillaryServerPorts::InferenceOwner::Session(Context),
                    Messages: Request.Messages,
                    Tools: Request.Tools,
                    Remaining: Request.RemainingTokens,
                },
            )?;
            let Timestamp = Now();
            self.ScreenCandidates(Route, &mut Pool.Admissions, Timestamp)
                .await?;
            let Decision = SelectTarget(
                Route,
                &Pool.Admissions,
                DecisionContext {
                    CallId: &Id,
                    AttemptId: &Id,
                    Consumer: "ModelSelection",
                    Ordinal: Selected.Ordinal,
                    NowUnixMs: Timestamp,
                },
            )?;
            Selected = self
                .Store
                .FreezeModelSelection(
                    &Id,
                    &ModelChoice {
                        Target: Decision.Target,
                        Candidates: Decision.Candidates,
                        DecidedAtUnixMs: Timestamp,
                    },
                    &Authority,
                )
                .await?;
        }
        let Choice = Selected.Choice.as_ref().expect("frozen choice");
        let Target = Route
            .Targets
            .iter()
            .find(|Target| TargetIdentity(Target) == Choice.Target)
            .ok_or_else(|| {
                Fault::New(
                    "Gateway.SelectionTarget",
                    "Selected model is outside the frozen route",
                )
            })?;
        let GatewayFrozenTarget::Model(Target) = Target else {
            return Err(Fault::New(
                "Gateway.SelectionTarget",
                "Session route must select a model",
            ));
        };
        let mut Result = Context.clone();
        Result.Snapshot.Binding = Target.Model.Binding.clone();
        Result.Snapshot.Instance = Target.Model.Instance.clone();
        Result.GatewaySelection = Some(Arc::new(Selected));
        // Recovery checks only the accepted target; native continuation is never
        // silently stripped or transferred to another provider.
        self.Prepare(ModelRequest {
            Context: &Result,
            ..Request
        })
        .await?;
        Ok(Result)
    }

    /// Refuses admitted candidates whose instance policy is disabled, or whose
    /// instance is cooling down or behind an open circuit.
    pub(crate) async fn ScreenCandidates(
        &self,
        Route: &GatewayRouteSnapshot,
        Admissions: &mut [ArmillaryGateway::CandidateAdmission],
        Timestamp: u64,
    ) -> Result<()> {
        for Candidate in Admissions.iter_mut() {
            if Candidate.Rejection.is_some() {
                continue;
            }
            let Target = Route
                .Targets
                .iter()
                .find(|Target| TargetId(Target) == Candidate.Id)
                .expect("closed pool");
            let Instance = TargetIdentity(Target).Instance;
            if self
                .Store
                .GatewayInstancePolicy(&Instance.Id)
                .await?
                .is_some_and(|Policy| !Policy.Enabled)
            {
                Candidate.Rejection = Some(GatewayRejection::Disabled);
                continue;
            }
            let Health = self.Store.GatewayHealth(&Instance, Timestamp).await?;
            if Health
                .CooldownUntilMs
                .is_some_and(|Until| Until > Timestamp)
            {
                Candidate.Rejection = Some(GatewayRejection::Cooldown);
            } else if Health.CircuitEnabled
                && (Health.State.Trial.is_some()
                    || Health
                        .State
                        .OpenUntilMs
                        .is_some_and(|Until| Until > Timestamp))
            {
                Candidate.Rejection = Some(GatewayRejection::Circuit);
            }
        }
        Ok(())
    }
}
