use super::*;
use ArmillaryCore::Gateway::{Selection::*, Snapshot::*};
use ArmillaryGateway::{DecisionContext, RouteAdmission::admitModelRoute, selectTarget};

impl GovernedModel {
    pub(super) async fn select(
        &self,
        request: ModelRequest<'_>,
        journal: &dyn Journal,
        slot: &str,
    ) -> Result<SessionContext> {
        let context = request.context;
        let route = routeFor(&context.snapshot).ok_or_else(|| {
            Fault::new("gateway.modelRoute", "This model has no configured route")
        })?;
        let authority = journal.inferenceAuthority()?;
        let anchor = version(
            &context.snapshot.binding.id,
            context.snapshot.binding.revision,
        );
        let id = format!(
            "selection:{}",
            ArmillaryCore::StableJson::digest(&json!([authority.owner, slot, anchor]))
        );
        let prior = match self.store.modelSelection(&id).await {
            Ok(value) => Some(value),
            Err(error) if error.code == "gateway.selectionMissing" => None,
            Err(error) => return Err(error),
        };
        // Transcript projection and compaction can change between recovery points.
        // The immutable identity is the execution slot and its frozen configuration.
        let intent = SelectionIntent {
            id: id.clone(),
            owner: authority.owner.clone(),
            slot: slot.into(),
            requestDigest: ArmillaryCore::StableJson::digest(&json!([
                anchor,
                route,
                context.modelControls
            ])),
            route: route.clone(),
            createdAtUnixMs: prior
                .as_ref()
                .map_or_else(now, |value| value.intent.createdAtUnixMs),
        };
        let mut selected = self.store.acceptModelSelection(&intent, &authority).await?;
        if selected.choice.is_none() {
            let mut pool = admitModelRoute(
                self.drivers.clone(),
                route,
                ModelInput {
                    owner: ArmillaryCore::InferenceOwner::Session(context),
                    messages: request.messages,
                    tools: request.tools,
                    remaining: request.remainingTokens,
                },
            )?;
            let timestamp = now();
            self.screenCandidates(route, &mut pool.admissions, timestamp)
                .await?;
            let decision = selectTarget(
                route,
                &pool.admissions,
                DecisionContext {
                    callId: &id,
                    attemptId: &id,
                    consumer: "modelSelection",
                    ordinal: selected.ordinal,
                    nowUnixMs: timestamp,
                },
            )?;
            selected = self
                .store
                .freezeModelSelection(
                    &id,
                    &ModelChoice {
                        target: decision.target,
                        candidates: decision.candidates,
                        decidedAtUnixMs: timestamp,
                    },
                    &authority,
                )
                .await?;
        }
        let choice = selected.choice.as_ref().expect("frozen choice");
        let target = route
            .targets
            .iter()
            .find(|target| targetIdentity(target) == choice.target)
            .ok_or_else(|| {
                Fault::new(
                    "gateway.selectionTarget",
                    "Selected model is outside the frozen route",
                )
            })?;
        let GatewayFrozenTarget::Model(target) = target else {
            return Err(Fault::new(
                "gateway.selectionTarget",
                "Session route must select a model",
            ));
        };
        let mut result = context.clone();
        result.snapshot.binding = target.model.binding.clone();
        result.snapshot.instance = target.model.instance.clone();
        result.gatewaySelection = Some(Arc::new(selected));
        // Recovery checks only the accepted target; native continuation is never
        // silently stripped or transferred to another provider.
        self.prepare(ModelRequest {
            context: &result,
            ..request
        })
        .await?;
        Ok(result)
    }

    /// Refuses admitted candidates whose instance policy is disabled, or whose
    /// instance is cooling down or behind an open circuit.
    pub(crate) async fn screenCandidates(
        &self,
        route: &GatewayRouteSnapshot,
        admissions: &mut [ArmillaryGateway::CandidateAdmission],
        timestamp: u64,
    ) -> Result<()> {
        for candidate in admissions.iter_mut() {
            if candidate.rejection.is_some() {
                continue;
            }
            let target = route
                .targets
                .iter()
                .find(|target| targetId(target) == candidate.id)
                .expect("closed pool");
            let instance = targetIdentity(target).instance;
            if self
                .store
                .gatewayInstancePolicy(&instance)
                .await?
                .is_some_and(|policy| !policy.enabled)
            {
                candidate.rejection = Some(GatewayRejection::Disabled);
                continue;
            }
            let health = self.store.gatewayHealth(&instance, timestamp).await?;
            if health
                .cooldownUntilMs
                .is_some_and(|until| until > timestamp)
            {
                candidate.rejection = Some(GatewayRejection::Cooldown);
            } else if health.circuitEnabled
                && (health.state.trial.is_some()
                    || health
                        .state
                        .openUntilMs
                        .is_some_and(|until| until > timestamp))
            {
                candidate.rejection = Some(GatewayRejection::Circuit);
            }
        }
        Ok(())
    }
}
