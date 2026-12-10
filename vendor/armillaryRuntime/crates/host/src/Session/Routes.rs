use super::*;
use ArmillaryCore::Gateway::{GatewayConfigurationStore, Kinds, Selection::modelKey, Snapshot::*};
use ArmillaryGateway::{RouteSelector, resolveRoute};

/// Makes `route` the primary model of a Session: the Recipe's mapping for its
/// primary binding is replaced by the chosen Route.
pub(crate) fn choosePrimaryRoute(snapshot: &mut SessionSnapshot, route: &VersionRef) {
    let Some(primary) = snapshot.recipe.modelBinding.clone() else {
        return;
    };
    let mut routes: Vec<_> = snapshot
        .recipe
        .modelRoutes
        .take()
        .into_iter()
        .flatten()
        .collect();
    routes.retain(|mapping| mapping.modelBinding != primary);
    routes.push(GatewayModelRouteBinding {
        modelBinding: primary,
        route: route.clone(),
    });
    snapshot.recipe.modelRoutes = Some(routes);
}

/// Model routes a Recipe maps; a Recipe that maps none pins none.
fn recipeRoutes(recipe: &AgentRecipe) -> &[GatewayModelRouteBinding] {
    recipe.modelRoutes.as_deref().unwrap_or(&[])
}

impl Host {
    /// Resolves a client's model choice, `name` or `name@revision`, against
    /// the Routes the Agent Recipe offers.
    pub(crate) async fn selectableRoute(
        &self,
        recipe: &AgentRecipe,
        model: &str,
    ) -> Result<VersionRef> {
        let refused = || {
            Fault::new(
                "session.modelNotSelectable",
                "The Agent Recipe does not offer this model",
            )
            .param("model", model)
        };
        let offered = crate::RecipeCatalog::offeredRoutes(recipe);
        let (name, revision) = match model.split_once('@') {
            Some((name, revision)) => (name, Some(revision.parse::<u64>().map_err(|_| refused())?)),
            None => (model, None),
        };
        let named = resolveRoute(
            &self.store,
            Some(RouteSelector::Name(name)),
            "session",
            None,
        )
        .await
        .map_err(|_| refused())?
        .route;
        if !offered.contains(&named.id) {
            return Err(refused());
        }
        let route = match revision {
            Some(revision) => {
                let pinned = version(&named.id, revision);
                resolveRoute(
                    &self.store,
                    Some(RouteSelector::Revision(&pinned)),
                    "session",
                    None,
                )
                .await
                .map_err(|_| refused())?
                .route
            }
            None => named,
        };
        Ok(version(&route.id, route.revision))
    }

    pub(crate) async fn restoreModelRoutes(
        &self,
        original: &SessionSnapshot,
        resolved: &mut SessionSnapshot,
    ) -> Result<()> {
        for route in original
            .gatewayRoutes
            .iter()
            .flat_map(|routes| routes.values())
        {
            self.store.validateGatewayRouteSnapshot(route).await?;
        }
        if let Some(route) = &original.summaryRoute {
            self.store.validateGatewayRouteSnapshot(route).await?;
        }
        resolved.gatewayRoutes = original.gatewayRoutes.clone();
        resolved.summaryRoute = original.summaryRoute.clone();
        resolved.modelSelectors = original.modelSelectors.clone();
        Ok(())
    }

    pub(crate) async fn pinModelRoutes(&self, snapshot: &mut SessionSnapshot) -> Result<()> {
        let mut routes = BTreeMap::new();
        for mapping in recipeRoutes(&snapshot.recipe) {
            let route = resolveRoute(
                &self.store,
                Some(RouteSelector::Revision(&mapping.route)),
                "session",
                None,
            )
            .await?
            .route;
            if routes
                .insert(
                    modelKey(&mapping.modelBinding),
                    self.freezeRoute(route).await?,
                )
                .is_some()
            {
                return Err(Fault::new(
                    "gateway.modelRoute",
                    "A model binding can have only one route",
                ));
            }
        }
        snapshot.gatewayRoutes = (!routes.is_empty()).then_some(routes);
        snapshot.summaryRoute = match snapshot
            .recipe
            .compaction
            .as_ref()
            .and_then(|policy| policy.summaryRoute.clone())
        {
            Some(reference) => Some(self.freezeSummaryRoute(&reference).await?),
            None => None,
        };
        self.validateModelRoutes(snapshot)
    }

    /// The compaction policy's summary Route, frozen and checked: every candidate writes text.
    pub(crate) async fn freezeSummaryRoute(
        &self,
        reference: &VersionRef,
    ) -> Result<GatewayRouteSnapshot> {
        let route = resolveRoute(
            &self.store,
            Some(RouteSelector::Revision(reference)),
            "session",
            None,
        )
        .await?
        .route;
        let frozen = self.freezeRoute(route).await?;
        self.checkSummaryRoute(&frozen)?;
        Ok(frozen)
    }
    fn checkSummaryRoute(&self, frozen: &GatewayRouteSnapshot) -> Result<()> {
        for target in &frozen.targets {
            let GatewayFrozenTarget::Model(target) = target else {
                return Err(Fault::new(
                    "compaction.summaryRoute",
                    "A summary Route selects only models",
                ));
            };
            self.driver
                .validateBinding(&target.model.instance, &target.model.binding)?;
            if !target
                .model
                .binding
                .capabilities
                .iter()
                .any(|capability| capability == "chat")
            {
                return Err(Fault::new(
                    "compaction.summaryRoute",
                    "Every candidate of a summary Route writes text",
                )
                .param("binding", target.model.binding.id.as_str()));
            }
        }
        Ok(())
    }
    /// A Route with its policy and every model candidate resolved to the
    /// published revisions they name.
    pub(crate) async fn freezeRoute(&self, route: GatewayRoute) -> Result<GatewayRouteSnapshot> {
        let GatewayConfiguration::Policies(policy) = self
            .store
            .gatewayConfiguration(Kinds::POLICIES, &route.policy)
            .await?
        else {
            return Err(Fault::new("gateway.invalid", "Expected route policy"));
        };
        let mut targets = Vec::new();
        for candidate in &route.candidates {
            let GatewayTargetRef::Model(reference) = &candidate.target else {
                return Err(Fault::new(
                    "gateway.modelRoute",
                    "Model routes must contain only models",
                ));
            };
            let binding: ModelBinding = serde_json::from_value(
                self.store
                    .config(
                        "bindings",
                        &reference.reference.id,
                        reference.reference.revision,
                    )
                    .await?,
            )
            .map_err(|error| Fault::new("gateway.invalid", error.to_string()))?;
            let instance: BackendInstance = ArmillaryCore::Configuration::bindingInstance(
                serde_json::from_value(
                    self.store
                        .storedConfig("instances", &binding.instance.id, binding.instance.revision)
                        .await?,
                )
                .map_err(|error| Fault::new("gateway.invalid", error.to_string()))?,
                binding.driver.as_ref(),
            );
            let instancePolicy = self
                .store
                .gatewayInstancePolicy(&binding.instance)
                .await?
                .ok_or_else(|| {
                    Fault::new(
                        "gateway.instanceUnclassified",
                        "Routed instances require an explicit instance policy",
                    )
                })?;
            targets.push(GatewayFrozenTarget::Model(GatewayFrozenModelTarget {
                kind: "model".into(),
                id: candidate.id.clone(),
                driverDigest: self.driver.implementationDigest(&instance.driver)?.into(),
                model: ResolvedModel { binding, instance },
                instancePolicy,
            }));
        }
        let snapshot = GatewayRouteSnapshot {
            route,
            policy: policy.value,
            targets,
        };
        validateSnapshot(&snapshot)?;
        Ok(snapshot)
    }

    pub(super) fn validateModelRoutes(&self, snapshot: &SessionSnapshot) -> Result<()> {
        let summary = snapshot
            .recipe
            .compaction
            .as_ref()
            .and_then(|policy| policy.summaryRoute.as_ref());
        match (summary, &snapshot.summaryRoute) {
            (None, None) => {}
            (Some(reference), Some(frozen))
                if version(&frozen.route.id, frozen.route.revision) == *reference =>
            {
                validateSnapshot(frozen)?;
                self.checkSummaryRoute(frozen)?;
            }
            _ => {
                return Err(Fault::new(
                    "compaction.summaryRoute",
                    "Frozen summary Route differs from the recipe revision",
                ));
            }
        }
        let mut anchors = vec![version(&snapshot.binding.id, snapshot.binding.revision)];
        for model in snapshot
            .modelBindings
            .iter()
            .flat_map(|modelBinding| modelBinding.values())
        {
            anchors.push(version(&model.binding.id, model.binding.revision));
        }
        for definition in snapshot
            .agentDefinitions
            .iter()
            .flat_map(|definitions| definitions.values())
        {
            anchors.push(version(
                &definition.model.binding.id,
                definition.model.binding.revision,
            ));
        }
        let mappings = recipeRoutes(&snapshot.recipe);
        for anchor in &anchors {
            if !mappings
                .iter()
                .any(|mapping| mapping.modelBinding == *anchor)
            {
                return Err(Fault::new(
                    "gateway.modelRoute",
                    "Select a configured route for every recipe, agent and workflow model",
                )
                .param("binding", anchor.id.as_str()));
            }
        }
        for source in ArmillaryCore::ModelResults::Selectors::sources(snapshot)?.values() {
            if let Some(ModelCandidateSelection::Model(selector)) = source
                .recipe
                .as_ref()
                .and_then(|r| r.candidateSelection.as_ref())
            {
                anchors.push(selector.binding.clone());
            }
        }
        if snapshot
            .gatewayRoutes
            .as_ref()
            .map_or(0, |routes| routes.len())
            != mappings.len()
        {
            return Err(Fault::new(
                "gateway.modelRoute",
                "Frozen routes do not match the recipe",
            ));
        }
        let mut seen = std::collections::BTreeSet::new();
        for mapping in mappings {
            let key = modelKey(&mapping.modelBinding);
            if !anchors.contains(&mapping.modelBinding) || !seen.insert(key.clone()) {
                return Err(Fault::new(
                    "gateway.modelRoute",
                    "Route anchor must uniquely name a model in this Session",
                ));
            }
            let frozen = snapshot
                .gatewayRoutes
                .as_ref()
                .and_then(|routes| routes.get(&key))
                .ok_or_else(|| Fault::new("gateway.modelRoute", "Frozen model route is missing"))?;
            validateSnapshot(frozen)?;
            if version(&frozen.route.id, frozen.route.revision) != mapping.route {
                return Err(Fault::new(
                    "gateway.modelRoute",
                    "Frozen route differs from the recipe revision",
                ));
            }
            for target in &frozen.targets {
                let GatewayFrozenTarget::Model(target) = target else {
                    return Err(Fault::new(
                        "gateway.modelRoute",
                        "Session route contains a non-model target",
                    ));
                };
                self.driver
                    .validateBinding(&target.model.instance, &target.model.binding)?;
                if !target
                    .model
                    .binding
                    .capabilities
                    .iter()
                    .any(|capability| capability == "chat")
                    || self
                        .driver
                        .implementationDigest(&target.model.instance.driver)?
                        != target.driverDigest
                {
                    return Err(Fault::new(
                        "gateway.modelRoute",
                        "Candidate capability or driver implementation changed",
                    ));
                }
                // Automatic/main compaction belongs to Deferent. Auxiliary and
                // delegated loops keep their own budgets, not this window policy.
                if mapping.modelBinding == anchors[0] {
                    let mut candidate = snapshot.clone();
                    candidate.binding = target.model.binding.clone();
                    candidate.instance = target.model.instance.clone();
                    ArmillaryCore::Compaction::validatePolicy(&candidate)?;
                }
            }
        }
        Ok(())
    }
}
