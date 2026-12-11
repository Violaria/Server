use super::*;
use ArmillaryCore::Gateway::{GatewayConfigurationStore, Kinds, Selection::ModelKey, Snapshot::*};
use ArmillaryGateway::{ResolveRoute, RouteSelector};

/// Makes `route` the primary model of a Session: the Recipe's mapping for its
/// primary binding is replaced by the chosen Route.
pub(crate) fn ChoosePrimaryRoute(Snapshot: &mut SessionSnapshot, Route: &VersionRef) {
    let Some(Primary) = Snapshot.Recipe.ModelBinding.clone() else {
        return;
    };
    let mut Routes: Vec<_> = Snapshot
        .Recipe
        .ModelRoutes
        .take()
        .into_iter()
        .flatten()
        .collect();
    Routes.retain(|Mapping| Mapping.ModelBinding != Primary);
    Routes.push(GatewayModelRouteBinding {
        ModelBinding: Primary,
        Route: Route.clone(),
    });
    Snapshot.Recipe.ModelRoutes = Some(Routes);
}

/// Model routes a Recipe maps; a Recipe that maps none pins none.
fn RecipeRoutes(Recipe: &AgentRecipe) -> &[GatewayModelRouteBinding] {
    Recipe.ModelRoutes.as_deref().unwrap_or(&[])
}

impl Host {
    /// Resolves a client's model choice, `name` or `name@revision`, against
    /// the Routes the Agent Recipe offers.
    pub(crate) async fn SelectableRoute(
        &self,
        Recipe: &AgentRecipe,
        Model: &str,
    ) -> Result<VersionRef> {
        let Refused = || {
            Fault::New(
                "Session.ModelNotSelectable",
                "The Agent Recipe does not offer this model",
            )
            .Param("Model", Model)
        };
        let Offered = crate::RecipeCatalog::OfferedRoutes(Recipe);
        let (Name, Revision) = match Model.split_once('@') {
            Some((Name, Revision)) => (Name, Some(Revision.parse::<u64>().map_err(|_| Refused())?)),
            None => (Model, None),
        };
        let Named = ResolveRoute(
            &self.Store,
            Some(RouteSelector::Name(Name)),
            "Session",
            None,
        )
        .await
        .map_err(|_| Refused())?
        .Route;
        if !Offered.contains(&Named.Id) {
            return Err(Refused());
        }
        let Route = match Revision {
            Some(Revision) => {
                let Pinned = Version(&Named.Id, Revision);
                ResolveRoute(
                    &self.Store,
                    Some(RouteSelector::Revision(&Pinned)),
                    "Session",
                    None,
                )
                .await
                .map_err(|_| Refused())?
                .Route
            }
            None => Named,
        };
        Ok(Version(&Route.Id, Route.Revision))
    }

    pub(crate) async fn RestoreModelRoutes(
        &self,
        Original: &SessionSnapshot,
        Resolved: &mut SessionSnapshot,
    ) -> Result<()> {
        for Route in Original
            .GatewayRoutes
            .iter()
            .flat_map(|Routes| Routes.values())
        {
            self.Store.ValidateGatewayRouteSnapshot(Route).await?;
        }
        if let Some(Route) = &Original.SummaryRoute {
            self.Store.ValidateGatewayRouteSnapshot(Route).await?;
        }
        Resolved.GatewayRoutes = Original.GatewayRoutes.clone();
        Resolved.SummaryRoute = Original.SummaryRoute.clone();
        Resolved.ModelSelectors = Original.ModelSelectors.clone();
        Ok(())
    }

    pub(crate) async fn PinModelRoutes(&self, Snapshot: &mut SessionSnapshot) -> Result<()> {
        let mut Routes = BTreeMap::new();
        for Mapping in RecipeRoutes(&Snapshot.Recipe) {
            let Route = ResolveRoute(
                &self.Store,
                Some(RouteSelector::Revision(&Mapping.Route)),
                "Session",
                None,
            )
            .await?
            .Route;
            if Routes
                .insert(
                    ModelKey(&Mapping.ModelBinding),
                    self.FreezeRoute(Route).await?,
                )
                .is_some()
            {
                return Err(Fault::New(
                    "Gateway.ModelRoute",
                    "A model binding can have only one route",
                ));
            }
        }
        Snapshot.GatewayRoutes = (!Routes.is_empty()).then_some(Routes);
        Snapshot.SummaryRoute = match Snapshot
            .Recipe
            .Compaction
            .as_ref()
            .and_then(|Policy| Policy.SummaryRoute.clone())
        {
            Some(Reference) => Some(self.FreezeSummaryRoute(&Reference).await?),
            None => None,
        };
        self.ValidateModelRoutes(Snapshot)
    }

    /// The compaction policy's summary Route, frozen and checked: every candidate writes text.
    pub(crate) async fn FreezeSummaryRoute(
        &self,
        Reference: &VersionRef,
    ) -> Result<GatewayRouteSnapshot> {
        let Route = ResolveRoute(
            &self.Store,
            Some(RouteSelector::Revision(Reference)),
            "Session",
            None,
        )
        .await?
        .Route;
        let Frozen = self.FreezeRoute(Route).await?;
        self.CheckSummaryRoute(&Frozen)?;
        Ok(Frozen)
    }
    fn CheckSummaryRoute(&self, Frozen: &GatewayRouteSnapshot) -> Result<()> {
        for Target in &Frozen.Targets {
            let GatewayFrozenTarget::Model(Target) = Target else {
                return Err(Fault::New(
                    "Compaction.SummaryRoute",
                    "A summary Route selects only models",
                ));
            };
            self.Driver
                .ValidateBinding(&Target.Model.Instance, &Target.Model.Binding)?;
            if !Target
                .Model
                .Binding
                .Capabilities
                .iter()
                .any(|Capability| Capability == "Chat")
            {
                return Err(Fault::New(
                    "Compaction.SummaryRoute",
                    "Every candidate of a summary Route writes text",
                )
                .Param("Binding", Target.Model.Binding.Id.as_str()));
            }
        }
        Ok(())
    }
    /// A Route with its policy and every model candidate resolved to the
    /// published revisions they name.
    pub(crate) async fn FreezeRoute(&self, Route: GatewayRoute) -> Result<GatewayRouteSnapshot> {
        // A listed route names its policy and candidates by ID; the snapshot
        // holds the revisions they resolve to.
        let GatewayConfiguration::Routes(GatewayRouteConfig { Value: Route, .. }) = self
            .Store
            .PinnedGateway(GatewayConfiguration::Routes(GatewayRouteConfig {
                Kind: Kinds::Routes.into(),
                Value: Route,
            }))
            .await?
        else {
            return Err(Fault::New(
                "Gateway.Invalid",
                "Expected route configuration",
            ));
        };
        let GatewayConfiguration::Policies(Policy) = self
            .Store
            .GatewayConfiguration(Kinds::Policies, &Route.Policy)
            .await?
        else {
            return Err(Fault::New("Gateway.Invalid", "Expected route policy"));
        };
        let mut Targets = Vec::new();
        for Candidate in &Route.Candidates {
            let GatewayTargetRef::Model(Reference) = &Candidate.Target else {
                return Err(Fault::New(
                    "Gateway.ModelRoute",
                    "Model routes must contain only models",
                ));
            };
            let Binding: ModelBinding = serde_json::from_value(
                // The frozen binding names the instance revision it resolved to.
                self.Store
                    .ResolvedConfig("Bindings", &Reference.Reference)
                    .await?,
            )
            .map_err(|Error| Fault::New("Gateway.Invalid", Error.to_string()))?;
            let Instance: BackendInstance = ArmillaryCore::Configuration::BindingInstance(
                serde_json::from_value(
                    self.Store
                        .StoredConfig("Instances", &Binding.Instance.Id, Binding.Instance.Revision)
                        .await?,
                )
                .map_err(|Error| Fault::New("Gateway.Invalid", Error.to_string()))?,
                Binding.Driver.as_ref(),
            );
            let InstancePolicy = self
                .Store
                .GatewayInstancePolicy(&Binding.Instance)
                .await?
                .ok_or_else(|| {
                    Fault::New(
                        "Gateway.InstanceUnclassified",
                        "Routed instances require an explicit instance policy",
                    )
                })?;
            Targets.push(GatewayFrozenTarget::Model(GatewayFrozenModelTarget {
                Kind: "Model".into(),
                Id: Candidate.Id.clone(),
                DriverDigest: self.Driver.ImplementationDigest(&Instance.Driver)?.into(),
                Model: ResolvedModel { Binding, Instance },
                InstancePolicy,
            }));
        }
        let Snapshot = GatewayRouteSnapshot {
            Route,
            Policy: Policy.Value,
            Targets,
        };
        ValidateSnapshot(&Snapshot)?;
        Ok(Snapshot)
    }

    pub(super) fn ValidateModelRoutes(&self, Snapshot: &SessionSnapshot) -> Result<()> {
        let Summary = Snapshot
            .Recipe
            .Compaction
            .as_ref()
            .and_then(|Policy| Policy.SummaryRoute.as_ref());
        match (Summary, &Snapshot.SummaryRoute) {
            (None, None) => {}
            (Some(Reference), Some(Frozen))
                if Version(&Frozen.Route.Id, Frozen.Route.Revision) == *Reference =>
            {
                ValidateSnapshot(Frozen)?;
                self.CheckSummaryRoute(Frozen)?;
            }
            _ => {
                return Err(Fault::New(
                    "Compaction.SummaryRoute",
                    "Frozen summary Route differs from the recipe revision",
                ));
            }
        }
        let mut Anchors = vec![Version(&Snapshot.Binding.Id, Snapshot.Binding.Revision)];
        for Model in Snapshot
            .ModelBindings
            .iter()
            .flat_map(|ModelBinding| ModelBinding.values())
        {
            Anchors.push(Version(&Model.Binding.Id, Model.Binding.Revision));
        }
        for Definition in Snapshot
            .AgentDefinitions
            .iter()
            .flat_map(|Definitions| Definitions.values())
        {
            Anchors.push(Version(
                &Definition.Model.Binding.Id,
                Definition.Model.Binding.Revision,
            ));
        }
        let Mappings = RecipeRoutes(&Snapshot.Recipe);
        for Anchor in &Anchors {
            if !Mappings
                .iter()
                .any(|Mapping| Mapping.ModelBinding == *Anchor)
            {
                return Err(Fault::New(
                    "Gateway.ModelRoute",
                    "Select a configured route for every recipe, agent and workflow model",
                )
                .Param("Binding", Anchor.Id.as_str()));
            }
        }
        for Source in ArmillaryCore::ModelResults::Selectors::Sources(Snapshot)?.values() {
            if let Some(ModelCandidateSelection::Model(Selector)) = Source
                .Recipe
                .as_ref()
                .and_then(|R| R.CandidateSelection.as_ref())
            {
                Anchors.push(Selector.Binding.clone());
            }
        }
        if Snapshot
            .GatewayRoutes
            .as_ref()
            .map_or(0, |Routes| Routes.len())
            != Mappings.len()
        {
            return Err(Fault::New(
                "Gateway.ModelRoute",
                "Frozen routes do not match the recipe",
            ));
        }
        let mut Seen = std::collections::BTreeSet::new();
        for Mapping in Mappings {
            let Key = ModelKey(&Mapping.ModelBinding);
            if !Anchors.contains(&Mapping.ModelBinding) || !Seen.insert(Key.clone()) {
                return Err(Fault::New(
                    "Gateway.ModelRoute",
                    "Route anchor must uniquely name a model in this Session",
                ));
            }
            let Frozen = Snapshot
                .GatewayRoutes
                .as_ref()
                .and_then(|Routes| Routes.get(&Key))
                .ok_or_else(|| Fault::New("Gateway.ModelRoute", "Frozen model route is missing"))?;
            ValidateSnapshot(Frozen)?;
            if Version(&Frozen.Route.Id, Frozen.Route.Revision) != Mapping.Route {
                return Err(Fault::New(
                    "Gateway.ModelRoute",
                    "Frozen route differs from the recipe revision",
                ));
            }
            for Target in &Frozen.Targets {
                let GatewayFrozenTarget::Model(Target) = Target else {
                    return Err(Fault::New(
                        "Gateway.ModelRoute",
                        "Session route contains a non-model target",
                    ));
                };
                self.Driver
                    .ValidateBinding(&Target.Model.Instance, &Target.Model.Binding)?;
                if !Target
                    .Model
                    .Binding
                    .Capabilities
                    .iter()
                    .any(|Capability| Capability == "Chat")
                    || self
                        .Driver
                        .ImplementationDigest(&Target.Model.Instance.Driver)?
                        != Target.DriverDigest
                {
                    return Err(Fault::New(
                        "Gateway.ModelRoute",
                        "Candidate capability or driver implementation changed",
                    ));
                }
                // Automatic/main compaction belongs to Deferent. Auxiliary and
                // delegated loops keep their own budgets, not this window policy.
                if Mapping.ModelBinding == Anchors[0] {
                    let mut Candidate = Snapshot.clone();
                    Candidate.Binding = Target.Model.Binding.clone();
                    Candidate.Instance = Target.Model.Instance.clone();
                    ArmillaryCore::Compaction::ValidatePolicy(&Candidate)?;
                }
            }
        }
        Ok(())
    }
}
