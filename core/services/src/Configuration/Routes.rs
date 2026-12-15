use super::*;
use ArmillaryGateway::{ResolveRoute, RouteSelector};
use ArmillaryServerPorts::Gateway::{
    GatewayConfigurationStore, Kinds, Selection::ModelKey, Snapshot::*,
};

/// Makes `route` the primary model of a Session: the Recipe's mapping for its
/// primary binding is replaced by the chosen Route. The Session freezes the
/// chosen revision of the Route, which `PinModelRoutes` receives.
pub(crate) fn ChoosePrimaryRoute(Snapshot: &mut SessionSnapshot, Route: &VersionRef) {
    let Primary = ConfigRef {
        Id: Snapshot.Binding.Id.clone(),
    };
    Snapshot.Recipe.ModelRoute = ConfigRef {
        Id: Route.Id.clone(),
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
        Route: ConfigRef {
            Id: Route.Id.clone(),
        },
    });
    Snapshot.Recipe.ModelRoutes = Some(Routes);
}

/// Model routes a Recipe maps; a Recipe that maps none pins none.
fn RecipeRoutes(Recipe: &AgentRecipe) -> &[GatewayModelRouteBinding] {
    Recipe.ModelRoutes.as_ref().map_or(&[][..], Vec::as_slice)
}

/// The model bindings a Session embeds, at their frozen revisions: the
/// primary binding first, then its workflow and Agent models.
fn EmbeddedBindings(Snapshot: &SessionSnapshot) -> Vec<VersionRef> {
    let mut Bindings = vec![Version(&Snapshot.Binding.Id, Snapshot.Binding.Revision)];
    for Model in Snapshot
        .ModelBindings
        .iter()
        .flat_map(|ModelBinding| ModelBinding.values())
    {
        Bindings.push(Version(&Model.Binding.Id, Model.Binding.Revision));
    }
    for Definition in Snapshot
        .AgentDefinitions
        .iter()
        .flat_map(|Definitions| Definitions.values())
    {
        Bindings.push(Version(
            &Definition.Model.Binding.Id,
            Definition.Model.Binding.Revision,
        ));
    }
    Bindings
}

/// The frozen revision of the binding `Reference` names among `Bindings`.
fn Anchored<'a>(Bindings: &'a [VersionRef], Reference: &ConfigRef) -> Result<&'a VersionRef> {
    Bindings
        .iter()
        .find(|Binding| Binding.Id == Reference.Id)
        .ok_or_else(|| {
            Fault::New(
                "Gateway.ModelRoute",
                "Route anchor must uniquely name a model in this Session",
            )
            .Param("Binding", Reference.Id.as_str())
        })
}

impl ConfigurationService {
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

    /// Freezes the Route of every model the Recipe maps. `Chosen` is the
    /// exact Route revision a client chose for the primary model.
    pub(crate) async fn PinModelRoutes(
        &self,
        Snapshot: &mut SessionSnapshot,
        Chosen: Option<&VersionRef>,
    ) -> Result<()> {
        let mut Routes = BTreeMap::new();
        let Bindings = EmbeddedBindings(Snapshot);
        for Mapping in RecipeRoutes(&Snapshot.Recipe) {
            let Selector = match Chosen {
                Some(Chosen) if Chosen.Id == Mapping.Route.Id => RouteSelector::Revision(Chosen),
                _ => RouteSelector::Reference(&Mapping.Route),
            };
            let Route = ResolveRoute(&self.Store, Some(Selector), "Session", None)
                .await?
                .Route;
            let Key = match Anchored(&Bindings, &Mapping.ModelBinding) {
                Ok(Binding) => ModelKey(Binding),
                // A selector model is frozen with its selector.
                Err(_) => ModelKey(&self.Store.Exact("Bindings", &Mapping.ModelBinding).await?),
            };
            if Routes.insert(Key, self.FreezeRoute(Route).await?).is_some() {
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
        // `ValidateSnapshot` checks the routes once the model selectors are frozen too.
        Ok(())
    }

    /// The compaction policy's summary Route, frozen and checked: every candidate writes text.
    pub(crate) async fn FreezeSummaryRoute(
        &self,
        Reference: &ConfigRef,
    ) -> Result<GatewayRouteSnapshot> {
        let Route = ResolveRoute(
            &self.Store,
            Some(RouteSelector::Reference(Reference)),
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
        // A route names its policy and candidates by ID; the snapshot embeds
        // the revisions they resolve to.
        let GatewayConfiguration::Policies(Policy) = self
            .Store
            .ResolvedGatewayConfiguration(Kinds::Policies, &Route.Policy)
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
                self.Store
                    .ResolvedConfig("Bindings", &Reference.Reference)
                    .await?,
            )
            .map_err(|Error| Fault::New("Gateway.Invalid", Error.to_string()))?;
            let Instance: BackendInstance = ArmillaryServerPorts::Configuration::BindingInstance(
                serde_json::from_value(
                    self.Store
                        .ResolvedConfig("Instances", &Binding.Instance)
                        .await?,
                )
                .map_err(|Error| Fault::New("Gateway.Invalid", Error.to_string()))?,
                None,
            );
            let InstancePolicy = self
                .Store
                .GatewayInstancePolicy(&Binding.Instance.Id)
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
            (Some(Reference), Some(Frozen)) if Frozen.Route.Id == Reference.Id => {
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
        let mut Anchors = EmbeddedBindings(Snapshot);
        let Mappings = RecipeRoutes(&Snapshot.Recipe);
        for Anchor in &Anchors {
            if !Mappings
                .iter()
                .any(|Mapping| Mapping.ModelBinding.Id == Anchor.Id)
            {
                return Err(Fault::New(
                    "Gateway.ModelRoute",
                    "Select a configured route for every recipe, agent and workflow model",
                )
                .Param("Binding", Anchor.Id.as_str()));
            }
        }
        for Source in ArmillaryServerPorts::ModelResults::Selectors::Sources(Snapshot)?.values() {
            if let Some(ModelCandidateSelection::Model(Selector)) = Source
                .Recipe
                .as_ref()
                .and_then(|R| R.CandidateSelection.as_ref())
                && let Some(Frozen) = Snapshot
                    .ModelSelectors
                    .iter()
                    .flat_map(|Selectors| Selectors.values())
                    .find(|Frozen| Frozen.Model.Binding.Id == Selector.Binding.Id)
            {
                Anchors.push(Version(
                    &Frozen.Model.Binding.Id,
                    Frozen.Model.Binding.Revision,
                ));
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
            let Key = ModelKey(Anchored(&Anchors, &Mapping.ModelBinding)?);
            if !Seen.insert(Key.clone()) {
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
            if Frozen.Route.Id != Mapping.Route.Id {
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
                if Mapping.ModelBinding.Id == Anchors[0].Id {
                    let mut Candidate = Snapshot.clone();
                    Candidate.Binding = Target.Model.Binding.clone();
                    Candidate.Instance = Target.Model.Instance.clone();
                    ArmillaryServerPorts::Compaction::ValidatePolicy(&Candidate)?;
                }
            }
        }
        Ok(())
    }
}
