//! Publication validates configuration data without inference or resource allocation.
use crate::*;
fn publishedModelRoute<'a>(
    route: &'a Option<VersionRef>,
    binding: &Option<VersionRef>,
) -> Result<&'a VersionRef> {
    match (route, binding) {
        (Some(route), None) => Ok(route),
        _ => Err(Fault::new(
            "gateway.modelRoute",
            "Select a configured model route",
        )),
    }
}

fn chatRoute(route: &GatewayRoute) -> Result<()> {
    if !route.requirements.capabilities.iter().any(|c| c == "chat")
        || !route
            .candidates
            .iter()
            .all(|c| matches!(c.target, GatewayTargetRef::Model(_)))
    {
        return Err(Fault::new(
            "binding.capability",
            "The selected route must serve chat models",
        )
        .param("route", route.id.as_str()));
    }
    Ok(())
}

impl Host {
    async fn requireChatRoute(&self, reference: &VersionRef) -> Result<()> {
        let route = ArmillaryGateway::resolveRoute(
            &self.store,
            Some(ArmillaryGateway::RouteSelector::Revision(reference)),
            "session",
            None,
        )
        .await?
        .route;
        chatRoute(&route)
    }
    async fn validateRecipeBody(&self, body: &Value) -> Result<()> {
        let recipe: AgentRecipe = decode(body)?;
        let route = publishedModelRoute(&recipe.modelRoute, &recipe.modelBinding)?;
        self.requireChatRoute(route).await?;
        for mapping in recipe.modelRoutes.iter().flatten() {
            self.requireChatRoute(&mapping.route).await?;
        }
        for (alias, binding) in recipe.modelBindings.iter().flatten() {
            if !recipe
                .modelRoutes
                .iter()
                .flatten()
                .any(|mapping| &mapping.modelBinding == binding)
            {
                return Err(Fault::new(
                    "gateway.modelRoute",
                    "A workflow model alias requires a configured route",
                )
                .param("alias", alias.as_str()));
            }
        }
        if let Some(route) = recipe
            .compaction
            .as_ref()
            .and_then(|policy| policy.summaryRoute.as_ref())
        {
            self.freezeSummaryRoute(route).await?;
        }
        if let Some(binding) = &recipe.research {
            let mut resolved = self.store.resolveResearch(binding).await?;
            self.research.pinBinding(binding, &mut resolved)?;
        }
        self.validateModelSelection(&recipe).await
    }
    pub(crate) async fn validateConfiguration(&self, kind: &str, body: &Value) -> Result<()> {
        let wire = ArmillaryCore::Configuration::wireType(kind)?;
        ArmillaryProtocol::ValidateDocument(wire, body)
            .map_err(|error| Fault::new("config.invalid", error))?;
        match kind {
            "researchScopes" => self.research.validateScope(&decode(body)?)?,
            "searchInstances" => {
                let instance: WebSearchInstance = decode(body)?;
                let scope = decode(
                    &self
                        .config(
                            "researchScopes",
                            &instance.scope.id,
                            instance.scope.revision,
                        )
                        .await?,
                )?;
                self.research.validateInstance(&instance, &scope)?;
            }
            "searchRecipes" => {
                let resolved = self.store.resolveWebSearch(decode(body)?).await?;
                self.research.validateSearch(&resolved)?;
            }
            "recipes" => self.validateRecipeBody(body).await?,
            "recipeFamilies" => {
                for recipe in ArmillaryStore::familyRecipes(body)?.values() {
                    self.validateRecipeBody(recipe).await?;
                }
            }
            "agents" => {
                let definition: AgentDefinition = decode(body)?;
                let route = publishedModelRoute(&definition.modelRoute, &definition.modelBinding)?;
                self.requireChatRoute(route).await?;
                ArmillaryCore::Agents::validateDefinition(&definition)?;
                ArmillaryCore::Agents::validateToolScopes(&definition, &self.tools.describe())?;
            }
            "memorySpaces" => self.tools.validateSpace(&decode(body)?)?,
            "memoryArchives" => {
                let archive: MemoryArchiveDefinition = decode(body)?;
                if archive.identity.authority != self.hostId
                    || archive.maxSourceBytes > archive.maxTotalBytes
                {
                    return Err(Fault::new(
                        "memory.archiveConfig",
                        "Archive authority or limits do not match this Host",
                    ));
                }
                let (spec, _) = self.configuredIndex(&archive).await?;
                spec.validate()?;
                for workspace in &archive.workspaceIds {
                    if !self.config.workspaces.contains_key(workspace) {
                        return Err(Fault::new(
                            "memory.workspace",
                            "Archive workspace is not authorized by this Host",
                        ));
                    }
                }
            }
            "skills" => ArmillaryCore::Skills::validateDefinition(&decode(body)?)?,
            "workflows" => {
                self.workflows.registry.validate(&decode(body)?, None)?;
            }
            "instances" => {
                let instance: BackendInstance = decode(body)?;
                // The newest bindings that name their own driver keep the instance's family.
                for kind in ["bindings", "capabilityBindings"] {
                    let mut newest = BTreeMap::new();
                    for body in self.store.configs(kind).await? {
                        newest.insert(body["id"].to_string(), body);
                    }
                    for body in newest.values() {
                        if body["instance"]["id"] == instance.id.as_str() {
                            let driver = body["driver"].as_str().map(str::to_owned);
                            self.driverFamily(&instance, driver.as_ref())?;
                        }
                    }
                }
                if self.driver.contains(&instance.driver) {
                    self.driver.validateInstance(&instance)?;
                } else {
                    self.capabilities.validateInstance(&instance)?;
                }
                if let Some(schema) = self
                    .drivers()
                    .items
                    .into_iter()
                    .find(|driver| driver.id == instance.driver.as_str())
                    .and_then(|driverManifest| driverManifest.instanceParametersSchema)
                {
                    parameters(&self.capabilities, &schema, &instance.parameters)?;
                }
            }
            "bindings" => {
                let binding: ModelBinding = decode(body)?;
                let instance: BackendInstance = decode(
                    &self
                        .config("instances", &binding.instance.id, binding.instance.revision)
                        .await?,
                )?;
                self.driverFamily(&instance, binding.driver.as_ref())?;
                let instance = ArmillaryCore::Configuration::bindingInstance(
                    instance,
                    binding.driver.as_ref(),
                );
                self.driver.validateBinding(&instance, &binding)?;
                self.probedSupport(&instance, &binding).await?;
                if let Some(schema) = self
                    .driver
                    .manifests()
                    .into_iter()
                    .find(|manifest| manifest.id == instance.driver)
                    .and_then(|manifest| manifest.modelParametersSchema)
                {
                    parameters(&self.capabilities, &schema, &binding.parameters)?;
                }
            }
            "capabilityBindings" => {
                let binding: CapabilityBinding = decode(body)?;
                let capability = decode(
                    &self
                        .config(
                            "capabilities",
                            &binding.capability.id,
                            binding.capability.revision,
                        )
                        .await?,
                )?;
                let instance: BackendInstance = decode(
                    &self
                        .config("instances", &binding.instance.id, binding.instance.revision)
                        .await?,
                )?;
                self.driverFamily(&instance, binding.driver.as_ref())?;
                let instance = ArmillaryCore::Configuration::bindingInstance(
                    instance,
                    binding.driver.as_ref(),
                );
                self.capabilities
                    .validateBinding(binding, capability, instance)?;
            }
            _ => {}
        }
        Ok(())
    }
}
impl Host {
    /// A binding's own driver must declare its instance driver's server family.
    fn driverFamily(&self, instance: &BackendInstance, driver: Option<&String>) -> Result<()> {
        let Some(driver) = driver.filter(|driver| **driver != instance.driver) else {
            return Ok(());
        };
        let catalog = self.drivers();
        let family = |id: &str| {
            catalog
                .items
                .iter()
                .find(|manifest| manifest.id == id)
                .map(|manifest| manifest.family.clone())
                .ok_or_else(|| {
                    Fault::new("driver.missing", "Driver is not registered").param("driver", id)
                })
        };
        let expected = family(&instance.driver)?;
        if expected.is_none() || family(driver)? != expected {
            return Err(Fault::new(
                "binding.driverFamily",
                "The binding's driver belongs to another server family than its instance driver",
            )
            .param("family", expected.unwrap_or_default())
            .param("driver", driver.as_str()));
        }
        Ok(())
    }
}
fn decode<T: serde::de::DeserializeOwned>(value: &Value) -> Result<T> {
    serde_json::from_value(value.clone())
        .map_err(|error| Fault::new("config.invalid", error.to_string()))
}
fn parameters(capabilities: &Capabilities, schema: &Value, value: &Value) -> Result<()> {
    capabilities
        .validator(schema)?
        .validate(value)
        .map_err(|error| {
            Fault::new(
                "config.parameters",
                "Parameters do not match the selected schema",
            )
            .param("path", error.instance_path.to_string())
        })
}

impl Host {
    /// The primary-model choices an Agent Recipe offers must be Routes of chat
    /// models, and its pinned controls must be valid for every model a
    /// Session can end up with.
    async fn validateModelSelection(&self, recipe: &AgentRecipe) -> Result<()> {
        let mut choices = Vec::new();
        for id in &crate::RecipeCatalog::offeredRoutes(recipe) {
            let route = ArmillaryGateway::resolveRoute(
                &self.store,
                Some(ArmillaryGateway::RouteSelector::Name(id)),
                "session",
                None,
            )
            .await?
            .route;
            chatRoute(&route)?;
            if route.id != *id {
                return Err(Fault::new(
                    "config.invalid",
                    "Model selection names Routes by ID, not alias",
                )
                .param("route", id.clone()));
            }
            let mut bindings = Vec::new();
            for candidate in &route.candidates {
                let GatewayTargetRef::Model(target) = &candidate.target else {
                    return Err(Fault::new(
                        "gateway.modelRoute",
                        "A selectable Route must contain only models",
                    )
                    .param("route", id.clone()));
                };
                let binding: ModelBinding = decode(
                    &self
                        .config("bindings", &target.reference.id, target.reference.revision)
                        .await?,
                )?;
                if !binding
                    .capabilities
                    .iter()
                    .any(|capability| capability == "chat")
                {
                    return Err(Fault::new(
                        "binding.capability",
                        "A selectable Route's models must declare chat capability",
                    )
                    .param("route", id.clone()));
                }
                bindings.push(binding);
            }
            choices.push(bindings);
        }
        let Some(pinned) = &recipe.pinnedControls else {
            return Ok(());
        };
        for binding in choices.iter().flatten() {
            let declarations = binding
                .recipe
                .as_ref()
                .and_then(|recipe| recipe.controls.as_ref());
            ArmillaryCore::ModelControls::validateValues(declarations, pinned)?;
        }
        Ok(())
    }
}

impl Host {
    /// Rename a recipe family or branch. Triggers whose dependencies were current
    /// before the rename stay current after it.
    pub async fn renameRecipe(&self, request: RecipeRename) -> Result<Value> {
        let renaming = ArmillaryStore::RecipeRenaming {
            family: request.family,
            branch: request.branch,
            name: request.name,
        };
        let mut current = Vec::new();
        for row in self.store.scanTriggers().await? {
            let Ok(view) = row.record else { continue };
            if renaming.apply(&view.definition.recipe.id).is_none() {
                continue;
            }
            if let Ok((_, digest)) = self
                .triggerSnapshot(&view.definition, "triggerDependency")
                .await
                && digest == view.dependencyDigest
            {
                current.push(row.key);
            }
        }
        let family = self
            .store
            .renameRecipe(&renaming, request.expectedRevision)
            .await?;
        for key in current {
            let view = self.store.trigger(&key).await?;
            if let Ok((_, digest)) = self
                .triggerSnapshot(&view.definition, "triggerDependency")
                .await
            {
                self.store
                    .setTriggerDigest(&key, view.definition.revision, &digest)
                    .await?;
            }
        }
        Ok(family)
    }
}

impl Host {
    /// Refuses a provider tool or medium the last probe of the binding's
    /// instance revision reported unsupported for its model. What the probe
    /// did not report, and an instance never probed, stay available.
    async fn probedSupport(
        &self,
        instance: &BackendInstance,
        binding: &ModelBinding,
    ) -> Result<()> {
        use ArmillaryCore::Gateway::Ledger::GatewayLedger;
        let reference = VersionRef {
            id: instance.id.clone(),
            revision: instance.revision,
        };
        let timestamp = chrono::Utc::now().timestamp_millis().max(0) as u64;
        let health = self.store.gatewayHealth(&reference, timestamp).await?;
        let Some(reported) = health
            .state
            .probedModels
            .filter(|probed| probed.instanceRevision == instance.revision)
            .and_then(|probed| probed.capabilities)
            .and_then(|capabilities| capabilities.get(&binding.providerModel).cloned())
        else {
            return Ok(());
        };
        for tool in binding.parameters["tools"].as_array().into_iter().flatten() {
            let Some(name) = declaredToolName(tool) else {
                continue;
            };
            if reported["nativeTools"][name] == false {
                return Err(Fault::new(
                    "binding.nativeToolUnsupported",
                    "The model does not support this provider tool",
                )
                .param("tool", name)
                .param("model", binding.providerModel.as_str()));
            }
        }
        for medium in &binding.capabilities {
            if reported["media"][medium.as_str()] == false {
                return Err(Fault::new(
                    "binding.mediaUnsupported",
                    "The model does not accept this medium",
                )
                .param("medium", medium.as_str())
                .param("model", binding.providerModel.as_str()));
            }
        }
        Ok(())
    }
}

/// The grant name of a provider tool declaration: its `name`, else its
/// `type`, else the single key of a declaration such as `{"googleSearch":{}}`.
fn declaredToolName(tool: &Value) -> Option<&str> {
    tool["name"]
        .as_str()
        .or_else(|| tool["type"].as_str())
        .or_else(|| {
            tool.as_object()
                .filter(|fields| fields.len() == 1)
                .and_then(|fields| fields.keys().next())
                .map(String::as_str)
        })
}
