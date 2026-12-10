//! Immutable configuration revisions and their resolution into a Session snapshot.
use super::*;

/// The model candidate a route serves first: the lowest priority value, then
/// the candidate ID.
pub(super) fn firstModel(route: &GatewayRoute) -> Option<VersionRef> {
    route
        .candidates
        .iter()
        .filter_map(|candidate| match &candidate.target {
            GatewayTargetRef::Model(target) => {
                Some((candidate.priority, &candidate.id, &target.reference))
            }
            _ => None,
        })
        .min_by(|a, b| (a.0, a.1).cmp(&(b.0, b.1)))
        .map(|(_, _, reference)| reference.clone())
}

/// Maps an agent's binding to its route in the recipe. A binding the recipe
/// already maps to the same route is mapped once; to another route, it is
/// refused, as a Session calls each binding through one route.
fn mapAgentRoute(recipe: &mut AgentRecipe, binding: &VersionRef, route: &VersionRef) -> Result<()> {
    let routes = recipe.modelRoutes.get_or_insert_with(Vec::new);
    match routes
        .iter()
        .find(|mapping| &mapping.modelBinding == binding)
    {
        Some(mapping) if &mapping.route == route => Ok(()),
        Some(_) => Err(Fault::new(
            "gateway.modelRoute",
            "A model binding can have only one route",
        )
        .param("binding", binding.id.clone())
        .param("route", route.id.clone())),
        None => {
            routes.push(GatewayModelRouteBinding {
                modelBinding: binding.clone(),
                route: route.clone(),
            });
            Ok(())
        }
    }
}

impl Store {
    /// The model a route serves first.
    async fn routeFirstModel(&self, route: &VersionRef) -> Result<VersionRef> {
        use ArmillaryCore::Gateway::{GatewayConfigurationStore, Kinds};
        let GatewayConfiguration::Routes(entry) =
            self.gatewayConfiguration(Kinds::ROUTES, route).await?
        else {
            return Err(Fault::new("gateway.invalid", "Expected a route"));
        };
        firstModel(&entry.value).ok_or_else(|| {
            Fault::new("gateway.modelRoute", "The route serves no model")
                .param("route", route.id.clone())
        })
    }

    /// The primary binding of `recipe`. A recipe that names its route takes the
    /// route's first model, and every call of that binding goes through the
    /// route.
    pub(super) async fn primaryBinding(&self, recipe: &mut AgentRecipe) -> Result<VersionRef> {
        let Some(route) = recipe.modelRoute.clone() else {
            return recipe
                .modelBinding
                .clone()
                .ok_or_else(|| Fault::new("config.invalid", "Recipe names no primary model"));
        };
        let primary = self.routeFirstModel(&route).await?;
        let mut routes: Vec<_> = recipe.modelRoutes.take().into_iter().flatten().collect();
        routes.retain(|mapping| mapping.modelBinding != primary);
        routes.push(GatewayModelRouteBinding {
            modelBinding: primary.clone(),
            route,
        });
        recipe.modelRoutes = Some(routes);
        recipe.modelBinding = Some(primary.clone());
        Ok(primary)
    }

    pub async fn publishConfig(&self, kind: &str, expected: u64, mut body: Value) -> Result<Value> {
        let schema = ArmillaryCore::Configuration::wireType(kind)?;
        ValidateDocument(schema, &body).map_err(|error| Fault::new("config.invalid", error))?;
        if kind == "prompts" {
            let mut prompt: PromptDefinition =
                serde_json::from_value(body.clone()).map_err(database)?;
            ArmillaryCore::Prompts::normalizeDefinition(&mut prompt)?;
            if let Some(variants) = prompt.variants {
                body["variants"] = serde_json::to_value(variants).map_err(database)?;
            }
        }
        self.validatePromptSelections(kind, &mut body).await?;
        if kind == "agents" {
            ArmillaryCore::Agents::validateDefinition(
                &serde_json::from_value(body.clone()).map_err(database)?,
            )?;
        }
        if kind == "skills" {
            ArmillaryCore::Skills::validateDefinition(
                &serde_json::from_value(body.clone())
                    .map_err(|error| database(error.to_string()))?,
            )?;
        }
        let key = body["id"]
            .as_str()
            .ok_or_else(|| Fault::new("config.invalid", "Missing configuration ID"))?;
        if key.is_empty() || key.len() > crate::Limits::CONFIGURATION_ID_BYTES {
            return Err(Fault::new("config.invalid", "Invalid configuration ID"));
        }
        let revision = body["revision"]
            .as_u64()
            .ok_or_else(|| Fault::new("config.invalid", "Revision is required"))?;
        if revision
            != expected
                .checked_add(1)
                .ok_or_else(|| database("Revision overflow"))?
            || revision > i64::MAX as u64
        {
            return Err(Fault::new(
                "config.revisionConflict",
                "Revision must follow the expected revision",
            ));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let current: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(Revision),0) FROM Configs WHERE Kind=? AND Id=?",
        )
        .bind(kind)
        .bind(key)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        if current as u64 != expected {
            return Err(
                Fault::new("config.revisionConflict", "Configuration has changed")
                    .param("currentRevision", current),
            );
        }
        if kind == "recipeFamilies" {
            RecipeFamilies::publish(&mut transaction, &body, expected).await?;
        }
        if kind == "recipes" {
            if expected == 0 && key.ends_with("@root") {
                return Err(Fault::new(
                    "config.invalid",
                    "The explicit root name is reserved",
                ));
            }
            let managed: bool =
                sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM RecipeMembers WHERE Id=?)")
                    .bind(key)
                    .fetch_one(&mut **transaction)
                    .await
                    .map_err(database)?;
            if managed {
                return Err(Fault::new(
                    "config.invalid",
                    "Edit the owning recipe family",
                ));
            }
        }
        if kind == "memoryArchives" {
            MemoryArchive::checkPublication(
                &mut transaction,
                &serde_json::from_value(body.clone()).map_err(database)?,
            )
            .await?;
        }
        sqlx::query("INSERT INTO Configs(Kind,Id,Revision,Body) VALUES(?,?,?,?)")
            .bind(kind)
            .bind(key)
            .bind(revision as i64)
            .bind(encode(&body)?)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(body)
    }
    pub async fn config(&self, kind: &str, key: &str, revision: u64) -> Result<Value> {
        self.storedConfig(kind, key, revision).await
    }
    /// Recreate frozen dependencies from the exact published revision.
    pub async fn storedConfig(&self, kind: &str, key: &str, revision: u64) -> Result<Value> {
        let key = self.configStorageId(kind, key).await?;
        let body: Option<String> =
            sqlx::query_scalar("SELECT Body FROM Configs WHERE Kind=? AND Id=? AND Revision=?")
                .bind(kind)
                .bind(key)
                .bind(i64::try_from(revision).map_err(database)?)
                .fetch_optional(&self.pool)
                .await
                .map_err(database)?;
        decode(&body.ok_or_else(|| {
            Fault::new("config.missing", "Configuration revision does not exist")
                .param("kind", kind)
                .param("id", key)
                .param("revision", revision)
        })?)
    }
    async fn configStorageId<'a>(&self, kind: &str, key: &'a str) -> Result<&'a str> {
        if kind == "recipes" && key.ends_with("@root") {
            return Ok(self.recipeNames(key).await?.0);
        }
        Ok(key)
    }
    /// The newest published revision of a configuration.
    pub async fn latestConfig(&self, kind: &str, key: &str) -> Result<VersionRef> {
        let key = self.configStorageId(kind, key).await?;
        let revision: Option<i64> =
            sqlx::query_scalar("SELECT MAX(Revision) FROM Configs WHERE Kind=? AND Id=?")
                .bind(kind)
                .bind(key)
                .fetch_one(&self.pool)
                .await
                .map_err(database)?;
        let mut connection = self.pool.acquire().await.map_err(database)?;
        let revision = match revision {
            Some(revision) if !ConfigurationRemoval::deleted(&mut connection, kind, key).await? => {
                revision
            }
            _ => {
                return Err(Fault::new("config.missing", "Configuration does not exist")
                    .param("kind", kind)
                    .param("id", key));
            }
        };
        Ok(VersionRef {
            id: key.into(),
            revision: u64::try_from(revision).map_err(database)?,
        })
    }
    pub async fn configs(&self, kind: &str) -> Result<Vec<Value>> {
        // A deleted name is left out with its earlier revisions.
        let query = format!(
            "SELECT c.Body FROM Configs c WHERE c.Kind=? AND NOT {} ORDER BY c.Id,c.Revision",
            ConfigurationRemoval::DELETED
        );
        let rows: Vec<String> = sqlx::query_scalar(&query)
            .bind(kind)
            .fetch_all(&self.pool)
            .await
            .map_err(database)?;
        rows.iter().map(|encoded| decode(encoded)).collect()
    }
    pub(crate) async fn typedConfig<T: DeserializeOwned>(
        &self,
        kind: &str,
        reference: &VersionRef,
    ) -> Result<T> {
        serde_json::from_value(
            self.storedConfig(kind, &reference.id, reference.revision)
                .await?,
        )
        .map_err(database)
    }
    pub(super) async fn promptDefinition(&self, reference: &PromptRef) -> Result<PromptDefinition> {
        serde_json::from_value(
            self.storedConfig("prompts", &reference.id, reference.revision)
                .await?,
        )
        .map_err(database)
    }
    pub(super) async fn resolvePrompt(
        &self,
        reference: &PromptRef,
        values: &BTreeMap<String, String>,
        purpose: &str,
    ) -> Result<PromptSnapshot> {
        let prompt = self.promptDefinition(reference).await?;
        ArmillaryCore::Prompts::render(&prompt, reference.language.as_deref(), values)
            .map_err(|e| e.param("purpose", purpose))
    }
    pub async fn resolve(
        &self,
        reference: &VersionRef,
        values: &BTreeMap<String, String>,
    ) -> Result<SessionSnapshot> {
        let mut recipe: AgentRecipe = self.typedConfig("recipes", reference).await?;
        let primary = self.primaryBinding(&mut recipe).await?;
        let binding: ModelBinding = self.typedConfig("bindings", &primary).await?;
        let instance: BackendInstance = ArmillaryCore::Configuration::bindingInstance(
            self.typedConfig("instances", &binding.instance).await?,
            binding.driver.as_ref(),
        );
        if !recipe.prompts.contains_key("system") {
            return Err(Fault::new(
                "prompt.required",
                "Recipe must explicitly bind or omit the system prompt",
            ));
        }
        let mut prompts = BTreeMap::new();
        for (purpose, binding) in &recipe.prompts {
            if binding.mode == PromptMode::Reference {
                let reference = binding
                    .reference
                    .as_ref()
                    .ok_or_else(|| Fault::new("prompt.required", "Prompt reference is missing"))?;
                prompts.insert(
                    purpose.clone(),
                    self.resolvePrompt(reference, values, purpose).await?,
                );
            }
        }
        let mut capabilities = BTreeMap::new();
        for (alias, reference) in recipe.capabilityBindings.as_ref().into_iter().flatten() {
            let binding: CapabilityBinding =
                self.typedConfig("capabilityBindings", reference).await?;
            let capability: CapabilityDefinition = self
                .typedConfig("capabilities", &binding.capability)
                .await?;
            let instance: BackendInstance = ArmillaryCore::Configuration::bindingInstance(
                self.typedConfig("instances", &binding.instance).await?,
                binding.driver.as_ref(),
            );
            capabilities.insert(
                alias.clone(),
                ResolvedCapability {
                    binding,
                    capability,
                    instance,
                    driverDigest: String::new(),
                },
            );
        }
        let mut workflows = BTreeMap::new();
        for (alias, reference) in recipe.workflowBindings.as_ref().into_iter().flatten() {
            workflows.insert(
                alias.clone(),
                self.typedConfig::<WorkflowDefinition>("workflows", reference)
                    .await?,
            );
        }
        let mut models = BTreeMap::new();
        for (alias, reference) in recipe.modelBindings.as_ref().into_iter().flatten() {
            let binding: ModelBinding = self.typedConfig("bindings", reference).await?;
            let instance = ArmillaryCore::Configuration::bindingInstance(
                self.typedConfig("instances", &binding.instance).await?,
                binding.driver.as_ref(),
            );
            models.insert(alias.clone(), ResolvedModel { binding, instance });
        }
        let mut skills = BTreeMap::new();
        for (alias, reference) in recipe.skillBindings.as_ref().into_iter().flatten() {
            let skill: SkillDefinition = self.typedConfig("skills", reference).await?;
            ArmillaryCore::Skills::validateDefinition(&skill)?;
            skills.insert(alias.clone(), skill);
        }
        if ArmillaryCore::StableJson::toVec(&skills)
            .expect("JSON")
            .len()
            > crate::Limits::SKILL_SNAPSHOT_BYTES
        {
            return Err(Fault::new(
                "skill.snapshotLimit",
                format!(
                    "Skill snapshot exceeds {}",
                    ArmillaryCore::Limits::byteSize(crate::Limits::SKILL_SNAPSHOT_BYTES)
                ),
            ));
        }
        let mut memorySpaces = BTreeMap::new();
        if let Some(policy) = &recipe.memory {
            for (alias, binding) in &policy.bindings {
                memorySpaces.insert(
                    alias.clone(),
                    self.typedConfig::<MemorySpaceDefinition>("memorySpaces", &binding.space)
                        .await?,
                );
            }
        }
        let mut memoryArchives = BTreeMap::new();
        if let Some(policy) = &recipe.sourceMemory {
            for (alias, binding) in &policy.bindings {
                memoryArchives.insert(
                    alias.clone(),
                    self.typedConfig::<MemoryArchiveDefinition>("memoryArchives", &binding.archive)
                        .await?,
                );
            }
        }
        let agentDefinitions = self.resolveAgentDefinitions(&mut recipe, values).await?;
        let research = match &recipe.research {
            Some(binding) => Some(self.resolveResearch(binding).await?),
            None => None,
        };
        Ok(SessionSnapshot {
            folder: None,
            summaryRoute: None,
            compactionWindow: None,
            lineage: None,
            modelSelectors: None,
            research,
            gatewayRoutes: None,
            memoryArchives: if recipe.sourceMemory.is_some() {
                Some(memoryArchives)
            } else {
                None
            },
            agentDefinitions: if recipe.agents.is_some() {
                Some(agentDefinitions)
            } else {
                None
            },
            memorySpaces: if memorySpaces.is_empty() {
                None
            } else {
                Some(memorySpaces)
            },
            memoryContext: None,
            sourceMemoryContext: None,
            sourceMemoryExecution: None,
            sourceMemoryContributions: None,
            skillDefinitions: if skills.is_empty() {
                None
            } else {
                Some(skills)
            },
            modelBindings: if models.is_empty() {
                None
            } else {
                Some(models)
            },
            workflowDefinitions: if workflows.is_empty() {
                None
            } else {
                Some(workflows)
            },
            capabilityBindings: if capabilities.is_empty() {
                None
            } else {
                Some(capabilities)
            },
            recipe,
            binding,
            instance,
            prompts,
            toolDefinitions: vec![],
            workspaceFingerprint: None,
        })
    }
    /// Resolves each Agent role of a recipe with its model, prompts and role archives.
    /// Resolves each Agent role of a recipe. A role that names its route calls
    /// the route's first model, which the recipe maps to the route.
    async fn resolveAgentDefinitions(
        &self,
        recipe: &mut AgentRecipe,
        values: &BTreeMap<String, String>,
    ) -> Result<BTreeMap<String, ResolvedAgentDefinition>> {
        let mut agentDefinitions = BTreeMap::new();
        if let Some(bindings) = recipe.agents.as_ref().map(|policy| policy.bindings.clone()) {
            for (alias, reference) in &bindings {
                let mut definition: AgentDefinition = self.typedConfig("agents", reference).await?;
                if let Some(route) = definition.modelRoute.clone() {
                    let first = self.routeFirstModel(&route).await?;
                    mapAgentRoute(recipe, &first, &route)?;
                    definition.modelBinding = Some(first);
                }
                let model = definition.modelBinding.clone().ok_or_else(|| {
                    Fault::new("agent.binding", "Agent definition names no model")
                        .param("agent", definition.id.clone())
                })?;
                let binding: ModelBinding = self.typedConfig("bindings", &model).await?;
                let instance: BackendInstance = ArmillaryCore::Configuration::bindingInstance(
                    self.typedConfig("instances", &binding.instance).await?,
                    binding.driver.as_ref(),
                );
                let prompt = if definition.prompt.mode == PromptMode::Reference {
                    let reference = definition.prompt.reference.as_ref().ok_or_else(|| {
                        Fault::new("agent.binding", "Agent prompt reference is missing")
                    })?;
                    Some(self.resolvePrompt(reference, values, "agent").await?)
                } else {
                    None
                };
                let mut roleArchives = BTreeMap::new();
                if let Some(policy) = &definition.sourceMemory {
                    for (alias, binding) in &policy.bindings {
                        roleArchives.insert(
                            alias.clone(),
                            self.typedConfig::<MemoryArchiveDefinition>(
                                "memoryArchives",
                                &binding.archive,
                            )
                            .await?,
                        );
                    }
                }
                let sourceMemoryPrompt = match &definition.sourceMemoryPrompt {
                    Some(binding) if binding.mode == PromptMode::Reference => {
                        let reference = binding.reference.as_ref().ok_or_else(|| {
                            Fault::new(
                                "memory.rolePrompt",
                                "Role memory prompt reference is missing",
                            )
                        })?;
                        Some(
                            self.resolvePrompt(reference, values, "sourceMemoryPrompt")
                                .await?,
                        )
                    }
                    _ => None,
                };
                let roleArchives = definition.sourceMemory.as_ref().map(|_| roleArchives);
                agentDefinitions.insert(
                    alias.clone(),
                    ResolvedAgentDefinition {
                        definition,
                        model: ResolvedModel { binding, instance },
                        prompt,
                        memoryArchives: roleArchives,
                        sourceMemoryPrompt,
                    },
                );
            }
        }
        Ok(agentDefinitions)
    }
}
