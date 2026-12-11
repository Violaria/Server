//! Immutable configuration revisions and their resolution into a Session snapshot.
use super::*;

/// The model candidate a route serves first: the lowest priority value, then
/// the candidate ID.
pub(super) fn FirstModel(Route: &GatewayRoute) -> Option<VersionRef> {
    Route
        .Candidates
        .iter()
        .filter_map(|Candidate| match &Candidate.Target {
            GatewayTargetRef::Model(Target) => {
                Some((Candidate.Priority, &Candidate.Id, &Target.Reference))
            }
            _ => None,
        })
        .min_by(|A, B| (A.0, A.1).cmp(&(B.0, B.1)))
        .map(|(_, _, Reference)| Reference.clone())
}

/// Maps an agent's binding to its route in the recipe. A binding the recipe
/// already maps to the same route is mapped once; to another route, it is
/// refused, as a Session calls each binding through one route.
fn MapAgentRoute(Recipe: &mut AgentRecipe, Binding: &VersionRef, Route: &VersionRef) -> Result<()> {
    let Routes = Recipe.ModelRoutes.get_or_insert_with(Vec::new);
    match Routes
        .iter()
        .find(|Mapping| &Mapping.ModelBinding == Binding)
    {
        Some(Mapping) if &Mapping.Route == Route => Ok(()),
        Some(_) => Err(Fault::New(
            "Gateway.ModelRoute",
            "A model binding can have only one route",
        )
        .Param("Binding", Binding.Id.clone())
        .Param("Route", Route.Id.clone())),
        None => {
            Routes.push(GatewayModelRouteBinding {
                ModelBinding: Binding.clone(),
                Route: Route.clone(),
            });
            Ok(())
        }
    }
}

impl Store {
    /// The model a route serves first.
    async fn RouteFirstModel(&self, Route: &VersionRef) -> Result<VersionRef> {
        use ArmillaryCore::Gateway::{GatewayConfigurationStore, Kinds};
        let GatewayConfiguration::Routes(Entry) =
            self.GatewayConfiguration(Kinds::Routes, Route).await?
        else {
            return Err(Fault::New("Gateway.Invalid", "Expected a route"));
        };
        FirstModel(&Entry.Value).ok_or_else(|| {
            Fault::New("Gateway.ModelRoute", "The route serves no model")
                .Param("Route", Route.Id.clone())
        })
    }

    /// The primary binding of `recipe`. A recipe that names its route takes the
    /// route's first model, and every call of that binding goes through the
    /// route.
    pub(super) async fn PrimaryBinding(&self, Recipe: &mut AgentRecipe) -> Result<VersionRef> {
        let Some(Route) = Recipe.ModelRoute.clone() else {
            return Recipe
                .ModelBinding
                .clone()
                .ok_or_else(|| Fault::New("Config.Invalid", "Recipe names no primary model"));
        };
        let Primary = self.RouteFirstModel(&Route).await?;
        let mut Routes: Vec<_> = Recipe.ModelRoutes.take().into_iter().flatten().collect();
        Routes.retain(|Mapping| Mapping.ModelBinding != Primary);
        Routes.push(GatewayModelRouteBinding {
            ModelBinding: Primary.clone(),
            Route,
        });
        Recipe.ModelRoutes = Some(Routes);
        Recipe.ModelBinding = Some(Primary.clone());
        Ok(Primary)
    }

    pub async fn PublishConfig(&self, Kind: &str, Expected: u64, mut Body: Value) -> Result<Value> {
        let Schema = ArmillaryCore::Configuration::WireType(Kind)?;
        ValidateDocument(Schema, &Body).map_err(|Error| Fault::New("Config.Invalid", Error))?;
        self.NormalizeReferences(Kind, &mut Body).await?;
        if Kind == "Prompts" {
            let mut Prompt: PromptDefinition =
                serde_json::from_value(Body.clone()).map_err(Database)?;
            ArmillaryCore::Prompts::NormalizeDefinition(&mut Prompt)?;
            if let Some(Variants) = Prompt.Variants {
                Body["Variants"] = serde_json::to_value(Variants).map_err(Database)?;
            }
        }
        self.ValidatePromptSelections(Kind, &mut Body).await?;
        if Kind == "Agents" {
            ArmillaryCore::Agents::ValidateDefinition(
                &serde_json::from_value(Body.clone()).map_err(Database)?,
            )?;
        }
        if Kind == "Skills" {
            ArmillaryCore::Skills::ValidateDefinition(
                &serde_json::from_value(Body.clone())
                    .map_err(|Error| Database(Error.to_string()))?,
            )?;
        }
        let Key = Body["Id"]
            .as_str()
            .ok_or_else(|| Fault::New("Config.Invalid", "Missing configuration ID"))?;
        if Key.is_empty() || Key.len() > crate::Limits::ConfigurationIdBytes {
            return Err(Fault::New("Config.Invalid", "Invalid configuration ID"));
        }
        let Revision = Body["Revision"]
            .as_u64()
            .ok_or_else(|| Fault::New("Config.Invalid", "Revision is required"))?;
        if Revision
            != Expected
                .checked_add(1)
                .ok_or_else(|| Database("Revision overflow"))?
            || Revision > i64::MAX as u64
        {
            return Err(Fault::New(
                "Config.RevisionConflict",
                "Revision must follow the expected revision",
            ));
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Current: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(Revision),0) FROM Configs WHERE Kind=? AND Id=?",
        )
        .bind(Kind)
        .bind(Key)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
        if Current as u64 != Expected {
            return Err(
                Fault::New("Config.RevisionConflict", "Configuration has changed")
                    .Param("CurrentRevision", Current),
            );
        }
        if Kind == "RecipeFamilies" {
            RecipeFamilies::Publish(&mut Transaction, &Body, Expected).await?;
        }
        if Kind == "Recipes" {
            if Expected == 0 && Key.ends_with("@root") {
                return Err(Fault::New(
                    "Config.Invalid",
                    "The explicit root name is reserved",
                ));
            }
            let Managed: bool =
                sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM RecipeMembers WHERE Id=?)")
                    .bind(Key)
                    .fetch_one(&mut **Transaction)
                    .await
                    .map_err(Database)?;
            if Managed {
                return Err(Fault::New(
                    "Config.Invalid",
                    "Edit the owning recipe family",
                ));
            }
        }
        if Kind == "MemoryArchives" {
            MemoryArchive::CheckPublication(
                &mut Transaction,
                &serde_json::from_value(Body.clone()).map_err(Database)?,
            )
            .await?;
        }
        sqlx::query("INSERT INTO Configs(Kind,Id,Revision,Body) VALUES(?,?,?,?)")
            .bind(Kind)
            .bind(Key)
            .bind(Revision as i64)
            .bind(Encode(&Body)?)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Body)
    }
    pub async fn Config(&self, Kind: &str, Key: &str, Revision: u64) -> Result<Value> {
        self.StoredConfig(Kind, Key, Revision).await
    }
    /// Recreate frozen dependencies from the exact published revision.
    /// Revision 0 names the revision the ID resolves to.
    pub async fn StoredConfig(&self, Kind: &str, Key: &str, Revision: u64) -> Result<Value> {
        let Revision = match Revision {
            0 => self.ResolvedRevision(Kind, Key).await?,
            Revision => Revision,
        };
        let Key = self.ConfigStorageId(Kind, Key).await?;
        let Body: Option<String> =
            sqlx::query_scalar("SELECT Body FROM Configs WHERE Kind=? AND Id=? AND Revision=?")
                .bind(Kind)
                .bind(Key)
                .bind(i64::try_from(Revision).map_err(Database)?)
                .fetch_optional(&self.Pool)
                .await
                .map_err(Database)?;
        Decode(&Body.ok_or_else(|| {
            Fault::New("Config.Missing", "Configuration revision does not exist")
                .Param("Kind", Kind)
                .Param("Id", Key)
                .Param("Revision", Revision)
        })?)
    }
    async fn ConfigStorageId<'a>(&self, Kind: &str, Key: &'a str) -> Result<&'a str> {
        if Kind == "Recipes" && Key.ends_with("@root") {
            return Ok(self.RecipeNames(Key).await?.0);
        }
        Ok(Key)
    }
    /// The newest published revision of a configuration.
    pub async fn LatestConfig(&self, Kind: &str, Key: &str) -> Result<VersionRef> {
        let Key = self.ConfigStorageId(Kind, Key).await?;
        let Revision: Option<i64> =
            sqlx::query_scalar("SELECT MAX(Revision) FROM Configs WHERE Kind=? AND Id=?")
                .bind(Kind)
                .bind(Key)
                .fetch_one(&self.Pool)
                .await
                .map_err(Database)?;
        let mut Connection = self.Pool.acquire().await.map_err(Database)?;
        let Revision = match Revision {
            Some(Revision)
                if !ConfigurationRemoval::Deleted(&mut Connection, Kind, Key).await? =>
            {
                Revision
            }
            _ => {
                return Err(Fault::New("Config.Missing", "Configuration does not exist")
                    .Param("Kind", Kind)
                    .Param("Id", Key));
            }
        };
        Ok(VersionRef {
            Id: Key.into(),
            Revision: u64::try_from(Revision).map_err(Database)?,
        })
    }
    pub async fn Configs(&self, Kind: &str) -> Result<Vec<Value>> {
        // A deleted name is left out with its earlier revisions.
        let Query = format!(
            "SELECT c.Body FROM Configs c WHERE c.Kind=? AND NOT {} ORDER BY c.Id,c.Revision",
            ConfigurationRemoval::DeletedCondition
        );
        let Rows: Vec<String> = sqlx::query_scalar(&Query)
            .bind(Kind)
            .fetch_all(&self.Pool)
            .await
            .map_err(Database)?;
        Rows.iter().map(|Encoded| Decode(Encoded)).collect()
    }
    pub(crate) async fn TypedConfig<T: DeserializeOwned>(
        &self,
        Kind: &str,
        Reference: &VersionRef,
    ) -> Result<T> {
        let Reference = self.Exact(Kind, Reference).await?;
        let mut Body = self
            .StoredConfig(Kind, &Reference.Id, Reference.Revision)
            .await?;
        self.PinReferences(Kind, &mut Body).await?;
        serde_json::from_value(Body).map_err(Database)
    }
    pub(super) async fn PromptDefinition(&self, Reference: &PromptRef) -> Result<PromptDefinition> {
        let Revision = match Reference.Revision {
            0 => self.ResolvedRevision("Prompts", &Reference.Id).await?,
            Revision => Revision,
        };
        serde_json::from_value(
            self.StoredConfig("Prompts", &Reference.Id, Revision)
                .await?,
        )
        .map_err(Database)
    }
    pub(super) async fn ResolvePrompt(
        &self,
        Reference: &PromptRef,
        Values: &BTreeMap<String, String>,
        Purpose: &str,
    ) -> Result<PromptSnapshot> {
        let Prompt = self.PromptDefinition(Reference).await?;
        ArmillaryCore::Prompts::Render(&Prompt, Reference.Language.as_deref(), Values)
            .map_err(|E| E.Param("Purpose", Purpose))
    }
    pub async fn Resolve(
        &self,
        Reference: &VersionRef,
        Values: &BTreeMap<String, String>,
    ) -> Result<SessionSnapshot> {
        let mut Recipe: AgentRecipe = self.TypedConfig("Recipes", Reference).await?;
        let Primary = self.PrimaryBinding(&mut Recipe).await?;
        let Binding: ModelBinding = self.TypedConfig("Bindings", &Primary).await?;
        let Instance: BackendInstance = ArmillaryCore::Configuration::BindingInstance(
            self.TypedConfig("Instances", &Binding.Instance).await?,
            Binding.Driver.as_ref(),
        );
        if !Recipe.Prompts.contains_key("System") {
            return Err(Fault::New(
                "Prompt.Required",
                "Recipe must explicitly bind or omit the system prompt",
            ));
        }
        let mut Prompts = BTreeMap::new();
        for (Purpose, Binding) in &Recipe.Prompts {
            if Binding.Mode == PromptMode::Reference {
                let Reference = Binding
                    .Reference
                    .as_ref()
                    .ok_or_else(|| Fault::New("Prompt.Required", "Prompt reference is missing"))?;
                Prompts.insert(
                    Purpose.clone(),
                    self.ResolvePrompt(Reference, Values, Purpose).await?,
                );
            }
        }
        let mut Capabilities = BTreeMap::new();
        for (Alias, Reference) in Recipe.CapabilityBindings.as_ref().into_iter().flatten() {
            let Binding: CapabilityBinding =
                self.TypedConfig("CapabilityBindings", Reference).await?;
            let Capability: CapabilityDefinition = self
                .TypedConfig("Capabilities", &Binding.Capability)
                .await?;
            let Instance: BackendInstance = ArmillaryCore::Configuration::BindingInstance(
                self.TypedConfig("Instances", &Binding.Instance).await?,
                Binding.Driver.as_ref(),
            );
            Capabilities.insert(
                Alias.clone(),
                ResolvedCapability {
                    Binding,
                    Capability,
                    Instance,
                    DriverDigest: String::new(),
                },
            );
        }
        let mut Workflows = BTreeMap::new();
        for (Alias, Reference) in Recipe.WorkflowBindings.as_ref().into_iter().flatten() {
            Workflows.insert(
                Alias.clone(),
                self.TypedConfig::<WorkflowDefinition>("Workflows", Reference)
                    .await?,
            );
        }
        let mut Models = BTreeMap::new();
        for (Alias, Reference) in Recipe.ModelBindings.as_ref().into_iter().flatten() {
            let Binding: ModelBinding = self.TypedConfig("Bindings", Reference).await?;
            let Instance = ArmillaryCore::Configuration::BindingInstance(
                self.TypedConfig("Instances", &Binding.Instance).await?,
                Binding.Driver.as_ref(),
            );
            Models.insert(Alias.clone(), ResolvedModel { Binding, Instance });
        }
        let mut Skills = BTreeMap::new();
        for (Alias, Reference) in Recipe.SkillBindings.as_ref().into_iter().flatten() {
            let Skill: SkillDefinition = self.TypedConfig("Skills", Reference).await?;
            ArmillaryCore::Skills::ValidateDefinition(&Skill)?;
            Skills.insert(Alias.clone(), Skill);
        }
        if ArmillaryCore::StableJson::ToVec(&Skills)
            .expect("JSON")
            .len()
            > crate::Limits::SkillSnapshotBytes
        {
            return Err(Fault::New(
                "Skill.SnapshotLimit",
                format!(
                    "Skill snapshot exceeds {}",
                    ArmillaryCore::Limits::ByteSize(crate::Limits::SkillSnapshotBytes)
                ),
            ));
        }
        let mut MemorySpaces = BTreeMap::new();
        if let Some(Policy) = &Recipe.Memory {
            for (Alias, Binding) in &Policy.Bindings {
                MemorySpaces.insert(
                    Alias.clone(),
                    self.TypedConfig::<MemorySpaceDefinition>("MemorySpaces", &Binding.Space)
                        .await?,
                );
            }
        }
        let mut MemoryArchives = BTreeMap::new();
        if let Some(Policy) = &Recipe.SourceMemory {
            for (Alias, Binding) in &Policy.Bindings {
                MemoryArchives.insert(
                    Alias.clone(),
                    self.TypedConfig::<MemoryArchiveDefinition>("MemoryArchives", &Binding.Archive)
                        .await?,
                );
            }
        }
        let AgentDefinitions = self.ResolveAgentDefinitions(&mut Recipe, Values).await?;
        let Research = match &Recipe.Research {
            Some(Binding) => Some(self.ResolveResearch(Binding).await?),
            None => None,
        };
        Ok(SessionSnapshot {
            ConfigurationRevisions: None,
            Folder: None,
            SummaryRoute: None,
            CompactionWindow: None,
            Lineage: None,
            ModelSelectors: None,
            Research,
            GatewayRoutes: None,
            MemoryArchives: if Recipe.SourceMemory.is_some() {
                Some(MemoryArchives)
            } else {
                None
            },
            AgentDefinitions: if Recipe.Agents.is_some() {
                Some(AgentDefinitions)
            } else {
                None
            },
            MemorySpaces: if MemorySpaces.is_empty() {
                None
            } else {
                Some(MemorySpaces)
            },
            MemoryContext: None,
            SourceMemoryContext: None,
            SourceMemoryExecution: None,
            SourceMemoryContributions: None,
            SkillDefinitions: if Skills.is_empty() {
                None
            } else {
                Some(Skills)
            },
            ModelBindings: if Models.is_empty() {
                None
            } else {
                Some(Models)
            },
            WorkflowDefinitions: if Workflows.is_empty() {
                None
            } else {
                Some(Workflows)
            },
            CapabilityBindings: if Capabilities.is_empty() {
                None
            } else {
                Some(Capabilities)
            },
            Recipe,
            Binding,
            Instance,
            Prompts,
            ToolDefinitions: vec![],
            WorkspaceFingerprint: None,
        })
    }
    /// Resolves each Agent role of a recipe with its model, prompts and role archives.
    /// Resolves each Agent role of a recipe. A role that names its route calls
    /// the route's first model, which the recipe maps to the route.
    async fn ResolveAgentDefinitions(
        &self,
        Recipe: &mut AgentRecipe,
        Values: &BTreeMap<String, String>,
    ) -> Result<BTreeMap<String, ResolvedAgentDefinition>> {
        let mut AgentDefinitions = BTreeMap::new();
        if let Some(Bindings) = Recipe.Agents.as_ref().map(|Policy| Policy.Bindings.clone()) {
            for (Alias, Reference) in &Bindings {
                let mut Definition: AgentDefinition = self.TypedConfig("Agents", Reference).await?;
                if let Some(Route) = Definition.ModelRoute.clone() {
                    let First = self.RouteFirstModel(&Route).await?;
                    MapAgentRoute(Recipe, &First, &Route)?;
                    Definition.ModelBinding = Some(First);
                }
                let Model = Definition.ModelBinding.clone().ok_or_else(|| {
                    Fault::New("Agent.Binding", "Agent definition names no model")
                        .Param("Agent", Definition.Id.clone())
                })?;
                let Binding: ModelBinding = self.TypedConfig("Bindings", &Model).await?;
                let Instance: BackendInstance = ArmillaryCore::Configuration::BindingInstance(
                    self.TypedConfig("Instances", &Binding.Instance).await?,
                    Binding.Driver.as_ref(),
                );
                let Prompt = if Definition.Prompt.Mode == PromptMode::Reference {
                    let Reference = Definition.Prompt.Reference.as_ref().ok_or_else(|| {
                        Fault::New("Agent.Binding", "Agent prompt reference is missing")
                    })?;
                    Some(self.ResolvePrompt(Reference, Values, "Agent").await?)
                } else {
                    None
                };
                let mut RoleArchives = BTreeMap::new();
                if let Some(Policy) = &Definition.SourceMemory {
                    for (Alias, Binding) in &Policy.Bindings {
                        RoleArchives.insert(
                            Alias.clone(),
                            self.TypedConfig::<MemoryArchiveDefinition>(
                                "MemoryArchives",
                                &Binding.Archive,
                            )
                            .await?,
                        );
                    }
                }
                let SourceMemoryPrompt = match &Definition.SourceMemoryPrompt {
                    Some(Binding) if Binding.Mode == PromptMode::Reference => {
                        let Reference = Binding.Reference.as_ref().ok_or_else(|| {
                            Fault::New(
                                "Memory.RolePrompt",
                                "Role memory prompt reference is missing",
                            )
                        })?;
                        Some(
                            self.ResolvePrompt(Reference, Values, "SourceMemoryPrompt")
                                .await?,
                        )
                    }
                    _ => None,
                };
                let RoleArchives = Definition.SourceMemory.as_ref().map(|_| RoleArchives);
                AgentDefinitions.insert(
                    Alias.clone(),
                    ResolvedAgentDefinition {
                        Definition,
                        Model: ResolvedModel { Binding, Instance },
                        Prompt,
                        MemoryArchives: RoleArchives,
                        SourceMemoryPrompt,
                    },
                );
            }
        }
        Ok(AgentDefinitions)
    }
}
