//! Immutable configuration revisions and their resolution into a Session snapshot.
use super::*;

/// The model candidate a route serves first: the lowest priority value, then
/// the candidate ID.
pub(super) fn FirstModel(Route: &GatewayRoute) -> Option<ConfigRef> {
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
pub(super) fn MapAgentRoute(
    Recipe: &mut AgentRecipe,
    Binding: &ConfigRef,
    Route: &ConfigRef,
) -> Result<()> {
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
    async fn RouteFirstModel(&self, Route: &ConfigRef) -> Result<ConfigRef> {
        use ArmillaryServerPorts::Gateway::{GatewayConfigurationStore, Kinds};
        let GatewayConfiguration::Routes(Entry) = self
            .ResolvedGatewayConfiguration(Kinds::Routes, Route)
            .await?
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
    pub(super) async fn PrimaryBinding(&self, Recipe: &mut AgentRecipe) -> Result<ConfigRef> {
        let Route = Recipe.ModelRoute.clone();
        let Primary = self.RouteFirstModel(&Route).await?;
        let mut Routes: Vec<_> = Recipe.ModelRoutes.take().into_iter().flatten().collect();
        Routes.retain(|Mapping| Mapping.ModelBinding != Primary);
        Routes.push(GatewayModelRouteBinding {
            ModelBinding: Primary.clone(),
            Route,
        });
        Recipe.ModelRoutes = Some(Routes);
        Ok(Primary)
    }

    pub async fn PublishConfig(&self, Kind: &str, Expected: u64, mut Body: Value) -> Result<Value> {
        let Schema = ArmillaryServerPorts::Configuration::WireType(Kind)?;
        ArmillaryServerPorts::Configuration::RefuseRevisions(Kind, &Body)?;
        ValidateDocument(Schema, &Body).map_err(|Error| Fault::New("Config.Invalid", Error))?;
        self.CheckReferences(Kind, &Body).await?;
        if Kind == "Prompts" {
            let mut Prompt: PromptDefinition =
                serde_json::from_value(Body.clone()).map_err(Database)?;
            ArmillaryServerPorts::Prompts::NormalizeDefinition(&mut Prompt)?;
            if let Some(Variants) = Prompt.Variants {
                Body["Variants"] = serde_json::to_value(Variants).map_err(Database)?;
            }
        }
        if Schema == "SettingsLayer" {
            let Layer: SettingsLayer = serde_json::from_value(Body.clone()).map_err(Database)?;
            if (Kind == "GlobalSettings" && Layer.Id != "Global")
                || (Kind == "UserSettings" && Layer.Permissions.is_some())
            {
                return Err(Fault::New(
                    "Config.Invalid",
                    "Invalid scope for these settings",
                ));
            }
            if Kind == "UserSettings" && Layer.Id != ArmillaryServerPorts::Principals::LocalOwner {
                self.Principal(&Layer.Id)
                    .await
                    .map_err(|Error| Error.Param("Account", Layer.Id))?;
            }
        }
        self.ValidatePromptSelections(Kind, &mut Body).await?;
        if Kind == "Agents" {
            ArmillaryServerPorts::Agents::ValidateDefinition(
                &serde_json::from_value(Body.clone()).map_err(Database)?,
            )?;
        }
        if Kind == "Skills" {
            ArmillaryServerPorts::Skills::ValidateDefinition(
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
        AppendConfig(&mut Transaction, Kind, Key, Revision, &Body).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Body)
    }
    pub async fn Config(&self, Kind: &str, Key: &str, Revision: u64) -> Result<Value> {
        self.StoredConfig(Kind, Key, Revision).await
    }
    /// The exact published revision of a configuration.
    pub async fn StoredConfig(&self, Kind: &str, Key: &str, Revision: u64) -> Result<Value> {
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
    /// Current public identities and whether each connection serves only capability bindings.
    /// Read all three kinds at one snapshot without decoding transport settings or credentials.
    pub async fn ServiceConnections(&self) -> Result<Vec<(ServiceIdentity, bool)>> {
        let Query = format!(
            "WITH Current AS (
                SELECT c.Kind,c.Id,c.Revision,c.Body FROM Configs c
                WHERE c.Kind IN ('Instances','Bindings','CapabilityBindings')
                AND c.Revision=(SELECT MAX(Revision) FROM Configs WHERE Kind=c.Kind AND Id=c.Id)
                AND NOT {}
             ), Uses AS (
                SELECT json_extract(Body,'$.Instance.Id') AS ConnectionId,
                       MAX(Kind='Bindings') AS HasModel
                FROM Current WHERE Kind IN ('Bindings','CapabilityBindings')
                GROUP BY ConnectionId
             )
             SELECT c.Id,c.Revision,json_extract(c.Body,'$.Driver'),json_extract(c.Body,'$.DisplayName'),
                    COALESCE(u.HasModel=0,0)
             FROM Current c LEFT JOIN Uses u ON u.ConnectionId=c.Id
             WHERE c.Kind='Instances' ORDER BY c.Id",
            ConfigurationRemoval::DeletedCondition
        );
        let Rows: Vec<(String, i64, String, Option<String>, bool)> = sqlx::query_as(&Query)
            .fetch_all(&self.Pool)
            .await
            .map_err(Database)?;
        Rows.into_iter()
            .map(|(Id, Revision, Driver, DisplayName, Specialized)| {
                Ok((
                    ServiceIdentity {
                        Id,
                        Revision: Revision.try_into().map_err(Database)?,
                        Driver,
                        DisplayName,
                    },
                    Specialized,
                ))
            })
            .collect()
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
    /// The configuration `Reference` of `Kind` resolves to, decoded.
    pub(crate) async fn TypedConfig<T: DeserializeOwned>(
        &self,
        Kind: &str,
        Reference: &ConfigRef,
    ) -> Result<T> {
        serde_json::from_value(self.ResolvedConfig(Kind, Reference).await?).map_err(Database)
    }
    pub(super) async fn PromptDefinition(&self, Reference: &PromptRef) -> Result<PromptDefinition> {
        let Revision = self.ResolvedRevision("Prompts", &Reference.Id).await?;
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
        ArmillaryServerPorts::Prompts::Render(&Prompt, Reference.Language.as_deref(), Values)
            .map_err(|E| E.Param("Purpose", Purpose))
    }
    /// Renders a prompt binding: nothing for `None`, the referenced prompt, or
    /// the composed parts with their documents read from `Documents`.
    pub(super) async fn ResolveBinding(
        &self,
        Binding: &PromptBinding,
        Values: &BTreeMap<String, String>,
        Purpose: &str,
        Documents: &dyn ArmillaryServerPorts::Prompts::PromptDocuments,
    ) -> Result<Option<PromptSnapshot>> {
        let Required = || Fault::New("Prompt.Required", "Prompt reference is missing");
        match Binding.Mode {
            PromptMode::None => Ok(None),
            PromptMode::Reference => {
                let Reference = Binding.Reference.as_ref().ok_or_else(Required)?;
                Ok(Some(self.ResolvePrompt(Reference, Values, Purpose).await?))
            }
            PromptMode::Compose => {
                let Parts = Binding.Parts.as_ref().ok_or_else(Required)?;
                let mut Texts = Vec::new();
                let mut Frozen = Vec::new();
                let mut Variables = BTreeMap::new();
                for Part in Parts {
                    match (&Part.Prompt, &Part.Document) {
                        (Some(Reference), None) => {
                            let Rendered = self.ResolvePrompt(Reference, Values, Purpose).await?;
                            Variables.extend(Rendered.Variables);
                            Texts.push(Rendered.Content);
                            Frozen.push(PromptPartSnapshot {
                                Prompt: Rendered.Reference,
                                Document: None,
                            });
                        }
                        (None, Some(Document)) => {
                            ArmillaryServerPorts::Prompts::DocumentPath(
                                &Document.Base.Id,
                                &Document.Path,
                            )?;
                            let Base = self.Exact("CapabilityBindings", &Document.Base).await?;
                            Texts.push(String::new());
                            Frozen.push(PromptPartSnapshot {
                                Prompt: None,
                                Document: Some(PromptDocumentSnapshot {
                                    Base,
                                    Path: Document.Path.clone(),
                                    Sha256: String::new(),
                                }),
                            });
                        }
                        _ => return Err(Required()),
                    }
                }
                // A frozen Session keeps the documents it read, when its parts
                // still come from the same sources.
                if let Some(Prompt) = Documents.Frozen(Purpose) {
                    let Same = Prompt.Parts.as_ref().is_some_and(|Parts| {
                        Parts.len() == Frozen.len()
                            && Parts.iter().zip(&Frozen).all(|(Kept, Now)| {
                                Kept.Prompt == Now.Prompt
                                    && Kept.Document.as_ref().map(|D| (&D.Base, &D.Path))
                                        == Now.Document.as_ref().map(|D| (&D.Base, &D.Path))
                            })
                    });
                    if !Same {
                        return Err(Fault::New(
                            "Snapshot.Mismatch",
                            "Pinned prompt parts have changed",
                        )
                        .Param("Purpose", Purpose));
                    }
                    return Ok(Some(Prompt.clone()));
                }
                for (Part, Text) in Frozen.iter_mut().zip(Texts.iter_mut()) {
                    if let Some(Document) = &mut Part.Document {
                        let Base = ConfigRef {
                            Id: Document.Base.Id.clone(),
                        };
                        let (_, Content) = Documents.Read(&Base, &Document.Path).await?;
                        if Content.len() > ArmillaryServerPorts::Prompts::DocumentBytes {
                            return Err(ArmillaryServerPorts::Prompts::DocumentFault(
                                &Base.Id,
                                &Document.Path,
                                "The document exceeds its limit",
                            )
                            .Param("Limit", ArmillaryServerPorts::Prompts::DocumentBytes));
                        }
                        Document.Sha256 = Digest(Content.as_bytes());
                        *Text = Content;
                    }
                }
                let Content = ArmillaryServerPorts::Prompts::Join(&Texts)?;
                Ok(Some(PromptSnapshot {
                    Reference: None,
                    Parts: Some(Frozen),
                    Sha256: Digest(Content.as_bytes()),
                    Content,
                    Variables,
                }))
            }
        }
    }
    /// What a prompt binding renders now, and the text of each of its parts.
    /// Variables keep their placeholders, as no Session supplies them.
    pub async fn PreviewPrompt(
        &self,
        Binding: &PromptBinding,
        Documents: &dyn ArmillaryServerPorts::Prompts::PromptDocuments,
    ) -> Result<(String, Vec<String>)> {
        let Required = || Fault::New("Prompt.Required", "Prompt reference is missing");
        let Parts = match Binding.Mode {
            PromptMode::None => vec![],
            PromptMode::Reference => vec![PromptPart {
                Prompt: Some(Binding.Reference.clone().ok_or_else(Required)?),
                Document: None,
            }],
            PromptMode::Compose => Binding.Parts.clone().ok_or_else(Required)?,
        };
        let mut Texts = Vec::new();
        for Part in &Parts {
            match (&Part.Prompt, &Part.Document) {
                (Some(Reference), None) => {
                    let Prompt = self.PromptDefinition(Reference).await?;
                    let Values: BTreeMap<String, String> = Prompt
                        .Variables
                        .iter()
                        .map(|Name| (Name.clone(), format!("{{{{{Name}}}}}")))
                        .collect();
                    let Rendered = ArmillaryServerPorts::Prompts::Render(
                        &Prompt,
                        Reference.Language.as_deref(),
                        &Values,
                    )?;
                    Texts.push(Rendered.Content);
                }
                (None, Some(Document)) => {
                    ArmillaryServerPorts::Prompts::DocumentPath(&Document.Base.Id, &Document.Path)?;
                    let Base = ConfigRef {
                        Id: Document.Base.Id.clone(),
                    };
                    Texts.push(Documents.Read(&Base, &Document.Path).await?.1);
                }
                _ => return Err(Required()),
            }
        }
        Ok((ArmillaryServerPorts::Prompts::Join(&Texts)?, Texts))
    }
    pub async fn Resolve(
        &self,
        Reference: &VersionRef,
        Values: &BTreeMap<String, String>,
    ) -> Result<SessionSnapshot> {
        self.ResolveWithLayers(
            Reference,
            Values,
            None,
            &ArmillaryServerPorts::Prompts::NoDocuments,
        )
        .await
    }
    pub async fn ResolveWithLayers(
        &self,
        Reference: &VersionRef,
        Values: &BTreeMap<String, String>,
        Layers: Option<&ArmillaryServerPorts::Layers::Layers>,
        Documents: &dyn ArmillaryServerPorts::Prompts::PromptDocuments,
    ) -> Result<SessionSnapshot> {
        let Body = self
            .StoredConfig("Recipes", &Reference.Id, Reference.Revision)
            .await?;
        self.RecordReferences("Recipes", &Body).await?;
        let mut Recipe: AgentRecipe = serde_json::from_value(Body).map_err(Database)?;
        let Primary = self.PrimaryBinding(&mut Recipe).await?;
        let Binding: ModelBinding = self.TypedConfig("Bindings", &Primary).await?;
        let Instance: BackendInstance = ArmillaryServerPorts::Configuration::BindingInstance(
            self.TypedConfig("Instances", &Binding.Instance).await?,
            None,
        );
        if !Recipe.Prompts.contains_key("System") {
            return Err(Fault::New(
                "Prompt.Required",
                "Recipe must explicitly bind or omit the system prompt",
            ));
        }
        let mut Prompts = BTreeMap::new();
        for (Purpose, Binding) in &Recipe.Prompts {
            if let Some(Prompt) = self
                .ResolveBinding(Binding, Values, Purpose, Documents)
                .await?
            {
                Prompts.insert(Purpose.clone(), Prompt);
            }
        }
        let Settings = Layers
            .map(|Input| Input.Merge(&mut Recipe, &mut Prompts))
            .transpose()?;
        let mut Capabilities = BTreeMap::new();
        for (Alias, Reference) in Recipe.CapabilityBindings.as_ref().into_iter().flatten() {
            let Binding: CapabilityBinding =
                self.TypedConfig("CapabilityBindings", Reference).await?;
            let Capability: CapabilityDefinition = self
                .TypedConfig("Capabilities", &Binding.Capability)
                .await?;
            let Instance: BackendInstance = ArmillaryServerPorts::Configuration::BindingInstance(
                self.TypedConfig("Instances", &Binding.Instance).await?,
                Some(&Binding.Capability.Id),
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
            let Instance = ArmillaryServerPorts::Configuration::BindingInstance(
                self.TypedConfig("Instances", &Binding.Instance).await?,
                None,
            );
            Models.insert(Alias.clone(), ResolvedModel { Binding, Instance });
        }
        let mut Skills = BTreeMap::new();
        for (Alias, Reference) in Recipe.SkillBindings.as_ref().into_iter().flatten() {
            let Skill: SkillDefinition = self.TypedConfig("Skills", Reference).await?;
            ArmillaryServerPorts::Skills::ValidateDefinition(&Skill)?;
            Skills.insert(Alias.clone(), Skill);
        }
        if let Some(Layers) = Layers {
            Skills.extend(Layers.Project.Skills.clone());
        }
        if ArmillaryServerPorts::StableJson::ToVec(&Skills)
            .expect("JSON")
            .len()
            > crate::Limits::SkillSnapshotBytes
        {
            return Err(Fault::New(
                "Skill.SnapshotLimit",
                format!(
                    "Skill snapshot exceeds {}",
                    ArmillaryServerPorts::Limits::ByteSize(crate::Limits::SkillSnapshotBytes)
                ),
            ));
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
        let AgentDefinitions = self
            .ResolveAgentDefinitions(&mut Recipe, Values, Documents)
            .await?;
        let Research = match &Recipe.Research {
            Some(Binding) => Some(self.ResolveResearch(Binding).await?),
            None => None,
        };
        Ok(SessionSnapshot {
            Settings,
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
        Documents: &dyn ArmillaryServerPorts::Prompts::PromptDocuments,
    ) -> Result<BTreeMap<String, ResolvedAgentDefinition>> {
        let mut AgentDefinitions = BTreeMap::new();
        if let Some(Bindings) = Recipe.Agents.as_ref().map(|Policy| Policy.Bindings.clone()) {
            for (Alias, Reference) in &Bindings {
                let Definition: AgentDefinition = self.TypedConfig("Agents", Reference).await?;
                let Model = self.RouteFirstModel(&Definition.ModelRoute).await?;
                MapAgentRoute(Recipe, &Model, &Definition.ModelRoute)?;
                let Binding: ModelBinding = self.TypedConfig("Bindings", &Model).await?;
                let Instance: BackendInstance =
                    ArmillaryServerPorts::Configuration::BindingInstance(
                        self.TypedConfig("Instances", &Binding.Instance).await?,
                        None,
                    );
                let Prompt = self
                    .ResolveBinding(
                        &Definition.Prompt,
                        Values,
                        &format!("Agent:{Alias}"),
                        Documents,
                    )
                    .await
                    .map_err(|Error| Error.Param("Agent", Alias.clone()))?;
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
                    Some(Binding) => {
                        self.ResolveBinding(
                            Binding,
                            Values,
                            &format!("SourceMemoryPrompt:{Alias}"),
                            Documents,
                        )
                        .await?
                    }
                    None => None,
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

pub(super) async fn AppendConfig(
    Transaction: &mut Transaction<'_, Sqlite>,
    Kind: &str,
    Key: &str,
    Revision: u64,
    Body: &Value,
) -> Result<()> {
    if Kind=="Recipes" && Body.get("Phones").is_none() && sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT 1 FROM Configs WHERE Kind='Recipes' AND Id=? AND json_type(Body,'$.Phones') IS NOT NULL)").bind(Key).fetch_one(&mut **Transaction).await.map_err(Database)?{
        return Err(Fault::New("Config.Invalid","Upgrade the editor or explicitly clear Phones"))
    }
    sqlx::query("INSERT INTO Configs(Kind,Id,Revision,Body) VALUES(?,?,?,?)")
        .bind(Kind)
        .bind(Key)
        .bind(Revision as i64)
        .bind(Encode(Body)?)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Ok(())
}
