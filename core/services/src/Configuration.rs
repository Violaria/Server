//! Publication validates configuration data without inference or resource allocation.
use crate::*;
pub(crate) mod CompactionPreferences;
mod Documents;
mod Freeze;
pub(crate) use Freeze::SessionChoice;
mod Index;
pub(crate) mod RecipeCatalog;
mod Routes;
mod Services;
pub(crate) mod SessionConfiguration;
mod Stage;

#[derive(Clone)]
pub(super) struct Sources {
    pub Driver: Arc<ModelDrivers>,
    pub Tools: Arc<Agents::AgentTools>,
    pub Capabilities: Arc<Capabilities>,
    pub Research: Arc<Research::Research>,
    pub Hooks: Arc<Hooks::Hooks>,
    pub Workflows: Arc<Workflows::Workflows>,
    pub Notes: Arc<Knowledge::Notes::Notes>,
}

pub struct ConfigurationService {
    Store: Store,
    Identity: Arc<IdentityService>,
    HostId: String,
    DataDir: PathBuf,
    Driver: Arc<ModelDrivers>,
    Tools: Arc<Agents::AgentTools>,
    Capabilities: Arc<Capabilities>,
    Research: Arc<Research::Research>,
    Hooks: Arc<Hooks::Hooks>,
    Workflows: Arc<Workflows::Workflows>,
    Notes: Arc<Knowledge::Notes::Notes>,
    StageGate: Mutex<()>,
    CompactionGate: Mutex<()>,
}
impl ConfigurationService {
    pub(super) fn New(
        Store: Store,
        Identity: Arc<IdentityService>,
        HostId: String,
        DataDir: PathBuf,
        Sources: Sources,
    ) -> Self {
        let Sources {
            Driver,
            Tools,
            Capabilities,
            Research,
            Hooks,
            Workflows,
            Notes,
        } = Sources;
        Self {
            Store,
            Identity,
            HostId,
            DataDir,
            Driver,
            Tools,
            Capabilities,
            Research,
            Hooks,
            Workflows,
            Notes,
            StageGate: Mutex::new(()),
            CompactionGate: Mutex::new(()),
        }
    }
}

fn ChatRoute(Route: &GatewayRoute) -> Result<()> {
    if !Route.Requirements.Capabilities.iter().any(|C| C == "Chat")
        || !Route
            .Candidates
            .iter()
            .all(|C| matches!(C.Target, GatewayTargetRef::Model(_)))
    {
        return Err(Fault::New(
            "Binding.Capability",
            "The selected route must serve chat models",
        )
        .Param("Route", Route.Id.as_str()));
    }
    Ok(())
}

impl ConfigurationService {
    async fn RequireChatRoute(&self, Reference: &ConfigRef) -> Result<()> {
        let Route = ArmillaryGateway::ResolveRoute(
            &self.Store,
            Some(ArmillaryGateway::RouteSelector::Reference(Reference)),
            "Session",
            None,
        )
        .await?
        .Route;
        ChatRoute(&Route)
    }
    /// The tokens of the Recipe's summary prompt, counted on the high side as
    /// the UTF-8 estimate counts them: three bytes to a token.
    pub(crate) async fn SummaryPromptTokens(&self, Recipe: &AgentRecipe) -> Result<u64> {
        let Some(Reference) = Recipe
            .Prompts
            .get("Compact")
            .and_then(|Binding| Binding.Reference.as_ref())
        else {
            return Ok(0);
        };
        let Prompt: PromptDefinition = Decode(
            &self
                .Store
                .ResolvedConfig(
                    "Prompts",
                    &ConfigRef {
                        Id: Reference.Id.clone(),
                    },
                )
                .await?,
        )?;
        let (_, Body) =
            ArmillaryServerPorts::Prompts::Select(&Prompt, Reference.Language.as_deref())?;
        Ok((Body.len() as u64).div_ceil(3))
    }
    async fn ValidateRecipeBody(&self, Body: &Value) -> Result<()> {
        let Recipe: AgentRecipe = Decode(Body)?;
        let Route = &Recipe.ModelRoute;
        self.RequireChatRoute(Route).await?;
        for Mapping in Recipe.ModelRoutes.iter().flatten() {
            self.RequireChatRoute(&Mapping.Route).await?;
        }
        for (Alias, Binding) in Recipe.ModelBindings.iter().flatten() {
            if !Recipe
                .ModelRoutes
                .iter()
                .flatten()
                .any(|Mapping| &Mapping.ModelBinding == Binding)
            {
                return Err(Fault::New(
                    "Gateway.ModelRoute",
                    "A workflow model alias requires a configured route",
                )
                .Param("Alias", Alias.as_str()));
            }
        }
        if let Some(Policy) = &Recipe.Compaction
            && let Some(Route) = &Policy.SummaryRoute
        {
            let Frozen = self.FreezeSummaryRoute(Route).await?;
            // A chunked summary splits its source and needs no single window.
            if Policy.Chunked.is_none() {
                let Required = Policy
                    .MaxSummaryTokens
                    .saturating_add(self.SummaryPromptTokens(&Recipe).await?);
                for Target in &Frozen.Targets {
                    if let GatewayFrozenTarget::Model(Target) = Target
                        && Target.Model.Binding.ContextTokens < Required
                    {
                        return Err(Fault::New(
                            "Compaction.SummaryWindow",
                            "A candidate of the summary Route cannot hold the summary and its prompt in its context window",
                        )
                        .Param("Route", Route.Id.as_str())
                        .Param("Binding", Target.Model.Binding.Id.as_str())
                        .Param("ContextTokens", Target.Model.Binding.ContextTokens)
                        .Param("RequiredTokens", Required));
                    }
                }
            }
        }
        if let Some(Binding) = &Recipe.Research {
            let mut Resolved = self.Store.ResolveResearch(Binding).await?;
            self.Research.PinBinding(Binding, &mut Resolved)?;
        }
        if let Some(Avatar) = Recipe
            .Display
            .as_ref()
            .and_then(|Display| Display.Avatar.as_ref())
        {
            Documents::CheckAvatar(Avatar)?;
        }
        if Recipe.ProjectFiles.is_some() {
            return Err(Fault::New(
                "Config.Invalid",
                "Project files are chosen by the Global, User and Workspace settings",
            )
            .Param("Field", "ProjectFiles"));
        }
        for (Purpose, Binding) in &Recipe.Prompts {
            self.CheckComposition(Purpose, Binding).await?;
        }
        self.ValidateModelSelection(&Recipe).await
    }
    /// Routes name their candidates by ID, so a new revision of a binding
    /// serves every route that names it: it must meet their requirements.
    async fn ValidateRoutesOf(&self, Binding: &ModelBinding) -> Result<()> {
        use ArmillaryServerPorts::Gateway::GatewayConfigurationStore;
        let Profile = Binding.Recipe.as_ref().map(|Recipe| &Recipe.Profile);
        let mut After = None;
        loop {
            let Page = self
                .Store
                .GatewayConfigurations(&GatewayConfigListRequest {
                    Kind: ArmillaryServerPorts::Gateway::Kinds::Routes.into(),
                    Limit: ArmillaryProtocol::LimitListPage,
                    AfterId: After.take(),
                })
                .await?;
            for Item in Page.Items {
                let GatewayConfiguration::Routes(Route) = Item else {
                    continue;
                };
                let Route = Route.Value;
                let Named = Route.Candidates.iter().any(|Candidate| {
                    matches!(&Candidate.Target, GatewayTargetRef::Model(Target) if Target.Reference.Id == Binding.Id)
                });
                if !Named {
                    continue;
                }
                let Requirements = &Route.Requirements;
                let Unmet = Requirements
                    .Capabilities
                    .iter()
                    .any(|Capability| !Binding.Capabilities.contains(Capability))
                    || (!Requirements.Profiles.is_empty()
                        && Profile.is_none_or(|Profile| !Requirements.Profiles.contains(Profile)));
                if Unmet {
                    return Err(Fault::New(
                        "Config.Invalid",
                        "The binding no longer meets the requirements of a route that names it",
                    )
                    .Param("Route", Route.Id));
                }
            }
            match Page.NextId {
                Some(Next) => After = Some(Next),
                None => return Ok(()),
            }
        }
    }

    pub(crate) async fn ValidateConfiguration(&self, Kind: &str, Body: &Value) -> Result<()> {
        let Wire = ArmillaryServerPorts::Configuration::WireType(Kind)?;
        ArmillaryProtocol::ValidateDocument(Wire, Body)
            .map_err(|Error| Fault::New("Config.Invalid", Error))?;
        match Kind {
            "ResearchScopes" => self.Research.ValidateScope(&Decode(Body)?)?,
            "SearchInstances" => {
                let Instance: WebSearchInstance = Decode(Body)?;
                let Scope = Decode(
                    &self
                        .Store
                        .ResolvedConfig("ResearchScopes", &Instance.Scope)
                        .await?,
                )?;
                self.Research.ValidateInstance(&Instance, &Scope)?;
            }
            "SearchRecipes" => {
                let Resolved = self.Store.ResolveWebSearch(Decode(Body)?).await?;
                self.Research.ValidateSearch(&Resolved)?;
            }
            "WorkspaceSettings" => {
                let Layer: SettingsLayer = Decode(Body)?;
                if !self.Tools.Workspaces.contains_key(&Layer.Id) {
                    return Err(Fault::New("Config.Invalid", "Unknown settings workspace")
                        .Param("Workspace", Layer.Id));
                }
            }
            "Recipes" => self.ValidateRecipeBody(Body).await?,
            "RecipeFamilies" => {
                for Recipe in ArmillaryStore::FamilyRecipes(Body)?.values() {
                    self.ValidateRecipeBody(Recipe).await?;
                }
            }
            "Agents" => {
                let Definition: AgentDefinition = Decode(Body)?;
                let Route = &Definition.ModelRoute;
                self.RequireChatRoute(Route).await?;
                ArmillaryServerPorts::Agents::ValidateDefinition(&Definition)?;
                ArmillaryServerPorts::Agents::ValidateToolScopes(
                    &Definition,
                    &self.Tools.Describe(),
                )?;
            }
            "MemoryArchives" => {
                let Archive: MemoryArchiveDefinition = Decode(Body)?;
                if Archive.Identity.Authority != self.HostId
                    || Archive.MaxSourceBytes > Archive.MaxTotalBytes
                {
                    return Err(Fault::New(
                        "Memory.ArchiveConfig",
                        "Archive authority or limits do not match this Host",
                    ));
                }
                let (Spec, _) = self.ConfiguredIndex(&Archive).await?;
                Spec.Validate()?;
                for Workspace in &Archive.WorkspaceIds {
                    if !self.Identity.HostWorkspace(Workspace) {
                        return Err(Fault::New(
                            "Memory.Workspace",
                            "Archive workspace is not authorized by this Host",
                        ));
                    }
                }
            }
            "Hooks" => self.Hooks.Validate(&Decode(Body)?).await?,
            "Skills" => ArmillaryServerPorts::Skills::ValidateDefinition(&Decode(Body)?)?,
            "Workflows" => {
                self.Workflows.Registry.Validate(&Decode(Body)?, None)?;
            }
            "Instances" => {
                let Instance: BackendInstance = Decode(Body)?;
                if ArmillaryServerPorts::Configuration::Internal(&Instance.Driver) {
                    return Err(Fault::New("Driver.Missing", "Driver is not registered")
                        .Param("Driver", Instance.Driver.as_str()));
                }
                self.CheckServiceRevision(&Instance).await?;
                // The driver and each implementation it serves a capability
                // through check the instance with the parameters they read.
                let Own =
                    ArmillaryServerPorts::Configuration::BindingInstance(Instance.clone(), None);
                if self.Driver.Contains(&Own.Driver) {
                    self.Driver.ValidateInstance(&Own)?;
                } else {
                    self.Capabilities.ValidateInstance(&Own)?;
                }
                for (Driver, Capability, ..) in ArmillaryServerPorts::Configuration::Implementations
                {
                    if *Driver == Instance.Driver {
                        self.Capabilities.ValidateInstance(
                            &ArmillaryServerPorts::Configuration::BindingInstance(
                                Instance.clone(),
                                Some(Capability),
                            ),
                        )?;
                    }
                }
                // The newest capability bindings on the instance stay served by its driver.
                let mut Newest = BTreeMap::new();
                for Body in self.Store.Configs("CapabilityBindings").await? {
                    Newest.insert(Body["Id"].to_string(), Body);
                }
                for Body in Newest.values() {
                    if Body["Instance"]["Id"] == Instance.Id.as_str() {
                        self.Serves(
                            &Instance.Driver,
                            Body["Capability"]["Id"].as_str().ok_or_else(|| {
                                Fault::New("Config.Invalid", "Missing capability ID")
                            })?,
                        )?;
                    }
                }
                if let Some(Schema) = self
                    .Drivers()
                    .Items
                    .into_iter()
                    .find(|Driver| Driver.Id == Instance.Driver.as_str())
                    .and_then(|DriverManifest| DriverManifest.InstanceParametersSchema)
                {
                    Parameters(&self.Capabilities, &Schema, &Instance.Parameters)?;
                }
            }
            "Bindings" => {
                let Binding: ModelBinding = Decode(Body)?;
                // The binding is checked against the newest revision of its instance.
                let Instance: BackendInstance = Decode(
                    &self
                        .Store
                        .ResolvedConfig("Instances", &Binding.Instance)
                        .await?,
                )?;
                let Instance = ArmillaryServerPorts::Configuration::BindingInstance(Instance, None);
                self.Driver.ValidateBinding(&Instance, &Binding)?;
                self.ProbedSupport(&Instance, &Binding).await?;
                self.ValidateRoutesOf(&Binding).await?;
                if let Some(Schema) = self
                    .Driver
                    .Manifests()
                    .into_iter()
                    .find(|Manifest| Manifest.Id == Instance.Driver)
                    .and_then(|Manifest| Manifest.ModelParametersSchema)
                {
                    Parameters(&self.Capabilities, &Schema, &Binding.Parameters)?;
                }
            }
            "CapabilityBindings" => {
                let Binding: CapabilityBinding = Decode(Body)?;
                let Capability = Decode(
                    &self
                        .Store
                        .ResolvedConfig("Capabilities", &Binding.Capability)
                        .await?,
                )?;
                let Instance: BackendInstance = Decode(
                    &self
                        .Store
                        .ResolvedConfig("Instances", &Binding.Instance)
                        .await?,
                )?;
                self.Serves(&Instance.Driver, &Binding.Capability.Id)?;
                let Instance = ArmillaryServerPorts::Configuration::BindingInstance(
                    Instance,
                    Some(&Binding.Capability.Id),
                );
                self.Capabilities
                    .ValidateBinding(Binding, Capability, Instance)?;
            }
            _ => {}
        }
        Ok(())
    }
}
impl ConfigurationService {
    /// A capability binding's instance driver must serve its capability, by
    /// itself or through one of its implementations.
    fn Serves(&self, Driver: &str, Capability: &str) -> Result<()> {
        let Served = ArmillaryServerPorts::Configuration::Implementation(Driver, Capability)
            .is_some()
            || self.Capabilities.Manifests().iter().any(|Manifest| {
                Manifest.Id == Driver && Manifest.Capabilities.iter().any(|Id| Id == Capability)
            });
        if Served {
            return Ok(());
        }
        Err(Fault::New(
            "Binding.CapabilityUnsupported",
            "The instance driver does not serve this capability",
        )
        .Param("Driver", Driver)
        .Param("Capability", Capability))
    }
}
fn Decode<T: serde::de::DeserializeOwned>(Value: &Value) -> Result<T> {
    serde_json::from_value(Value.clone())
        .map_err(|Error| Fault::New("Config.Invalid", Error.to_string()))
}
fn Parameters(Capabilities: &Capabilities, Schema: &Value, Value: &Value) -> Result<()> {
    Capabilities
        .Validator(Schema)?
        .validate(Value)
        .map_err(|Error| {
            Fault::New(
                "Config.Parameters",
                "Parameters do not match the selected schema",
            )
            .Param("Path", Error.instance_path.to_string())
        })
}

impl ConfigurationService {
    /// The primary-model choices an Agent Recipe offers must be Routes of chat
    /// models, and its pinned controls must be valid for every model a
    /// Session can end up with.
    async fn ValidateModelSelection(&self, Recipe: &AgentRecipe) -> Result<()> {
        let mut Choices = Vec::new();
        for Id in &crate::RecipeCatalog::OfferedRoutes(Recipe) {
            let Route = ArmillaryGateway::ResolveRoute(
                &self.Store,
                Some(ArmillaryGateway::RouteSelector::Name(Id)),
                "Session",
                None,
            )
            .await?
            .Route;
            ChatRoute(&Route)?;
            if Route.Id != *Id {
                return Err(Fault::New(
                    "Config.Invalid",
                    "Model selection names Routes by ID, not alias",
                )
                .Param("Route", Id.clone()));
            }
            let mut Bindings = Vec::new();
            for Candidate in &Route.Candidates {
                let GatewayTargetRef::Model(Target) = &Candidate.Target else {
                    return Err(Fault::New(
                        "Gateway.ModelRoute",
                        "A selectable Route must contain only models",
                    )
                    .Param("Route", Id.clone()));
                };
                let Binding: ModelBinding = Decode(
                    &self
                        .Store
                        .ResolvedConfig("Bindings", &Target.Reference)
                        .await?,
                )?;
                if !Binding
                    .Capabilities
                    .iter()
                    .any(|Capability| Capability == "Chat")
                {
                    return Err(Fault::New(
                        "Binding.Capability",
                        "A selectable Route's models must declare chat capability",
                    )
                    .Param("Route", Id.clone()));
                }
                Bindings.push(Binding);
            }
            Choices.push(Bindings);
        }
        let Some(Pinned) = &Recipe.PinnedControls else {
            return Ok(());
        };
        for Binding in Choices.iter().flatten() {
            let Declarations = Binding
                .Recipe
                .as_ref()
                .and_then(|Recipe| Recipe.Controls.as_ref());
            ArmillaryServerPorts::ModelControls::ValidateValues(Declarations, Pinned)?;
        }
        Ok(())
    }
}

impl ConfigurationService {
    /// Rename a recipe family or branch. Triggers whose dependencies were current
    /// before the rename stay current after it.
    pub async fn RenameRecipe(&self, Request: RecipeRename) -> Result<Value> {
        let Renaming = ArmillaryStore::RecipeRenaming {
            Family: Request.Family,
            Branch: Request.Branch,
            Name: Request.Name,
        };
        let mut Current = Vec::new();
        for Row in self.Store.ScanTriggers().await? {
            let Ok(View) = Row.Record else { continue };
            if Renaming.Apply(&View.Definition.Recipe.Id).is_none() {
                continue;
            }
            if let Ok((_, Digest)) = self
                .TriggerSnapshot(&View.Definition, "triggerDependency")
                .await
                && Digest == View.DependencyDigest
            {
                Current.push(Row.Key);
            }
        }
        let Family = self
            .Store
            .RenameRecipe(&Renaming, Request.ExpectedRevision)
            .await?;
        for Key in Current {
            let View = self.Store.Trigger(&Key).await?;
            if let Ok((_, Digest)) = self
                .TriggerSnapshot(&View.Definition, "triggerDependency")
                .await
            {
                self.Store
                    .SetTriggerDigest(&Key, View.Definition.Revision, &Digest)
                    .await?;
            }
        }
        Ok(Family)
    }
}

impl ConfigurationService {
    /// Refuses a provider tool or medium the last probe of the binding's
    /// instance revision reported unsupported for its model. What the probe
    /// did not report, and an instance never probed, stay available.
    async fn ProbedSupport(
        &self,
        Instance: &BackendInstance,
        Binding: &ModelBinding,
    ) -> Result<()> {
        use ArmillaryServerPorts::Gateway::Ledger::GatewayLedger;
        let Reference = VersionRef {
            Id: Instance.Id.clone(),
            Revision: Instance.Revision,
        };
        let Timestamp = chrono::Utc::now().timestamp_millis().max(0) as u64;
        let Health = self.Store.GatewayHealth(&Reference, Timestamp).await?;
        if Instance.Driver == "Armillary" {
            let Imported = Health
                .State
                .ProbedModels
                .as_ref()
                .filter(|P| P.InstanceRevision == Instance.Revision)
                .and_then(|P| {
                    P.Details
                        .as_ref()?
                        .get(&Binding.ProviderModel)?
                        .Contract
                        .as_ref()
                })
                .ok_or_else(|| {
                    Fault::New(
                        "Model.Contract",
                        "Probe the remote Host before connecting a model",
                    )
                })?;
            // Browser JSON serializes an integral control bound (1.0) as 1.
            // Compare typed bounds and keep every grant, term and revision exact.
            let Submitted: ArmillaryProtocol::ModelContract =
                Decode(&Binding.Parameters["Contract"])?;
            if Imported != &Submitted {
                return Err(Fault::New(
                    "Model.Contract",
                    "Binding must match the latest remote contract",
                ));
            }
        }
        let Some(Reported) = Health
            .State
            .ProbedModels
            .filter(|Probed| Probed.InstanceRevision == Instance.Revision)
            .and_then(|Probed| Probed.Capabilities)
            .and_then(|Capabilities| Capabilities.get(&Binding.ProviderModel).cloned())
        else {
            return Ok(());
        };
        for Tool in Binding.Parameters["tools"].as_array().into_iter().flatten() {
            let Some(Name) = DeclaredToolName(Tool) else {
                continue;
            };
            if Reported["NativeTools"][Name] == false {
                return Err(Fault::New(
                    "Binding.NativeToolUnsupported",
                    "The model does not support this provider tool",
                )
                .Param("Tool", Name)
                .Param("Model", Binding.ProviderModel.as_str()));
            }
        }
        for Medium in &Binding.Capabilities {
            if Reported["Media"][Medium.as_str()] == false {
                return Err(Fault::New(
                    "Binding.MediaUnsupported",
                    "The model does not accept this medium",
                )
                .Param("Medium", Medium.as_str())
                .Param("Model", Binding.ProviderModel.as_str()));
            }
        }
        Ok(())
    }
}

/// The grant name of a provider tool declaration: its `name`, else its
/// `type`, else the single key of a declaration such as `{"googleSearch":{}}`.
fn DeclaredToolName(Tool: &Value) -> Option<&str> {
    Tool["name"]
        .as_str()
        .or_else(|| Tool["type"].as_str())
        .or_else(|| {
            Tool.as_object()
                .filter(|Fields| Fields.len() == 1)
                .and_then(|Fields| Fields.keys().next())
                .map(String::as_str)
        })
}
impl ConfigurationService {
    pub async fn Configs(&self, Kind: &str) -> Result<Vec<Value>> {
        self.Store.Configs(Kind).await
    }
    pub async fn Config(&self, Kind: &str, Id: &str, Revision: u64) -> Result<Value> {
        self.Store.Config(Kind, Id, Revision).await
    }
    /// Deletes a configuration at its current revision on behalf of `caller`.
    pub async fn DeleteConfig(
        &self,
        Caller: &Caller,
        Kind: &str,
        Id: &str,
        Expected: u64,
    ) -> Result<ConfigDeletion> {
        Caller.RequireScope(&Scope::ConfigurationWrite)?;
        let Actor = match Caller {
            Caller::LocalOwner => None,
            Caller::Principal { Id, .. } => Some(Id.as_str()),
        };
        let Deleted = self.Store.DeleteConfig(Kind, Id, Expected, Actor).await?;
        self.FollowConfig(Kind).await?;
        Ok(Deleted)
    }
    async fn CheckPhoneGrants(&self, Caller: &Caller, Recipe: &Value) -> Result<()> {
        let Some(Grants) = Recipe.get("Phones") else {
            return Ok(());
        };
        let Grants: Vec<ArmillaryProtocol::PhoneResourceGrant> =
            serde_json::from_value(Grants.clone())
                .map_err(|_| Fault::New("Config.Invalid", "Invalid phone grants"))?;
        if Grants.is_empty() {
            return Ok(());
        }
        Caller.RequireScope(&Scope::PhonesRead)?;
        Caller.RequireScope(&Scope::PhonesUse)?;
        let Rows = self.Store.PhoneResources(Caller.Owner()).await?;
        let mut Seen = std::collections::BTreeSet::new();
        for G in Grants {
            let Denied = || {
                Fault::New(
                    "Phone.Denied",
                    "Phone grant requires a confirmed binding and supported actions",
                )
            };
            Caller.Require(
                ArmillaryServerPorts::Principals::Resource::Phones,
                &G.PhoneId,
                Denied,
            )?;
            let R = Rows
                .iter()
                .find(|R| {
                    R.Phone.PhoneId == G.PhoneId
                        && R.BindingRevision == G.BindingRevision
                        && R.Binding == "Active"
                })
                .ok_or_else(Denied)?;
            let mut Packages = std::collections::BTreeSet::new();
            if !Seen.insert(G.PhoneId)
                || G.Applications.iter().any(|A| {
                    !Packages.insert(&A.Package)
                        || !R.Phone.Applications.iter().any(|Allowed| {
                            Allowed.Package == A.Package
                                && A.Actions
                                    .iter()
                                    .all(|Action| Allowed.Actions.contains(Action))
                        })
                })
            {
                return Err(Denied());
            }
        }
        Ok(())
    }

    pub async fn PublishConfig(
        &self,
        Caller: &Caller,
        Kind: &str,
        Expected: u64,
        Body: Value,
    ) -> Result<Value> {
        Caller.RequireScope(&Scope::ConfigurationWrite)?;
        let mut Body = Body;
        Api::AssignInstanceId(Kind, Expected, &mut Body);
        // A reference that carries a revision is refused before anything resolves it.
        ArmillaryServerPorts::Configuration::RefuseRevisions(Kind, &Body)?;
        ArmillaryProtocol::ValidateDocument(
            ArmillaryServerPorts::Configuration::WireType(Kind)?,
            &Body,
        )
        .map_err(|Error| Fault::New("Config.Invalid", Error))?;
        if Kind == "Recipes" {
            self.CheckPhoneGrants(Caller, &Body).await?;
        }
        if Kind == "RecipeFamilies" {
            for Recipe in ArmillaryStore::FamilyRecipes(&Body)?.values() {
                self.CheckPhoneGrants(Caller, Recipe).await?;
            }
        }
        self.Store.CheckReferences(Kind, &Body).await?;
        self.ValidateConfiguration(Kind, &Body).await?;
        let Published = self.Store.PublishConfig(Kind, Expected, Body).await?;
        self.FollowConfig(Kind).await?;
        Ok(Published)
    }
    /// The text a prompt binding renders now, its documents read from their bases.
    pub async fn PreviewPrompt(
        &self,
        Caller: &Caller,
        Request: &PromptPreviewRequest,
    ) -> Result<PromptPreview> {
        Caller.RequireScope(&Scope::ConfigurationRead)?;
        crate::Api::ValidateInput("PromptPreviewRequest", Request)?;
        let (Content, Parts) = self
            .Store
            .PreviewPrompt(&Request.Binding, &Documents::LiveDocuments(self))
            .await
            .map_err(|Error| Error.Param("Purpose", Request.Purpose.as_str()))?;
        Ok(PromptPreview { Content, Parts })
    }
    /// The files of a knowledge base that a document part of a prompt may name.
    pub async fn ListPromptDocuments(
        &self,
        Caller: &Caller,
        Request: &PromptDocumentsRequest,
    ) -> Result<PromptDocumentList> {
        Caller.RequireScope(&Scope::ConfigurationRead)?;
        crate::Api::ValidateInput("PromptDocumentsRequest", Request)?;
        let (Paths, Truncated) = self.PromptDocumentFiles(&Request.Base).await?;
        Ok(PromptDocumentList { Paths, Truncated })
    }
    /// One entry per driver: the capabilities a driver serves through its
    /// implementations and the instance parameters they read join its own.
    pub fn Drivers(&self) -> DriverCatalog {
        let mut Items = self.Driver.Manifests();
        Items.extend(self.Capabilities.Manifests());
        let Registered = Items.clone();
        for Item in &mut Items {
            for (Driver, Capability, Implementation, _) in
                ArmillaryServerPorts::Configuration::Implementations
            {
                let Some(Manifest) = Registered
                    .iter()
                    .find(|Manifest| *Driver == Item.Id && Manifest.Id == *Implementation)
                else {
                    continue;
                };
                if !Item.Capabilities.iter().any(|Id| Id == Capability) {
                    Item.Capabilities.push((*Capability).into());
                }
                let Properties = Manifest
                    .InstanceParametersSchema
                    .as_ref()
                    .and_then(|Schema| Schema["properties"].as_object());
                if let (Some(Schema), Some(Properties)) =
                    (Item.InstanceParametersSchema.as_mut(), Properties)
                {
                    for (Name, Property) in Properties {
                        Schema["properties"][Name] = Property.clone();
                    }
                }
            }
        }
        Items.retain(|Manifest| !ArmillaryServerPorts::Configuration::Internal(&Manifest.Id));
        DriverCatalog { Items }
    }
    /// The hooks follow a configuration of `kind` that was published or deleted.
    pub(crate) async fn FollowConfig(&self, Kind: &str) -> Result<()> {
        // A check resolves its decision binding when the hooks are read.
        if matches!(
            Kind,
            "Hooks" | "CapabilityBindings" | "Capabilities" | "Instances"
        ) {
            self.Hooks.Reload().await?;
        }
        Ok(())
    }
}
