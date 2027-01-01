//! Resolve newest references once, or reconstruct the exact stored revisions.
use super::*;
use ArmillaryServerPorts::Digest;
use ArmillaryServerPorts::Principals::Resource;
use ArmillaryTools::Folders::{Browser, Editor, Notebook, Notice};

/// What a client chose for a new Session: the Recipe, the workspace, and the
/// model and control values that override the Recipe's.
#[derive(Clone, Copy)]
pub(crate) struct SessionChoice<'a> {
    pub Recipe: &'a VersionRef,
    pub Workspace: &'a str,
    pub Model: Option<&'a str>,
    pub Controls: Option<&'a ArmillaryServerPorts::ModelControls::ControlValues>,
}
impl ConfigurationService {
    pub(crate) fn ValidateSnapshot(&self, Snapshot: &SessionSnapshot) -> Result<()> {
        if let Some(Name) = &Snapshot.Recipe.TimeZone
            && ArmillaryServerPorts::Clock::Zone(Name).is_none()
        {
            return Err(Fault::New("Recipe.TimeZone", "Unknown IANA time zone"));
        }
        ArmillaryServerPorts::ModelResults::Selectors::Validate(Snapshot)?;
        for Selector in Snapshot
            .ModelSelectors
            .iter()
            .flat_map(|ModelSelector| ModelSelector.values())
        {
            self.Driver
                .ValidateBinding(&Selector.Model.Instance, &Selector.Model.Binding)?;
        }
        self.Research.ValidateSnapshot(Snapshot)?;
        ArmillaryServerPorts::Agents::ValidateSnapshot(Snapshot)?;
        self.ValidateModelRoutes(Snapshot)?;
        for Resolved in Snapshot
            .AgentDefinitions
            .as_ref()
            .into_iter()
            .flat_map(|Entries| Entries.values())
        {
            self.Driver
                .ValidateBinding(&Resolved.Model.Instance, &Resolved.Model.Binding)?;
            let mut Role = Snapshot.clone();
            ArmillaryServerPorts::MemoryAccessRules::Install(&mut Role, Resolved)?;
            ArmillaryServerPorts::MemoryCapture::ValidatePolicy(&Role, None, Some(&self.HostId))?;
        }
        ArmillaryServerPorts::Compaction::ValidatePolicy(Snapshot)?;
        ArmillaryServerPorts::SourceContext::Policy(Snapshot)?;
        ArmillaryServerPorts::MemoryCapture::ValidatePolicy(Snapshot, None, Some(&self.HostId))?;
        self.Driver
            .ValidateBinding(&Snapshot.Instance, &Snapshot.Binding)?;
        for Model in Snapshot
            .ModelBindings
            .as_ref()
            .into_iter()
            .flat_map(|ModelBinding| ModelBinding.values())
        {
            self.Driver
                .ValidateBinding(&Model.Instance, &Model.Binding)?;
            if !Model
                .Binding
                .Capabilities
                .iter()
                .any(|Capability| Capability == "Chat")
            {
                return Err(Fault::New(
                    "Binding.Capability",
                    "Auxiliary model must support chat",
                ));
            }
        }
        if ArmillaryServerPorts::StableJson::ToVec(&Snapshot.ModelBindings)
            .expect("JSON")
            .len()
            > crate::Limits::ModelBindingsBytes
        {
            return Err(Fault::New(
                "Workflow.ValueLimit",
                format!(
                    "Auxiliary model snapshots exceed {}",
                    ArmillaryServerPorts::Limits::ByteSize(crate::Limits::ModelBindingsBytes)
                ),
            ));
        }
        self.Workflows.ValidateSnapshot(Snapshot)?;
        if !Snapshot
            .Binding
            .Capabilities
            .iter()
            .any(|Capability| Capability == "Chat")
        {
            return Err(Fault::New(
                "Binding.Capability",
                "Binding does not declare chat capability",
            ));
        }
        let Tools = self.Tools.DescribeFor(Snapshot);
        for Resolved in Snapshot
            .AgentDefinitions
            .as_ref()
            .into_iter()
            .flat_map(|Entries| Entries.values())
        {
            ArmillaryServerPorts::Agents::ValidateToolScopes(&Resolved.Definition, &Tools)?;
        }
        // A search tool with nothing to search is left out of the Session.
        let Idle: Vec<_> = self
            .Tools
            .Describe()
            .into_iter()
            .filter(|Tool| crate::RetrievalTools::Owns(&Tool.Name))
            .map(|Tool| Tool.Name)
            .collect();
        for Name in &Snapshot.Recipe.Permissions.AllowedTools {
            let Some(Tool) = Tools.iter().find(|Tool| &Tool.Name == Name) else {
                // A device tool is left out of a Session in a Host workspace.
                if Idle.contains(Name)
                    || (Snapshot.Folder.is_none()
                        && ArmillaryTools::Folders::DeviceOnly.contains(&Name.as_str()))
                {
                    continue;
                }
                return Err(
                    Fault::New("Tool.Missing", "Recipe references an unavailable tool")
                        .Param("Tool", Name.clone()),
                );
            };
            Tool.Attributes
                .RequireApproval(Name, &Snapshot.Recipe.Permissions.RequireApproval)?;
        }
        for Name in &Snapshot.Recipe.Permissions.RequireApproval {
            if !Snapshot.Recipe.Permissions.AllowedTools.contains(Name) {
                return Err(Fault::New(
                    "Permission.Invalid",
                    "Approval policy references a tool that is not allowed",
                ));
            }
        }
        for Name in Snapshot.Recipe.Permissions.DeferredTools.iter().flatten() {
            if !Snapshot.Recipe.Permissions.AllowedTools.contains(Name) {
                return Err(Fault::New(
                    "Permission.Invalid",
                    "A deferred tool is not an allowed tool",
                )
                .Param("Tool", Name.clone()));
            }
        }
        if Snapshot.Recipe.Budget.MaxTurns > 512
            || Snapshot.Recipe.Budget.TimeoutSeconds > 86400
            || Snapshot.Recipe.Budget.MaxOutputTokens > crate::Limits::RecipeOutputTokens
        {
            return Err(Fault::New(
                "Budget.Invalid",
                "Recipe budget exceeds server limits",
            ));
        }
        Ok(())
    }
    pub(crate) fn PinnedTools(&self, Snapshot: &SessionSnapshot) -> Vec<ToolDefinition> {
        self.Tools
            .DescribeFor(Snapshot)
            .into_iter()
            .filter(|Tool| {
                Snapshot
                    .Recipe
                    .Permissions
                    .AllowedTools
                    .contains(&Tool.Name)
            })
            .collect()
    }
    /// The frozen configuration of a new Session: the Recipe resolved with
    /// the client's model choice, pinned and validated, with the client's
    /// control values checked against the chosen model.
    pub(crate) async fn FreezeSession(
        &self,
        Caller: &Caller,
        Key: &str,
        Recipe: &VersionRef,
        Workspace: &str,
        Model: Option<&str>,
        Controls: Option<&ArmillaryServerPorts::ModelControls::ControlValues>,
    ) -> Result<(SessionSnapshot, Option<VersionRef>)> {
        let Binding = self.Identity.SessionBinding(Caller, Key).await?;
        let Choice = SessionChoice {
            Recipe,
            Workspace,
            Model,
            Controls,
        };
        self.FreezeBoundSession(Caller, Key, Choice, Binding.as_ref())
            .await
    }
    pub(crate) async fn FreezeBoundSession(
        &self,
        Caller: &Caller,
        Key: &str,
        Choice: SessionChoice<'_>,
        Binding: Option<&ArmillaryStore::SandboxBinding>,
    ) -> Result<(SessionSnapshot, Option<VersionRef>)> {
        // Each configuration ID resolves to its newest revision once; the
        // snapshot keeps the revisions so later Runs resolve with them.
        let ((mut Snapshot, Model), Revisions) = ArmillaryStore::References::Resolving(
            BTreeMap::new(),
            self.ResolveSession(Caller, Key, Choice, Binding),
        )
        .await?;
        if let Some(Binding) = Binding {
            self.Identity.CheckBinding(Caller, Binding).await?;
        }
        Snapshot.ConfigurationRevisions = Some(Revisions);
        Ok((Snapshot, Model))
    }
    async fn LoadLayers(
        &self,
        Owner: &str,
        Workspace: &str,
        Key: &str,
        Local: bool,
    ) -> Result<ArmillaryServerPorts::Layers::Layers> {
        let mut Layers = self
            .Store
            .SettingsLayers(Owner, Workspace, Key, None)
            .await?;
        if Local && let Some(Request) = Layers.ProjectRequest()? {
            let Directory = self
                .Tools
                .Workspaces
                .get(Workspace)
                .ok_or_else(|| Fault::New("Workspace.NotAuthorized", "Workspace is unavailable"))?
                .clone();
            Layers.Project =
                tokio::task::spawn_blocking(move || Directory.ProjectSettings(&Request))
                    .await
                    .map_err(|Error| Fault::New("Workspace.Missing", Error.to_string()))?;
        }
        Ok(Layers)
    }
    async fn ResolveSession(
        &self,
        Caller: &Caller,
        Key: &str,
        Choice: SessionChoice<'_>,
        Binding: Option<&ArmillaryStore::SandboxBinding>,
    ) -> Result<(SessionSnapshot, Option<VersionRef>)> {
        let SessionChoice {
            Recipe,
            Workspace,
            Model,
            Controls,
        } = Choice;
        let Current = self.Store.FamilyHead(Recipe).await?;
        let Recipe = match &Current {
            Some(Head) => Head,
            None => Recipe,
        };
        Caller.Require(Resource::Recipes, &Recipe.Id, || {
            Fault::New("Recipe.NotFound", "Agent Recipe does not exist")
                .Param("Recipe", Recipe.Id.clone())
        })?;
        let Folder = if let Some(Binding) = Binding {
            if Binding.Identity.FolderId != Workspace || Binding.PrincipalId != Caller.Owner() {
                return Err(ArmillaryServerPorts::Sandboxes::Unconfirmed());
            }
            Some(
                self.Store
                    .Folder(Workspace)
                    .await?
                    .filter(|F| F.DeviceId == Binding.Identity.DeviceId)
                    .ok_or_else(ArmillaryServerPorts::Sandboxes::Unconfirmed)?,
            )
        } else {
            self.Identity.Placed(Caller, Workspace).await?
        };
        let Values = BTreeMap::from([
            ("sessionId".into(), Key.to_string()),
            ("workspaceId".into(), Workspace.to_string()),
        ]);
        let Layers = self
            .LoadLayers(Caller.Owner(), Workspace, Key, Folder.is_none())
            .await?;
        let mut Snapshot = self
            .Store
            .ResolveWithLayers(
                Recipe,
                &Values,
                Some(&Layers),
                &super::Documents::LiveDocuments(self),
            )
            .await?;
        if Folder.is_some() {
            self.Identity.ReachMemory(Caller, &Snapshot)?;
        }
        let Model = match Model {
            Some(Model) => {
                let Route = self.SelectableRoute(&Snapshot.Recipe, Model).await?;
                Caller.Require(Resource::Models, &Route.Id, || {
                    Fault::New(
                        "Session.ModelNotSelectable",
                        "The Agent Recipe does not offer this model",
                    )
                    .Param("Model", Model)
                })?;
                Routes::ChoosePrimaryRoute(&mut Snapshot, &Route);
                Some(Route)
            }
            None => None,
        };
        ArmillaryServerPorts::MemoryCapture::ValidatePolicy(
            &Snapshot,
            Some(Workspace),
            Some(&self.HostId),
        )?;
        for Resolved in Snapshot
            .AgentDefinitions
            .as_ref()
            .into_iter()
            .flat_map(|Entries| Entries.values())
        {
            let mut Role = Snapshot.clone();
            ArmillaryServerPorts::MemoryAccessRules::Install(&mut Role, Resolved)?;
            ArmillaryServerPorts::MemoryCapture::ValidatePolicy(
                &Role,
                Some(Workspace),
                Some(&self.HostId),
            )?;
        }
        self.Capabilities.Pin(&mut Snapshot).await?;
        self.Research.Pin(&mut Snapshot)?;
        self.PinModelRoutes(&mut Snapshot, Model.as_ref()).await?;
        self.Store.PinModelSelectors(&mut Snapshot, &Values).await?;
        for Name in &Snapshot.Recipe.Permissions.AllowedTools {
            self.Tools.Workers.AuthorizeFor(Name, Workspace)?;
        }
        self.PinPlace(&mut Snapshot, Workspace, Some(&Layers))
            .await?;
        // A bound sandbox Session sees its guest whatever device the guest
        // was paired as; device abilities still come from the Recipe.
        if let Some(Binding) = Binding
            && let Some(Grants) = Snapshot.Recipe.Devices.as_mut()
            && !Grants
                .iter()
                .any(|Grant| Grant.Device == "*" || Grant.Device == Binding.Identity.DeviceId)
        {
            Grants.push(ArmillaryProtocol::RecipeDeviceGrant {
                Device: Binding.Identity.DeviceId.clone(),
                Abilities: Vec::new(),
                Phones: None,
            });
        }
        if let Some(Binding) = Binding
            && (Snapshot.Folder != Folder
                || !crate::DeviceGrants::DeviceGrants::Of(&Snapshot.Recipe)
                    .Sees(&Binding.Identity.DeviceId))
        {
            return Err(ArmillaryServerPorts::Sandboxes::Unconfirmed());
        }
        self.ValidateSnapshot(&Snapshot)?;
        if let Some(Controls) = Controls {
            self.ValidateClientControls(&Snapshot, Controls)?;
        }
        Ok((Snapshot, Model))
    }
    /// Resolves a Session's recipe again with the revisions its snapshot used,
    /// as the snapshot was made.
    pub(crate) async fn Reresolve(
        &self,
        View: &SessionView,
        Snapshot: &SessionSnapshot,
        Values: &BTreeMap<String, String>,
    ) -> Result<SessionSnapshot> {
        // A snapshot frozen before configurations referenced each other by ID
        // holds no revision table; its IDs resolve to the newest revisions.
        let Pinned = match &Snapshot.ConfigurationRevisions {
            Some(Revisions) => Revisions.clone(),
            None => BTreeMap::new(),
        };
        let (mut Resolved, _) = ArmillaryStore::References::Resolving(Pinned, async {
            let Layers = if let Some(Settings) = &Snapshot.Settings {
                let Level = |Name: &str| {
                    Settings
                        .Levels
                        .iter()
                        .find(|Entry| Entry.Level == Name)
                        .ok_or_else(|| Fault::New("Snapshot.Mismatch", "Missing settings level"))
                };
                let mut Layers = self
                    .Store
                    .SettingsLayers(
                        &Level("User")?.Id,
                        &View.WorkspaceId,
                        &Level("Session")?.Id,
                        Some(Settings),
                    )
                    .await?;
                Layers.Project = ArmillaryServerPorts::Layers::Project::Frozen(Settings, Snapshot)?;
                Some(Layers)
            } else {
                None
            };
            let mut Resolved = self
                .Store
                .ResolveWithLayers(
                    &View.Recipe,
                    Values,
                    Layers.as_ref(),
                    &super::Documents::FrozenDocuments::Of(Snapshot),
                )
                .await?;
            if let Some(Route) = &View.Model {
                Routes::ChoosePrimaryRoute(&mut Resolved, Route);
            }
            self.Capabilities.Pin(&mut Resolved).await?;
            self.Research.Pin(&mut Resolved)?;
            // Keep immutable policy revisions; current disable/revocation is checked
            // at admission. A new policy revision does not rewrite an old Session.
            self.RestoreModelRoutes(Snapshot, &mut Resolved).await?;
            // Regenerate every definition and compare the complete resolved snapshot.
            self.PinPlace(&mut Resolved, &View.WorkspaceId, Layers.as_ref())
                .await?;
            Ok(Resolved)
        })
        .await?;
        Resolved
            .ConfigurationRevisions
            .clone_from(&Snapshot.ConfigurationRevisions);
        Ok(Resolved)
    }
    pub(crate) async fn CheckFrozenSession(
        &self,
        Session: &str,
        View: &SessionView,
        Snapshot: &SessionSnapshot,
    ) -> Result<()> {
        // Required revisions must still exist and agree with the pinned snapshot.
        let Values = BTreeMap::from([
            ("sessionId".into(), Session.to_string()),
            ("workspaceId".into(), View.WorkspaceId.clone()),
        ]);
        let mut Resolved = self.Reresolve(View, Snapshot, &Values).await?;
        // The store records branch ancestry at creation; resolving a recipe only
        // regenerates configuration, which has no knowledge of conversation history.
        Resolved.Lineage.clone_from(&Snapshot.Lineage);
        if &Resolved != Snapshot {
            return Err(Fault::New(
                "Snapshot.Mismatch",
                "Pinned configuration or prompt dependency has changed",
            ));
        }
        Ok(())
    }
    /// Pins the tools and the identity of the place a Session works in.
    pub(crate) async fn PinPlace(
        &self,
        Snapshot: &mut SessionSnapshot,
        Workspace: &str,
        Layers: Option<&ArmillaryServerPorts::Layers::Layers>,
    ) -> Result<()> {
        if let Some(Folder) = self.Store.Folder(Workspace).await? {
            Snapshot.WorkspaceFingerprint = Some(ArmillaryServerPorts::Digest(
                format!("{}:{}", Folder.DeviceId, Folder.Path).as_bytes(),
            ));
            Snapshot.Folder = Some(Folder);
            self.FitFolder(Snapshot);
        } else {
            Snapshot.WorkspaceFingerprint = Some(
                self.Tools
                    .Workspaces
                    .get(Workspace)
                    .ok_or_else(|| {
                        Fault::New("Workspace.NotAuthorized", "Pinned workspace is unavailable")
                    })?
                    .Fingerprint()?,
            );
            self.FitWorkspace(Snapshot, Workspace);
        }
        GrantClock(Snapshot);
        if let Some(Layers) = Layers {
            Layers.Restrict(Snapshot);
        }
        Snapshot.ToolDefinitions = self.PinnedTools(Snapshot);
        Ok(())
    }
    /// Leaves out the tools whose MCP server or plugin contribution does not
    /// serve the workspace, so the model is not offered a tool it cannot call.
    fn FitWorkspace(&self, Snapshot: &mut SessionSnapshot, Workspace: &str) {
        let Kept = |Name: &String| self.Tools.GrantedTo(Name, Workspace);
        let Permissions = &mut Snapshot.Recipe.Permissions;
        Permissions.AllowedTools.retain(Kept);
        Permissions.RequireApproval.retain(Kept);
        if let Some(Deferred) = &mut Permissions.DeferredTools {
            Deferred.retain(Kept);
        }
        for Resolved in Snapshot
            .AgentDefinitions
            .iter_mut()
            .flat_map(|Definitions| Definitions.values_mut())
        {
            Resolved.Definition.Tools.retain(Kept);
        }
    }
    /// Leaves out the tools of the Host that a folder does not have.
    fn FitFolder(&self, Snapshot: &mut SessionSnapshot) {
        let Has: std::collections::BTreeSet<String> = self
            .Tools
            .DescribeFor(Snapshot)
            .into_iter()
            .map(|Tool| Tool.Name)
            .collect();
        let Lacks: std::collections::BTreeSet<String> = self
            .Tools
            .Describe()
            .into_iter()
            .map(|Tool| Tool.Name)
            .filter(|Name| !Has.contains(Name) && !crate::RetrievalTools::Owns(Name))
            .collect();
        // A folder mounted read-only holds back the tools that change it or run
        // a command there.
        let Held: std::collections::BTreeSet<String> = match &Snapshot.Folder {
            Some(Folder) if Folder.Mode == Some(ArmillaryProtocol::FolderMode::ReadOnly) => {
                let mut Writable = Snapshot.clone();
                if let Some(Folder) = Writable.Folder.as_mut() {
                    Folder.Mode = None;
                }
                self.Tools
                    .DescribeFor(&Writable)
                    .into_iter()
                    .map(|Tool| Tool.Name)
                    .filter(|Name| !Has.contains(Name))
                    .collect()
            }
            _ => Default::default(),
        };
        let Kept = |Name: &String| !Lacks.contains(Name) && !Held.contains(Name);
        let Permissions = &mut Snapshot.Recipe.Permissions;
        Permissions.AllowedTools.retain(Kept);
        Permissions.RequireApproval.retain(Kept);
        if let Some(Deferred) = &mut Permissions.DeferredTools {
            Deferred.retain(Kept);
        }
        for Resolved in Snapshot
            .AgentDefinitions
            .iter_mut()
            .flat_map(|Definitions| Definitions.values_mut())
        {
            Resolved.Definition.Tools.retain(Kept);
        }
        let Lists = |Tools: &[String], Name: &str| Tools.iter().any(|Listed| Listed == Name);
        let List = |Tools: &mut Vec<String>, Name: &str| {
            if !Lists(Tools, Name) {
                Tools.push(Name.into());
            }
        };
        let Permissions = &mut Snapshot.Recipe.Permissions;
        for Name in ArmillaryServerPorts::Dialogue::Tools {
            List(&mut Permissions.AllowedTools, Name);
            List(&mut Permissions.RequireApproval, Name);
        }
        if Lists(&Permissions.AllowedTools, "Edit") {
            List(&mut Permissions.AllowedTools, Notebook);
            if Lists(&Permissions.RequireApproval, "Edit") {
                List(&mut Permissions.RequireApproval, Notebook);
            }
        }
        if Lists(&Permissions.AllowedTools, "Exec") {
            // A command in a folder is always asked for.
            List(&mut Permissions.RequireApproval, "Exec");
            List(&mut Permissions.AllowedTools, Browser);
            List(&mut Permissions.RequireApproval, Browser);
            List(&mut Permissions.AllowedTools, Editor);
            List(&mut Permissions.AllowedTools, Notice);
        }
    }
    pub(crate) async fn TriggerSnapshot(
        &self,
        Definition: &TriggerDefinition,
        Session: &str,
    ) -> Result<(SessionSnapshot, String)> {
        let Owner = self.Store.TriggerOwner(&Definition.Id).await?;
        self.TriggerSnapshotFor(Definition, Session, &Owner).await
    }
    pub(crate) async fn TriggerSnapshotFor(
        &self,
        Definition: &TriggerDefinition,
        Session: &str,
        Owner: &str,
    ) -> Result<(SessionSnapshot, String)> {
        // Each configuration ID resolves once; the snapshot keeps the revisions.
        let (mut Snapshot, Revisions) = ArmillaryStore::References::Resolving(
            BTreeMap::new(),
            self.ResolveTrigger(Definition, Session, Owner),
        )
        .await?;
        Snapshot.ConfigurationRevisions = Some(Revisions);
        let Hash = Digest(&ArmillaryServerPorts::StableJson::ToVec(&Snapshot).expect("JSON"));
        Ok((Snapshot, Hash))
    }
    async fn ResolveTrigger(
        &self,
        Definition: &TriggerDefinition,
        Session: &str,
        Owner: &str,
    ) -> Result<SessionSnapshot> {
        let Workspace = self
            .Tools
            .Workspaces
            .get(&Definition.WorkspaceId)
            .ok_or_else(|| {
                Fault::New(
                    "Workspace.NotAuthorized",
                    "Trigger workspace is unavailable",
                )
            })?;
        let Values = BTreeMap::from([
            ("sessionId".into(), Session.into()),
            ("workspaceId".into(), Definition.WorkspaceId.clone()),
        ]);
        let Recipe = self.Store.Exact("Recipes", &Definition.Recipe).await?;
        let Layers = self
            .LoadLayers(Owner, &Definition.WorkspaceId, Session, true)
            .await?;
        let mut Snapshot = self
            .Store
            .ResolveWithLayers(
                &Recipe,
                &Values,
                Some(&Layers),
                &super::Documents::LiveDocuments(self),
            )
            .await?;
        GrantClock(&mut Snapshot);
        Layers.Restrict(&mut Snapshot);
        self.FitWorkspace(&mut Snapshot, &Definition.WorkspaceId);
        self.Capabilities.Pin(&mut Snapshot).await?;
        self.Research.Pin(&mut Snapshot)?;
        self.PinModelRoutes(&mut Snapshot, None).await?;
        self.Store.PinModelSelectors(&mut Snapshot, &Values).await?;
        Snapshot.ToolDefinitions = self.PinnedTools(&Snapshot);
        Snapshot.WorkspaceFingerprint = Some(Workspace.Fingerprint()?);
        self.ValidateSnapshot(&Snapshot)?;
        if let TriggerAction::Workflow(Action) = &Definition.Action
            && (!crate::Jobs::SubmissionAllowed(&Snapshot.Recipe.Permissions)
                || Snapshot
                    .WorkflowDefinitions
                    .as_ref()
                    .is_none_or(|Defs| !Defs.contains_key(&Action.Workflow)))
        {
            return Err(Fault::New(
                "Trigger.Workflow",
                "Recipe must authorize StartJob and bind the selected workflow",
            ));
        }
        Ok(Snapshot)
    }
}
/// Every Session reads the current time, whether or not its Recipe lists the tool.
fn GrantClock(Snapshot: &mut SessionSnapshot) {
    let Allowed = &mut Snapshot.Recipe.Permissions.AllowedTools;
    if !Allowed
        .iter()
        .any(|Name| Name == ArmillaryServerPorts::Clock::ToolName)
    {
        Allowed.push(ArmillaryServerPorts::Clock::ToolName.into());
    }
}
