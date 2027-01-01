use crate::*;
use serde::{Deserialize, Serialize};

/// Explicit machine-local configuration. No network listener or UI state.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostConfig {
    pub DataDir: PathBuf,
    /// Public name shown by clients when identifying this Host.
    #[serde(default = "HostConfig::DefaultDisplayName")]
    pub DisplayName: String,
    #[serde(default)]
    pub Secrets: BTreeMap<String, PathBuf>,
    #[serde(default)]
    pub Workspaces: BTreeMap<String, PathBuf>,
    #[serde(default)]
    pub Workers: Vec<WorkerConfig>,
    #[serde(default)]
    pub LocalPlugins: Vec<crate::LocalPlugins::LocalPlugin>,
    #[serde(default)]
    pub McpServers: Vec<ArmillaryTools::Mcp::McpConfig>,
    #[serde(default)]
    pub ResearchEgress: BTreeMap<String, crate::ResearchEgress>,
    #[serde(default)]
    pub ReadDescription: String,
    #[serde(default)]
    pub ToolDescriptions: BTreeMap<String, String>,
    #[serde(default)]
    pub Execution: Option<ArmillaryTools::ExecutionConfig>,
    #[serde(default)]
    pub Jobs: Option<crate::JobConfig>,
    /// Git worktrees as Session directories; they need `execution`.
    #[serde(default)]
    pub Worktrees: Option<WorktreesConfig>,
    #[serde(default)]
    pub CapabilityDescription: Option<String>,
    #[serde(default)]
    pub SessionCron: Option<crate::SessionCronConfig>,
    /// The IANA zone the current time is read in when neither the Recipe nor the
    /// person names one; absent, the system's zone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub TimeZone: Option<String>,
    /// Periods of the timed loops; omitted entries keep their defaults.
    #[serde(default)]
    pub Intervals: crate::Intervals,
    /// Days a device's registration lease runs from its last renewal.
    #[serde(default = "HostConfig::DefaultDeviceLeaseDays")]
    pub DeviceLeaseDays: u32,
    /// The most bytes transfers between devices stage on this Host at once.
    #[serde(default = "HostConfig::DefaultTransferQuotaBytes")]
    pub TransferQuotaBytes: u64,
    /// The most shells one Session runs at once.
    #[serde(default = "HostConfig::DefaultShellsPerSession")]
    pub ShellsPerSession: u32,
    /// Optional observation pins, independent of managed instances.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::Sandboxes::ReadInventory"
    )]
    pub SandboxInventory: Option<SandboxInventory>,
}
impl HostConfig {
    fn DefaultDisplayName() -> String {
        "Armillarium".into()
    }
    fn DefaultDeviceLeaseDays() -> u32 {
        90
    }
    fn DefaultShellsPerSession() -> u32 {
        8
    }
    fn DefaultTransferQuotaBytes() -> u64 {
        20 << 30
    }
    /// What sandboxed workers get: the pinned launcher of `execution`, and the
    /// Host's own data, secrets, workspaces and worktree root as paths no worker
    /// may see. Absent without `execution`.
    pub fn WorkerSandbox(&self) -> Option<ArmillaryTools::WorkerSandbox> {
        let Execution = self.Execution.as_ref()?;
        let Protected = std::iter::once(self.DataDir.clone())
            .chain(self.Secrets.values().cloned())
            .chain(self.Workspaces.values().cloned())
            .chain(
                self.Worktrees
                    .as_ref()
                    .and_then(|Worktrees| Worktrees.Root.clone()),
            )
            .collect();
        Some(ArmillaryTools::WorkerSandbox {
            Launcher: Execution.Launcher.clone(),
            Protected,
        })
    }
    pub async fn Read(Path: &Path) -> Result<Self> {
        let Bytes = tokio::fs::read(Path)
            .await
            .map_err(|Error| Fault::New("Config.Host", Error.to_string()))?;
        serde_json::from_slice(&Bytes).map_err(|Error| Fault::New("Config.Host", Error.to_string()))
    }
    pub fn Validate(&self) -> Result<()> {
        if let Some(Inventory) = &self.SandboxInventory {
            crate::Sandboxes::ValidateInventory(Inventory)?;
        }
        let Name = &self.DisplayName;
        if Name.is_empty()
            || Name.trim() != Name
            || Name.chars().count() > 64
            || Name
                .chars()
                .any(|C| C.is_control() || matches!(C, '\u{2028}' | '\u{2029}'))
        {
            return Err(Fault::New(
                "Config.Host",
                "DisplayName must be a single line of 1 to 64 characters without surrounding whitespace",
            ));
        }
        Research::ValidateEgress(&self.ResearchEgress, &self.Secrets)?;
        if self.McpServers.len() > 64 {
            return Err(Fault::New("Mcp.Config", "Too many MCP servers"));
        }
        for Server in &self.McpServers {
            // Validation compiles each schema once and keeps nothing: the registry
            // that serves these servers owns the cache of their compiled schemas.
            Server.Validate(
                &self.Secrets,
                &ArmillaryServerPorts::Schemas::SchemaCache::default(),
            )?;
            if Server
                .Workspaces
                .iter()
                .any(|Id| !self.Workspaces.contains_key(Id))
            {
                return Err(Fault::New(
                    "Mcp.Config",
                    "MCP workspace is not configured in this Host",
                ));
            }
        }
        if self.Secrets.keys().any(|Key| Key.starts_with("managed:")) {
            return Err(Fault::New(
                "Secret.Namespace",
                "Managed credential references cannot be mapped to external files",
            ));
        }
        if let Some(Config) = &self.SessionCron {
            Config.Validate()?;
        }
        self.Intervals.Validate()?;
        // Each tool host bounds the descriptions configured for its own tools.
        type Owns = fn(&str) -> bool;
        let Owners = [
            (
                crate::Skills::Owns as Owns,
                "Skill.Config",
                "Skill description must be nonempty and bounded",
            ),
            (
                crate::ResearchTools::Owns,
                "Research.Config",
                "Research tool descriptions must be nonempty and bounded",
            ),
            (
                crate::RetrievalTools::Owns,
                "Memory.Config",
                "History search description must be nonempty and bounded",
            ),
            (
                Agents::Owns,
                "Agent.Config",
                "Agent tool descriptions must be nonempty and bounded",
            ),
        ];
        for (Owns, Code, Message) in Owners {
            if self.ToolDescriptions.iter().any(|(Name, Description)| {
                Owns(Name)
                    && (Description.trim().is_empty()
                        || Description.len() > crate::Limits::DescriptionBytes)
            }) {
                return Err(Fault::New(Code, Message));
            }
        }
        if let Some(Worktrees) = &self.Worktrees {
            Worktrees.Validate(self.Execution.is_some())?;
        }
        for Path in std::iter::once(&self.DataDir)
            .chain(self.Workspaces.values())
            .chain(self.Secrets.values())
        {
            if !Path.is_absolute() {
                return Err(Fault::New("Server.Path", "Host paths must be absolute"));
            }
        }
        if self
            .CapabilityDescription
            .as_ref()
            .is_some_and(|Description| {
                Description.trim().is_empty() || Description.len() > crate::Limits::DescriptionBytes
            })
        {
            return Err(Fault::New(
                "Capability.Config",
                "Capability description must be nonempty and bounded",
            ));
        }
        Ok(())
    }
}

/// Where the Host keeps worktrees and the git program it runs for them.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorktreesConfig {
    /// The pinned git program, run inside the command sandbox.
    pub Git: ArmillaryTools::Executable,
    /// Absolute directory of the worktrees; `<dataDir>/worktrees` by default.
    #[serde(default)]
    pub Root: Option<PathBuf>,
    /// Live worktrees one workspace may have.
    #[serde(default = "WorktreesConfig::DefaultLimit")]
    pub MaxPerWorkspace: u32,
}
impl WorktreesConfig {
    pub const MaxPerWorkspace: u32 = 256;
    fn DefaultLimit() -> u32 {
        16
    }
    fn Validate(&self, Execution: bool) -> Result<()> {
        let Invalid = |Message: &str| Fault::New("Worktree.Config", Message);
        if !Execution {
            return Err(Invalid("Worktrees require execution configuration"));
        }
        if self.Root.as_ref().is_some_and(|Root| !Root.is_absolute()) {
            return Err(Invalid("The worktree root must be absolute"));
        }
        if !(1..=Self::MaxPerWorkspace).contains(&self.MaxPerWorkspace) {
            return Err(Invalid("MaxPerWorkspace must be between 1 and 256"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn HostDisplayNameDefaultsAndRejectsInvalidNames() {
        let mut Config: HostConfig = serde_json::from_value(json!({"DataDir":"/tmp"})).unwrap();
        assert_eq!(Config.DisplayName, "Armillarium");
        for Name in ["", "  ", " main", "multi\nline", &"星".repeat(65)] {
            Config.DisplayName = Name.into();
            assert!(Config.Validate().is_err(), "{Name:?}");
        }
        Config.DisplayName = "星".repeat(64);
        Config.Validate().unwrap();
    }

    #[test]
    fn WorkerSandboxesKeepTheHostsOwnPathsOut() {
        let Pinned = json!({"Path":"/usr/bin/bwrap","Sha256":"0".repeat(64)});
        let mut Value = json!({
            "DataDir":"/srv/armillary/data",
            "Secrets":{"token":"/srv/armillary/secrets/token"},
            "Workspaces":{"work":"/srv/work"},
            "Execution":{"Driver":"Bubblewrap","Launcher":Pinned,"Programs":{},"Description":"Exec","TimeoutSeconds":60,"OutputLimitBytes":65536},
            "Worktrees":{"Git":{"Path":"/usr/bin/git","Sha256":"0".repeat(64)},"Root":"/srv/worktrees"}
        });
        let Config: HostConfig = serde_json::from_value(Value.clone()).unwrap();
        let Sandbox = Config.WorkerSandbox().unwrap();
        assert_eq!(Sandbox.Launcher.Path, Path::new("/usr/bin/bwrap"));
        assert_eq!(
            Sandbox.Protected,
            [
                "/srv/armillary/data",
                "/srv/armillary/secrets/token",
                "/srv/work",
                "/srv/worktrees"
            ]
            .map(PathBuf::from)
        );
        // Without execution there is no launcher for sandboxes.
        Value.as_object_mut().unwrap().remove("Execution");
        let Config: HostConfig = serde_json::from_value(Value).unwrap();
        assert!(Config.WorkerSandbox().is_none());
    }
}
