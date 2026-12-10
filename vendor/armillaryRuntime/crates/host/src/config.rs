use crate::*;
use serde::{Deserialize, Serialize};

/// Explicit machine-local configuration. No network listener or UI state.
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HostConfig {
    pub dataDir: PathBuf,
    /// Public name shown by clients when identifying this Host.
    #[serde(default = "HostConfig::defaultDisplayName")]
    pub displayName: String,
    #[serde(default)]
    pub secrets: BTreeMap<String, PathBuf>,
    #[serde(default)]
    pub workspaces: BTreeMap<String, PathBuf>,
    #[serde(default)]
    pub workers: Vec<WorkerConfig>,
    #[serde(default)]
    pub localPlugins: Vec<crate::localPlugins::LocalPlugin>,
    #[serde(default)]
    pub mcpServers: Vec<armillaryTools::mcp::McpConfig>,
    #[serde(default)]
    pub researchEgress: BTreeMap<String, crate::ResearchEgress>,
    #[serde(default)]
    pub readDescription: String,
    #[serde(default)]
    pub toolDescriptions: BTreeMap<String, String>,
    #[serde(default)]
    pub execution: Option<armillaryTools::ExecutionConfig>,
    #[serde(default)]
    pub executionNode: Option<crate::ExecutionNodeConfig>,
    #[serde(default)]
    pub executionTargets: BTreeMap<String, crate::ExecutionTargetConfig>,
    #[serde(default)]
    pub jobs: Option<crate::JobConfig>,
    /// Git worktrees as Session directories; they need `execution`.
    #[serde(default)]
    pub worktrees: Option<WorktreesConfig>,
    #[serde(default)]
    pub capabilityDescription: Option<String>,
    #[serde(default)]
    pub sessionCron: Option<crate::SessionCronConfig>,
    /// Periods of the timed loops; omitted entries keep their defaults.
    #[serde(default)]
    pub intervals: crate::Intervals,
}
impl HostConfig {
    fn defaultDisplayName() -> String {
        "Armillarium".into()
    }
    /// What sandboxed workers get: the pinned launcher of `execution`, and the
    /// Host's own data, secrets, workspaces and worktree root as paths no worker
    /// may see. Absent without `execution`.
    pub fn workerSandbox(&self) -> Option<armillaryTools::WorkerSandbox> {
        let execution = self.execution.as_ref()?;
        let protected = std::iter::once(self.dataDir.clone())
            .chain(self.secrets.values().cloned())
            .chain(self.workspaces.values().cloned())
            .chain(
                self.worktrees
                    .as_ref()
                    .and_then(|worktrees| worktrees.root.clone()),
            )
            .collect();
        Some(armillaryTools::WorkerSandbox {
            launcher: execution.launcher.clone(),
            protected,
        })
    }
    pub async fn read(path: &Path) -> Result<Self> {
        let bytes = tokio::fs::read(path)
            .await
            .map_err(|error| Fault::new("config.host", error.to_string()))?;
        serde_json::from_slice(&bytes).map_err(|error| Fault::new("config.host", error.to_string()))
    }
    pub fn validate(&self) -> Result<()> {
        let name = &self.displayName;
        if name.is_empty()
            || name.trim() != name
            || name.chars().count() > 64
            || name
                .chars()
                .any(|c| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}'))
        {
            return Err(Fault::new(
                "config.host",
                "displayName must be a single line of 1 to 64 characters without surrounding whitespace",
            ));
        }
        if let Some(node) = &self.executionNode {
            node.validate(self)?;
        }
        if !self.executionTargets.is_empty()
            && (self.jobs.is_none()
                || self.executionTargets.len() > 32
                || self.executionTargets.iter().any(|(name, target)| {
                    !crate::executionNode::identifier(name) || !target.validate(self)
                }))
        {
            return Err(Fault::new(
                "execution.config",
                "Execution target configuration is invalid",
            ));
        }
        research::validateEgress(&self.researchEgress, &self.secrets)?;
        if self.mcpServers.len() > 64 {
            return Err(Fault::new("mcp.config", "Too many MCP servers"));
        }
        for server in &self.mcpServers {
            // Validation compiles each schema once and keeps nothing: the registry
            // that serves these servers owns the cache of their compiled schemas.
            server.validate(
                &self.secrets,
                &armillaryCore::schemas::SchemaCache::default(),
            )?;
            if server
                .workspaces
                .iter()
                .any(|id| !self.workspaces.contains_key(id))
            {
                return Err(Fault::new(
                    "mcp.config",
                    "MCP workspace is not configured in this Host",
                ));
            }
        }
        if self.secrets.keys().any(|key| key.starts_with("managed:")) {
            return Err(Fault::new(
                "secret.namespace",
                "Managed credential references cannot be mapped to external files",
            ));
        }
        if let Some(config) = &self.sessionCron {
            config.validate()?;
        }
        self.intervals.validate()?;
        // Each tool host bounds the descriptions configured for its own tools.
        type Owns = fn(&str) -> bool;
        let owners = [
            (
                crate::skills::owns as Owns,
                "skill.config",
                "Skill description must be nonempty and bounded",
            ),
            (
                crate::researchTools::owns,
                "research.config",
                "Research tool descriptions must be nonempty and bounded",
            ),
            (
                crate::retrievalTools::owns,
                "memory.config",
                "History search description must be nonempty and bounded",
            ),
            (
                agents::owns,
                "agent.config",
                "Agent tool descriptions must be nonempty and bounded",
            ),
        ];
        for (owns, code, message) in owners {
            if self.toolDescriptions.iter().any(|(name, description)| {
                owns(name)
                    && (description.trim().is_empty()
                        || description.len() > crate::limits::DESCRIPTION_BYTES)
            }) {
                return Err(Fault::new(code, message));
            }
        }
        if let Some(worktrees) = &self.worktrees {
            worktrees.validate(self.execution.is_some())?;
        }
        for path in std::iter::once(&self.dataDir)
            .chain(self.workspaces.values())
            .chain(self.secrets.values())
        {
            if !path.is_absolute() {
                return Err(Fault::new("server.path", "Host paths must be absolute"));
            }
        }
        if self
            .capabilityDescription
            .as_ref()
            .is_some_and(|description| {
                description.trim().is_empty()
                    || description.len() > crate::limits::DESCRIPTION_BYTES
            })
        {
            return Err(Fault::new(
                "capability.config",
                "Capability description must be nonempty and bounded",
            ));
        }
        Ok(())
    }
}

/// Where the Host keeps worktrees and the git program it runs for them.
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorktreesConfig {
    /// The pinned git program, run inside the command sandbox.
    pub git: armillaryTools::Executable,
    /// Absolute directory of the worktrees; `<dataDir>/worktrees` by default.
    #[serde(default)]
    pub root: Option<PathBuf>,
    /// Live worktrees one workspace may have.
    #[serde(default = "WorktreesConfig::defaultLimit")]
    pub maxPerWorkspace: u32,
}
impl WorktreesConfig {
    pub const MAX_PER_WORKSPACE: u32 = 256;
    fn defaultLimit() -> u32 {
        16
    }
    fn validate(&self, execution: bool) -> Result<()> {
        let invalid = |message: &str| Fault::new("worktree.config", message);
        if !execution {
            return Err(invalid("Worktrees require execution configuration"));
        }
        if self.root.as_ref().is_some_and(|root| !root.is_absolute()) {
            return Err(invalid("The worktree root must be absolute"));
        }
        if !(1..=Self::MAX_PER_WORKSPACE).contains(&self.maxPerWorkspace) {
            return Err(invalid("maxPerWorkspace must be between 1 and 256"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn hostDisplayNameDefaultsAndRejectsInvalidNames() {
        let mut config: HostConfig = serde_json::from_value(json!({"dataDir":"/tmp"})).unwrap();
        assert_eq!(config.displayName, "Armillarium");
        for name in ["", "  ", " main", "multi\nline", &"星".repeat(65)] {
            config.displayName = name.into();
            assert!(config.validate().is_err(), "{name:?}");
        }
        config.displayName = "星".repeat(64);
        config.validate().unwrap();
    }

    #[test]
    fn workerSandboxesKeepTheHostsOwnPathsOut() {
        let pinned = json!({"path":"/usr/bin/bwrap","sha256":"0".repeat(64)});
        let mut value = json!({
            "dataDir":"/srv/armillary/data",
            "secrets":{"token":"/srv/armillary/secrets/token"},
            "workspaces":{"work":"/srv/work"},
            "execution":{"driver":"bubblewrap","launcher":pinned,"programs":{},"description":"Exec","timeoutSeconds":60,"outputLimitBytes":65536},
            "worktrees":{"git":{"path":"/usr/bin/git","sha256":"0".repeat(64)},"root":"/srv/worktrees"}
        });
        let config: HostConfig = serde_json::from_value(value.clone()).unwrap();
        let sandbox = config.workerSandbox().unwrap();
        assert_eq!(sandbox.launcher.path, Path::new("/usr/bin/bwrap"));
        assert_eq!(
            sandbox.protected,
            [
                "/srv/armillary/data",
                "/srv/armillary/secrets/token",
                "/srv/work",
                "/srv/worktrees"
            ]
            .map(PathBuf::from)
        );
        // Without execution there is no launcher for sandboxes.
        value.as_object_mut().unwrap().remove("execution");
        let config: HostConfig = serde_json::from_value(value).unwrap();
        assert!(config.workerSandbox().is_none());
    }
}
