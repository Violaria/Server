//! Operator-installed local plugins: isolated Workers and hooks.
use crate::*;
use ArmillaryTools::{HookProgram, Worker::WorkerPluginGrant, WorkerIsolation, WorkspaceAccess};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LocalPlugin {
    pub Id: String,
    pub Version: String,
    pub Grants: BTreeSet<String>,
    #[serde(default)]
    pub Workers: Vec<WorkerConfig>,
    #[serde(default)]
    pub Hooks: Vec<HookConfig>,
}

/// A program the plugin runs for an event, in a sandbox without a network.
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HookConfig {
    pub Id: String,
    pub Event: HookEvent,
    /// The tools of a tool event; a name ending in `*` matches a prefix.
    /// Without it every tool matches.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub Tools: Option<Vec<String>>,
    pub Program: PathBuf,
    #[serde(default)]
    pub Arguments: Vec<String>,
    pub Directory: PathBuf,
    /// Paths relative to the directory and their SHA-256 digests.
    pub Files: BTreeMap<String, String>,
    pub TimeoutSeconds: u64,
    /// `none` or `read`: whether the program sees the Session's directory.
    #[serde(default)]
    pub Workspace: WorkspaceAccess,
}
impl HookConfig {
    fn Valid(&self) -> bool {
        let Limit = match self.Event {
            HookEvent::PreToolUse => 10,
            HookEvent::PostToolUse => 60,
            HookEvent::Stop => 300,
            _ => 3,
        };
        let ToolEvent = matches!(self.Event, HookEvent::PreToolUse | HookEvent::PostToolUse);
        ValidName(&self.Id)
            && (1..=Limit).contains(&self.TimeoutSeconds)
            && self.Workspace != WorkspaceAccess::Write
            && self.Tools.as_ref().is_none_or(|Tools| {
                ToolEvent
                    && (1..=64).contains(&Tools.len())
                    && Tools.iter().all(|Tool| {
                        let Name = match Tool.strip_suffix('*') {
                            Some(Prefix) => Prefix,
                            None => Tool,
                        };
                        (1..=128).contains(&Tool.len()) && !Name.contains('*')
                    })
            })
    }
}

fn ValidName(Value: &str) -> bool {
    !Value.is_empty()
        && Value.len() <= 64
        && Value
            .bytes()
            .all(|Byte| Byte.is_ascii_alphanumeric() || b"-_.".contains(&Byte))
}

pub(crate) fn Contributions(
    Config: &HostConfig,
) -> Result<(Vec<WorkerConfig>, BTreeMap<String, WorkerPluginGrant>)> {
    let Invalid = || {
        Fault::New(
            "Plugin.Config",
            "Invalid plugin identity, contribution, or Workspace grant",
        )
    };
    if Config.LocalPlugins.len() > 32 {
        return Err(Invalid());
    }
    let mut Ids = BTreeSet::new();
    let mut Workers = Config.Workers.clone();
    let mut Grants = BTreeMap::new();
    for Plugin in &Config.LocalPlugins {
        if !ValidName(&Plugin.Id)
            || !ValidName(&Plugin.Version)
            || !Ids.insert(&Plugin.Id)
            || (Plugin.Workers.is_empty() && Plugin.Hooks.is_empty())
            || Plugin.Workers.len() > 16
            || Plugin.Hooks.len() > 16
            || Plugin.Grants.is_empty()
            || Plugin
                .Grants
                .iter()
                .any(|Workspace| !Config.Workspaces.contains_key(Workspace))
        {
            return Err(Invalid());
        }
        for Worker in &Plugin.Workers {
            if !Worker.Capability.Id.starts_with(&format!("{}.", Plugin.Id))
                || Worker.Capability.SideEffect != SideEffect::None
                || Worker.ArtifactMediaType.is_some()
                || !matches!(&Worker.Isolation, WorkerIsolation::Sandbox { Network: false, Workspace: WorkspaceAccess::None | WorkspaceAccess::Read, Devices, ReadOnly } if Devices.is_empty() && ReadOnly.is_empty())
            {
                return Err(Invalid());
            }
            let Grant = WorkerPluginGrant {
                Id: Plugin.Id.clone(),
                Version: Plugin.Version.clone(),
                Workspaces: Plugin.Grants.clone(),
            };
            if Grants.insert(Worker.Capability.Id.clone(), Grant).is_some() {
                return Err(Invalid());
            }
            Workers.push(Worker.clone());
        }
    }
    Ok((Workers, Grants))
}

/// The hooks of every plugin, in configuration order, with their programs.
pub(crate) fn Hooks(Config: &HostConfig) -> Result<(Vec<HookView>, Vec<HookProgram>)> {
    let mut Views: Vec<HookView> = Vec::new();
    let mut Programs = Vec::new();
    for Plugin in &Config.LocalPlugins {
        for Hook in &Plugin.Hooks {
            let Name = format!("{}.{}", Plugin.Id, Hook.Id);
            if !Hook.Valid() || Views.iter().any(|View| View.Hook == Name) {
                return Err(Fault::New("Plugin.Config", "Invalid hook").Param("Hook", Name));
            }
            let ReadsWorkspace = Hook.Workspace == WorkspaceAccess::Read;
            Programs.push(HookProgram {
                Id: Name.clone(),
                Program: Hook.Program.clone(),
                Arguments: Hook.Arguments.clone(),
                Directory: Hook.Directory.clone(),
                Files: Hook.Files.clone(),
                TimeoutSeconds: Hook.TimeoutSeconds,
                ReadsWorkspace,
            });
            Views.push(HookView {
                Hook: Name,
                Plugin: Plugin.Id.clone(),
                Version: Plugin.Version.clone(),
                Event: Hook.Event.clone(),
                Tools: Hook.Tools.clone(),
                Workspaces: Plugin.Grants.iter().cloned().collect(),
                ReadsWorkspace,
                TimeoutSeconds: Hook.TimeoutSeconds,
            });
        }
    }
    Ok((Views, Programs))
}
