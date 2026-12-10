//! Operator-installed local plugins: isolated Workers and hooks.
use crate::*;
use ArmillaryTools::{HookProgram, WorkerIsolation, WorkspaceAccess, Worker::WorkerPluginGrant};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LocalPlugin {
    pub id: String,
    pub version: String,
    pub grants: BTreeSet<String>,
    #[serde(default)]
    pub workers: Vec<WorkerConfig>,
    #[serde(default)]
    pub hooks: Vec<HookConfig>,
}

/// A program the plugin runs for an event, in a sandbox without a network.
#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HookConfig {
    pub id: String,
    pub event: HookEvent,
    /// The tools of a tool event; a name ending in `*` matches a prefix.
    /// Without it every tool matches.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tools: Option<Vec<String>>,
    pub program: PathBuf,
    #[serde(default)]
    pub arguments: Vec<String>,
    pub directory: PathBuf,
    /// Paths relative to the directory and their SHA-256 digests.
    pub files: BTreeMap<String, String>,
    pub timeoutSeconds: u64,
    /// `none` or `read`: whether the program sees the Session's directory.
    #[serde(default)]
    pub workspace: WorkspaceAccess,
}
impl HookConfig {
    fn valid(&self) -> bool {
        let limit = match self.event {
            HookEvent::PreToolUse => 10,
            HookEvent::PostToolUse => 60,
            HookEvent::Stop => 300,
            _ => 3,
        };
        let toolEvent = matches!(self.event, HookEvent::PreToolUse | HookEvent::PostToolUse);
        validName(&self.id)
            && (1..=limit).contains(&self.timeoutSeconds)
            && self.workspace != WorkspaceAccess::Write
            && self.tools.as_ref().is_none_or(|tools| {
                toolEvent
                    && (1..=64).contains(&tools.len())
                    && tools.iter().all(|tool| {
                        let name = match tool.strip_suffix('*') {
                            Some(prefix) => prefix,
                            None => tool,
                        };
                        (1..=128).contains(&tool.len()) && !name.contains('*')
                    })
            })
    }
}

fn validName(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
}

pub(crate) fn contributions(
    config: &HostConfig,
) -> Result<(Vec<WorkerConfig>, BTreeMap<String, WorkerPluginGrant>)> {
    let invalid = || {
        Fault::new(
            "plugin.config",
            "Invalid plugin identity, contribution, or Workspace grant",
        )
    };
    if config.localPlugins.len() > 32 {
        return Err(invalid());
    }
    let mut ids = BTreeSet::new();
    let mut workers = config.workers.clone();
    let mut grants = BTreeMap::new();
    for plugin in &config.localPlugins {
        if !validName(&plugin.id)
            || !validName(&plugin.version)
            || !ids.insert(&plugin.id)
            || (plugin.workers.is_empty() && plugin.hooks.is_empty())
            || plugin.workers.len() > 16
            || plugin.hooks.len() > 16
            || plugin.grants.is_empty()
            || plugin
                .grants
                .iter()
                .any(|workspace| !config.workspaces.contains_key(workspace))
        {
            return Err(invalid());
        }
        for worker in &plugin.workers {
            if !worker.capability.id.starts_with(&format!("{}.", plugin.id))
                || worker.capability.sideEffect != SideEffect::None
                || worker.artifactMediaType.is_some()
                || !matches!(&worker.isolation, WorkerIsolation::Sandbox { network: false, workspace: WorkspaceAccess::None | WorkspaceAccess::Read, devices, readOnly } if devices.is_empty() && readOnly.is_empty())
            {
                return Err(invalid());
            }
            let grant = WorkerPluginGrant {
                id: plugin.id.clone(),
                version: plugin.version.clone(),
                workspaces: plugin.grants.clone(),
            };
            if grants.insert(worker.capability.id.clone(), grant).is_some() {
                return Err(invalid());
            }
            workers.push(worker.clone());
        }
    }
    Ok((workers, grants))
}

/// The hooks of every plugin, in configuration order, with their programs.
pub(crate) fn hooks(config: &HostConfig) -> Result<(Vec<HookView>, Vec<HookProgram>)> {
    let mut views: Vec<HookView> = Vec::new();
    let mut programs = Vec::new();
    for plugin in &config.localPlugins {
        for hook in &plugin.hooks {
            let name = format!("{}.{}", plugin.id, hook.id);
            if !hook.valid() || views.iter().any(|view| view.hook == name) {
                return Err(Fault::new("plugin.config", "Invalid hook").param("hook", name));
            }
            let readsWorkspace = hook.workspace == WorkspaceAccess::Read;
            programs.push(HookProgram {
                id: name.clone(),
                program: hook.program.clone(),
                arguments: hook.arguments.clone(),
                directory: hook.directory.clone(),
                files: hook.files.clone(),
                timeoutSeconds: hook.timeoutSeconds,
                readsWorkspace,
            });
            views.push(HookView {
                hook: name,
                plugin: plugin.id.clone(),
                version: plugin.version.clone(),
                event: hook.event.clone(),
                tools: hook.tools.clone(),
                workspaces: plugin.grants.iter().cloned().collect(),
                readsWorkspace,
                timeoutSeconds: hook.timeoutSeconds,
            });
        }
    }
    Ok((views, programs))
}
