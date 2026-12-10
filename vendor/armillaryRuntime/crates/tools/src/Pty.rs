//! Private local execution primitive. Session authority belongs to the Host adapter.
mod Client;
mod Control;
mod Endpoint;
mod ExternalStatus;
mod Holder;
mod Jobs;
mod Native;
mod State;
mod Supervisor;
mod Transport;

pub use Client::PtyClient;
pub use Holder::{run, runReady};
// Startup verifies executable digests before the holder can signal readiness.
const HOLDER_STARTUP: std::time::Duration = std::time::Duration::from_secs(15);

pub use Jobs::{TerminalConfig, TerminalJobExecutor};
pub use Supervisor::supervise;

use crate::{Executable, ExecutionConfig, Workspace, Execution::Execution};
use ArmillaryCore::{Fault, Result, digest};
use ArmillaryProtocol::{PtyIdentity, PtyLaunchTicket, PtySize, ToolCall, ToolPreview};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PtyLaunchConfig {
    pub workspace: PathBuf,
    pub workspaceId: String,
    pub sessionId: String,
    pub jobId: String,
    pub execution: ExecutionConfig,
    pub setsid: Executable,
    pub call: ToolCall,
    pub preview: ToolPreview,
    pub size: PtySize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ticket: Option<PtyLaunchTicket>,
    /// The worktree that `workspace` names, with the base git directory its
    /// sandbox binds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<PtyWorktree>,
}
/// A worktree directory as it was opened for the Session.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PtyWorktree {
    pub device: u64,
    pub inode: u64,
    pub git: crate::GitDirectory,
}
impl PtyWorktree {
    pub fn of(workspace: &Workspace) -> Result<Option<Self>> {
        let Some(git) = &workspace.git else {
            return Ok(None);
        };
        let (device, inode) = workspace.identity()?;
        Ok(Some(Self {
            device,
            inode,
            git: (**git).clone(),
        }))
    }
    pub fn open(worktree: Option<&Self>, path: &std::path::Path) -> Result<Workspace> {
        match worktree {
            Some(worktree) => Workspace::openWorktree(
                path,
                (worktree.device, worktree.inode),
                worktree.git.clone(),
            ),
            None => Workspace::open(path),
        }
    }
}

impl PtyLaunchConfig {
    /// Preparation performs filesystem I/O. Async callers use their blocking pool.
    pub fn prepare(
        opened: Workspace,
        workspaceId: String,
        sessionId: String,
        jobId: String,
        execution: ExecutionConfig,
        call: ToolCall,
        size: PtySize,
    ) -> Result<Self> {
        let tools = Execution::new(execution.clone(), &Default::default())?;
        let worktree = PtyWorktree::of(&opened)?;
        let workspace = opened.path.clone();
        // The holder reopens the directory by path; it must be the same one.
        let preview = tools.prepare(
            &PtyWorktree::open(worktree.as_ref(), &workspace)?,
            &workspaceId,
            &call,
        )?;
        let path = PathBuf::from("/usr/bin/setsid");
        let sha256 = digest(&std::fs::read(&path).map_err(|_| fault("pty.config"))?);
        let config = Self {
            workspace,
            workspaceId,
            sessionId,
            jobId,
            execution,
            setsid: Executable { path, sha256 },
            call,
            preview,
            size,
            ticket: None,
            worktree,
        };
        config.validate()?;
        Ok(config)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() > ArmillaryProtocol::LimitPtyFrameBytes as usize {
            return Err(fault("pty.frame"));
        }
        let value: serde_json::Value =
            serde_json::from_slice(bytes).map_err(|_| fault("pty.config"))?;
        for (field, name) in [
            ("call", "ToolCall"),
            ("preview", "ToolPreview"),
            ("size", "PtySize"),
        ] {
            ArmillaryProtocol::ValidateDocument(name, &value[field]).map_err(|_| fault("pty.config"))?;
        }
        if let Some(ticket) = value.get("ticket") {
            ArmillaryProtocol::ValidateDocument("PtyLaunchTicket", ticket)
                .map_err(|_| fault("pty.config"))?;
        }
        let config: Self = serde_json::from_value(value).map_err(|_| fault("pty.config"))?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        ArmillaryProtocol::ValidateDocument("PtySize", &serde_json::json!(self.size))
            .map_err(|_| fault("pty.size"))?;
        if !self.workspace.is_absolute()
            || self.call.name != "Exec"
            || self.setsid.path != std::path::Path::new("/usr/bin/setsid")
        {
            return Err(fault("pty.config"));
        }
        ArmillaryCore::validatePreview(&self.preview)?;
        ArmillaryProtocol::ValidateDocument("PtyIdentity", &serde_json::json!(self.identity()?))
            .map_err(|_| fault("pty.config"))?;
        if let Some(ticket) = &self.ticket {
            ArmillaryProtocol::ValidateDocument("PtyLaunchTicket", &serde_json::json!(ticket))
                .map_err(|_| fault("pty.config"))?;
            if ticket.identity.sessionId != self.sessionId
                || ticket.identity.jobId != self.jobId
                || ticket.identity.launchDigest != self.launchDigest()?
            {
                return Err(fault("pty.identity"));
            }
        }
        Ok(())
    }

    pub fn ticket(&mut self) -> Result<PtyLaunchTicket> {
        if self.ticket.is_some() {
            return Err(fault("pty.config"));
        }
        let ToolPreview::Command(preview) = &self.preview else {
            return Err(fault("pty.config"));
        };
        let ticket = PtyLaunchTicket {
            identity: self.identity()?,
            expiresAt: now()? + preview.command.timeoutSeconds * 1000,
        };
        self.ticket = Some(ticket.clone());
        Ok(ticket)
    }

    fn launchDigest(&self) -> Result<String> {
        let mut config = self.clone();
        config.ticket = None;
        Ok(digest(
            &ArmillaryCore::StableJson::toVec(&serde_json::json!(config))
                .map_err(|_| fault("pty.config"))?,
        ))
    }

    fn identity(&self) -> Result<PtyIdentity> {
        if let Some(ticket) = &self.ticket {
            return Ok(ticket.identity.clone());
        }
        Ok(PtyIdentity {
            version: "1".into(),
            instanceId: uuid::Uuid::new_v4().to_string(),
            sessionId: self.sessionId.clone(),
            jobId: self.jobId.clone(),
            launchDigest: self.launchDigest()?,
        })
    }
}

pub(crate) fn now() -> Result<u64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| fault("pty.config"))?
        .as_millis()
        .try_into()
        .map_err(|_| fault("pty.config"))
}

fn fault(code: &str) -> Fault {
    Fault::new(code, "PTY operation could not be completed")
}
