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
pub use Holder::{Run, RunReady};
// Startup verifies executable digests before the holder can signal readiness.
const HolderStartup: std::time::Duration = std::time::Duration::from_secs(15);

pub use Jobs::{TerminalConfig, TerminalJobExecutor};
pub use Supervisor::Supervise;

use crate::{Executable, Execution::Execution, ExecutionConfig, Workspace};
use ArmillaryProtocol::{PtyIdentity, PtyLaunchTicket, PtySize, ToolCall, ToolPreview};
use ArmillaryServerPorts::{Digest, Fault, Result};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PtyLaunchConfig {
    pub Workspace: PathBuf,
    pub WorkspaceId: String,
    pub SessionId: String,
    pub JobId: String,
    pub Execution: ExecutionConfig,
    pub Setsid: Executable,
    pub Call: ToolCall,
    pub Preview: ToolPreview,
    pub Size: PtySize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub Ticket: Option<PtyLaunchTicket>,
    /// The worktree that `workspace` names, with the base git directory its
    /// sandbox binds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub Worktree: Option<PtyWorktree>,
}
/// A worktree directory as it was opened for the Session.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PtyWorktree {
    pub Device: u64,
    pub Inode: u64,
    pub Git: crate::GitDirectory,
}
impl PtyWorktree {
    pub fn Of(Workspace: &Workspace) -> Result<Option<Self>> {
        let Some(Git) = &Workspace.Git else {
            return Ok(None);
        };
        let (Device, Inode) = Workspace.Identity()?;
        Ok(Some(Self {
            Device,
            Inode,
            Git: (**Git).clone(),
        }))
    }
    pub fn Open(Worktree: Option<&Self>, Path: &std::path::Path) -> Result<Workspace> {
        match Worktree {
            Some(Worktree) => Workspace::OpenWorktree(
                Path,
                (Worktree.Device, Worktree.Inode),
                Worktree.Git.clone(),
            ),
            None => Workspace::Open(Path),
        }
    }
}

impl PtyLaunchConfig {
    /// Preparation performs filesystem I/O. Async callers use their blocking pool.
    pub fn Prepare(
        Opened: Workspace,
        WorkspaceId: String,
        SessionId: String,
        JobId: String,
        Execution: ExecutionConfig,
        Call: ToolCall,
        Size: PtySize,
    ) -> Result<Self> {
        let Tools = Execution::New(Execution.clone(), &Default::default())?;
        let Worktree = PtyWorktree::Of(&Opened)?;
        let Workspace = Opened.Path.clone();
        // The holder reopens the directory by path; it must be the same one.
        let Preview = Tools.Prepare(
            &PtyWorktree::Open(Worktree.as_ref(), &Workspace)?,
            &WorkspaceId,
            &Call,
        )?;
        let Path = PathBuf::from("/usr/bin/setsid");
        let Sha256 = Digest(&std::fs::read(&Path).map_err(|_| Fault("Pty.Config"))?);
        let Config = Self {
            Workspace,
            WorkspaceId,
            SessionId,
            JobId,
            Execution,
            Setsid: Executable { Path, Sha256 },
            Call,
            Preview,
            Size,
            Ticket: None,
            Worktree,
        };
        Config.Validate()?;
        Ok(Config)
    }

    pub fn Decode(Bytes: &[u8]) -> Result<Self> {
        if Bytes.len() > ArmillaryProtocol::LimitPtyFrameBytes as usize {
            return Err(Fault("Pty.Frame"));
        }
        let Value: serde_json::Value =
            serde_json::from_slice(Bytes).map_err(|_| Fault("Pty.Config"))?;
        for (Field, Name) in [
            ("Call", "ToolCall"),
            ("Preview", "ToolPreview"),
            ("Size", "PtySize"),
        ] {
            ArmillaryProtocol::ValidateDocument(Name, &Value[Field])
                .map_err(|_| Fault("Pty.Config"))?;
        }
        if let Some(Ticket) = Value.get("Ticket") {
            ArmillaryProtocol::ValidateDocument("PtyLaunchTicket", Ticket)
                .map_err(|_| Fault("Pty.Config"))?;
        }
        let Config: Self = serde_json::from_value(Value).map_err(|_| Fault("Pty.Config"))?;
        Config.Validate()?;
        Ok(Config)
    }

    fn Validate(&self) -> Result<()> {
        ArmillaryProtocol::ValidateDocument("PtySize", &serde_json::json!(self.Size))
            .map_err(|_| Fault("Pty.Size"))?;
        if !self.Workspace.is_absolute()
            || self.Call.Name != "Exec"
            || self.Setsid.Path != std::path::Path::new("/usr/bin/setsid")
        {
            return Err(Fault("Pty.Config"));
        }
        ArmillaryServerPorts::ValidatePreview(&self.Preview)?;
        ArmillaryProtocol::ValidateDocument("PtyIdentity", &serde_json::json!(self.Identity()?))
            .map_err(|_| Fault("Pty.Config"))?;
        if let Some(Ticket) = &self.Ticket {
            ArmillaryProtocol::ValidateDocument("PtyLaunchTicket", &serde_json::json!(Ticket))
                .map_err(|_| Fault("Pty.Config"))?;
            if Ticket.Identity.SessionId != self.SessionId
                || Ticket.Identity.JobId != self.JobId
                || Ticket.Identity.LaunchDigest != self.LaunchDigest()?
            {
                return Err(Fault("Pty.Identity"));
            }
        }
        Ok(())
    }

    pub fn Ticket(&mut self) -> Result<PtyLaunchTicket> {
        if self.Ticket.is_some() {
            return Err(Fault("Pty.Config"));
        }
        let ToolPreview::Command(Preview) = &self.Preview else {
            return Err(Fault("Pty.Config"));
        };
        let Ticket = PtyLaunchTicket {
            Identity: self.Identity()?,
            ExpiresAt: Now()? + Preview.Command.TimeoutSeconds * 1000,
        };
        self.Ticket = Some(Ticket.clone());
        Ok(Ticket)
    }

    fn LaunchDigest(&self) -> Result<String> {
        let mut Config = self.clone();
        Config.Ticket = None;
        Ok(Digest(
            &ArmillaryServerPorts::StableJson::ToVec(&serde_json::json!(Config))
                .map_err(|_| Fault("Pty.Config"))?,
        ))
    }

    fn Identity(&self) -> Result<PtyIdentity> {
        if let Some(Ticket) = &self.Ticket {
            return Ok(Ticket.Identity.clone());
        }
        Ok(PtyIdentity {
            Version: "1".into(),
            InstanceId: uuid::Uuid::new_v4().to_string(),
            SessionId: self.SessionId.clone(),
            JobId: self.JobId.clone(),
            LaunchDigest: self.LaunchDigest()?,
        })
    }
}

pub(crate) fn Now() -> Result<u64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| Fault("Pty.Config"))?
        .as_millis()
        .try_into()
        .map_err(|_| Fault("Pty.Config"))
}

fn Fault(Code: &str) -> Fault {
    Fault::New(Code, "PTY operation could not be completed")
}
