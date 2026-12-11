use super::*;
use crate::MutationLease;
use rustix::{
    fs::{OFlags, fcntl_getfl, fcntl_setfl},
    pty::{OpenptFlags, grantpt, ioctl_tiocgptpeer, openpt, unlockpt},
};
use std::{fs::File, sync::Arc};

pub(super) struct Prepared {
    pub Workspace: Workspace,
    pub Lease: MutationLease,
    pub Command: crate::Worktree::Sandboxed,
    pub Master: Arc<File>,
    pub TimeoutSeconds: u64,
    pub ExpiresAt: Option<u64>,
    pub OutputLimitBytes: usize,
}

pub(super) fn Prepare(Config: &PtyLaunchConfig) -> Result<Prepared> {
    Config.Validate()?;
    let Workspace = super::PtyWorktree::Open(Config.Worktree.as_ref(), &Config.Workspace)?;
    let Lease = Workspace.MutationLease()?;
    let Executor = Execution::New(Config.Execution.clone(), &Default::default())?;
    let Current = Executor.Prepare(&Workspace, &Config.WorkspaceId, &Config.Call)?;
    if Current != Config.Preview {
        return Err(Fault("Pty.PreviewChanged"));
    }
    let ToolPreview::Command(Preview) = &Current else {
        return Err(Fault("Pty.Config"));
    };
    let Flags = OpenptFlags::RDWR | OpenptFlags::NOCTTY | OpenptFlags::CLOEXEC;
    let Master = openpt(Flags).map_err(IoFault)?;
    grantpt(&Master).map_err(IoFault)?;
    unlockpt(&Master).map_err(IoFault)?;
    let Slave = File::from(ioctl_tiocgptpeer(&Master, Flags).map_err(IoFault)?);
    Resize(&Master, &Config.Size)?;
    let Command =
        Executor.SandboxCommand(&Workspace, &Preview.Command, Some((Slave, &Config.Setsid)))?;
    let Master = File::from(Master);
    let Flags = fcntl_getfl(&Master).map_err(IoFault)?;
    fcntl_setfl(&Master, Flags | OFlags::NONBLOCK).map_err(IoFault)?;
    Ok(Prepared {
        Workspace,
        Lease,
        Command,
        Master: Arc::new(Master),
        TimeoutSeconds: Preview.Command.TimeoutSeconds,
        ExpiresAt: Config.Ticket.as_ref().map(|Ticket| Ticket.ExpiresAt),
        OutputLimitBytes: Preview.Command.OutputLimitBytes as usize,
    })
}

pub(super) fn Resize(Fd: impl std::os::fd::AsFd, Size: &PtySize) -> Result<()> {
    rustix::termios::tcsetwinsize(
        Fd,
        rustix::termios::Winsize {
            ws_row: Size.Rows as u16,
            ws_col: Size.Columns as u16,
            ws_xpixel: 0,
            ws_ypixel: 0,
        },
    )
    .map_err(IoFault)
}

pub(super) fn Ready(
    Master: &File,
    Interest: rustix::event::PollFlags,
    Deadline: std::time::Instant,
) -> Result<()> {
    use rustix::event::{PollFd, Timespec, poll};
    loop {
        let Remaining = Deadline
            .checked_duration_since(std::time::Instant::now())
            .ok_or_else(|| Fault("Pty.Timeout"))?;
        let Timeout = Timespec::try_from(Remaining).map_err(|_| Fault("Pty.Timeout"))?;
        match poll(&mut [PollFd::new(Master, Interest)], Some(&Timeout)) {
            Ok(0) => return Err(Fault("Pty.Timeout")),
            Ok(_) => return Ok(()),
            Err(rustix::io::Errno::INTR) => continue,
            Err(_) => return Err(Fault("Pty.Io")),
        }
    }
}

pub(super) async fn Write(Master: Arc<File>, Bytes: Vec<u8>) -> Result<()> {
    tokio::task::spawn_blocking(move || {
        let Deadline = std::time::Instant::now()
            + std::time::Duration::from_millis(ArmillaryProtocol::LimitPtyRequestMilliseconds);
        let mut Pending = Bytes.as_slice();
        while !Pending.is_empty() {
            Ready(&Master, rustix::event::PollFlags::OUT, Deadline)
                .map_err(|_| Fault("Pty.InputUnknown"))?;
            match rustix::io::write(&Master, Pending) {
                Ok(0) => return Err(Fault("Pty.InputUnknown")),
                Ok(Count) => Pending = &Pending[Count..],
                Err(rustix::io::Errno::AGAIN | rustix::io::Errno::INTR) => continue,
                Err(_) => return Err(Fault("Pty.InputUnknown")),
            }
        }
        Ok(())
    })
    .await
    .map_err(|_| Fault("Pty.InputUnknown"))?
}

fn IoFault(_: rustix::io::Errno) -> Fault {
    Fault("Pty.Io")
}
