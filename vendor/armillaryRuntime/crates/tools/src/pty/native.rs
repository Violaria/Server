use super::*;
use crate::MutationLease;
use rustix::{
    fs::{OFlags, fcntl_getfl, fcntl_setfl},
    pty::{OpenptFlags, grantpt, ioctl_tiocgptpeer, openpt, unlockpt},
};
use std::{fs::File, sync::Arc};

pub(super) struct Prepared {
    pub workspace: Workspace,
    pub lease: MutationLease,
    pub command: crate::worktree::Sandboxed,
    pub master: Arc<File>,
    pub timeoutSeconds: u64,
    pub expiresAt: Option<u64>,
    pub outputLimitBytes: usize,
}

pub(super) fn prepare(config: &PtyLaunchConfig) -> Result<Prepared> {
    config.validate()?;
    let workspace = super::PtyWorktree::open(config.worktree.as_ref(), &config.workspace)?;
    let lease = workspace.mutationLease()?;
    let executor = Execution::new(config.execution.clone(), &Default::default())?;
    let current = executor.prepare(&workspace, &config.workspaceId, &config.call)?;
    if current != config.preview {
        return Err(fault("pty.previewChanged"));
    }
    let ToolPreview::Command(preview) = &current else {
        return Err(fault("pty.config"));
    };
    let flags = OpenptFlags::RDWR | OpenptFlags::NOCTTY | OpenptFlags::CLOEXEC;
    let master = openpt(flags).map_err(ioFault)?;
    grantpt(&master).map_err(ioFault)?;
    unlockpt(&master).map_err(ioFault)?;
    let slave = File::from(ioctl_tiocgptpeer(&master, flags).map_err(ioFault)?);
    resize(&master, &config.size)?;
    let command =
        executor.sandboxCommand(&workspace, &preview.command, Some((slave, &config.setsid)))?;
    let master = File::from(master);
    let flags = fcntl_getfl(&master).map_err(ioFault)?;
    fcntl_setfl(&master, flags | OFlags::NONBLOCK).map_err(ioFault)?;
    Ok(Prepared {
        workspace,
        lease,
        command,
        master: Arc::new(master),
        timeoutSeconds: preview.command.timeoutSeconds,
        expiresAt: config.ticket.as_ref().map(|ticket| ticket.expiresAt),
        outputLimitBytes: preview.command.outputLimitBytes as usize,
    })
}

pub(super) fn resize(fd: impl std::os::fd::AsFd, size: &PtySize) -> Result<()> {
    rustix::termios::tcsetwinsize(
        fd,
        rustix::termios::Winsize {
            ws_row: size.rows as u16,
            ws_col: size.columns as u16,
            ws_xpixel: 0,
            ws_ypixel: 0,
        },
    )
    .map_err(ioFault)
}

pub(super) fn ready(
    master: &File,
    interest: rustix::event::PollFlags,
    deadline: std::time::Instant,
) -> Result<()> {
    use rustix::event::{PollFd, Timespec, poll};
    loop {
        let remaining = deadline
            .checked_duration_since(std::time::Instant::now())
            .ok_or_else(|| fault("pty.timeout"))?;
        let timeout = Timespec::try_from(remaining).map_err(|_| fault("pty.timeout"))?;
        match poll(&mut [PollFd::new(master, interest)], Some(&timeout)) {
            Ok(0) => return Err(fault("pty.timeout")),
            Ok(_) => return Ok(()),
            Err(rustix::io::Errno::INTR) => continue,
            Err(_) => return Err(fault("pty.io")),
        }
    }
}

pub(super) async fn write(master: Arc<File>, bytes: Vec<u8>) -> Result<()> {
    tokio::task::spawn_blocking(move || {
        let deadline = std::time::Instant::now()
            + std::time::Duration::from_millis(armillaryProtocol::LIMIT_PTY_REQUEST_MILLISECONDS);
        let mut pending = bytes.as_slice();
        while !pending.is_empty() {
            ready(&master, rustix::event::PollFlags::OUT, deadline)
                .map_err(|_| fault("pty.inputUnknown"))?;
            match rustix::io::write(&master, pending) {
                Ok(0) => return Err(fault("pty.inputUnknown")),
                Ok(count) => pending = &pending[count..],
                Err(rustix::io::Errno::AGAIN | rustix::io::Errno::INTR) => continue,
                Err(_) => return Err(fault("pty.inputUnknown")),
            }
        }
        Ok(())
    })
    .await
    .map_err(|_| fault("pty.inputUnknown"))?
}

fn ioFault(_: rustix::io::Errno) -> Fault {
    fault("pty.io")
}
