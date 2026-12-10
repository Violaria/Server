//! Socket addresses through an opened directory. The kernel resolves
//! `/proc/self/fd/<fd>` to the directory this process verified, so the address
//! stays short for any data path and a replaced path is never followed.
use super::*;
use rustix::fs::{AtFlags, Mode, OFlags};
use std::{
    os::fd::{AsRawFd, OwnedFd},
    path::Path,
};

pub(super) struct Directory {
    descriptor: OwnedFd,
}

impl Directory {
    /// Open a private directory of this uid without following a final symlink.
    pub fn open(path: &Path) -> Result<Self> {
        let descriptor = rustix::fs::open(
            path,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|_| fault("pty.endpoint"))?;
        let status = rustix::fs::fstat(&descriptor).map_err(|_| fault("pty.endpoint"))?;
        if status.st_uid != rustix::process::getuid().as_raw() || status.st_mode & 0o777 != 0o700 {
            return Err(fault("pty.endpoint"));
        }
        Ok(Self { descriptor })
    }

    /// Address of `name` inside this directory, valid while `self` is open.
    pub fn address(&self, name: &str) -> PathBuf {
        PathBuf::from(format!(
            "/proc/self/fd/{}/{name}",
            self.descriptor.as_raw_fd()
        ))
    }

    pub fn restrict(&self, name: &str) -> Result<()> {
        rustix::fs::chmodat(
            &self.descriptor,
            name,
            Mode::from_raw_mode(0o600),
            AtFlags::empty(),
        )
        .map_err(|_| fault("pty.endpoint"))
    }

    pub fn remove(&self, name: &str) -> Result<()> {
        rustix::fs::unlinkat(&self.descriptor, name, AtFlags::empty())
            .map_err(|_| fault("pty.endpoint"))
    }

    /// Remove `name` if it exists; an absent entry is already removed.
    pub fn discard(&self, name: &str) -> Result<()> {
        match rustix::fs::unlinkat(&self.descriptor, name, AtFlags::empty()) {
            Ok(()) | Err(rustix::io::Errno::NOENT) => Ok(()),
            Err(_) => Err(fault("pty.endpoint")),
        }
    }

    pub fn bind(&self, name: &str) -> Result<std::os::unix::net::UnixListener> {
        let listener = std::os::unix::net::UnixListener::bind(self.address(name))
            .map_err(|_| fault("pty.endpoint"))?;
        self.restrict(name)?;
        listener
            .set_nonblocking(true)
            .map_err(|_| fault("pty.endpoint"))?;
        Ok(listener)
    }
}

/// Connect to `name` in `directory` after verifying the directory itself.
pub(super) async fn connect(
    directory: &Path,
    name: &'static str,
) -> Result<tokio::net::UnixStream> {
    let directory = directory.to_owned();
    let opened = tokio::task::spawn_blocking(move || Directory::open(&directory))
        .await
        .map_err(|_| fault("pty.task"))??;
    tokio::time::timeout(
        std::time::Duration::from_millis(armillaryProtocol::LIMIT_PTY_REQUEST_MILLISECONDS),
        tokio::net::UnixStream::connect(opened.address(name)),
    )
    .await
    .map_err(|_| fault("pty.timeout"))?
    .map_err(|_| fault("pty.transport"))
}
