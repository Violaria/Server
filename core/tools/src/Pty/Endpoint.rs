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
    Descriptor: OwnedFd,
}

impl Directory {
    /// Open a private directory of this uid without following a final symlink.
    pub fn Open(Path: &Path) -> Result<Self> {
        let Descriptor = rustix::fs::open(
            Path,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|_| Fault("Pty.Endpoint"))?;
        let Status = rustix::fs::fstat(&Descriptor).map_err(|_| Fault("Pty.Endpoint"))?;
        if Status.st_uid != rustix::process::getuid().as_raw() || Status.st_mode & 0o777 != 0o700 {
            return Err(Fault("Pty.Endpoint"));
        }
        Ok(Self { Descriptor })
    }

    /// Address of `name` inside this directory, valid while `self` is open.
    pub fn Address(&self, Name: &str) -> PathBuf {
        PathBuf::from(format!(
            "/proc/self/fd/{}/{Name}",
            self.Descriptor.as_raw_fd()
        ))
    }

    pub fn Restrict(&self, Name: &str) -> Result<()> {
        rustix::fs::chmodat(
            &self.Descriptor,
            Name,
            Mode::from_raw_mode(0o600),
            AtFlags::empty(),
        )
        .map_err(|_| Fault("Pty.Endpoint"))
    }

    pub fn Remove(&self, Name: &str) -> Result<()> {
        rustix::fs::unlinkat(&self.Descriptor, Name, AtFlags::empty())
            .map_err(|_| Fault("Pty.Endpoint"))
    }

    /// Remove `name` if it exists; an absent entry is already removed.
    pub fn Discard(&self, Name: &str) -> Result<()> {
        match rustix::fs::unlinkat(&self.Descriptor, Name, AtFlags::empty()) {
            Ok(()) | Err(rustix::io::Errno::NOENT) => Ok(()),
            Err(_) => Err(Fault("Pty.Endpoint")),
        }
    }

    pub fn Bind(&self, Name: &str) -> Result<std::os::unix::net::UnixListener> {
        let Listener = std::os::unix::net::UnixListener::bind(self.Address(Name))
            .map_err(|_| Fault("Pty.Endpoint"))?;
        self.Restrict(Name)?;
        Listener
            .set_nonblocking(true)
            .map_err(|_| Fault("Pty.Endpoint"))?;
        Ok(Listener)
    }
}

/// Connect to `name` in `directory` after verifying the directory itself.
pub(super) async fn Connect(
    Directory: &Path,
    Name: &'static str,
) -> Result<tokio::net::UnixStream> {
    let Directory = Directory.to_owned();
    let Opened = tokio::task::spawn_blocking(move || Directory::Open(&Directory))
        .await
        .map_err(|_| Fault("Pty.Task"))??;
    tokio::time::timeout(
        std::time::Duration::from_millis(ArmillaryProtocol::LimitPtyRequestMilliseconds),
        tokio::net::UnixStream::connect(Opened.Address(Name)),
    )
    .await
    .map_err(|_| Fault("Pty.Timeout"))?
    .map_err(|_| Fault("Pty.Transport"))
}
