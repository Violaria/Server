//! Holder supervisor: starts its own pinned executable as a holder for one Job
//! directory, so holders live outside the Host's service lifetime.
use super::{Endpoint::Directory, Transport, *};
use ArmillaryProtocol::{
    LimitPtyConnections, LimitPtyFrameBytes, LimitPtyRequestMilliseconds,
    LimitPtySupervisedHolders, PtyErrorReply, PtySpawnReady, PtySpawnReply, PtySpawnRequest,
};
use std::{os::unix::fs::DirBuilderExt, path::Path, process::Stdio, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixListener,
    sync::Semaphore,
};

pub(super) const Socket: &str = "supervisor.sock";
const Version: &str = "1";

/// Serve spawn requests for holders under `root` until the process is stopped.
pub async fn Supervise(Root: PathBuf) -> Result<()> {
    if !Root.is_absolute() {
        return Err(Fault("Pty.Config"));
    }
    let (Opened, Listener, Own) = {
        let Root = Root.clone();
        tokio::task::spawn_blocking(move || {
            match std::fs::DirBuilder::new().mode(0o700).create(&Root) {
                Ok(()) => {}
                Err(Error) if Error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(_) => return Err(Fault("Pty.Endpoint")),
            }
            let Opened = Directory::Open(&Root)?;
            // A socket left by a stopped supervisor refuses connections; a live one answers.
            if std::os::unix::net::UnixStream::connect(Opened.Address(Socket)).is_ok() {
                return Err(Fault("Pty.Endpoint"));
            }
            Opened.Discard(Socket)?;
            let Listener = Opened.Bind(Socket)?;
            let Own = Digest(&std::fs::read("/proc/self/exe").map_err(|_| Fault("Pty.Config"))?);
            Ok((Opened, Listener, Own))
        })
        .await
        .map_err(|_| Fault("Pty.Task"))??
    };
    let _Root = Opened;
    let Listener = UnixListener::from_std(Listener).map_err(|_| Fault("Pty.Endpoint"))?;
    let Shared = Arc::new(Supervisor {
        Root,
        Own,
        Holders: Arc::new(Semaphore::new(LimitPtySupervisedHolders as usize)),
    });
    let Connections = Arc::new(Semaphore::new(LimitPtyConnections as usize));
    loop {
        let (mut Stream, _) = Listener
            .accept()
            .await
            .map_err(|_| Fault("Pty.Transport"))?;
        if Stream
            .peer_cred()
            .map_err(|_| Fault("Pty.Transport"))?
            .uid()
            != rustix::process::getuid().as_raw()
        {
            continue;
        }
        let Ok(Permit) = Connections.clone().try_acquire_owned() else {
            continue;
        };
        let Shared = Shared.clone();
        tokio::spawn(async move {
            let _Permit = Permit;
            let Reply =
                match Transport::Read::<PtySpawnRequest>(&mut Stream, "PtySpawnRequest").await {
                    Ok(Request) => Shared.Spawn(Request).await,
                    Err(Error) => Err(Error),
                };
            let Reply = match Reply {
                Ok(()) => PtySpawnReply::Ready(PtySpawnReady {
                    Kind: "Ready".into(),
                }),
                Err(Error) => PtySpawnReply::Error(PtyErrorReply {
                    Kind: "Error".into(),
                    Code: Error.Code,
                }),
            };
            // A lost reply leaves a ready holder observable through its binding.
            if let Err(Error) = Transport::Write(&mut Stream, &Reply).await {
                eprintln!("PTY spawn reply was not delivered: {}", Error.Code);
            }
        });
    }
}

struct Supervisor {
    Root: PathBuf,
    Own: String,
    Holders: Arc<Semaphore>,
}

impl Supervisor {
    async fn Spawn(&self, Request: PtySpawnRequest) -> Result<()> {
        if Request.Version != Version {
            return Err(Fault("Pty.Request"));
        }
        if Request.HolderSha256 != self.Own {
            return Err(Fault("Pty.HolderChanged"));
        }
        let Bytes = serde_json::to_vec(&Request.Launch).map_err(|_| Fault("Pty.Config"))?;
        let Launch = PtyLaunchConfig::Decode(&Bytes)?;
        if Launch.JobId != Request.Name {
            return Err(Fault("Pty.Identity"));
        }
        let Permit = self
            .Holders
            .clone()
            .try_acquire_owned()
            .map_err(|_| Fault("Pty.Capacity"))?;
        let mut Child = tokio::process::Command::new("/proc/self/exe")
            .arg("--directory")
            .arg(self.Root.join(&Request.Name))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|_| Fault("Pty.Spawn"))?;
        let Started = Ready(&mut Child, &Bytes).await;
        if let Err(Error) = Started {
            if let Err(Stop) = Child.kill().await {
                eprintln!(
                    "PTY holder that failed to start was not stopped: {}",
                    Stop.kind()
                );
            }
            return Err(Error);
        }
        tokio::spawn(async move {
            let _Permit = Permit;
            if let Err(Error) = Child.wait().await {
                eprintln!("PTY holder was not reaped: {}", Error.kind());
            }
        });
        Ok(())
    }
}

async fn Ready(Child: &mut tokio::process::Child, Launch: &[u8]) -> Result<()> {
    let mut Input = Child.stdin.take().ok_or_else(|| Fault("Pty.Spawn"))?;
    let mut Output = Child.stdout.take().ok_or_else(|| Fault("Pty.Spawn"))?;
    tokio::time::timeout(super::HolderStartup, async {
        Input
            .write_all(Launch)
            .await
            .map_err(|_| Fault("Pty.Transport"))?;
        drop(Input);
        let mut Ready = [0; 6];
        Output
            .read_exact(&mut Ready)
            .await
            .map_err(|_| Fault("Pty.Spawn"))?;
        if &Ready != b"ready\n" {
            return Err(Fault("Pty.Spawn"));
        }
        Ok(())
    })
    .await
    .map_err(|_| Fault("Pty.Timeout"))?
}

/// Ask the supervisor in `root` to start the holder for `launch`.
pub(super) async fn Request(
    Root: &Path,
    HolderSha256: &str,
    Name: &str,
    Launch: &PtyLaunchConfig,
) -> Result<()> {
    let Value = serde_json::to_value(Launch).map_err(|_| Fault("Pty.Config"))?;
    let Launch = match Value {
        serde_json::Value::Object(Map) => Map.into_iter().collect(),
        _ => return Err(Fault("Pty.Config")),
    };
    let Request = PtySpawnRequest {
        Version: Version.into(),
        HolderSha256: HolderSha256.into(),
        Name: Name.into(),
        Launch,
    };
    if serde_json::to_vec(&Request)
        .map_err(|_| Fault("Pty.Config"))?
        .len()
        > LimitPtyFrameBytes as usize
    {
        return Err(Fault("Pty.Frame"));
    }
    let mut Stream = super::Endpoint::Connect(Root, Socket)
        .await
        .map_err(|_| Fault("Pty.Supervisor"))?;
    Transport::Write(&mut Stream, &Request).await?;
    // Allow the holder startup budget plus the bounded request and reply.
    match Transport::Within::<PtySpawnReply>(
        &mut Stream,
        "PtySpawnReply",
        super::HolderStartup + Duration::from_millis(2 * LimitPtyRequestMilliseconds),
    )
    .await?
    {
        PtySpawnReply::Ready(_) => Ok(()),
        PtySpawnReply::Error(Reply) => Err(Fault(&Reply.Code)),
    }
}
