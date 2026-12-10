//! Holder supervisor: starts its own pinned executable as a holder for one Job
//! directory, so holders live outside the Host's service lifetime.
use super::{endpoint::Directory, transport, *};
use armillaryProtocol::{
    LIMIT_PTY_CONNECTIONS, LIMIT_PTY_FRAME_BYTES, LIMIT_PTY_REQUEST_MILLISECONDS,
    LIMIT_PTY_SUPERVISED_HOLDERS, PtyErrorReply, PtySpawnReady, PtySpawnReply, PtySpawnRequest,
};
use std::{os::unix::fs::DirBuilderExt, path::Path, process::Stdio, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixListener,
    sync::Semaphore,
};

pub(super) const SOCKET: &str = "supervisor.sock";
const VERSION: &str = "1";

/// Serve spawn requests for holders under `root` until the process is stopped.
pub async fn supervise(root: PathBuf) -> Result<()> {
    if !root.is_absolute() {
        return Err(fault("pty.config"));
    }
    let (opened, listener, own) = {
        let root = root.clone();
        tokio::task::spawn_blocking(move || {
            match std::fs::DirBuilder::new().mode(0o700).create(&root) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(_) => return Err(fault("pty.endpoint")),
            }
            let opened = Directory::open(&root)?;
            // A socket left by a stopped supervisor refuses connections; a live one answers.
            if std::os::unix::net::UnixStream::connect(opened.address(SOCKET)).is_ok() {
                return Err(fault("pty.endpoint"));
            }
            opened.discard(SOCKET)?;
            let listener = opened.bind(SOCKET)?;
            let own = digest(&std::fs::read("/proc/self/exe").map_err(|_| fault("pty.config"))?);
            Ok((opened, listener, own))
        })
        .await
        .map_err(|_| fault("pty.task"))??
    };
    let _root = opened;
    let listener = UnixListener::from_std(listener).map_err(|_| fault("pty.endpoint"))?;
    let shared = Arc::new(Supervisor {
        root,
        own,
        holders: Arc::new(Semaphore::new(LIMIT_PTY_SUPERVISED_HOLDERS as usize)),
    });
    let connections = Arc::new(Semaphore::new(LIMIT_PTY_CONNECTIONS as usize));
    loop {
        let (mut stream, _) = listener
            .accept()
            .await
            .map_err(|_| fault("pty.transport"))?;
        if stream
            .peer_cred()
            .map_err(|_| fault("pty.transport"))?
            .uid()
            != rustix::process::getuid().as_raw()
        {
            continue;
        }
        let Ok(permit) = connections.clone().try_acquire_owned() else {
            continue;
        };
        let shared = shared.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let reply =
                match transport::read::<PtySpawnRequest>(&mut stream, "PtySpawnRequest").await {
                    Ok(request) => shared.spawn(request).await,
                    Err(error) => Err(error),
                };
            let reply = match reply {
                Ok(()) => PtySpawnReply::Ready(PtySpawnReady {
                    kind: "ready".into(),
                }),
                Err(error) => PtySpawnReply::Error(PtyErrorReply {
                    kind: "error".into(),
                    code: error.code,
                }),
            };
            // A lost reply leaves a ready holder observable through its binding.
            if let Err(error) = transport::write(&mut stream, &reply).await {
                eprintln!("PTY spawn reply was not delivered: {}", error.code);
            }
        });
    }
}

struct Supervisor {
    root: PathBuf,
    own: String,
    holders: Arc<Semaphore>,
}

impl Supervisor {
    async fn spawn(&self, request: PtySpawnRequest) -> Result<()> {
        if request.version != VERSION {
            return Err(fault("pty.request"));
        }
        if request.holderSha256 != self.own {
            return Err(fault("pty.holderChanged"));
        }
        let bytes = serde_json::to_vec(&request.launch).map_err(|_| fault("pty.config"))?;
        let launch = PtyLaunchConfig::decode(&bytes)?;
        if launch.jobId != request.name {
            return Err(fault("pty.identity"));
        }
        let permit = self
            .holders
            .clone()
            .try_acquire_owned()
            .map_err(|_| fault("pty.capacity"))?;
        let mut child = tokio::process::Command::new("/proc/self/exe")
            .arg("--directory")
            .arg(self.root.join(&request.name))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|_| fault("pty.spawn"))?;
        let started = ready(&mut child, &bytes).await;
        if let Err(error) = started {
            if let Err(stop) = child.kill().await {
                eprintln!(
                    "PTY holder that failed to start was not stopped: {}",
                    stop.kind()
                );
            }
            return Err(error);
        }
        tokio::spawn(async move {
            let _permit = permit;
            if let Err(error) = child.wait().await {
                eprintln!("PTY holder was not reaped: {}", error.kind());
            }
        });
        Ok(())
    }
}

async fn ready(child: &mut tokio::process::Child, launch: &[u8]) -> Result<()> {
    let mut input = child.stdin.take().ok_or_else(|| fault("pty.spawn"))?;
    let mut output = child.stdout.take().ok_or_else(|| fault("pty.spawn"))?;
    tokio::time::timeout(super::HOLDER_STARTUP, async {
        input
            .write_all(launch)
            .await
            .map_err(|_| fault("pty.transport"))?;
        drop(input);
        let mut ready = [0; 6];
        output
            .read_exact(&mut ready)
            .await
            .map_err(|_| fault("pty.spawn"))?;
        if &ready != b"ready\n" {
            return Err(fault("pty.spawn"));
        }
        Ok(())
    })
    .await
    .map_err(|_| fault("pty.timeout"))?
}

/// Ask the supervisor in `root` to start the holder for `launch`.
pub(super) async fn request(
    root: &Path,
    holderSha256: &str,
    name: &str,
    launch: &PtyLaunchConfig,
) -> Result<()> {
    let value = serde_json::to_value(launch).map_err(|_| fault("pty.config"))?;
    let launch = match value {
        serde_json::Value::Object(map) => map.into_iter().collect(),
        _ => return Err(fault("pty.config")),
    };
    let request = PtySpawnRequest {
        version: VERSION.into(),
        holderSha256: holderSha256.into(),
        name: name.into(),
        launch,
    };
    if serde_json::to_vec(&request)
        .map_err(|_| fault("pty.config"))?
        .len()
        > LIMIT_PTY_FRAME_BYTES as usize
    {
        return Err(fault("pty.frame"));
    }
    let mut stream = super::endpoint::connect(root, SOCKET)
        .await
        .map_err(|_| fault("pty.supervisor"))?;
    transport::write(&mut stream, &request).await?;
    // Allow the holder startup budget plus the bounded request and reply.
    match transport::within::<PtySpawnReply>(
        &mut stream,
        "PtySpawnReply",
        super::HOLDER_STARTUP + Duration::from_millis(2 * LIMIT_PTY_REQUEST_MILLISECONDS),
    )
    .await?
    {
        PtySpawnReply::Ready(_) => Ok(()),
        PtySpawnReply::Error(reply) => Err(fault(&reply.code)),
    }
}
