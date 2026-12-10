use super::{control, native, state::Shared, transport, *};
use crate::process::ProcessGroup;
use armillaryProtocol::{PtyErrorReply, PtyReply, PtyState, PtyViewReply};
use std::{
    fs::{File, OpenOptions},
    io::Write,
    os::unix::{
        fs::{DirBuilderExt, OpenOptionsExt},
        process::ExitStatusExt,
    },
    path::Path,
    sync::Arc,
    time::Duration,
};
use tokio::{net::UnixListener, sync::Semaphore, task::JoinSet};

pub async fn run(directory: PathBuf, config: PtyLaunchConfig) -> Result<()> {
    runReady(directory, config, None).await
}

pub async fn runReady(
    directory: PathBuf,
    config: PtyLaunchConfig,
    ready: Option<tokio::sync::oneshot::Sender<()>>,
) -> Result<()> {
    config.validate()?;
    let identity = config.identity()?;
    let (prepared, opened, listener, size) = {
        let identity = identity.clone();
        tokio::task::spawn_blocking(move || {
            let (opened, listener) = endpoint(&directory, &config.workspace, &identity)?;
            let prepared = native::prepare(&config)?;
            Ok::<_, Fault>((prepared, opened, listener, config.size))
        })
        .await
        .map_err(|_| fault("pty.task"))??
    };
    let listener = UnixListener::from_std(listener).map_err(|_| fault("pty.endpoint"))?;
    let master = prepared.master.clone();
    let shared = Shared::new(identity, size, prepared.outputLimitBytes);
    let _cancelOnExit = shared.cancel.clone().drop_guard();
    let running = shared.clone();
    let execution = tokio::spawn(async move { execute(prepared, running).await });
    let supervisor = shared.clone();
    let supervisor = tokio::spawn(async move {
        let _finishedOnExit = supervisor.finished.clone().drop_guard();
        let result = execution
            .await
            .map_err(|_| fault("pty.task"))
            .and_then(|value| value);
        if let Err(error) = result {
            let mut state = supervisor.state.lock().await;
            state.terminal = PtyState::Failed;
            state.faultCode = Some(error.code);
        }
        supervisor.changed.notify_waiters();
        supervisor.finished.cancel();
    });
    if let Some(ready) = ready
        && ready.send(()).is_err()
    {
        // The owner lost the readiness reply. The bound holder remains observable.
        eprintln!("PTY readiness observer disconnected");
    }
    let result = serve(listener, shared.clone(), master).await;
    shared.cancel.cancel();
    supervisor.await.map_err(|_| fault("pty.task"))?;
    tokio::task::spawn_blocking(move || opened.remove("holder.sock"))
        .await
        .map_err(|_| fault("pty.task"))??;
    result
}

fn endpoint(
    directory: &Path,
    workspace: &Path,
    identity: &PtyIdentity,
) -> Result<(super::endpoint::Directory, std::os::unix::net::UnixListener)> {
    if !directory.is_absolute() {
        return Err(fault("pty.endpoint"));
    }
    let workspace = workspace
        .canonicalize()
        .map_err(|_| fault("pty.endpoint"))?;
    let parent = directory
        .parent()
        .ok_or_else(|| fault("pty.endpoint"))?
        .canonicalize()
        .map_err(|_| fault("pty.endpoint"))?;
    if parent.starts_with(workspace) {
        return Err(fault("pty.endpoint"));
    }
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(directory)
        .map_err(|_| fault("pty.endpoint"))?;
    let opened = super::endpoint::Directory::open(directory)?;
    let listener = opened.bind("holder.sock")?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(directory.join("identity.json"))
        .map_err(|_| fault("pty.endpoint"))?;
    let bytes = serde_json::to_vec(identity).map_err(|_| fault("pty.config"))?;
    file.write_all(&bytes)
        .and_then(|()| file.sync_all())
        .map_err(|_| fault("pty.endpoint"))?;
    Ok((opened, listener))
}

async fn serve(listener: UnixListener, shared: Arc<Shared>, master: Arc<File>) -> Result<()> {
    let slots = Arc::new(Semaphore::new(
        armillaryProtocol::LIMIT_PTY_CONNECTIONS as usize,
    ));
    let mut connections = JoinSet::new();
    let retention = tokio::time::sleep(Duration::from_secs(
        armillaryProtocol::LIMIT_PTY_RETENTION_SECONDS,
    ));
    tokio::pin!(retention);
    let mut finished = false;
    loop {
        tokio::select! {
            _ = shared.finished.cancelled(), if !finished => {
                finished = true;
                retention.as_mut().reset(tokio::time::Instant::now() + Duration::from_secs(armillaryProtocol::LIMIT_PTY_RETENTION_SECONDS));
            }
            _ = &mut retention, if finished => break,
            Some(result) = connections.join_next(), if !connections.is_empty() => {
                result.map_err(|_| fault("pty.task"))?;
            }
            connection = listener.accept() => {
                let (mut stream, _) = connection.map_err(|_| fault("pty.transport"))?;
                if stream.peer_cred().map_err(|_| fault("pty.transport"))?.uid() != rustix::process::getuid().as_raw() { continue; }
                if connections.len() >= armillaryProtocol::LIMIT_PTY_CONNECTIONS as usize { continue; }
                let Ok(permit) = slots.clone().try_acquire_owned() else { continue; };
                let (shared, master) = (shared.clone(), master.clone());
                connections.spawn(async move {
                    let _permit = permit;
                    let result = match transport::read(&mut stream, "PtyRequest").await {
                        Ok(request) => control::dispatch(&shared, &master, request).await,
                        Err(error) => Err(error),
                    };
                    let reply = match result {
                        Ok(view) => PtyReply::View(PtyViewReply { kind: "view".into(), view }),
                        Err(error) => PtyReply::Error(PtyErrorReply { kind: "error".into(), code: error.code }),
                    };
                    // The effect and receipt are already settled. A missing observer
                    // must not undo or replay them; the exact sequence can reconnect.
                    if let Err(error) = transport::write(&mut stream, &reply).await {
                        eprintln!("PTY observer reply was not delivered: {}", error.code);
                    }
                });
            }
        }
    }
    connections.abort_all();
    while connections.join_next().await.is_some() {}
    Ok(())
}

async fn execute(prepared: native::Prepared, shared: Arc<Shared>) -> Result<()> {
    let native::Prepared {
        workspace,
        lease,
        mut command,
        master,
        timeoutSeconds,
        expiresAt,
        ..
    } = prepared;
    let _workspace = workspace;
    let _lease = lease;
    let timeout = match expiresAt {
        Some(expiresAt) => Duration::from_millis(
            expiresAt
                .checked_sub(now()?)
                .filter(|remaining| *remaining > 0)
                .ok_or_else(|| fault("pty.expired"))?,
        )
        .min(Duration::from_secs(timeoutSeconds)),
        None => Duration::from_secs(timeoutSeconds),
    };
    let mut child = command.spawn().map_err(|_| fault("pty.spawn"))?;
    drop(command);
    let mut group = ProcessGroup::of(&child).ok_or_else(|| fault("pty.spawn"))?;
    let outputState = shared.clone();
    let mut output = tokio::task::spawn_blocking(move || capture(master, outputState, timeout));
    let deadline = tokio::time::sleep(timeout);
    tokio::pin!(deadline);
    let (terminal, status, outputFinished) = tokio::select! {
        status = child.wait() => (PtyState::Exited, status, false),
        _ = shared.cancel.cancelled() => {
            (PtyState::Cancelled, terminate(&mut child, &group).await, false)
        }
        _ = &mut deadline => {
            (PtyState::TimedOut, terminate(&mut child, &group).await, false)
        }
        result = &mut output => {
            let result = result.map_err(|_| fault("pty.task")).and_then(|value| value);
            if let Err(error) = result {
                shared.state.lock().await.faultCode = Some(error.code);
                (PtyState::Failed, terminate(&mut child, &group).await, true)
            } else {
                let (terminal, status) = tokio::select! {
                    status = child.wait() => (PtyState::Exited, status),
                    _ = shared.cancel.cancelled() => (PtyState::Cancelled, terminate(&mut child, &group).await),
                    _ = &mut deadline => (PtyState::TimedOut, terminate(&mut child, &group).await),
                };
                (terminal, status, true)
            }
        }
    };
    let status = status.map_err(|_| fault("pty.io"))?;
    group.disarm();
    if !outputFinished {
        match tokio::time::timeout(
            Duration::from_millis(armillaryProtocol::LIMIT_PTY_DRAIN_MILLISECONDS),
            &mut output,
        )
        .await
        {
            Ok(result) => result.map_err(|_| fault("pty.task"))??,
            Err(_) => {
                output.abort();
                return Err(fault("pty.output"));
            }
        }
    }
    let mut state = shared.state.lock().await;
    state.terminal = if state.faultCode.is_some() {
        PtyState::Failed
    } else {
        terminal
    };
    state.exitCode = status.code().map(|code| code as u64);
    state.signal = status.signal().map(|signal| signal as u64);
    shared.changed.notify_waiters();
    Ok(())
}

async fn terminate(
    child: &mut tokio::process::Child,
    group: &ProcessGroup,
) -> std::io::Result<std::process::ExitStatus> {
    group.terminate();
    tokio::time::timeout(
        Duration::from_millis(armillaryProtocol::LIMIT_PTY_REQUEST_MILLISECONDS),
        child.wait(),
    )
    .await
    .map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "Sandbox did not exit after termination",
        )
    })?
}

fn capture(master: Arc<File>, shared: Arc<Shared>, timeout: Duration) -> Result<()> {
    let deadline = std::time::Instant::now()
        + timeout
        + Duration::from_millis(armillaryProtocol::LIMIT_PTY_DRAIN_MILLISECONDS);
    let mut buffer = [0; 4096];
    loop {
        native::ready(&master, rustix::event::PollFlags::IN, deadline)?;
        let count = match rustix::io::read(&master, &mut buffer) {
            Ok(0) | Err(rustix::io::Errno::IO) => return Ok(()),
            Err(rustix::io::Errno::AGAIN | rustix::io::Errno::INTR) => continue,
            Err(_) => return Err(fault("pty.output")),
            Ok(count) => count,
        };
        shared.state.blocking_lock().append(&buffer[..count])?;
        shared.changed.notify_waiters();
    }
}
