use super::{Control, Native, State::Shared, Transport, *};
use crate::Process::ProcessGroup;
use ArmillaryProtocol::{PtyErrorReply, PtyReply, PtyState, PtyViewReply};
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

pub async fn Run(Directory: PathBuf, Config: PtyLaunchConfig) -> Result<()> {
    RunReady(Directory, Config, None).await
}

pub async fn RunReady(
    Directory: PathBuf,
    Config: PtyLaunchConfig,
    Ready: Option<tokio::sync::oneshot::Sender<()>>,
) -> Result<()> {
    Config.Validate()?;
    let Identity = Config.Identity()?;
    let (Prepared, Opened, Listener, Size) = {
        let Identity = Identity.clone();
        tokio::task::spawn_blocking(move || {
            let (Opened, Listener) = Endpoint(&Directory, &Config.Workspace, &Identity)?;
            let Prepared = Native::Prepare(&Config)?;
            Ok::<_, Fault>((Prepared, Opened, Listener, Config.Size))
        })
        .await
        .map_err(|_| Fault("Pty.Task"))??
    };
    let Listener = UnixListener::from_std(Listener).map_err(|_| Fault("Pty.Endpoint"))?;
    let Master = Prepared.Master.clone();
    let Shared = Shared::New(Identity, Size, Prepared.OutputLimitBytes);
    let _CancelOnExit = Shared.Cancel.clone().drop_guard();
    let Running = Shared.clone();
    let Execution = tokio::spawn(async move { Execute(Prepared, Running).await });
    let Supervisor = Shared.clone();
    let Supervisor = tokio::spawn(async move {
        let _FinishedOnExit = Supervisor.Finished.clone().drop_guard();
        let Result = Execution
            .await
            .map_err(|_| Fault("Pty.Task"))
            .and_then(|Value| Value);
        if let Err(Error) = Result {
            let mut State = Supervisor.State.lock().await;
            State.Terminal = PtyState::Failed;
            State.FaultCode = Some(Error.Code);
        }
        Supervisor.Changed.notify_waiters();
        Supervisor.Finished.cancel();
    });
    if let Some(Ready) = Ready
        && Ready.send(()).is_err()
    {
        // The owner lost the readiness reply. The bound holder remains observable.
        eprintln!("PTY readiness observer disconnected");
    }
    let Result = Serve(Listener, Shared.clone(), Master).await;
    Shared.Cancel.cancel();
    Supervisor.await.map_err(|_| Fault("Pty.Task"))?;
    tokio::task::spawn_blocking(move || Opened.Remove("holder.sock"))
        .await
        .map_err(|_| Fault("Pty.Task"))??;
    Result
}

fn Endpoint(
    Directory: &Path,
    Workspace: &Path,
    Identity: &PtyIdentity,
) -> Result<(super::Endpoint::Directory, std::os::unix::net::UnixListener)> {
    if !Directory.is_absolute() {
        return Err(Fault("Pty.Endpoint"));
    }
    let Workspace = Workspace
        .canonicalize()
        .map_err(|_| Fault("Pty.Endpoint"))?;
    let Parent = Directory
        .parent()
        .ok_or_else(|| Fault("Pty.Endpoint"))?
        .canonicalize()
        .map_err(|_| Fault("Pty.Endpoint"))?;
    if Parent.starts_with(Workspace) {
        return Err(Fault("Pty.Endpoint"));
    }
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(Directory)
        .map_err(|_| Fault("Pty.Endpoint"))?;
    let Opened = super::Endpoint::Directory::Open(Directory)?;
    let Listener = Opened.Bind("holder.sock")?;
    let mut File = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(Directory.join("identity.json"))
        .map_err(|_| Fault("Pty.Endpoint"))?;
    let Bytes = serde_json::to_vec(Identity).map_err(|_| Fault("Pty.Config"))?;
    File.write_all(&Bytes)
        .and_then(|()| File.sync_all())
        .map_err(|_| Fault("Pty.Endpoint"))?;
    Ok((Opened, Listener))
}

async fn Serve(Listener: UnixListener, Shared: Arc<Shared>, Master: Arc<File>) -> Result<()> {
    let Slots = Arc::new(Semaphore::new(
        ArmillaryProtocol::LimitPtyConnections as usize,
    ));
    let mut Connections = JoinSet::new();
    let Retention = tokio::time::sleep(Duration::from_secs(
        ArmillaryProtocol::LimitPtyRetentionSeconds,
    ));
    tokio::pin!(Retention);
    let mut Finished = false;
    loop {
        tokio::select! {
            _ = Shared.Finished.cancelled(), if !Finished => {
                Finished = true;
                Retention.as_mut().reset(tokio::time::Instant::now() + Duration::from_secs(ArmillaryProtocol::LimitPtyRetentionSeconds));
            }
            _ = &mut Retention, if Finished => break,
            Some(Result) = Connections.join_next(), if !Connections.is_empty() => {
                Result.map_err(|_| Fault("Pty.Task"))?;
            }
            Connection = Listener.accept() => {
                let (mut Stream, _) = Connection.map_err(|_| Fault("Pty.Transport"))?;
                if Stream.peer_cred().map_err(|_| Fault("Pty.Transport"))?.uid() != rustix::process::getuid().as_raw() { continue; }
                if Connections.len() >= ArmillaryProtocol::LimitPtyConnections as usize { continue; }
                let Ok(Permit) = Slots.clone().try_acquire_owned() else { continue; };
                let (Shared, Master) = (Shared.clone(), Master.clone());
                Connections.spawn(async move {
                    let _Permit = Permit;
                    let Result = match Transport::Read(&mut Stream, "PtyRequest").await {
                        Ok(Request) => Control::Dispatch(&Shared, &Master, Request).await,
                        Err(Error) => Err(Error),
                    };
                    let Reply = match Result {
                        Ok(View) => PtyReply::View(PtyViewReply { Kind: "View".into(), View }),
                        Err(Error) => PtyReply::Error(PtyErrorReply { Kind: "Error".into(), Code: Error.Code }),
                    };
                    // The effect and receipt are already settled. A missing observer
                    // must not undo or replay them; the exact sequence can reconnect.
                    if let Err(Error) = Transport::Write(&mut Stream, &Reply).await {
                        eprintln!("PTY observer reply was not delivered: {}", Error.Code);
                    }
                });
            }
        }
    }
    Connections.abort_all();
    while Connections.join_next().await.is_some() {}
    Ok(())
}

async fn Execute(Prepared: Native::Prepared, Shared: Arc<Shared>) -> Result<()> {
    let Native::Prepared {
        Workspace,
        Lease,
        mut Command,
        Master,
        TimeoutSeconds,
        ExpiresAt,
        ..
    } = Prepared;
    let _Workspace = Workspace;
    let _Lease = Lease;
    let Timeout = match ExpiresAt {
        Some(ExpiresAt) => Duration::from_millis(
            ExpiresAt
                .checked_sub(Now()?)
                .filter(|Remaining| *Remaining > 0)
                .ok_or_else(|| Fault("Pty.Expired"))?,
        )
        .min(Duration::from_secs(TimeoutSeconds)),
        None => Duration::from_secs(TimeoutSeconds),
    };
    let mut Child = Command.Spawn().map_err(|_| Fault("Pty.Spawn"))?;
    drop(Command);
    let mut Group = ProcessGroup::Of(&Child).ok_or_else(|| Fault("Pty.Spawn"))?;
    let OutputState = Shared.clone();
    let mut Output = tokio::task::spawn_blocking(move || Capture(Master, OutputState, Timeout));
    let Deadline = tokio::time::sleep(Timeout);
    tokio::pin!(Deadline);
    let (Terminal, Status, OutputFinished) = tokio::select! {
        Status = Child.wait() => (PtyState::Exited, Status, false),
        _ = Shared.Cancel.cancelled() => {
            (PtyState::Cancelled, Terminate(&mut Child, &Group).await, false)
        }
        _ = &mut Deadline => {
            (PtyState::TimedOut, Terminate(&mut Child, &Group).await, false)
        }
        Result = &mut Output => {
            let Result = Result.map_err(|_| Fault("Pty.Task")).and_then(|Value| Value);
            if let Err(Error) = Result {
                Shared.State.lock().await.FaultCode = Some(Error.Code);
                (PtyState::Failed, Terminate(&mut Child, &Group).await, true)
            } else {
                let (Terminal, Status) = tokio::select! {
                    Status = Child.wait() => (PtyState::Exited, Status),
                    _ = Shared.Cancel.cancelled() => (PtyState::Cancelled, Terminate(&mut Child, &Group).await),
                    _ = &mut Deadline => (PtyState::TimedOut, Terminate(&mut Child, &Group).await),
                };
                (Terminal, Status, true)
            }
        }
    };
    let Status = Status.map_err(|_| Fault("Pty.Io"))?;
    Group.Disarm();
    if !OutputFinished {
        match tokio::time::timeout(
            Duration::from_millis(ArmillaryProtocol::LimitPtyDrainMilliseconds),
            &mut Output,
        )
        .await
        {
            Ok(Result) => Result.map_err(|_| Fault("Pty.Task"))??,
            Err(_) => {
                Output.abort();
                return Err(Fault("Pty.Output"));
            }
        }
    }
    let mut State = Shared.State.lock().await;
    State.Terminal = if State.FaultCode.is_some() {
        PtyState::Failed
    } else {
        Terminal
    };
    State.ExitCode = Status.code().map(|Code| Code as u64);
    State.Signal = Status.signal().map(|Signal| Signal as u64);
    Shared.Changed.notify_waiters();
    Ok(())
}

async fn Terminate(
    Child: &mut tokio::process::Child,
    Group: &ProcessGroup,
) -> std::io::Result<std::process::ExitStatus> {
    Group.Terminate();
    tokio::time::timeout(
        Duration::from_millis(ArmillaryProtocol::LimitPtyRequestMilliseconds),
        Child.wait(),
    )
    .await
    .map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "Sandbox did not exit after termination",
        )
    })?
}

fn Capture(Master: Arc<File>, Shared: Arc<Shared>, Timeout: Duration) -> Result<()> {
    let Deadline = std::time::Instant::now()
        + Timeout
        + Duration::from_millis(ArmillaryProtocol::LimitPtyDrainMilliseconds);
    let mut Buffer = [0; 4096];
    loop {
        Native::Ready(&Master, rustix::event::PollFlags::IN, Deadline)?;
        let Count = match rustix::io::read(&Master, &mut Buffer) {
            Ok(0) | Err(rustix::io::Errno::IO) => return Ok(()),
            Err(rustix::io::Errno::AGAIN | rustix::io::Errno::INTR) => continue,
            Err(_) => return Err(Fault("Pty.Output")),
            Ok(Count) => Count,
        };
        Shared.State.blocking_lock().Append(&Buffer[..Count])?;
        Shared.Changed.notify_waiters();
    }
}
