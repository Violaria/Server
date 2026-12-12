use ArmillaryTools::Pty::{PtyLaunchConfig, RunReady, Supervise};
use std::{path::PathBuf, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    if let Err(Error) = Execute().await {
        eprintln!("{}", Error.Code);
        std::process::exit(1);
    }
}

async fn Execute() -> ArmillaryServerPorts::Result<()> {
    let Arguments: Vec<_> = std::env::args_os().skip(1).collect();
    if Arguments.len() == 3 && Arguments[0] == "supervise" && Arguments[1] == "--root" {
        return Supervise(PathBuf::from(&Arguments[2])).await;
    }
    if Arguments.len() != 2 || Arguments[0] != "--directory" {
        return Err(ArmillaryServerPorts::Fault::New(
            "Pty.Config",
            "Expected --directory and launch JSON on stdin, or supervise --root",
        ));
    }
    let mut Bytes = Vec::new();
    tokio::time::timeout(
        Duration::from_millis(ArmillaryProtocol::LimitPtyRequestMilliseconds),
        tokio::io::stdin()
            .take(ArmillaryProtocol::LimitPtyFrameBytes + 1)
            .read_to_end(&mut Bytes),
    )
    .await
    .map_err(|_| ArmillaryServerPorts::Fault::New("Pty.Timeout", "Launch input timed out"))?
    .map_err(|_| ArmillaryServerPorts::Fault::New("Pty.Config", "Launch input is unreadable"))?;
    let (Ready, Received) = tokio::sync::oneshot::channel();
    let Running = RunReady(
        PathBuf::from(&Arguments[1]),
        PtyLaunchConfig::Decode(&Bytes)?,
        Some(Ready),
    );
    tokio::pin!(Running);
    tokio::select! {
        Result = &mut Running => return Result,
        Ready = Received => Ready.map_err(|_| ArmillaryServerPorts::Fault::New("Pty.Spawn", "Holder did not become ready"))?,
    }
    // Closing this pipe only detaches its observer; it must not kill a bound execution.
    if let Err(Error) = tokio::io::stdout().write_all(b"ready\n").await {
        eprintln!("PTY readiness was not delivered: {}", Error.kind());
    }
    Running.await
}
