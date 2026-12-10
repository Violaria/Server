use armillaryTools::pty::{PtyLaunchConfig, runReady, supervise};
use std::{path::PathBuf, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    if let Err(error) = execute().await {
        eprintln!("{}", error.code);
        std::process::exit(1);
    }
}

async fn execute() -> armillaryCore::Result<()> {
    let arguments: Vec<_> = std::env::args_os().skip(1).collect();
    if arguments.len() == 3 && arguments[0] == "supervise" && arguments[1] == "--root" {
        return supervise(PathBuf::from(&arguments[2])).await;
    }
    if arguments.len() != 2 || arguments[0] != "--directory" {
        return Err(armillaryCore::Fault::new(
            "pty.config",
            "Expected --directory and launch JSON on stdin, or supervise --root",
        ));
    }
    let mut bytes = Vec::new();
    tokio::time::timeout(
        Duration::from_millis(armillaryProtocol::LIMIT_PTY_REQUEST_MILLISECONDS),
        tokio::io::stdin()
            .take(armillaryProtocol::LIMIT_PTY_FRAME_BYTES + 1)
            .read_to_end(&mut bytes),
    )
    .await
    .map_err(|_| armillaryCore::Fault::new("pty.timeout", "Launch input timed out"))?
    .map_err(|_| armillaryCore::Fault::new("pty.config", "Launch input is unreadable"))?;
    let (ready, received) = tokio::sync::oneshot::channel();
    let running = runReady(
        PathBuf::from(&arguments[1]),
        PtyLaunchConfig::decode(&bytes)?,
        Some(ready),
    );
    tokio::pin!(running);
    tokio::select! {
        result = &mut running => return result,
        ready = received => ready.map_err(|_| armillaryCore::Fault::new("pty.spawn", "Holder did not become ready"))?,
    }
    // Closing this pipe only detaches its observer; it must not kill a bound execution.
    if let Err(error) = tokio::io::stdout().write_all(b"ready\n").await {
        eprintln!("PTY readiness was not delivered: {}", error.kind());
    }
    running.await
}
