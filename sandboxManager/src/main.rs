use ArmillaryProtocol::{LimitSandboxManagerFrameBytes, SandboxAssignment};
use ArmillarySandboxManager::{Credentials, Manager, Serve};
use serde::Deserialize;
use std::{
    io::{Error, Read},
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
};
use tokio::net::TcpListener;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    Bind: SocketAddr,
    ManagerId: String,
    Credentials: Credentials,
    Journal: PathBuf,
    Inventory: Vec<SandboxAssignment>,
    #[cfg(target_os = "linux")]
    Kvm: Option<ArmillarySandboxManager::Kvm::Config>,
}

fn ReadSettings() -> std::io::Result<Settings> {
    let mut Args = std::env::args_os().skip(1);
    let Path = Args
        .next()
        .ok_or_else(|| Error::other("Sandbox.ConfigMissing"))?;
    if Args.next().is_some() {
        return Err(Error::other("Sandbox.Invalid"));
    }
    let mut Bytes = Vec::new();
    std::fs::File::open(Path)?
        .take(LimitSandboxManagerFrameBytes + 1)
        .read_to_end(&mut Bytes)?;
    if Bytes.len() > LimitSandboxManagerFrameBytes as usize {
        return Err(Error::other("Sandbox.Invalid"));
    }
    let Config: Settings =
        serde_json::from_slice(&Bytes).map_err(|_| Error::other("Sandbox.Invalid"))?;
    if Config.Bind.ip().is_unspecified() || Config.Bind.port() == 0 {
        return Err(Error::other("Sandbox.Invalid"));
    }
    Ok(Config)
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let Config = ReadSettings()?;
    #[cfg(target_os = "linux")]
    let RelayRoot = Config
        .Kvm
        .as_ref()
        .filter(|Settings| Settings.Relay)
        .map(|Settings| {
            Settings
                .DeviceSockets
                .clone()
                .ok_or_else(|| Error::other("Sandbox.Invalid"))
        })
        .transpose()?;
    #[cfg(target_os = "linux")]
    let Backend = if let Some(Settings) = Config.Kvm {
        let Entries = Config.Inventory.clone();
        let Kvm = tokio::task::spawn_blocking(move || {
            ArmillarySandboxManager::Kvm::Kvm::Open(Settings, &Entries)
        })
        .await
        .map_err(|_| Error::other("Sandbox.Unavailable"))?
        .map_err(|E| Error::other(E.Code))?;
        Some(Arc::new(Kvm) as Arc<dyn ArmillarySandboxManager::Backend>)
    } else {
        None
    };
    #[cfg(not(target_os = "linux"))]
    let Backend = None;
    let Manager = Manager::Open(Config.ManagerId, Config.Inventory, &Config.Journal, Backend)
        .await
        .map_err(|E| Error::other(E.Code))?;
    #[cfg(target_os = "linux")]
    let Manager = match RelayRoot {
        Some(Root) => Manager.WithRelay(Root).map_err(|E| Error::other(E.Code))?,
        None => Manager,
    };
    let Listener = TcpListener::bind(Config.Bind).await?;
    Serve(Listener, Config.Credentials, Arc::new(Manager))
        .await
        .map_err(|E| Error::other(E.Code))
}
