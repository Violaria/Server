//! Private management transport. It has no dependency on the public HTTP
//! router, device streams, session credentials, or a shell command parser.
use ArmillaryProtocol::*;
use ArmillaryServerPorts::{
    Digest, Fault, Result,
    Sandboxes::{Control, Inventory},
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::Instant,
};
use tokio_rustls::{TlsAcceptor, TlsConnector};

mod Certificates;
mod Dispatch;
mod Journal;
#[cfg(target_os = "linux")]
mod Relay;
mod Transport;
pub use Certificates::Credentials;
pub use Dispatch::{Backend, Manager, Outcome, ParametersDigest};
#[cfg(target_os = "linux")]
pub use Relay::{Channel, RelayClient};
pub use Transport::{Client, Serve};

fn Invalid() -> Fault {
    Fault::New("Sandbox.Invalid", "Invalid sandbox management data")
}
fn Unavailable() -> Fault {
    Fault::New("Sandbox.Unavailable", "Sandbox manager unavailable")
}
fn Expired() -> Fault {
    Fault::New(
        "Sandbox.RequestExpired",
        "Sandbox management deadline elapsed",
    )
}
fn Absent() -> Fault {
    Fault::New("Sandbox.NotFound", "Sandbox entry not found")
}
fn Conflict() -> Fault {
    Fault::New(
        "Sandbox.OperationConflict",
        "Operation or approval already bound",
    )
}
fn Now() -> Result<u64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Unavailable())?
        .as_millis()
        .try_into()
        .map_err(|_| Unavailable())
}

const Timeout: Duration = Duration::from_millis(LimitSandboxManagerRequestMilliseconds);

fn Deadline(Expires: u64) -> Result<Instant> {
    let Start = Instant::now();
    let Remaining = Expires
        .checked_sub(Now()?)
        .filter(|Ms| (1..=LimitSandboxManagerRequestMilliseconds).contains(Ms))
        .ok_or_else(Expired)?;
    Ok(Start + Duration::from_millis(Remaining))
}

fn Encode<T: Serialize>(Value: &T) -> Result<Vec<u8>> {
    let Bytes = serde_json::to_vec(Value).map_err(|_| Invalid())?;
    if Bytes.len() > LimitSandboxManagerFrameBytes as usize {
        return Err(Invalid());
    }
    Ok(Bytes)
}

/// Round-tripping through the typed DTO also rejects duplicate fields,
/// alternate encodings and fields a permissive decoder might have ignored.
fn Decode<T: Serialize + DeserializeOwned>(Name: &str, Bytes: &[u8]) -> Result<T> {
    if Bytes.len() > LimitSandboxManagerFrameBytes as usize {
        return Err(Invalid());
    }
    let Raw: serde_json::Value = serde_json::from_slice(Bytes).map_err(|_| Invalid())?;
    ValidateDocument(Name, &Raw).map_err(|_| Invalid())?;
    let Value = serde_json::from_value(Raw).map_err(|_| Invalid())?;
    if Encode(&Value)? != Bytes {
        return Err(Invalid());
    }
    Ok(Value)
}

#[cfg(target_os = "linux")]
pub mod Kvm;
