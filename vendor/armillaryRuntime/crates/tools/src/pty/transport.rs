use super::*;
use serde::{Serialize, de::DeserializeOwned};
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
};

pub(super) async fn read<T: DeserializeOwned>(stream: &mut UnixStream, name: &str) -> Result<T> {
    within(
        stream,
        name,
        Duration::from_millis(armillaryProtocol::LIMIT_PTY_REQUEST_MILLISECONDS),
    )
    .await
}

/// Read one frame within `wait`, for a reply that follows a bounded remote step.
pub(super) async fn within<T: DeserializeOwned>(
    stream: &mut UnixStream,
    name: &str,
    wait: Duration,
) -> Result<T> {
    let bytes = tokio::time::timeout(wait, async {
        let size = stream
            .read_u32()
            .await
            .map_err(|_| fault("pty.transport"))? as usize;
        if size == 0 || size > armillaryProtocol::LIMIT_PTY_FRAME_BYTES as usize {
            return Err(fault("pty.frame"));
        }
        let mut bytes = vec![0; size];
        stream
            .read_exact(&mut bytes)
            .await
            .map_err(|_| fault("pty.transport"))?;
        Ok(bytes)
    })
    .await
    .map_err(|_| fault("pty.timeout"))??;
    let value = serde_json::from_slice(&bytes).map_err(|_| fault("pty.request"))?;
    armillaryProtocol::validate(name, &value).map_err(|_| fault("pty.request"))?;
    serde_json::from_value(value).map_err(|_| fault("pty.request"))
}

pub(super) async fn write(stream: &mut UnixStream, value: &impl Serialize) -> Result<()> {
    let bytes = serde_json::to_vec(value).map_err(|_| fault("pty.request"))?;
    if bytes.len() > armillaryProtocol::LIMIT_PTY_FRAME_BYTES as usize {
        return Err(fault("pty.frame"));
    }
    tokio::time::timeout(
        Duration::from_millis(armillaryProtocol::LIMIT_PTY_REQUEST_MILLISECONDS),
        async {
            stream
                .write_u32(bytes.len() as u32)
                .await
                .map_err(|_| fault("pty.transport"))?;
            stream
                .write_all(&bytes)
                .await
                .map_err(|_| fault("pty.transport"))
        },
    )
    .await
    .map_err(|_| fault("pty.timeout"))?
}
