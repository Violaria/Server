use super::*;
use serde::{Serialize, de::DeserializeOwned};
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
};

pub(super) async fn Read<T: DeserializeOwned>(Stream: &mut UnixStream, Name: &str) -> Result<T> {
    Within(
        Stream,
        Name,
        Duration::from_millis(ArmillaryProtocol::LimitPtyRequestMilliseconds),
    )
    .await
}

/// Read one frame within `wait`, for a reply that follows a bounded remote step.
pub(super) async fn Within<T: DeserializeOwned>(
    Stream: &mut UnixStream,
    Name: &str,
    Wait: Duration,
) -> Result<T> {
    let Bytes = tokio::time::timeout(Wait, async {
        let Size = Stream
            .read_u32()
            .await
            .map_err(|_| Fault("Pty.Transport"))? as usize;
        if Size == 0 || Size > ArmillaryProtocol::LimitPtyFrameBytes as usize {
            return Err(Fault("Pty.Frame"));
        }
        let mut Bytes = vec![0; Size];
        Stream
            .read_exact(&mut Bytes)
            .await
            .map_err(|_| Fault("Pty.Transport"))?;
        Ok(Bytes)
    })
    .await
    .map_err(|_| Fault("Pty.Timeout"))??;
    let Value = serde_json::from_slice(&Bytes).map_err(|_| Fault("Pty.Request"))?;
    ArmillaryProtocol::ValidateDocument(Name, &Value).map_err(|_| Fault("Pty.Request"))?;
    serde_json::from_value(Value).map_err(|_| Fault("Pty.Request"))
}

pub(super) async fn Write(Stream: &mut UnixStream, Value: &impl Serialize) -> Result<()> {
    let Bytes = serde_json::to_vec(Value).map_err(|_| Fault("Pty.Request"))?;
    if Bytes.len() > ArmillaryProtocol::LimitPtyFrameBytes as usize {
        return Err(Fault("Pty.Frame"));
    }
    tokio::time::timeout(
        Duration::from_millis(ArmillaryProtocol::LimitPtyRequestMilliseconds),
        async {
            Stream
                .write_u32(Bytes.len() as u32)
                .await
                .map_err(|_| Fault("Pty.Transport"))?;
            Stream
                .write_all(&Bytes)
                .await
                .map_err(|_| Fault("Pty.Transport"))
        },
    )
    .await
    .map_err(|_| Fault("Pty.Timeout"))?
}
