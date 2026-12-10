//! Model, capability and research drivers. Each provider API is its own adapter.
#[cfg(test)]
extern crate self as armillaryDrivers;
pub mod capabilities;
pub mod comfyUi;
pub mod configuration;
pub mod executionTransport;
mod limits;
pub mod media;
pub mod native;
pub mod parameters;
pub mod recipes;
mod registry;
pub mod research;
mod transport;
mod usage;
use armillaryCore::{Fault, Result};
use futures_util::StreamExt;
pub use registry::{ModelDriver, ModelDrivers};
pub use transport::HttpTransport;

fn apiUrl(endpoint: &str, suffix: &str) -> String {
    let base = endpoint.trim_end_matches('/');
    if base.ends_with("/v1") {
        format!("{base}/{suffix}")
    } else {
        format!("{base}/v1/{suffix}")
    }
}
/// Reads a media download that may arrive slowly: each chunk has `idle` to
/// arrive, the whole body is bounded by `limit`, and cancellation stops it.
/// The caller's deadline bounds the total time.
async fn slowDownload(
    response: reqwest::Response,
    limit: usize,
    idle: std::time::Duration,
    cancel: &tokio_util::sync::CancellationToken,
) -> Result<Vec<u8>> {
    let stalled = || Fault::new("capability.download", "Media download stalled");
    let mut stream = response.bytes_stream();
    let mut bytes = Vec::new();
    loop {
        let next = tokio::select! {
            _ = cancel.cancelled() => return Err(Fault::cancelled()),
            next = tokio::time::timeout(idle, stream.next()) => next.map_err(|_| stalled())?,
        };
        let Some(chunk) = next else { break };
        let chunk = chunk.map_err(|_| stalled())?;
        if bytes.len() + chunk.len() > limit {
            return Err(Fault::new("capability.limit", "Media download exceeded its size limit"));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}
async fn boundedBody(response: reqwest::Response, limit: usize) -> Result<Vec<u8>> {
    let mut stream = response.bytes_stream();
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk =
            chunk.map_err(|_| Fault::new("model.transport", "Model response was interrupted"))?;
        if bytes.len() + chunk.len() > limit {
            return Err(Fault::new(
                "model.limit",
                "Model response exceeded its size limit",
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}
