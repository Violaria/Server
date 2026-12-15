//! Model, capability and research drivers. Each provider API is its own adapter.
#[cfg(test)]
extern crate self as ArmillaryDrivers;
pub mod Capabilities;
pub mod ComfyUi;
pub mod Configuration;
pub mod Exchange;
mod Limits;
pub mod Media;
pub mod Native;
pub mod Parameters;
pub mod Recipes;
mod Registry;
pub mod Research;
mod Transport;
mod Usage;
use ArmillaryServerPorts::{Fault, Result};
pub use Registry::{ModelDriver, ModelDrivers};
pub use Transport::HttpTransport;
use futures_util::StreamExt;

fn ApiUrl(Endpoint: &str, Suffix: &str) -> String {
    let Base = Endpoint.trim_end_matches('/');
    if Base.ends_with("/v1") {
        format!("{Base}/{Suffix}")
    } else {
        format!("{Base}/v1/{Suffix}")
    }
}
/// Reads a media download that may arrive slowly: each chunk has `idle` to
/// arrive, the whole body is bounded by `limit`, and cancellation stops it.
/// The caller's deadline bounds the total time.
async fn SlowDownload(
    Response: reqwest::Response,
    Limit: usize,
    Idle: std::time::Duration,
    Cancel: &tokio_util::sync::CancellationToken,
) -> Result<Vec<u8>> {
    let Stalled = || Fault::New("Capability.Download", "Media download stalled");
    let mut Stream = Response.bytes_stream();
    let mut Bytes = Vec::new();
    loop {
        let Next = tokio::select! {
            _ = Cancel.cancelled() => return Err(Fault::Cancelled()),
            Next = tokio::time::timeout(Idle, Stream.next()) => Next.map_err(|_| Stalled())?,
        };
        let Some(Chunk) = Next else { break };
        let Chunk = Chunk.map_err(|_| Stalled())?;
        if Bytes.len() + Chunk.len() > Limit {
            return Err(Fault::New(
                "Capability.Limit",
                "Media download exceeded its size limit",
            ));
        }
        Bytes.extend_from_slice(&Chunk);
    }
    Ok(Bytes)
}
async fn BoundedBody(Response: reqwest::Response, Limit: usize) -> Result<Vec<u8>> {
    let mut Stream = Response.bytes_stream();
    let mut Bytes = Vec::new();
    while let Some(Chunk) = Stream.next().await {
        let Chunk =
            Chunk.map_err(|_| Fault::New("Model.Transport", "Model response was interrupted"))?;
        if Bytes.len() + Chunk.len() > Limit {
            return Err(Fault::New(
                "Model.Limit",
                "Model response exceeded its size limit",
            ));
        }
        Bytes.extend_from_slice(&Chunk);
    }
    Ok(Bytes)
}

/// Optional provider annotations are display text, never an authority or ID.
fn OptionalText(Field: &serde_json::Value) -> &str {
    TextOr(Field, "")
}
fn TextOr<'a>(Field: &'a serde_json::Value, Absent: &'a str) -> &'a str {
    Field.as_str().unwrap_or(Absent)
}

fn GeminiModelName(Model: &str) -> &str {
    Model.strip_prefix("models/").unwrap_or(Model)
}
