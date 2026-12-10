//! Original evidence, separate from model-authored notes and derived indexes.
//! Callers resolve trusted Host configuration and mutation grants before this port.
use crate::{Fault, Result, digest};
use ArmillaryProtocol::*;
use async_trait::async_trait;
use serde_json::json;

pub fn invalid(message: impl std::fmt::Display) -> Fault {
    Fault::new("memory.sourceInvalid", message.to_string())
}

pub fn authorize(space: &MemoryArchiveDefinition, workspace: &str) -> Result<()> {
    ValidateDocument("MemoryArchiveDefinition", &json!(space)).map_err(invalid)?;
    if space.maxSourceBytes > space.maxTotalBytes {
        return Err(invalid("Source limit exceeds archive limit"));
    }
    if !space.workspaceIds.iter().any(|id| id == workspace)
        && !crate::Principals::isFolder(workspace)
    {
        return Err(Fault::new(
            "memory.workspace",
            "Archive does not authorize this workspace",
        ));
    }
    Ok(())
}

pub fn validateWrite(space: &MemoryArchiveDefinition, input: &MemorySourceWrite) -> Result<()> {
    ValidateDocument("MemorySourceWrite", &json!(input)).map_err(invalid)?;
    if input.content.len() as u64 > space.maxSourceBytes {
        return Err(Fault::new(
            "memory.quota",
            "Original source exceeds byte limit",
        ));
    }
    Ok(())
}

pub fn verifyDocument(document: &MemorySourceDocument) -> Result<()> {
    ValidateDocument("MemorySourceDocument", &json!(document)).map_err(invalid)?;
    if document.version.state != MemorySourceState::Active
        || document.version.bytes != document.content.len() as u64
        || document.version.source.digest != digest(document.content.as_bytes())
    {
        return Err(invalid("Original evidence does not match its metadata"));
    }
    Ok(())
}

/// Validate both the exact source identity and byte boundaries. Never normalize
/// text here: citation offsets address the original bytes, not a search projection.
pub fn citationText<'a>(
    document: &'a MemorySourceDocument,
    citation: &MemorySourceCitation,
) -> Result<&'a str> {
    verifyDocument(document)?;
    ValidateDocument("MemorySourceCitation", &json!(citation)).map_err(invalid)?;
    if document.version.source != citation.source {
        return Err(invalid("Citation refers to different source evidence"));
    }
    let start = usize::try_from(citation.range.start).map_err(invalid)?;
    let end = usize::try_from(citation.range.end).map_err(invalid)?;
    if start >= end {
        return Err(invalid("Citation range must be nonempty and ordered"));
    }
    document
        .content
        .get(start..end)
        .ok_or_else(|| invalid("Citation range exceeds source bytes or splits a Unicode scalar"))
}

/// This is an internal persistence port, not an authorization API. `space` must
/// be resolved from trusted configuration, never deserialized directly from a
/// caller-supplied grant. Host adapters also verify provenance ownership.
#[async_trait]
pub trait MemoryArchive: Send + Sync {
    async fn writeSource(
        &self,
        space: &MemoryArchiveDefinition,
        workspace: &str,
        input: &MemorySourceWrite,
    ) -> Result<MemorySourceVersion>;
    async fn deleteSource(
        &self,
        space: &MemoryArchiveDefinition,
        workspace: &str,
        input: &MemorySourceDelete,
    ) -> Result<MemorySourceVersion>;
    /// Includes deletion metadata; it never includes original text.
    async fn sourceHead(
        &self,
        space: &MemoryArchiveDefinition,
        workspace: &str,
        sourceId: &str,
    ) -> Result<Option<MemorySourceVersion>>;
    /// Reads one immutable revision if its epoch is still authorized. A deleted
    /// or superseded deletion epoch returns None even if physical audit data remains.
    async fn readSource(
        &self,
        space: &MemoryArchiveDefinition,
        workspace: &str,
        source: &MemorySourceRef,
    ) -> Result<Option<MemorySourceDocument>>;
}
