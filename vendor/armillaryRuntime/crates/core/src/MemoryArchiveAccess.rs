//! Original evidence, separate from model-authored notes and derived indexes.
//! Callers resolve trusted Host configuration and mutation grants before this port.
use crate::{Digest, Fault, Result};
use ArmillaryProtocol::*;
use async_trait::async_trait;
use serde_json::json;

pub fn Invalid(Message: impl std::fmt::Display) -> Fault {
    Fault::New("Memory.SourceInvalid", Message.to_string())
}

pub fn Authorize(Space: &MemoryArchiveDefinition, Workspace: &str) -> Result<()> {
    ValidateDocument("MemoryArchiveDefinition", &json!(Space)).map_err(Invalid)?;
    if Space.MaxSourceBytes > Space.MaxTotalBytes {
        return Err(Invalid("Source limit exceeds archive limit"));
    }
    if !Space.WorkspaceIds.iter().any(|Id| Id == Workspace)
        && !crate::Principals::IsFolder(Workspace)
    {
        return Err(Fault::New(
            "Memory.Workspace",
            "Archive does not authorize this workspace",
        ));
    }
    Ok(())
}

pub fn ValidateWrite(Space: &MemoryArchiveDefinition, Input: &MemorySourceWrite) -> Result<()> {
    ValidateDocument("MemorySourceWrite", &json!(Input)).map_err(Invalid)?;
    if Input.Content.len() as u64 > Space.MaxSourceBytes {
        return Err(Fault::New(
            "Memory.Quota",
            "Original source exceeds byte limit",
        ));
    }
    Ok(())
}

pub fn VerifyDocument(Document: &MemorySourceDocument) -> Result<()> {
    ValidateDocument("MemorySourceDocument", &json!(Document)).map_err(Invalid)?;
    if Document.Version.State != MemorySourceState::Active
        || Document.Version.Bytes != Document.Content.len() as u64
        || Document.Version.Source.Digest != Digest(Document.Content.as_bytes())
    {
        return Err(Invalid("Original evidence does not match its metadata"));
    }
    Ok(())
}

/// Validate both the exact source identity and byte boundaries. Never normalize
/// text here: citation offsets address the original bytes, not a search projection.
pub fn CitationText<'a>(
    Document: &'a MemorySourceDocument,
    Citation: &MemorySourceCitation,
) -> Result<&'a str> {
    VerifyDocument(Document)?;
    ValidateDocument("MemorySourceCitation", &json!(Citation)).map_err(Invalid)?;
    if Document.Version.Source != Citation.Source {
        return Err(Invalid("Citation refers to different source evidence"));
    }
    let Start = usize::try_from(Citation.Range.Start).map_err(Invalid)?;
    let End = usize::try_from(Citation.Range.End).map_err(Invalid)?;
    if Start >= End {
        return Err(Invalid("Citation range must be nonempty and ordered"));
    }
    Document
        .Content
        .get(Start..End)
        .ok_or_else(|| Invalid("Citation range exceeds source bytes or splits a Unicode scalar"))
}

/// This is an internal persistence port, not an authorization API. `space` must
/// be resolved from trusted configuration, never deserialized directly from a
/// caller-supplied grant. Host adapters also verify provenance ownership.
#[async_trait]
pub trait MemoryArchive: Send + Sync {
    async fn WriteSource(
        &self,
        Space: &MemoryArchiveDefinition,
        Workspace: &str,
        Input: &MemorySourceWrite,
    ) -> Result<MemorySourceVersion>;
    async fn DeleteSource(
        &self,
        Space: &MemoryArchiveDefinition,
        Workspace: &str,
        Input: &MemorySourceDelete,
    ) -> Result<MemorySourceVersion>;
    /// Includes deletion metadata; it never includes original text.
    async fn SourceHead(
        &self,
        Space: &MemoryArchiveDefinition,
        Workspace: &str,
        SourceId: &str,
    ) -> Result<Option<MemorySourceVersion>>;
    /// Reads one immutable revision if its epoch is still authorized. A deleted
    /// or superseded deletion epoch returns None even if physical audit data remains.
    async fn ReadSource(
        &self,
        Space: &MemoryArchiveDefinition,
        Workspace: &str,
        Source: &MemorySourceRef,
    ) -> Result<Option<MemorySourceDocument>>;
}
