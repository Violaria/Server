//! Deterministic projection of authorized visible records into original sources:
//! the evidence of memory writes and the records an operator backfills.
//! Native response envelopes, reasoning blocks and artifact bytes are not sampled.
use crate::{Digest, MemoryArchiveAccess, Result};
use ArmillaryProtocol::*;
use serde_json::json;
use std::collections::BTreeSet;

pub fn ValidatePolicy(
    Snapshot: &SessionSnapshot,
    Workspace: Option<&str>,
    Authority: Option<&str>,
) -> Result<()> {
    let Some(Policy) = &Snapshot.Recipe.SourceMemory else {
        if Snapshot.MemoryArchives.is_some() {
            return Err(MemoryArchiveAccess::Invalid("Unbound source archives"));
        }
        return Ok(());
    };
    ValidateDocument("SourceMemoryPolicy", &json!(Policy)).map_err(MemoryArchiveAccess::Invalid)?;
    let Archives = Snapshot
        .MemoryArchives
        .as_ref()
        .ok_or_else(|| MemoryArchiveAccess::Invalid("Missing source archive snapshot"))?;
    if Archives.len() != Policy.Bindings.len() {
        return Err(MemoryArchiveAccess::Invalid(
            "Source archive bindings differ from snapshot",
        ));
    }
    let mut Identities = BTreeSet::new();
    for (Alias, Binding) in &Policy.Bindings {
        let Archive = Archives
            .get(Alias)
            .ok_or_else(|| MemoryArchiveAccess::Invalid("Source archive alias is unresolved"))?;
        ValidateDocument("MemoryArchiveDefinition", &json!(Archive))
            .map_err(MemoryArchiveAccess::Invalid)?;
        if Archive.Id != Binding.Archive.Id
            || Binding.Policy.MaxRecordBytes > Archive.MaxSourceBytes
            || Archive.MaxSourceBytes > Archive.MaxTotalBytes
        {
            return Err(MemoryArchiveAccess::Invalid(
                "Source archive revision or limits do not match binding",
            ));
        }
        if !Identities.insert((&Archive.Identity.Authority, &Archive.Identity.SpaceId)) {
            return Err(MemoryArchiveAccess::Invalid(
                "An archive cannot have duplicate collection bindings",
            ));
        }
        if let Some(Workspace) = Workspace {
            MemoryArchiveAccess::Authorize(Archive, Workspace)?;
        }
        if Authority.is_some_and(|Host| Host != Archive.Identity.Authority) {
            return Err(MemoryArchiveAccess::Invalid(
                "Automatic collection requires a local authoritative archive",
            ));
        }
    }
    Ok(())
}

/// Source kinds of automatic journal capture; a source identity starts with its kind and a colon.
pub const MessageSourceKind: &str = "Message";
pub const ToolResultSource: &str = "ToolResult";

/// Whether a source identity belongs to automatic journal capture.
pub fn Captured(SourceId: &str) -> bool {
    [MessageSourceKind, ToolResultSource].iter().any(|Kind| {
        SourceId
            .strip_prefix(Kind)
            .is_some_and(|Rest| Rest.starts_with(':'))
    })
}

pub fn SourceId(Session: &str, Run: &str, Kind: &str, Record: &str, Block: Option<u64>) -> String {
    format!(
        "{Kind}:{}",
        Digest(
            json!([Session, Run, Kind, Record, Block])
                .to_string()
                .as_bytes()
        )
    )
}

/// The source of a message text in an archive: the same text is one source,
/// whichever message said it.
pub fn TextSourceId(Content: &str) -> String {
    format!("{MessageSourceKind}:{}", Digest(Content.as_bytes()))
}

/// Whether the Host put this message into the conversation: a notice of a Job
/// or a Subagent, or a scheduled input.
pub fn Delivered(Message: &Message) -> bool {
    Message.Source.is_some() || Message.Id.starts_with("agentResult:")
}

pub fn MessageSource(
    Session: &str,
    Run: &str,
    Message: &Message,
    Index: usize,
) -> Option<MemorySourceWrite> {
    let Actor = match Message.Role.as_str() {
        "User" if Delivered(Message) => MemorySourceActor::System,
        "User" => MemorySourceActor::User,
        "Assistant" => MemorySourceActor::Assistant,
        _ => return None,
    };
    if crate::Hooks::WroteMessage(Message) {
        return None;
    }
    let Block = Message.Blocks.get(Index)?;
    if Block.Kind != "Text" {
        return None;
    }
    let Content = Block.Text.as_ref()?.clone();
    if Content.is_empty() {
        return None;
    }
    let SourceId = TextSourceId(&Content);
    Some(MemorySourceWrite {
        OperationId: format!("capture:{SourceId}"),
        SourceId,
        ExpectedRevision: 0,
        Actor,
        Provenance: MemorySourceProvenance {
            Web: None,
            Agent: None,
            Execution: None,
            Kind: MemorySourceKind::Message,
            RecordId: Message.Id.clone(),
            SessionId: Some(Session.into()),
            RunId: Some(Run.into()),
            CallId: None,
            Origin: None,
            BlockIndex: Some(Index as u64),
        },
        MediaType: "text/plain".into(),
        Content,
    })
}

pub fn ToolSource(
    Session: &str,
    Run: &str,
    Call: &ToolCall,
    Result: &ToolResult,
) -> Result<MemorySourceWrite> {
    if Call.Id != Result.CallId || Call.Name != Result.Name {
        return Err(MemoryArchiveAccess::Invalid(
            "Tool group has mismatched call and result",
        ));
    }
    let SourceId = SourceId(Session, Run, ToolResultSource, &Call.Id, None);
    Ok(MemorySourceWrite {
        OperationId: format!("capture:{SourceId}"),
        SourceId,
        ExpectedRevision: 0,
        Actor: MemorySourceActor::Tool,
        Provenance: MemorySourceProvenance {
            Web: None,
            Agent: None,
            Execution: None,
            Kind: MemorySourceKind::ToolResult,
            RecordId: Call.Id.clone(),
            SessionId: Some(Session.into()),
            RunId: Some(Run.into()),
            CallId: Some(Call.Id.clone()),
            Origin: None,
            BlockIndex: None,
        },
        MediaType: "text/plain".into(),
        // Keep the whole structured group. A later chunker can produce child
        // spans without turning an orphan tool result into stand-alone evidence.
        Content: crate::StableJson::ToString(&ToolGroup(Call, Result)).expect("tool evidence"),
    })
}
/// The original archived for one tool call.
pub fn ToolGroup(Call: &ToolCall, Result: &ToolResult) -> serde_json::Value {
    json!({"Call":Call,"Result":Result})
}
