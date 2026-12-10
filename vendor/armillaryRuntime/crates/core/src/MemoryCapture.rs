//! Deterministic projection of authorized visible records into original sources.
//! Native response envelopes, reasoning blocks and artifact bytes are not sampled.
use crate::{Result, digest, MemoryArchiveAccess};
use ArmillaryProtocol::*;
use serde_json::json;
use std::collections::BTreeSet;

pub fn validatePolicy(
    snapshot: &SessionSnapshot,
    workspace: Option<&str>,
    authority: Option<&str>,
) -> Result<()> {
    let Some(policy) = &snapshot.recipe.sourceMemory else {
        if snapshot.memoryArchives.is_some() {
            return Err(MemoryArchiveAccess::invalid("Unbound source archives"));
        }
        return Ok(());
    };
    ValidateDocument("SourceMemoryPolicy", &json!(policy)).map_err(MemoryArchiveAccess::invalid)?;
    let archives = snapshot
        .memoryArchives
        .as_ref()
        .ok_or_else(|| MemoryArchiveAccess::invalid("Missing source archive snapshot"))?;
    if archives.len() != policy.bindings.len() {
        return Err(MemoryArchiveAccess::invalid(
            "Source archive bindings differ from snapshot",
        ));
    }
    let mut identities = BTreeSet::new();
    for (alias, binding) in &policy.bindings {
        let archive = archives
            .get(alias)
            .ok_or_else(|| MemoryArchiveAccess::invalid("Source archive alias is unresolved"))?;
        ValidateDocument("MemoryArchiveDefinition", &json!(archive)).map_err(MemoryArchiveAccess::invalid)?;
        if archive.id != binding.archive.id
            || archive.revision != binding.archive.revision
            || binding.policy.maxRecordBytes > archive.maxSourceBytes
            || archive.maxSourceBytes > archive.maxTotalBytes
        {
            return Err(MemoryArchiveAccess::invalid(
                "Source archive revision or limits do not match binding",
            ));
        }
        if !identities.insert((&archive.identity.authority, &archive.identity.spaceId)) {
            return Err(MemoryArchiveAccess::invalid(
                "An archive cannot have duplicate collection bindings",
            ));
        }
        if let Some(workspace) = workspace {
            MemoryArchiveAccess::authorize(archive, workspace)?;
        }
        if authority.is_some_and(|host| host != archive.identity.authority) {
            return Err(MemoryArchiveAccess::invalid(
                "Automatic collection requires a local authoritative archive",
            ));
        }
    }
    Ok(())
}

/// Source kinds of automatic journal capture; a source identity starts with its kind and a colon.
pub const MESSAGE_SOURCE: &str = "message";
pub const TOOL_RESULT_SOURCE: &str = "toolResult";

/// Whether a source identity belongs to automatic journal capture.
pub fn captured(sourceId: &str) -> bool {
    [MESSAGE_SOURCE, TOOL_RESULT_SOURCE].iter().any(|kind| {
        sourceId
            .strip_prefix(kind)
            .is_some_and(|rest| rest.starts_with(':'))
    })
}

pub fn sourceId(session: &str, run: &str, kind: &str, record: &str, block: Option<u64>) -> String {
    format!(
        "{kind}:{}",
        digest(
            json!([session, run, kind, record, block])
                .to_string()
                .as_bytes()
        )
    )
}

pub fn messageSource(
    session: &str,
    run: &str,
    message: &Message,
    index: usize,
) -> Option<MemorySourceWrite> {
    let actor = match message.role.as_str() {
        "user" => MemorySourceActor::User,
        "assistant" => MemorySourceActor::Assistant,
        _ => return None,
    };
    if crate::Hooks::wroteMessage(message) {
        return None;
    }
    let block = message.blocks.get(index)?;
    if block.kind != "text" {
        return None;
    }
    let content = block.text.as_ref()?.clone();
    if content.is_empty() {
        return None;
    }
    let sourceId = sourceId(
        session,
        run,
        MESSAGE_SOURCE,
        &message.id,
        Some(index as u64),
    );
    Some(MemorySourceWrite {
        operationId: format!("capture:{sourceId}"),
        sourceId,
        expectedRevision: 0,
        actor,
        provenance: MemorySourceProvenance {
            web: None,
            execution: None,
            kind: MemorySourceKind::Message,
            recordId: message.id.clone(),
            sessionId: Some(session.into()),
            runId: Some(run.into()),
            callId: None,
            origin: None,
            blockIndex: Some(index as u64),
        },
        mediaType: "text/plain".into(),
        content,
    })
}

pub fn toolSource(
    session: &str,
    run: &str,
    call: &ToolCall,
    result: &ToolResult,
) -> Result<MemorySourceWrite> {
    if call.id != result.callId || call.name != result.name {
        return Err(MemoryArchiveAccess::invalid(
            "Tool group has mismatched call and result",
        ));
    }
    let sourceId = sourceId(session, run, TOOL_RESULT_SOURCE, &call.id, None);
    Ok(MemorySourceWrite {
        operationId: format!("capture:{sourceId}"),
        sourceId,
        expectedRevision: 0,
        actor: MemorySourceActor::Tool,
        provenance: MemorySourceProvenance {
            web: None,
            execution: None,
            kind: MemorySourceKind::ToolResult,
            recordId: call.id.clone(),
            sessionId: Some(session.into()),
            runId: Some(run.into()),
            callId: Some(call.id.clone()),
            origin: None,
            blockIndex: None,
        },
        mediaType: "text/plain".into(),
        // Keep the whole structured group. A later chunker can produce child
        // spans without turning an orphan tool result into stand-alone evidence.
        content: crate::StableJson::toString(&toolGroup(call, result)).expect("tool evidence"),
    })
}
/// The original archived for one tool call.
pub fn toolGroup(call: &ToolCall, result: &ToolResult) -> serde_json::Value {
    json!({"call":call,"result":result})
}
