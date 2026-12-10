//! Replaceable persistence and retrieval. Markdown is data; behavior belongs to Host prompts.
use crate::*;

pub fn invalid(message: impl Into<String>) -> Fault {
    Fault::new("memory.invalid", message)
}
pub fn validateSpace(space: &MemorySpaceDefinition) -> Result<()> {
    ArmillaryProtocol::ValidateDocument("MemorySpaceDefinition", &json!(space)).map_err(invalid)?;
    if space.maxDocumentBytes > space.maxTotalBytes {
        return Err(invalid("Document limit exceeds space limit"));
    }
    Ok(())
}
pub fn validatePath(path: &str) -> Result<()> {
    ArmillaryProtocol::ValidateDocument("MemoryReadInput", &json!({"memory":"space","path":path}))
        .map_err(invalid)
}
pub fn validatePolicy(snapshot: &SessionSnapshot) -> Result<()> {
    let Some(policy) = &snapshot.recipe.memory else {
        if snapshot.memorySpaces.is_some() || snapshot.memoryContext.is_some() {
            return Err(invalid("Unbound memory snapshot"));
        }
        return Ok(());
    };
    ArmillaryProtocol::ValidateDocument("MemoryPolicy", &json!(policy)).map_err(invalid)?;
    if snapshot
        .prompts
        .get("memory")
        .is_none_or(|prompt| prompt.content.trim().is_empty())
    {
        return Err(invalid("Memory requires an external memory prompt"));
    }
    let spaces = snapshot
        .memorySpaces
        .as_ref()
        .ok_or_else(|| invalid("Missing resolved spaces"))?;
    if spaces.len() != policy.bindings.len() {
        return Err(invalid("Memory binding set differs from resolved spaces"));
    }
    for (alias, binding) in &policy.bindings {
        let space = spaces
            .get(alias)
            .ok_or_else(|| invalid("Missing bound space"))?;
        validateSpace(space)?;
        if space.id != binding.space.id || space.revision != binding.space.revision {
            return Err(invalid("Space revision differs from binding"));
        }
    }
    Ok(())
}
pub fn space<'a>(
    snapshot: &'a SessionSnapshot,
    workspace: &str,
    alias: &str,
    writable: bool,
) -> Result<&'a MemorySpaceDefinition> {
    let binding = snapshot
        .recipe
        .memory
        .as_ref()
        .and_then(|policy| policy.bindings.get(alias))
        .ok_or_else(|| Fault::new("memory.unbound", "Memory alias is not bound"))?;
    let space = snapshot
        .memorySpaces
        .as_ref()
        .and_then(|spaces| spaces.get(alias))
        .ok_or_else(|| invalid("Missing resolved space"))?;
    if space.id != binding.space.id || space.revision != binding.space.revision {
        return Err(invalid("Space revision differs from binding"));
    }
    if !space
        .workspaceIds
        .iter()
        .any(|workspaceId| workspaceId == workspace)
        && !crate::Principals::isFolder(workspace)
    {
        return Err(Fault::new(
            "memory.workspace",
            "Space does not authorize this workspace",
        ));
    }
    if writable && !binding.writable {
        return Err(Fault::new("memory.readOnly", "Memory binding is read-only"));
    }
    Ok(space)
}

/// Adapters must atomically enforce CAS, quotas, cancellation and request-key receipts.
/// read includes tombstones; scan includes tombstones and is bounded by configured quotas.
#[async_trait]
pub trait MemoryStore: Send + Sync {
    fn id(&self) -> &str;
    fn validate(&self, space: &MemorySpaceDefinition) -> Result<()>;
    async fn read(
        &self,
        space: &MemorySpaceDefinition,
        path: &str,
    ) -> Result<Option<MemoryDocument>>;
    async fn scan(&self, space: &MemorySpaceDefinition) -> Result<Vec<MemoryDocument>>;
    async fn mutate(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        alias: &str,
        path: &str,
        expected: u64,
        content: Option<&str>,
    ) -> Result<MemoryDocument>;
}
#[async_trait]
pub trait MemoryRetriever: Send + Sync {
    fn id(&self) -> &str;
    fn validate(&self, space: &MemorySpaceDefinition) -> Result<()>;
    async fn search(
        &self,
        store: &dyn MemoryStore,
        space: &MemorySpaceDefinition,
        query: &str,
        limit: usize,
        cancel: &CancellationToken,
    ) -> Result<Vec<MemoryMatch>>;
}

/// Limit lines first, then actual UTF-8 bytes. Never split a Unicode scalar.
pub fn boundedIndex(text: &str, lines: u64, bytes: u64) -> String {
    let lineEnd = text
        .match_indices('\n')
        .nth(lines.saturating_sub(1) as usize)
        .map_or(text.len(), |(index, _)| index + 1);
    let mut end = lineEnd.min(bytes as usize);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].into()
}
pub fn index(
    alias: &str,
    binding: &MemoryBinding,
    policy: &MemoryPolicy,
    document: Option<&MemoryDocument>,
) -> Result<MemoryIndex> {
    if let Some(document) = document {
        ArmillaryProtocol::ValidateDocument("MemoryDocument", &json!(document)).map_err(invalid)?;
        if document.path != "MEMORY.md"
            || document.content.len() > crate::Limits::MEMORY_DOCUMENT_BYTES
            || digest(document.content.as_bytes()) != document.sha256
            || (document.deleted && !document.content.is_empty())
        {
            return Err(invalid("Corrupt memory index"));
        }
    }
    let text = document
        .filter(|document| !document.deleted)
        .map_or("", |document| document.content.as_str());
    let content = boundedIndex(text, policy.indexMaxLines, policy.indexMaxBytes);
    Ok(MemoryIndex {
        memory: alias.into(),
        space: binding.space.clone(),
        revision: document.map_or(0, |document| document.revision),
        exists: document.is_some_and(|document| !document.deleted),
        sourceSha256: digest(text.as_bytes()),
        loadedSha256: digest(content.as_bytes()),
        sourceBytes: text.len() as u64,
        truncated: content.len() < text.len(),
        content,
    })
}
pub fn validateContext(
    context: &MemoryContext,
    snapshot: &SessionSnapshot,
    session: &str,
    run: &str,
) -> Result<()> {
    ArmillaryProtocol::ValidateDocument("MemoryContext", &json!(context)).map_err(invalid)?;
    validatePolicy(snapshot)?;
    let policy = snapshot
        .recipe
        .memory
        .as_ref()
        .ok_or_else(|| invalid("Recall has no memory policy"))?;
    if context.sessionId != session
        || context.runId != run
        || context.indexes.len() != policy.bindings.len()
    {
        return Err(invalid("Recall ownership or binding count differs"));
    }
    let mut seen = std::collections::BTreeSet::new();
    for index in &context.indexes {
        let binding = policy
            .bindings
            .get(&index.memory)
            .ok_or_else(|| invalid("Unbound recall index"))?;
        if !seen.insert(&index.memory)
            || index.space != binding.space
            || index.content.len() as u64 > policy.indexMaxBytes
            || index.content.lines().count() as u64 > policy.indexMaxLines
            || index.loadedSha256 != digest(index.content.as_bytes())
            || index.sourceBytes < index.content.len() as u64
            || index.truncated != (index.sourceBytes > index.content.len() as u64)
            || (!index.truncated && index.sourceSha256 != index.loadedSha256)
            || (!index.exists && (!index.content.is_empty() || index.sourceBytes != 0))
            || (index.exists && index.revision == 0)
        {
            return Err(invalid("Invalid frozen index evidence"));
        }
    }
    Ok(())
}
pub struct TextMemoryRetriever;
#[async_trait]
impl MemoryRetriever for TextMemoryRetriever {
    fn id(&self) -> &str {
        "textMemory"
    }
    fn validate(&self, space: &MemorySpaceDefinition) -> Result<()> {
        if space
            .retrievalParameters
            .as_ref()
            .is_some_and(|parameters| !parameters.is_empty())
        {
            return Err(invalid("Text retriever has no parameters"));
        }
        Ok(())
    }
    async fn search(
        &self,
        store: &dyn MemoryStore,
        space: &MemorySpaceDefinition,
        query: &str,
        limit: usize,
        cancel: &CancellationToken,
    ) -> Result<Vec<MemoryMatch>> {
        if query.is_empty() || query.chars().count() > 256 || !(1..=20).contains(&limit) {
            return Err(invalid("Invalid search bounds"));
        }
        let query = query.to_lowercase();
        let documents = store.scan(space).await?;
        let mut matches = vec![];
        for doc in documents {
            if cancel.is_cancelled() {
                return Err(Fault::cancelled());
            }
            if doc.deleted
                || !format!("{}\n{}", doc.path, doc.content)
                    .to_lowercase()
                    .contains(&query)
            {
                continue;
            }
            // Prefer a matching line; Unicode case folding must not be used as an offset into the source.
            let excerpt = doc
                .content
                .lines()
                .find(|line| line.to_lowercase().contains(&query))
                // Without a matching line the excerpt starts at the top of the document.
                .unwrap_or(&doc.content)
                .chars()
                .take(1024)
                .collect();
            matches.push(MemoryMatch {
                path: doc.path,
                revision: doc.revision,
                sha256: doc.sha256,
                excerpt,
                source: doc.source,
                updatedAt: doc.updatedAt,
            });
            if matches.len() == limit {
                break;
            }
        }
        Ok(matches)
    }
}
