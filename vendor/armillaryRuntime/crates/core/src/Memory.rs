//! Replaceable persistence and retrieval. Markdown is data; behavior belongs to Host prompts.
use crate::*;

pub fn Invalid(Message: impl Into<String>) -> Fault {
    Fault::New("Memory.Invalid", Message)
}
pub fn ValidateSpace(Space: &MemorySpaceDefinition) -> Result<()> {
    ArmillaryProtocol::ValidateDocument("MemorySpaceDefinition", &json!(Space)).map_err(Invalid)?;
    if Space.MaxDocumentBytes > Space.MaxTotalBytes {
        return Err(Invalid("Document limit exceeds space limit"));
    }
    Ok(())
}
pub fn ValidatePath(Path: &str) -> Result<()> {
    ArmillaryProtocol::ValidateDocument("MemoryReadInput", &json!({"Memory":"Space","Path":Path}))
        .map_err(Invalid)
}
pub fn ValidatePolicy(Snapshot: &SessionSnapshot) -> Result<()> {
    let Some(Policy) = &Snapshot.Recipe.Memory else {
        if Snapshot.MemorySpaces.is_some() || Snapshot.MemoryContext.is_some() {
            return Err(Invalid("Unbound memory snapshot"));
        }
        return Ok(());
    };
    ArmillaryProtocol::ValidateDocument("MemoryPolicy", &json!(Policy)).map_err(Invalid)?;
    if Snapshot
        .Prompts
        .get("Memory")
        .is_none_or(|Prompt| Prompt.Content.trim().is_empty())
    {
        return Err(Invalid("Memory requires an external memory prompt"));
    }
    let Spaces = Snapshot
        .MemorySpaces
        .as_ref()
        .ok_or_else(|| Invalid("Missing resolved spaces"))?;
    if Spaces.len() != Policy.Bindings.len() {
        return Err(Invalid("Memory binding set differs from resolved spaces"));
    }
    for (Alias, Binding) in &Policy.Bindings {
        let Space = Spaces
            .get(Alias)
            .ok_or_else(|| Invalid("Missing bound space"))?;
        ValidateSpace(Space)?;
        if Space.Id != Binding.Space.Id {
            return Err(Invalid("Space differs from binding"));
        }
    }
    Ok(())
}
pub fn Space<'a>(
    Snapshot: &'a SessionSnapshot,
    Workspace: &str,
    Alias: &str,
    Writable: bool,
) -> Result<&'a MemorySpaceDefinition> {
    let Binding = Snapshot
        .Recipe
        .Memory
        .as_ref()
        .and_then(|Policy| Policy.Bindings.get(Alias))
        .ok_or_else(|| Fault::New("Memory.Unbound", "Memory alias is not bound"))?;
    let Space = Snapshot
        .MemorySpaces
        .as_ref()
        .and_then(|Spaces| Spaces.get(Alias))
        .ok_or_else(|| Invalid("Missing resolved space"))?;
    if Space.Id != Binding.Space.Id {
        return Err(Invalid("Space differs from binding"));
    }
    if !Space
        .WorkspaceIds
        .iter()
        .any(|WorkspaceId| WorkspaceId == Workspace)
        && !crate::Principals::IsFolder(Workspace)
    {
        return Err(Fault::New(
            "Memory.Workspace",
            "Space does not authorize this workspace",
        ));
    }
    if Writable && !Binding.Writable {
        return Err(Fault::New("Memory.ReadOnly", "Memory binding is read-only"));
    }
    Ok(Space)
}

/// Adapters must atomically enforce CAS, quotas, cancellation and request-key receipts.
/// read includes tombstones; scan includes tombstones and is bounded by configured quotas.
#[async_trait]
pub trait MemoryStore: Send + Sync {
    fn Id(&self) -> &str;
    fn Validate(&self, Space: &MemorySpaceDefinition) -> Result<()>;
    async fn Read(
        &self,
        Space: &MemorySpaceDefinition,
        Path: &str,
    ) -> Result<Option<MemoryDocument>>;
    async fn Scan(&self, Space: &MemorySpaceDefinition) -> Result<Vec<MemoryDocument>>;
    async fn Mutate(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Alias: &str,
        Path: &str,
        Expected: u64,
        Content: Option<&str>,
    ) -> Result<MemoryDocument>;
}
#[async_trait]
pub trait MemoryRetriever: Send + Sync {
    fn Id(&self) -> &str;
    fn Validate(&self, Space: &MemorySpaceDefinition) -> Result<()>;
    async fn Search(
        &self,
        Store: &dyn MemoryStore,
        Space: &MemorySpaceDefinition,
        Query: &str,
        Limit: usize,
        Cancel: &CancellationToken,
    ) -> Result<Vec<MemoryMatch>>;
}

/// Limit lines first, then actual UTF-8 bytes. Never split a Unicode scalar.
pub fn BoundedIndex(Text: &str, Lines: u64, Bytes: u64) -> String {
    let LineEnd = Text
        .match_indices('\n')
        .nth(Lines.saturating_sub(1) as usize)
        .map_or(Text.len(), |(Index, _)| Index + 1);
    let mut End = LineEnd.min(Bytes as usize);
    while !Text.is_char_boundary(End) {
        End -= 1;
    }
    Text[..End].into()
}
/// The index of the memory bound as `Alias`, loaded from `Space`, the space
/// definition the Session froze for it.
pub fn Index(
    Alias: &str,
    Space: &MemorySpaceDefinition,
    Policy: &MemoryPolicy,
    Document: Option<&MemoryDocument>,
) -> Result<MemoryIndex> {
    if let Some(Document) = Document {
        ArmillaryProtocol::ValidateDocument("MemoryDocument", &json!(Document)).map_err(Invalid)?;
        if Document.Path != "MEMORY.md"
            || Document.Content.len() > crate::Limits::MemoryDocumentBytes
            || Digest(Document.Content.as_bytes()) != Document.Sha256
            || (Document.Deleted && !Document.Content.is_empty())
        {
            return Err(Invalid("Corrupt memory index"));
        }
    }
    let Text = Document
        .filter(|Document| !Document.Deleted)
        .map_or("", |Document| Document.Content.as_str());
    let Content = BoundedIndex(Text, Policy.IndexMaxLines, Policy.IndexMaxBytes);
    Ok(MemoryIndex {
        Memory: Alias.into(),
        Space: VersionRef {
            Id: Space.Id.clone(),
            Revision: Space.Revision,
        },
        Revision: Document.map_or(0, |Document| Document.Revision),
        Exists: Document.is_some_and(|Document| !Document.Deleted),
        SourceSha256: Digest(Text.as_bytes()),
        LoadedSha256: Digest(Content.as_bytes()),
        SourceBytes: Text.len() as u64,
        Truncated: Content.len() < Text.len(),
        Content,
    })
}
pub fn ValidateContext(
    Context: &MemoryContext,
    Snapshot: &SessionSnapshot,
    Session: &str,
    Run: &str,
) -> Result<()> {
    ArmillaryProtocol::ValidateDocument("MemoryContext", &json!(Context)).map_err(Invalid)?;
    ValidatePolicy(Snapshot)?;
    let Policy = Snapshot
        .Recipe
        .Memory
        .as_ref()
        .ok_or_else(|| Invalid("Recall has no memory policy"))?;
    if Context.SessionId != Session
        || Context.RunId != Run
        || Context.Indexes.len() != Policy.Bindings.len()
    {
        return Err(Invalid("Recall ownership or binding count differs"));
    }
    let mut Seen = std::collections::BTreeSet::new();
    for Index in &Context.Indexes {
        let Space = Snapshot
            .MemorySpaces
            .as_ref()
            .and_then(|Spaces| Spaces.get(&Index.Memory))
            .filter(|_| Policy.Bindings.contains_key(&Index.Memory))
            .ok_or_else(|| Invalid("Unbound recall index"))?;
        if !Seen.insert(&Index.Memory)
            || Index.Space.Id != Space.Id
            || Index.Space.Revision != Space.Revision
            || Index.Content.len() as u64 > Policy.IndexMaxBytes
            || Index.Content.lines().count() as u64 > Policy.IndexMaxLines
            || Index.LoadedSha256 != Digest(Index.Content.as_bytes())
            || Index.SourceBytes < Index.Content.len() as u64
            || Index.Truncated != (Index.SourceBytes > Index.Content.len() as u64)
            || (!Index.Truncated && Index.SourceSha256 != Index.LoadedSha256)
            || (!Index.Exists && (!Index.Content.is_empty() || Index.SourceBytes != 0))
            || (Index.Exists && Index.Revision == 0)
        {
            return Err(Invalid("Invalid frozen index evidence"));
        }
    }
    Ok(())
}
/// Messages whose ID starts with this are recall frames.
pub const FramePrefix: &str = "memoryContext:";
/// The recall frame text the model reads: the Session and its indexes. The Run
/// and load time stay in the snapshot, so two Runs that load the same indexes
/// send the same text.
pub fn FrameText(Context: &MemoryContext) -> String {
    crate::StableJson::ToString(
        &json!({"MemoryContext":{"SessionId":Context.SessionId,"Indexes":Context.Indexes}}),
    )
    .expect("JSON")
}
/// The recall frame as a user message, named by its content.
pub fn Frame(Context: &MemoryContext) -> Message {
    let Text = FrameText(Context);
    let mut Message = TextMessage("User", &Text);
    Message.Id = format!("{FramePrefix}{}", Digest(Text.as_bytes()));
    Message
}
pub struct TextMemoryRetriever;
#[async_trait]
impl MemoryRetriever for TextMemoryRetriever {
    fn Id(&self) -> &str {
        "TextMemory"
    }
    fn Validate(&self, Space: &MemorySpaceDefinition) -> Result<()> {
        if Space
            .RetrievalParameters
            .as_ref()
            .is_some_and(|Parameters| !Parameters.is_empty())
        {
            return Err(Invalid("Text retriever has no parameters"));
        }
        Ok(())
    }
    async fn Search(
        &self,
        Store: &dyn MemoryStore,
        Space: &MemorySpaceDefinition,
        Query: &str,
        Limit: usize,
        Cancel: &CancellationToken,
    ) -> Result<Vec<MemoryMatch>> {
        if Query.is_empty() || Query.chars().count() > 256 || !(1..=20).contains(&Limit) {
            return Err(Invalid("Invalid search bounds"));
        }
        let Query = Query.to_lowercase();
        let Documents = Store.Scan(Space).await?;
        let mut Matches = vec![];
        for Doc in Documents {
            if Cancel.is_cancelled() {
                return Err(Fault::Cancelled());
            }
            if Doc.Deleted
                || !format!("{}\n{}", Doc.Path, Doc.Content)
                    .to_lowercase()
                    .contains(&Query)
            {
                continue;
            }
            // Prefer a matching line; Unicode case folding must not be used as an offset into the source.
            let Excerpt = Doc
                .Content
                .lines()
                .find(|Line| Line.to_lowercase().contains(&Query))
                // Without a matching line the excerpt starts at the top of the document.
                .unwrap_or(&Doc.Content)
                .chars()
                .take(1024)
                .collect();
            Matches.push(MemoryMatch {
                Path: Doc.Path,
                Revision: Doc.Revision,
                Sha256: Doc.Sha256,
                Excerpt,
                Source: Doc.Source,
                UpdatedAt: Doc.UpdatedAt,
            });
            if Matches.len() == Limit {
                break;
            }
        }
        Ok(Matches)
    }
}
