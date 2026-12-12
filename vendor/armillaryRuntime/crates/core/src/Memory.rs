//! Memory entries: short facts a model or an operator writes into an archive,
//! recalled by retrieval like every other source.
use crate::*;

pub fn Invalid(Message: impl Into<String>) -> Fault {
    Fault::New("Memory.Invalid", Message)
}
/// The most UTF-8 bytes one entry holds.
pub const EntryBytes: usize = 2048;
/// Source IDs of memory entries start with this.
pub const EntryPrefix: &str = "Entry:";
/// The source ID of an entry first written with `Content`.
pub fn EntryId(Content: &str) -> String {
    format!("{EntryPrefix}{}", Digest(Content.as_bytes()))
}
/// Whether `SourceId` names a memory entry.
pub fn IsEntry(SourceId: &str) -> bool {
    SourceId.starts_with(EntryPrefix)
}
/// An entry holds text within its byte limit.
pub fn ValidateEntry(Content: &str) -> Result<()> {
    if Content.trim().is_empty() {
        return Err(Fault::New(
            "Memory.EntryEmpty",
            "A memory entry has no text",
        ));
    }
    if Content.len() > EntryBytes {
        return Err(
            Fault::New("Memory.EntryTooLarge", "A memory entry holds one fact")
                .Param("MaxBytes", EntryBytes),
        );
    }
    Ok(())
}
/// Whether the Session's Recipe binds an archive its memory entries go into.
pub fn Bound(Snapshot: &SessionSnapshot) -> bool {
    Snapshot
        .Recipe
        .SourceMemory
        .as_ref()
        .is_some_and(|Policy| !Policy.Bindings.is_empty())
}
/// The memory guidance a request of the Session sends in its system text.
pub fn Guidance(Snapshot: &SessionSnapshot) -> Option<&str> {
    Bound(Snapshot)
        .then(|| Snapshot.Prompts.get("Memory"))
        .flatten()
        .map(|Prompt| Prompt.Content.as_str())
}
/// The first `Lines` lines of `Text` within `Bytes` UTF-8 bytes, never splitting
/// a Unicode scalar.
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
