//! Bounds this crate enforces, each named for what it bounds. Equal numbers
//! with different meanings stay separate so that one can change alone.

/// Originals one recall leaves out because its caller has them.
pub const MEMORY_EXCLUSIONS: usize = 256;

/// Canonical JSON of one workflow value: an input, a step result or an output.
pub const WORKFLOW_VALUE_BYTES: usize = armillaryProtocol::LIMIT_WORKFLOW_VALUE_BYTES as usize;
/// Canonical JSON of the Agent definitions pinned into one Session.
pub const AGENT_CLOSURE_BYTES: usize = 1_048_576;
/// The prompt of one Session Cron task.
pub const CRON_PROMPT_BYTES: usize = 65_536;
/// The body of one Skill definition.
pub const SKILL_BODY_BYTES: usize = 32_768;
/// One Skill after its arguments are substituted.
pub const SKILL_CONTENT_BYTES: usize = 65_536;
/// The text a model selector may return.
pub const SELECTOR_TEXT_BYTES: usize = 65_536;
/// One summary produced by a compaction step.
pub const SUMMARY_TEXT_BYTES: usize = 65_536;
/// One document of a memory space.
pub const MEMORY_DOCUMENT_BYTES: usize = 131_072;
/// The largest chunk a chunking configuration may ask for.
pub const CHUNK_BYTES: usize = 16_384;
/// One native stream event that carries text.
pub const NATIVE_EVENT_BYTES: usize = 1_048_576;
/// One native stream event that carries media.
pub const NATIVE_MEDIA_EVENT_BYTES: usize = 8 * 1024 * 1024;
/// The raw usage object a provider reports with one response.
pub const GATEWAY_RAW_USAGE_BYTES: usize = 16_384;
/// The argument text of one Skill invocation; `SkillInvocation.args` states
/// the same bound in the Protocol schema.
pub const SKILL_ARGUMENTS_BYTES: usize = 8_192;
/// The path of one workflow step; `WorkflowStepRun.stepPath` states the same
/// bound in the Protocol schema.
pub const WORKFLOW_STEP_PATH_BYTES: usize = 512;
/// Evidence one citation read may return; `MemoryCitationRead.maxBytes`
/// states the same bound in the Protocol schema.
pub const MEMORY_CITATION_BYTES: u64 = 131_072;
/// The largest integer every client number type represents exactly; the
/// Protocol schema states it as the maximum of its integer fields.
pub const EXACT_INTEGER: u64 = 9_007_199_254_740_991;
/// The largest millisecond timestamp every client number type represents exactly.
pub const EXACT_TIMESTAMP_MS: u64 = 9_007_199_254_000_000;
/// Events one native response stream may carry.
pub const NATIVE_STREAM_EVENTS: usize = 65_536;
/// All events of one native response as they are received and journalled.
pub const NATIVE_STREAM_BYTES: usize = 8 * 1024 * 1024;
/// The raw terminal response of one remote operation.
pub const NATIVE_RAW_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
/// The longest delay a trigger may add to its nominal occurrence;
/// `jitterSeconds` states the same bound in the Protocol schema.
pub const TRIGGER_JITTER_SECONDS: u64 = 900;
/// Node kinds one workflow registry may hold, built-in ones included.
pub const WORKFLOW_NODE_KINDS: usize = 128;
/// Rows of one memory index batch.
pub const MEMORY_INDEX_BATCH_ROWS: usize = 256;
/// Canonical JSON of the rows of one memory index batch.
pub const MEMORY_INDEX_BATCH_BYTES: usize = 4 * 1024 * 1024;
/// Rows of one memory index generation.
pub const MEMORY_INDEX_ROWS: usize = 100_000;
/// Candidates one retrieval stage may return.
pub const MEMORY_CANDIDATES: usize = 1_000;
/// Concurrent holders one resource group may admit.
pub const RESOURCE_GROUP_CAPACITY: u64 = 64;
/// The name of one resource group.
pub const RESOURCE_GROUP_NAME_BYTES: usize = 128;
/// How far a federation packet may be dated ahead of the receiver's clock.
pub const FEDERATION_CLOCK_SKEW_MS: u64 = 30_000;

/// A byte bound as a message states it: whole MiB or KiB when the bound is
/// one, bytes otherwise.
pub fn byteSize(bytes: usize) -> String {
    const KIB: usize = 1024;
    const MIB: usize = 1024 * KIB;
    if bytes >= MIB && bytes.is_multiple_of(MIB) {
        return format!("{} MiB", bytes / MIB);
    }
    if bytes >= KIB && bytes.is_multiple_of(KIB) {
        return format!("{} KiB", bytes / KIB);
    }
    format!("{bytes} bytes")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aBoundIsStatedInItsLargestWholeUnit() {
        assert_eq!(byteSize(16 * 1024 * 1024), "16 MiB");
        assert_eq!(byteSize(SKILL_BODY_BYTES), "32 KiB");
        assert_eq!(byteSize(1536 * 1024), "1536 KiB");
        assert_eq!(byteSize(1000), "1000 bytes");
    }
}
