//! Bounds this crate enforces, each named for what it bounds. Equal numbers
//! with different meanings stay separate so that one can change alone.

/// Originals one recall leaves out because its caller has them.
pub const MemoryExclusions: usize = 256;

/// Canonical JSON of one workflow value: an input, a step result or an output.
pub const WorkflowValueBytes: usize = ArmillaryProtocol::LimitWorkflowValueBytes as usize;
/// Canonical JSON of the Agent definitions pinned into one Session.
pub const AgentClosureBytes: usize = 1_048_576;
/// The prompt of one Session Cron task.
pub const CronPromptBytes: usize = 65_536;
/// The body of one Skill definition.
pub const SkillBodyBytes: usize = 32_768;
/// One Skill after its arguments are substituted.
pub const SkillContentBytes: usize = 65_536;
/// The text a model selector may return.
pub const SelectorTextBytes: usize = 65_536;
/// One summary produced by a compaction step.
pub const SummaryTextBytes: usize = 65_536;
/// One document of a memory space.
pub const MemoryDocumentBytes: usize = 131_072;
/// The largest chunk a chunking configuration may ask for.
pub const ChunkBytes: usize = 16_384;
/// One native stream event that carries text.
pub const NativeEventBytes: usize = 1_048_576;
/// One native stream event that carries media.
pub const NativeMediaEventBytes: usize = 8 * 1024 * 1024;
/// The raw usage object a provider reports with one response.
pub const GatewayRawUsageBytes: usize = 16_384;
/// The argument text of one Skill invocation; `SkillInvocation.args` states
/// the same bound in the Protocol schema.
pub const SkillArgumentsBytes: usize = 8_192;
/// The path of one workflow step; `WorkflowStepRun.stepPath` states the same
/// bound in the Protocol schema.
pub const WorkflowStepPathBytes: usize = 512;
/// Evidence one citation read may return; `MemoryCitationRead.maxBytes`
/// states the same bound in the Protocol schema.
pub const MemoryCitationBytes: u64 = 131_072;
/// The largest integer every client number type represents exactly; the
/// Protocol schema states it as the maximum of its integer fields.
pub const ExactInteger: u64 = 9_007_199_254_740_991;
/// The largest millisecond timestamp every client number type represents exactly.
pub const ExactTimestampMs: u64 = 9_007_199_254_000_000;
/// Events one native response stream may carry.
pub const NativeStreamEvents: usize = 65_536;
/// All events of one native response as they are received and journalled.
pub const NativeStreamBytes: usize = 8 * 1024 * 1024;
/// The raw terminal response of one remote operation.
pub const NativeRawResponseBytes: usize = 8 * 1024 * 1024;
/// The longest delay a trigger may add to its nominal occurrence;
/// `jitterSeconds` states the same bound in the Protocol schema.
pub const TriggerJitterSeconds: u64 = 900;
/// Node kinds one workflow registry may hold, built-in ones included.
pub const WorkflowNodeKinds: usize = 128;
/// Rows of one memory index batch.
pub const MemoryIndexBatchRows: usize = 256;
/// Canonical JSON of the rows of one memory index batch.
pub const MemoryIndexBatchBytes: usize = 4 * 1024 * 1024;
/// Rows of one memory index generation.
pub const MemoryIndexRows: usize = 100_000;
/// Candidates one retrieval stage may return.
pub const MemoryCandidates: usize = 1_000;
pub use ArmillaryKernel::Limits::{ResourceGroupCapacity, ResourceGroupNameBytes};
/// Maximum active Jobs configured for one Session.
pub const ActiveJobsPerSession: u64 = 64;
/// How far a federation packet may be dated ahead of the receiver's clock.
pub const FederationClockSkewMs: u64 = 30_000;

/// A byte bound as a message states it: whole MiB or KiB when the bound is
/// one, bytes otherwise.
pub fn ByteSize(Bytes: usize) -> String {
    const Kib: usize = 1024;
    const Mib: usize = 1024 * Kib;
    if Bytes >= Mib && Bytes.is_multiple_of(Mib) {
        return format!("{} MiB", Bytes / Mib);
    }
    if Bytes >= Kib && Bytes.is_multiple_of(Kib) {
        return format!("{} KiB", Bytes / Kib);
    }
    format!("{Bytes} bytes")
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn ABoundIsStatedInItsLargestWholeUnit() {
        assert_eq!(ByteSize(16 * 1024 * 1024), "16 MiB");
        assert_eq!(ByteSize(SkillBodyBytes), "32 KiB");
        assert_eq!(ByteSize(1536 * 1024), "1536 KiB");
        assert_eq!(ByteSize(1000), "1000 bytes");
    }
}
