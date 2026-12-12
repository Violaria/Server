use crate::MemoryIndexContracts::{IndexSnapshot, IndexTarget};
use ArmillaryProtocol::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GenerationBuild {
    pub Target: IndexTarget,
    pub Archive: MemoryArchiveDefinition,
    pub WorkspaceId: String,
    pub Embedding: Option<ResolvedCapability>,
    pub Watermark: u64,
    pub State: String,
    pub Attempt: u64,
    pub LeaseEpoch: u64,
    pub ErrorCode: Option<String>,
    pub Snapshot: Option<IndexSnapshot>,
}
#[derive(Clone, Debug)]
pub struct GenerationLease {
    pub Id: String,
    pub Epoch: u64,
}

/// Whether the stored index behind this failure must be built again from the
/// prepared chunks instead of continued.
pub fn RebuildsIndex(Code: &str) -> bool {
    Code == "Memory.IndexCorrupt"
}
/// Builds of one generation after which a storage failure counts as a damaged index.
const StorageAttempts: u64 = 3;
/// The first and the longest wait before a failed build is tried again.
const RetryMs: u64 = 5_000;
const RetryLimitMs: u64 = 600_000;

/// What becomes of a generation whose build failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BuildFailure {
    /// The same build is tried again after this many milliseconds.
    Retry(u64),
    /// The build would fail again: it ends under this code.
    End(String),
}
/// A service that does not answer, a lost lease or a storage error can pass;
/// a source or a configuration that cannot be indexed stays so until it changes.
pub fn BuildFailure(Code: &str, Attempt: u64) -> BuildFailure {
    match Code {
        "Memory.IndexStorage" | "Memory.IndexInvalid" if Attempt >= StorageAttempts => {
            BuildFailure::End("Memory.IndexCorrupt".into())
        }
        "Memory.IndexStale"
        | "Memory.IndexQuota"
        | "Memory.ChunkConfig"
        | "Memory.ChunkLimit"
        | "Memory.ChunkRanges"
        | "Memory.Disconnected"
        | "Memory.Workspace"
        | "Memory.Authority"
        | "Driver.Missing"
        | "Binding.DriverChanged" => BuildFailure::End(Code.into()),
        _ => BuildFailure::Retry(
            RetryMs
                .saturating_mul(1 << Attempt.saturating_sub(1).min(16))
                .min(RetryLimitMs),
        ),
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn APassingFailureIsRetriedLaterEachTimeAndAPermanentOneEnds() {
        assert_eq!(
            BuildFailure("Capability.Timeout", 1),
            BuildFailure::Retry(5_000)
        );
        assert_eq!(
            BuildFailure("Capability.Timeout", 3),
            BuildFailure::Retry(20_000)
        );
        assert_eq!(
            BuildFailure("Capability.Timeout", 90),
            BuildFailure::Retry(600_000)
        );
        assert_eq!(
            BuildFailure("Memory.IndexQuota", 1),
            BuildFailure::End("Memory.IndexQuota".into())
        );
        assert_eq!(
            BuildFailure("Memory.IndexStorage", 2),
            BuildFailure::Retry(10_000)
        );
        assert_eq!(
            BuildFailure("Memory.IndexStorage", 3),
            BuildFailure::End("Memory.IndexCorrupt".into())
        );
    }
}
