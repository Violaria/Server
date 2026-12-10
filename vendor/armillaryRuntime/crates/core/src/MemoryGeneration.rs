use crate::MemoryIndexContracts::{IndexSnapshot, IndexTarget};
use ArmillaryProtocol::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GenerationBuild {
    pub target: IndexTarget,
    pub archive: MemoryArchiveDefinition,
    pub workspaceId: String,
    pub embedding: Option<ResolvedCapability>,
    pub watermark: u64,
    pub state: String,
    pub attempt: u64,
    pub leaseEpoch: u64,
    pub errorCode: Option<String>,
    pub snapshot: Option<IndexSnapshot>,
}
#[derive(Clone, Debug)]
pub struct GenerationLease {
    pub id: String,
    pub epoch: u64,
}

/// Whether the stored index behind this failure must be built again from the
/// prepared chunks instead of continued.
pub fn rebuildsIndex(code: &str) -> bool {
    code == "memory.indexCorrupt"
}
/// Builds of one generation after which a storage failure counts as a damaged index.
const STORAGE_ATTEMPTS: u64 = 3;
/// The first and the longest wait before a failed build is tried again.
const RETRY_MS: u64 = 5_000;
const RETRY_LIMIT_MS: u64 = 600_000;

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
pub fn buildFailure(code: &str, attempt: u64) -> BuildFailure {
    match code {
        "memory.indexStorage" | "memory.indexInvalid" if attempt >= STORAGE_ATTEMPTS => {
            BuildFailure::End("memory.indexCorrupt".into())
        }
        "memory.indexStale"
        | "memory.indexQuota"
        | "memory.chunkConfig"
        | "memory.chunkLimit"
        | "memory.chunkRanges"
        | "memory.disconnected"
        | "memory.workspace"
        | "memory.authority"
        | "driver.missing"
        | "binding.driverChanged" => BuildFailure::End(code.into()),
        _ => BuildFailure::Retry(
            RETRY_MS
                .saturating_mul(1 << attempt.saturating_sub(1).min(16))
                .min(RETRY_LIMIT_MS),
        ),
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn aPassingFailureIsRetriedLaterEachTimeAndAPermanentOneEnds() {
        assert_eq!(
            buildFailure("capability.timeout", 1),
            BuildFailure::Retry(5_000)
        );
        assert_eq!(
            buildFailure("capability.timeout", 3),
            BuildFailure::Retry(20_000)
        );
        assert_eq!(
            buildFailure("capability.timeout", 90),
            BuildFailure::Retry(600_000)
        );
        assert_eq!(
            buildFailure("memory.indexQuota", 1),
            BuildFailure::End("memory.indexQuota".into())
        );
        assert_eq!(
            buildFailure("memory.indexStorage", 2),
            BuildFailure::Retry(10_000)
        );
        assert_eq!(
            buildFailure("memory.indexStorage", 3),
            BuildFailure::End("memory.indexCorrupt".into())
        );
    }
}
