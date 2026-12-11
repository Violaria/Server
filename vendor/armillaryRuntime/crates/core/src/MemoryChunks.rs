//! Searchable child spans over immutable originals. Normalization never rewrites
//! citation offsets; the span algorithm belongs to a chunker implementation.
use crate::{Fault, Result};
use ArmillaryProtocol::*;
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Chunking {
    pub MaxBytes: usize,
    pub OverlapBytes: usize,
    pub MaxChunks: usize,
}
impl Default for Chunking {
    fn default() -> Self {
        Self {
            MaxBytes: 2048,
            OverlapBytes: 128,
            MaxChunks: 4096,
        }
    }
}
impl Chunking {
    pub fn Validate(&self) -> Result<()> {
        if !(32..=crate::Limits::ChunkBytes).contains(&self.MaxBytes)
            || self.OverlapBytes > self.MaxBytes / 2
            || !(1..=4096).contains(&self.MaxChunks)
        {
            return Err(Fault::New(
                "Memory.ChunkConfig",
                "Chunk size, overlap or count exceeds supported bounds",
            ));
        }
        Ok(())
    }
    /// Identifies this configuration as applied by one chunker identity.
    pub fn Fingerprint(&self, Chunker: &ChunkerIdentity) -> String {
        crate::StableJson::Digest(&json!([Chunker.Chunker, Chunker.Parser, self]))
    }
}

#[derive(Clone, Debug)]
pub struct SourceChunk {
    pub Reference: MemoryChunkRef,
    pub Text: String,
}
#[derive(Clone, Debug)]
pub struct ChunkPlan {
    pub Parents: Vec<MemoryChunkRef>,
    pub Chunks: Vec<SourceChunk>,
}
/// What makes two chunkers produce the same spans over the same source: the
/// span algorithm and the structure parser it reads, each versioned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChunkerIdentity {
    pub Chunker: String,
    pub Parser: String,
}
pub trait SourceChunker: Send + Sync {
    /// Declared by the implementation; chunk identities are derived from it.
    fn Identity(&self) -> ChunkerIdentity;
    /// Deterministic spans covering every byte of a verified active source.
    fn Chunk(&self, Document: &MemorySourceDocument, Config: &Chunking) -> Result<ChunkPlan>;
}
