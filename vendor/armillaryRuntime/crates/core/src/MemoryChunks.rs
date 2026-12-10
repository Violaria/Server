//! Searchable child spans over immutable originals. Normalization never rewrites
//! citation offsets; the span algorithm belongs to a chunker implementation.
use crate::{Fault, Result};
use ArmillaryProtocol::*;
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Chunking {
    pub maxBytes: usize,
    pub overlapBytes: usize,
    pub maxChunks: usize,
}
impl Default for Chunking {
    fn default() -> Self {
        Self {
            maxBytes: 2048,
            overlapBytes: 128,
            maxChunks: 4096,
        }
    }
}
impl Chunking {
    pub fn validate(&self) -> Result<()> {
        if !(32..=crate::Limits::CHUNK_BYTES).contains(&self.maxBytes)
            || self.overlapBytes > self.maxBytes / 2
            || !(1..=4096).contains(&self.maxChunks)
        {
            return Err(Fault::new(
                "memory.chunkConfig",
                "Chunk size, overlap or count exceeds supported bounds",
            ));
        }
        Ok(())
    }
    /// Identifies this configuration as applied by one chunker identity.
    pub fn fingerprint(&self, chunker: &ChunkerIdentity) -> String {
        crate::StableJson::digest(&json!([chunker.chunker, chunker.parser, self]))
    }
}

#[derive(Clone, Debug)]
pub struct SourceChunk {
    pub reference: MemoryChunkRef,
    pub text: String,
}
#[derive(Clone, Debug)]
pub struct ChunkPlan {
    pub parents: Vec<MemoryChunkRef>,
    pub chunks: Vec<SourceChunk>,
}
/// What makes two chunkers produce the same spans over the same source: the
/// span algorithm and the structure parser it reads, each versioned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChunkerIdentity {
    pub chunker: String,
    pub parser: String,
}
pub trait SourceChunker: Send + Sync {
    /// Declared by the implementation; chunk identities are derived from it.
    fn identity(&self) -> ChunkerIdentity;
    /// Deterministic spans covering every byte of a verified active source.
    fn chunk(&self, document: &MemorySourceDocument, config: &Chunking) -> Result<ChunkPlan>;
}
