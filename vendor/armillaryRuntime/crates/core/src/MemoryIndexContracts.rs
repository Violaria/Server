//! Engine-independent derived index contracts. Hosts authorize both before a
//! query and before reading its evidence; an engine candidate is never a grant.
use crate::{Fault, Result, digest, MemoryChunks::Chunking};
use ArmillaryProtocol::*;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EmbeddingSpec {
    pub binding: VersionRef,
    pub fingerprint: String,
    pub dimensions: usize,
}
impl EmbeddingSpec {
    pub fn fromResolved(resolved: &ResolvedCapability, dimensions: usize) -> Result<Self> {
        if resolved.capability.id != "text.embedding"
            || resolved.capability.sideEffect != SideEffect::None
        {
            return Err(invalid(
                "Index binding must provide side-effect-free text.embedding",
            ));
        }
        let spec = Self {
            binding: VersionRef {
                id: resolved.binding.id.clone(),
                revision: resolved.binding.revision,
            },
            fingerprint: digest(&crate::StableJson::toVec(resolved).expect("resolved capability")),
            dimensions,
        };
        IndexSpec {
            chunking: Chunking::default(),
            embedding: Some(spec.clone()),
        }
        .validate()?;
        Ok(spec)
    }
    pub fn validateResolved(&self, resolved: &ResolvedCapability) -> Result<()> {
        if Self::fromResolved(resolved, self.dimensions)? != *self {
            return Err(invalid(
                "Resolved embedding capability differs from generation fingerprint",
            ));
        }
        Ok(())
    }
    pub fn vectors(&self, output: &serde_json::Value, count: usize) -> Result<Vec<Vec<f32>>> {
        if output["dimensions"].as_u64() != Some(self.dimensions as u64) {
            return Err(invalid(
                "Embedding result dimensions differ from generation",
            ));
        }
        let rows = output["vectors"]
            .as_array()
            .filter(|items| items.len() == count && count > 0 && count <= 256)
            .ok_or_else(|| invalid("Embedding result count differs from input"))?;
        rows.iter()
            .map(|row| {
                let values = row
                    .as_array()
                    .filter(|vector| vector.len() == self.dimensions)
                    .ok_or_else(|| invalid("Embedding vector dimension mismatch"))?;
                let vector = values
                    .iter()
                    .map(|value| {
                        value
                            .as_f64()
                            .map(|number| number as f32)
                            .ok_or_else(|| invalid("Non-numeric embedding value"))
                    })
                    .collect::<Result<Vec<_>>>()?;
                validateVector(&vector, self.dimensions)?;
                Ok(vector)
            })
            .collect()
    }
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct IndexSpec {
    pub chunking: Chunking,
    pub embedding: Option<EmbeddingSpec>,
}
impl IndexSpec {
    pub fn validate(&self) -> Result<()> {
        self.chunking.validate()?;
        if let Some(embedding) = &self.embedding {
            ValidateDocument("VersionRef", &json!(embedding.binding)).map_err(invalid)?;
            if !(1..=8192).contains(&embedding.dimensions) || !isDigest(&embedding.fingerprint) {
                return Err(invalid("Embedding dimensions or fingerprint is invalid"));
            }
        }
        Ok(())
    }
    /// Identifies an index configuration as built by one engine identity.
    pub fn fingerprint(&self, engine: &EngineIdentity) -> String {
        crate::StableJson::digest(&json!([
            engine.engine,
            engine.tokenizer,
            engine.metric,
            self
        ]))
    }
}
pub fn isDigest(text: &str) -> bool {
    text.len() == 64
        && text
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}
pub fn invalid(message: impl std::fmt::Display) -> Fault {
    Fault::new("memory.indexInvalid", message.to_string())
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct IndexTarget {
    pub space: MemorySpaceIdentity,
    pub generation: String,
    /// The generation whose stored index this one continues; its own when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lineage: Option<String>,
    pub spec: IndexSpec,
}
impl IndexTarget {
    /// Generations of one lineage share their stored index, each as a frozen version of it.
    pub fn lineage(&self) -> &str {
        self.lineage.as_deref().unwrap_or(&self.generation)
    }
    pub fn validate(&self) -> Result<()> {
        ValidateDocument("MemorySpaceIdentity", &json!(self.space)).map_err(invalid)?;
        if !isDigest(&self.generation) || !isDigest(self.lineage()) {
            return Err(invalid("Generation identity must be a digest"));
        }
        self.spec.validate()
    }
    /// The engine-side name of this lineage as built by one engine identity.
    pub fn tableName(&self, engine: &EngineIdentity) -> String {
        format!(
            "g_{}",
            crate::StableJson::digest(&json!([
                self.space,
                self.lineage(),
                self.spec.fingerprint(engine)
            ]))
        )
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct IndexRow {
    pub chunk: MemoryChunkRef,
    pub text: String,
    pub kind: MemorySourceKind,
    pub actor: MemorySourceActor,
    pub vector: Option<Vec<f32>>,
}
impl IndexRow {
    pub fn validate(&self, target: &IndexTarget) -> Result<()> {
        ValidateDocument("MemoryChunkRef", &json!(self.chunk)).map_err(invalid)?;
        if self.chunk.source.space != target.space
            || self.text.is_empty()
            || self.text.len() > target.spec.chunking.maxBytes
            || self.chunk.range.end.checked_sub(self.chunk.range.start)
                != Some(self.text.len() as u64)
        {
            return Err(invalid(
                "Index row does not match its source or byte bounds",
            ));
        }
        match (&target.spec.embedding, &self.vector) {
            (None, None) => Ok(()),
            (Some(embedding), Some(vector)) => validateVector(vector, embedding.dimensions),
            _ => Err(invalid(
                "Vector presence differs from generation specification",
            )),
        }
    }
    /// The text this row is found by.
    pub fn searchText(&self) -> String {
        searchText(&self.chunk.headingPath, &self.kind, &self.text)
    }
    pub fn digest(&self) -> String {
        digest(&crate::StableJson::toVec(self).expect("finite validated index row"))
    }
}
/// The text a passage is found and ranked by: under its headings, and for a
/// tool result with the escapes of its JSON undone. Evidence is always quoted
/// from the original.
pub fn searchText(headings: &[String], kind: &MemorySourceKind, text: &str) -> String {
    let mut out = headings.join(" > ");
    if !out.is_empty() {
        out.push('\n');
    }
    if *kind != MemorySourceKind::ToolResult {
        out.push_str(text);
        return out;
    }
    let mut characters = text.chars();
    while let Some(character) = characters.next() {
        if character != '\\' {
            out.push(character);
            continue;
        }
        match characters.next() {
            Some('n' | 'r' | 't') => out.push(' '),
            Some(escaped @ ('"' | '\\' | '/')) => out.push(escaped),
            Some(other) => out.extend(['\\', other]),
            None => out.push('\\'),
        }
    }
    out
}
pub fn validateVector(vector: &[f32], dimensions: usize) -> Result<()> {
    let norm: f64 = vector
        .iter()
        .map(|component| (*component as f64).powi(2))
        .sum();
    if vector.len() != dimensions
        || vector.iter().any(|component| !component.is_finite())
        || !norm.is_finite()
        || norm <= 0.0
    {
        return Err(invalid(
            "Vector dimension, numeric values or cosine norm is invalid",
        ));
    }
    Ok(())
}

#[derive(Clone, Debug, Default)]
pub struct CandidateFilter {
    pub sourceIds: Vec<String>,
    pub kind: Option<MemorySourceKind>,
    pub actor: Option<MemorySourceActor>,
}
impl CandidateFilter {
    pub fn validate(&self) -> Result<()> {
        if self.sourceIds.len() > 100
            || self
                .sourceIds
                .iter()
                .any(|id| id.is_empty() || id.len() > 256 || id.chars().any(char::is_control))
        {
            return Err(invalid("Candidate filter exceeds supported bounds"));
        }
        Ok(())
    }
}
#[derive(Clone, Debug)]
pub enum CandidateQuery {
    Lexical(String),
    Dense {
        vector: Vec<f32>,
        fingerprint: String,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct IndexSnapshot {
    pub target: IndexTarget,
    pub version: u64,
    pub rows: u64,
    pub manifestDigest: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct IndexCandidate {
    pub chunk: MemoryChunkRef,
    pub score: f64,
}
/// What makes two engines interchangeable over the same stored index: the
/// storage engine, its text analysis and its vector metric, each versioned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EngineIdentity {
    pub engine: String,
    pub tokenizer: String,
    pub metric: String,
}
#[async_trait]
pub trait MemoryIndexEngine: Send + Sync {
    /// Declared by the implementation; index fingerprints and table names are
    /// derived from the identity of the engine that holds the index.
    fn identity(&self) -> EngineIdentity;
    async fn create(&self, target: &IndexTarget) -> Result<()>;
    /// Idempotent bounded batch; only the coordinator holding a staging lease writes.
    async fn upsert(&self, target: &IndexTarget, rows: &[IndexRow]) -> Result<()>;
    /// Removes the rows a lineage carries that differ from `expected`, pairs of
    /// chunk ID and row digest, and returns the IDs of the ones already stored.
    async fn reconcile(
        &self,
        target: &IndexTarget,
        expected: &[(String, String)],
    ) -> Result<Vec<String>>;
    /// Validate a complete manifest and return an immutable engine snapshot.
    /// SQLite owns the atomic publication pointer; this does not publish it.
    async fn snapshot(
        &self,
        target: &IndexTarget,
        expected: &[(String, String)],
    ) -> Result<IndexSnapshot>;
    async fn candidates(
        &self,
        snapshot: &IndexSnapshot,
        query: &CandidateQuery,
        filter: &CandidateFilter,
        limit: usize,
    ) -> Result<Vec<IndexCandidate>>;
    /// Read the frozen manifest without mutating or republishing the index.
    async fn verify(&self, snapshot: &IndexSnapshot) -> Result<()>;
    async fn remove(&self, target: &IndexTarget) -> Result<()>;
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn aPassageIsFoundUnderItsHeadingsAndAToolResultWithoutItsEscapes() {
        let headings = ["部署".to_string(), "备份".to_string()];
        assert_eq!(
            searchText(&headings, &MemorySourceKind::Document, "一\\n二"),
            "部署 > 备份\n一\\n二"
        );
        assert_eq!(
            searchText(
                &[],
                &MemorySourceKind::ToolResult,
                r#"{"text":"one\ntwo \"three\" \u001b"}"#
            ),
            r#"{"text":"one two "three" \u001b"}"#
        );
    }
}
