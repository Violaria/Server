//! Engine-independent derived index contracts. Hosts authorize both before a
//! query and before reading its evidence; an engine candidate is never a grant.
use crate::{Digest, Fault, MemoryChunks::Chunking, Result};
use ArmillaryProtocol::*;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EmbeddingSpec {
    pub Binding: VersionRef,
    pub Fingerprint: String,
    pub Dimensions: usize,
}
impl EmbeddingSpec {
    pub fn FromResolved(Resolved: &ResolvedCapability, Dimensions: usize) -> Result<Self> {
        if Resolved.Capability.Id != "Text.Embedding"
            || Resolved.Capability.SideEffect != SideEffect::None
        {
            return Err(Invalid(
                "Index binding must provide side-effect-free text.embedding",
            ));
        }
        let Spec = Self {
            Binding: VersionRef {
                Id: Resolved.Binding.Id.clone(),
                Revision: Resolved.Binding.Revision,
            },
            Fingerprint: Digest(&crate::StableJson::ToVec(Resolved).expect("resolved capability")),
            Dimensions,
        };
        IndexSpec {
            Chunking: Chunking::default(),
            Embedding: Some(Spec.clone()),
        }
        .Validate()?;
        Ok(Spec)
    }
    pub fn ValidateResolved(&self, Resolved: &ResolvedCapability) -> Result<()> {
        if Self::FromResolved(Resolved, self.Dimensions)? != *self {
            return Err(Invalid(
                "Resolved embedding capability differs from generation fingerprint",
            ));
        }
        Ok(())
    }
    pub fn Vectors(&self, Output: &serde_json::Value, Count: usize) -> Result<Vec<Vec<f32>>> {
        if Output["Dimensions"].as_u64() != Some(self.Dimensions as u64) {
            return Err(Invalid(
                "Embedding result dimensions differ from generation",
            ));
        }
        let Rows = Output["Vectors"]
            .as_array()
            .filter(|Items| Items.len() == Count && Count > 0 && Count <= 256)
            .ok_or_else(|| Invalid("Embedding result count differs from input"))?;
        Rows.iter()
            .map(|Row| {
                let Values = Row
                    .as_array()
                    .filter(|Vector| Vector.len() == self.Dimensions)
                    .ok_or_else(|| Invalid("Embedding vector dimension mismatch"))?;
                let Vector = Values
                    .iter()
                    .map(|Value| {
                        Value
                            .as_f64()
                            .map(|Number| Number as f32)
                            .ok_or_else(|| Invalid("Non-numeric embedding value"))
                    })
                    .collect::<Result<Vec<_>>>()?;
                ValidateVector(&Vector, self.Dimensions)?;
                Ok(Vector)
            })
            .collect()
    }
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndexSpec {
    pub Chunking: Chunking,
    pub Embedding: Option<EmbeddingSpec>,
}
impl IndexSpec {
    pub fn Validate(&self) -> Result<()> {
        self.Chunking.Validate()?;
        if let Some(Embedding) = &self.Embedding {
            ValidateDocument("VersionRef", &json!(Embedding.Binding)).map_err(Invalid)?;
            if !(1..=8192).contains(&Embedding.Dimensions) || !IsDigest(&Embedding.Fingerprint) {
                return Err(Invalid("Embedding dimensions or fingerprint is invalid"));
            }
        }
        Ok(())
    }
    /// Identifies an index configuration as built by one engine identity.
    pub fn Fingerprint(&self, Engine: &EngineIdentity) -> String {
        crate::StableJson::Digest(&json!([
            Engine.Engine,
            Engine.Tokenizer,
            Engine.Metric,
            self
        ]))
    }
}
pub fn IsDigest(Text: &str) -> bool {
    Text.len() == 64
        && Text
            .bytes()
            .all(|Byte| Byte.is_ascii_digit() || (b'a'..=b'f').contains(&Byte))
}
pub fn Invalid(Message: impl std::fmt::Display) -> Fault {
    Fault::New("Memory.IndexInvalid", Message.to_string())
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndexTarget {
    pub Space: MemorySpaceIdentity,
    pub Generation: String,
    /// The generation whose stored index this one continues; its own when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub Lineage: Option<String>,
    pub Spec: IndexSpec,
}
impl IndexTarget {
    /// Generations of one lineage share their stored index, each as a frozen version of it.
    pub fn Lineage(&self) -> &str {
        self.Lineage
            .as_ref()
            .map_or(self.Generation.as_str(), String::as_str)
    }
    pub fn Validate(&self) -> Result<()> {
        ValidateDocument("MemorySpaceIdentity", &json!(self.Space)).map_err(Invalid)?;
        if !IsDigest(&self.Generation) || !IsDigest(self.Lineage()) {
            return Err(Invalid("Generation identity must be a digest"));
        }
        self.Spec.Validate()
    }
    /// The engine-side name of this lineage as built by one engine identity.
    pub fn TableName(&self, Engine: &EngineIdentity) -> String {
        format!(
            "g_{}",
            crate::StableJson::Digest(&json!([
                self.Space,
                self.Lineage(),
                self.Spec.Fingerprint(Engine)
            ]))
        )
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndexRow {
    pub Chunk: MemoryChunkRef,
    pub Text: String,
    pub Kind: MemorySourceKind,
    pub Actor: MemorySourceActor,
    pub Vector: Option<Vec<f32>>,
    /// Words a passage is also found by that its bytes do not hold, such as
    /// the words its identifiers join; searched and embedded, never quoted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub Terms: Option<String>,
}
impl IndexRow {
    pub fn Validate(&self, Target: &IndexTarget) -> Result<()> {
        ValidateDocument("MemoryChunkRef", &json!(self.Chunk)).map_err(Invalid)?;
        if self.Chunk.Source.Space != Target.Space
            || self.Text.is_empty()
            || self.Text.len() > Target.Spec.Chunking.MaxBytes
            || self.Chunk.Range.End.checked_sub(self.Chunk.Range.Start)
                != Some(self.Text.len() as u64)
        {
            return Err(Invalid(
                "Index row does not match its source or byte bounds",
            ));
        }
        match (&Target.Spec.Embedding, &self.Vector) {
            (None, None) => Ok(()),
            (Some(Embedding), Some(Vector)) => ValidateVector(Vector, Embedding.Dimensions),
            _ => Err(Invalid(
                "Vector presence differs from generation specification",
            )),
        }
    }
    /// The text this row is found by.
    pub fn SearchText(&self) -> String {
        let mut Out = SearchText(&self.Chunk.HeadingPath, &self.Kind, &self.Text);
        if let Some(Terms) = self.Terms.as_deref().filter(|Terms| !Terms.is_empty()) {
            Out.push('\n');
            Out.push_str(Terms);
        }
        Out
    }
    pub fn Digest(&self) -> String {
        Digest(&crate::StableJson::ToVec(self).expect("finite validated index row"))
    }
}
/// The text a passage is found and ranked by: under its headings, and for a
/// tool result with the escapes of its JSON undone. Evidence is always quoted
/// from the original.
pub fn SearchText(Headings: &[String], Kind: &MemorySourceKind, Text: &str) -> String {
    let mut Out = Headings.join(" > ");
    if !Out.is_empty() {
        Out.push('\n');
    }
    if *Kind != MemorySourceKind::ToolResult {
        Out.push_str(Text);
        return Out;
    }
    let mut Characters = Text.chars();
    while let Some(Character) = Characters.next() {
        if Character != '\\' {
            Out.push(Character);
            continue;
        }
        match Characters.next() {
            Some('n' | 'r' | 't') => Out.push(' '),
            Some(Escaped @ ('"' | '\\' | '/')) => Out.push(Escaped),
            Some(Other) => Out.extend(['\\', Other]),
            None => Out.push('\\'),
        }
    }
    Out
}
pub fn ValidateVector(Vector: &[f32], Dimensions: usize) -> Result<()> {
    let Norm: f64 = Vector
        .iter()
        .map(|Component| (*Component as f64).powi(2))
        .sum();
    if Vector.len() != Dimensions
        || Vector.iter().any(|Component| !Component.is_finite())
        || !Norm.is_finite()
        || Norm <= 0.0
    {
        return Err(Invalid(
            "Vector dimension, numeric values or cosine norm is invalid",
        ));
    }
    Ok(())
}

#[derive(Clone, Debug, Default)]
pub struct CandidateFilter {
    pub SourceIds: Vec<String>,
    pub Kind: Option<MemorySourceKind>,
    pub Actor: Option<MemorySourceActor>,
}
impl CandidateFilter {
    pub fn Validate(&self) -> Result<()> {
        if self.SourceIds.len() > 100
            || self
                .SourceIds
                .iter()
                .any(|Id| Id.is_empty() || Id.len() > 256 || Id.chars().any(char::is_control))
        {
            return Err(Invalid("Candidate filter exceeds supported bounds"));
        }
        Ok(())
    }
}
#[derive(Clone, Debug)]
pub enum CandidateQuery {
    Lexical(String),
    Dense {
        Vector: Vec<f32>,
        Fingerprint: String,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndexSnapshot {
    pub Target: IndexTarget,
    pub Version: u64,
    pub Rows: u64,
    pub ManifestDigest: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct IndexCandidate {
    pub Chunk: MemoryChunkRef,
    pub Score: f64,
}
/// What makes two engines interchangeable over the same stored index: the
/// storage engine, its text analysis and its vector metric, each versioned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EngineIdentity {
    pub Engine: String,
    pub Tokenizer: String,
    pub Metric: String,
}
#[async_trait]
pub trait MemoryIndexEngine: Send + Sync {
    /// Declared by the implementation; index fingerprints and table names are
    /// derived from the identity of the engine that holds the index.
    fn Identity(&self) -> EngineIdentity;
    async fn Create(&self, Target: &IndexTarget) -> Result<()>;
    /// Idempotent bounded batch; only the coordinator holding a staging lease writes.
    async fn Upsert(&self, Target: &IndexTarget, Rows: &[IndexRow]) -> Result<()>;
    /// Removes the rows a lineage carries that differ from `expected`, pairs of
    /// chunk ID and row digest, and returns the IDs of the ones already stored.
    async fn Reconcile(
        &self,
        Target: &IndexTarget,
        Expected: &[(String, String)],
    ) -> Result<Vec<String>>;
    /// Validate a complete manifest and return an immutable engine snapshot.
    /// SQLite owns the atomic publication pointer; this does not publish it.
    async fn Snapshot(
        &self,
        Target: &IndexTarget,
        Expected: &[(String, String)],
    ) -> Result<IndexSnapshot>;
    async fn Candidates(
        &self,
        Snapshot: &IndexSnapshot,
        Query: &CandidateQuery,
        Filter: &CandidateFilter,
        Limit: usize,
    ) -> Result<Vec<IndexCandidate>>;
    /// Read the frozen manifest without mutating or republishing the index.
    async fn Verify(&self, Snapshot: &IndexSnapshot) -> Result<()>;
    async fn Remove(&self, Target: &IndexTarget) -> Result<()>;
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn APassageIsFoundUnderItsHeadingsAndAToolResultWithoutItsEscapes() {
        let Headings = ["部署".to_string(), "备份".to_string()];
        assert_eq!(
            SearchText(&Headings, &MemorySourceKind::Document, "一\\n二"),
            "部署 > 备份\n一\\n二"
        );
        assert_eq!(
            SearchText(
                &[],
                &MemorySourceKind::ToolResult,
                r#"{"text":"one\ntwo \"three\" \u001b"}"#
            ),
            r#"{"text":"one two "three" \u001b"}"#
        );
    }
}
