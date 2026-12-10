//! Durable retrieval work. Checkpoints freeze model outputs and ranked identities.
use crate::{Fault, Result, MemoryGeneration::GenerationBuild, MemoryIndexContracts::*, MemoryRetrieval::*};
use ArmillaryProtocol::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub fn fusionPlan(plan: &MemoryRecallPlan) -> FusionPlan {
    FusionPlan {
        lexicalCandidates: plan.lexicalCandidates as usize,
        denseCandidates: plan.denseCandidates as usize,
        resultLimit: plan.resultLimit as usize,
        rankConstant: plan.rankConstant,
        lexicalWeight: plan.lexicalWeight,
        denseWeight: plan.denseWeight,
    }
}
pub fn validateRequest(request: &MemoryRecallRequest) -> Result<()> {
    ValidateDocument("MemoryRecallRequest", &serde_json::json!(request)).map_err(invalid)?;
    fusionPlan(&request.plan).validate()?;
    let plan = &request.plan;
    if request.query.trim().is_empty()
        || request.query.len() > 8192
        || (plan.vectorFailure == "lexical" && plan.lexicalCandidates == 0)
        || (plan.rerank.is_none() && plan.rerankCandidates != 0)
        || (plan.rerank.is_some()
            && (plan.rerankCandidates == 0 || plan.resultLimit > plan.rerankCandidates))
        || (plan.minRerankScore.is_some() && plan.rerank.is_none())
        || (plan.minSimilarity.is_some() && plan.denseCandidates == 0)
    {
        return Err(invalid(
            "Query fallback, ranking or byte limits are inconsistent",
        ));
    }
    candidateFilter(request).validate()
}
pub fn candidateFilter(request: &MemoryRecallRequest) -> CandidateFilter {
    request
        .filter
        .as_ref()
        .map_or_else(CandidateFilter::default, |filter| CandidateFilter {
            // A filter that names no sources restricts none.
            sourceIds: filter.sourceIds.clone().unwrap_or_default(),
            kind: filter.kind.clone(),
            actor: filter.actor.clone(),
        })
}
pub fn validateReranker(
    request: &MemoryRecallRequest,
    resolved: Option<&ResolvedCapability>,
) -> Result<()> {
    match (&request.plan.rerank, resolved) {
        (None, None) => Ok(()),
        (Some(reference), Some(resolved))
            if resolved.binding.id == reference.id
                && resolved.binding.revision == reference.revision
                && resolved.capability.id == "text.rerank"
                && resolved.capability.sideEffect == SideEffect::None =>
        {
            Ok(())
        }
        _ => Err(invalid(
            "Resolved reranker does not match side-effect-free query binding",
        )),
    }
}
#[derive(Clone, Debug)]
pub struct QueryLease {
    pub id: String,
    pub epoch: u64,
}
#[derive(Clone, Debug)]
pub struct QueryWork {
    pub view: MemoryQueryView,
    pub archive: MemoryArchiveDefinition,
    pub workspaceId: String,
    pub request: MemoryRecallRequest,
    pub generation: GenerationBuild,
    pub reranker: Option<ResolvedCapability>,
    pub sourceWatermark: u64,
    pub checkpoints: BTreeMap<String, serde_json::Value>,
}
impl QueryWork {
    pub fn checkpoint<T: serde::de::DeserializeOwned>(&self, stage: &str) -> Result<Option<T>> {
        self.checkpoints
            .get(stage)
            .cloned()
            .map(|value| serde_json::from_value(value).map_err(invalid))
            .transpose()
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueryVector {
    pub vector: Option<Vec<f32>>,
    pub reason: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueryCandidates {
    pub lexical: Vec<IndexCandidate>,
    pub dense: Vec<IndexCandidate>,
    pub vectorReason: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueryRanking {
    pub candidates: Vec<FusedCandidate>,
    pub stages: Vec<MemoryRetrievalStage>,
    pub discarded: u64,
    pub truncated: bool,
}
pub fn stage(name: &str, count: usize, reason: Option<&str>) -> MemoryRetrievalStage {
    MemoryRetrievalStage {
        name: name.into(),
        state: if reason.is_some() {
            MemoryIndexStageState::Unavailable
        } else {
            MemoryIndexStageState::Ready
        },
        candidateCount: count as u64,
        reason: reason.map(str::to_owned),
    }
}
pub fn citation(chunk: &MemoryChunkRef) -> MemorySourceCitation {
    MemorySourceCitation {
        source: chunk.source.clone(),
        range: chunk.range.clone(),
        chunkId: Some(chunk.id.clone()),
    }
}
pub fn uncertain() -> Fault {
    Fault::new(
        "memory.queryUncertain",
        "A model call has no durable response; submit a new operation to sample again",
    )
}

/// Rerank a bounded fused prefix. Raw relevance scores never mix with RRF scores.
pub fn rerank(
    mut candidates: Vec<FusedCandidate>,
    output: &serde_json::Value,
) -> Result<Vec<FusedCandidate>> {
    let rankings = output["rankings"]
        .as_array()
        .filter(|items| items.len() == candidates.len())
        .ok_or_else(|| {
            invalid("Ranking output must cover the entire requested candidate prefix")
        })?;
    let mut seen = std::collections::BTreeSet::new();
    for row in rankings {
        let index = row["index"]
            .as_u64()
            .filter(|index| *index < candidates.len() as u64)
            .ok_or_else(|| invalid("Invalid ranking index"))? as usize;
        let score = row["score"]
            .as_f64()
            .filter(|score| score.is_finite())
            .ok_or_else(|| invalid("Invalid ranking score"))?;
        if !seen.insert(index) {
            return Err(invalid("Duplicate ranking index"));
        }
        let fusionScore = candidates[index].score;
        candidates[index]
            .stageScores
            .insert("fusion".into(), fusionScore);
        candidates[index].stageScores.insert("rerank".into(), score);
        candidates[index].score = score;
    }
    candidates.sort_by(|left, right| {
        right
            .score
            .total_cmp(&left.score)
            .then_with(|| left.chunk.id.cmp(&right.chunk.id))
    });
    for (index, candidate) in candidates.iter_mut().enumerate() {
        candidate.ranks.insert("rerank".into(), index as u64 + 1);
    }
    Ok(candidates)
}
