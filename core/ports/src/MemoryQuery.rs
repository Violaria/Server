//! Durable retrieval work. Checkpoints freeze model outputs and ranked identities.
use crate::{
    Fault, MemoryGeneration::GenerationBuild, MemoryIndexContracts::*, MemoryRetrieval::*, Result,
};
use ArmillaryProtocol::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub fn FusionPlan(Plan: &MemoryRecallPlan) -> FusionPlan {
    FusionPlan {
        LexicalCandidates: Plan.LexicalCandidates as usize,
        DenseCandidates: Plan.DenseCandidates as usize,
        ResultLimit: Plan.ResultLimit as usize,
        RankConstant: Plan.RankConstant,
        LexicalWeight: Plan.LexicalWeight,
        DenseWeight: Plan.DenseWeight,
    }
}
pub fn ValidateRequest(Request: &MemoryRecallRequest) -> Result<()> {
    ValidateDocument("MemoryRecallRequest", &serde_json::json!(Request)).map_err(Invalid)?;
    FusionPlan(&Request.Plan).Validate()?;
    let Plan = &Request.Plan;
    if Request.Query.trim().is_empty()
        || Request.Query.len() > 8192
        || (Plan.VectorFailure == "Lexical" && Plan.LexicalCandidates == 0)
        || (Plan.Rerank.is_none() && Plan.RerankCandidates != 0)
        || (Plan.Rerank.is_some()
            && (Plan.RerankCandidates == 0 || Plan.ResultLimit > Plan.RerankCandidates))
        || (Plan.MinRerankScore.is_some() && Plan.Rerank.is_none())
        || (Plan.MinSimilarity.is_some() && Plan.DenseCandidates == 0)
    {
        return Err(Invalid(
            "Query fallback, ranking or byte limits are inconsistent",
        ));
    }
    CandidateFilter(Request).Validate()
}
pub fn CandidateFilter(Request: &MemoryRecallRequest) -> CandidateFilter {
    Request
        .Filter
        .as_ref()
        .map_or_else(CandidateFilter::default, |Filter| CandidateFilter {
            // A filter that names no sources restricts none.
            SourceIds: Filter
                .SourceIds
                .as_ref()
                .map_or_else(Default::default, Clone::clone),
            Kind: Filter.Kind.clone(),
            Actor: Filter.Actor.clone(),
        })
}
pub fn ValidateReranker(
    Request: &MemoryRecallRequest,
    Resolved: Option<&ResolvedCapability>,
) -> Result<()> {
    match (&Request.Plan.Rerank, Resolved) {
        (None, None) => Ok(()),
        (Some(Reference), Some(Resolved))
            if Resolved.Binding.Id == Reference.Id
                && Resolved.Capability.Id == "Text.Rerank"
                && Resolved.Capability.SideEffect == SideEffect::None =>
        {
            Ok(())
        }
        _ => Err(Invalid(
            "Resolved reranker does not match side-effect-free query binding",
        )),
    }
}
#[derive(Clone, Debug)]
pub struct QueryLease {
    pub Id: String,
    pub Epoch: u64,
}
#[derive(Clone, Debug)]
pub struct QueryWork {
    pub View: MemoryQueryView,
    pub Archive: MemoryArchiveDefinition,
    pub WorkspaceId: String,
    pub Request: MemoryRecallRequest,
    pub Generation: GenerationBuild,
    pub Reranker: Option<ResolvedCapability>,
    pub SourceWatermark: u64,
    pub Checkpoints: BTreeMap<String, serde_json::Value>,
}
impl QueryWork {
    pub fn Checkpoint<T: serde::de::DeserializeOwned>(&self, Stage: &str) -> Result<Option<T>> {
        self.Checkpoints
            .get(Stage)
            .cloned()
            .map(|Value| serde_json::from_value(Value).map_err(Invalid))
            .transpose()
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueryVector {
    pub Vector: Option<Vec<f32>>,
    pub Reason: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueryCandidates {
    pub Lexical: Vec<IndexCandidate>,
    pub Dense: Vec<IndexCandidate>,
    pub VectorReason: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueryRanking {
    pub Candidates: Vec<FusedCandidate>,
    pub Stages: Vec<MemoryRetrievalStage>,
    pub Discarded: u64,
    pub Truncated: bool,
}
pub fn Stage(Name: &str, Count: usize, Reason: Option<&str>) -> MemoryRetrievalStage {
    MemoryRetrievalStage {
        Name: Name.into(),
        State: if Reason.is_some() {
            MemoryIndexStageState::Unavailable
        } else {
            MemoryIndexStageState::Ready
        },
        CandidateCount: Count as u64,
        Reason: Reason.map(str::to_owned),
    }
}
pub fn Citation(Chunk: &MemoryChunkRef) -> MemorySourceCitation {
    MemorySourceCitation {
        Source: Chunk.Source.clone(),
        Range: Chunk.Range.clone(),
        ChunkId: Some(Chunk.Id.clone()),
    }
}
pub fn Uncertain() -> Fault {
    Fault::New(
        "Memory.QueryUncertain",
        "A model call has no durable response; submit a new operation to sample again",
    )
}

/// Rerank a bounded fused prefix. Raw relevance scores never mix with RRF scores.
pub fn Rerank(
    mut Candidates: Vec<FusedCandidate>,
    Output: &serde_json::Value,
) -> Result<Vec<FusedCandidate>> {
    let Rankings = Output["Rankings"]
        .as_array()
        .filter(|Items| Items.len() == Candidates.len())
        .ok_or_else(|| {
            Invalid("Ranking output must cover the entire requested candidate prefix")
        })?;
    let mut Seen = std::collections::BTreeSet::new();
    for Row in Rankings {
        let Index = Row["Index"]
            .as_u64()
            .filter(|Index| *Index < Candidates.len() as u64)
            .ok_or_else(|| Invalid("Invalid ranking index"))? as usize;
        let Score = Row["Score"]
            .as_f64()
            .filter(|Score| Score.is_finite())
            .ok_or_else(|| Invalid("Invalid ranking score"))?;
        if !Seen.insert(Index) {
            return Err(Invalid("Duplicate ranking index"));
        }
        let FusionScore = Candidates[Index].Score;
        Candidates[Index]
            .StageScores
            .insert("Fusion".into(), FusionScore);
        Candidates[Index].StageScores.insert("Rerank".into(), Score);
        Candidates[Index].Score = Score;
    }
    Candidates.sort_by(|Left, Right| {
        Right
            .Score
            .total_cmp(&Left.Score)
            .then_with(|| Left.Chunk.Id.cmp(&Right.Chunk.Id))
    });
    for (Index, Candidate) in Candidates.iter_mut().enumerate() {
        Candidate.Ranks.insert("Rerank".into(), Index as u64 + 1);
    }
    Ok(Candidates)
}
