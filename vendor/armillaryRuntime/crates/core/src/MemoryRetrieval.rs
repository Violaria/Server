//! Deterministic candidate fusion, independent of any index's private row IDs.
use crate::{Fault, Result, MemoryIndexContracts::IndexCandidate};
use ArmillaryProtocol::MemoryChunkRef;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FusionPlan {
    pub lexicalCandidates: usize,
    pub denseCandidates: usize,
    pub resultLimit: usize,
    pub rankConstant: u64,
    pub lexicalWeight: f64,
    pub denseWeight: f64,
}
impl FusionPlan {
    pub fn validate(&self) -> Result<()> {
        if self.lexicalCandidates > crate::Limits::MEMORY_CANDIDATES
            || self.denseCandidates > crate::Limits::MEMORY_CANDIDATES
            || self.lexicalCandidates + self.denseCandidates == 0
            || !(1..=crate::Limits::MEMORY_CANDIDATES).contains(&self.resultLimit)
            || self.resultLimit > self.lexicalCandidates + self.denseCandidates
            || self.rankConstant > 10000
            || [self.lexicalWeight, self.denseWeight]
                .iter()
                .any(|value| !value.is_finite() || *value < 0.0 || *value > 1000.0)
            || (self.lexicalCandidates > 0 && self.lexicalWeight == 0.0)
            || (self.denseCandidates > 0 && self.denseWeight == 0.0)
        {
            return Err(Fault::new(
                "memory.retrievalPlan",
                "Retrieval candidate, fusion or result settings exceed supported bounds",
            ));
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FusedCandidate {
    pub chunk: MemoryChunkRef,
    pub score: f64,
    pub ranks: BTreeMap<String, u64>,
    pub stageScores: BTreeMap<String, f64>,
}
pub fn fuse(
    plan: &FusionPlan,
    lexical: Vec<IndexCandidate>,
    dense: Vec<IndexCandidate>,
) -> Result<Vec<FusedCandidate>> {
    plan.validate()?;
    if lexical.len() > plan.lexicalCandidates || dense.len() > plan.denseCandidates {
        return Err(Fault::new(
            "memory.candidateLimit",
            "Engine exceeded the requested candidate bound",
        ));
    }
    let mut combined: BTreeMap<String, FusedCandidate> = BTreeMap::new();
    for (stage, weight, mut candidates) in [
        ("lexical", plan.lexicalWeight, lexical),
        ("dense", plan.denseWeight, dense),
    ] {
        if candidates
            .iter()
            .any(|candidate| !candidate.score.is_finite())
        {
            return Err(Fault::new(
                "memory.candidateScore",
                "Non-finite engine candidate score",
            ));
        }
        candidates.sort_by(|left, right| {
            right
                .score
                .total_cmp(&left.score)
                .then_with(|| left.chunk.id.cmp(&right.chunk.id))
        });
        let mut seen = BTreeSet::new();
        for (offset, candidate) in candidates.into_iter().enumerate() {
            if !seen.insert(candidate.chunk.id.clone()) {
                return Err(Fault::new(
                    "memory.candidateIdentity",
                    "Engine returned duplicate chunk identity",
                ));
            }
            let rank = offset as u64 + 1;
            let value = combined
                .entry(candidate.chunk.id.clone())
                .or_insert_with(|| FusedCandidate {
                    chunk: candidate.chunk.clone(),
                    score: 0.0,
                    ranks: BTreeMap::new(),
                    stageScores: BTreeMap::new(),
                });
            if value.chunk != candidate.chunk {
                return Err(Fault::new(
                    "memory.candidateIdentity",
                    "Same chunk identity refers to different evidence",
                ));
            }
            value.score += weight / (plan.rankConstant + rank) as f64;
            value.ranks.insert(stage.into(), rank);
            value.stageScores.insert(stage.into(), candidate.score);
        }
    }
    let mut out: Vec<_> = combined.into_values().collect();
    out.sort_by(|left, right| {
        right
            .score
            .total_cmp(&left.score)
            .then_with(|| left.chunk.id.cmp(&right.chunk.id))
    });
    // The caller retains this full bounded snapshot for optional reranking and
    // stable pagination; result_limit is applied only after those stages.
    Ok(out)
}

#[cfg(test)]
mod Tests {
    use super::*;
    use crate::digest;
    use ArmillaryProtocol::*;
    fn candidate(id: &str, score: f64) -> IndexCandidate {
        IndexCandidate {
            score,
            chunk: MemoryChunkRef {
                id: digest(id.as_bytes()),
                source: MemorySourceRef {
                    space: MemorySpaceIdentity {
                        authority: "h".into(),
                        spaceId: "s".into(),
                    },
                    sourceId: id.into(),
                    revision: 1,
                    epoch: 1,
                    digest: digest(id.as_bytes()),
                },
                range: MemorySourceRange { start: 0, end: 1 },
                parentId: None,
                groupId: None,
                headingPath: vec![],
            },
        }
    }
    fn plan() -> FusionPlan {
        FusionPlan {
            lexicalCandidates: 10,
            denseCandidates: 10,
            resultLimit: 2,
            rankConstant: 60,
            lexicalWeight: 1.0,
            denseWeight: 1.0,
        }
    }
    #[test]
    fn sharedHitsCombineRanksWithoutComparingUnrelatedEngineScales() {
        let result = fuse(
            &plan(),
            vec![candidate("a", 1000.0), candidate("b", 2.0)],
            vec![candidate("b", 0.9), candidate("c", 0.8)],
        )
        .unwrap();
        assert_eq!(result.len(), 3);
        assert_eq!(result[0].chunk.source.sourceId, "b");
        assert_eq!(
            result[0].ranks,
            BTreeMap::from([("lexical".into(), 2), ("dense".into(), 1)])
        );
        assert_eq!(result[0].stageScores["lexical"], 2.0);
        assert!((result[0].score - (1.0 / 62.0 + 1.0 / 61.0)).abs() < 1e-12);
    }
    #[test]
    fn equalScoresAreStableAndIdentityConflictsFailClosed() {
        let first = fuse(
            &plan(),
            vec![candidate("a", 1.0), candidate("b", 1.0)],
            vec![],
        )
        .unwrap();
        let second = fuse(
            &plan(),
            vec![candidate("b", 1.0), candidate("a", 1.0)],
            vec![],
        )
        .unwrap();
        assert_eq!(
            serde_json::to_value(first).unwrap(),
            serde_json::to_value(second).unwrap()
        );
        let original = candidate("a", 1.0);
        let mut altered = original.clone();
        altered.chunk.source.revision = 2;
        assert!(fuse(&plan(), vec![original.clone()], vec![altered]).is_err());
        assert!(fuse(&plan(), vec![original.clone(), original], vec![]).is_err());
        assert!(fuse(&plan(), vec![candidate("a", f64::NAN)], vec![]).is_err());
        let mut invalid = plan();
        invalid.resultLimit = 21;
        assert!(invalid.validate().is_err());
    }
}
