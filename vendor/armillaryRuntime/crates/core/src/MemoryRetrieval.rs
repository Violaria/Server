//! Deterministic candidate fusion, independent of any index's private row IDs.
use crate::{Fault, MemoryIndexContracts::IndexCandidate, Result};
use ArmillaryProtocol::MemoryChunkRef;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FusionPlan {
    pub LexicalCandidates: usize,
    pub DenseCandidates: usize,
    pub ResultLimit: usize,
    pub RankConstant: u64,
    pub LexicalWeight: f64,
    pub DenseWeight: f64,
}
impl FusionPlan {
    pub fn Validate(&self) -> Result<()> {
        if self.LexicalCandidates > crate::Limits::MemoryCandidates
            || self.DenseCandidates > crate::Limits::MemoryCandidates
            || self.LexicalCandidates + self.DenseCandidates == 0
            || !(1..=crate::Limits::MemoryCandidates).contains(&self.ResultLimit)
            || self.ResultLimit > self.LexicalCandidates + self.DenseCandidates
            || self.RankConstant > 10000
            || [self.LexicalWeight, self.DenseWeight]
                .iter()
                .any(|Value| !Value.is_finite() || *Value < 0.0 || *Value > 1000.0)
            || (self.LexicalCandidates > 0 && self.LexicalWeight == 0.0)
            || (self.DenseCandidates > 0 && self.DenseWeight == 0.0)
        {
            return Err(Fault::New(
                "Memory.RetrievalPlan",
                "Retrieval candidate, fusion or result settings exceed supported bounds",
            ));
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FusedCandidate {
    pub Chunk: MemoryChunkRef,
    pub Score: f64,
    pub Ranks: BTreeMap<String, u64>,
    pub StageScores: BTreeMap<String, f64>,
}
pub fn Fuse(
    Plan: &FusionPlan,
    Lexical: Vec<IndexCandidate>,
    Dense: Vec<IndexCandidate>,
) -> Result<Vec<FusedCandidate>> {
    Plan.Validate()?;
    if Lexical.len() > Plan.LexicalCandidates || Dense.len() > Plan.DenseCandidates {
        return Err(Fault::New(
            "Memory.CandidateLimit",
            "Engine exceeded the requested candidate bound",
        ));
    }
    let mut Combined: BTreeMap<String, FusedCandidate> = BTreeMap::new();
    for (Stage, Weight, mut Candidates) in [
        ("Lexical", Plan.LexicalWeight, Lexical),
        ("Dense", Plan.DenseWeight, Dense),
    ] {
        if Candidates
            .iter()
            .any(|Candidate| !Candidate.Score.is_finite())
        {
            return Err(Fault::New(
                "Memory.CandidateScore",
                "Non-finite engine candidate score",
            ));
        }
        Candidates.sort_by(|Left, Right| {
            Right
                .Score
                .total_cmp(&Left.Score)
                .then_with(|| Left.Chunk.Id.cmp(&Right.Chunk.Id))
        });
        let mut Seen = BTreeSet::new();
        for (Offset, Candidate) in Candidates.into_iter().enumerate() {
            if !Seen.insert(Candidate.Chunk.Id.clone()) {
                return Err(Fault::New(
                    "Memory.CandidateIdentity",
                    "Engine returned duplicate chunk identity",
                ));
            }
            let Rank = Offset as u64 + 1;
            let Value = Combined
                .entry(Candidate.Chunk.Id.clone())
                .or_insert_with(|| FusedCandidate {
                    Chunk: Candidate.Chunk.clone(),
                    Score: 0.0,
                    Ranks: BTreeMap::new(),
                    StageScores: BTreeMap::new(),
                });
            if Value.Chunk != Candidate.Chunk {
                return Err(Fault::New(
                    "Memory.CandidateIdentity",
                    "Same chunk identity refers to different evidence",
                ));
            }
            Value.Score += Weight / (Plan.RankConstant + Rank) as f64;
            Value.Ranks.insert(Stage.into(), Rank);
            Value.StageScores.insert(Stage.into(), Candidate.Score);
        }
    }
    let mut Out: Vec<_> = Combined.into_values().collect();
    Out.sort_by(|Left, Right| {
        Right
            .Score
            .total_cmp(&Left.Score)
            .then_with(|| Left.Chunk.Id.cmp(&Right.Chunk.Id))
    });
    // The caller retains this full bounded snapshot for optional reranking and
    // stable pagination; result_limit is applied only after those stages.
    Ok(Out)
}

#[cfg(test)]
mod Tests {
    use super::*;
    use crate::Digest;
    use ArmillaryProtocol::*;
    fn Candidate(Id: &str, Score: f64) -> IndexCandidate {
        IndexCandidate {
            Score,
            Chunk: MemoryChunkRef {
                Id: Digest(Id.as_bytes()),
                Source: MemorySourceRef {
                    Space: MemorySpaceIdentity {
                        Authority: "h".into(),
                        SpaceId: "s".into(),
                    },
                    SourceId: Id.into(),
                    Revision: 1,
                    Epoch: 1,
                    Digest: Digest(Id.as_bytes()),
                },
                Range: MemorySourceRange { Start: 0, End: 1 },
                ParentId: None,
                GroupId: None,
                HeadingPath: vec![],
            },
        }
    }
    fn Plan() -> FusionPlan {
        FusionPlan {
            LexicalCandidates: 10,
            DenseCandidates: 10,
            ResultLimit: 2,
            RankConstant: 60,
            LexicalWeight: 1.0,
            DenseWeight: 1.0,
        }
    }
    #[test]
    fn SharedHitsCombineRanksWithoutComparingUnrelatedEngineScales() {
        let Result = Fuse(
            &Plan(),
            vec![Candidate("a", 1000.0), Candidate("b", 2.0)],
            vec![Candidate("b", 0.9), Candidate("c", 0.8)],
        )
        .unwrap();
        assert_eq!(Result.len(), 3);
        assert_eq!(Result[0].Chunk.Source.SourceId, "b");
        assert_eq!(
            Result[0].Ranks,
            BTreeMap::from([("Lexical".into(), 2), ("Dense".into(), 1)])
        );
        assert_eq!(Result[0].StageScores["lexical"], 2.0);
        assert!((Result[0].Score - (1.0 / 62.0 + 1.0 / 61.0)).abs() < 1e-12);
    }
    #[test]
    fn EqualScoresAreStableAndIdentityConflictsFailClosed() {
        let First = Fuse(
            &Plan(),
            vec![Candidate("a", 1.0), Candidate("b", 1.0)],
            vec![],
        )
        .unwrap();
        let Second = Fuse(
            &Plan(),
            vec![Candidate("b", 1.0), Candidate("a", 1.0)],
            vec![],
        )
        .unwrap();
        assert_eq!(
            serde_json::to_value(First).unwrap(),
            serde_json::to_value(Second).unwrap()
        );
        let Original = Candidate("a", 1.0);
        let mut Altered = Original.clone();
        Altered.Chunk.Source.Revision = 2;
        assert!(Fuse(&Plan(), vec![Original.clone()], vec![Altered]).is_err());
        assert!(Fuse(&Plan(), vec![Original.clone(), Original], vec![]).is_err());
        assert!(Fuse(&Plan(), vec![Candidate("a", f64::NAN)], vec![]).is_err());
        let mut Invalid = Plan();
        Invalid.ResultLimit = 21;
        assert!(Invalid.Validate().is_err());
    }
}
