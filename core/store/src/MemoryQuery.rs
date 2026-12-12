use super::*;
use ArmillaryServerPorts::{
    MemoryIndexContracts::Invalid, MemoryQuery::*, MemoryRetrieval::FusedCandidate,
};

/// Citation text read back for the candidates of one query.
const CandidateTextBytes: usize = 32 * 1024 * 1024;

fn Stale() -> Fault {
    Fault::New("Memory.QueryStale", "Query lease or state has changed")
}
fn View(Row: &SqliteRow) -> Result<MemoryQueryView> {
    Ok(MemoryQueryView {
        Id: Row.get("Id"),
        Space: MemorySpaceIdentity {
            Authority: Row.get("Authority"),
            SpaceId: Row.get("SpaceId"),
        },
        GenerationId: Row.get("GenerationId"),
        State: Decode(&format!("\"{}\"", Row.get::<String, _>("State")))?,
        Attempt: Row.get::<i64, _>("Attempt") as u64,
        LeaseEpoch: Row.get::<i64, _>("LeaseEpoch") as u64,
        ErrorCode: Row.get("ErrorCode"),
        Receipt: Row
            .get::<Option<String>, _>("Receipt")
            .map(|Encoded| Decode(&Encoded))
            .transpose()?,
    })
}
async fn Work(Transaction: &mut Transaction<'_, Sqlite>, Row: &SqliteRow) -> Result<QueryWork> {
    let Id: String = Row.get("Id");
    let Checkpoints: Vec<(String, String)> =
        sqlx::query_as("SELECT Stage,Body FROM MemoryQueryCheckpoints WHERE QueryId=?")
            .bind(&Id)
            .fetch_all(&mut **Transaction)
            .await
            .map_err(Database)?;
    Ok(QueryWork {
        View: View(Row)?,
        Archive: Decode(Row.get("Archive"))?,
        WorkspaceId: Row.get("WorkspaceId"),
        Request: Decode(Row.get("Request"))?,
        Generation: Decode(Row.get("Generation"))?,
        Reranker: Row
            .get::<Option<String>, _>("Reranker")
            .map(|Encoded| Decode(&Encoded))
            .transpose()?,
        SourceWatermark: Row.get::<i64, _>("SourceWatermark") as u64,
        Checkpoints: Checkpoints
            .into_iter()
            .map(|(Key, Value)| Ok((Key, Decode(&Value)?)))
            .collect::<Result<_>>()?,
    })
}
pub(crate) async fn Leased(
    Transaction: &mut Transaction<'_, Sqlite>,
    Lease: &QueryLease,
    Now: u64,
) -> Result<QueryWork> {
    let Row = sqlx::query("SELECT * FROM MemoryQueries WHERE Id=? AND State='Running' AND LeaseEpoch=? AND LeaseUntil>?")
        .bind(&Lease.Id).bind(Lease.Epoch as i64).bind(Now as i64).fetch_optional(&mut **Transaction).await.map_err(Database)?.ok_or_else(Stale)?;
    let Work = Work(Transaction, &Row).await?;
    MemoryArchive::AuthorizeCurrent(Transaction, &Work.Archive, &Work.WorkspaceId).await?;
    Ok(Work)
}
fn Deadline(Now: u64, Duration: u64) -> Result<i64> {
    if !(crate::Limits::MemoryLeaseMinMs..=crate::Limits::MemoryLeaseMaxMs).contains(&Duration)
        || Now > ArmillaryServerPorts::Limits::ExactTimestampMs
    {
        return Err(Invalid("Invalid query lease deadline"));
    }
    Ok((Now + Duration) as i64)
}
pub(super) async fn AuthorizedQuery(
    Transaction: &mut Transaction<'_, Sqlite>,
    Archive: &MemoryArchiveDefinition,
    Workspace: &str,
    Id: &str,
) -> Result<QueryWork> {
    MemoryArchive::AuthorizeCurrent(Transaction, Archive, Workspace).await?;
    let Row = sqlx::query("SELECT * FROM MemoryQueries WHERE Id=? AND Authority=? AND SpaceId=?")
        .bind(Id)
        .bind(&Archive.Identity.Authority)
        .bind(&Archive.Identity.SpaceId)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?
        .ok_or_else(|| {
            Fault::New(
                "Memory.QueryMissing",
                "Query does not belong to this archive",
            )
        })?;
    Work(Transaction, &Row).await
}
// A durable accepted gateway response can finish its original checkpoint. An
// unknown send keeps the marker and the existing no-resampling restriction.
async fn ClearAcceptedModel(
    Transaction: &mut Transaction<'_, Sqlite>,
    Row: &SqliteRow,
) -> Result<bool> {
    use ArmillaryServerPorts::Gateway::Ledger::CapabilityCallId;
    let Some(Stage) = Row.get::<Option<String>, _>("InFlight") else {
        return Ok(false);
    };
    if !matches!(Stage.as_str(), "Vector" | "Ranked") {
        return Err(Invalid("Invalid model stage"));
    }
    let Id: String = Row.get("Id");
    let Owner = GatewayCallOwner::SpaceJob(GatewaySpaceJobOwner {
        Kind: "SpaceJob".into(),
        Authority: Row.get("Authority"),
        SpaceId: Row.get("SpaceId"),
        JobId: Id.clone(),
    });
    // The Host names the call's operation with the lowercase stage.
    let Call = CapabilityCallId(
        &Owner,
        &format!("query:{Id}:{}", Stage.to_ascii_lowercase()),
    );
    let Accepted: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM GatewayResponses WHERE AttemptId=?)")
            .bind(format!("{Call}:1"))
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
    if Accepted {
        sqlx::query("UPDATE MemoryQueries SET InFlight=NULL WHERE Id=?")
            .bind(Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
    }
    Ok(Accepted)
}
impl Store {
    pub async fn RequestMemoryQuery(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        Request: &MemoryRecallRequest,
        Reranker: Option<&ResolvedCapability>,
    ) -> Result<MemoryQueryView> {
        ValidateRequest(Request)?;
        ValidateReranker(Request, Reranker)?;
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        MemoryArchive::AuthorizeCurrent(&mut Transaction, Archive, Workspace).await?;
        let Hash =
            Digest(Encode(&json!([Archive.Identity, Workspace, Request, Reranker]))?.as_bytes());
        if let Some(Row) = sqlx::query(
            "SELECT * FROM MemoryQueries WHERE Authority=? AND SpaceId=? AND OperationId=?",
        )
        .bind(&Archive.Identity.Authority)
        .bind(&Archive.Identity.SpaceId)
        .bind(&Request.OperationId)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?
        {
            if Row.get::<String, _>("RequestHash") != Hash {
                return Err(Fault::New(
                    "Memory.ReceiptConflict",
                    "Query operation was used with different arguments",
                ));
            }
            let mut View = View(&Row)?;
            MemoryEvidence::RedactReceipt(&mut Transaction, &mut View.Receipt).await?;
            return Ok(View);
        }
        let Row = sqlx::query("SELECT g.* FROM MemoryIndexSpaces s JOIN MemoryGenerations g ON g.Id=s.Published WHERE s.Authority=? AND s.SpaceId=? AND g.State='Ready' AND NOT EXISTS(SELECT 1 FROM MemoryIndexRetirements r WHERE r.GenerationId=g.Id)")
            .bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).fetch_optional(&mut **Transaction).await.map_err(Database)?
            .ok_or_else(|| Fault::New("Memory.IndexUnavailable", "No published index generation is available"))?;
        let Generation = MemoryGeneration::View(&Row)?;
        if Generation.Snapshot.is_none() {
            return Err(Invalid("Published generation has no snapshot"));
        }
        if Request.Plan.DenseCandidates > 0
            && Generation.Target.Spec.Embedding.is_none()
            && Request.Plan.VectorFailure == "Error"
        {
            return Err(Fault::New(
                "Memory.VectorUnavailable",
                "Published generation has no dense index",
            ));
        }
        let Active: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM MemoryQueries WHERE Authority=? AND SpaceId=? AND State IN ('Pending','Running')")
            .bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).fetch_one(&mut **Transaction).await.map_err(Database)?;
        if Active >= crate::Limits::MemoryActiveQueries {
            return Err(Fault::New(
                "Memory.QueryQuota",
                "Archive query queue is full",
            ));
        }
        let Watermark: i64 = sqlx::query_scalar("SELECT COALESCE(MAX(Sequence),0) FROM MemorySourceChanges WHERE Authority=? AND SpaceId=?")
            .bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).fetch_one(&mut **Transaction).await.map_err(Database)?;
        let Id = Digest(Encode(&json!([Archive.Identity, Request.OperationId]))?.as_bytes());
        sqlx::query("INSERT INTO MemoryQueries(Id,Authority,SpaceId,WorkspaceId,Archive,Request,OperationId,RequestHash,GenerationId,Generation,Reranker,SourceWatermark,State) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'Pending')")
            .bind(&Id).bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).bind(Workspace).bind(Encode(Archive)?).bind(Encode(Request)?)
            .bind(&Request.OperationId).bind(Hash).bind(&Generation.Target.Generation).bind(Encode(&Generation)?).bind(Reranker.map(Encode).transpose()?).bind(Watermark)
            .execute(&mut **Transaction).await.map_err(Database)?;
        let Row = sqlx::query("SELECT * FROM MemoryQueries WHERE Id=?")
            .bind(&Id)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        let Result = View(&Row)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Result)
    }
    pub async fn ClaimMemoryQuery(&self, Now: u64, Duration: u64) -> Result<Option<QueryLease>> {
        let Until = Deadline(Now, Duration)?;
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Expired = sqlx::query("SELECT * FROM MemoryQueries WHERE State='Running' AND LeaseUntil<=? AND InFlight IS NOT NULL ORDER BY rowid LIMIT 128")
            .bind(Now as i64).fetch_all(&mut **Transaction).await.map_err(Database)?;
        for Row in &Expired {
            ClearAcceptedModel(&mut Transaction, Row).await?;
        }
        // A crashed model invocation is not an invitation to resample. Persist
        // uncertainty even if the original caller has disconnected.
        sqlx::query("UPDATE MemoryQueries SET State='Failed',ErrorCode=CASE WHEN InFlight IS NOT NULL THEN 'Memory.QueryUncertain' ELSE 'Memory.QueryAttempts' END,LeaseUntil=0 WHERE State='Running' AND LeaseUntil<=? AND (InFlight IS NOT NULL OR Attempt>=5)")
            .bind(Now as i64).execute(&mut **Transaction).await.map_err(Database)?;
        let Row=sqlx::query("SELECT Id,LeaseEpoch FROM MemoryQueries WHERE (State='Pending' OR (State='Running' AND LeaseUntil<=?)) AND Attempt<5 ORDER BY rowid LIMIT 1")
            .bind(Now as i64).fetch_optional(&mut **Transaction).await.map_err(Database)?;
        let Result = if let Some(Row) = Row {
            let Id: String = Row.get("Id");
            let Epoch = Row.get::<i64, _>("LeaseEpoch") + 1;
            sqlx::query("UPDATE MemoryQueries SET State='Running',Attempt=Attempt+1,LeaseEpoch=?,LeaseUntil=?,ErrorCode=NULL WHERE Id=?")
                .bind(Epoch).bind(Until).bind(&Id).execute(&mut **Transaction).await.map_err(Database)?;
            Some(QueryLease {
                Id,
                Epoch: Epoch as u64,
            })
        } else {
            None
        };
        Transaction.Commit().await.map_err(Database)?;
        Ok(Result)
    }
    pub async fn RenewMemoryQuery(
        &self,
        Lease: &QueryLease,
        Now: u64,
        Duration: u64,
    ) -> Result<QueryWork> {
        let Until = Deadline(Now, Duration)?;
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Result = Leased(&mut Transaction, Lease, Now).await?;
        sqlx::query("UPDATE MemoryQueries SET LeaseUntil=? WHERE Id=?")
            .bind(Until)
            .bind(&Lease.Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Result)
    }
    pub async fn BeginMemoryQueryModel(
        &self,
        Lease: &QueryLease,
        Now: u64,
        Stage: &str,
    ) -> Result<()> {
        if !matches!(Stage, "Vector" | "Ranked") {
            return Err(Invalid("Invalid query model stage"));
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Work = Leased(&mut Transaction, Lease, Now).await?;
        if Work.Checkpoints.contains_key(Stage) {
            return Err(Stale());
        }
        let Affected =
            sqlx::query("UPDATE MemoryQueries SET InFlight=? WHERE Id=? AND InFlight IS NULL")
                .bind(Stage)
                .bind(&Lease.Id)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?
                .rows_affected();
        if Affected != 1 {
            return Err(Uncertain());
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    pub async fn CheckpointMemoryQuery<T: serde::Serialize>(
        &self,
        Lease: &QueryLease,
        Now: u64,
        Stage: &str,
        Value: &T,
    ) -> Result<()> {
        if !matches!(Stage, "Vector" | "Candidates" | "Ranked") {
            return Err(Invalid("Invalid query checkpoint"));
        }
        let Body = Encode(Value)?;
        if Body.len() > crate::Limits::QueryCheckpointBytes {
            return Err(Invalid(format!(
                "Query checkpoint exceeds {}",
                ArmillaryServerPorts::Limits::ByteSize(crate::Limits::QueryCheckpointBytes)
            )));
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        Leased(&mut Transaction, Lease, Now).await?;
        let Previous: Option<String> = sqlx::query_scalar(
            "SELECT Body FROM MemoryQueryCheckpoints WHERE QueryId=? AND Stage=?",
        )
        .bind(&Lease.Id)
        .bind(Stage)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?;
        if let Some(Previous) = Previous {
            if Previous != Body {
                return Err(Fault::New(
                    "Memory.QueryResampled",
                    "A query checkpoint cannot be replaced",
                ));
            }
        } else {
            sqlx::query("INSERT INTO MemoryQueryCheckpoints(QueryId,Stage,Body) VALUES(?,?,?)")
                .bind(&Lease.Id)
                .bind(Stage)
                .bind(Body)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
        }
        sqlx::query("UPDATE MemoryQueries SET InFlight=NULL WHERE Id=? AND InFlight=?")
            .bind(&Lease.Id)
            .bind(Stage)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    /// Validate derived candidates against authoritative source heads and frozen
    /// generation rows. Returned text is read from originals, never the index.
    pub async fn MemoryQueryCandidates(
        &self,
        Lease: &QueryLease,
        Now: u64,
        Candidates: &[FusedCandidate],
    ) -> Result<Vec<(FusedCandidate, MemoryEvidenceSnippet)>> {
        if Candidates.len() > 2000 {
            return Err(Invalid("Too many query candidates"));
        }
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Work = Leased(&mut Transaction, Lease, Now).await?;
        let mut Out = Vec::new();
        let mut Seen = std::collections::BTreeSet::new();
        let mut Bytes = 0;
        for Candidate in Candidates {
            if !Seen.insert(&Candidate.Chunk.Id) || !Candidate.Score.is_finite() {
                return Err(Invalid("Invalid candidate identity or score"));
            }
            if let Some(Row) =
                MemoryEvidence::CandidateRow(&mut Transaction, &Work, &Candidate.Chunk).await?
                && let Some(Snippet) = MemoryEvidence::ReadCitation(
                    &mut Transaction,
                    &Work.Archive,
                    &Citation(&Row.Chunk),
                    16384,
                )
                .await?
            {
                Bytes += Snippet.Content.len();
                if Bytes > CandidateTextBytes {
                    return Err(Invalid(format!(
                        "Candidate text exceeds {}",
                        ArmillaryServerPorts::Limits::ByteSize(CandidateTextBytes)
                    )));
                }
                Out.push((Candidate.clone(), Snippet));
            }
        }
        Ok(Out)
    }
    pub async fn PublishMemoryQuery(&self, Lease: &QueryLease, Now: u64) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Work = Leased(&mut Transaction, Lease, Now).await?;
        let Ranking: QueryRanking = Work
            .Checkpoint("Ranked")?
            .ok_or_else(|| Invalid("Ranking is not checkpointed"))?;
        if Ranking.Candidates.len() > 2000 {
            return Err(Invalid("Ranking candidate limit exceeded"));
        }
        let mut Matches = Vec::new();
        let mut Discarded = Ranking.Discarded;
        let mut Available = 0;
        for Candidate in &Ranking.Candidates {
            if MemoryEvidence::CandidateRow(&mut Transaction, &Work, &Candidate.Chunk)
                .await?
                .is_none()
            {
                Discarded += 1;
                continue;
            }
            Available += 1;
            if Matches.len() < Work.Request.Plan.ResultLimit as usize {
                Matches.push(MemoryEvidenceMatch {
                    Citation: Citation(&Candidate.Chunk),
                    Score: Candidate.Score,
                    Ranks: Candidate.Ranks.clone(),
                    StageScores: Some(Candidate.StageScores.clone()),
                });
            }
        }
        let Receipt = MemoryQueryReceipt {
            Id: Lease.Id.clone(),
            Space: Work.Archive.Identity.clone(),
            GenerationId: Work.View.GenerationId,
            QueryDigest: Digest(Encode(&Work.Request)?.as_bytes()),
            SourceWatermark: Work.SourceWatermark,
            IndexWatermark: Work.Generation.Watermark,
            Stages: Ranking.Stages,
            Matches,
            Truncated: Ranking.Truncated || Available > Work.Request.Plan.ResultLimit as usize,
            IndexVersion: Work.Generation.Snapshot.map(|Snapshot| Snapshot.Version),
            Rerank: Work.Reranker.as_ref().map(|Reranker| VersionRef {
                Id: Reranker.Binding.Id.clone(),
                Revision: Reranker.Binding.Revision,
            }),
            DiscardedCandidates: Some(Discarded),
        };
        ValidateDocument("MemoryQueryReceipt", &json!(Receipt)).map_err(Invalid)?;
        let Changed=sqlx::query("UPDATE MemoryQueries SET State='Ready',Receipt=?,LeaseUntil=0 WHERE Id=? AND InFlight IS NULL").bind(Encode(&Receipt)?).bind(&Lease.Id).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
        if Changed != 1 {
            return Err(Uncertain());
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    pub async fn MemoryQuery(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        Id: &str,
    ) -> Result<MemoryQueryView> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let mut Work = AuthorizedQuery(&mut Transaction, Archive, Workspace, Id).await?;
        MemoryEvidence::RedactReceipt(&mut Transaction, &mut Work.View.Receipt).await?;
        Ok(Work.View)
    }
    pub async fn FailMemoryQuery(&self, Lease: &QueryLease, Code: &str) -> Result<()> {
        if Code.is_empty()
            || Code.len() > 128
            || !Code
                .bytes()
                .all(|Byte| Byte.is_ascii_alphanumeric() || b"._-".contains(&Byte))
        {
            return Err(Invalid("Invalid query error code"));
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Row = sqlx::query(
            "SELECT * FROM MemoryQueries WHERE Id=? AND State='Running' AND LeaseEpoch=?",
        )
        .bind(&Lease.Id)
        .bind(Lease.Epoch as i64)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?;
        if let Some(Row) = &Row {
            ClearAcceptedModel(&mut Transaction, Row).await?;
        }
        sqlx::query("UPDATE MemoryQueries SET State='Failed',ErrorCode=CASE WHEN InFlight IS NOT NULL THEN 'Memory.QueryUncertain' ELSE ? END,LeaseUntil=0 WHERE Id=? AND State='Running' AND LeaseEpoch=?")
            .bind(Code).bind(&Lease.Id).bind(Lease.Epoch as i64).execute(&mut **Transaction).await.map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    pub async fn MutateMemoryQuery(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        Id: &str,
        Epoch: u64,
        Retry: bool,
    ) -> Result<MemoryQueryView> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Work = AuthorizedQuery(&mut Transaction, Archive, Workspace, Id).await?;
        if Work.View.LeaseEpoch != Epoch {
            return Err(Stale());
        }
        if Retry
            && matches!(
                Work.View.ErrorCode.as_deref(),
                Some("Memory.QueryUncertain" | "Memory.IndexRestore" | "Memory.IndexCorrupt")
            )
        {
            return Err(Uncertain());
        }
        let Sql = if Retry {
            "UPDATE MemoryQueries SET State='Pending',Attempt=0,LeaseEpoch=LeaseEpoch+1,LeaseUntil=0,ErrorCode=NULL WHERE Id=? AND State='Failed' AND InFlight IS NULL"
        } else {
            "UPDATE MemoryQueries SET State='Cancelled',LeaseEpoch=LeaseEpoch+1,LeaseUntil=0 WHERE Id=? AND State IN ('Pending','Running','Failed')"
        };
        if sqlx::query(Sql)
            .bind(Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?
            .rows_affected()
            != 1
        {
            return Err(Stale());
        }
        let Row = sqlx::query("SELECT * FROM MemoryQueries WHERE Id=?")
            .bind(Id)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        let Result = View(&Row)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Result)
    }
}
