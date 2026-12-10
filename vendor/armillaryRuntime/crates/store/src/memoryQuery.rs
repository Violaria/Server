use super::*;
use armillaryCore::{memoryIndex::invalid, memoryQuery::*, memoryRetrieval::FusedCandidate};

/// Citation text read back for the candidates of one query.
const CANDIDATE_TEXT_BYTES: usize = 32 * 1024 * 1024;

fn stale() -> Fault {
    Fault::new("memory.queryStale", "Query lease or state has changed")
}
fn view(row: &SqliteRow) -> Result<MemoryQueryView> {
    Ok(MemoryQueryView {
        id: row.get("id"),
        space: MemorySpaceIdentity {
            authority: row.get("authority"),
            spaceId: row.get("spaceId"),
        },
        generationId: row.get("generationId"),
        state: decode(&format!("\"{}\"", row.get::<String, _>("state")))?,
        attempt: row.get::<i64, _>("attempt") as u64,
        leaseEpoch: row.get::<i64, _>("leaseEpoch") as u64,
        errorCode: row.get("errorCode"),
        receipt: row
            .get::<Option<String>, _>("receipt")
            .map(|encoded| decode(&encoded))
            .transpose()?,
    })
}
async fn work(transaction: &mut Transaction<'_, Sqlite>, row: &SqliteRow) -> Result<QueryWork> {
    let id: String = row.get("id");
    let checkpoints: Vec<(String, String)> =
        sqlx::query_as("SELECT stage,body FROM memoryQueryCheckpoints WHERE queryId=?")
            .bind(&id)
            .fetch_all(&mut **transaction)
            .await
            .map_err(database)?;
    Ok(QueryWork {
        view: view(row)?,
        archive: decode(row.get("archive"))?,
        workspaceId: row.get("workspaceId"),
        request: decode(row.get("request"))?,
        generation: decode(row.get("generation"))?,
        reranker: row
            .get::<Option<String>, _>("reranker")
            .map(|encoded| decode(&encoded))
            .transpose()?,
        sourceWatermark: row.get::<i64, _>("sourceWatermark") as u64,
        checkpoints: checkpoints
            .into_iter()
            .map(|(key, value)| Ok((key, decode(&value)?)))
            .collect::<Result<_>>()?,
    })
}
pub(crate) async fn leased(
    transaction: &mut Transaction<'_, Sqlite>,
    lease: &QueryLease,
    now: u64,
) -> Result<QueryWork> {
    let row = sqlx::query("SELECT * FROM memoryQueries WHERE id=? AND state='running' AND leaseEpoch=? AND leaseUntil>?")
        .bind(&lease.id).bind(lease.epoch as i64).bind(now as i64).fetch_optional(&mut **transaction).await.map_err(database)?.ok_or_else(stale)?;
    let work = work(transaction, &row).await?;
    memoryArchive::authorizeCurrent(transaction, &work.archive, &work.workspaceId).await?;
    Ok(work)
}
fn deadline(now: u64, duration: u64) -> Result<i64> {
    if !(crate::limits::MEMORY_LEASE_MIN_MS..=crate::limits::MEMORY_LEASE_MAX_MS)
        .contains(&duration)
        || now > armillaryCore::limits::EXACT_TIMESTAMP_MS
    {
        return Err(invalid("Invalid query lease deadline"));
    }
    Ok((now + duration) as i64)
}
pub(super) async fn authorizedQuery(
    transaction: &mut Transaction<'_, Sqlite>,
    archive: &MemoryArchiveDefinition,
    workspace: &str,
    id: &str,
) -> Result<QueryWork> {
    memoryArchive::authorizeCurrent(transaction, archive, workspace).await?;
    let row = sqlx::query("SELECT * FROM memoryQueries WHERE id=? AND authority=? AND spaceId=?")
        .bind(id)
        .bind(&archive.identity.authority)
        .bind(&archive.identity.spaceId)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?
        .ok_or_else(|| {
            Fault::new(
                "memory.queryMissing",
                "Query does not belong to this archive",
            )
        })?;
    work(transaction, &row).await
}
// A durable accepted gateway response can finish its original checkpoint. An
// unknown send keeps the marker and the existing no-resampling restriction.
async fn clearAcceptedModel(
    transaction: &mut Transaction<'_, Sqlite>,
    row: &SqliteRow,
) -> Result<bool> {
    use armillaryCore::gateway::ledger::capabilityCallId;
    let Some(stage) = row.get::<Option<String>, _>("inFlight") else {
        return Ok(false);
    };
    if !matches!(stage.as_str(), "vector" | "ranked") {
        return Err(invalid("Invalid model stage"));
    }
    let id: String = row.get("id");
    let owner = GatewayCallOwner::SpaceJob(GatewaySpaceJobOwner {
        kind: "spaceJob".into(),
        authority: row.get("authority"),
        spaceId: row.get("spaceId"),
        jobId: id.clone(),
    });
    let call = capabilityCallId(&owner, &format!("query:{id}:{stage}"));
    let accepted: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM gatewayResponses WHERE attemptId=?)")
            .bind(format!("{call}:1"))
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
    if accepted {
        sqlx::query("UPDATE memoryQueries SET inFlight=NULL WHERE id=?")
            .bind(id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
    }
    Ok(accepted)
}
impl Store {
    pub async fn requestMemoryQuery(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
        request: &MemoryRecallRequest,
        reranker: Option<&ResolvedCapability>,
    ) -> Result<MemoryQueryView> {
        validateRequest(request)?;
        validateReranker(request, reranker)?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        memoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await?;
        let hash =
            digest(encode(&json!([archive.identity, workspace, request, reranker]))?.as_bytes());
        if let Some(row) = sqlx::query(
            "SELECT * FROM memoryQueries WHERE authority=? AND spaceId=? AND operationId=?",
        )
        .bind(&archive.identity.authority)
        .bind(&archive.identity.spaceId)
        .bind(&request.operationId)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?
        {
            if row.get::<String, _>("requestHash") != hash {
                return Err(Fault::new(
                    "memory.receiptConflict",
                    "Query operation was used with different arguments",
                ));
            }
            let mut view = view(&row)?;
            memoryEvidence::redactReceipt(&mut transaction, &mut view.receipt).await?;
            return Ok(view);
        }
        let row = sqlx::query("SELECT g.* FROM memoryIndexSpaces s JOIN memoryGenerations g ON g.id=s.published WHERE s.authority=? AND s.spaceId=? AND g.state='ready' AND NOT EXISTS(SELECT 1 FROM memoryIndexRetirements r WHERE r.generationId=g.id)")
            .bind(&archive.identity.authority).bind(&archive.identity.spaceId).fetch_optional(&mut **transaction).await.map_err(database)?
            .ok_or_else(|| Fault::new("memory.indexUnavailable", "No published index generation is available"))?;
        let generation = memoryGeneration::view(&row)?;
        if generation.snapshot.is_none() {
            return Err(invalid("Published generation has no snapshot"));
        }
        if request.plan.denseCandidates > 0
            && generation.target.spec.embedding.is_none()
            && request.plan.vectorFailure == "error"
        {
            return Err(Fault::new(
                "memory.vectorUnavailable",
                "Published generation has no dense index",
            ));
        }
        let active: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM memoryQueries WHERE authority=? AND spaceId=? AND state IN ('pending','running')")
            .bind(&archive.identity.authority).bind(&archive.identity.spaceId).fetch_one(&mut **transaction).await.map_err(database)?;
        if active >= crate::limits::MEMORY_ACTIVE_QUERIES {
            return Err(Fault::new(
                "memory.queryQuota",
                "Archive query queue is full",
            ));
        }
        let watermark: i64 = sqlx::query_scalar("SELECT COALESCE(MAX(sequence),0) FROM memorySourceChanges WHERE authority=? AND spaceId=?")
            .bind(&archive.identity.authority).bind(&archive.identity.spaceId).fetch_one(&mut **transaction).await.map_err(database)?;
        let id = digest(encode(&json!([archive.identity, request.operationId]))?.as_bytes());
        sqlx::query("INSERT INTO memoryQueries(id,authority,spaceId,workspaceId,archive,request,operationId,requestHash,generationId,generation,reranker,sourceWatermark,state) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'pending')")
            .bind(&id).bind(&archive.identity.authority).bind(&archive.identity.spaceId).bind(workspace).bind(encode(archive)?).bind(encode(request)?)
            .bind(&request.operationId).bind(hash).bind(&generation.target.generation).bind(encode(&generation)?).bind(reranker.map(encode).transpose()?).bind(watermark)
            .execute(&mut **transaction).await.map_err(database)?;
        let row = sqlx::query("SELECT * FROM memoryQueries WHERE id=?")
            .bind(&id)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        let result = view(&row)?;
        transaction.commit().await.map_err(database)?;
        Ok(result)
    }
    pub async fn claimMemoryQuery(&self, now: u64, duration: u64) -> Result<Option<QueryLease>> {
        let until = deadline(now, duration)?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let expired = sqlx::query("SELECT * FROM memoryQueries WHERE state='running' AND leaseUntil<=? AND inFlight IS NOT NULL ORDER BY rowid LIMIT 128")
            .bind(now as i64).fetch_all(&mut **transaction).await.map_err(database)?;
        for row in &expired {
            clearAcceptedModel(&mut transaction, row).await?;
        }
        // A crashed model invocation is not an invitation to resample. Persist
        // uncertainty even if the original caller has disconnected.
        sqlx::query("UPDATE memoryQueries SET state='failed',errorCode=CASE WHEN inFlight IS NOT NULL THEN 'memory.queryUncertain' ELSE 'memory.queryAttempts' END,leaseUntil=0 WHERE state='running' AND leaseUntil<=? AND (inFlight IS NOT NULL OR attempt>=5)")
            .bind(now as i64).execute(&mut **transaction).await.map_err(database)?;
        let row=sqlx::query("SELECT id,leaseEpoch FROM memoryQueries WHERE (state='pending' OR (state='running' AND leaseUntil<=?)) AND attempt<5 ORDER BY rowid LIMIT 1")
            .bind(now as i64).fetch_optional(&mut **transaction).await.map_err(database)?;
        let result = if let Some(row) = row {
            let id: String = row.get("id");
            let epoch = row.get::<i64, _>("leaseEpoch") + 1;
            sqlx::query("UPDATE memoryQueries SET state='running',attempt=attempt+1,leaseEpoch=?,leaseUntil=?,errorCode=NULL WHERE id=?")
                .bind(epoch).bind(until).bind(&id).execute(&mut **transaction).await.map_err(database)?;
            Some(QueryLease {
                id,
                epoch: epoch as u64,
            })
        } else {
            None
        };
        transaction.commit().await.map_err(database)?;
        Ok(result)
    }
    pub async fn renewMemoryQuery(
        &self,
        lease: &QueryLease,
        now: u64,
        duration: u64,
    ) -> Result<QueryWork> {
        let until = deadline(now, duration)?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let result = leased(&mut transaction, lease, now).await?;
        sqlx::query("UPDATE memoryQueries SET leaseUntil=? WHERE id=?")
            .bind(until)
            .bind(&lease.id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(result)
    }
    pub async fn beginMemoryQueryModel(
        &self,
        lease: &QueryLease,
        now: u64,
        stage: &str,
    ) -> Result<()> {
        if !matches!(stage, "vector" | "ranked") {
            return Err(invalid("Invalid query model stage"));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let work = leased(&mut transaction, lease, now).await?;
        if work.checkpoints.contains_key(stage) {
            return Err(stale());
        }
        let affected =
            sqlx::query("UPDATE memoryQueries SET inFlight=? WHERE id=? AND inFlight IS NULL")
                .bind(stage)
                .bind(&lease.id)
                .execute(&mut **transaction)
                .await
                .map_err(database)?
                .rows_affected();
        if affected != 1 {
            return Err(uncertain());
        }
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    pub async fn checkpointMemoryQuery<T: serde::Serialize>(
        &self,
        lease: &QueryLease,
        now: u64,
        stage: &str,
        value: &T,
    ) -> Result<()> {
        if !matches!(stage, "vector" | "candidates" | "ranked") {
            return Err(invalid("Invalid query checkpoint"));
        }
        let body = encode(value)?;
        if body.len() > crate::limits::QUERY_CHECKPOINT_BYTES {
            return Err(invalid(format!(
                "Query checkpoint exceeds {}",
                armillaryCore::limits::byteSize(crate::limits::QUERY_CHECKPOINT_BYTES)
            )));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        leased(&mut transaction, lease, now).await?;
        let previous: Option<String> = sqlx::query_scalar(
            "SELECT body FROM memoryQueryCheckpoints WHERE queryId=? AND stage=?",
        )
        .bind(&lease.id)
        .bind(stage)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?;
        if let Some(previous) = previous {
            if previous != body {
                return Err(Fault::new(
                    "memory.queryResampled",
                    "A query checkpoint cannot be replaced",
                ));
            }
        } else {
            sqlx::query("INSERT INTO memoryQueryCheckpoints(queryId,stage,body) VALUES(?,?,?)")
                .bind(&lease.id)
                .bind(stage)
                .bind(body)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
        }
        sqlx::query("UPDATE memoryQueries SET inFlight=NULL WHERE id=? AND inFlight=?")
            .bind(&lease.id)
            .bind(stage)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    /// Validate derived candidates against authoritative source heads and frozen
    /// generation rows. Returned text is read from originals, never the index.
    pub async fn memoryQueryCandidates(
        &self,
        lease: &QueryLease,
        now: u64,
        candidates: &[FusedCandidate],
    ) -> Result<Vec<(FusedCandidate, MemoryEvidenceSnippet)>> {
        if candidates.len() > 2000 {
            return Err(invalid("Too many query candidates"));
        }
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let work = leased(&mut transaction, lease, now).await?;
        let mut out = Vec::new();
        let mut seen = std::collections::BTreeSet::new();
        let mut bytes = 0;
        for candidate in candidates {
            if !seen.insert(&candidate.chunk.id) || !candidate.score.is_finite() {
                return Err(invalid("Invalid candidate identity or score"));
            }
            if let Some(row) =
                memoryEvidence::candidateRow(&mut transaction, &work, &candidate.chunk).await?
                && let Some(snippet) = memoryEvidence::readCitation(
                    &mut transaction,
                    &work.archive,
                    &citation(&row.chunk),
                    16384,
                )
                .await?
            {
                bytes += snippet.content.len();
                if bytes > CANDIDATE_TEXT_BYTES {
                    return Err(invalid(format!(
                        "Candidate text exceeds {}",
                        armillaryCore::limits::byteSize(CANDIDATE_TEXT_BYTES)
                    )));
                }
                out.push((candidate.clone(), snippet));
            }
        }
        Ok(out)
    }
    pub async fn publishMemoryQuery(&self, lease: &QueryLease, now: u64) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let work = leased(&mut transaction, lease, now).await?;
        let ranking: QueryRanking = work
            .checkpoint("ranked")?
            .ok_or_else(|| invalid("Ranking is not checkpointed"))?;
        if ranking.candidates.len() > 2000 {
            return Err(invalid("Ranking candidate limit exceeded"));
        }
        let mut matches = Vec::new();
        let mut discarded = ranking.discarded;
        let mut available = 0;
        for candidate in &ranking.candidates {
            if memoryEvidence::candidateRow(&mut transaction, &work, &candidate.chunk)
                .await?
                .is_none()
            {
                discarded += 1;
                continue;
            }
            available += 1;
            if matches.len() < work.request.plan.resultLimit as usize {
                matches.push(MemoryEvidenceMatch {
                    citation: citation(&candidate.chunk),
                    score: candidate.score,
                    ranks: candidate.ranks.clone(),
                    stageScores: Some(candidate.stageScores.clone()),
                });
            }
        }
        let receipt = MemoryQueryReceipt {
            id: lease.id.clone(),
            space: work.archive.identity.clone(),
            generationId: work.view.generationId,
            queryDigest: digest(encode(&work.request)?.as_bytes()),
            sourceWatermark: work.sourceWatermark,
            indexWatermark: work.generation.watermark,
            stages: ranking.stages,
            matches,
            truncated: ranking.truncated || available > work.request.plan.resultLimit as usize,
            indexVersion: work.generation.snapshot.map(|snapshot| snapshot.version),
            rerank: work.request.plan.rerank.clone(),
            discardedCandidates: Some(discarded),
        };
        validate("MemoryQueryReceipt", &json!(receipt)).map_err(invalid)?;
        let changed=sqlx::query("UPDATE memoryQueries SET state='ready',receipt=?,leaseUntil=0 WHERE id=? AND inFlight IS NULL").bind(encode(&receipt)?).bind(&lease.id).execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if changed != 1 {
            return Err(uncertain());
        }
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    pub async fn memoryQuery(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
        id: &str,
    ) -> Result<MemoryQueryView> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let mut work = authorizedQuery(&mut transaction, archive, workspace, id).await?;
        memoryEvidence::redactReceipt(&mut transaction, &mut work.view.receipt).await?;
        Ok(work.view)
    }
    pub async fn failMemoryQuery(&self, lease: &QueryLease, code: &str) -> Result<()> {
        if code.is_empty()
            || code.len() > 128
            || !code
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
        {
            return Err(invalid("Invalid query error code"));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let row = sqlx::query(
            "SELECT * FROM memoryQueries WHERE id=? AND state='running' AND leaseEpoch=?",
        )
        .bind(&lease.id)
        .bind(lease.epoch as i64)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?;
        if let Some(row) = &row {
            clearAcceptedModel(&mut transaction, row).await?;
        }
        sqlx::query("UPDATE memoryQueries SET state='failed',errorCode=CASE WHEN inFlight IS NOT NULL THEN 'memory.queryUncertain' ELSE ? END,leaseUntil=0 WHERE id=? AND state='running' AND leaseEpoch=?")
            .bind(code).bind(&lease.id).bind(lease.epoch as i64).execute(&mut **transaction).await.map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    pub async fn mutateMemoryQuery(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
        id: &str,
        epoch: u64,
        retry: bool,
    ) -> Result<MemoryQueryView> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let work = authorizedQuery(&mut transaction, archive, workspace, id).await?;
        if work.view.leaseEpoch != epoch {
            return Err(stale());
        }
        if retry
            && matches!(
                work.view.errorCode.as_deref(),
                Some("memory.queryUncertain" | "memory.indexRestore" | "memory.indexCorrupt")
            )
        {
            return Err(uncertain());
        }
        let sql = if retry {
            "UPDATE memoryQueries SET state='pending',attempt=0,leaseEpoch=leaseEpoch+1,leaseUntil=0,errorCode=NULL WHERE id=? AND state='failed' AND inFlight IS NULL"
        } else {
            "UPDATE memoryQueries SET state='cancelled',leaseEpoch=leaseEpoch+1,leaseUntil=0 WHERE id=? AND state IN ('pending','running','failed')"
        };
        if sqlx::query(sql)
            .bind(id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?
            .rows_affected()
            != 1
        {
            return Err(stale());
        }
        let row = sqlx::query("SELECT * FROM memoryQueries WHERE id=?")
            .bind(id)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        let result = view(&row)?;
        transaction.commit().await.map_err(database)?;
        Ok(result)
    }
}
