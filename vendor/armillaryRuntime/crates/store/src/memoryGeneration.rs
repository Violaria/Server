use super::*;
use armillaryCore::{memoryChunks::SourceChunker, memoryGeneration::*, memoryIndex::*};
use std::collections::BTreeSet;

fn stale() -> Fault {
    Fault::new(
        "memory.indexStale",
        "Index lease, source epoch or desired generation has changed",
    )
}
pub(super) fn view(row: &SqliteRow) -> Result<GenerationBuild> {
    Ok(GenerationBuild {
        target: decode(row.get("target"))?,
        archive: decode(row.get("archive"))?,
        workspaceId: row.get("workspaceId"),
        embedding: row
            .get::<Option<String>, _>("embedding")
            .map(|value| decode(&value))
            .transpose()?,
        watermark: row.get::<i64, _>("watermark") as u64,
        state: row.get("state"),
        attempt: row.get::<i64, _>("attempt") as u64,
        leaseEpoch: row.get::<i64, _>("leaseEpoch") as u64,
        errorCode: row.get("errorCode"),
        snapshot: row
            .get::<Option<String>, _>("snapshot")
            .map(|value| decode(&value))
            .transpose()?,
    })
}
pub(crate) async fn leased(
    transaction: &mut Transaction<'_, Sqlite>,
    lease: &GenerationLease,
    now: u64,
) -> Result<GenerationBuild> {
    let row = sqlx::query("SELECT g.* FROM memoryGenerations g JOIN memoryIndexSpaces s ON s.desired=g.id WHERE g.id=? AND g.state='running' AND g.leaseEpoch=? AND g.leaseUntil>?")
        .bind(&lease.id).bind(lease.epoch as i64).bind(now as i64).fetch_optional(&mut **transaction).await.map_err(database)?.ok_or_else(stale)?;
    let build = view(&row)?;
    memoryArchive::authorizeCurrent(transaction, &build.archive, &build.workspaceId).await?;
    let invalid: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM memoryGenerationSources s LEFT JOIN memorySourceHeads h ON h.authority=? AND h.spaceId=? AND h.sourceId=s.sourceId WHERE s.generationId=? AND (h.sourceId IS NULL OR h.deleted=1 OR h.epoch<>json_extract(s.source,'$.epoch')))")
        .bind(&build.target.space.authority).bind(&build.target.space.spaceId).bind(&lease.id).fetch_one(&mut **transaction).await.map_err(database)?;
    if invalid {
        return Err(stale());
    }
    let transferred: Vec<String> = sqlx::query_scalar("SELECT s.source FROM memoryGenerationSources s JOIN memoryFederationSources m ON m.authority=? AND m.spaceId=? AND m.sourceId=s.sourceId WHERE s.generationId=?")
        .bind(&build.target.space.authority).bind(&build.target.space.spaceId).bind(&lease.id).fetch_all(&mut **transaction).await.map_err(database)?;
    for body in transferred {
        if !memoryFederation::sourceUsable(transaction, &decode(&body)?).await? {
            return Err(Fault::new(
                "memory.disconnected",
                "A transferred generation source is no longer authorized",
            ));
        }
    }
    Ok(build)
}
fn deadline(now: u64, duration: u64) -> Result<i64> {
    if !(crate::limits::MEMORY_LEASE_MIN_MS..=crate::limits::MEMORY_LEASE_MAX_MS)
        .contains(&duration)
        || now > armillaryCore::limits::EXACT_TIMESTAMP_MS
    {
        return Err(invalid("Invalid index lease deadline"));
    }
    Ok((now + duration) as i64)
}

/// What a generation is built from.
struct GenerationRequest<'a> {
    archive: &'a MemoryArchiveDefinition,
    workspace: &'a str,
    operation: &'a str,
    spec: &'a IndexSpec,
    embedding: Option<&'a ResolvedCapability>,
}
/// Who asks for a generation.
#[derive(Clone, Copy)]
enum Admission<'a> {
    /// An operator: it begins a stored index of its own.
    Explicit,
    /// The Host, after the generation it expects to be the current one.
    Follow { desired: Option<&'a str> },
}

impl Store {
    pub(crate) async fn restoreMemoryIndexes(&self) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        sqlx::query("UPDATE memoryGenerations SET state='pending',attempt=0,leaseEpoch=leaseEpoch+1,leaseUntil=0,snapshot=NULL,errorCode='memory.indexRestore' WHERE id IN (SELECT desired FROM memoryIndexSpaces) AND state IN ('pending','running','ready')").execute(&mut **transaction).await.map_err(database)?;
        sqlx::query("UPDATE memoryIndexChunks SET written=0")
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        sqlx::query("UPDATE memoryQueries SET state='failed',leaseEpoch=leaseEpoch+1,leaseUntil=0,errorCode='memory.indexRestore' WHERE state IN ('pending','running')").execute(&mut **transaction).await.map_err(database)?;
        sqlx::query("UPDATE memoryIndexSpaces SET published=NULL")
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    /// Freeze current source heads and configuration in one SQLite transaction.
    /// Later collection remains visible as watermark lag; it cannot alter this build.
    pub async fn requestMemoryGeneration(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
        operation: &str,
        spec: &IndexSpec,
        embedding: Option<&ResolvedCapability>,
    ) -> Result<GenerationBuild> {
        self.requestMemoryGenerationInner(
            GenerationRequest {
                archive,
                workspace,
                operation,
                spec,
                embedding,
            },
            Admission::Explicit,
        )
        .await
    }
    async fn requestMemoryGenerationInner(
        &self,
        request: GenerationRequest<'_>,
        admission: Admission<'_>,
    ) -> Result<GenerationBuild> {
        let GenerationRequest {
            archive,
            workspace,
            operation,
            spec,
            embedding,
        } = request;
        spec.validate()?;
        if operation.is_empty() || operation.len() > 256 {
            return Err(invalid("Invalid rebuild operation identity"));
        }
        match (&spec.embedding, embedding) {
            (None, None) => {}
            (Some(embedding), Some(binding)) => embedding.validateResolved(binding)?,
            _ => {
                return Err(invalid(
                    "Resolved embedding differs from index specification",
                ));
            }
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        memoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await?;
        let mut lineage = None;
        if let Admission::Follow { desired: expected } = admission {
            let row = sqlx::query(
                "SELECT s.desired,g.lineage,g.target,g.errorCode FROM memoryIndexSpaces s JOIN memoryGenerations g ON g.id=s.desired WHERE s.authority=? AND s.spaceId=?",
            )
            .bind(&archive.identity.authority)
            .bind(&archive.identity.spaceId)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?;
            if row
                .as_ref()
                .map(|row| row.get::<String, _>("desired"))
                .as_deref()
                != expected
            {
                return Err(stale());
            }
            // The next generation continues the stored index of the current
            // one unless it is built differently or that index is damaged.
            if let Some(row) = row
                && decode::<IndexTarget>(row.get("target"))?.spec == *spec
                && !row
                    .get::<Option<String>, _>("errorCode")
                    .is_some_and(|code| rebuildsIndex(&code))
            {
                lineage = Some(row.get::<String, _>("lineage"));
            }
        }
        let hash =
            digest(encode(&json!([archive, workspace, operation, spec, embedding]))?.as_bytes());
        if let Some(row) = sqlx::query(
            "SELECT * FROM memoryGenerations WHERE authority=? AND spaceId=? AND operationId=?",
        )
        .bind(&archive.identity.authority)
        .bind(&archive.identity.spaceId)
        .bind(operation)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?
        {
            if row.get::<String, _>("requestHash") != hash {
                return Err(Fault::new(
                    "memory.receiptConflict",
                    "Rebuild operation was used with different arguments",
                ));
            }
            let result = view(&row)?;
            let _guard = transaction.commit().await.map_err(database)?;
            return Ok(self.withRetirementStatus(vec![result]).await?.remove(0));
        }
        let watermark: i64 = sqlx::query_scalar("SELECT COALESCE(MAX(sequence),0) FROM memorySourceChanges WHERE authority=? AND spaceId=?")
            .bind(&archive.identity.authority).bind(&archive.identity.spaceId).fetch_one(&mut **transaction).await.map_err(database)?;
        let sources: Vec<String> = sqlx::query_scalar("SELECT v.body FROM memorySourceHeads h JOIN memorySourceVersions v USING(authority,spaceId,sourceId,revision) WHERE h.authority=? AND h.spaceId=? AND h.deleted=0 ORDER BY h.sourceId LIMIT ?")
            .bind(&archive.identity.authority).bind(&archive.identity.spaceId)
            // One row past the bound tells a full generation from an oversized one.
            .bind(crate::limits::GENERATION_SOURCES as i64 + 1).fetch_all(&mut **transaction).await.map_err(database)?;
        if sources.len() > crate::limits::GENERATION_SOURCES {
            return Err(invalid(format!(
                "Generation exceeds {} source limit",
                crate::limits::GENERATION_SOURCES
            )));
        }
        let generation = digest(encode(&json!([hash, watermark]))?.as_bytes());
        let target = IndexTarget {
            space: archive.identity.clone(),
            lineage: lineage.clone(),
            generation,
            spec: spec.clone(),
        };
        sqlx::query("UPDATE memoryGenerations SET state='cancelled',leaseEpoch=leaseEpoch+1,errorCode='memory.generationReplaced' WHERE authority=? AND spaceId=? AND state IN ('pending','running')")
            .bind(&archive.identity.authority).bind(&archive.identity.spaceId).execute(&mut **transaction).await.map_err(database)?;
        sqlx::query("INSERT INTO memoryGenerations(id,authority,spaceId,workspaceId,archive,target,embedding,watermark,operationId,requestHash,state,lineage) VALUES(?,?,?,?,?,?,?,?,?,?,'pending',?)")
            .bind(&target.generation).bind(&archive.identity.authority).bind(&archive.identity.spaceId).bind(workspace).bind(encode(archive)?).bind(encode(&target)?)
            .bind(embedding.map(encode).transpose()?).bind(watermark).bind(operation).bind(hash).bind(target.lineage()).execute(&mut **transaction).await.map_err(database)?;
        // Sources the lineage already prepared keep their chunks as they are.
        let shared: BTreeSet<String> = match &lineage {
            Some(lineage) => sqlx::query_scalar("SELECT DISTINCT s.source FROM memoryGenerationSources s JOIN memoryGenerations g ON g.id=s.generationId WHERE g.lineage=? AND s.prepared=1")
                .bind(lineage).fetch_all(&mut **transaction).await.map_err(database)?.into_iter().collect(),
            None => BTreeSet::new(),
        };
        for body in sources {
            let source: MemorySourceVersion = decode(&body)?;
            if !memoryFederation::sourceUsable(&mut transaction, &source.source).await? {
                continue;
            }
            let sourceRef = encode(&source.source)?;
            // A new lineage copies what an earlier one prepared the same way:
            // the persisted rows with their vectors, never engine files.
            let prior: Option<String> = if shared.contains(&sourceRef) {
                None
            } else {
                sqlx::query_scalar("SELECT g.lineage FROM memoryGenerationSources s JOIN memoryGenerations g ON g.id=s.generationId WHERE g.authority=? AND g.spaceId=? AND s.source=? AND s.prepared=1 AND json_extract(g.target,'$.spec')=json(?) AND NOT EXISTS(SELECT 1 FROM memoryIndexRetirements r WHERE r.generationId=g.id) ORDER BY g.rowid DESC LIMIT 1")
                    .bind(&archive.identity.authority).bind(&archive.identity.spaceId).bind(&sourceRef).bind(encode(spec)?).fetch_optional(&mut **transaction).await.map_err(database)?
            };
            sqlx::query("INSERT INTO memoryGenerationSources(generationId,sourceId,source,prepared) VALUES(?,?,?,?)")
                .bind(&target.generation).bind(&source.source.sourceId).bind(&sourceRef).bind(prior.is_some() || shared.contains(&sourceRef)).execute(&mut **transaction).await.map_err(database)?;
            if let Some(prior) = prior {
                sqlx::query("INSERT OR IGNORE INTO memoryIndexChunks(lineage,id,sourceId,source,body,bytes,rowDigest,written) SELECT ?,id,sourceId,source,body,bytes,rowDigest,0 FROM memoryIndexChunks WHERE lineage=? AND source=?")
                    .bind(target.lineage()).bind(prior).bind(&sourceRef).execute(&mut **transaction).await.map_err(database)?;
            }
        }
        let (count, bytes): (i64,i64) = sqlx::query_as("SELECT COUNT(CASE WHEN rowDigest IS NOT NULL THEN 1 END),COALESCE(SUM(bytes),0) FROM memoryGenerationChunks WHERE generationId=?").bind(&target.generation).fetch_one(&mut **transaction).await.map_err(database)?;
        if count as usize > armillaryCore::limits::MEMORY_INDEX_ROWS
            || bytes as usize > crate::limits::GENERATION_STAGED_BYTES
        {
            return Err(Fault::new(
                "memory.indexQuota",
                "Reused generation exceeds staging limits",
            ));
        }
        sqlx::query("INSERT INTO memoryIndexSpaces(authority,spaceId,desired) VALUES(?,?,?) ON CONFLICT(authority,spaceId) DO UPDATE SET desired=excluded.desired")
            .bind(&archive.identity.authority).bind(&archive.identity.spaceId).bind(&target.generation).execute(&mut **transaction).await.map_err(database)?;
        let row = sqlx::query("SELECT * FROM memoryGenerations WHERE id=?")
            .bind(&target.generation)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        let result = view(&row)?;
        transaction.commit().await.map_err(database)?;
        Ok(result)
    }
    /// Brings the index of an archive in line with its configuration: builds the
    /// first generation once there is something to index, and a new one when
    /// the configuration or the embedding it names has changed. An explicit
    /// rebuild that chose other settings holds until the archive is revised.
    pub async fn ensureMemoryIndex(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
        spec: &IndexSpec,
        embedding: Option<&ResolvedCapability>,
    ) -> Result<Option<GenerationBuild>> {
        let row = sqlx::query("SELECT g.* FROM memoryIndexSpaces s JOIN memoryGenerations g ON g.id=s.desired WHERE s.authority=? AND s.spaceId=?")
            .bind(&archive.identity.authority).bind(&archive.identity.spaceId)
            .fetch_optional(&self.pool).await.map_err(database)?;
        let current = row.as_ref().map(view).transpose()?;
        match &current {
            None => {
                let sources: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM memorySourceHeads WHERE authority=? AND spaceId=? AND deleted=0)")
                    .bind(&archive.identity.authority).bind(&archive.identity.spaceId)
                    .fetch_one(&self.pool).await.map_err(database)?;
                if !sources {
                    return Ok(None);
                }
            }
            Some(build) => {
                if build.target.spec == *spec {
                    return Ok(None);
                }
                // The same configuration under another fingerprint: the model
                // or the driver it names was replaced.
                let configured = |spec: &IndexSpec| {
                    let mut spec = spec.clone();
                    if let Some(embedding) = &mut spec.embedding {
                        embedding.fingerprint.clear();
                    }
                    spec
                };
                if configured(&build.target.spec) != configured(spec)
                    && build.archive.revision >= archive.revision
                {
                    return Ok(None);
                }
            }
        }
        let desired = current
            .as_ref()
            .map(|build| build.target.generation.as_str());
        let operation = format!(
            "follow:{}",
            digest(encode(&json!([desired, archive.revision, spec]))?.as_bytes())
        );
        match self
            .requestMemoryGenerationInner(
                GenerationRequest {
                    archive,
                    workspace,
                    operation: &operation,
                    spec,
                    embedding,
                },
                Admission::Follow { desired },
            )
            .await
        {
            Ok(build) => Ok(Some(build)),
            Err(error) if error.code == "memory.indexStale" => Ok(None),
            Err(error) => Err(error),
        }
    }
    /// Builds the next generation of an index whose archive has changed, or
    /// whose stored data was found damaged. A newer explicit rebuild wins the
    /// admission race; a cancelled build stays as the operator left it.
    pub async fn followMemorySourceChanges(&self) -> Result<Option<GenerationBuild>> {
        let row = sqlx::query("SELECT g.*, (SELECT COALESCE(MAX(sequence),0) FROM memorySourceChanges c WHERE c.authority=g.authority AND c.spaceId=g.spaceId) AS sourceWatermark FROM memoryIndexSpaces s JOIN memoryGenerations g ON g.id=s.desired WHERE g.state IN ('ready','failed') AND (g.errorCode='memory.indexCorrupt' OR g.watermark<(SELECT MAX(sequence) FROM memorySourceChanges c WHERE c.authority=g.authority AND c.spaceId=g.spaceId)) ORDER BY g.errorCode IS NOT NULL,g.rowid LIMIT 1").fetch_optional(&self.pool).await.map_err(database)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let build = view(&row)?;
        let watermark: i64 = row.get("sourceWatermark");
        let operation = format!(
            "follow:{}",
            digest(encode(&json!([build.target.generation, watermark]))?.as_bytes())
        );
        match self
            .requestMemoryGenerationInner(
                GenerationRequest {
                    archive: &build.archive,
                    workspace: &build.workspaceId,
                    operation: &operation,
                    spec: &build.target.spec,
                    embedding: build.embedding.as_ref(),
                },
                Admission::Follow {
                    desired: Some(&build.target.generation),
                },
            )
            .await
        {
            Ok(next) => Ok(Some(next)),
            Err(error) if error.code == "memory.indexStale" => Ok(None),
            Err(error) => {
                let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
                sqlx::query("UPDATE memoryGenerations SET errorCode=? WHERE id=? AND errorCode IS NOT ? AND id IN (SELECT desired FROM memoryIndexSpaces)").bind(&error.code).bind(&build.target.generation).bind(&error.code).execute(&mut **transaction).await.map_err(database)?;
                transaction.commit().await.map_err(database)?;
                Err(error)
            }
        }
    }
    pub async fn claimMemoryGeneration(
        &self,
        now: u64,
        duration: u64,
    ) -> Result<Option<GenerationLease>> {
        let until = deadline(now, duration)?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        sqlx::query("UPDATE memoryGenerations SET state='failed',errorCode='memory.indexAttempts' WHERE state='running' AND leaseUntil<=? AND attempt>=5").bind(now as i64).execute(&mut **transaction).await.map_err(database)?;
        let row = sqlx::query("SELECT g.id,g.leaseEpoch FROM memoryGenerations g JOIN memoryIndexSpaces s ON s.desired=g.id WHERE g.state IN ('pending','running') AND g.leaseUntil<=? ORDER BY g.rowid LIMIT 1")
            .bind(now as i64).fetch_optional(&mut **transaction).await.map_err(database)?;
        let result = if let Some(row) = row {
            let id: String = row.get("id");
            let epoch = row.get::<i64, _>("leaseEpoch") + 1;
            sqlx::query("UPDATE memoryGenerations SET state='running',attempt=attempt+1,leaseEpoch=?,leaseUntil=?,errorCode=NULL WHERE id=?").bind(epoch).bind(until).bind(&id).execute(&mut **transaction).await.map_err(database)?;
            Some(GenerationLease {
                id,
                epoch: epoch as u64,
            })
        } else {
            None
        };
        transaction.commit().await.map_err(database)?;
        Ok(result)
    }
    pub async fn renewMemoryGeneration(
        &self,
        lease: &GenerationLease,
        now: u64,
        duration: u64,
    ) -> Result<GenerationBuild> {
        let until = deadline(now, duration)?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let build = leased(&mut transaction, lease, now).await?;
        sqlx::query("UPDATE memoryGenerations SET leaseUntil=? WHERE id=?")
            .bind(until)
            .bind(&lease.id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(build)
    }
    pub async fn nextGenerationSource(
        &self,
        lease: &GenerationLease,
        now: u64,
    ) -> Result<Option<MemorySourceDocument>> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let build = leased(&mut transaction, lease, now).await?;
        let row = sqlx::query("SELECT v.body,v.content FROM memoryGenerationSources s JOIN memorySourceVersions v ON v.authority=? AND v.spaceId=? AND v.sourceId=s.sourceId AND v.revision=json_extract(s.source,'$.revision') WHERE s.generationId=? AND s.prepared=0 ORDER BY s.sourceId LIMIT 1")
            .bind(&build.target.space.authority).bind(&build.target.space.spaceId).bind(&lease.id).fetch_optional(&mut *transaction).await.map_err(database)?;
        row.map(|row| {
            Ok(MemorySourceDocument {
                version: decode(row.get("body"))?,
                content: row.get("content"),
            })
        })
        .transpose()
    }
    /// Rows are accepted only when they equal the plan `chunker` derives from
    /// the authoritative source, so the caller passes the chunker it built them with.
    pub async fn prepareGenerationSource(
        &self,
        lease: &GenerationLease,
        now: u64,
        document: &MemorySourceDocument,
        rows: &[IndexRow],
        chunker: &dyn SourceChunker,
    ) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let build = leased(&mut transaction, lease, now).await?;
        let sourceRef = encode(&document.version.source)?;
        let source: Option<String> = sqlx::query_scalar(
            "SELECT source FROM memoryGenerationSources WHERE generationId=? AND sourceId=?",
        )
        .bind(&lease.id)
        .bind(&document.version.source.sourceId)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?;
        if source
            .map(|encoded| decode::<MemorySourceRef>(&encoded))
            .transpose()?
            != Some(document.version.source.clone())
        {
            return Err(stale());
        }
        let stored: String = sqlx::query_scalar("SELECT body FROM memorySourceVersions WHERE authority=? AND spaceId=? AND sourceId=? AND revision=?")
            .bind(&build.target.space.authority).bind(&build.target.space.spaceId).bind(&document.version.source.sourceId)
            .bind(document.version.source.revision as i64).fetch_one(&mut **transaction).await.map_err(database)?;
        if decode::<MemorySourceVersion>(&stored)? != document.version {
            return Err(invalid(
                "Prepared metadata differs from authoritative source version",
            ));
        }
        let plan = chunker.chunk(document, &build.target.spec.chunking)?;
        if plan.chunks.len() != rows.len() {
            return Err(invalid(
                "Prepared chunks differ from deterministic source plan",
            ));
        }
        for (row, chunk) in rows.iter().zip(&plan.chunks) {
            row.validate(&build.target)?;
            if row.chunk != chunk.reference
                || row.text != chunk.text
                || row.actor != document.version.actor
                || row.kind != document.version.provenance.kind
            {
                return Err(invalid(
                    "Prepared row differs from original source evidence",
                ));
            }
        }
        let existing: Vec<(String, String)> = sqlx::query_as("SELECT id,rowDigest FROM memoryGenerationChunks WHERE generationId=? AND sourceId=? AND rowDigest IS NOT NULL ORDER BY id")
            .bind(&lease.id).bind(&document.version.source.sourceId).fetch_all(&mut **transaction).await.map_err(database)?;
        let prepared: bool = sqlx::query_scalar(
            "SELECT prepared FROM memoryGenerationSources WHERE generationId=? AND sourceId=?",
        )
        .bind(&lease.id)
        .bind(&document.version.source.sourceId)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        let mut hashes: Vec<_> = rows
            .iter()
            .map(|row| (row.chunk.id.clone(), row.digest()))
            .collect();
        hashes.sort();
        if prepared {
            return if existing == hashes {
                Ok(())
            } else {
                Err(invalid(
                    "Prepared source cannot be replaced by resampled vectors",
                ))
            };
        }
        let (count, bytes): (i64, i64) = sqlx::query_as("SELECT COUNT(CASE WHEN rowDigest IS NOT NULL THEN 1 END),COALESCE(SUM(bytes),0) FROM memoryGenerationChunks WHERE generationId=?").bind(&lease.id).fetch_one(&mut **transaction).await.map_err(database)?;
        let encoded: Vec<_> = rows
            .iter()
            .map(|row| Ok((&row.chunk.id, encode(row)?, Some(row.digest()))))
            .chain(
                plan.parents
                    .iter()
                    .map(|parent| Ok((&parent.id, encode(parent)?, None))),
            )
            .collect::<Result<_>>()?;
        if count as usize + rows.len() > armillaryCore::limits::MEMORY_INDEX_ROWS
            || bytes as usize
                + encoded
                    .iter()
                    .map(|(_, bytes, _)| bytes.len())
                    .sum::<usize>()
                > crate::limits::GENERATION_STAGED_BYTES
        {
            return Err(Fault::new(
                "memory.indexQuota",
                "Generation exceeds row or staged-byte limit",
            ));
        }
        for (id, body, hash) in encoded {
            sqlx::query("INSERT INTO memoryIndexChunks(lineage,id,sourceId,source,body,bytes,rowDigest) VALUES(?,?,?,?,?,?,?)")
                .bind(build.target.lineage()).bind(id).bind(&document.version.source.sourceId).bind(&sourceRef).bind(&body).bind(body.len() as i64).bind(hash).execute(&mut **transaction).await.map_err(database)?;
        }
        sqlx::query(
            "UPDATE memoryGenerationSources SET prepared=1 WHERE generationId=? AND sourceId=?",
        )
        .bind(&lease.id)
        .bind(&document.version.source.sourceId)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    pub async fn generationBatch(
        &self,
        lease: &GenerationLease,
        now: u64,
    ) -> Result<Vec<IndexRow>> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        leased(&mut transaction, lease, now).await?;
        let bodies: Vec<String> = sqlx::query_scalar("SELECT body FROM memoryGenerationChunks WHERE generationId=? AND rowDigest IS NOT NULL AND written=0 ORDER BY id LIMIT 64")
            .bind(&lease.id).fetch_all(&mut *transaction).await.map_err(database)?;
        let mut bytes = 0;
        let mut out = Vec::new();
        for body in bodies {
            let row: IndexRow = decode(&body)?;
            let size = body.len();
            if bytes + size > armillaryCore::limits::MEMORY_INDEX_BATCH_BYTES {
                break;
            }
            bytes += size;
            out.push(row);
        }
        Ok(out)
    }
    pub async fn acknowledgeGenerationBatch(
        &self,
        lease: &GenerationLease,
        now: u64,
        rows: &[IndexRow],
    ) -> Result<()> {
        if rows.is_empty() || rows.len() > armillaryCore::limits::MEMORY_INDEX_BATCH_ROWS {
            return Err(invalid("Invalid acknowledgement batch size"));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let build = leased(&mut transaction, lease, now).await?;
        for row in rows {
            let changed = sqlx::query(
                "UPDATE memoryIndexChunks SET written=1 WHERE lineage=? AND id=? AND rowDigest=?",
            )
            .bind(build.target.lineage())
            .bind(&row.chunk.id)
            .bind(row.digest())
            .execute(&mut **transaction)
            .await
            .map_err(database)?
            .rows_affected();
            if changed != 1 {
                return Err(invalid("Acknowledgement differs from staged evidence"));
            }
        }
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    /// The chunks a prepared generation consists of, whether or not the index
    /// holds them yet.
    pub async fn plannedManifest(
        &self,
        lease: &GenerationLease,
        now: u64,
    ) -> Result<Vec<(String, String)>> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        leased(&mut transaction, lease, now).await?;
        sqlx::query_as("SELECT id,rowDigest FROM memoryGenerationChunks WHERE generationId=? AND rowDigest IS NOT NULL ORDER BY id").bind(&lease.id).fetch_all(&mut *transaction).await.map_err(database)
    }
    /// Records which chunks of a generation the index holds, so that only the
    /// others are written.
    pub async fn markGenerationStored(
        &self,
        lease: &GenerationLease,
        now: u64,
        stored: &[String],
    ) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let build = leased(&mut transaction, lease, now).await?;
        let stored: BTreeSet<&str> = stored.iter().map(String::as_str).collect();
        let marks: Vec<(String, i64)> = sqlx::query_as("SELECT id,written FROM memoryGenerationChunks WHERE generationId=? AND rowDigest IS NOT NULL")
            .bind(&lease.id).fetch_all(&mut **transaction).await.map_err(database)?;
        for (id, written) in marks {
            let holds = stored.contains(id.as_str());
            if holds != (written != 0) {
                sqlx::query("UPDATE memoryIndexChunks SET written=? WHERE lineage=? AND id=?")
                    .bind(holds)
                    .bind(build.target.lineage())
                    .bind(&id)
                    .execute(&mut **transaction)
                    .await
                    .map_err(database)?;
            }
        }
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    pub async fn generationManifest(
        &self,
        lease: &GenerationLease,
        now: u64,
    ) -> Result<Vec<(String, String)>> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        leased(&mut transaction, lease, now).await?;
        let pending: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM memoryGenerationSources WHERE generationId=? AND prepared=0) OR EXISTS(SELECT 1 FROM memoryGenerationChunks WHERE generationId=? AND rowDigest IS NOT NULL AND written=0)")
            .bind(&lease.id).bind(&lease.id).fetch_one(&mut *transaction).await.map_err(database)?;
        if pending {
            return Err(invalid(
                "Generation contains incomplete source or index work",
            ));
        }
        sqlx::query_as("SELECT id,rowDigest FROM memoryGenerationChunks WHERE generationId=? AND rowDigest IS NOT NULL ORDER BY id").bind(&lease.id).fetch_all(&mut *transaction).await.map_err(database)
    }
    pub async fn publishMemoryGeneration(
        &self,
        lease: &GenerationLease,
        now: u64,
        snapshot: &IndexSnapshot,
    ) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let build = leased(&mut transaction, lease, now).await?;
        let pending: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM memoryGenerationSources WHERE generationId=? AND prepared=0) OR EXISTS(SELECT 1 FROM memoryGenerationChunks WHERE generationId=? AND rowDigest IS NOT NULL AND written=0)")
            .bind(&lease.id).bind(&lease.id).fetch_one(&mut **transaction).await.map_err(database)?;
        let manifest: BTreeMap<String, String> = sqlx::query_as::<_, (String, String)>("SELECT id,rowDigest FROM memoryGenerationChunks WHERE generationId=? AND rowDigest IS NOT NULL ORDER BY id").bind(&lease.id).fetch_all(&mut **transaction).await.map_err(database)?.into_iter().collect();
        if pending
            || snapshot.target != build.target
            || snapshot.rows != manifest.len() as u64
            || snapshot.version == 0
            || snapshot.manifestDigest != digest(encode(&manifest)?.as_bytes())
        {
            return Err(invalid(
                "Engine snapshot does not match completed generation manifest",
            ));
        }
        sqlx::query(
            "UPDATE memoryGenerations SET state='ready',snapshot=?,leaseUntil=0 WHERE id=?",
        )
        .bind(encode(snapshot)?)
        .bind(&lease.id)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        sqlx::query("UPDATE memoryIndexSpaces SET published=? WHERE desired=?")
            .bind(&lease.id)
            .bind(&lease.id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        memoryIndexMaintenance::retire(
            &mut transaction,
            &build.target.space,
            &["pending", "running"],
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    /// Records a build that failed. One that can succeed is claimed again after
    /// a growing wait; any other ends and waits for the archive to change.
    pub async fn failMemoryGeneration(
        &self,
        lease: &GenerationLease,
        code: &str,
        now: u64,
    ) -> Result<()> {
        if code.len() > 128
            || !code
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
        {
            return Err(invalid("Invalid generation error code"));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let attempt: Option<i64> =
            sqlx::query_scalar("SELECT attempt FROM memoryGenerations WHERE id=?")
                .bind(&lease.id)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?;
        let (state, code, until) = match buildFailure(code, attempt.unwrap_or(0) as u64) {
            BuildFailure::Retry(wait) => ("pending", code.to_owned(), now.saturating_add(wait)),
            BuildFailure::End(code) => ("failed", code, 0),
        };
        sqlx::query("UPDATE memoryGenerations SET state=?,errorCode=?,leaseUntil=? WHERE id=? AND state='running' AND leaseEpoch=?")
            .bind(state).bind(code).bind(until as i64).bind(&lease.id).bind(lease.epoch as i64).execute(&mut **transaction).await.map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    pub async fn memoryGenerations(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
    ) -> Result<Vec<GenerationBuild>> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        memoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await?;
        let builds = sqlx::query("SELECT * FROM memoryGenerations WHERE authority=? AND spaceId=? ORDER BY rowid DESC LIMIT 100")
            .bind(&archive.identity.authority).bind(&archive.identity.spaceId).fetch_all(&mut *transaction).await.map_err(database)?.iter().map(view).collect::<Result<Vec<_>>>()?;
        transaction.commit().await.map_err(database)?;
        self.withRetirementStatus(builds).await
    }
    pub async fn retryMemoryGeneration(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
        id: &str,
        epoch: u64,
    ) -> Result<GenerationBuild> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        memoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await?;
        let changed = sqlx::query("UPDATE memoryGenerations SET state='pending',attempt=0,leaseEpoch=leaseEpoch+1,leaseUntil=0,errorCode=NULL WHERE id=? AND authority=? AND spaceId=? AND (state='failed' OR (state='pending' AND leaseUntil>0)) AND leaseEpoch=? AND id IN (SELECT desired FROM memoryIndexSpaces WHERE authority=? AND spaceId=?)")
            .bind(id).bind(&archive.identity.authority).bind(&archive.identity.spaceId).bind(epoch as i64)
            .bind(&archive.identity.authority).bind(&archive.identity.spaceId).execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if changed != 1 {
            return Err(stale());
        }
        let row = sqlx::query("SELECT * FROM memoryGenerations WHERE id=?")
            .bind(id)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        let result = view(&row)?;
        transaction.commit().await.map_err(database)?;
        Ok(result)
    }
    pub async fn cancelMemoryGeneration(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
        id: &str,
        epoch: u64,
    ) -> Result<GenerationBuild> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        memoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await?;
        let changed = sqlx::query("UPDATE memoryGenerations SET state='cancelled',leaseEpoch=leaseEpoch+1,leaseUntil=0 WHERE id=? AND authority=? AND spaceId=? AND state IN ('pending','running','failed') AND leaseEpoch=?")
            .bind(id).bind(&archive.identity.authority).bind(&archive.identity.spaceId).bind(epoch as i64).execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if changed != 1 {
            return Err(stale());
        }
        let row = sqlx::query("SELECT * FROM memoryGenerations WHERE id=?")
            .bind(id)
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        let result = view(&row)?;
        transaction.commit().await.map_err(database)?;
        Ok(result)
    }
    pub async fn publishedMemoryGeneration(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
    ) -> Result<Option<GenerationBuild>> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        memoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await?;
        sqlx::query("SELECT g.* FROM memoryIndexSpaces s JOIN memoryGenerations g ON g.id=s.published WHERE s.authority=? AND s.spaceId=? AND g.state='ready'")
            .bind(&archive.identity.authority).bind(&archive.identity.spaceId).fetch_optional(&mut *transaction).await.map_err(database)?.as_ref().map(view).transpose()
    }
}
