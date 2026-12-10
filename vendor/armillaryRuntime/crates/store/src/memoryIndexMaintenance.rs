use super::*;
use armillaryCore::{
    memoryGeneration::{GenerationBuild, GenerationLease},
    memoryIndex::{IndexSnapshot, IndexTarget, invalid},
};

/// Retires the generations of a space that are no longer current and that no
/// query in one of the `consuming` states still reads.
pub(crate) async fn retire(
    transaction: &mut Transaction<'_, Sqlite>,
    space: &MemorySpaceIdentity,
    consuming: &[&str],
) -> Result<u64> {
    let rows:Vec<String>=sqlx::query_scalar("SELECT g.id FROM memoryGenerations g WHERE g.authority=? AND g.spaceId=? AND g.state IN ('ready','failed','cancelled') AND NOT EXISTS(SELECT 1 FROM memoryIndexSpaces s WHERE s.desired=g.id OR s.published=g.id) AND NOT EXISTS(SELECT 1 FROM memoryQueries q WHERE q.generationId=g.id AND q.state IN (SELECT value FROM json_each(?))) AND NOT EXISTS(SELECT 1 FROM memoryIndexRetirements r WHERE r.generationId=g.id AND r.state<>'failed') ORDER BY g.rowid LIMIT 100")
        .bind(&space.authority).bind(&space.spaceId).bind(encode(&consuming)?).fetch_all(&mut **transaction).await.map_err(database)?;
    for id in &rows {
        sqlx::query("INSERT INTO memoryIndexRetirements(generationId,state) VALUES(?,'pending') ON CONFLICT(generationId) DO UPDATE SET state='pending',attempt=0,leaseEpoch=leaseEpoch+1,leaseUntil=0,errorCode=NULL")
            .bind(id).execute(&mut **transaction).await.map_err(database)?;
    }
    Ok(rows.len() as u64)
}
/// Whether another generation still needs the stored index of this one.
async fn shared(transaction: &mut Transaction<'_, Sqlite>, id: &str) -> Result<bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM memoryGenerations g JOIN memoryGenerations o ON o.lineage=g.lineage AND o.id<>g.id LEFT JOIN memoryIndexRetirements r ON r.generationId=o.id WHERE g.id=? AND (r.state IS NULL OR r.state<>'removed'))")
        .bind(id).fetch_one(&mut **transaction).await.map_err(database)
}

impl Store {
    /// Retire only non-current generations without resumable query consumers.
    /// Ready pages retain their SQLite references and originals independently.
    pub async fn requestMemoryIndexCleanup(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
    ) -> Result<u64> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        memoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await?;
        let retired = retire(
            &mut transaction,
            &archive.identity,
            &["pending", "running", "failed"],
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok(retired)
    }
    /// A generation to retire, with the stored index to remove: none when
    /// another generation still needs it.
    pub async fn claimMemoryIndexCleanup(
        &self,
        now: u64,
    ) -> Result<Option<(GenerationLease, Option<IndexTarget>)>> {
        if now > armillaryCore::limits::EXACT_TIMESTAMP_MS {
            return Err(invalid("Invalid cleanup clock"));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        sqlx::query("UPDATE memoryIndexRetirements SET state='failed',errorCode='memory.cleanupAttempts' WHERE state='running' AND leaseUntil<=? AND attempt>=5").bind(now as i64).execute(&mut **transaction).await.map_err(database)?;
        let row=sqlx::query("SELECT r.*,g.target FROM memoryIndexRetirements r JOIN memoryGenerations g ON g.id=r.generationId WHERE (r.state='pending' OR (r.state='running' AND r.leaseUntil<=?)) AND r.attempt<5 ORDER BY r.rowid LIMIT 1")
            .bind(now as i64).fetch_optional(&mut **transaction).await.map_err(database)?;
        let result = if let Some(row) = row {
            let id: String = row.get("generationId");
            let epoch = row.get::<i64, _>("leaseEpoch") + 1;
            sqlx::query("UPDATE memoryIndexRetirements SET state='running',attempt=attempt+1,leaseEpoch=?,leaseUntil=?,errorCode=NULL WHERE generationId=?").bind(epoch).bind((now+30_000) as i64).bind(&id).execute(&mut **transaction).await.map_err(database)?;
            let target = if shared(&mut transaction, &id).await? {
                None
            } else {
                Some(decode(row.get("target"))?)
            };
            Some((
                GenerationLease {
                    id,
                    epoch: epoch as u64,
                },
                target,
            ))
        } else {
            None
        };
        transaction.commit().await.map_err(database)?;
        Ok(result)
    }
    pub async fn renewMemoryIndexCleanup(&self, lease: &GenerationLease, now: u64) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let affected=sqlx::query("UPDATE memoryIndexRetirements SET leaseUntil=? WHERE generationId=? AND state='running' AND leaseEpoch=? AND leaseUntil>?")
            .bind((now+30_000) as i64).bind(&lease.id).bind(lease.epoch as i64).bind(now as i64).execute(&mut **transaction).await.map_err(database)?.rows_affected();
        transaction.commit().await.map_err(database)?;
        if affected != 1 {
            return Err(Fault::new(
                "memory.cleanupStale",
                "Cleanup lease has changed",
            ));
        }
        Ok(())
    }
    pub async fn finishMemoryIndexCleanup(
        &self,
        lease: &GenerationLease,
        now: u64,
        error: Option<&str>,
    ) -> Result<()> {
        if error.is_some_and(|code| {
            code.is_empty()
                || code.len() > 128
                || !code
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
        }) {
            return Err(invalid("Invalid cleanup error code"));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let affected=sqlx::query("UPDATE memoryIndexRetirements SET state=?,errorCode=?,leaseUntil=0 WHERE generationId=? AND state='running' AND leaseEpoch=? AND leaseUntil>?")
            .bind(if error.is_some(){"failed"}else{"removed"}).bind(error).bind(&lease.id).bind(lease.epoch as i64).bind(now as i64).execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if affected != 1 {
            return Err(Fault::new(
                "memory.cleanupStale",
                "Cleanup lease has changed",
            ));
        }
        if error.is_none() {
            let lineage: String =
                sqlx::query_scalar("SELECT lineage FROM memoryGenerations WHERE id=?")
                    .bind(&lease.id)
                    .fetch_one(&mut **transaction)
                    .await
                    .map_err(database)?;
            sqlx::query("DELETE FROM memoryGenerationSources WHERE generationId=?")
                .bind(&lease.id)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            let pinned: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM memoryQueries q JOIN memoryGenerations g ON g.id=q.generationId WHERE g.lineage=? AND q.state='ready')")
                .bind(&lineage).fetch_one(&mut **transaction).await.map_err(database)?;
            if shared(&mut transaction, &lease.id).await? {
                // Chunks of superseded sources: no generation reads them, and
                // evidence of a superseded source is withheld.
                sqlx::query("DELETE FROM memoryIndexChunks WHERE lineage=? AND source NOT IN (SELECT s.source FROM memoryGenerationSources s JOIN memoryGenerations g ON g.id=s.generationId WHERE g.lineage=?)")
                    .bind(&lineage).bind(&lineage).execute(&mut **transaction).await.map_err(database)?;
            } else if pinned {
                // Ready pages need immutable references, not derived vectors or
                // copied text. The retired manifest can never be republished.
                sqlx::query("UPDATE memoryIndexChunks SET body=json_object('chunk',json_extract(body,'$.chunk')),bytes=0 WHERE lineage=? AND rowDigest IS NOT NULL").bind(&lineage).execute(&mut **transaction).await.map_err(database)?;
            } else {
                sqlx::query("DELETE FROM memoryIndexChunks WHERE lineage=?")
                    .bind(&lineage)
                    .execute(&mut **transaction)
                    .await
                    .map_err(database)?;
            }
        }
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    pub async fn invalidateMemoryIndex(&self, snapshot: &IndexSnapshot) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let changed=sqlx::query("UPDATE memoryGenerations SET state='failed',errorCode='memory.indexCorrupt' WHERE id=? AND state='ready' AND snapshot=?")
            .bind(&snapshot.target.generation).bind(encode(snapshot)?).execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if changed > 0 {
            sqlx::query("UPDATE memoryIndexSpaces SET published=NULL WHERE published=?")
                .bind(&snapshot.target.generation)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            sqlx::query("UPDATE memoryQueries SET state='failed',leaseEpoch=leaseEpoch+1,leaseUntil=0,errorCode='memory.indexCorrupt' WHERE generationId=? AND state IN ('pending','running')")
                .bind(&snapshot.target.generation).execute(&mut **transaction).await.map_err(database)?;
        }
        transaction.commit().await.map_err(database)?;
        Ok(())
    }
    pub(super) async fn withRetirementStatus(
        &self,
        mut builds: Vec<GenerationBuild>,
    ) -> Result<Vec<GenerationBuild>> {
        for build in &mut builds {
            if let Some(row) = sqlx::query(
                "SELECT state,errorCode FROM memoryIndexRetirements WHERE generationId=?",
            )
            .bind(&build.target.generation)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)?
            {
                let state: String = row.get("state");
                build.state = match state.as_str() {
                    "removed" => "retired",
                    "failed" => "failed",
                    _ => "retiring",
                }
                .into();
                build.errorCode = row.get("errorCode");
                build.snapshot = None;
            }
        }
        Ok(builds)
    }
}
