use super::*;
use ArmillaryCore::{
    MemoryGeneration::{GenerationBuild, GenerationLease},
    MemoryIndexContracts::{IndexSnapshot, IndexTarget, invalid},
};

/// Retires the generations of a space that are no longer current and that no
/// query in one of the `consuming` states still reads.
pub(crate) async fn retire(
    transaction: &mut Transaction<'_, Sqlite>,
    space: &MemorySpaceIdentity,
    consuming: &[&str],
) -> Result<u64> {
    let rows:Vec<String>=sqlx::query_scalar("SELECT g.Id FROM MemoryGenerations g WHERE g.Authority=? AND g.SpaceId=? AND g.State IN ('ready','failed','cancelled') AND NOT EXISTS(SELECT 1 FROM MemoryIndexSpaces s WHERE s.Desired=g.Id OR s.Published=g.Id) AND NOT EXISTS(SELECT 1 FROM MemoryQueries q WHERE q.GenerationId=g.Id AND q.State IN (SELECT value FROM json_each(?))) AND NOT EXISTS(SELECT 1 FROM MemoryIndexRetirements r WHERE r.GenerationId=g.Id AND r.State<>'failed') ORDER BY g.rowid LIMIT 100")
        .bind(&space.authority).bind(&space.spaceId).bind(encode(&consuming)?).fetch_all(&mut **transaction).await.map_err(database)?;
    for id in &rows {
        sqlx::query("INSERT INTO MemoryIndexRetirements(GenerationId,State) VALUES(?,'pending') ON CONFLICT(GenerationId) DO UPDATE SET State='pending',Attempt=0,LeaseEpoch=LeaseEpoch+1,LeaseUntil=0,ErrorCode=NULL")
            .bind(id).execute(&mut **transaction).await.map_err(database)?;
    }
    Ok(rows.len() as u64)
}
/// Whether another generation still needs the stored index of this one.
async fn shared(transaction: &mut Transaction<'_, Sqlite>, id: &str) -> Result<bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM MemoryGenerations g JOIN MemoryGenerations o ON o.Lineage=g.Lineage AND o.Id<>g.Id LEFT JOIN MemoryIndexRetirements r ON r.GenerationId=o.Id WHERE g.Id=? AND (r.State IS NULL OR r.State<>'removed'))")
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
        MemoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await?;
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
        if now > ArmillaryCore::Limits::EXACT_TIMESTAMP_MS {
            return Err(invalid("Invalid cleanup clock"));
        }
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        sqlx::query("UPDATE MemoryIndexRetirements SET State='failed',ErrorCode='memory.cleanupAttempts' WHERE State='running' AND LeaseUntil<=? AND Attempt>=5").bind(now as i64).execute(&mut **transaction).await.map_err(database)?;
        let row=sqlx::query("SELECT r.*,g.Target FROM MemoryIndexRetirements r JOIN MemoryGenerations g ON g.Id=r.GenerationId WHERE (r.State='pending' OR (r.State='running' AND r.LeaseUntil<=?)) AND r.Attempt<5 ORDER BY r.rowid LIMIT 1")
            .bind(now as i64).fetch_optional(&mut **transaction).await.map_err(database)?;
        let result = if let Some(row) = row {
            let id: String = row.get("GenerationId");
            let epoch = row.get::<i64, _>("LeaseEpoch") + 1;
            sqlx::query("UPDATE MemoryIndexRetirements SET State='running',Attempt=Attempt+1,LeaseEpoch=?,LeaseUntil=?,ErrorCode=NULL WHERE GenerationId=?").bind(epoch).bind((now+30_000) as i64).bind(&id).execute(&mut **transaction).await.map_err(database)?;
            let target = if shared(&mut transaction, &id).await? {
                None
            } else {
                Some(decode(row.get("Target"))?)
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
        let affected=sqlx::query("UPDATE MemoryIndexRetirements SET LeaseUntil=? WHERE GenerationId=? AND State='running' AND LeaseEpoch=? AND LeaseUntil>?")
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
        let affected=sqlx::query("UPDATE MemoryIndexRetirements SET State=?,ErrorCode=?,LeaseUntil=0 WHERE GenerationId=? AND State='running' AND LeaseEpoch=? AND LeaseUntil>?")
            .bind(if error.is_some(){"failed"}else{"removed"}).bind(error).bind(&lease.id).bind(lease.epoch as i64).bind(now as i64).execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if affected != 1 {
            return Err(Fault::new(
                "memory.cleanupStale",
                "Cleanup lease has changed",
            ));
        }
        if error.is_none() {
            let lineage: String =
                sqlx::query_scalar("SELECT Lineage FROM MemoryGenerations WHERE Id=?")
                    .bind(&lease.id)
                    .fetch_one(&mut **transaction)
                    .await
                    .map_err(database)?;
            sqlx::query("DELETE FROM MemoryGenerationSources WHERE GenerationId=?")
                .bind(&lease.id)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            let pinned: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM MemoryQueries q JOIN MemoryGenerations g ON g.Id=q.GenerationId WHERE g.Lineage=? AND q.State='ready')")
                .bind(&lineage).fetch_one(&mut **transaction).await.map_err(database)?;
            if shared(&mut transaction, &lease.id).await? {
                // Chunks of superseded sources: no generation reads them, and
                // evidence of a superseded source is withheld.
                sqlx::query("DELETE FROM MemoryIndexChunks WHERE Lineage=? AND Source NOT IN (SELECT s.Source FROM MemoryGenerationSources s JOIN MemoryGenerations g ON g.Id=s.GenerationId WHERE g.Lineage=?)")
                    .bind(&lineage).bind(&lineage).execute(&mut **transaction).await.map_err(database)?;
            } else if pinned {
                // Ready pages need immutable references, not derived vectors or
                // copied text. The retired manifest can never be republished.
                sqlx::query("UPDATE MemoryIndexChunks SET Body=json_object('chunk',json_extract(Body,'$.chunk')),Bytes=0 WHERE Lineage=? AND RowDigest IS NOT NULL").bind(&lineage).execute(&mut **transaction).await.map_err(database)?;
            } else {
                sqlx::query("DELETE FROM MemoryIndexChunks WHERE Lineage=?")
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
        let changed=sqlx::query("UPDATE MemoryGenerations SET State='failed',ErrorCode='memory.indexCorrupt' WHERE Id=? AND State='ready' AND Snapshot=?")
            .bind(&snapshot.target.generation).bind(encode(snapshot)?).execute(&mut **transaction).await.map_err(database)?.rows_affected();
        if changed > 0 {
            sqlx::query("UPDATE MemoryIndexSpaces SET Published=NULL WHERE Published=?")
                .bind(&snapshot.target.generation)
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            sqlx::query("UPDATE MemoryQueries SET State='failed',LeaseEpoch=LeaseEpoch+1,LeaseUntil=0,ErrorCode='memory.indexCorrupt' WHERE GenerationId=? AND State IN ('pending','running')")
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
                "SELECT State,ErrorCode FROM MemoryIndexRetirements WHERE GenerationId=?",
            )
            .bind(&build.target.generation)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)?
            {
                let state: String = row.get("State");
                build.state = match state.as_str() {
                    "removed" => "retired",
                    "failed" => "failed",
                    _ => "retiring",
                }
                .into();
                build.errorCode = row.get("ErrorCode");
                build.snapshot = None;
            }
        }
        Ok(builds)
    }
}
