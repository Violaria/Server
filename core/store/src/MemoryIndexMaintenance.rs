use super::*;
use ArmillaryServerPorts::{
    MemoryGeneration::{GenerationBuild, GenerationLease},
    MemoryIndexContracts::{IndexSnapshot, IndexTarget, Invalid},
};

/// Retires the generations of a space that are no longer current and that no
/// query in one of the `consuming` states still reads.
pub(crate) async fn Retire(
    Transaction: &mut Transaction<'_, Sqlite>,
    Space: &MemorySpaceIdentity,
    Consuming: &[&str],
) -> Result<u64> {
    let Rows:Vec<String>=sqlx::query_scalar("SELECT g.Id FROM MemoryGenerations g WHERE g.Authority=? AND g.SpaceId=? AND g.State IN ('Ready','Failed','Cancelled') AND NOT EXISTS(SELECT 1 FROM MemoryIndexSpaces s WHERE s.Desired=g.Id OR s.Published=g.Id) AND NOT EXISTS(SELECT 1 FROM MemoryQueries q WHERE q.GenerationId=g.Id AND q.State IN (SELECT value FROM json_each(?))) AND NOT EXISTS(SELECT 1 FROM MemoryIndexRetirements r WHERE r.GenerationId=g.Id AND r.State<>'Failed') ORDER BY g.rowid LIMIT 100")
        .bind(&Space.Authority).bind(&Space.SpaceId).bind(Encode(&Consuming)?).fetch_all(&mut **Transaction).await.map_err(Database)?;
    for Id in &Rows {
        sqlx::query("INSERT INTO MemoryIndexRetirements(GenerationId,State) VALUES(?,'Pending') ON CONFLICT(GenerationId) DO UPDATE SET State='Pending',Attempt=0,LeaseEpoch=LeaseEpoch+1,LeaseUntil=0,ErrorCode=NULL")
            .bind(Id).execute(&mut **Transaction).await.map_err(Database)?;
    }
    Ok(Rows.len() as u64)
}
/// Whether another generation still needs the stored index of this one.
async fn Shared(Transaction: &mut Transaction<'_, Sqlite>, Id: &str) -> Result<bool> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM MemoryGenerations g JOIN MemoryGenerations o ON o.Lineage=g.Lineage AND o.Id<>g.Id LEFT JOIN MemoryIndexRetirements r ON r.GenerationId=o.Id WHERE g.Id=? AND (r.State IS NULL OR r.State<>'Removed'))")
        .bind(Id).fetch_one(&mut **Transaction).await.map_err(Database)
}

impl Store {
    /// Retire only non-current generations without resumable query consumers.
    /// Ready pages retain their SQLite references and originals independently.
    pub async fn RequestMemoryIndexCleanup(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
    ) -> Result<u64> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        MemoryArchive::AuthorizeCurrent(&mut Transaction, Archive, Workspace).await?;
        let Retired = Retire(
            &mut Transaction,
            &Archive.Identity,
            &["Pending", "Running", "Failed"],
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Retired)
    }
    /// A generation to retire, with the stored index to remove: none when
    /// another generation still needs it.
    pub async fn ClaimMemoryIndexCleanup(
        &self,
        Now: u64,
    ) -> Result<Option<(GenerationLease, Option<IndexTarget>)>> {
        if Now > ArmillaryServerPorts::Limits::ExactTimestampMs {
            return Err(Invalid("Invalid cleanup clock"));
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        sqlx::query("UPDATE MemoryIndexRetirements SET State='Failed',ErrorCode='Memory.CleanupAttempts' WHERE State='Running' AND LeaseUntil<=? AND Attempt>=5").bind(Now as i64).execute(&mut **Transaction).await.map_err(Database)?;
        let Row=sqlx::query("SELECT r.*,g.Target FROM MemoryIndexRetirements r JOIN MemoryGenerations g ON g.Id=r.GenerationId WHERE (r.State='Pending' OR (r.State='Running' AND r.LeaseUntil<=?)) AND r.Attempt<5 ORDER BY r.rowid LIMIT 1")
            .bind(Now as i64).fetch_optional(&mut **Transaction).await.map_err(Database)?;
        let Result = if let Some(Row) = Row {
            let Id: String = Row.get("GenerationId");
            let Epoch = Row.get::<i64, _>("LeaseEpoch") + 1;
            sqlx::query("UPDATE MemoryIndexRetirements SET State='Running',Attempt=Attempt+1,LeaseEpoch=?,LeaseUntil=?,ErrorCode=NULL WHERE GenerationId=?").bind(Epoch).bind((Now+30_000) as i64).bind(&Id).execute(&mut **Transaction).await.map_err(Database)?;
            let Target = if Shared(&mut Transaction, &Id).await? {
                None
            } else {
                Some(Decode(Row.get("Target"))?)
            };
            Some((
                GenerationLease {
                    Id,
                    Epoch: Epoch as u64,
                },
                Target,
            ))
        } else {
            None
        };
        Transaction.Commit().await.map_err(Database)?;
        Ok(Result)
    }
    pub async fn RenewMemoryIndexCleanup(&self, Lease: &GenerationLease, Now: u64) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Affected=sqlx::query("UPDATE MemoryIndexRetirements SET LeaseUntil=? WHERE GenerationId=? AND State='Running' AND LeaseEpoch=? AND LeaseUntil>?")
            .bind((Now+30_000) as i64).bind(&Lease.Id).bind(Lease.Epoch as i64).bind(Now as i64).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
        Transaction.Commit().await.map_err(Database)?;
        if Affected != 1 {
            return Err(Fault::New(
                "Memory.CleanupStale",
                "Cleanup lease has changed",
            ));
        }
        Ok(())
    }
    pub async fn FinishMemoryIndexCleanup(
        &self,
        Lease: &GenerationLease,
        Now: u64,
        Error: Option<&str>,
    ) -> Result<()> {
        if Error.is_some_and(|Code| {
            Code.is_empty()
                || Code.len() > 128
                || !Code
                    .bytes()
                    .all(|Byte| Byte.is_ascii_alphanumeric() || b"._-".contains(&Byte))
        }) {
            return Err(Invalid("Invalid cleanup error code"));
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Affected=sqlx::query("UPDATE MemoryIndexRetirements SET State=?,ErrorCode=?,LeaseUntil=0 WHERE GenerationId=? AND State='Running' AND LeaseEpoch=? AND LeaseUntil>?")
            .bind(if Error.is_some(){"Failed"}else{"Removed"}).bind(Error).bind(&Lease.Id).bind(Lease.Epoch as i64).bind(Now as i64).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
        if Affected != 1 {
            return Err(Fault::New(
                "Memory.CleanupStale",
                "Cleanup lease has changed",
            ));
        }
        if Error.is_none() {
            let Lineage: String =
                sqlx::query_scalar("SELECT Lineage FROM MemoryGenerations WHERE Id=?")
                    .bind(&Lease.Id)
                    .fetch_one(&mut **Transaction)
                    .await
                    .map_err(Database)?;
            sqlx::query("DELETE FROM MemoryGenerationSources WHERE GenerationId=?")
                .bind(&Lease.Id)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
            let Pinned: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM MemoryQueries q JOIN MemoryGenerations g ON g.Id=q.GenerationId WHERE g.Lineage=? AND q.State='Ready')")
                .bind(&Lineage).fetch_one(&mut **Transaction).await.map_err(Database)?;
            if Shared(&mut Transaction, &Lease.Id).await? {
                // Chunks of superseded sources: no generation reads them, and
                // evidence of a superseded source is withheld.
                sqlx::query("DELETE FROM MemoryIndexChunks WHERE Lineage=? AND Source NOT IN (SELECT s.Source FROM MemoryGenerationSources s JOIN MemoryGenerations g ON g.Id=s.GenerationId WHERE g.Lineage=?)")
                    .bind(&Lineage).bind(&Lineage).execute(&mut **Transaction).await.map_err(Database)?;
            } else if Pinned {
                // Ready pages need immutable references, not derived vectors or
                // copied text. The retired manifest can never be republished.
                sqlx::query("UPDATE MemoryIndexChunks SET Body=json_object('Chunk',json_extract(Body,'$.Chunk')),Bytes=0 WHERE Lineage=? AND RowDigest IS NOT NULL").bind(&Lineage).execute(&mut **Transaction).await.map_err(Database)?;
            } else {
                sqlx::query("DELETE FROM MemoryIndexChunks WHERE Lineage=?")
                    .bind(&Lineage)
                    .execute(&mut **Transaction)
                    .await
                    .map_err(Database)?;
            }
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    pub async fn InvalidateMemoryIndex(&self, Snapshot: &IndexSnapshot) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Changed=sqlx::query("UPDATE MemoryGenerations SET State='Failed',ErrorCode='Memory.IndexCorrupt' WHERE Id=? AND State='Ready' AND Snapshot=?")
            .bind(&Snapshot.Target.Generation).bind(Encode(Snapshot)?).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
        if Changed > 0 {
            sqlx::query("UPDATE MemoryIndexSpaces SET Published=NULL WHERE Published=?")
                .bind(&Snapshot.Target.Generation)
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
            sqlx::query("UPDATE MemoryQueries SET State='Failed',LeaseEpoch=LeaseEpoch+1,LeaseUntil=0,ErrorCode='Memory.IndexCorrupt' WHERE GenerationId=? AND State IN ('Pending','Running')")
                .bind(&Snapshot.Target.Generation).execute(&mut **Transaction).await.map_err(Database)?;
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    pub(super) async fn WithRetirementStatus(
        &self,
        mut Builds: Vec<GenerationBuild>,
    ) -> Result<Vec<GenerationBuild>> {
        for Build in &mut Builds {
            if let Some(Row) = sqlx::query(
                "SELECT State,ErrorCode FROM MemoryIndexRetirements WHERE GenerationId=?",
            )
            .bind(&Build.Target.Generation)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)?
            {
                let State: String = Row.get("State");
                Build.State = match State.as_str() {
                    "Removed" => "Retired",
                    "Failed" => "Failed",
                    _ => "Retiring",
                }
                .into();
                Build.ErrorCode = Row.get("ErrorCode");
                Build.Snapshot = None;
            }
        }
        Ok(Builds)
    }
}
