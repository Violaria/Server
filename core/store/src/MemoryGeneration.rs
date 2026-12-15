use super::*;
use ArmillaryServerPorts::{
    MemoryChunks::SourceChunker, MemoryGeneration::*, MemoryIndexContracts::*,
};
use std::collections::BTreeSet;

fn Stale() -> Fault {
    Fault::New(
        "Memory.IndexStale",
        "Index lease, source epoch or desired generation has changed",
    )
}
pub(super) fn View(Row: &SqliteRow) -> Result<GenerationBuild> {
    Ok(GenerationBuild {
        Target: Decode(Row.get("Target"))?,
        Archive: Decode(Row.get("Archive"))?,
        WorkspaceId: Row.get("WorkspaceId"),
        Embedding: Row
            .get::<Option<String>, _>("Embedding")
            .map(|Value| Decode(&Value))
            .transpose()?,
        Watermark: Row.get::<i64, _>("Watermark") as u64,
        State: Row.get("State"),
        Attempt: Row.get::<i64, _>("Attempt") as u64,
        LeaseEpoch: Row.get::<i64, _>("LeaseEpoch") as u64,
        ErrorCode: Row.get("ErrorCode"),
        Snapshot: Row
            .get::<Option<String>, _>("Snapshot")
            .map(|Value| Decode(&Value))
            .transpose()?,
    })
}
pub(crate) async fn Leased(
    Transaction: &mut Transaction<'_, Sqlite>,
    Lease: &GenerationLease,
    Now: u64,
) -> Result<GenerationBuild> {
    let Row = sqlx::query("SELECT g.* FROM MemoryGenerations g JOIN MemoryIndexSpaces s ON s.Desired=g.Id WHERE g.Id=? AND g.State='Running' AND g.LeaseEpoch=? AND g.LeaseUntil>?")
        .bind(&Lease.Id).bind(Lease.Epoch as i64).bind(Now as i64).fetch_optional(&mut **Transaction).await.map_err(Database)?.ok_or_else(Stale)?;
    let Build = View(&Row)?;
    MemoryArchive::AuthorizeCurrent(Transaction, &Build.Archive, &Build.WorkspaceId).await?;
    let Invalid: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM MemoryGenerationSources s LEFT JOIN MemorySourceHeads h ON h.Authority=? AND h.SpaceId=? AND h.SourceId=s.SourceId WHERE s.GenerationId=? AND (h.SourceId IS NULL OR h.Deleted=1 OR h.Epoch<>json_extract(s.Source,'$.Epoch')))")
        .bind(&Build.Target.Space.Authority).bind(&Build.Target.Space.SpaceId).bind(&Lease.Id).fetch_one(&mut **Transaction).await.map_err(Database)?;
    if Invalid {
        return Err(Stale());
    }
    let Transferred: Vec<String> = sqlx::query_scalar("SELECT s.Source FROM MemoryGenerationSources s JOIN MemoryFederationSources m ON m.Authority=? AND m.SpaceId=? AND m.SourceId=s.SourceId WHERE s.GenerationId=?")
        .bind(&Build.Target.Space.Authority).bind(&Build.Target.Space.SpaceId).bind(&Lease.Id).fetch_all(&mut **Transaction).await.map_err(Database)?;
    for Body in Transferred {
        if !MemoryFederation::SourceUsable(Transaction, &Decode(&Body)?).await? {
            return Err(Fault::New(
                "Memory.Disconnected",
                "A transferred generation source is no longer authorized",
            ));
        }
    }
    Ok(Build)
}
fn Deadline(Now: u64, Duration: u64) -> Result<i64> {
    if !(crate::Limits::MemoryLeaseMinMs..=crate::Limits::MemoryLeaseMaxMs).contains(&Duration)
        || Now > ArmillaryServerPorts::Limits::ExactTimestampMs
    {
        return Err(Invalid("Invalid index lease deadline"));
    }
    Ok((Now + Duration) as i64)
}

/// What a generation is built from.
struct GenerationRequest<'a> {
    Archive: &'a MemoryArchiveDefinition,
    Workspace: &'a str,
    Operation: &'a str,
    Spec: &'a IndexSpec,
    Embedding: Option<&'a ResolvedCapability>,
}
/// Who asks for a generation.
#[derive(Clone, Copy)]
enum Admission<'a> {
    /// An operator: it begins a stored index of its own.
    Explicit,
    /// The Host, after the generation it expects to be the current one.
    Follow { Desired: Option<&'a str> },
}

impl Store {
    pub(crate) async fn RestoreMemoryIndexes(&self) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        sqlx::query("UPDATE MemoryGenerations SET State='Pending',Attempt=0,LeaseEpoch=LeaseEpoch+1,LeaseUntil=0,Snapshot=NULL,ErrorCode='Memory.IndexRestore' WHERE Id IN (SELECT Desired FROM MemoryIndexSpaces) AND State IN ('Pending','Running','Ready')").execute(&mut **Transaction).await.map_err(Database)?;
        sqlx::query("UPDATE MemoryIndexChunks SET Written=0")
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        sqlx::query("UPDATE MemoryQueries SET State='Failed',LeaseEpoch=LeaseEpoch+1,LeaseUntil=0,ErrorCode='Memory.IndexRestore' WHERE State IN ('Pending','Running')").execute(&mut **Transaction).await.map_err(Database)?;
        sqlx::query("UPDATE MemoryIndexSpaces SET Published=NULL")
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    /// Freeze current source heads and configuration in one SQLite transaction.
    /// Later collection remains visible as watermark lag; it cannot alter this build.
    pub async fn RequestMemoryGeneration(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        Operation: &str,
        Spec: &IndexSpec,
        Embedding: Option<&ResolvedCapability>,
    ) -> Result<GenerationBuild> {
        self.RequestMemoryGenerationInner(
            GenerationRequest {
                Archive,
                Workspace,
                Operation,
                Spec,
                Embedding,
            },
            Admission::Explicit,
        )
        .await
    }
    async fn RequestMemoryGenerationInner(
        &self,
        Request: GenerationRequest<'_>,
        Admission: Admission<'_>,
    ) -> Result<GenerationBuild> {
        let GenerationRequest {
            Archive,
            Workspace,
            Operation,
            Spec,
            Embedding,
        } = Request;
        Spec.Validate()?;
        if Operation.is_empty() || Operation.len() > 256 {
            return Err(Invalid("Invalid rebuild operation identity"));
        }
        match (&Spec.Embedding, Embedding) {
            (None, None) => {}
            (Some(Embedding), Some(Binding)) => Embedding.ValidateResolved(Binding)?,
            _ => {
                return Err(Invalid(
                    "Resolved embedding differs from index specification",
                ));
            }
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        MemoryArchive::AuthorizeCurrent(&mut Transaction, Archive, Workspace).await?;
        let mut Lineage = None;
        if let Admission::Follow { Desired: Expected } = Admission {
            let Row = sqlx::query(
                "SELECT s.Desired,g.Lineage,g.Target,g.ErrorCode FROM MemoryIndexSpaces s JOIN MemoryGenerations g ON g.Id=s.Desired WHERE s.Authority=? AND s.SpaceId=?",
            )
            .bind(&Archive.Identity.Authority)
            .bind(&Archive.Identity.SpaceId)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?;
            if Row
                .as_ref()
                .map(|Row| Row.get::<String, _>("Desired"))
                .as_deref()
                != Expected
            {
                return Err(Stale());
            }
            // The next generation continues the stored index of the current
            // one unless it is built differently or that index is damaged.
            if let Some(Row) = Row
                && Decode::<IndexTarget>(Row.get("Target"))?.Spec == *Spec
                && !Row
                    .get::<Option<String>, _>("ErrorCode")
                    .is_some_and(|Code| RebuildsIndex(&Code))
            {
                Lineage = Some(Row.get::<String, _>("Lineage"));
            }
        }
        let Hash =
            Digest(Encode(&json!([Archive, Workspace, Operation, Spec, Embedding]))?.as_bytes());
        if let Some(Row) = sqlx::query(
            "SELECT * FROM MemoryGenerations WHERE Authority=? AND SpaceId=? AND OperationId=?",
        )
        .bind(&Archive.Identity.Authority)
        .bind(&Archive.Identity.SpaceId)
        .bind(Operation)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?
        {
            if Row.get::<String, _>("RequestHash") != Hash {
                return Err(Fault::New(
                    "Memory.ReceiptConflict",
                    "Rebuild operation was used with different arguments",
                ));
            }
            let Result = View(&Row)?;
            let _Guard = Transaction.Commit().await.map_err(Database)?;
            return Ok(self.WithRetirementStatus(vec![Result]).await?.remove(0));
        }
        let Watermark: i64 = sqlx::query_scalar("SELECT COALESCE(MAX(Sequence),0) FROM MemorySourceChanges WHERE Authority=? AND SpaceId=?")
            .bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).fetch_one(&mut **Transaction).await.map_err(Database)?;
        let Sources: Vec<String> = sqlx::query_scalar("SELECT v.Body FROM MemorySourceHeads h JOIN MemorySourceVersions v USING(Authority,SpaceId,SourceId,Revision) WHERE h.Authority=? AND h.SpaceId=? AND h.Deleted=0 ORDER BY h.SourceId LIMIT ?")
            .bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId)
            // One row past the bound tells a full generation from an oversized one.
            .bind(crate::Limits::GenerationSources as i64 + 1).fetch_all(&mut **Transaction).await.map_err(Database)?;
        if Sources.len() > crate::Limits::GenerationSources {
            return Err(Invalid(format!(
                "Generation exceeds {} source limit",
                crate::Limits::GenerationSources
            )));
        }
        let Generation = Digest(Encode(&json!([Hash, Watermark]))?.as_bytes());
        let Target = IndexTarget {
            Space: Archive.Identity.clone(),
            Lineage: Lineage.clone(),
            Generation,
            Spec: Spec.clone(),
        };
        sqlx::query("UPDATE MemoryGenerations SET State='Cancelled',LeaseEpoch=LeaseEpoch+1,ErrorCode='Memory.GenerationReplaced' WHERE Authority=? AND SpaceId=? AND State IN ('Pending','Running')")
            .bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).execute(&mut **Transaction).await.map_err(Database)?;
        sqlx::query("INSERT INTO MemoryGenerations(Id,Authority,SpaceId,WorkspaceId,Archive,Target,Embedding,Watermark,OperationId,RequestHash,State,Lineage) VALUES(?,?,?,?,?,?,?,?,?,?,'Pending',?)")
            .bind(&Target.Generation).bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).bind(Workspace).bind(Encode(Archive)?).bind(Encode(&Target)?)
            .bind(Embedding.map(Encode).transpose()?).bind(Watermark).bind(Operation).bind(Hash).bind(Target.Lineage()).execute(&mut **Transaction).await.map_err(Database)?;
        // Sources the lineage already prepared keep their chunks as they are.
        let Shared: BTreeSet<String> = match &Lineage {
            Some(Lineage) => sqlx::query_scalar("SELECT DISTINCT s.Source FROM MemoryGenerationSources s JOIN MemoryGenerations g ON g.Id=s.GenerationId WHERE g.Lineage=? AND s.Prepared=1")
                .bind(Lineage).fetch_all(&mut **Transaction).await.map_err(Database)?.into_iter().collect(),
            None => BTreeSet::new(),
        };
        for Body in Sources {
            let Source: MemorySourceVersion = Decode(&Body)?;
            if !MemoryFederation::SourceUsable(&mut Transaction, &Source.Source).await? {
                continue;
            }
            let SourceRef = Encode(&Source.Source)?;
            // A new lineage copies what an earlier one prepared the same way:
            // the persisted rows with their vectors, never engine files.
            let Prior: Option<String> = if Shared.contains(&SourceRef) {
                None
            } else {
                sqlx::query_scalar("SELECT g.Lineage FROM MemoryGenerationSources s JOIN MemoryGenerations g ON g.Id=s.GenerationId WHERE g.Authority=? AND g.SpaceId=? AND s.Source=? AND s.Prepared=1 AND json_extract(g.Target,'$.Spec')=json(?) AND NOT EXISTS(SELECT 1 FROM MemoryIndexRetirements r WHERE r.GenerationId=g.Id) ORDER BY g.rowid DESC LIMIT 1")
                    .bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).bind(&SourceRef).bind(Encode(Spec)?).fetch_optional(&mut **Transaction).await.map_err(Database)?
            };
            sqlx::query("INSERT INTO MemoryGenerationSources(GenerationId,SourceId,Source,Prepared) VALUES(?,?,?,?)")
                .bind(&Target.Generation).bind(&Source.Source.SourceId).bind(&SourceRef).bind(Prior.is_some() || Shared.contains(&SourceRef)).execute(&mut **Transaction).await.map_err(Database)?;
            if let Some(Prior) = Prior {
                sqlx::query("INSERT OR IGNORE INTO MemoryIndexChunks(Lineage,Id,SourceId,Source,Body,Bytes,RowDigest,Written) SELECT ?,Id,SourceId,Source,Body,Bytes,RowDigest,0 FROM MemoryIndexChunks WHERE Lineage=? AND Source=?")
                    .bind(Target.Lineage()).bind(Prior).bind(&SourceRef).execute(&mut **Transaction).await.map_err(Database)?;
            }
        }
        let (Count, Bytes): (i64,i64) = sqlx::query_as("SELECT COUNT(CASE WHEN RowDigest IS NOT NULL THEN 1 END),COALESCE(SUM(Bytes),0) FROM MemoryGenerationChunks WHERE GenerationId=?").bind(&Target.Generation).fetch_one(&mut **Transaction).await.map_err(Database)?;
        if Count as usize > ArmillaryServerPorts::Limits::MemoryIndexRows
            || Bytes as usize > crate::Limits::GenerationStagedBytes
        {
            return Err(Fault::New(
                "Memory.IndexQuota",
                "Reused generation exceeds staging limits",
            ));
        }
        sqlx::query("INSERT INTO MemoryIndexSpaces(Authority,SpaceId,Desired) VALUES(?,?,?) ON CONFLICT(Authority,SpaceId) DO UPDATE SET Desired=excluded.Desired")
            .bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).bind(&Target.Generation).execute(&mut **Transaction).await.map_err(Database)?;
        let Row = sqlx::query("SELECT * FROM MemoryGenerations WHERE Id=?")
            .bind(&Target.Generation)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        let Result = View(&Row)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Result)
    }
    /// Brings the index of an archive in line with its configuration: builds the
    /// first generation once there is something to index, and a new one when
    /// the configuration or the embedding it names has changed. An explicit
    /// rebuild that chose other settings holds until the archive is revised.
    pub async fn EnsureMemoryIndex(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        Spec: &IndexSpec,
        Embedding: Option<&ResolvedCapability>,
    ) -> Result<Option<GenerationBuild>> {
        let Row = sqlx::query("SELECT g.* FROM MemoryIndexSpaces s JOIN MemoryGenerations g ON g.Id=s.Desired WHERE s.Authority=? AND s.SpaceId=?")
            .bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId)
            .fetch_optional(&self.Pool).await.map_err(Database)?;
        let Current = Row.as_ref().map(View).transpose()?;
        match &Current {
            None => {
                let Sources: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM MemorySourceHeads WHERE Authority=? AND SpaceId=? AND Deleted=0)")
                    .bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId)
                    .fetch_one(&self.Pool).await.map_err(Database)?;
                if !Sources {
                    return Ok(None);
                }
            }
            Some(Build) => {
                if Build.Target.Spec == *Spec {
                    return Ok(None);
                }
                // The same configuration under another fingerprint: the model
                // or the driver it names was replaced.
                let Configured = |Spec: &IndexSpec| {
                    let mut Spec = Spec.clone();
                    if let Some(Embedding) = &mut Spec.Embedding {
                        Embedding.Fingerprint.clear();
                    }
                    Spec
                };
                if Configured(&Build.Target.Spec) != Configured(Spec)
                    && Build.Archive.Revision >= Archive.Revision
                {
                    return Ok(None);
                }
            }
        }
        let Desired = Current
            .as_ref()
            .map(|Build| Build.Target.Generation.as_str());
        let Operation = format!(
            "follow:{}",
            Digest(Encode(&json!([Desired, Archive.Revision, Spec]))?.as_bytes())
        );
        match self
            .RequestMemoryGenerationInner(
                GenerationRequest {
                    Archive,
                    Workspace,
                    Operation: &Operation,
                    Spec,
                    Embedding,
                },
                Admission::Follow { Desired },
            )
            .await
        {
            Ok(Build) => Ok(Some(Build)),
            Err(Error) if Error.Code == "Memory.IndexStale" => Ok(None),
            Err(Error) => Err(Error),
        }
    }
    /// Builds the next generation of an index whose archive has changed, or
    /// whose stored data was found damaged. A newer explicit rebuild wins the
    /// admission race; a cancelled build stays as the operator left it.
    pub async fn FollowMemorySourceChanges(&self) -> Result<Option<GenerationBuild>> {
        let Row = sqlx::query("SELECT g.*, (SELECT COALESCE(MAX(Sequence),0) FROM MemorySourceChanges c WHERE c.Authority=g.Authority AND c.SpaceId=g.SpaceId) AS SourceWatermark FROM MemoryIndexSpaces s JOIN MemoryGenerations g ON g.Id=s.Desired WHERE g.State IN ('Ready','Failed') AND (g.ErrorCode='Memory.IndexCorrupt' OR g.Watermark<(SELECT MAX(Sequence) FROM MemorySourceChanges c WHERE c.Authority=g.Authority AND c.SpaceId=g.SpaceId)) ORDER BY g.ErrorCode IS NOT NULL,g.rowid LIMIT 1").fetch_optional(&self.Pool).await.map_err(Database)?;
        let Some(Row) = Row else {
            return Ok(None);
        };
        let Build = View(&Row)?;
        let Watermark: i64 = Row.get("SourceWatermark");
        let Operation = format!(
            "follow:{}",
            Digest(Encode(&json!([Build.Target.Generation, Watermark]))?.as_bytes())
        );
        match self
            .RequestMemoryGenerationInner(
                GenerationRequest {
                    Archive: &Build.Archive,
                    Workspace: &Build.WorkspaceId,
                    Operation: &Operation,
                    Spec: &Build.Target.Spec,
                    Embedding: Build.Embedding.as_ref(),
                },
                Admission::Follow {
                    Desired: Some(&Build.Target.Generation),
                },
            )
            .await
        {
            Ok(Next) => Ok(Some(Next)),
            Err(Error) if Error.Code == "Memory.IndexStale" => Ok(None),
            Err(Error) => {
                let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
                sqlx::query("UPDATE MemoryGenerations SET ErrorCode=? WHERE Id=? AND ErrorCode IS NOT ? AND Id IN (SELECT Desired FROM MemoryIndexSpaces)").bind(&Error.Code).bind(&Build.Target.Generation).bind(&Error.Code).execute(&mut **Transaction).await.map_err(Database)?;
                Transaction.Commit().await.map_err(Database)?;
                Err(Error)
            }
        }
    }
    pub async fn ClaimMemoryGeneration(
        &self,
        Now: u64,
        Duration: u64,
    ) -> Result<Option<GenerationLease>> {
        let Until = Deadline(Now, Duration)?;
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        sqlx::query("UPDATE MemoryGenerations SET State='Failed',ErrorCode='Memory.IndexAttempts' WHERE State='Running' AND LeaseUntil<=? AND Attempt>=5").bind(Now as i64).execute(&mut **Transaction).await.map_err(Database)?;
        let Row = sqlx::query("SELECT g.Id,g.LeaseEpoch FROM MemoryGenerations g JOIN MemoryIndexSpaces s ON s.Desired=g.Id WHERE g.State IN ('Pending','Running') AND g.LeaseUntil<=? ORDER BY g.rowid LIMIT 1")
            .bind(Now as i64).fetch_optional(&mut **Transaction).await.map_err(Database)?;
        let Result = if let Some(Row) = Row {
            let Id: String = Row.get("Id");
            let Epoch = Row.get::<i64, _>("LeaseEpoch") + 1;
            sqlx::query("UPDATE MemoryGenerations SET State='Running',Attempt=Attempt+1,LeaseEpoch=?,LeaseUntil=?,ErrorCode=NULL WHERE Id=?").bind(Epoch).bind(Until).bind(&Id).execute(&mut **Transaction).await.map_err(Database)?;
            Some(GenerationLease {
                Id,
                Epoch: Epoch as u64,
            })
        } else {
            None
        };
        Transaction.Commit().await.map_err(Database)?;
        Ok(Result)
    }
    pub async fn RenewMemoryGeneration(
        &self,
        Lease: &GenerationLease,
        Now: u64,
        Duration: u64,
    ) -> Result<GenerationBuild> {
        let Until = Deadline(Now, Duration)?;
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Build = Leased(&mut Transaction, Lease, Now).await?;
        sqlx::query("UPDATE MemoryGenerations SET LeaseUntil=? WHERE Id=?")
            .bind(Until)
            .bind(&Lease.Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Build)
    }
    pub async fn NextGenerationSource(
        &self,
        Lease: &GenerationLease,
        Now: u64,
    ) -> Result<Option<MemorySourceDocument>> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Build = Leased(&mut Transaction, Lease, Now).await?;
        let Row = sqlx::query("SELECT v.Body,v.Content FROM MemoryGenerationSources s JOIN MemorySourceVersions v ON v.Authority=? AND v.SpaceId=? AND v.SourceId=s.SourceId AND v.Revision=json_extract(s.Source,'$.Revision') WHERE s.GenerationId=? AND s.Prepared=0 ORDER BY s.SourceId LIMIT 1")
            .bind(&Build.Target.Space.Authority).bind(&Build.Target.Space.SpaceId).bind(&Lease.Id).fetch_optional(&mut *Transaction).await.map_err(Database)?;
        Row.map(|Row| {
            Ok(MemorySourceDocument {
                Version: Decode(Row.get("Body"))?,
                Content: Row.get("Content"),
            })
        })
        .transpose()
    }
    /// Rows are accepted only when they equal the plan `chunker` derives from
    /// the authoritative source, so the caller passes the chunker it built them with.
    pub async fn PrepareGenerationSource(
        &self,
        Lease: &GenerationLease,
        Now: u64,
        Document: &MemorySourceDocument,
        Rows: &[IndexRow],
        Chunker: &dyn SourceChunker,
    ) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Build = Leased(&mut Transaction, Lease, Now).await?;
        let SourceRef = Encode(&Document.Version.Source)?;
        let Source: Option<String> = sqlx::query_scalar(
            "SELECT Source FROM MemoryGenerationSources WHERE GenerationId=? AND SourceId=?",
        )
        .bind(&Lease.Id)
        .bind(&Document.Version.Source.SourceId)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?;
        if Source
            .map(|Encoded| Decode::<MemorySourceRef>(&Encoded))
            .transpose()?
            != Some(Document.Version.Source.clone())
        {
            return Err(Stale());
        }
        let Stored: String = sqlx::query_scalar("SELECT Body FROM MemorySourceVersions WHERE Authority=? AND SpaceId=? AND SourceId=? AND Revision=?")
            .bind(&Build.Target.Space.Authority).bind(&Build.Target.Space.SpaceId).bind(&Document.Version.Source.SourceId)
            .bind(Document.Version.Source.Revision as i64).fetch_one(&mut **Transaction).await.map_err(Database)?;
        if Decode::<MemorySourceVersion>(&Stored)? != Document.Version {
            return Err(Invalid(
                "Prepared metadata differs from authoritative source version",
            ));
        }
        let Plan = Chunker.Chunk(Document, &Build.Target.Spec.Chunking)?;
        if Plan.Chunks.len() != Rows.len() {
            return Err(Invalid(
                "Prepared chunks differ from deterministic source plan",
            ));
        }
        for (Row, Chunk) in Rows.iter().zip(&Plan.Chunks) {
            Row.Validate(&Build.Target)?;
            if Row.Chunk != Chunk.Reference
                || Row.Text != Chunk.Text
                || Row.Actor != Document.Version.Actor
                || Row.Kind != Document.Version.Provenance.Kind
            {
                return Err(Invalid(
                    "Prepared row differs from original source evidence",
                ));
            }
        }
        let Existing: Vec<(String, String)> = sqlx::query_as("SELECT Id,RowDigest FROM MemoryGenerationChunks WHERE GenerationId=? AND SourceId=? AND RowDigest IS NOT NULL ORDER BY Id")
            .bind(&Lease.Id).bind(&Document.Version.Source.SourceId).fetch_all(&mut **Transaction).await.map_err(Database)?;
        let Prepared: bool = sqlx::query_scalar(
            "SELECT Prepared FROM MemoryGenerationSources WHERE GenerationId=? AND SourceId=?",
        )
        .bind(&Lease.Id)
        .bind(&Document.Version.Source.SourceId)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
        let mut Hashes: Vec<_> = Rows
            .iter()
            .map(|Row| (Row.Chunk.Id.clone(), Row.Digest()))
            .collect();
        Hashes.sort();
        if Prepared {
            return if Existing == Hashes {
                Ok(())
            } else {
                Err(Invalid(
                    "Prepared source cannot be replaced by resampled vectors",
                ))
            };
        }
        let (Count, Bytes): (i64, i64) = sqlx::query_as("SELECT COUNT(CASE WHEN RowDigest IS NOT NULL THEN 1 END),COALESCE(SUM(Bytes),0) FROM MemoryGenerationChunks WHERE GenerationId=?").bind(&Lease.Id).fetch_one(&mut **Transaction).await.map_err(Database)?;
        let Encoded: Vec<_> = Rows
            .iter()
            .map(|Row| Ok((&Row.Chunk.Id, Encode(Row)?, Some(Row.Digest()))))
            .chain(
                Plan.Parents
                    .iter()
                    .map(|Parent| Ok((&Parent.Id, Encode(Parent)?, None))),
            )
            .collect::<Result<_>>()?;
        if Count as usize + Rows.len() > ArmillaryServerPorts::Limits::MemoryIndexRows
            || Bytes as usize
                + Encoded
                    .iter()
                    .map(|(_, Bytes, _)| Bytes.len())
                    .sum::<usize>()
                > crate::Limits::GenerationStagedBytes
        {
            return Err(Fault::New(
                "Memory.IndexQuota",
                "Generation exceeds row or staged-byte limit",
            ));
        }
        for (Id, Body, Hash) in Encoded {
            sqlx::query("INSERT INTO MemoryIndexChunks(Lineage,Id,SourceId,Source,Body,Bytes,RowDigest) VALUES(?,?,?,?,?,?,?)")
                .bind(Build.Target.Lineage()).bind(Id).bind(&Document.Version.Source.SourceId).bind(&SourceRef).bind(&Body).bind(Body.len() as i64).bind(Hash).execute(&mut **Transaction).await.map_err(Database)?;
        }
        sqlx::query(
            "UPDATE MemoryGenerationSources SET Prepared=1 WHERE GenerationId=? AND SourceId=?",
        )
        .bind(&Lease.Id)
        .bind(&Document.Version.Source.SourceId)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    pub async fn GenerationBatch(
        &self,
        Lease: &GenerationLease,
        Now: u64,
    ) -> Result<Vec<IndexRow>> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        Leased(&mut Transaction, Lease, Now).await?;
        let Bodies: Vec<String> = sqlx::query_scalar("SELECT Body FROM MemoryGenerationChunks WHERE GenerationId=? AND RowDigest IS NOT NULL AND Written=0 ORDER BY Id LIMIT 64")
            .bind(&Lease.Id).fetch_all(&mut *Transaction).await.map_err(Database)?;
        let mut Bytes = 0;
        let mut Out = Vec::new();
        for Body in Bodies {
            let Row: IndexRow = Decode(&Body)?;
            let Size = Body.len();
            if Bytes + Size > ArmillaryServerPorts::Limits::MemoryIndexBatchBytes {
                break;
            }
            Bytes += Size;
            Out.push(Row);
        }
        Ok(Out)
    }
    pub async fn AcknowledgeGenerationBatch(
        &self,
        Lease: &GenerationLease,
        Now: u64,
        Rows: &[IndexRow],
    ) -> Result<()> {
        if Rows.is_empty() || Rows.len() > ArmillaryServerPorts::Limits::MemoryIndexBatchRows {
            return Err(Invalid("Invalid acknowledgement batch size"));
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Build = Leased(&mut Transaction, Lease, Now).await?;
        for Row in Rows {
            let Changed = sqlx::query(
                "UPDATE MemoryIndexChunks SET Written=1 WHERE Lineage=? AND Id=? AND RowDigest=?",
            )
            .bind(Build.Target.Lineage())
            .bind(&Row.Chunk.Id)
            .bind(Row.Digest())
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?
            .rows_affected();
            if Changed != 1 {
                return Err(Invalid("Acknowledgement differs from staged evidence"));
            }
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    /// The chunks a prepared generation consists of, whether or not the index
    /// holds them yet.
    pub async fn PlannedManifest(
        &self,
        Lease: &GenerationLease,
        Now: u64,
    ) -> Result<Vec<(String, String)>> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        Leased(&mut Transaction, Lease, Now).await?;
        sqlx::query_as("SELECT Id,RowDigest FROM MemoryGenerationChunks WHERE GenerationId=? AND RowDigest IS NOT NULL ORDER BY Id").bind(&Lease.Id).fetch_all(&mut *Transaction).await.map_err(Database)
    }
    /// Records which chunks of a generation the index holds, so that only the
    /// others are written.
    pub async fn MarkGenerationStored(
        &self,
        Lease: &GenerationLease,
        Now: u64,
        Stored: &[String],
    ) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Build = Leased(&mut Transaction, Lease, Now).await?;
        let Stored: BTreeSet<&str> = Stored.iter().map(String::as_str).collect();
        let Marks: Vec<(String, i64)> = sqlx::query_as("SELECT Id,Written FROM MemoryGenerationChunks WHERE GenerationId=? AND RowDigest IS NOT NULL")
            .bind(&Lease.Id).fetch_all(&mut **Transaction).await.map_err(Database)?;
        for (Id, Written) in Marks {
            let Holds = Stored.contains(Id.as_str());
            if Holds != (Written != 0) {
                sqlx::query("UPDATE MemoryIndexChunks SET Written=? WHERE Lineage=? AND Id=?")
                    .bind(Holds)
                    .bind(Build.Target.Lineage())
                    .bind(&Id)
                    .execute(&mut **Transaction)
                    .await
                    .map_err(Database)?;
            }
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    pub async fn GenerationManifest(
        &self,
        Lease: &GenerationLease,
        Now: u64,
    ) -> Result<Vec<(String, String)>> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        Leased(&mut Transaction, Lease, Now).await?;
        let Pending: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM MemoryGenerationSources WHERE GenerationId=? AND Prepared=0) OR EXISTS(SELECT 1 FROM MemoryGenerationChunks WHERE GenerationId=? AND RowDigest IS NOT NULL AND Written=0)")
            .bind(&Lease.Id).bind(&Lease.Id).fetch_one(&mut *Transaction).await.map_err(Database)?;
        if Pending {
            return Err(Invalid(
                "Generation contains incomplete source or index work",
            ));
        }
        sqlx::query_as("SELECT Id,RowDigest FROM MemoryGenerationChunks WHERE GenerationId=? AND RowDigest IS NOT NULL ORDER BY Id").bind(&Lease.Id).fetch_all(&mut *Transaction).await.map_err(Database)
    }
    pub async fn PublishMemoryGeneration(
        &self,
        Lease: &GenerationLease,
        Now: u64,
        Snapshot: &IndexSnapshot,
    ) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Build = Leased(&mut Transaction, Lease, Now).await?;
        let Pending: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM MemoryGenerationSources WHERE GenerationId=? AND Prepared=0) OR EXISTS(SELECT 1 FROM MemoryGenerationChunks WHERE GenerationId=? AND RowDigest IS NOT NULL AND Written=0)")
            .bind(&Lease.Id).bind(&Lease.Id).fetch_one(&mut **Transaction).await.map_err(Database)?;
        let Manifest: BTreeMap<String, String> = sqlx::query_as::<_, (String, String)>("SELECT Id,RowDigest FROM MemoryGenerationChunks WHERE GenerationId=? AND RowDigest IS NOT NULL ORDER BY Id").bind(&Lease.Id).fetch_all(&mut **Transaction).await.map_err(Database)?.into_iter().collect();
        if Pending
            || Snapshot.Target != Build.Target
            || Snapshot.Rows != Manifest.len() as u64
            || Snapshot.Version == 0
            || Snapshot.ManifestDigest != Digest(Encode(&Manifest)?.as_bytes())
        {
            return Err(Invalid(
                "Engine snapshot does not match completed generation manifest",
            ));
        }
        sqlx::query(
            "UPDATE MemoryGenerations SET State='Ready',Snapshot=?,LeaseUntil=0 WHERE Id=?",
        )
        .bind(Encode(Snapshot)?)
        .bind(&Lease.Id)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
        sqlx::query("UPDATE MemoryIndexSpaces SET Published=? WHERE Desired=?")
            .bind(&Lease.Id)
            .bind(&Lease.Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        MemoryIndexMaintenance::Retire(
            &mut Transaction,
            &Build.Target.Space,
            &["Pending", "Running"],
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    /// Records a build that failed. One that can succeed is claimed again after
    /// a growing wait; any other ends and waits for the archive to change.
    pub async fn FailMemoryGeneration(
        &self,
        Lease: &GenerationLease,
        Code: &str,
        Now: u64,
    ) -> Result<()> {
        if Code.len() > 128
            || !Code
                .bytes()
                .all(|Byte| Byte.is_ascii_alphanumeric() || b"._-".contains(&Byte))
        {
            return Err(Invalid("Invalid generation error code"));
        }
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Attempt: Option<i64> =
            sqlx::query_scalar("SELECT Attempt FROM MemoryGenerations WHERE Id=?")
                .bind(&Lease.Id)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?;
        let (State, Code, Until) = match BuildFailure(
            Code,
            match Attempt {
                Some(Explicit) => Explicit,
                // A first attempt has no prior failures.
                None => 0,
            } as u64,
        ) {
            BuildFailure::Retry(Wait) => ("Pending", Code.to_owned(), Now.saturating_add(Wait)),
            BuildFailure::End(Code) => ("Failed", Code, 0),
        };
        sqlx::query("UPDATE MemoryGenerations SET State=?,ErrorCode=?,LeaseUntil=? WHERE Id=? AND State='Running' AND LeaseEpoch=?")
            .bind(State).bind(Code).bind(Until as i64).bind(&Lease.Id).bind(Lease.Epoch as i64).execute(&mut **Transaction).await.map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    pub async fn MemoryGenerations(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
    ) -> Result<Vec<GenerationBuild>> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        MemoryArchive::AuthorizeCurrent(&mut Transaction, Archive, Workspace).await?;
        let Builds = sqlx::query("SELECT * FROM MemoryGenerations WHERE Authority=? AND SpaceId=? ORDER BY rowid DESC LIMIT 100")
            .bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).fetch_all(&mut *Transaction).await.map_err(Database)?.iter().map(View).collect::<Result<Vec<_>>>()?;
        Transaction.commit().await.map_err(Database)?;
        self.WithRetirementStatus(Builds).await
    }
    pub async fn RetryMemoryGeneration(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        Id: &str,
        Epoch: u64,
    ) -> Result<GenerationBuild> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        MemoryArchive::AuthorizeCurrent(&mut Transaction, Archive, Workspace).await?;
        let Changed = sqlx::query("UPDATE MemoryGenerations SET State='Pending',Attempt=0,LeaseEpoch=LeaseEpoch+1,LeaseUntil=0,ErrorCode=NULL WHERE Id=? AND Authority=? AND SpaceId=? AND (State='Failed' OR (State='Pending' AND LeaseUntil>0)) AND LeaseEpoch=? AND Id IN (SELECT Desired FROM MemoryIndexSpaces WHERE Authority=? AND SpaceId=?)")
            .bind(Id).bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).bind(Epoch as i64)
            .bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
        if Changed != 1 {
            return Err(Stale());
        }
        let Row = sqlx::query("SELECT * FROM MemoryGenerations WHERE Id=?")
            .bind(Id)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        let Result = View(&Row)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Result)
    }
    pub async fn CancelMemoryGeneration(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        Id: &str,
        Epoch: u64,
    ) -> Result<GenerationBuild> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        MemoryArchive::AuthorizeCurrent(&mut Transaction, Archive, Workspace).await?;
        let Changed = sqlx::query("UPDATE MemoryGenerations SET State='Cancelled',LeaseEpoch=LeaseEpoch+1,LeaseUntil=0 WHERE Id=? AND Authority=? AND SpaceId=? AND State IN ('Pending','Running','Failed') AND LeaseEpoch=?")
            .bind(Id).bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).bind(Epoch as i64).execute(&mut **Transaction).await.map_err(Database)?.rows_affected();
        if Changed != 1 {
            return Err(Stale());
        }
        let Row = sqlx::query("SELECT * FROM MemoryGenerations WHERE Id=?")
            .bind(Id)
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        let Result = View(&Row)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Result)
    }
    pub async fn PublishedMemoryGeneration(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
    ) -> Result<Option<GenerationBuild>> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        MemoryArchive::AuthorizeCurrent(&mut Transaction, Archive, Workspace).await?;
        sqlx::query("SELECT g.* FROM MemoryIndexSpaces s JOIN MemoryGenerations g ON g.Id=s.Published WHERE s.Authority=? AND s.SpaceId=? AND g.State='Ready'")
            .bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).fetch_optional(&mut *Transaction).await.map_err(Database)?.as_ref().map(View).transpose()
    }
}
