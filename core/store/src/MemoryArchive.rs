use super::*;
use ArmillaryServerPorts::MemoryArchiveAccess::{self, MemoryArchive};

pub(super) async fn CheckPublication(
    Transaction: &mut Transaction<'_, Sqlite>,
    Space: &MemoryArchiveDefinition,
) -> Result<()> {
    ValidateDocument("MemoryArchiveDefinition", &json!(Space))
        .map_err(MemoryArchiveAccess::Invalid)?;
    if Space.MaxSourceBytes > Space.MaxTotalBytes {
        return Err(MemoryArchiveAccess::Invalid(
            "Source limit exceeds archive limit",
        ));
    }
    let Previous: Option<String> = sqlx::query_scalar("SELECT Body FROM Configs WHERE Kind='MemoryArchives' AND Id=? ORDER BY Revision DESC LIMIT 1")
        .bind(&Space.Id).fetch_optional(&mut **Transaction).await.map_err(Database)?;
    if let Some(Previous) = Previous {
        let Previous: MemoryArchiveDefinition = Decode(&Previous)?;
        if Previous.Identity != Space.Identity || Previous.Scope != Space.Scope {
            return Err(MemoryArchiveAccess::Invalid(
                "Archive identity and scope cannot change across configuration revisions",
            ));
        }
    }
    let Duplicate: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Configs WHERE Kind='MemoryArchives' AND Id<>? AND json_extract(Body,'$.Identity.Authority')=? AND json_extract(Body,'$.Identity.SpaceId')=?)")
        .bind(&Space.Id).bind(&Space.Identity.Authority).bind(&Space.Identity.SpaceId).fetch_one(&mut **Transaction).await.map_err(Database)?;
    if Duplicate {
        return Err(MemoryArchiveAccess::Invalid(
            "Archive identity already has a canonical configuration",
        ));
    }
    Ok(())
}

/// A pinned recipe is not an enduring permission grant. Registered archives
/// always recheck current authoritative ACL and quota ceilings in the same
/// transaction as the read/write. Unregistered spaces are for internal adapters.
pub(super) async fn AuthorizeCurrent(
    Transaction: &mut Transaction<'_, Sqlite>,
    Space: &MemoryArchiveDefinition,
    Workspace: &str,
) -> Result<MemoryArchiveDefinition> {
    MemoryArchiveAccess::Authorize(Space, Workspace)?;
    let Current: Option<String> = sqlx::query_scalar("SELECT Body FROM Configs WHERE Kind='MemoryArchives' AND json_extract(Body,'$.Identity.Authority')=? AND json_extract(Body,'$.Identity.SpaceId')=? ORDER BY Revision DESC LIMIT 1")
        .bind(&Space.Identity.Authority).bind(&Space.Identity.SpaceId).fetch_optional(&mut **Transaction).await.map_err(Database)?;
    let mut Effective = Space.clone();
    if let Some(Current) = Current {
        let Current: MemoryArchiveDefinition = Decode(&Current)?;
        if Current.Id != Space.Id || Current.Scope != Space.Scope {
            return Err(MemoryArchiveAccess::Invalid(
                "Archive authority differs from canonical configuration",
            ));
        }
        MemoryArchiveAccess::Authorize(&Current, Workspace)?;
        Effective.MaxSourceBytes = Effective.MaxSourceBytes.min(Current.MaxSourceBytes);
        Effective.MaxTotalBytes = Effective.MaxTotalBytes.min(Current.MaxTotalBytes);
        Effective.MaxVersions = Effective.MaxVersions.min(Current.MaxVersions);
    }
    Ok(Effective)
}

fn Conflict() -> Fault {
    Fault::New(
        "Memory.RevisionConflict",
        "Original source revision has changed",
    )
}

fn NextRevision(Value: u64) -> Result<u64> {
    Value
        .checked_add(1)
        .filter(|Next| *Next <= ArmillaryServerPorts::Limits::ExactInteger)
        .ok_or_else(|| MemoryArchiveAccess::Invalid("Source version is exhausted"))
}

pub(super) async fn Head(
    Transaction: &mut Transaction<'_, Sqlite>,
    Space: &MemorySpaceIdentity,
    SourceId: &str,
) -> Result<Option<MemorySourceVersion>> {
    let Body: Option<String> = sqlx::query_scalar(
        "SELECT v.Body FROM MemorySourceHeads h JOIN MemorySourceVersions v
         USING(Authority,SpaceId,SourceId,Revision)
         WHERE h.Authority=? AND h.SpaceId=? AND h.SourceId=?",
    )
    .bind(&Space.Authority)
    .bind(&Space.SpaceId)
    .bind(SourceId)
    .fetch_optional(&mut **Transaction)
    .await
    .map_err(Database)?;
    Body.map(|Encoded| Decode(&Encoded)).transpose()
}

async fn Receipt(
    Transaction: &mut Transaction<'_, Sqlite>,
    Space: &MemorySpaceIdentity,
    OperationId: &str,
    Hash: &str,
) -> Result<Option<MemorySourceVersion>> {
    let Row = sqlx::query(
        "SELECT r.RequestHash,v.Body FROM MemorySourceReceipts r
         JOIN MemorySourceVersions v USING(Authority,SpaceId,SourceId,Revision)
         WHERE r.Authority=? AND r.SpaceId=? AND r.OperationId=?",
    )
    .bind(&Space.Authority)
    .bind(&Space.SpaceId)
    .bind(OperationId)
    .fetch_optional(&mut **Transaction)
    .await
    .map_err(Database)?;
    match Row {
        None => Ok(None),
        Some(Row) if Row.get::<String, _>("RequestHash") == Hash => {
            Decode(Row.get("Body")).map(Some)
        }
        Some(_) => Err(Fault::New(
            "Memory.ReceiptConflict",
            "Source operation key was used with different arguments",
        )),
    }
}

async fn CheckQuota(
    Transaction: &mut Transaction<'_, Sqlite>,
    Space: &MemoryArchiveDefinition,
    AdditionalBytes: u64,
) -> Result<()> {
    let (Versions, Bytes): (i64, i64) = sqlx::query_as(
        "SELECT COUNT(*),COALESCE(SUM(Bytes),0) FROM MemorySourceVersions WHERE Authority=? AND SpaceId=?",
    ).bind(&Space.Identity.Authority).bind(&Space.Identity.SpaceId)
        .fetch_one(&mut **Transaction).await.map_err(Database)?;
    if Versions as u64 >= Space.MaxVersions
        || (Bytes as u64).saturating_add(AdditionalBytes) > Space.MaxTotalBytes
    {
        return Err(Fault::New(
            "Memory.Quota",
            "Archive retention exceeds configured limits",
        ));
    }
    Ok(())
}

async fn CommitVersion(
    Transaction: &mut Transaction<'_, Sqlite>,
    Version: &MemorySourceVersion,
    Content: Option<&str>,
    OperationId: &str,
    Hash: &str,
) -> Result<()> {
    let Source = &Version.Source;
    sqlx::query(
        "INSERT INTO MemorySourceHeads(Authority,SpaceId,SourceId,Revision,Epoch,Deleted)
         VALUES(?,?,?,?,?,?) ON CONFLICT(Authority,SpaceId,SourceId) DO UPDATE SET
         Revision=excluded.Revision,Epoch=excluded.Epoch,Deleted=excluded.Deleted",
    )
    .bind(&Source.Space.Authority)
    .bind(&Source.Space.SpaceId)
    .bind(&Source.SourceId)
    .bind(Source.Revision as i64)
    .bind(Source.Epoch as i64)
    .bind(Version.State == MemorySourceState::Deleted)
    .execute(&mut **Transaction)
    .await
    .map_err(Database)?;
    sqlx::query(
        "INSERT INTO MemorySourceVersions(Authority,SpaceId,SourceId,Revision,Bytes,Body,Content) VALUES(?,?,?,?,?,?,?)",
    ).bind(&Source.Space.Authority).bind(&Source.Space.SpaceId).bind(&Source.SourceId)
        .bind(Source.Revision as i64).bind(Version.Bytes as i64).bind(Encode(Version)?).bind(Content)
        .execute(&mut **Transaction).await.map_err(Database)?;
    sqlx::query(
        "INSERT INTO MemorySourceReceipts(Authority,SpaceId,OperationId,RequestHash,SourceId,Revision) VALUES(?,?,?,?,?,?)",
    ).bind(&Source.Space.Authority).bind(&Source.Space.SpaceId).bind(OperationId)
        .bind(Hash).bind(&Source.SourceId).bind(Source.Revision as i64)
        .execute(&mut **Transaction).await.map_err(Database)?;
    sqlx::query(
        "INSERT INTO MemorySourceChanges(Authority,SpaceId,SourceId,Revision) VALUES(?,?,?,?)",
    )
    .bind(&Source.Space.Authority)
    .bind(&Source.Space.SpaceId)
    .bind(&Source.SourceId)
    .bind(Source.Revision as i64)
    .execute(&mut **Transaction)
    .await
    .map_err(Database)?;
    Ok(())
}

pub(super) async fn WriteTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Space: &MemoryArchiveDefinition,
    Workspace: &str,
    Input: &MemorySourceWrite,
) -> Result<MemorySourceVersion> {
    let Effective = AuthorizeCurrent(Transaction, Space, Workspace).await?;
    MemoryArchiveAccess::ValidateWrite(&Effective, Input)?;
    let Hash = Digest(
        Encode(&json!({"Kind":"Write","Space":Space,"Workspace":Workspace,"Input":Input}))?
            .as_bytes(),
    );
    if let Some(Result) = Receipt(Transaction, &Space.Identity, &Input.OperationId, &Hash).await? {
        return Ok(Result);
    }
    let Previous = Head(Transaction, &Space.Identity, &Input.SourceId).await?;
    let Revision = Previous.as_ref().map_or(0, |Value| Value.Source.Revision);
    if Revision != Input.ExpectedRevision {
        return Err(Conflict());
    }
    CheckQuota(Transaction, &Effective, Input.Content.len() as u64).await?;
    let Result = MemorySourceVersion {
        Source: MemorySourceRef {
            Space: Space.Identity.clone(),
            SourceId: Input.SourceId.clone(),
            Revision: NextRevision(Revision)?,
            Epoch: Previous.as_ref().map_or(1, |Value| Value.Source.Epoch),
            Digest: Digest(Input.Content.as_bytes()),
        },
        State: MemorySourceState::Active,
        Actor: Input.Actor.clone(),
        Provenance: Input.Provenance.clone(),
        MediaType: Input.MediaType.clone(),
        Bytes: Input.Content.len() as u64,
        LaterProvenances: None,
        Entry: None,
    };
    CommitVersion(
        Transaction,
        &Result,
        Some(&Input.Content),
        &Input.OperationId,
        &Hash,
    )
    .await?;
    Ok(Result)
}

#[async_trait]
impl MemoryArchive for Store {
    async fn WriteSource(
        &self,
        Space: &MemoryArchiveDefinition,
        Workspace: &str,
        Input: &MemorySourceWrite,
    ) -> Result<MemorySourceVersion> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Result = WriteTransaction(&mut Transaction, Space, Workspace, Input).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Result)
    }

    async fn DeleteSource(
        &self,
        Space: &MemoryArchiveDefinition,
        Workspace: &str,
        Input: &MemorySourceDelete,
    ) -> Result<MemorySourceVersion> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Result = DeleteTransaction(&mut Transaction, Space, Workspace, Input).await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Result)
    }

    async fn SourceHead(
        &self,
        Space: &MemoryArchiveDefinition,
        Workspace: &str,
        SourceId: &str,
    ) -> Result<Option<MemorySourceVersion>> {
        MemoryArchiveAccess::Authorize(Space, Workspace)?;
        ValidateDocument("MemorySourceRef", &json!({"Space":Space.Identity,"SourceId":SourceId,"Revision":1,"Epoch":1,"Digest":Digest(b"")}))
            .map_err(MemoryArchiveAccess::Invalid)?;
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        AuthorizeCurrent(&mut Transaction, Space, Workspace).await?;
        Head(&mut Transaction, &Space.Identity, SourceId).await
    }

    async fn ReadSource(
        &self,
        Space: &MemoryArchiveDefinition,
        Workspace: &str,
        Source: &MemorySourceRef,
    ) -> Result<Option<MemorySourceDocument>> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        ReadTransaction(&mut Transaction, Space, Workspace, Source).await
    }
}

impl Store {
    pub async fn ReadCurrentMemorySources(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        Sources: &[MemorySourceRef],
        MaxBytes: usize,
    ) -> Result<Vec<MemorySourceDocument>> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let mut Documents = Vec::with_capacity(Sources.len());
        let mut Bytes = 0usize;
        for Source in Sources {
            let Document = ReadTransaction(&mut Transaction, Archive, Workspace, Source)
                .await?
                .ok_or_else(|| {
                    Fault::New(
                        "Memory.SourceNotFound",
                        "Selected source is no longer available",
                    )
                })?;
            let Current = Head(&mut Transaction, &Archive.Identity, &Source.SourceId).await?;
            if Current.as_ref().map(|Version| &Version.Source) != Some(Source) {
                return Err(Fault::New(
                    "Memory.SourceVersion",
                    "Selected source revision is no longer current",
                ));
            }
            Bytes = Bytes.saturating_add(Document.Content.len());
            if Bytes > MaxBytes {
                return Err(Fault::New(
                    "Memory.SourceLimit",
                    "Selected source text exceeds the draft limit",
                ));
            }
            Documents.push(Document);
        }
        Transaction.commit().await.map_err(Database)?;
        Ok(Documents)
    }

    pub async fn AuthorizeMemoryArchive(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
    ) -> Result<()> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        AuthorizeCurrent(&mut Transaction, Archive, Workspace).await?;
        Ok(())
    }
}

pub(super) async fn ReadTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Space: &MemoryArchiveDefinition,
    Workspace: &str,
    Source: &MemorySourceRef,
) -> Result<Option<MemorySourceDocument>> {
    MemoryArchiveAccess::Authorize(Space, Workspace)?;
    ValidateDocument("MemorySourceRef", &json!(Source)).map_err(MemoryArchiveAccess::Invalid)?;
    if Source.Space != Space.Identity {
        return Err(Fault::New(
            "Memory.Workspace",
            "Source belongs to a different archive authority or space",
        ));
    }
    // One transaction gives a consistent authorization/content snapshot. A
    // later context injection must re-read; a cached document is not a grant.
    AuthorizeCurrent(Transaction, Space, Workspace).await?;
    if !crate::MemoryFederation::SourceUsable(Transaction, Source).await? {
        return Ok(None);
    }
    let Row = sqlx::query(
        "SELECT v.Body,v.Content FROM MemorySourceVersions v
             JOIN MemorySourceHeads h USING(Authority,SpaceId,SourceId)
             WHERE v.Authority=? AND v.SpaceId=? AND v.SourceId=? AND v.Revision=?
             AND h.Deleted=0 AND h.Epoch=? AND v.Content IS NOT NULL",
    )
    .bind(&Source.Space.Authority)
    .bind(&Source.Space.SpaceId)
    .bind(&Source.SourceId)
    .bind(Source.Revision as i64)
    .bind(Source.Epoch as i64)
    .fetch_optional(&mut **Transaction)
    .await
    .map_err(Database)?;
    let Some(Row) = Row else {
        return Ok(None);
    };
    let Document = MemorySourceDocument {
        Version: Decode(Row.get("Body"))?,
        Content: Row.get("Content"),
    };
    if Document.Version.Source != *Source {
        return Err(MemoryArchiveAccess::Invalid(
            "Requested source digest or epoch differs from stored evidence",
        ));
    }
    MemoryArchiveAccess::VerifyDocument(&Document)?;
    Ok(Some(Document))
}

pub(super) async fn DeleteTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Space: &MemoryArchiveDefinition,
    Workspace: &str,
    Input: &MemorySourceDelete,
) -> Result<MemorySourceVersion> {
    AuthorizeCurrent(Transaction, Space, Workspace).await?;
    DeleteRecordTransaction(Transaction, Space, Workspace, Input).await
}
// Caller must first verify the immutable grant and its origin-to-local-source mapping.
pub(super) async fn RetractImportTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Space: &MemoryArchiveDefinition,
    Workspace: &str,
    SourceId: &str,
    Operation: &str,
) -> Result<Option<MemorySourceVersion>> {
    let Owned:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM MemoryFederationSources WHERE Authority=? AND SpaceId=? AND SourceId=?)")
        .bind(&Space.Identity.Authority).bind(&Space.Identity.SpaceId).bind(SourceId).fetch_one(&mut **Transaction).await.map_err(Database)?;
    if !Owned {
        return Err(Fault::New(
            "Memory.GrantMismatch",
            "Withdrawal does not own an imported source",
        ));
    }
    let Some(Current) = Head(Transaction, &Space.Identity, SourceId).await? else {
        return Ok(None);
    };
    if Current.State == MemorySourceState::Deleted {
        return Ok(Some(Current));
    }
    DeleteRecordTransaction(
        Transaction,
        Space,
        Workspace,
        &MemorySourceDelete {
            OperationId: Operation.into(),
            SourceId: SourceId.into(),
            ExpectedRevision: Current.Source.Revision,
        },
    )
    .await
    .map(Some)
}
async fn DeleteRecordTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Space: &MemoryArchiveDefinition,
    Workspace: &str,
    Input: &MemorySourceDelete,
) -> Result<MemorySourceVersion> {
    MemoryArchiveAccess::Authorize(Space, Workspace)?;
    ValidateDocument("MemorySourceDelete", &json!(Input)).map_err(MemoryArchiveAccess::Invalid)?;
    let Hash = Digest(
        Encode(&json!({"Kind":"Delete","Space":Space,"Workspace":Workspace,"Input":Input}))?
            .as_bytes(),
    );
    if let Some(Result) = Receipt(Transaction, &Space.Identity, &Input.OperationId, &Hash).await? {
        return Ok(Result);
    }
    let mut Result = Head(Transaction, &Space.Identity, &Input.SourceId)
        .await?
        .ok_or_else(Conflict)?;
    if Result.Source.Revision != Input.ExpectedRevision {
        return Err(Conflict());
    }
    if Result.State == MemorySourceState::Deleted {
        return Err(Fault::New(
            "Memory.SourceDeleted",
            "Source is already deleted",
        ));
    }
    // Deletion must work even when the archive is full. It adds only a
    // bounded metadata tombstone, and can happen once per active revision.
    Result.Source.Revision = NextRevision(Result.Source.Revision)?;
    Result.Source.Epoch = NextRevision(Result.Source.Epoch)?;
    Result.Source.Digest = Digest(b"");
    Result.Bytes = 0;
    Result.State = MemorySourceState::Deleted;
    CommitVersion(Transaction, &Result, None, &Input.OperationId, &Hash).await?;
    sqlx::query("UPDATE MemoryFederationSources SET Withdrawn=1 WHERE Authority=? AND SpaceId=? AND SourceId=?")
            .bind(&Space.Identity.Authority).bind(&Space.Identity.SpaceId).bind(&Input.SourceId).execute(&mut **Transaction).await.map_err(Database)?;
    sqlx::query(
        "DELETE FROM MemorySourceProvenances WHERE Authority=? AND SpaceId=? AND SourceId=?",
    )
    .bind(&Space.Identity.Authority)
    .bind(&Space.Identity.SpaceId)
    .bind(&Input.SourceId)
    .execute(&mut **Transaction)
    .await
    .map_err(Database)?;
    Ok(Result)
}
