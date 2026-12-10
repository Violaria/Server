use super::*;
use ArmillaryCore::MemoryArchiveAccess::{self, MemoryArchive};

pub(super) async fn checkPublication(
    transaction: &mut Transaction<'_, Sqlite>,
    space: &MemoryArchiveDefinition,
) -> Result<()> {
    ValidateDocument("MemoryArchiveDefinition", &json!(space)).map_err(MemoryArchiveAccess::invalid)?;
    if space.maxSourceBytes > space.maxTotalBytes {
        return Err(MemoryArchiveAccess::invalid("Source limit exceeds archive limit"));
    }
    let previous: Option<String> = sqlx::query_scalar("SELECT Body FROM Configs WHERE Kind='memoryArchives' AND Id=? ORDER BY Revision DESC LIMIT 1")
        .bind(&space.id).fetch_optional(&mut **transaction).await.map_err(database)?;
    if let Some(previous) = previous {
        let previous: MemoryArchiveDefinition = decode(&previous)?;
        if previous.identity != space.identity || previous.scope != space.scope {
            return Err(MemoryArchiveAccess::invalid(
                "Archive identity and scope cannot change across configuration revisions",
            ));
        }
    }
    let duplicate: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Configs WHERE Kind='memoryArchives' AND Id<>? AND json_extract(Body,'$.identity.authority')=? AND json_extract(Body,'$.identity.spaceId')=?)")
        .bind(&space.id).bind(&space.identity.authority).bind(&space.identity.spaceId).fetch_one(&mut **transaction).await.map_err(database)?;
    if duplicate {
        return Err(MemoryArchiveAccess::invalid(
            "Archive identity already has a canonical configuration",
        ));
    }
    Ok(())
}

/// A pinned recipe is not an enduring permission grant. Registered archives
/// always recheck current authoritative ACL and quota ceilings in the same
/// transaction as the read/write. Unregistered spaces are for internal adapters.
pub(super) async fn authorizeCurrent(
    transaction: &mut Transaction<'_, Sqlite>,
    space: &MemoryArchiveDefinition,
    workspace: &str,
) -> Result<MemoryArchiveDefinition> {
    MemoryArchiveAccess::authorize(space, workspace)?;
    let current: Option<String> = sqlx::query_scalar("SELECT Body FROM Configs WHERE Kind='memoryArchives' AND json_extract(Body,'$.identity.authority')=? AND json_extract(Body,'$.identity.spaceId')=? ORDER BY Revision DESC LIMIT 1")
        .bind(&space.identity.authority).bind(&space.identity.spaceId).fetch_optional(&mut **transaction).await.map_err(database)?;
    let mut effective = space.clone();
    if let Some(current) = current {
        let current: MemoryArchiveDefinition = decode(&current)?;
        if current.id != space.id || current.scope != space.scope {
            return Err(MemoryArchiveAccess::invalid(
                "Archive authority differs from canonical configuration",
            ));
        }
        MemoryArchiveAccess::authorize(&current, workspace)?;
        effective.maxSourceBytes = effective.maxSourceBytes.min(current.maxSourceBytes);
        effective.maxTotalBytes = effective.maxTotalBytes.min(current.maxTotalBytes);
        effective.maxVersions = effective.maxVersions.min(current.maxVersions);
    }
    Ok(effective)
}

fn conflict() -> Fault {
    Fault::new(
        "memory.revisionConflict",
        "Original source revision has changed",
    )
}

fn nextRevision(value: u64) -> Result<u64> {
    value
        .checked_add(1)
        .filter(|next| *next <= ArmillaryCore::Limits::EXACT_INTEGER)
        .ok_or_else(|| MemoryArchiveAccess::invalid("Source version is exhausted"))
}

pub(super) async fn head(
    transaction: &mut Transaction<'_, Sqlite>,
    space: &MemorySpaceIdentity,
    sourceId: &str,
) -> Result<Option<MemorySourceVersion>> {
    let body: Option<String> = sqlx::query_scalar(
        "SELECT v.Body FROM MemorySourceHeads h JOIN MemorySourceVersions v
         USING(Authority,SpaceId,SourceId,Revision)
         WHERE h.Authority=? AND h.SpaceId=? AND h.SourceId=?",
    )
    .bind(&space.authority)
    .bind(&space.spaceId)
    .bind(sourceId)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?;
    body.map(|encoded| decode(&encoded)).transpose()
}

async fn receipt(
    transaction: &mut Transaction<'_, Sqlite>,
    space: &MemorySpaceIdentity,
    operationId: &str,
    hash: &str,
) -> Result<Option<MemorySourceVersion>> {
    let row = sqlx::query(
        "SELECT r.RequestHash,v.Body FROM MemorySourceReceipts r
         JOIN MemorySourceVersions v USING(Authority,SpaceId,SourceId,Revision)
         WHERE r.Authority=? AND r.SpaceId=? AND r.OperationId=?",
    )
    .bind(&space.authority)
    .bind(&space.spaceId)
    .bind(operationId)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?;
    match row {
        None => Ok(None),
        Some(row) if row.get::<String, _>("RequestHash") == hash => {
            decode(row.get("Body")).map(Some)
        }
        Some(_) => Err(Fault::new(
            "memory.receiptConflict",
            "Source operation key was used with different arguments",
        )),
    }
}

async fn checkQuota(
    transaction: &mut Transaction<'_, Sqlite>,
    space: &MemoryArchiveDefinition,
    additionalBytes: u64,
) -> Result<()> {
    let (versions, bytes): (i64, i64) = sqlx::query_as(
        "SELECT COUNT(*),COALESCE(SUM(Bytes),0) FROM MemorySourceVersions WHERE Authority=? AND SpaceId=?",
    ).bind(&space.identity.authority).bind(&space.identity.spaceId)
        .fetch_one(&mut **transaction).await.map_err(database)?;
    if versions as u64 >= space.maxVersions
        || (bytes as u64).saturating_add(additionalBytes) > space.maxTotalBytes
    {
        return Err(Fault::new(
            "memory.quota",
            "Archive retention exceeds configured limits",
        ));
    }
    Ok(())
}

async fn commitVersion(
    transaction: &mut Transaction<'_, Sqlite>,
    version: &MemorySourceVersion,
    content: Option<&str>,
    operationId: &str,
    hash: &str,
) -> Result<()> {
    let source = &version.source;
    sqlx::query(
        "INSERT INTO MemorySourceHeads(Authority,SpaceId,SourceId,Revision,Epoch,Deleted)
         VALUES(?,?,?,?,?,?) ON CONFLICT(Authority,SpaceId,SourceId) DO UPDATE SET
         Revision=excluded.Revision,Epoch=excluded.Epoch,Deleted=excluded.Deleted",
    )
    .bind(&source.space.authority)
    .bind(&source.space.spaceId)
    .bind(&source.sourceId)
    .bind(source.revision as i64)
    .bind(source.epoch as i64)
    .bind(version.state == MemorySourceState::Deleted)
    .execute(&mut **transaction)
    .await
    .map_err(database)?;
    sqlx::query(
        "INSERT INTO MemorySourceVersions(Authority,SpaceId,SourceId,Revision,Bytes,Body,Content) VALUES(?,?,?,?,?,?,?)",
    ).bind(&source.space.authority).bind(&source.space.spaceId).bind(&source.sourceId)
        .bind(source.revision as i64).bind(version.bytes as i64).bind(encode(version)?).bind(content)
        .execute(&mut **transaction).await.map_err(database)?;
    sqlx::query(
        "INSERT INTO MemorySourceReceipts(Authority,SpaceId,OperationId,RequestHash,SourceId,Revision) VALUES(?,?,?,?,?,?)",
    ).bind(&source.space.authority).bind(&source.space.spaceId).bind(operationId)
        .bind(hash).bind(&source.sourceId).bind(source.revision as i64)
        .execute(&mut **transaction).await.map_err(database)?;
    sqlx::query(
        "INSERT INTO MemorySourceChanges(Authority,SpaceId,SourceId,Revision) VALUES(?,?,?,?)",
    )
    .bind(&source.space.authority)
    .bind(&source.space.spaceId)
    .bind(&source.sourceId)
    .bind(source.revision as i64)
    .execute(&mut **transaction)
    .await
    .map_err(database)?;
    Ok(())
}

pub(super) async fn writeTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    space: &MemoryArchiveDefinition,
    workspace: &str,
    input: &MemorySourceWrite,
) -> Result<MemorySourceVersion> {
    let effective = authorizeCurrent(transaction, space, workspace).await?;
    MemoryArchiveAccess::validateWrite(&effective, input)?;
    let hash = digest(
        encode(&json!({"kind":"write","space":space,"workspace":workspace,"input":input}))?
            .as_bytes(),
    );
    if let Some(result) = receipt(transaction, &space.identity, &input.operationId, &hash).await? {
        return Ok(result);
    }
    let previous = head(transaction, &space.identity, &input.sourceId).await?;
    let revision = previous.as_ref().map_or(0, |value| value.source.revision);
    if revision != input.expectedRevision {
        return Err(conflict());
    }
    checkQuota(transaction, &effective, input.content.len() as u64).await?;
    let result = MemorySourceVersion {
        source: MemorySourceRef {
            space: space.identity.clone(),
            sourceId: input.sourceId.clone(),
            revision: nextRevision(revision)?,
            epoch: previous.as_ref().map_or(1, |value| value.source.epoch),
            digest: digest(input.content.as_bytes()),
        },
        state: MemorySourceState::Active,
        actor: input.actor.clone(),
        provenance: input.provenance.clone(),
        mediaType: input.mediaType.clone(),
        bytes: input.content.len() as u64,
    };
    commitVersion(
        transaction,
        &result,
        Some(&input.content),
        &input.operationId,
        &hash,
    )
    .await?;
    Ok(result)
}

#[async_trait]
impl MemoryArchive for Store {
    async fn writeSource(
        &self,
        space: &MemoryArchiveDefinition,
        workspace: &str,
        input: &MemorySourceWrite,
    ) -> Result<MemorySourceVersion> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let result = writeTransaction(&mut transaction, space, workspace, input).await?;
        transaction.commit().await.map_err(database)?;
        Ok(result)
    }

    async fn deleteSource(
        &self,
        space: &MemoryArchiveDefinition,
        workspace: &str,
        input: &MemorySourceDelete,
    ) -> Result<MemorySourceVersion> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let result = deleteTransaction(&mut transaction, space, workspace, input).await?;
        transaction.commit().await.map_err(database)?;
        Ok(result)
    }

    async fn sourceHead(
        &self,
        space: &MemoryArchiveDefinition,
        workspace: &str,
        sourceId: &str,
    ) -> Result<Option<MemorySourceVersion>> {
        MemoryArchiveAccess::authorize(space, workspace)?;
        ValidateDocument("MemorySourceRef", &json!({"space":space.identity,"sourceId":sourceId,"revision":1,"epoch":1,"digest":digest(b"")}))
            .map_err(MemoryArchiveAccess::invalid)?;
        let mut transaction = self.pool.begin().await.map_err(database)?;
        authorizeCurrent(&mut transaction, space, workspace).await?;
        head(&mut transaction, &space.identity, sourceId).await
    }

    async fn readSource(
        &self,
        space: &MemoryArchiveDefinition,
        workspace: &str,
        source: &MemorySourceRef,
    ) -> Result<Option<MemorySourceDocument>> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        readTransaction(&mut transaction, space, workspace, source).await
    }
}

impl Store {
    pub async fn readCurrentMemorySources(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
        sources: &[MemorySourceRef],
        maxBytes: usize,
    ) -> Result<Vec<MemorySourceDocument>> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let mut documents = Vec::with_capacity(sources.len());
        let mut bytes = 0usize;
        for source in sources {
            let document = readTransaction(&mut transaction, archive, workspace, source)
                .await?
                .ok_or_else(|| {
                    Fault::new(
                        "memory.sourceNotFound",
                        "Selected source is no longer available",
                    )
                })?;
            let current = head(&mut transaction, &archive.identity, &source.sourceId).await?;
            if current.as_ref().map(|version| &version.source) != Some(source) {
                return Err(Fault::new(
                    "memory.sourceVersion",
                    "Selected source revision is no longer current",
                ));
            }
            bytes = bytes.saturating_add(document.content.len());
            if bytes > maxBytes {
                return Err(Fault::new(
                    "memory.sourceLimit",
                    "Selected source text exceeds the draft limit",
                ));
            }
            documents.push(document);
        }
        transaction.commit().await.map_err(database)?;
        Ok(documents)
    }

    pub async fn authorizeMemoryArchive(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
    ) -> Result<()> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        authorizeCurrent(&mut transaction, archive, workspace).await?;
        Ok(())
    }
}

pub(super) async fn readTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    space: &MemoryArchiveDefinition,
    workspace: &str,
    source: &MemorySourceRef,
) -> Result<Option<MemorySourceDocument>> {
    MemoryArchiveAccess::authorize(space, workspace)?;
    ValidateDocument("MemorySourceRef", &json!(source)).map_err(MemoryArchiveAccess::invalid)?;
    if source.space != space.identity {
        return Err(Fault::new(
            "memory.workspace",
            "Source belongs to a different archive authority or space",
        ));
    }
    // One transaction gives a consistent authorization/content snapshot. A
    // later context injection must re-read; a cached document is not a grant.
    authorizeCurrent(transaction, space, workspace).await?;
    if !crate::MemoryFederation::sourceUsable(transaction, source).await? {
        return Ok(None);
    }
    let row = sqlx::query(
        "SELECT v.Body,v.Content FROM MemorySourceVersions v
             JOIN MemorySourceHeads h USING(Authority,SpaceId,SourceId)
             WHERE v.Authority=? AND v.SpaceId=? AND v.SourceId=? AND v.Revision=?
             AND h.Deleted=0 AND h.Epoch=? AND v.Content IS NOT NULL",
    )
    .bind(&source.space.authority)
    .bind(&source.space.spaceId)
    .bind(&source.sourceId)
    .bind(source.revision as i64)
    .bind(source.epoch as i64)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?;
    let Some(row) = row else {
        return Ok(None);
    };
    let document = MemorySourceDocument {
        version: decode(row.get("Body"))?,
        content: row.get("Content"),
    };
    if document.version.source != *source {
        return Err(MemoryArchiveAccess::invalid(
            "Requested source digest or epoch differs from stored evidence",
        ));
    }
    MemoryArchiveAccess::verifyDocument(&document)?;
    Ok(Some(document))
}

pub(super) async fn deleteTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    space: &MemoryArchiveDefinition,
    workspace: &str,
    input: &MemorySourceDelete,
) -> Result<MemorySourceVersion> {
    authorizeCurrent(transaction, space, workspace).await?;
    deleteRecordTransaction(transaction, space, workspace, input).await
}
// Caller must first verify the immutable grant and its origin-to-local-source mapping.
pub(super) async fn retractImportTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    space: &MemoryArchiveDefinition,
    workspace: &str,
    sourceId: &str,
    operation: &str,
) -> Result<Option<MemorySourceVersion>> {
    let owned:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM MemoryFederationSources WHERE Authority=? AND SpaceId=? AND SourceId=?)")
        .bind(&space.identity.authority).bind(&space.identity.spaceId).bind(sourceId).fetch_one(&mut **transaction).await.map_err(database)?;
    if !owned {
        return Err(Fault::new(
            "memory.grantMismatch",
            "Withdrawal does not own an imported source",
        ));
    }
    let Some(current) = head(transaction, &space.identity, sourceId).await? else {
        return Ok(None);
    };
    if current.state == MemorySourceState::Deleted {
        return Ok(Some(current));
    }
    deleteRecordTransaction(
        transaction,
        space,
        workspace,
        &MemorySourceDelete {
            operationId: operation.into(),
            sourceId: sourceId.into(),
            expectedRevision: current.source.revision,
        },
    )
    .await
    .map(Some)
}
async fn deleteRecordTransaction(
    transaction: &mut Transaction<'_, Sqlite>,
    space: &MemoryArchiveDefinition,
    workspace: &str,
    input: &MemorySourceDelete,
) -> Result<MemorySourceVersion> {
    MemoryArchiveAccess::authorize(space, workspace)?;
    ValidateDocument("MemorySourceDelete", &json!(input)).map_err(MemoryArchiveAccess::invalid)?;
    let hash = digest(
        encode(&json!({"kind":"delete","space":space,"workspace":workspace,"input":input}))?
            .as_bytes(),
    );
    if let Some(result) = receipt(transaction, &space.identity, &input.operationId, &hash).await? {
        return Ok(result);
    }
    let mut result = head(transaction, &space.identity, &input.sourceId)
        .await?
        .ok_or_else(conflict)?;
    if result.source.revision != input.expectedRevision {
        return Err(conflict());
    }
    if result.state == MemorySourceState::Deleted {
        return Err(Fault::new(
            "memory.sourceDeleted",
            "Source is already deleted",
        ));
    }
    // Deletion must work even when the archive is full. It adds only a
    // bounded metadata tombstone, and can happen once per active revision.
    result.source.revision = nextRevision(result.source.revision)?;
    result.source.epoch = nextRevision(result.source.epoch)?;
    result.source.digest = digest(b"");
    result.bytes = 0;
    result.state = MemorySourceState::Deleted;
    commitVersion(transaction, &result, None, &input.operationId, &hash).await?;
    sqlx::query("UPDATE MemoryFederationSources SET Withdrawn=1 WHERE Authority=? AND SpaceId=? AND SourceId=?")
            .bind(&space.identity.authority).bind(&space.identity.spaceId).bind(&input.sourceId).execute(&mut **transaction).await.map_err(database)?;
    Ok(result)
}
