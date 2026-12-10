//! Content-addressed artifacts, and backup and restore of a data directory.
use super::*;

/// One artifact, as published and as read back.
const ARTIFACT_BYTES: usize = ArmillaryProtocol::LimitArtifactBytes as usize;

#[derive(Clone, Copy)]
enum Reuse {
    Never,
    Content,
    Metadata,
}

/// The column of the artifacts table that names an owner of this kind, and
/// the table the owner is recorded in.
fn ownerColumns(owner: &ArtifactOwner) -> Result<(&'static str, &'static str)> {
    match owner.kind.as_str() {
        "session" => Ok(("sessionId", "sessions")),
        "call" => Ok(("callId", "modelCalls")),
        _ => Err(Fault::new("artifact.owner", "Unknown artifact owner kind")),
    }
}
fn missingOwner(owner: &ArtifactOwner) -> Fault {
    match owner.kind.as_str() {
        "call" => Fault::new("call.notFound", "Model call does not exist"),
        _ => Fault::new("session.notFound", "Session does not exist"),
    }
}

impl Store {
    pub async fn sessionMedia(
        &self,
        session: &str,
        before: Option<i64>,
    ) -> Result<MediaArtifactPage> {
        const PAGE: usize = 32;
        let rows = sqlx::query(
            "SELECT rowid AS RowId,Body FROM Artifacts WHERE SessionId=?
             AND (? IS NULL OR rowid < ?)
             AND json_extract(Body, '$.metadata.kind') IN ('imageAttachment','audioAttachment','mediaResult')
             ORDER BY rowid DESC LIMIT ?",
        )
        .bind(session)
        .bind(before)
        .bind(before)
        .bind(PAGE as i64 + 1)
        .fetch_all(&self.pool)
        .await
        .map_err(database)?;
        let items = rows
            .iter()
            .take(PAGE)
            .map(|row| decode(row.get("Body")))
            .collect::<Result<_>>()?;
        let nextBefore =
            (rows.len() > PAGE).then(|| rows[PAGE - 1].get::<i64, _>("RowId").to_string());
        Ok(MediaArtifactPage { items, nextBefore })
    }

    pub async fn publishArtifact(
        &self,
        session: &str,
        bytes: &[u8],
        mediaType: &str,
        metadata: Value,
    ) -> Result<ArtifactRef> {
        self.publishOwned(
            &ArmillaryCore::sessionArtifacts(session),
            bytes,
            mediaType,
            metadata,
        )
        .await
    }
    /// Reuse the reference of an identical document already published in this Session.
    pub async fn publishArtifactOnce(
        &self,
        session: &str,
        bytes: &[u8],
        mediaType: &str,
        metadata: Value,
    ) -> Result<ArtifactRef> {
        self.publish(
            &ArmillaryCore::sessionArtifacts(session),
            bytes,
            mediaType,
            metadata,
            Reuse::Content,
        )
        .await
    }
    /// Reimporting identical bytes with matching upload provenance reuses its receipt.
    pub async fn publishAttachment(
        &self,
        session: &str,
        bytes: &[u8],
        mediaType: &str,
        metadata: Value,
    ) -> Result<ArtifactRef> {
        self.publish(
            &ArmillaryCore::sessionArtifacts(session),
            bytes,
            mediaType,
            metadata,
            Reuse::Metadata,
        )
        .await
    }
    pub(crate) async fn publishOwned(
        &self,
        owner: &ArtifactOwner,
        bytes: &[u8],
        mediaType: &str,
        metadata: Value,
    ) -> Result<ArtifactRef> {
        self.publish(owner, bytes, mediaType, metadata, Reuse::Never)
            .await
    }
    async fn publish(
        &self,
        owner: &ArtifactOwner,
        bytes: &[u8],
        mediaType: &str,
        metadata: Value,
        reuse: Reuse,
    ) -> Result<ArtifactRef> {
        let (column, parent) = ownerColumns(owner)?;
        if bytes.len() > ARTIFACT_BYTES {
            return Err(Fault::new(
                "artifact.limit",
                format!(
                    "Artifact exceeds the {} publication limit",
                    ArmillaryCore::Limits::byteSize(ARTIFACT_BYTES)
                ),
            ));
        }
        let owned: bool =
            sqlx::query_scalar(&format!("SELECT EXISTS(SELECT 1 FROM {parent} WHERE Id=?)"))
                .bind(&owner.id)
                .fetch_one(&self.pool)
                .await
                .map_err(database)?;
        if !owned {
            return Err(missingOwner(owner));
        }
        // Content becomes durable under its digest before any row names it, and
        // no database writer waits on that I/O. Until the row commits the file
        // is an orphan, so the `collect_orphans` grace period must exceed the
        // time a publication can wait for the write lock.
        let dataDir = self.dataDir.clone();
        let content = bytes.to_vec();
        let hash = tokio::task::spawn_blocking(move || -> std::io::Result<String> {
            use std::io::Write;
            let hash = digest(&content);
            let mut file = tempfile::NamedTempFile::new_in(dataDir.join("staging"))?;
            file.write_all(&content)?;
            file.as_file().sync_all()?;
            file.persist(dataDir.join("artifacts").join(&hash))
                .map_err(|error| error.error)?;
            std::fs::File::open(dataDir.join("artifacts"))?.sync_all()?;
            Ok(hash)
        })
        .await
        .map_err(database)?
        .map_err(database)?;
        let reference = ArtifactRef {
            id: id(),
            owner: owner.clone(),
            sha256: hash.clone(),
            size: bytes.len().to_string(),
            mediaType: mediaType.into(),
            metadata,
        };
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        if !matches!(reuse, Reuse::Never)
            && let Some(encoded) = sqlx::query_scalar::<_, String>(&format!(
                "SELECT Body FROM Artifacts WHERE {column}=? AND Sha256=?
             AND json_extract(Body,'$.mediaType')=?
             AND (? OR json_extract(Body,'$.metadata')=json(?)) ORDER BY Id LIMIT 1"
            ))
            .bind(&owner.id)
            .bind(&hash)
            .bind(mediaType)
            .bind(matches!(reuse, Reuse::Content))
            .bind(encode(&reference.metadata)?)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
        {
            let reference = decode(&encoded)?;
            transaction.commit().await.map_err(database)?;
            return Ok(reference);
        }
        sqlx::query(&format!(
            "INSERT INTO Artifacts(Id,{column},Sha256,Size,Body) VALUES(?,?,?,?,?)"
        ))
        .bind(&reference.id)
        .bind(&owner.id)
        .bind(hash)
        .bind(bytes.len() as i64)
        .bind(encode(&reference)?)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(reference)
    }
    /// Stored identity of an artifact owned by `session` whose content file
    /// exists with the recorded size. The content itself is not read, so a
    /// same-sized corruption is found only when the artifact is read.
    pub(crate) async fn storedArtifact<'e>(
        &self,
        executor: impl sqlx::Executor<'e, Database = Sqlite>,
        session: &str,
        key: &str,
    ) -> Result<ArtifactRef> {
        Ok(self
            .openStored(executor, &ArmillaryCore::sessionArtifacts(session), key)
            .await?
            .0)
    }
    /// The stored identity of an artifact owned by `session` and its content
    /// file, opened for reading. The size is checked on the opened file; the
    /// content is not read, so the reader verifies the digest as it consumes it.
    pub async fn openArtifact(
        &self,
        session: &str,
        key: &str,
    ) -> Result<(ArtifactRef, tokio::fs::File)> {
        self.openStored(&self.pool, &ArmillaryCore::sessionArtifacts(session), key)
            .await
    }
    pub(crate) async fn openStored<'e>(
        &self,
        executor: impl sqlx::Executor<'e, Database = Sqlite>,
        owner: &ArtifactOwner,
        key: &str,
    ) -> Result<(ArtifactRef, tokio::fs::File)> {
        let reference = artifactReference(executor, owner, key).await?;
        let missing = |_| Fault::new("artifact.missing", "Artifact content is missing");
        let file = tokio::fs::File::open(self.dataDir.join("artifacts").join(&reference.sha256))
            .await
            .map_err(missing)?;
        let stored = file.metadata().await.map_err(missing)?;
        if !stored.is_file() || stored.len().to_string() != reference.size {
            return Err(Fault::new(
                "artifact.corrupt",
                "Artifact checksum or size is invalid",
            ));
        }
        Ok((reference, file))
    }
    pub async fn artifact(&self, session: &str, key: &str) -> Result<(ArtifactRef, Vec<u8>)> {
        self.artifactBounded(
            &ArmillaryCore::sessionArtifacts(session),
            key,
            ARTIFACT_BYTES,
        )
        .await
    }
    pub(crate) async fn artifactBounded(
        &self,
        owner: &ArtifactOwner,
        key: &str,
        limit: usize,
    ) -> Result<(ArtifactRef, Vec<u8>)> {
        let limit = limit.min(ARTIFACT_BYTES);
        let reference = artifactReference(&self.pool, owner, key).await?;
        if !reference
            .size
            .parse::<usize>()
            .is_ok_and(|size| size <= limit)
        {
            return Err(Fault::new(
                "artifact.reference",
                "Stored artifact identity or size is invalid",
            ));
        }
        use tokio::io::AsyncReadExt;
        let mut file =
            tokio::fs::File::open(self.dataDir.join("artifacts").join(&reference.sha256))
                .await
                .map_err(|_| Fault::new("artifact.missing", "Artifact content is missing"))?
                .take(limit as u64 + 1);
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)
            .await
            .map_err(|_| Fault::new("artifact.missing", "Artifact content could not be read"))?;
        if bytes.len() > limit {
            return Err(Fault::new(
                "artifact.limit",
                "Artifact content exceeds the read limit",
            ));
        }
        if digest(&bytes) != reference.sha256 || bytes.len().to_string() != reference.size {
            return Err(Fault::new(
                "artifact.corrupt",
                "Artifact checksum or size is invalid",
            ));
        }
        Ok((reference, bytes))
    }
    pub async fn collectOrphans(&self, grace: Duration) -> Result<usize> {
        let _guard = self.write.lock().await;
        let hashes: Vec<String> = sqlx::query_scalar("SELECT DISTINCT Sha256 FROM Artifacts")
            .fetch_all(&self.pool)
            .await
            .map_err(database)?;
        let mut count = 0;
        for directory in ["staging", "artifacts"] {
            let mut entries = tokio::fs::read_dir(self.dataDir.join(directory))
                .await
                .map_err(database)?;
            while let Some(entry) = entries.next_entry().await.map_err(database)? {
                let name = entry.file_name().to_string_lossy().into_owned();
                if directory == "artifacts" && hashes.contains(&name) {
                    continue;
                }
                let meta = entry.metadata().await.map_err(database)?;
                if meta.is_file()
                    // A modification time in the future has no age yet: the file is kept.
                    && meta.modified().map_err(database)?.elapsed().unwrap_or_default() >= grace
                {
                    tokio::fs::remove_file(entry.path())
                        .await
                        .map_err(database)?;
                    count += 1;
                }
            }
        }
        Ok(count)
    }
    pub async fn backup(&self, destination: &Path) -> Result<()> {
        if destination.exists() {
            return Err(Fault::new(
                "backup.exists",
                "Backup destination must not exist",
            ));
        }
        tokio::fs::create_dir_all(destination.join("artifacts"))
            .await
            .map_err(database)?;
        let target = destination.join("armillarium.sqlite3");
        // Writers are excluded only while the database copy and the artifact
        // list are taken, so both describe one state. Artifact rows and the
        // content they name are never removed, so copying needs no lock.
        let rows = {
            let _guard = self.write.lock().await;
            sqlx::query("VACUUM INTO ?")
                .bind(target.to_string_lossy().as_ref())
                .execute(&self.pool)
                .await
                .map_err(database)?;
            sqlx::query("SELECT SessionId,CallId,Id FROM Artifacts")
                .fetch_all(&self.pool)
                .await
                .map_err(database)?
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            tokio::fs::set_permissions(destination, std::fs::Permissions::from_mode(0o700))
                .await
                .map_err(database)?;
        }
        let mut artifacts = BTreeMap::new();
        for row in rows {
            let (reference, bytes) = self
                .artifactBounded(&rowOwner(&row), row.get("Id"), ARTIFACT_BYTES)
                .await?;
            artifacts.insert(reference.sha256.clone(), reference.size.clone());
            tokio::fs::write(destination.join("artifacts").join(reference.sha256), bytes)
                .await
                .map_err(database)?;
        }
        let hostId = match tokio::fs::read_to_string(self.dataDir.join("host-id")).await {
            Ok(value) => {
                uuid::Uuid::parse_str(value.trim())
                    .map_err(|_| Fault::new("backup.identity", "Host identity is invalid"))?;
                Some(value.trim().to_owned())
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(database(error)),
        };
        tokio::fs::write(
            destination.join("backup.json"),
            encode(&json!({"schemaVersion":SCHEMA_VERSION,"protocolVersion":"1.0","complete":true,"databaseSha256":digest(&tokio::fs::read(&target).await.map_err(database)?),"artifacts":artifacts,"hostId":hostId,"derivedMemoryIndexes":"rebuildFromStagedSources"}))?,
        )
        .await
        .map_err(database)?;
        Ok(())
    }
}
impl Store {
    pub async fn restore(backup: &Path, destination: &Path) -> Result<()> {
        if destination.exists() {
            return Err(Fault::new(
                "backup.exists",
                "Restore destination must not exist",
            ));
        }
        let manifest: Value = decode(
            &tokio::fs::read_to_string(backup.join("backup.json"))
                .await
                .map_err(|_| {
                    Fault::new("backup.incomplete", "Backup has no completion manifest")
                })?,
        )?;
        if manifest["complete"] != true
            || !matches!(manifest["schemaVersion"].as_u64(), Some(1..=SCHEMA_VERSION))
        {
            return Err(Fault::new(
                "backup.incompatible",
                "Backup is incomplete or has an unsupported schema",
            ));
        }
        let databaseBytes = tokio::fs::read(backup.join("armillarium.sqlite3"))
            .await
            .map_err(database)?;
        if Some(digest(&databaseBytes).as_str()) != manifest["databaseSha256"].as_str() {
            return Err(Fault::new(
                "backup.corrupt",
                "Backup database checksum mismatch",
            ));
        }
        let backupPool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(backup.join("armillarium.sqlite3"))
                    .read_only(true),
            )
            .await
            .map_err(database)?;
        let schema: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&backupPool)
            .await
            .map_err(database)?;
        backupPool.close().await;
        if Some(schema as u64) != manifest["schemaVersion"].as_u64() {
            return Err(Fault::new(
                "backup.corrupt",
                "Database schema disagrees with backup manifest",
            ));
        }
        let artifacts = manifest["artifacts"]
            .as_object()
            .ok_or_else(|| Fault::new("backup.corrupt", "Backup artifact manifest is missing"))?;
        let parent = destination.parent().ok_or_else(|| {
            Fault::new(
                "backup.destination",
                "Restore destination needs a parent directory",
            )
        })?;
        tokio::fs::create_dir_all(parent).await.map_err(database)?;
        let staging = tempfile::tempdir_in(parent).map_err(database)?;
        tokio::fs::create_dir(staging.path().join("artifacts"))
            .await
            .map_err(database)?;
        tokio::fs::write(staging.path().join("armillarium.sqlite3"), databaseBytes)
            .await
            .map_err(database)?;
        if let Some(hostId) = manifest.get("hostId").filter(|value| !value.is_null()) {
            let hostId = hostId.as_str().ok_or_else(|| {
                Fault::new("backup.corrupt", "Backup Host identity must be a UUID")
            })?;
            uuid::Uuid::parse_str(hostId)
                .map_err(|_| Fault::new("backup.corrupt", "Backup Host identity is invalid"))?;
            let path = staging.path().join("host-id");
            tokio::fs::write(&path, hostId).await.map_err(database)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
                    .await
                    .map_err(database)?;
            }
        }
        for (hash, size) in artifacts {
            if hash.len() != 64 || !hash.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                return Err(Fault::new("backup.corrupt", "Invalid artifact digest"));
            }
            let bytes = tokio::fs::read(backup.join("artifacts").join(hash))
                .await
                .map_err(|_| Fault::new("artifact.missing", "Backup artifact is missing"))?;
            if digest(&bytes) != *hash || Some(bytes.len().to_string().as_str()) != size.as_str() {
                return Err(Fault::new(
                    "artifact.corrupt",
                    "Backup artifact checksum or size mismatch",
                ));
            }
            tokio::fs::write(staging.path().join("artifacts").join(hash), bytes)
                .await
                .map_err(database)?;
        }
        let restored = Self::open(staging.path()).await?;
        let integrity: String = sqlx::query_scalar("PRAGMA integrity_check")
            .fetch_one(&restored.pool)
            .await
            .map_err(database)?;
        if integrity != "ok" {
            return Err(Fault::new(
                "backup.corrupt",
                "Restored database failed integrity check",
            ));
        }
        let violations = sqlx::query("PRAGMA foreign_key_check")
            .fetch_all(&restored.pool)
            .await
            .map_err(database)?;
        if !violations.is_empty() {
            return Err(Fault::new(
                "backup.corrupt",
                "Restored database has broken references",
            ));
        }
        let rows = sqlx::query("SELECT Id,SessionId,CallId FROM Artifacts")
            .fetch_all(&restored.pool)
            .await
            .map_err(database)?;
        for row in rows {
            restored
                .artifactBounded(&rowOwner(&row), row.get("Id"), ARTIFACT_BYTES)
                .await?;
        }
        restored.validateNativeHistory().await?;
        // Backups contain authoritative originals and staged vectors, not Lance
        // files. Explicit restore queues reconstruction and removes stale ready
        // pointers before a Host can observe a nonexistent derived index.
        restored.restoreMemoryIndexes().await?;
        restored.close().await;
        tokio::fs::rename(staging.path(), destination)
            .await
            .map_err(database)?;
        Ok(())
    }
}
/// Stored identity of an artifact owned by `session`, with a digest that is
/// safe to use as its content file name.
pub(crate) async fn artifactReference<'e>(
    executor: impl sqlx::Executor<'e, Database = Sqlite>,
    owner: &ArtifactOwner,
    key: &str,
) -> Result<ArtifactRef> {
    let (column, _) = ownerColumns(owner)?;
    let body: Option<String> = sqlx::query_scalar(&format!(
        "SELECT Body FROM Artifacts WHERE Id=? AND {column}=?"
    ))
    .bind(key)
    .bind(&owner.id)
    .fetch_optional(executor)
    .await
    .map_err(database)?;
    let reference: ArtifactRef = decode(&body.ok_or_else(|| {
        Fault::new(
            "artifact.notFound",
            "Artifact is absent or belongs to another Session",
        )
    })?)?;
    if reference.id != key
        || reference.owner != *owner
        || reference.sha256.len() != 64
        || !reference
            .sha256
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(Fault::new(
            "artifact.reference",
            "Stored artifact identity or size is invalid",
        ));
    }
    Ok(reference)
}
#[async_trait]
impl ArmillaryCore::ArtifactPublisher for Store {
    async fn publish(
        &self,
        owner: &ArtifactOwner,
        bytes: &[u8],
        mediaType: &str,
        metadata: Value,
    ) -> Result<ArtifactRef> {
        self.publishOwned(owner, bytes, mediaType, metadata).await
    }
}

#[async_trait]
impl ArmillaryCore::SessionMediaPort for Store {
    async fn describe(&self, session: &str, id: &str) -> Result<ArtifactRef> {
        self.openArtifact(session, id)
            .await
            .map(|(reference, _)| reference)
    }

    async fn read(&self, session: &str, id: &str, limit: usize) -> Result<(ArtifactRef, Vec<u8>)> {
        self.artifactBounded(&ArmillaryCore::sessionArtifacts(session), id, limit)
            .await
    }
    async fn publishMedia(
        &self,
        session: &str,
        bytes: &[u8],
        mediaType: &str,
        metadata: Value,
    ) -> Result<ArtifactRef> {
        self.publishAttachment(session, bytes, mediaType, metadata)
            .await
    }
}

/// The owner an artifacts row names.
fn rowOwner(row: &SqliteRow) -> ArtifactOwner {
    match row.get::<Option<String>, _>("CallId") {
        Some(call) => ArmillaryCore::callArtifacts(&call),
        None => ArmillaryCore::sessionArtifacts(row.get("SessionId")),
    }
}

/// Media types a message may carry as an attachment.
pub const ATTACHMENT_MEDIA: &[&str] = &["image/png", "image/jpeg", "application/pdf", "audio/wav"];

/// Artifact blocks for the attachments of a user message, in order: each must
/// be an artifact of `session` with a media type a model can be sent.
pub(crate) async fn attachmentBlocks(
    transaction: &mut sqlx::Transaction<'_, Sqlite>,
    session: &str,
    attachments: Option<&Vec<String>>,
) -> Result<Vec<ArmillaryProtocol::ContentBlock>> {
    let owner = ArtifactOwner {
        kind: "session".into(),
        id: session.into(),
    };
    let mut blocks = Vec::new();
    for key in attachments.into_iter().flatten() {
        let reference = artifactReference(&mut **transaction, &owner, key).await?;
        if !ATTACHMENT_MEDIA.contains(&reference.mediaType.as_str()) {
            return Err(Fault::new(
                "attachment.format",
                "Attachment must be a PNG, JPEG, PDF or WAV artifact",
            ));
        }
        blocks.push(ArmillaryProtocol::ContentBlock {
            kind: "artifact".into(),
            text: None,
            toolCall: None,
            toolResult: None,
            artifact: Some(reference),
            nativeTool: None,
        });
    }
    Ok(blocks)
}
