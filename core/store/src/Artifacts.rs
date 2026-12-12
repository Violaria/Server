//! Content-addressed artifacts, and backup and restore of a data directory.
use super::*;

/// One artifact, as published and as read back.
const ArtifactBytes: usize = ArmillaryProtocol::LimitArtifactBytes as usize;

#[derive(Clone, Copy)]
enum Reuse {
    Never,
    Content,
    Metadata,
}

/// The column of the artifacts table that names an owner of this kind, and
/// the table the owner is recorded in.
fn OwnerColumns(Owner: &ArtifactOwner) -> Result<(&'static str, &'static str)> {
    match Owner.Kind.as_str() {
        "Session" => Ok(("SessionId", "Sessions")),
        "Call" => Ok(("CallId", "ModelCalls")),
        _ => Err(Fault::New("Artifact.Owner", "Unknown artifact owner kind")),
    }
}
fn MissingOwner(Owner: &ArtifactOwner) -> Fault {
    match Owner.Kind.as_str() {
        "Call" => Fault::New("Call.NotFound", "Model call does not exist"),
        _ => Fault::New("Session.NotFound", "Session does not exist"),
    }
}

impl Store {
    pub async fn SessionMedia(
        &self,
        Session: &str,
        Before: Option<i64>,
    ) -> Result<MediaArtifactPage> {
        const Page: usize = 32;
        let Rows = sqlx::query(
            "SELECT rowid AS RowId,Body FROM Artifacts WHERE SessionId=?
             AND (? IS NULL OR rowid < ?)
             AND json_extract(Body, '$.Metadata.Kind') IN ('ImageAttachment','AudioAttachment','MediaResult')
             ORDER BY rowid DESC LIMIT ?",
        )
        .bind(Session)
        .bind(Before)
        .bind(Before)
        .bind(Page as i64 + 1)
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?;
        let Items = Rows
            .iter()
            .take(Page)
            .map(|Row| Decode(Row.get("Body")))
            .collect::<Result<_>>()?;
        let NextBefore =
            (Rows.len() > Page).then(|| Rows[Page - 1].get::<i64, _>("RowId").to_string());
        Ok(MediaArtifactPage { Items, NextBefore })
    }

    pub async fn PublishArtifact(
        &self,
        Session: &str,
        Bytes: &[u8],
        MediaType: &str,
        Metadata: Value,
    ) -> Result<ArtifactRef> {
        self.PublishOwned(
            &ArmillaryServerPorts::SessionArtifacts(Session),
            Bytes,
            MediaType,
            Metadata,
        )
        .await
    }
    /// Reuse the reference of an identical document already published in this Session.
    pub async fn PublishArtifactOnce(
        &self,
        Session: &str,
        Bytes: &[u8],
        MediaType: &str,
        Metadata: Value,
    ) -> Result<ArtifactRef> {
        self.Publish(
            &ArmillaryServerPorts::SessionArtifacts(Session),
            Bytes,
            MediaType,
            Metadata,
            Reuse::Content,
        )
        .await
    }
    /// Reimporting identical bytes with matching upload provenance reuses its receipt.
    pub async fn PublishAttachment(
        &self,
        Session: &str,
        Bytes: &[u8],
        MediaType: &str,
        Metadata: Value,
    ) -> Result<ArtifactRef> {
        self.Publish(
            &ArmillaryServerPorts::SessionArtifacts(Session),
            Bytes,
            MediaType,
            Metadata,
            Reuse::Metadata,
        )
        .await
    }
    pub(crate) async fn PublishOwned(
        &self,
        Owner: &ArtifactOwner,
        Bytes: &[u8],
        MediaType: &str,
        Metadata: Value,
    ) -> Result<ArtifactRef> {
        self.Publish(Owner, Bytes, MediaType, Metadata, Reuse::Never)
            .await
    }
    async fn Publish(
        &self,
        Owner: &ArtifactOwner,
        Bytes: &[u8],
        MediaType: &str,
        Metadata: Value,
        Reuse: Reuse,
    ) -> Result<ArtifactRef> {
        let (Column, Parent) = OwnerColumns(Owner)?;
        if Bytes.len() > ArtifactBytes {
            return Err(Fault::New(
                "Artifact.Limit",
                format!(
                    "Artifact exceeds the {} publication limit",
                    ArmillaryServerPorts::Limits::ByteSize(ArtifactBytes)
                ),
            ));
        }
        let Owned: bool =
            sqlx::query_scalar(&format!("SELECT EXISTS(SELECT 1 FROM {Parent} WHERE Id=?)"))
                .bind(&Owner.Id)
                .fetch_one(&self.Pool)
                .await
                .map_err(Database)?;
        if !Owned {
            return Err(MissingOwner(Owner));
        }
        // Content becomes durable under its digest before any row names it, and
        // no database writer waits on that I/O. Until the row commits the file
        // is an orphan, so the `collect_orphans` grace period must exceed the
        // time a publication can wait for the write lock.
        let DataDir = self.DataDir.clone();
        let Content = Bytes.to_vec();
        let Hash = tokio::task::spawn_blocking(move || -> std::io::Result<String> {
            use std::io::Write;
            let Hash = Digest(&Content);
            let mut File = tempfile::NamedTempFile::new_in(DataDir.join("staging"))?;
            File.write_all(&Content)?;
            File.as_file().sync_all()?;
            File.persist(DataDir.join("artifacts").join(&Hash))
                .map_err(|Error| Error.error)?;
            std::fs::File::open(DataDir.join("artifacts"))?.sync_all()?;
            Ok(Hash)
        })
        .await
        .map_err(Database)?
        .map_err(Database)?;
        let Reference = ArtifactRef {
            Id: Id(),
            Owner: Owner.clone(),
            Sha256: Hash.clone(),
            Size: Bytes.len().to_string(),
            MediaType: MediaType.into(),
            Metadata,
        };
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        if !matches!(Reuse, Reuse::Never)
            && let Some(Encoded) = sqlx::query_scalar::<_, String>(&format!(
                "SELECT Body FROM Artifacts WHERE {Column}=? AND Sha256=?
             AND json_extract(Body,'$.MediaType')=?
             AND (? OR json_extract(Body,'$.Metadata')=json(?)) ORDER BY Id LIMIT 1"
            ))
            .bind(&Owner.Id)
            .bind(&Hash)
            .bind(MediaType)
            .bind(matches!(Reuse, Reuse::Content))
            .bind(Encode(&Reference.Metadata)?)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
        {
            let Reference = Decode(&Encoded)?;
            Transaction.Commit().await.map_err(Database)?;
            return Ok(Reference);
        }
        sqlx::query(&format!(
            "INSERT INTO Artifacts(Id,{Column},Sha256,Size,Body) VALUES(?,?,?,?,?)"
        ))
        .bind(&Reference.Id)
        .bind(&Owner.Id)
        .bind(Hash)
        .bind(Bytes.len() as i64)
        .bind(Encode(&Reference)?)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Reference)
    }
    /// Stored identity of an artifact owned by `session` whose content file
    /// exists with the recorded size. The content itself is not read, so a
    /// same-sized corruption is found only when the artifact is read.
    pub(crate) async fn StoredArtifact<'e>(
        &self,
        Executor: impl sqlx::Executor<'e, Database = Sqlite>,
        Session: &str,
        Key: &str,
    ) -> Result<ArtifactRef> {
        Ok(self
            .OpenStored(
                Executor,
                &ArmillaryServerPorts::SessionArtifacts(Session),
                Key,
            )
            .await?
            .0)
    }
    /// The stored identity of an artifact owned by `session` and its content
    /// file, opened for reading. The size is checked on the opened file; the
    /// content is not read, so the reader verifies the digest as it consumes it.
    pub async fn OpenArtifact(
        &self,
        Session: &str,
        Key: &str,
    ) -> Result<(ArtifactRef, tokio::fs::File)> {
        self.OpenStored(
            &self.Pool,
            &ArmillaryServerPorts::SessionArtifacts(Session),
            Key,
        )
        .await
    }
    pub(crate) async fn OpenStored<'e>(
        &self,
        Executor: impl sqlx::Executor<'e, Database = Sqlite>,
        Owner: &ArtifactOwner,
        Key: &str,
    ) -> Result<(ArtifactRef, tokio::fs::File)> {
        let Reference = ArtifactReference(Executor, Owner, Key).await?;
        let Missing = |_| Fault::New("Artifact.Missing", "Artifact content is missing");
        let File = tokio::fs::File::open(self.DataDir.join("artifacts").join(&Reference.Sha256))
            .await
            .map_err(Missing)?;
        let Stored = File.metadata().await.map_err(Missing)?;
        if !Stored.is_file() || Stored.len().to_string() != Reference.Size {
            return Err(Fault::New(
                "Artifact.Corrupt",
                "Artifact checksum or size is invalid",
            ));
        }
        Ok((Reference, File))
    }
    pub async fn Artifact(&self, Session: &str, Key: &str) -> Result<(ArtifactRef, Vec<u8>)> {
        self.ArtifactBounded(
            &ArmillaryServerPorts::SessionArtifacts(Session),
            Key,
            ArtifactBytes,
        )
        .await
    }
    pub(crate) async fn ArtifactBounded(
        &self,
        Owner: &ArtifactOwner,
        Key: &str,
        Limit: usize,
    ) -> Result<(ArtifactRef, Vec<u8>)> {
        let Limit = Limit.min(ArtifactBytes);
        let Reference = ArtifactReference(&self.Pool, Owner, Key).await?;
        if !Reference
            .Size
            .parse::<usize>()
            .is_ok_and(|Size| Size <= Limit)
        {
            return Err(Fault::New(
                "Artifact.Reference",
                "Stored artifact identity or size is invalid",
            ));
        }
        use tokio::io::AsyncReadExt;
        let mut File =
            tokio::fs::File::open(self.DataDir.join("artifacts").join(&Reference.Sha256))
                .await
                .map_err(|_| Fault::New("Artifact.Missing", "Artifact content is missing"))?
                .take(Limit as u64 + 1);
        let mut Bytes = Vec::new();
        File.read_to_end(&mut Bytes)
            .await
            .map_err(|_| Fault::New("Artifact.Missing", "Artifact content could not be read"))?;
        if Bytes.len() > Limit {
            return Err(Fault::New(
                "Artifact.Limit",
                "Artifact content exceeds the read limit",
            ));
        }
        if Digest(&Bytes) != Reference.Sha256 || Bytes.len().to_string() != Reference.Size {
            return Err(Fault::New(
                "Artifact.Corrupt",
                "Artifact checksum or size is invalid",
            ));
        }
        Ok((Reference, Bytes))
    }
    pub async fn CollectOrphans(&self, Grace: Duration) -> Result<usize> {
        let _Guard = self.Write.Lock().await;
        let Hashes: Vec<String> = sqlx::query_scalar("SELECT DISTINCT Sha256 FROM Artifacts")
            .fetch_all(&self.Pool)
            .await
            .map_err(Database)?;
        let mut Count = 0;
        for Directory in ["staging", "artifacts"] {
            let mut Entries = tokio::fs::read_dir(self.DataDir.join(Directory))
                .await
                .map_err(Database)?;
            while let Some(Entry) = Entries.next_entry().await.map_err(Database)? {
                let Name = Entry.file_name().to_string_lossy().into_owned();
                if Directory == "artifacts" && Hashes.contains(&Name) {
                    continue;
                }
                let Meta = Entry.metadata().await.map_err(Database)?;
                if Meta.is_file()
                    // A modification time in the future has no age yet: the file is kept.
                    && Meta.modified().map_err(Database)?.elapsed().unwrap_or_default() >= Grace
                {
                    tokio::fs::remove_file(Entry.path())
                        .await
                        .map_err(Database)?;
                    Count += 1;
                }
            }
        }
        Ok(Count)
    }
    pub async fn Backup(&self, Destination: &Path) -> Result<()> {
        if Destination.exists() {
            return Err(Fault::New(
                "Backup.Exists",
                "Backup destination must not exist",
            ));
        }
        tokio::fs::create_dir_all(Destination.join("artifacts"))
            .await
            .map_err(Database)?;
        let Target = Destination.join("armillarium.sqlite3");
        // Writers are excluded only while the database copy and the artifact
        // list are taken, so both describe one state. Artifact rows and the
        // content they name are never removed, so copying needs no lock.
        let Rows = {
            let _Guard = self.Write.Lock().await;
            sqlx::query("VACUUM INTO ?")
                .bind(Target.to_string_lossy().as_ref())
                .execute(&self.Pool)
                .await
                .map_err(Database)?;
            sqlx::query("SELECT SessionId,CallId,Id FROM Artifacts")
                .fetch_all(&self.Pool)
                .await
                .map_err(Database)?
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            tokio::fs::set_permissions(Destination, std::fs::Permissions::from_mode(0o700))
                .await
                .map_err(Database)?;
        }
        let mut Artifacts = BTreeMap::new();
        for Row in Rows {
            let (Reference, Bytes) = self
                .ArtifactBounded(&RowOwner(&Row), Row.get("Id"), ArtifactBytes)
                .await?;
            Artifacts.insert(Reference.Sha256.clone(), Reference.Size.clone());
            tokio::fs::write(Destination.join("artifacts").join(Reference.Sha256), Bytes)
                .await
                .map_err(Database)?;
        }
        let HostId = match tokio::fs::read_to_string(self.DataDir.join("host-id")).await {
            Ok(Value) => {
                uuid::Uuid::parse_str(Value.trim())
                    .map_err(|_| Fault::New("Backup.Identity", "Host identity is invalid"))?;
                Some(Value.trim().to_owned())
            }
            Err(Error) if Error.kind() == std::io::ErrorKind::NotFound => None,
            Err(Error) => return Err(Database(Error)),
        };
        tokio::fs::write(
            Destination.join("backup.json"),
            Encode(&json!({"SchemaVersion":SchemaVersion,"ProtocolVersion":"1.0","Complete":true,"DatabaseSha256":Digest(&tokio::fs::read(&Target).await.map_err(Database)?),"Artifacts":Artifacts,"HostId":HostId,"DerivedMemoryIndexes":"rebuildFromStagedSources"}))?,
        )
        .await
        .map_err(Database)?;
        Ok(())
    }
}
impl Store {
    pub async fn Restore(Backup: &Path, Destination: &Path) -> Result<()> {
        if Destination.exists() {
            return Err(Fault::New(
                "Backup.Exists",
                "Restore destination must not exist",
            ));
        }
        let Manifest: Value = Decode(
            &tokio::fs::read_to_string(Backup.join("backup.json"))
                .await
                .map_err(|_| {
                    Fault::New("Backup.Incomplete", "Backup has no completion manifest")
                })?,
        )?;
        if Manifest["Complete"] != true
            || !matches!(
                Manifest["SchemaVersion"].as_u64(),
                Some(crate::OldestSchema..=SchemaVersion)
            )
        {
            return Err(Fault::New(
                "Backup.Incompatible",
                "Backup is incomplete or has an unsupported schema",
            ));
        }
        let DatabaseBytes = tokio::fs::read(Backup.join("armillarium.sqlite3"))
            .await
            .map_err(Database)?;
        if Some(Digest(&DatabaseBytes).as_str()) != Manifest["DatabaseSha256"].as_str() {
            return Err(Fault::New(
                "Backup.Corrupt",
                "Backup database checksum mismatch",
            ));
        }
        let BackupPool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(Backup.join("armillarium.sqlite3"))
                    .read_only(true),
            )
            .await
            .map_err(Database)?;
        let Schema: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&BackupPool)
            .await
            .map_err(Database)?;
        BackupPool.close().await;
        if Some(Schema as u64) != Manifest["SchemaVersion"].as_u64() {
            return Err(Fault::New(
                "Backup.Corrupt",
                "Database schema disagrees with backup manifest",
            ));
        }
        let Artifacts = Manifest["Artifacts"]
            .as_object()
            .ok_or_else(|| Fault::New("Backup.Corrupt", "Backup artifact manifest is missing"))?;
        let Parent = Destination.parent().ok_or_else(|| {
            Fault::New(
                "Backup.Destination",
                "Restore destination needs a parent directory",
            )
        })?;
        tokio::fs::create_dir_all(Parent).await.map_err(Database)?;
        let Staging = tempfile::tempdir_in(Parent).map_err(Database)?;
        tokio::fs::create_dir(Staging.path().join("artifacts"))
            .await
            .map_err(Database)?;
        tokio::fs::write(Staging.path().join("armillarium.sqlite3"), DatabaseBytes)
            .await
            .map_err(Database)?;
        if let Some(HostId) = Manifest.get("HostId").filter(|Value| !Value.is_null()) {
            let HostId = HostId.as_str().ok_or_else(|| {
                Fault::New("Backup.Corrupt", "Backup Host identity must be a UUID")
            })?;
            uuid::Uuid::parse_str(HostId)
                .map_err(|_| Fault::New("Backup.Corrupt", "Backup Host identity is invalid"))?;
            let Path = Staging.path().join("host-id");
            tokio::fs::write(&Path, HostId).await.map_err(Database)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                tokio::fs::set_permissions(Path, std::fs::Permissions::from_mode(0o600))
                    .await
                    .map_err(Database)?;
            }
        }
        for (Hash, Size) in Artifacts {
            if Hash.len() != 64 || !Hash.bytes().all(|Byte| Byte.is_ascii_hexdigit()) {
                return Err(Fault::New("Backup.Corrupt", "Invalid artifact digest"));
            }
            let Bytes = tokio::fs::read(Backup.join("artifacts").join(Hash))
                .await
                .map_err(|_| Fault::New("Artifact.Missing", "Backup artifact is missing"))?;
            if Digest(&Bytes) != *Hash || Some(Bytes.len().to_string().as_str()) != Size.as_str() {
                return Err(Fault::New(
                    "Artifact.Corrupt",
                    "Backup artifact checksum or size mismatch",
                ));
            }
            tokio::fs::write(Staging.path().join("artifacts").join(Hash), Bytes)
                .await
                .map_err(Database)?;
        }
        let Restored = Self::Open(Staging.path()).await?;
        let Integrity: String = sqlx::query_scalar("PRAGMA integrity_check")
            .fetch_one(&Restored.Pool)
            .await
            .map_err(Database)?;
        // SQLite answers in its own lowercase words.
        if Integrity != "ok" {
            return Err(Fault::New(
                "Backup.Corrupt",
                "Restored database failed integrity check",
            ));
        }
        let Violations = sqlx::query("PRAGMA foreign_key_check")
            .fetch_all(&Restored.Pool)
            .await
            .map_err(Database)?;
        if !Violations.is_empty() {
            return Err(Fault::New(
                "Backup.Corrupt",
                "Restored database has broken references",
            ));
        }
        let Rows = sqlx::query("SELECT Id,SessionId,CallId FROM Artifacts")
            .fetch_all(&Restored.Pool)
            .await
            .map_err(Database)?;
        for Row in Rows {
            Restored
                .ArtifactBounded(&RowOwner(&Row), Row.get("Id"), ArtifactBytes)
                .await?;
        }
        Restored.ValidateNativeHistory().await?;
        // Backups contain authoritative originals and staged vectors, not Lance
        // files. Explicit restore queues reconstruction and removes stale ready
        // pointers before a Host can observe a nonexistent derived index.
        Restored.RestoreMemoryIndexes().await?;
        Restored.Close().await;
        tokio::fs::rename(Staging.path(), Destination)
            .await
            .map_err(Database)?;
        Ok(())
    }
}
/// Stored identity of an artifact owned by `session`, with a digest that is
/// safe to use as its content file name.
pub(crate) async fn ArtifactReference<'e>(
    Executor: impl sqlx::Executor<'e, Database = Sqlite>,
    Owner: &ArtifactOwner,
    Key: &str,
) -> Result<ArtifactRef> {
    let (Column, _) = OwnerColumns(Owner)?;
    let Body: Option<String> = sqlx::query_scalar(&format!(
        "SELECT Body FROM Artifacts WHERE Id=? AND {Column}=?"
    ))
    .bind(Key)
    .bind(&Owner.Id)
    .fetch_optional(Executor)
    .await
    .map_err(Database)?;
    let Reference: ArtifactRef = Decode(&Body.ok_or_else(|| {
        Fault::New(
            "Artifact.NotFound",
            "Artifact is absent or belongs to another Session",
        )
    })?)?;
    if Reference.Id != Key
        || Reference.Owner != *Owner
        || Reference.Sha256.len() != 64
        || !Reference
            .Sha256
            .bytes()
            .all(|Byte| Byte.is_ascii_hexdigit())
    {
        return Err(Fault::New(
            "Artifact.Reference",
            "Stored artifact identity or size is invalid",
        ));
    }
    Ok(Reference)
}
#[async_trait]
impl ArmillaryServerPorts::ArtifactPublisher for Store {
    async fn Publish(
        &self,
        Owner: &ArtifactOwner,
        Bytes: &[u8],
        MediaType: &str,
        Metadata: Value,
    ) -> Result<ArtifactRef> {
        self.PublishOwned(Owner, Bytes, MediaType, Metadata).await
    }
}

#[async_trait]
impl ArmillaryServerPorts::SessionMediaPort for Store {
    async fn Describe(&self, Session: &str, Id: &str) -> Result<ArtifactRef> {
        self.OpenArtifact(Session, Id)
            .await
            .map(|(Reference, _)| Reference)
    }

    async fn Read(&self, Session: &str, Id: &str, Limit: usize) -> Result<(ArtifactRef, Vec<u8>)> {
        self.ArtifactBounded(&ArmillaryServerPorts::SessionArtifacts(Session), Id, Limit)
            .await
    }
    async fn PublishMedia(
        &self,
        Session: &str,
        Bytes: &[u8],
        MediaType: &str,
        Metadata: Value,
    ) -> Result<ArtifactRef> {
        self.PublishAttachment(Session, Bytes, MediaType, Metadata)
            .await
    }
}

/// The owner an artifacts row names.
fn RowOwner(Row: &SqliteRow) -> ArtifactOwner {
    match Row.get::<Option<String>, _>("CallId") {
        Some(Call) => ArmillaryServerPorts::CallArtifacts(&Call),
        None => ArmillaryServerPorts::SessionArtifacts(Row.get("SessionId")),
    }
}

/// Media types a message may carry as an attachment.
pub const AttachmentMedia: &[&str] = &["image/png", "image/jpeg", "application/pdf", "audio/wav"];

/// Artifact blocks for the attachments of a user message, in order: each must
/// be an artifact of `session` with a media type a model can be sent.
pub(crate) async fn AttachmentBlocks(
    Transaction: &mut sqlx::Transaction<'_, Sqlite>,
    Session: &str,
    Attachments: Option<&Vec<String>>,
) -> Result<Vec<ArmillaryProtocol::ContentBlock>> {
    let Owner = ArtifactOwner {
        Kind: "Session".into(),
        Id: Session.into(),
    };
    let mut Blocks = Vec::new();
    for Key in Attachments.into_iter().flatten() {
        let Reference = ArtifactReference(&mut **Transaction, &Owner, Key).await?;
        if !AttachmentMedia.contains(&Reference.MediaType.as_str()) {
            return Err(Fault::New(
                "Attachment.Format",
                "Attachment must be a PNG, JPEG, PDF or WAV artifact",
            ));
        }
        Blocks.push(ArmillaryProtocol::ContentBlock {
            Kind: "Artifact".into(),
            Text: None,
            ToolCall: None,
            ToolResult: None,
            Artifact: Some(Reference),
            NativeTool: None,
        });
    }
    Ok(Blocks)
}
