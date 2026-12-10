//! Private credential database. Ordinary configuration backups/queries never carry values.
use crate::*;
use ArmillaryCore::Credentials::CredentialProvider;

pub struct CredentialVault {
    pool: SqlitePool,
}
/// A write that states no expected revision expects a credential that was
/// never written.
const UNWRITTEN_REVISION: u64 = 0;
fn vaultError(_: impl std::fmt::Display) -> Fault {
    Fault::new("secret.storage", "Credential storage is unavailable")
}
pub fn managedReference(reference: &str) -> bool {
    reference.strip_prefix("managed:").is_some_and(|id| {
        !id.is_empty()
            && reference.len() <= 128
            && id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
    })
}
impl CredentialVault {
    pub async fn open(directory: &Path) -> Result<Arc<Self>> {
        if !directory.exists() {
            let mut builder = std::fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            builder.create(directory).map_err(vaultError)?;
        }
        let meta = std::fs::symlink_metadata(directory).map_err(vaultError)?;
        if !meta.is_dir() || meta.file_type().is_symlink() {
            return Err(vaultError("Invalid credential directory"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if meta.permissions().mode() & 0o077 != 0 {
                return Err(vaultError("Unsafe directory permissions"));
            }
        }
        let path = directory.join("credentials.sqlite3");
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        match options.open(&path) {
            Ok(file) => file.sync_all().map_err(vaultError)?,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(vaultError(error)),
        }
        let meta = std::fs::symlink_metadata(&path).map_err(vaultError)?;
        if !meta.is_file() || meta.file_type().is_symlink() {
            return Err(vaultError("Invalid credential file"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if meta.permissions().mode() & 0o077 != 0 {
                return Err(vaultError("Unsafe credential permissions"));
            }
        }
        let options = SqliteConnectOptions::new()
            .filename(path)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(sqlx::sqlite::SqliteSynchronous::Full)
            .busy_timeout(Duration::from_secs(5));
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .map_err(vaultError)?;
        sqlx::raw_sql("CREATE TABLE IF NOT EXISTS credentials(reference TEXT PRIMARY KEY, Revision INTEGER NOT NULL, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS writes(reference TEXT NOT NULL, operation TEXT NOT NULL, digest TEXT NOT NULL, Revision INTEGER NOT NULL, PRIMARY KEY(reference,operation));")
            .execute(&pool).await.map_err(vaultError)?;
        Ok(Arc::new(Self { pool }))
    }
    pub async fn write(
        &self,
        request: &GatewayCredentialWrite,
    ) -> Result<GatewayCredentialReceipt> {
        ValidateDocument("GatewayCredentialWrite", &json!(request))
            .map_err(|_| Fault::new("secret.invalid", "Invalid credential request"))?;
        if !managedReference(&request.secretRef) {
            return Err(Fault::new(
                "secret.readOnly",
                "Only managed credential references are writable",
            ));
        }
        if request.value.len() > 16384
            || request.value.trim() != request.value
            || request.value.chars().any(char::is_control)
        {
            return Err(Fault::new(
                "secret.invalid",
                "Credential must be a bounded nonempty single line without surrounding whitespace",
            ));
        }
        let digest = ArmillaryCore::StableJson::digest(request);
        let expected = request.expectedRevision.unwrap_or(UNWRITTEN_REVISION);
        let mut transaction = beginImmediate(&self.pool).await.map_err(vaultError)?;
        let prior: Option<(String, i64)> =
            sqlx::query_as("SELECT digest,Revision FROM writes WHERE reference=? AND operation=?")
                .bind(&request.secretRef)
                .bind(&request.operationId)
                .fetch_optional(&mut *transaction)
                .await
                .map_err(vaultError)?;
        let current: Option<i64> =
            sqlx::query_scalar("SELECT Revision FROM credentials WHERE reference=?")
                .bind(&request.secretRef)
                .fetch_optional(&mut *transaction)
                .await
                .map_err(vaultError)?;
        let current = crate::headRevision(current);
        let applied = if let Some((old, revision)) = prior {
            if old != digest {
                return Err(Fault::new(
                    "secret.operationConflict",
                    "Credential operation differs from its accepted request",
                ));
            }
            revision as u64
        } else {
            if current != expected {
                return Err(Fault::new(
                    "secret.revisionConflict",
                    "Credential revision has changed",
                )
                .param("currentRevision", current));
            }
            let revision = current
                .checked_add(1)
                .filter(|next| *next <= ArmillaryCore::Limits::EXACT_INTEGER)
                .ok_or_else(|| {
                    Fault::new("secret.capacity", "Credential revision limit reached")
                })?;
            sqlx::query("INSERT INTO credentials(reference,Revision,value) VALUES(?,?,?) ON CONFLICT(reference) DO UPDATE SET Revision=excluded.Revision,value=excluded.value")
                .bind(&request.secretRef).bind(revision as i64).bind(&request.value).execute(&mut *transaction).await.map_err(vaultError)?;
            sqlx::query("INSERT INTO writes(reference,operation,digest,Revision) VALUES(?,?,?,?)")
                .bind(&request.secretRef)
                .bind(&request.operationId)
                .bind(digest)
                .bind(revision as i64)
                .execute(&mut *transaction)
                .await
                .map_err(vaultError)?;
            revision
        };
        transaction.commit().await.map_err(vaultError)?;
        Ok(GatewayCredentialReceipt {
            secretRef: request.secretRef.clone(),
            operationId: request.operationId.clone(),
            appliedRevision: applied,
            status: self.status(&request.secretRef).await?,
        })
    }
    pub async fn close(&self) {
        self.pool.close().await;
    }
}
#[async_trait]
impl CredentialProvider for CredentialVault {
    fn acceptsReference(&self, reference: &str) -> bool {
        managedReference(reference)
    }
    async fn value(&self, reference: &str) -> Result<String> {
        if !managedReference(reference) {
            return Err(Fault::new(
                "secret.missing",
                "Credential reference is unavailable",
            ));
        }
        sqlx::query_scalar("SELECT value FROM credentials WHERE reference=?")
            .bind(reference)
            .fetch_optional(&self.pool)
            .await
            .map_err(vaultError)?
            .ok_or_else(|| Fault::new("secret.missing", "Credential reference is unavailable"))
    }
    async fn status(&self, reference: &str) -> Result<GatewayCredentialStatus> {
        let revision: Option<i64> =
            sqlx::query_scalar("SELECT Revision FROM credentials WHERE reference=?")
                .bind(reference)
                .fetch_optional(&self.pool)
                .await
                .map_err(vaultError)?;
        Ok(GatewayCredentialStatus {
            secretRef: reference.into(),
            configured: revision.is_some(),
            ready: Some(revision.is_some()),
            revision: Some(crate::headRevision(revision)),
            writable: Some(managedReference(reference)),
        })
    }
}
