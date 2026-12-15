//! Private credential database. Ordinary configuration backups/queries never carry values.
use crate::*;
use ArmillaryServerPorts::Credentials::CredentialProvider;

pub struct CredentialVault {
    Pool: SqlitePool,
}
/// A write that states no expected revision expects a credential that was
/// never written.
const UnwrittenRevision: u64 = 0;
fn VaultError(_: impl std::fmt::Display) -> Fault {
    Fault::New("Secret.Storage", "Credential storage is unavailable")
}
pub fn ManagedReference(Reference: &str) -> bool {
    Reference.strip_prefix("managed:").is_some_and(|Id| {
        !Id.is_empty()
            && Reference.len() <= 128
            && Id
                .bytes()
                .all(|Byte| Byte.is_ascii_alphanumeric() || b"._-".contains(&Byte))
    })
}
impl CredentialVault {
    pub async fn Open(Directory: &Path) -> Result<Arc<Self>> {
        if !Directory.exists() {
            let mut Builder = std::fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                Builder.mode(0o700);
            }
            Builder.create(Directory).map_err(VaultError)?;
        }
        let Meta = std::fs::symlink_metadata(Directory).map_err(VaultError)?;
        if !Meta.is_dir() || Meta.file_type().is_symlink() {
            return Err(VaultError("Invalid credential directory"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if Meta.permissions().mode() & 0o077 != 0 {
                return Err(VaultError("Unsafe directory permissions"));
            }
        }
        let Path = Directory.join("credentials.sqlite3");
        let mut Options = std::fs::OpenOptions::new();
        Options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            Options.mode(0o600);
        }
        match Options.open(&Path) {
            Ok(File) => File.sync_all().map_err(VaultError)?,
            Err(Error) if Error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(Error) => return Err(VaultError(Error)),
        }
        let Meta = std::fs::symlink_metadata(&Path).map_err(VaultError)?;
        if !Meta.is_file() || Meta.file_type().is_symlink() {
            return Err(VaultError("Invalid credential file"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if Meta.permissions().mode() & 0o077 != 0 {
                return Err(VaultError("Unsafe credential permissions"));
            }
        }
        let Options = SqliteConnectOptions::new()
            .filename(Path)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(sqlx::sqlite::SqliteSynchronous::Full)
            .busy_timeout(Duration::from_secs(5));
        let Pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(Options)
            .await
            .map_err(VaultError)?;
        sqlx::raw_sql("CREATE TABLE IF NOT EXISTS credentials(reference TEXT PRIMARY KEY, Revision INTEGER NOT NULL, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS writes(reference TEXT NOT NULL, operation TEXT NOT NULL, digest TEXT NOT NULL, Revision INTEGER NOT NULL, PRIMARY KEY(reference,operation));")
            .execute(&Pool).await.map_err(VaultError)?;
        Ok(Arc::new(Self { Pool }))
    }
    pub async fn Write(
        &self,
        Request: &GatewayCredentialWrite,
    ) -> Result<GatewayCredentialReceipt> {
        ValidateDocument("GatewayCredentialWrite", &json!(Request))
            .map_err(|_| Fault::New("Secret.Invalid", "Invalid credential request"))?;
        if !ManagedReference(&Request.SecretRef) {
            return Err(Fault::New(
                "Secret.ReadOnly",
                "Only managed credential references are writable",
            ));
        }
        if Request.Value.len() > 16384
            || Request.Value.trim() != Request.Value
            || Request.Value.chars().any(char::is_control)
        {
            return Err(Fault::New(
                "Secret.Invalid",
                "Credential must be a bounded nonempty single line without surrounding whitespace",
            ));
        }
        let Digest = ArmillaryServerPorts::StableJson::Digest(Request);
        let Expected = match Request.ExpectedRevision {
            Some(Explicit) => Explicit,
            // A write without a revision can only create a credential.
            None => UnwrittenRevision,
        };
        let mut Transaction = BeginImmediate(&self.Pool).await.map_err(VaultError)?;
        let Prior: Option<(String, i64)> =
            sqlx::query_as("SELECT digest,Revision FROM writes WHERE reference=? AND operation=?")
                .bind(&Request.SecretRef)
                .bind(&Request.OperationId)
                .fetch_optional(&mut *Transaction)
                .await
                .map_err(VaultError)?;
        let Current: Option<i64> =
            sqlx::query_scalar("SELECT Revision FROM credentials WHERE reference=?")
                .bind(&Request.SecretRef)
                .fetch_optional(&mut *Transaction)
                .await
                .map_err(VaultError)?;
        let Current = crate::HeadRevision(Current);
        let Applied = if let Some((Old, Revision)) = Prior {
            if Old != Digest {
                return Err(Fault::New(
                    "Secret.OperationConflict",
                    "Credential operation differs from its accepted request",
                ));
            }
            Revision as u64
        } else {
            if Current != Expected {
                return Err(Fault::New(
                    "Secret.RevisionConflict",
                    "Credential revision has changed",
                )
                .Param("CurrentRevision", Current));
            }
            let Revision = Current
                .checked_add(1)
                .filter(|Next| *Next <= ArmillaryServerPorts::Limits::ExactInteger)
                .ok_or_else(|| {
                    Fault::New("Secret.Capacity", "Credential revision limit reached")
                })?;
            sqlx::query("INSERT INTO credentials(reference,Revision,value) VALUES(?,?,?) ON CONFLICT(reference) DO UPDATE SET Revision=excluded.Revision,value=excluded.value")
                .bind(&Request.SecretRef).bind(Revision as i64).bind(&Request.Value).execute(&mut *Transaction).await.map_err(VaultError)?;
            sqlx::query("INSERT INTO writes(reference,operation,digest,Revision) VALUES(?,?,?,?)")
                .bind(&Request.SecretRef)
                .bind(&Request.OperationId)
                .bind(Digest)
                .bind(Revision as i64)
                .execute(&mut *Transaction)
                .await
                .map_err(VaultError)?;
            Revision
        };
        Transaction.commit().await.map_err(VaultError)?;
        Ok(GatewayCredentialReceipt {
            SecretRef: Request.SecretRef.clone(),
            OperationId: Request.OperationId.clone(),
            AppliedRevision: Applied,
            Status: self.Status(&Request.SecretRef).await?,
        })
    }
    pub async fn Close(&self) {
        self.Pool.close().await;
    }
}
#[async_trait]
impl CredentialProvider for CredentialVault {
    fn AcceptsReference(&self, Reference: &str) -> bool {
        ManagedReference(Reference)
    }
    async fn Value(&self, Reference: &str) -> Result<String> {
        if !ManagedReference(Reference) {
            return Err(Fault::New(
                "Secret.Missing",
                "Credential reference is unavailable",
            ));
        }
        sqlx::query_scalar("SELECT value FROM credentials WHERE reference=?")
            .bind(Reference)
            .fetch_optional(&self.Pool)
            .await
            .map_err(VaultError)?
            .ok_or_else(|| Fault::New("Secret.Missing", "Credential reference is unavailable"))
    }
    async fn Status(&self, Reference: &str) -> Result<GatewayCredentialStatus> {
        let Revision: Option<i64> =
            sqlx::query_scalar("SELECT Revision FROM credentials WHERE reference=?")
                .bind(Reference)
                .fetch_optional(&self.Pool)
                .await
                .map_err(VaultError)?;
        Ok(GatewayCredentialStatus {
            SecretRef: Reference.into(),
            Configured: Revision.is_some(),
            Ready: Some(Revision.is_some()),
            Revision: Some(crate::HeadRevision(Revision)),
            Writable: Some(ManagedReference(Reference)),
        })
    }
}
