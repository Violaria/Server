//! The exclusive lease covers store initialization, recovery and the lifetime of the Host.
use super::*;

pub(super) struct DataDirectory {
    pub Store: Store,
    pub Lock: std::fs::File,
}

impl DataDirectory {
    pub async fn Open(DataDir: &Path) -> Result<Self> {
        tokio::fs::create_dir_all(DataDir)
            .await
            .map_err(|Error| Fault::New("Storage.Directory", Error.to_string()))?;
        let DataLock = LockDataDirectory(DataDir)?;
        let Store = Store::Open(DataDir)
            .await
            .map_err(|Error| Error.Param("StartupPhase", "Store"))?;
        Ok(Self {
            Store,
            Lock: DataLock,
        })
    }
}

/// Takes the exclusive lock that makes this process the one Host of a data directory.
fn LockDataDirectory(DataDir: &Path) -> Result<std::fs::File> {
    let DataLock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(DataDir.join("service.lock"))
        .map_err(|Error| Fault::New("Storage.Lock", Error.to_string()))?;
    DataLock
        .try_lock()
        .map_err(|_| Fault::New("Server.DataInUse", "Another Host owns this data directory"))?;
    Ok(DataLock)
}

/// The identity is published by rename: `host-id` either is absent or holds a
/// complete, synced value, whenever the process stops.
pub(super) async fn PersistentId(Data: &Path) -> Result<String> {
    let Failure = |Error: std::io::Error| Fault::New("Storage.Identity", Error.to_string());
    let Path = Data.join("host-id");
    if !tokio::fs::try_exists(&Path).await.map_err(Failure)? {
        use tokio::io::AsyncWriteExt;
        let Pending = Data.join("host-id.pending");
        let mut Options = tokio::fs::OpenOptions::new();
        Options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        Options.mode(0o600);
        let mut File = Options.open(&Pending).await.map_err(Failure)?;
        File.write_all(Id().as_bytes()).await.map_err(Failure)?;
        File.sync_all().await.map_err(Failure)?;
        drop(File);
        tokio::fs::rename(&Pending, &Path).await.map_err(Failure)?;
        tokio::fs::File::open(Data)
            .await
            .map_err(Failure)?
            .sync_all()
            .await
            .map_err(Failure)?;
    }
    ReadHostId(Data).await
}

/// Read an already provisioned identity without opening or initializing a Host.
pub async fn ReadHostId(Data: &Path) -> Result<String> {
    let Value = tokio::fs::read_to_string(Data.join("host-id"))
        .await
        .map_err(|_| Fault::New("Storage.Identity", "Persistent Host identity unavailable"))?;
    uuid::Uuid::parse_str(Value.trim())
        .map_err(|_| Fault::New("Storage.Identity", "Invalid persistent Host identity"))?;
    Ok(Value.trim().into())
}

#[cfg(test)]
mod IdentityTests {
    use super::PersistentId;

    #[tokio::test]
    async fn AnInterruptedFirstWriteLeavesNoIdentityAndTheNextStartPublishesOne() {
        let Dir = tempfile::tempdir().unwrap();
        // A stop between create and rename leaves only the unpublished file.
        std::fs::write(Dir.path().join("host-id.pending"), "").unwrap();
        let First = PersistentId(Dir.path()).await.unwrap();
        assert!(!Dir.path().join("host-id.pending").exists());
        assert_eq!(
            std::fs::read_to_string(Dir.path().join("host-id")).unwrap(),
            First
        );
        assert_eq!(PersistentId(Dir.path()).await.unwrap(), First);
    }

    #[tokio::test]
    async fn APublishedIdentityIsNeverReplaced() {
        let Dir = tempfile::tempdir().unwrap();
        std::fs::write(Dir.path().join("host-id"), "not-an-identity").unwrap();
        let Error = PersistentId(Dir.path()).await.unwrap_err();
        assert_eq!(Error.Code, "Storage.Identity");
        assert_eq!(
            std::fs::read_to_string(Dir.path().join("host-id")).unwrap(),
            "not-an-identity"
        );
    }
}
