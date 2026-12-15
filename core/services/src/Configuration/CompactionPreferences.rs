//! Each user's automatic compaction settings: one document in the data directory with
//! the settings of every principal, read and written whole. A Run freezes its Session
//! owner's settings, with a client's unsaved window, into its snapshot.
use crate::*;
use ArmillaryProtocol::{
    CompactionSettings, CompactionSettingsUpdate, CompactionWindowLayers, CompactionWindowOverride,
    CompactionWindowPin,
};
use std::path::Path;

const FileName: &str = "compaction.json";
const PendingName: &str = "compaction.json.pending";
/// The settings key of the embedded Host's owner, which has no principal.
const LocalOwner: &str = ":localOwner";

fn Failure(Error: impl std::fmt::Display) -> Fault {
    Fault::New("Storage.Compaction", Error.to_string())
}

fn Initial() -> CompactionSettings {
    CompactionSettings {
        Version: 0,
        AutoCompactWindow: None,
        Models: BTreeMap::new(),
        IdleCompaction: true,
    }
}

fn Key(Principal: Option<&str>) -> String {
    Principal.unwrap_or(LocalOwner).to_owned()
}

fn CallerKey(Caller: &Caller) -> String {
    match Caller {
        Caller::LocalOwner => Key(None),
        Caller::Principal { Id, .. } => Key(Some(Id)),
    }
}

async fn Read(Data: &Path) -> Result<BTreeMap<String, CompactionSettings>> {
    match tokio::fs::read(Data.join(FileName)).await {
        Ok(Bytes) => serde_json::from_slice(&Bytes).map_err(Failure),
        Err(Error) if Error.kind() == std::io::ErrorKind::NotFound => Ok(BTreeMap::new()),
        Err(Error) => Err(Failure(Error)),
    }
}

/// Published by rename, as the stage settings are.
async fn Write(Data: &Path, All: &BTreeMap<String, CompactionSettings>) -> Result<()> {
    use tokio::io::AsyncWriteExt;
    let Bytes = serde_json::to_vec(All).map_err(Failure)?;
    let Pending = Data.join(PendingName);
    let mut File = tokio::fs::File::create(&Pending).await.map_err(Failure)?;
    File.write_all(&Bytes).await.map_err(Failure)?;
    File.sync_all().await.map_err(Failure)?;
    drop(File);
    tokio::fs::rename(&Pending, Data.join(FileName))
        .await
        .map_err(Failure)?;
    tokio::fs::File::open(Data)
        .await
        .map_err(Failure)?
        .sync_all()
        .await
        .map_err(Failure)
}

impl ConfigurationService {
    pub async fn CompactionSettings(&self, Caller: &Caller) -> Result<CompactionSettings> {
        let _Gate = self.CompactionGate.lock().await;
        Ok(Read(&self.DataDir)
            .await?
            .remove(&CallerKey(Caller))
            .unwrap_or_else(Initial))
    }
    /// Stores the caller's settings as the version after `expectedVersion`, or answers
    /// `compaction.conflict` with the current version when another writer came first.
    pub async fn PublishCompactionSettings(
        &self,
        Caller: &Caller,
        Update: &CompactionSettingsUpdate,
    ) -> Result<CompactionSettings> {
        ArmillaryProtocol::ValidateDocument("CompactionSettingsUpdate", &json!(Update))
            .map_err(|Error| Fault::New("Compaction.Invalid", Error))?;
        let _Gate = self.CompactionGate.lock().await;
        let mut All = Read(&self.DataDir).await?;
        let Key = CallerKey(Caller);
        let Current = All.get(&Key).map_or_else(Initial, Clone::clone);
        if Current.Version != Update.ExpectedVersion {
            return Err(Fault::New(
                "Compaction.Conflict",
                "Compaction settings changed since they were read",
            )
            .Param("CurrentVersion", Current.Version));
        }
        let Settings = CompactionSettings {
            Version: Current.Version + 1,
            AutoCompactWindow: Update.AutoCompactWindow,
            Models: Update.Models.clone(),
            IdleCompaction: Update.IdleCompaction,
        };
        All.insert(Key, Settings.clone());
        Write(&self.DataDir, &All).await?;
        Ok(Settings)
    }
    /// The layers a Run of `session` freezes: its owner's settings and a pinned window
    /// from the client or the agent definition.
    pub(crate) async fn CompactionLayers(
        &self,
        Session: &str,
        Pinned: Option<CompactionWindowPin>,
    ) -> Result<CompactionWindowLayers> {
        let Principal = self.Store.SessionPrincipal(Session).await?;
        let Settings = {
            let _Gate = self.CompactionGate.lock().await;
            Read(&self.DataDir)
                .await?
                .remove(&Key(Principal.as_deref()))
                .unwrap_or_else(Initial)
        };
        Ok(CompactionWindowLayers {
            Pinned,
            AutoCompactWindow: Settings.AutoCompactWindow,
            Models: Settings.Models,
            IdleCompaction: Settings.IdleCompaction,
        })
    }
}
pub(crate) fn ClientPin(Window: Option<&CompactionWindowOverride>) -> Option<CompactionWindowPin> {
    Window.map(|Window| CompactionWindowPin {
        Tokens: Window.Tokens,
        Source: Window.Source.clone(),
    })
}
