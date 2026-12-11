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

impl Host {
    pub async fn CompactionSettings(&self, Caller: &Caller) -> Result<CompactionSettings> {
        let _Gate = self.CompactionGate.lock().await;
        Ok(Read(&self.Config.DataDir)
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
        let mut All = Read(&self.Config.DataDir).await?;
        let Key = CallerKey(Caller);
        let Current = All.get(&Key).cloned().unwrap_or_else(Initial);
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
        Write(&self.Config.DataDir, &All).await?;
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
            Read(&self.Config.DataDir)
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

/// Idle time after which a prompt cache has expired, for drivers that declare none.
const PromptCacheSeconds: u64 = 300;

impl Host {
    /// After `run` ends, waits out the prompt cache lifetime and compacts the Session if it is
    /// still idle and its context is past half of its compaction window.
    pub(crate) fn ScheduleIdleCompaction(self: &Arc<Self>, Session: String, Run: String) {
        if self.Shutdown.is_cancelled() {
            return;
        }
        let Host = self.clone();
        tokio::spawn(async move {
            let Idle = Host.PromptCacheLifetime(&Run).await;
            tokio::select! {
                _ = Host.Shutdown.cancelled() => return,
                _ = tokio::time::sleep(Idle) => {}
            }
            if let Err(Error) = Host.IdleCompaction(&Session, &Run).await
                && Error.Code != "Run.Active"
            {
                eprintln!(
                    "Idle compaction of Session {Session} failed: {}",
                    Error.Code
                );
            }
        });
    }
    /// How long the provider of `run`'s instance keeps an unused prompt cache: the next
    /// request after it pays for the whole context again.
    async fn PromptCacheLifetime(&self, Run: &str) -> std::time::Duration {
        let Instance = self
            .Store
            .RunSnapshot(Run)
            .await
            .ok()
            .map(|Snapshot| Snapshot.Instance);
        let Seconds = Instance
            .and_then(|Instance| {
                let Declared = self
                    .Driver
                    .Manifests()
                    .into_iter()
                    .find(|Manifest| Manifest.Id.as_str() == Instance.Driver.as_str())
                    .and_then(|Manifest| Manifest.PromptCacheSeconds);
                ArmillaryDrivers::Native::PromptCacheSeconds(&Instance, Declared)
            })
            .unwrap_or(PromptCacheSeconds);
        std::time::Duration::from_secs(Seconds)
    }
    async fn IdleCompaction(self: &Arc<Self>, Session: &str, Run: &str) -> Result<()> {
        if self.Store.Session(Session).await?.State != ArmillaryProtocol::SessionState::Active {
            return Ok(());
        }
        let Finished = self.Store.Run(Run).await?;
        if Finished.State != RunState::Completed
            || Finished
                .Compaction
                .as_ref()
                .is_some_and(|Request| Request.Origin.is_some())
        {
            return Ok(());
        }
        let Snapshot = self.Store.RunSnapshot(Run).await?;
        // The Session's own setting decides before its owner's.
        let Enabled = match self.Store.SessionSettings(Session).await?.IdleCompaction {
            Some(Enabled) => Enabled,
            None => Snapshot
                .CompactionWindow
                .as_ref()
                .is_none_or(|Layers| Layers.IdleCompaction),
        };
        let Automatic = Snapshot
            .Recipe
            .Compaction
            .as_ref()
            .is_some_and(|Policy| Policy.Automatic.is_some());
        if !Enabled || !Automatic {
            return Ok(());
        }
        let Some(Reading) = self.Store.IdleCompactionReading(Session, Run).await? else {
            return Ok(());
        };
        let Window = Reading.Compaction.as_ref().map_or_else(
            || {
                ArmillaryCore::AutomaticCompaction::Window(
                    &Snapshot,
                    Reading.EffectiveContextTokens,
                )
                .0
            },
            |Compaction| Compaction.WindowTokens,
        );
        if !ArmillaryCore::AutomaticCompaction::IdleDue(&Reading, Window) {
            return Ok(());
        }
        let Request = RunRequest {
            Input: "/compact".into(),
            Compaction: Some(ArmillaryProtocol::CompactionRequest {
                Instructions: None,
                Reuse: None,
                Origin: Some("Idle".into()),
            }),
            CompactionWindow: None,
            Controls: None,
            Skill: None,
            AttemptOf: None,
            Workflow: None,
            Attachments: None,
        };
        let Caller = self.Store.RunDispatchCaller(Run).await?;
        self.StartSelected(
            &Caller,
            ExecutionActor::Host(HostActor {
                Kind: "Host".into(),
                Task: "idleCompaction".into(),
            }),
            Session,
            &format!("idle:{Run}"),
            Request,
            None,
        )
        .await
        .map(|_| ())
    }
}

/// A client's unsaved window as the pinned layer.
pub(crate) fn ClientPin(Window: Option<&CompactionWindowOverride>) -> Option<CompactionWindowPin> {
    Window.map(|Window| CompactionWindowPin {
        Tokens: Window.Tokens,
        Source: Window.Source.clone(),
    })
}
