//! Each user's automatic compaction settings: one document in the data directory with
//! the settings of every principal, read and written whole. A Run freezes its Session
//! owner's settings, with a client's unsaved window, into its snapshot.
use crate::*;
use ArmillaryProtocol::{
    CompactionSettings, CompactionSettingsUpdate, CompactionWindowLayers, CompactionWindowOverride,
    CompactionWindowPin,
};
use std::path::Path;

const FILE: &str = "compaction.json";
const PENDING: &str = "compaction.json.pending";
/// The settings key of the embedded Host's owner, which has no principal.
const LOCAL_OWNER: &str = ":localOwner";

fn failure(error: impl std::fmt::Display) -> Fault {
    Fault::new("storage.compaction", error.to_string())
}

fn initial() -> CompactionSettings {
    CompactionSettings {
        version: 0,
        autoCompactWindow: None,
        models: BTreeMap::new(),
        idleCompaction: true,
    }
}

fn key(principal: Option<&str>) -> String {
    principal.unwrap_or(LOCAL_OWNER).to_owned()
}

fn callerKey(caller: &Caller) -> String {
    match caller {
        Caller::LocalOwner => key(None),
        Caller::Principal { id, .. } => key(Some(id)),
    }
}

async fn read(data: &Path) -> Result<BTreeMap<String, CompactionSettings>> {
    match tokio::fs::read(data.join(FILE)).await {
        Ok(bytes) => serde_json::from_slice(&bytes).map_err(failure),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(BTreeMap::new()),
        Err(error) => Err(failure(error)),
    }
}

/// Published by rename, as the stage settings are.
async fn write(data: &Path, all: &BTreeMap<String, CompactionSettings>) -> Result<()> {
    use tokio::io::AsyncWriteExt;
    let bytes = serde_json::to_vec(all).map_err(failure)?;
    let pending = data.join(PENDING);
    let mut file = tokio::fs::File::create(&pending).await.map_err(failure)?;
    file.write_all(&bytes).await.map_err(failure)?;
    file.sync_all().await.map_err(failure)?;
    drop(file);
    tokio::fs::rename(&pending, data.join(FILE))
        .await
        .map_err(failure)?;
    tokio::fs::File::open(data)
        .await
        .map_err(failure)?
        .sync_all()
        .await
        .map_err(failure)
}

impl Host {
    pub async fn compactionSettings(&self, caller: &Caller) -> Result<CompactionSettings> {
        let _gate = self.compactionGate.lock().await;
        Ok(read(&self.config.dataDir)
            .await?
            .remove(&callerKey(caller))
            .unwrap_or_else(initial))
    }
    /// Stores the caller's settings as the version after `expectedVersion`, or answers
    /// `compaction.conflict` with the current version when another writer came first.
    pub async fn publishCompactionSettings(
        &self,
        caller: &Caller,
        update: &CompactionSettingsUpdate,
    ) -> Result<CompactionSettings> {
        ArmillaryProtocol::ValidateDocument("CompactionSettingsUpdate", &json!(update))
            .map_err(|error| Fault::new("compaction.invalid", error))?;
        let _gate = self.compactionGate.lock().await;
        let mut all = read(&self.config.dataDir).await?;
        let key = callerKey(caller);
        let current = all.get(&key).cloned().unwrap_or_else(initial);
        if current.version != update.expectedVersion {
            return Err(Fault::new(
                "compaction.conflict",
                "Compaction settings changed since they were read",
            )
            .param("currentVersion", current.version));
        }
        let settings = CompactionSettings {
            version: current.version + 1,
            autoCompactWindow: update.autoCompactWindow,
            models: update.models.clone(),
            idleCompaction: update.idleCompaction,
        };
        all.insert(key, settings.clone());
        write(&self.config.dataDir, &all).await?;
        Ok(settings)
    }
    /// The layers a Run of `session` freezes: its owner's settings and a pinned window
    /// from the client or the agent definition.
    pub(crate) async fn compactionLayers(
        &self,
        session: &str,
        pinned: Option<CompactionWindowPin>,
    ) -> Result<CompactionWindowLayers> {
        let principal = self.store.sessionPrincipal(session).await?;
        let settings = {
            let _gate = self.compactionGate.lock().await;
            read(&self.config.dataDir)
                .await?
                .remove(&key(principal.as_deref()))
                .unwrap_or_else(initial)
        };
        Ok(CompactionWindowLayers {
            pinned,
            autoCompactWindow: settings.autoCompactWindow,
            models: settings.models,
            idleCompaction: settings.idleCompaction,
        })
    }
}

/// Idle time after which a prompt cache has expired, for drivers that declare none.
const PROMPT_CACHE_SECONDS: u64 = 300;

impl Host {
    /// After `run` ends, waits out the prompt cache lifetime and compacts the Session if it is
    /// still idle and its context is past half of its compaction window.
    pub(crate) fn scheduleIdleCompaction(self: &Arc<Self>, session: String, run: String) {
        if self.shutdown.is_cancelled() {
            return;
        }
        let host = self.clone();
        tokio::spawn(async move {
            let idle = host.promptCacheLifetime(&run).await;
            tokio::select! {
                _ = host.shutdown.cancelled() => return,
                _ = tokio::time::sleep(idle) => {}
            }
            if let Err(error) = host.idleCompaction(&session, &run).await
                && error.code != "run.active"
            {
                eprintln!(
                    "Idle compaction of Session {session} failed: {}",
                    error.code
                );
            }
        });
    }
    /// How long the provider of `run`'s instance keeps an unused prompt cache: the next
    /// request after it pays for the whole context again.
    async fn promptCacheLifetime(&self, run: &str) -> std::time::Duration {
        let driver = self
            .store
            .runSnapshot(run)
            .await
            .ok()
            .map(|snapshot| snapshot.instance.driver.to_string());
        let seconds = driver
            .and_then(|driver| {
                self.driver
                    .manifests()
                    .into_iter()
                    .find(|manifest| manifest.id.as_str() == driver)
            })
            .and_then(|manifest| manifest.promptCacheSeconds)
            .unwrap_or(PROMPT_CACHE_SECONDS);
        std::time::Duration::from_secs(seconds)
    }
    async fn idleCompaction(self: &Arc<Self>, session: &str, run: &str) -> Result<()> {
        if self.store.session(session).await?.state != ArmillaryProtocol::SessionState::Active {
            return Ok(());
        }
        let finished = self.store.run(run).await?;
        if finished.state != RunState::Completed
            || finished
                .compaction
                .as_ref()
                .is_some_and(|request| request.origin.is_some())
        {
            return Ok(());
        }
        let snapshot = self.store.runSnapshot(run).await?;
        // The Session's own setting decides before its owner's.
        let enabled = match self.store.sessionSettings(session).await?.idleCompaction {
            Some(enabled) => enabled,
            None => snapshot
                .compactionWindow
                .as_ref()
                .is_none_or(|layers| layers.idleCompaction),
        };
        let automatic = snapshot
            .recipe
            .compaction
            .as_ref()
            .is_some_and(|policy| policy.automatic.is_some());
        if !enabled || !automatic {
            return Ok(());
        }
        let Some(reading) = self.store.idleCompactionReading(session, run).await? else {
            return Ok(());
        };
        let window = reading.compaction.as_ref().map_or_else(
            || {
                ArmillaryCore::AutomaticCompaction::window(
                    &snapshot,
                    reading.effectiveContextTokens,
                )
                .0
            },
            |compaction| compaction.windowTokens,
        );
        if !ArmillaryCore::AutomaticCompaction::idleDue(&reading, window) {
            return Ok(());
        }
        let request = RunRequest {
            input: "/compact".into(),
            compaction: Some(ArmillaryProtocol::CompactionRequest {
                instructions: None,
                reuse: None,
                origin: Some("idle".into()),
            }),
            compactionWindow: None,
            controls: None,
            skill: None,
            attemptOf: None,
            workflow: None,
            attachments: None,
        };
        let caller = self.store.runDispatchCaller(run).await?;
        self.startSelected(
            &caller,
            ExecutionActor::Host(HostActor {
                kind: "host".into(),
                task: "idleCompaction".into(),
            }),
            session,
            &format!("idle:{run}"),
            request,
            None,
        )
        .await
        .map(|_| ())
    }
}

/// A client's unsaved window as the pinned layer.
pub(crate) fn clientPin(window: Option<&CompactionWindowOverride>) -> Option<CompactionWindowPin> {
    window.map(|window| CompactionWindowPin {
        tokens: window.tokens,
        source: window.source.clone(),
    })
}
