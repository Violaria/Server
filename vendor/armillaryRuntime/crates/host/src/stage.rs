//! The stage settings of the clients' sky clock: one document in the data
//! directory, read and written whole. The Host keeps the settings and does
//! not draw: a name in `without` is an identifier to it.
use crate::*;
use std::path::Path;

const FILE: &str = "stage.json";
const PENDING: &str = "stage.json.pending";
const MAX_OBJECTS: u64 = 2;
const MAX_PERCENT: u64 = 100;
const MAX_NAMES: usize = 256;
const MAX_NAME_LENGTH: usize = 64;
/// The settings of a Host that has stored none.
const DEFAULT_OBJECTS: u64 = 2;
const DEFAULT_EMPTY_PERCENT: u64 = 33;

fn failure(error: std::io::Error) -> Fault {
    Fault::new("storage.stage", error.to_string())
}

fn initial() -> StageSettings {
    StageSettings {
        version: 0,
        without: Vec::new(),
        maxObjects: DEFAULT_OBJECTS,
        emptyPercent: DEFAULT_EMPTY_PERCENT,
    }
}

fn identifier(name: &str) -> bool {
    let mut characters = name.chars();
    name.len() <= MAX_NAME_LENGTH
        && characters
            .next()
            .is_some_and(|first| first.is_ascii_lowercase())
        && characters.all(|character| character.is_ascii_alphanumeric())
}

/// The checks of the Protocol's schema, for a caller that did not come through it.
fn check(update: &StageSettingsUpdate) -> Result<()> {
    let names: std::collections::BTreeSet<&str> =
        update.without.iter().map(String::as_str).collect();
    let valid = update.without.len() <= MAX_NAMES
        && names.len() == update.without.len()
        && update.without.iter().all(|name| identifier(name))
        && update.maxObjects <= MAX_OBJECTS
        && update.emptyPercent <= MAX_PERCENT;
    if valid {
        Ok(())
    } else {
        Err(Fault::new(
            "stage.invalid",
            "Stage settings hold a name that is no identifier, a name twice, or a limit outside its range",
        ))
    }
}

async fn read(data: &Path) -> Result<StageSettings> {
    match tokio::fs::read(data.join(FILE)).await {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map_err(|error| Fault::new("storage.stage", error.to_string())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(initial()),
        Err(error) => Err(failure(error)),
    }
}

/// The document is published by rename: `stage.json` holds the settings of
/// one version, complete and synced, whenever the process stops.
async fn publish(data: &Path, update: &StageSettingsUpdate) -> Result<StageSettings> {
    use tokio::io::AsyncWriteExt;
    check(update)?;
    let current = read(data).await?;
    if current.version != update.expectedVersion {
        return Err(Fault::new(
            "stage.conflict",
            "Stage settings changed since they were read",
        )
        .param("currentVersion", current.version));
    }
    let settings = StageSettings {
        version: current.version + 1,
        without: update.without.clone(),
        maxObjects: update.maxObjects,
        emptyPercent: update.emptyPercent,
    };
    let bytes = serde_json::to_vec(&settings)
        .map_err(|error| Fault::new("storage.stage", error.to_string()))?;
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
        .map_err(failure)?;
    Ok(settings)
}

impl Host {
    pub async fn stageSettings(&self) -> Result<StageSettings> {
        let _gate = self.stageGate.lock().await;
        read(&self.config.dataDir).await
    }
    /// Stores the settings as the version after `expectedVersion`, or answers
    /// `stage.conflict` with the current version when another writer came first.
    pub async fn publishStageSettings(
        &self,
        update: &StageSettingsUpdate,
    ) -> Result<StageSettings> {
        let _gate = self.stageGate.lock().await;
        publish(&self.config.dataDir, update).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn update(expectedVersion: u64, without: &[&str]) -> StageSettingsUpdate {
        StageSettingsUpdate {
            expectedVersion,
            without: without.iter().map(|name| (*name).into()).collect(),
            maxObjects: 1,
            emptyPercent: 45,
        }
    }

    #[tokio::test]
    async fn aHostWithoutStoredSettingsAnswersTheInitialOnesAndStoresVersionByVersion() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(read(dir.path()).await.unwrap(), initial());
        let first = publish(dir.path(), &update(0, &["dragon", "hotAirBalloon"]))
            .await
            .unwrap();
        assert_eq!(
            (first.version, first.maxObjects, first.emptyPercent),
            (1, 1, 45)
        );
        assert_eq!(first.without, ["dragon", "hotAirBalloon"]);
        assert_eq!(read(dir.path()).await.unwrap(), first);
        assert!(!dir.path().join(PENDING).exists());
        let second = publish(dir.path(), &update(1, &[])).await.unwrap();
        assert_eq!((second.version, second.without.len()), (2, 0));
    }

    #[tokio::test]
    async fn aWriterWithAnOlderVersionIsToldTheCurrentOneAndStoresNothing() {
        let dir = tempfile::tempdir().unwrap();
        let stored = publish(dir.path(), &update(0, &["owl"])).await.unwrap();
        let error = publish(dir.path(), &update(0, &[])).await.unwrap_err();
        assert_eq!(error.code, "stage.conflict");
        assert_eq!(error.params["currentVersion"], 1);
        assert_eq!(read(dir.path()).await.unwrap(), stored);
    }

    #[tokio::test]
    async fn namesThatAreNoIdentifiersAndLimitsOutsideTheirRangesAreRefused() {
        let dir = tempfile::tempdir().unwrap();
        let mut objects = update(0, &[]);
        objects.maxObjects = 3;
        let mut percent = update(0, &[]);
        percent.emptyPercent = 101;
        let long = "a".repeat(MAX_NAME_LENGTH + 1);
        for refused in [
            update(0, &["hot air balloon"]),
            update(0, &["Owl"]),
            update(0, &["owl", "owl"]),
            update(0, &[long.as_str()]),
            objects,
            percent,
        ] {
            assert_eq!(
                publish(dir.path(), &refused).await.unwrap_err().code,
                "stage.invalid"
            );
        }
        assert_eq!(read(dir.path()).await.unwrap(), initial());
        // A name the Host has never heard of is stored: which names are figures is a fact of a client.
        assert_eq!(
            publish(dir.path(), &update(0, &["phoenix"]))
                .await
                .unwrap()
                .without,
            ["phoenix"]
        );
    }

    #[tokio::test]
    async fn aStopBeforeTheRenameLeavesTheStoredVersion() {
        let dir = tempfile::tempdir().unwrap();
        let stored = publish(dir.path(), &update(0, &["owl"])).await.unwrap();
        std::fs::write(dir.path().join(PENDING), b"{\"version\":").unwrap();
        assert_eq!(read(dir.path()).await.unwrap(), stored);
        assert_eq!(
            publish(dir.path(), &update(1, &[])).await.unwrap().version,
            2
        );
    }
}
