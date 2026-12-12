//! The stage settings of the clients' sky clock: one document in the data
//! directory, read and written whole. The Host keeps the settings and does
//! not draw: a name in `without` is an identifier to it.
use crate::*;
use std::path::Path;

const FileName: &str = "stage.json";
const PendingName: &str = "stage.json.pending";
const MaxObjects: u64 = 2;
const MaxPercent: u64 = 100;
const MaxNames: usize = 256;
const MaxNameLength: usize = 64;
/// The settings of a Host that has stored none.
const DefaultObjects: u64 = 2;
const DefaultEmptyPercent: u64 = 33;

fn Failure(Error: std::io::Error) -> Fault {
    Fault::New("Storage.Stage", Error.to_string())
}

fn Initial() -> StageSettings {
    StageSettings {
        Version: 0,
        Without: Vec::new(),
        MaxObjects: DefaultObjects,
        EmptyPercent: DefaultEmptyPercent,
    }
}

fn Identifier(Name: &str) -> bool {
    let mut Characters = Name.chars();
    Name.len() <= MaxNameLength
        && Characters
            .next()
            .is_some_and(|First| First.is_ascii_uppercase())
        && Characters.all(|Character| Character.is_ascii_alphanumeric())
}

/// The checks of the Protocol's schema, for a caller that did not come through it.
fn Check(Update: &StageSettingsUpdate) -> Result<()> {
    let Names: std::collections::BTreeSet<&str> =
        Update.Without.iter().map(String::as_str).collect();
    let Valid = Update.Without.len() <= MaxNames
        && Names.len() == Update.Without.len()
        && Update.Without.iter().all(|Name| Identifier(Name))
        && Update.MaxObjects <= MaxObjects
        && Update.EmptyPercent <= MaxPercent;
    if Valid {
        Ok(())
    } else {
        Err(Fault::New(
            "Stage.Invalid",
            "Stage settings hold a name that is no identifier, a name twice, or a limit outside its range",
        ))
    }
}

async fn Read(Data: &Path) -> Result<StageSettings> {
    match tokio::fs::read(Data.join(FileName)).await {
        Ok(Bytes) => serde_json::from_slice(&Bytes)
            .map_err(|Error| Fault::New("Storage.Stage", Error.to_string())),
        Err(Error) if Error.kind() == std::io::ErrorKind::NotFound => Ok(Initial()),
        Err(Error) => Err(Failure(Error)),
    }
}

/// The document is published by rename: `stage.json` holds the settings of
/// one version, complete and synced, whenever the process stops.
async fn Publish(Data: &Path, Update: &StageSettingsUpdate) -> Result<StageSettings> {
    use tokio::io::AsyncWriteExt;
    Check(Update)?;
    let Current = Read(Data).await?;
    if Current.Version != Update.ExpectedVersion {
        return Err(Fault::New(
            "Stage.Conflict",
            "Stage settings changed since they were read",
        )
        .Param("CurrentVersion", Current.Version));
    }
    let Settings = StageSettings {
        Version: Current.Version + 1,
        Without: Update.Without.clone(),
        MaxObjects: Update.MaxObjects,
        EmptyPercent: Update.EmptyPercent,
    };
    let Bytes = serde_json::to_vec(&Settings)
        .map_err(|Error| Fault::New("Storage.Stage", Error.to_string()))?;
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
        .map_err(Failure)?;
    Ok(Settings)
}

impl ConfigurationService {
    pub async fn StageSettings(&self) -> Result<StageSettings> {
        let _Gate = self.StageGate.lock().await;
        Read(&self.DataDir).await
    }
    /// Stores the settings as the version after `expectedVersion`, or answers
    /// `stage.conflict` with the current version when another writer came first.
    pub async fn PublishStageSettings(
        &self,
        Update: &StageSettingsUpdate,
    ) -> Result<StageSettings> {
        let _Gate = self.StageGate.lock().await;
        Publish(&self.DataDir, Update).await
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    fn Update(ExpectedVersion: u64, Without: &[&str]) -> StageSettingsUpdate {
        StageSettingsUpdate {
            ExpectedVersion,
            Without: Without.iter().map(|Name| (*Name).into()).collect(),
            MaxObjects: 1,
            EmptyPercent: 45,
        }
    }

    #[tokio::test]
    async fn AHostWithoutStoredSettingsAnswersTheInitialOnesAndStoresVersionByVersion() {
        let Dir = tempfile::tempdir().unwrap();
        assert_eq!(Read(Dir.path()).await.unwrap(), Initial());
        let First = Publish(Dir.path(), &Update(0, &["Dragon", "HotAirBalloon"]))
            .await
            .unwrap();
        assert_eq!(
            (First.Version, First.MaxObjects, First.EmptyPercent),
            (1, 1, 45)
        );
        assert_eq!(First.Without, ["Dragon", "HotAirBalloon"]);
        assert_eq!(Read(Dir.path()).await.unwrap(), First);
        assert!(!Dir.path().join(PendingName).exists());
        let Second = Publish(Dir.path(), &Update(1, &[])).await.unwrap();
        assert_eq!((Second.Version, Second.Without.len()), (2, 0));
    }

    #[tokio::test]
    async fn AWriterWithAnOlderVersionIsToldTheCurrentOneAndStoresNothing() {
        let Dir = tempfile::tempdir().unwrap();
        let Stored = Publish(Dir.path(), &Update(0, &["Owl"])).await.unwrap();
        let Error = Publish(Dir.path(), &Update(0, &[])).await.unwrap_err();
        assert_eq!(Error.Code, "Stage.Conflict");
        assert_eq!(Error.Params["CurrentVersion"], 1);
        assert_eq!(Read(Dir.path()).await.unwrap(), Stored);
    }

    #[tokio::test]
    async fn NamesThatAreNoIdentifiersAndLimitsOutsideTheirRangesAreRefused() {
        let Dir = tempfile::tempdir().unwrap();
        let mut Objects = Update(0, &[]);
        Objects.MaxObjects = 3;
        let mut Percent = Update(0, &[]);
        Percent.EmptyPercent = 101;
        let Long = "A".repeat(MaxNameLength + 1);
        for Refused in [
            Update(0, &["hot air balloon"]),
            Update(0, &["owl"]),
            Update(0, &["Owl", "Owl"]),
            Update(0, &[Long.as_str()]),
            Objects,
            Percent,
        ] {
            assert_eq!(
                Publish(Dir.path(), &Refused).await.unwrap_err().Code,
                "Stage.Invalid"
            );
        }
        assert_eq!(Read(Dir.path()).await.unwrap(), Initial());
        // A name the Host has never heard of is stored: which names are figures is a fact of a client.
        assert_eq!(
            Publish(Dir.path(), &Update(0, &["Phoenix"]))
                .await
                .unwrap()
                .Without,
            ["Phoenix"]
        );
    }

    #[tokio::test]
    async fn AStopBeforeTheRenameLeavesTheStoredVersion() {
        let Dir = tempfile::tempdir().unwrap();
        let Stored = Publish(Dir.path(), &Update(0, &["Owl"])).await.unwrap();
        std::fs::write(Dir.path().join(PendingName), b"{\"Version\":").unwrap();
        assert_eq!(Read(Dir.path()).await.unwrap(), Stored);
        assert_eq!(
            Publish(Dir.path(), &Update(1, &[])).await.unwrap().Version,
            2
        );
    }
}
