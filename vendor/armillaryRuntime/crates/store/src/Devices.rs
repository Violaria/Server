//! Devices and the folders that Sessions work in.
use super::*;
use ArmillaryProtocol::{DeviceConnect, DeviceFolder, DeviceView, Folder, FolderContext};
use sqlx::SqliteConnection;
use std::collections::BTreeSet;

const Folder: &str = "SELECT f.Id,f.DeviceId,c.Name,c.Platform,f.Path FROM Folders f JOIN Devices c ON c.Id=f.DeviceId";

/// `Name`, or the first of `Name-2`, `Name-3` and so on that `Taken` lacks.
fn FreeName(Name: &str, Taken: &BTreeSet<String>) -> String {
    (1..)
        .map(|Number| match Number {
            1 => Name.to_owned(),
            _ => format!("{Name}-{Number}"),
        })
        .find(|Candidate| !Taken.contains(Candidate))
        .unwrap_or_default()
}

/// Schema step 41: a later device of a principal with the name of an
/// earlier one is numbered, and names become unique per principal.
pub(crate) async fn UniqueNames(Connection: &mut SqliteConnection) -> sqlx::Result<()> {
    let Rows: Vec<(i64, String, String)> =
        sqlx::query_as("SELECT rowid,PrincipalId,Name FROM Computers ORDER BY rowid")
            .fetch_all(&mut *Connection)
            .await?;
    let mut Taken = BTreeMap::<String, BTreeSet<String>>::new();
    for (_, Principal, Name) in &Rows {
        Taken
            .entry(Principal.clone())
            .or_default()
            .insert(Name.clone());
    }
    let mut Kept = BTreeMap::<String, BTreeSet<String>>::new();
    for (Row, Principal, Name) in Rows {
        let Seen = Kept.entry(Principal.clone()).or_default();
        if Seen.insert(Name.clone()) {
            continue;
        }
        let Names = Taken.entry(Principal).or_default();
        let Free = FreeName(&Name, Names);
        Names.insert(Free.clone());
        Seen.insert(Free.clone());
        sqlx::query("UPDATE Computers SET Name=? WHERE rowid=?")
            .bind(Free)
            .bind(Row)
            .execute(&mut *Connection)
            .await?;
    }
    sqlx::raw_sql(
        "CREATE UNIQUE INDEX IF NOT EXISTS ComputersByName ON Computers(PrincipalId,Name)",
    )
    .execute(&mut *Connection)
    .await?;
    Ok(())
}

fn FolderRow(Row: &SqliteRow) -> Result<Folder> {
    Ok(Folder {
        Id: Row.get("Id"),
        DeviceId: Row.get("DeviceId"),
        Device: Row.get("Name"),
        Platform: Decode(&Encode(&Row.get::<String, _>("Platform"))?)?,
        Path: Row.get("Path"),
    })
}

impl Store {
    /// Records that a device connected; `false` when it belongs to another
    /// principal. The first connection names it after `Device.Name`, the
    /// host name, numbered when the principal has a device of that name;
    /// later connections keep the name.
    pub async fn ConnectDevice(&self, Principal: &str, Device: &DeviceConnect) -> Result<bool> {
        let _Lock = self.Write.Lock().await;
        let Owner: Option<String> =
            sqlx::query_scalar("SELECT PrincipalId FROM Devices WHERE Id=?")
                .bind(&Device.Id)
                .fetch_optional(&self.Pool)
                .await
                .map_err(Database)?;
        match Owner {
            Some(Owner) if Owner != Principal => Ok(false),
            Some(_) => {
                sqlx::query("UPDATE Devices SET Platform=?,SeenAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=?")
                    .bind(Wire(&Device.Platform)?)
                    .bind(&Device.Id)
                    .execute(&self.Pool)
                    .await
                    .map_err(Database)?;
                Ok(true)
            }
            None => {
                let Taken: BTreeSet<String> =
                    sqlx::query_scalar("SELECT Name FROM Devices WHERE PrincipalId=?")
                        .bind(Principal)
                        .fetch_all(&self.Pool)
                        .await
                        .map_err(Database)?
                        .into_iter()
                        .collect();
                sqlx::query("INSERT INTO Devices(Id,PrincipalId,Name,Platform) VALUES(?,?,?,?)")
                    .bind(&Device.Id)
                    .bind(Principal)
                    .bind(FreeName(Device.Name.trim(), &Taken))
                    .bind(Wire(&Device.Platform)?)
                    .execute(&self.Pool)
                    .await
                    .map_err(Database)?;
                Ok(true)
            }
        }
    }
    /// Gives a device another name, unique among those of its principal.
    pub async fn RenameDevice(&self, Id: &str, Name: &str) -> Result<()> {
        let _Lock = self.Write.Lock().await;
        let Taken: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM Devices c JOIN Devices o ON o.PrincipalId=c.PrincipalId WHERE c.Id=? AND o.Id<>c.Id AND o.Name=?)",
        )
        .bind(Id)
        .bind(Name)
        .fetch_one(&self.Pool)
        .await
        .map_err(Database)?;
        if Taken {
            return Err(
                Fault::New("Device.NameTaken", "Another device has this name").Param("Name", Name),
            );
        }
        sqlx::query("UPDATE Devices SET Name=? WHERE Id=?")
            .bind(Name)
            .bind(Id)
            .execute(&self.Pool)
            .await
            .map_err(Database)?;
        Ok(())
    }
    /// Forgets a folder of a device that no Session uses.
    pub async fn DeleteFolder(&self, Device: &str, Id: &str) -> Result<bool> {
        let _Lock = self.Write.Lock().await;
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Sessions: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM Sessions WHERE WorkspaceId=?")
            .bind(Id)
            .fetch_one(&mut *Transaction)
            .await
            .map_err(Database)?;
        if Sessions > 0 {
            return Err(
                Fault::New("Folder.InUse", "Sessions still work in this folder")
                    .Param("Sessions", Sessions),
            );
        }
        let Done = sqlx::query("DELETE FROM Folders WHERE Id=? AND DeviceId=?")
            .bind(Id)
            .bind(Device)
            .execute(&mut *Transaction)
            .await
            .map_err(Database)?;
        Transaction.commit().await.map_err(Database)?;
        Ok(Done.rows_affected() == 1)
    }
    pub async fn SeeDevice(&self, Id: &str) -> Result<()> {
        let _Lock = self.Write.Lock().await;
        sqlx::query("UPDATE Devices SET SeenAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=?")
            .bind(Id)
            .execute(&self.Pool)
            .await
            .map_err(Database)?;
        Ok(())
    }
    /// The principal a device belongs to.
    pub async fn DeviceOwner(&self, Id: &str) -> Result<Option<String>> {
        sqlx::query_scalar("SELECT PrincipalId FROM Devices WHERE Id=?")
            .bind(Id)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)
    }
    pub async fn Devices(&self, Principal: &str) -> Result<Vec<DeviceView>> {
        let mut Views = Vec::new();
        for Row in sqlx::query(
            "SELECT Id,Name,Platform,SeenAt FROM Devices WHERE PrincipalId=? ORDER BY Name,Id",
        )
        .bind(Principal)
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?
        {
            let Id: String = Row.get("Id");
            let Folders = sqlx::query(&format!(
                "SELECT f.Id,f.DeviceId,c.Name,c.Platform,f.Path,(SELECT COUNT(*) FROM Sessions s WHERE s.WorkspaceId=f.Id) AS Sessions FROM Folders f JOIN Devices c ON c.Id=f.DeviceId WHERE f.DeviceId=? ORDER BY f.Path"
            ))
                .bind(&Id)
                .fetch_all(&self.Pool)
                .await
                .map_err(Database)?;
            Views.push(DeviceView {
                Name: Row.get("Name"),
                Platform: Decode(&Encode(&Row.get::<String, _>("Platform"))?)?,
                Online: self.Online(&Id),
                SeenAt: Row.get("SeenAt"),
                Folders: Folders
                    .iter()
                    .map(|Row| {
                        let Opened = FolderRow(Row)?;
                        Ok(DeviceFolder {
                            Id: Opened.Id,
                            DeviceId: Opened.DeviceId,
                            Device: Opened.Device,
                            Platform: Opened.Platform,
                            Path: Opened.Path,
                            Sessions: Row.get::<i64, _>("Sessions") as u64,
                        })
                    })
                    .collect::<Result<_>>()?,
                Id,
            });
        }
        Ok(Views)
    }
    /// The folder of a device at `path`, recorded under `id` the first time.
    pub async fn OpenFolder(&self, Id: &str, Device: &str, Path: &str) -> Result<Folder> {
        {
            let _Lock = self.Write.Lock().await;
            sqlx::query(
                "INSERT INTO Folders(Id,DeviceId,Path) VALUES(?,?,?) ON CONFLICT DO NOTHING",
            )
            .bind(Id)
            .bind(Device)
            .bind(Path)
            .execute(&self.Pool)
            .await
            .map_err(Database)?;
        }
        self.Folder(Id)
            .await?
            .ok_or_else(|| Fault::New("Storage.Failure", "Folder was not recorded"))
    }
    pub async fn Folder(&self, Id: &str) -> Result<Option<Folder>> {
        sqlx::query(&format!("{Folder} WHERE f.Id=?"))
            .bind(Id)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)?
            .as_ref()
            .map(FolderRow)
            .transpose()
    }
    /// The instructions and skills of a folder, as its device reported them last.
    pub async fn FolderContext(&self, Id: &str) -> Result<Option<FolderContext>> {
        let Text: Option<Option<String>> =
            sqlx::query_scalar("SELECT Context FROM Folders WHERE Id=?")
                .bind(Id)
                .fetch_optional(&self.Pool)
                .await
                .map_err(Database)?;
        Text.flatten().map(|Text| Decode(&Text)).transpose()
    }
    pub async fn SetFolderContext(&self, Id: &str, Context: &FolderContext) -> Result<()> {
        let _Lock = self.Write.Lock().await;
        sqlx::query("UPDATE Folders SET Context=? WHERE Id=?")
            .bind(Encode(Context)?)
            .bind(Id)
            .execute(&self.Pool)
            .await
            .map_err(Database)?;
        Ok(())
    }
    /// The principal of each folder.
    pub async fn FolderOwners(&self) -> Result<BTreeMap<String, String>> {
        sqlx::query_as("SELECT f.Id,c.PrincipalId FROM Folders f JOIN Devices c ON c.Id=f.DeviceId")
            .fetch_all(&self.Pool)
            .await
            .map(|Rows: Vec<(String, String)>| Rows.into_iter().collect())
            .map_err(Database)
    }
    pub async fn DeleteDevice(&self, Id: &str) -> Result<()> {
        let _Lock = self.Write.Lock().await;
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Sessions: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM Sessions s JOIN Folders f ON f.Id=s.WorkspaceId WHERE f.DeviceId=?",
        )
        .bind(Id)
        .fetch_one(&mut *Transaction)
        .await
        .map_err(Database)?;
        if Sessions > 0 {
            return Err(Fault::New(
                "Folder.InUse",
                "Sessions still work in a folder of this device",
            )
            .Param("Sessions", Sessions));
        }
        for Statement in [
            "DELETE FROM Folders WHERE DeviceId=?",
            "DELETE FROM Devices WHERE Id=?",
        ] {
            sqlx::query(Statement)
                .bind(Id)
                .execute(&mut *Transaction)
                .await
                .map_err(Database)?;
        }
        Transaction.commit().await.map_err(Database)
    }
    /// Whether a device is connected to this Host.
    pub fn Online(&self, Device: &str) -> bool {
        self.Connected
            .read()
            .is_ok_and(|Connected| Connected.contains(Device))
    }
    pub fn SetOnline(&self, Device: &str, Online: bool) {
        if let Ok(mut Connected) = self.Connected.write() {
            if Online {
                Connected.insert(Device.into());
            } else {
                Connected.remove(Device);
            }
        }
    }
}
