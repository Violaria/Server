//! Computers and the folders that Sessions work in.
use super::*;
use ArmillaryProtocol::{ComputerConnect, ComputerView, Folder, FolderContext};

const Folder: &str = "SELECT f.Id,f.ComputerId,c.Name,c.Platform,f.Path FROM Folders f JOIN Computers c ON c.Id=f.ComputerId";

fn FolderRow(Row: &SqliteRow) -> Result<Folder> {
    Ok(Folder {
        Id: Row.get("Id"),
        ComputerId: Row.get("ComputerId"),
        Computer: Row.get("Name"),
        Platform: Decode(&Encode(&Row.get::<String, _>("Platform"))?)?,
        Path: Row.get("Path"),
    })
}

impl Store {
    /// Records that a computer connected; `false` when it belongs to another principal.
    pub async fn ConnectComputer(
        &self,
        Principal: &str,
        Computer: &ComputerConnect,
    ) -> Result<bool> {
        let _Lock = self.Write.Lock().await;
        let Done = sqlx::query(
            "INSERT INTO Computers(Id,PrincipalId,Name,Platform) VALUES(?,?,?,?)
            ON CONFLICT(Id) DO UPDATE SET Name=excluded.Name,Platform=excluded.Platform,SeenAt=strftime('%Y-%m-%dT%H:%M:%fZ','now')
            WHERE PrincipalId=excluded.PrincipalId",
        )
        .bind(&Computer.Id)
        .bind(Principal)
        .bind(&Computer.Name)
        .bind(Wire(&Computer.Platform)?)
        .execute(&self.Pool)
        .await
        .map_err(Database)?;
        Ok(Done.rows_affected() == 1)
    }
    pub async fn SeeComputer(&self, Id: &str) -> Result<()> {
        let _Lock = self.Write.Lock().await;
        sqlx::query("UPDATE Computers SET SeenAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=?")
            .bind(Id)
            .execute(&self.Pool)
            .await
            .map_err(Database)?;
        Ok(())
    }
    /// The principal a computer belongs to.
    pub async fn ComputerOwner(&self, Id: &str) -> Result<Option<String>> {
        sqlx::query_scalar("SELECT PrincipalId FROM Computers WHERE Id=?")
            .bind(Id)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)
    }
    pub async fn Computers(&self, Principal: &str) -> Result<Vec<ComputerView>> {
        let mut Views = Vec::new();
        for Row in sqlx::query(
            "SELECT Id,Name,Platform,SeenAt FROM Computers WHERE PrincipalId=? ORDER BY Name,Id",
        )
        .bind(Principal)
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?
        {
            let Id: String = Row.get("Id");
            let Folders = sqlx::query(&format!("{Folder} WHERE f.ComputerId=? ORDER BY f.Path"))
                .bind(&Id)
                .fetch_all(&self.Pool)
                .await
                .map_err(Database)?;
            Views.push(ComputerView {
                Name: Row.get("Name"),
                Platform: Decode(&Encode(&Row.get::<String, _>("Platform"))?)?,
                Online: self.Online(&Id),
                SeenAt: Row.get("SeenAt"),
                Folders: Folders.iter().map(FolderRow).collect::<Result<_>>()?,
                Id,
            });
        }
        Ok(Views)
    }
    /// The folder of a computer at `path`, recorded under `id` the first time.
    pub async fn OpenFolder(&self, Id: &str, Computer: &str, Path: &str) -> Result<Folder> {
        {
            let _Lock = self.Write.Lock().await;
            sqlx::query(
                "INSERT INTO Folders(Id,ComputerId,Path) VALUES(?,?,?) ON CONFLICT DO NOTHING",
            )
            .bind(Id)
            .bind(Computer)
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
    /// The instructions and skills of a folder, as its computer reported them last.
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
        sqlx::query_as(
            "SELECT f.Id,c.PrincipalId FROM Folders f JOIN Computers c ON c.Id=f.ComputerId",
        )
        .fetch_all(&self.Pool)
        .await
        .map(|Rows: Vec<(String, String)>| Rows.into_iter().collect())
        .map_err(Database)
    }
    pub async fn DeleteComputer(&self, Id: &str) -> Result<()> {
        let _Lock = self.Write.Lock().await;
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Busy: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Sessions s JOIN Folders f ON f.Id=s.WorkspaceId WHERE f.ComputerId=? AND s.State<>'Closed')")
            .bind(Id)
            .fetch_one(&mut *Transaction)
            .await
            .map_err(Database)?;
        if Busy {
            return Err(Fault::New(
                "Session.Busy",
                "A Session still works in a folder of this computer",
            ));
        }
        for Statement in [
            "DELETE FROM Folders WHERE ComputerId=?",
            "DELETE FROM Computers WHERE Id=?",
        ] {
            sqlx::query(Statement)
                .bind(Id)
                .execute(&mut *Transaction)
                .await
                .map_err(Database)?;
        }
        Transaction.commit().await.map_err(Database)
    }
    /// Whether a computer is connected to this Host.
    pub fn Online(&self, Computer: &str) -> bool {
        self.Connected
            .read()
            .is_ok_and(|Connected| Connected.contains(Computer))
    }
    pub fn SetOnline(&self, Computer: &str, Online: bool) {
        if let Ok(mut Connected) = self.Connected.write() {
            if Online {
                Connected.insert(Computer.into());
            } else {
                Connected.remove(Computer);
            }
        }
    }
}
