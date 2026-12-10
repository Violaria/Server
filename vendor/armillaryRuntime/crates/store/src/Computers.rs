//! Computers and the folders that Sessions work in.
use super::*;
use ArmillaryProtocol::{ComputerConnect, ComputerView, Folder, FolderContext};

const FOLDER: &str = "SELECT f.Id,f.ComputerId,c.Name,c.Platform,f.Path FROM Folders f JOIN Computers c ON c.Id=f.ComputerId";

fn folderRow(row: &SqliteRow) -> Result<Folder> {
    Ok(Folder {
        id: row.get("Id"),
        computerId: row.get("ComputerId"),
        computer: row.get("Name"),
        platform: decode(&encode(&row.get::<String, _>("Platform"))?)?,
        path: row.get("Path"),
    })
}

impl Store {
    /// Records that a computer connected; `false` when it belongs to another principal.
    pub async fn connectComputer(
        &self,
        principal: &str,
        computer: &ComputerConnect,
    ) -> Result<bool> {
        let _lock = self.write.lock().await;
        let done = sqlx::query(
            "INSERT INTO Computers(Id,PrincipalId,Name,Platform) VALUES(?,?,?,?)
            ON CONFLICT(Id) DO UPDATE SET Name=excluded.Name,Platform=excluded.Platform,SeenAt=strftime('%Y-%m-%dT%H:%M:%fZ','now')
            WHERE PrincipalId=excluded.PrincipalId",
        )
        .bind(&computer.id)
        .bind(principal)
        .bind(&computer.name)
        .bind(wire(&computer.platform)?)
        .execute(&self.pool)
        .await
        .map_err(database)?;
        Ok(done.rows_affected() == 1)
    }
    pub async fn seeComputer(&self, id: &str) -> Result<()> {
        let _lock = self.write.lock().await;
        sqlx::query("UPDATE Computers SET SeenAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=?")
            .bind(id)
            .execute(&self.pool)
            .await
            .map_err(database)?;
        Ok(())
    }
    /// The principal a computer belongs to.
    pub async fn computerOwner(&self, id: &str) -> Result<Option<String>> {
        sqlx::query_scalar("SELECT PrincipalId FROM Computers WHERE Id=?")
            .bind(id)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)
    }
    pub async fn computers(&self, principal: &str) -> Result<Vec<ComputerView>> {
        let mut views = Vec::new();
        for row in sqlx::query(
            "SELECT Id,Name,Platform,SeenAt FROM Computers WHERE PrincipalId=? ORDER BY Name,Id",
        )
        .bind(principal)
        .fetch_all(&self.pool)
        .await
        .map_err(database)?
        {
            let id: String = row.get("Id");
            let folders = sqlx::query(&format!("{FOLDER} WHERE f.ComputerId=? ORDER BY f.Path"))
                .bind(&id)
                .fetch_all(&self.pool)
                .await
                .map_err(database)?;
            views.push(ComputerView {
                name: row.get("Name"),
                platform: decode(&encode(&row.get::<String, _>("Platform"))?)?,
                online: self.online(&id),
                seenAt: row.get("SeenAt"),
                folders: folders.iter().map(folderRow).collect::<Result<_>>()?,
                id,
            });
        }
        Ok(views)
    }
    /// The folder of a computer at `path`, recorded under `id` the first time.
    pub async fn openFolder(&self, id: &str, computer: &str, path: &str) -> Result<Folder> {
        {
            let _lock = self.write.lock().await;
            sqlx::query(
                "INSERT INTO Folders(Id,ComputerId,Path) VALUES(?,?,?) ON CONFLICT DO NOTHING",
            )
            .bind(id)
            .bind(computer)
            .bind(path)
            .execute(&self.pool)
            .await
            .map_err(database)?;
        }
        self.folder(id)
            .await?
            .ok_or_else(|| Fault::new("storage.failure", "Folder was not recorded"))
    }
    pub async fn folder(&self, id: &str) -> Result<Option<Folder>> {
        sqlx::query(&format!("{FOLDER} WHERE f.Id=?"))
            .bind(id)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)?
            .as_ref()
            .map(folderRow)
            .transpose()
    }
    /// The instructions and skills of a folder, as its computer reported them last.
    pub async fn folderContext(&self, id: &str) -> Result<Option<FolderContext>> {
        let text: Option<Option<String>> =
            sqlx::query_scalar("SELECT Context FROM Folders WHERE Id=?")
                .bind(id)
                .fetch_optional(&self.pool)
                .await
                .map_err(database)?;
        text.flatten().map(|text| decode(&text)).transpose()
    }
    pub async fn setFolderContext(&self, id: &str, context: &FolderContext) -> Result<()> {
        let _lock = self.write.lock().await;
        sqlx::query("UPDATE Folders SET Context=? WHERE Id=?")
            .bind(encode(context)?)
            .bind(id)
            .execute(&self.pool)
            .await
            .map_err(database)?;
        Ok(())
    }
    /// The principal of each folder.
    pub async fn folderOwners(&self) -> Result<BTreeMap<String, String>> {
        sqlx::query_as(
            "SELECT f.Id,c.PrincipalId FROM Folders f JOIN Computers c ON c.Id=f.ComputerId",
        )
        .fetch_all(&self.pool)
        .await
        .map(|rows: Vec<(String, String)>| rows.into_iter().collect())
        .map_err(database)
    }
    pub async fn deleteComputer(&self, id: &str) -> Result<()> {
        let _lock = self.write.lock().await;
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let busy: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM Sessions s JOIN Folders f ON f.Id=s.WorkspaceId WHERE f.ComputerId=? AND s.State<>'closed')")
            .bind(id)
            .fetch_one(&mut *transaction)
            .await
            .map_err(database)?;
        if busy {
            return Err(Fault::new(
                "session.busy",
                "A Session still works in a folder of this computer",
            ));
        }
        for statement in [
            "DELETE FROM Folders WHERE ComputerId=?",
            "DELETE FROM Computers WHERE Id=?",
        ] {
            sqlx::query(statement)
                .bind(id)
                .execute(&mut *transaction)
                .await
                .map_err(database)?;
        }
        transaction.commit().await.map_err(database)
    }
    /// Whether a computer is connected to this Host.
    pub fn online(&self, computer: &str) -> bool {
        self.connected
            .read()
            .is_ok_and(|connected| connected.contains(computer))
    }
    pub fn setOnline(&self, computer: &str, online: bool) {
        if let Ok(mut connected) = self.connected.write() {
            if online {
                connected.insert(computer.into());
            } else {
                connected.remove(computer);
            }
        }
    }
}
