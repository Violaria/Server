//! Computers and the folders that Sessions work in.
use super::*;
use armillaryProtocol::{ComputerConnect, ComputerView, Folder, FolderContext};

const FOLDER: &str = "SELECT f.id,f.computerId,c.name,c.platform,f.path FROM folders f JOIN computers c ON c.id=f.computerId";

fn folderRow(row: &SqliteRow) -> Result<Folder> {
    Ok(Folder {
        id: row.get("id"),
        computerId: row.get("computerId"),
        computer: row.get("name"),
        platform: decode(&encode(&row.get::<String, _>("platform"))?)?,
        path: row.get("path"),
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
            "INSERT INTO computers(id,principalId,name,platform) VALUES(?,?,?,?)
            ON CONFLICT(id) DO UPDATE SET name=excluded.name,platform=excluded.platform,seenAt=strftime('%Y-%m-%dT%H:%M:%fZ','now')
            WHERE principalId=excluded.principalId",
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
        sqlx::query("UPDATE computers SET seenAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=?")
            .bind(id)
            .execute(&self.pool)
            .await
            .map_err(database)?;
        Ok(())
    }
    /// The principal a computer belongs to.
    pub async fn computerOwner(&self, id: &str) -> Result<Option<String>> {
        sqlx::query_scalar("SELECT principalId FROM computers WHERE id=?")
            .bind(id)
            .fetch_optional(&self.pool)
            .await
            .map_err(database)
    }
    pub async fn computers(&self, principal: &str) -> Result<Vec<ComputerView>> {
        let mut views = Vec::new();
        for row in sqlx::query(
            "SELECT id,name,platform,seenAt FROM computers WHERE principalId=? ORDER BY name,id",
        )
        .bind(principal)
        .fetch_all(&self.pool)
        .await
        .map_err(database)?
        {
            let id: String = row.get("id");
            let folders = sqlx::query(&format!("{FOLDER} WHERE f.computerId=? ORDER BY f.path"))
                .bind(&id)
                .fetch_all(&self.pool)
                .await
                .map_err(database)?;
            views.push(ComputerView {
                name: row.get("name"),
                platform: decode(&encode(&row.get::<String, _>("platform"))?)?,
                online: self.online(&id),
                seenAt: row.get("seenAt"),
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
                "INSERT INTO folders(id,computerId,path) VALUES(?,?,?) ON CONFLICT DO NOTHING",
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
        sqlx::query(&format!("{FOLDER} WHERE f.id=?"))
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
            sqlx::query_scalar("SELECT context FROM folders WHERE id=?")
                .bind(id)
                .fetch_optional(&self.pool)
                .await
                .map_err(database)?;
        text.flatten().map(|text| decode(&text)).transpose()
    }
    pub async fn setFolderContext(&self, id: &str, context: &FolderContext) -> Result<()> {
        let _lock = self.write.lock().await;
        sqlx::query("UPDATE folders SET context=? WHERE id=?")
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
            "SELECT f.id,c.principalId FROM folders f JOIN computers c ON c.id=f.computerId",
        )
        .fetch_all(&self.pool)
        .await
        .map(|rows: Vec<(String, String)>| rows.into_iter().collect())
        .map_err(database)
    }
    pub async fn deleteComputer(&self, id: &str) -> Result<()> {
        let _lock = self.write.lock().await;
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let busy: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM sessions s JOIN folders f ON f.id=s.workspaceId WHERE f.computerId=? AND s.state<>'closed')")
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
            "DELETE FROM folders WHERE computerId=?",
            "DELETE FROM computers WHERE id=?",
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
