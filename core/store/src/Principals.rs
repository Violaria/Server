//! Principals and their keys. A key's secret never reaches the Store; only
//! its domain-separated verifier does.
use super::*;
use sqlx::Row;
mod MobileDirectory;

/// A key as authentication reads it.
pub struct StoredKey {
    pub Key: KeyView,
    pub Verifier: String,
}

const PrincipalColumns: &str = "Id,Name,Status,Access,CreatedAt,CreatedBy,DisabledAt";
const KeyColumns: &str = "KeyId,PrincipalId,Name,Verifier,Access,CreatedAt,CreatedBy,ExpiresAt,RevokedAt,LastUsedAt,DeviceId,\
CASE WHEN RevokedAt IS NOT NULL THEN 'Revoked' WHEN ExpiresAt IS NOT NULL AND julianday(ExpiresAt)<=julianday('now') THEN 'Expired' ELSE 'Active' END AS KeyStatus";

fn PrincipalRow(Row: &SqliteRow) -> Result<PrincipalView> {
    Ok(PrincipalView {
        Id: Row.get("Id"),
        Name: Row.get("Name"),
        Status: Decode(&Encode(&Row.get::<String, _>("Status"))?)?,
        Access: Decode(Row.get("Access"))?,
        CreatedAt: Row.get("CreatedAt"),
        CreatedBy: Row.get("CreatedBy"),
        DisabledAt: Row.get("DisabledAt"),
    })
}
fn KeyRow(Row: &SqliteRow) -> Result<StoredKey> {
    Ok(StoredKey {
        Verifier: Row.get("Verifier"),
        Key: KeyView {
            KeyId: Row.get("KeyId"),
            PrincipalId: Row.get("PrincipalId"),
            Name: Row.get("Name"),
            Status: Decode(&Encode(&Row.get::<String, _>("KeyStatus"))?)?,
            Access: Decode(Row.get("Access"))?,
            CreatedAt: Row.get("CreatedAt"),
            CreatedBy: Row.get("CreatedBy"),
            ExpiresAt: Row.get("ExpiresAt"),
            RevokedAt: Row.get("RevokedAt"),
            LastUsedAt: Row.get("LastUsedAt"),
            DeviceId: Row.get("DeviceId"),
        },
    })
}
fn PrincipalMissing() -> Fault {
    Fault::New("Principal.NotFound", "Principal does not exist")
}
fn KeyMissing() -> Fault {
    Fault::New("Key.NotFound", "Key does not exist")
}
fn Page(Limit: u64) -> u64 {
    Limit.clamp(1, ArmillaryProtocol::LimitListPage)
}

impl Store {
    pub async fn CreatePrincipal(
        &self,
        Create: &PrincipalCreate,
        CreatedBy: Option<&str>,
    ) -> Result<PrincipalView> {
        ArmillaryProtocol::ValidateDocument("PrincipalCreate", &json!(Create))
            .map_err(|Error| Fault::New("Request.Invalid", Error))?;
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Inserted = sqlx::query("INSERT OR IGNORE INTO Principals(Id,Name,Status,Access,CreatedBy) VALUES(?,?,'Active',?,?)")
            .bind(&Create.Id)
            .bind(&Create.Name)
            .bind(Encode(&Create.Access)?)
            .bind(CreatedBy)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?
            .rows_affected();
        if Inserted == 0 {
            return Err(Fault::New(
                "Principal.IdConflict",
                "A principal with this ID exists",
            ));
        }
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.Principal(&Create.Id).await
    }
    pub async fn Principal(&self, Id: &str) -> Result<PrincipalView> {
        let Row = sqlx::query(&format!(
            "SELECT {PrincipalColumns} FROM Principals WHERE Id=?"
        ))
        .bind(Id)
        .fetch_optional(&self.Pool)
        .await
        .map_err(Database)?
        .ok_or_else(PrincipalMissing)?;
        PrincipalRow(&Row)
    }
    /// Principals by ID after the cursor of a previous page.
    pub async fn Principals(&self, After: Option<&str>, Limit: u64) -> Result<PrincipalList> {
        let Limit = Page(Limit);
        let Rows = sqlx::query(&format!(
            "SELECT {PrincipalColumns} FROM Principals WHERE (?1 IS NULL OR Id>?1) ORDER BY Id LIMIT ?2"
        ))
        .bind(After)
        .bind(i64::try_from(Limit + 1).map_err(Database)?)
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?;
        let mut Items = Rows.iter().map(PrincipalRow).collect::<Result<Vec<_>>>()?;
        let More = Items.len() as u64 > Limit;
        Items.truncate(Limit as usize);
        let Next = match More {
            true => Items.last().map(|Principal| Principal.Id.clone()),
            false => None,
        };
        Ok(PrincipalList { Items, Next })
    }
    pub async fn SetPrincipalAccess(
        &self,
        Id: &str,
        Access: &PrincipalAccess,
    ) -> Result<PrincipalView> {
        ArmillaryProtocol::ValidateDocument("PrincipalAccess", &json!(Access))
            .map_err(|Error| Fault::New("Request.Invalid", Error))?;
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Changed = sqlx::query("UPDATE Principals SET Access=? WHERE Id=?")
            .bind(Encode(Access)?)
            .bind(Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?
            .rows_affected();
        if Changed == 0 {
            return Err(PrincipalMissing());
        }
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.Principal(Id).await
    }
    pub async fn SetPrincipalStatus(
        &self,
        Id: &str,
        Status: PrincipalStatus,
    ) -> Result<PrincipalView> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Changed = sqlx::query("UPDATE Principals SET Status=?1,DisabledAt=CASE WHEN ?1='Disabled' THEN strftime('%Y-%m-%dT%H:%M:%fZ','now') END WHERE Id=?2")
            .bind(Wire(&Status)?)
            .bind(Id)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?
            .rows_affected();
        if Changed == 0 {
            return Err(PrincipalMissing());
        }
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.Principal(Id).await
    }
    /// Records a key by its public ID and verifier.
    pub async fn CreateKey(
        &self,
        Principal: &str,
        KeyId: &str,
        Verifier: &str,
        Create: &KeyCreate,
        CreatedBy: Option<&str>,
    ) -> Result<KeyView> {
        ArmillaryProtocol::ValidateDocument("KeyCreate", &json!(Create))
            .map_err(|Error| Fault::New("Request.Invalid", Error))?;
        self.Principal(Principal).await?;
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        sqlx::query("INSERT INTO PrincipalKeys(KeyId,PrincipalId,Name,Verifier,Access,CreatedBy,ExpiresAt) VALUES(?,?,?,?,?,?,?)")
            .bind(KeyId)
            .bind(Principal)
            .bind(&Create.Name)
            .bind(Verifier)
            .bind(Encode(&Create.Access)?)
            .bind(CreatedBy)
            .bind(&Create.ExpiresAt)
            .execute(&mut **Transaction)
            .await
            .map_err(|Error| match Error.as_database_error().map(|Error| Error.kind()) {
                Some(sqlx::error::ErrorKind::CheckViolation) => {
                    Fault::New("Request.Invalid", "ExpiresAt is not a timestamp")
                }
                _ => Database(Error),
            })?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.Key(Principal, KeyId).await
    }
    pub async fn Key(&self, Principal: &str, KeyId: &str) -> Result<KeyView> {
        let Row = sqlx::query(&format!(
            "SELECT {KeyColumns} FROM PrincipalKeys WHERE KeyId=? AND PrincipalId=?"
        ))
        .bind(KeyId)
        .bind(Principal)
        .fetch_optional(&self.Pool)
        .await
        .map_err(Database)?
        .ok_or_else(KeyMissing)?;
        Ok(KeyRow(&Row)?.Key)
    }
    pub async fn Keys(&self, Principal: &str, After: Option<&str>, Limit: u64) -> Result<KeyList> {
        self.Principal(Principal).await?;
        let Limit = Page(Limit);
        let Rows = sqlx::query(&format!(
            "SELECT {KeyColumns} FROM PrincipalKeys WHERE PrincipalId=?1 AND (?2 IS NULL OR KeyId>?2) ORDER BY KeyId LIMIT ?3"
        ))
        .bind(Principal)
        .bind(After)
        .bind(i64::try_from(Limit + 1).map_err(Database)?)
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?;
        let mut Items = Rows
            .iter()
            .map(|Row| KeyRow(Row).map(|Stored| Stored.Key))
            .collect::<Result<Vec<_>>>()?;
        let More = Items.len() as u64 > Limit;
        Items.truncate(Limit as usize);
        let Next = match More {
            true => Items.last().map(|Key| Key.KeyId.clone()),
            false => None,
        };
        Ok(KeyList { Items, Next })
    }
    pub async fn RevokeKey(&self, Principal: &str, KeyId: &str) -> Result<KeyView> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Changed = sqlx::query("UPDATE PrincipalKeys SET RevokedAt=COALESCE(RevokedAt,strftime('%Y-%m-%dT%H:%M:%fZ','now')) WHERE KeyId=? AND PrincipalId=?")
            .bind(KeyId)
            .bind(Principal)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?
            .rows_affected();
        if Changed == 0 {
            return Err(KeyMissing());
        }
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        self.Key(Principal, KeyId).await
    }
    /// A key by its public ID with its verifier, for authentication.
    pub async fn StoredKey(&self, KeyId: &str) -> Result<Option<StoredKey>> {
        sqlx::query(&format!(
            "SELECT {KeyColumns} FROM PrincipalKeys WHERE KeyId=?"
        ))
        .bind(KeyId)
        .fetch_optional(&self.Pool)
        .await
        .map_err(Database)?
        .map(|Row| KeyRow(&Row))
        .transpose()
    }
    /// Records that a key authenticated a request.
    pub async fn TouchKey(&self, KeyId: &str) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        sqlx::query("UPDATE PrincipalKeys SET LastUsedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE KeyId=?")
            .bind(KeyId)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}
