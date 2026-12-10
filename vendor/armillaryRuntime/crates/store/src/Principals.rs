//! Principals and their keys. A key's secret never reaches the Store; only
//! its domain-separated verifier does.
use super::*;
use sqlx::Row;

/// A key as authentication reads it.
pub struct StoredKey {
    pub key: KeyView,
    pub verifier: String,
}

const PRINCIPAL_COLUMNS: &str = "Id,Name,Status,Access,CreatedAt,CreatedBy,DisabledAt";
const KEY_COLUMNS: &str = "KeyId,PrincipalId,Name,Verifier,Access,CreatedAt,CreatedBy,ExpiresAt,RevokedAt,LastUsedAt,\
CASE WHEN RevokedAt IS NOT NULL THEN 'revoked' WHEN ExpiresAt IS NOT NULL AND julianday(ExpiresAt)<=julianday('now') THEN 'expired' ELSE 'active' END AS KeyStatus";

fn principalRow(row: &SqliteRow) -> Result<PrincipalView> {
    Ok(PrincipalView {
        id: row.get("Id"),
        name: row.get("Name"),
        status: decode(&encode(&row.get::<String, _>("Status"))?)?,
        access: decode(row.get("Access"))?,
        createdAt: row.get("CreatedAt"),
        createdBy: row.get("CreatedBy"),
        disabledAt: row.get("DisabledAt"),
    })
}
fn keyRow(row: &SqliteRow) -> Result<StoredKey> {
    Ok(StoredKey {
        verifier: row.get("Verifier"),
        key: KeyView {
            keyId: row.get("KeyId"),
            principalId: row.get("PrincipalId"),
            name: row.get("Name"),
            status: decode(&encode(&row.get::<String, _>("KeyStatus"))?)?,
            access: decode(row.get("Access"))?,
            createdAt: row.get("CreatedAt"),
            createdBy: row.get("CreatedBy"),
            expiresAt: row.get("ExpiresAt"),
            revokedAt: row.get("RevokedAt"),
            lastUsedAt: row.get("LastUsedAt"),
        },
    })
}
fn principalMissing() -> Fault {
    Fault::new("principal.notFound", "Principal does not exist")
}
fn keyMissing() -> Fault {
    Fault::new("key.notFound", "Key does not exist")
}
fn page(limit: u64) -> u64 {
    limit.clamp(1, ArmillaryProtocol::LimitListPage)
}

impl Store {
    pub async fn createPrincipal(
        &self,
        create: &PrincipalCreate,
        createdBy: Option<&str>,
    ) -> Result<PrincipalView> {
        ArmillaryProtocol::ValidateDocument("PrincipalCreate", &json!(create))
            .map_err(|error| Fault::new("request.invalid", error))?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let inserted = sqlx::query("INSERT OR IGNORE INTO Principals(Id,Name,Status,Access,CreatedBy) VALUES(?,?,'active',?,?)")
            .bind(&create.id)
            .bind(&create.name)
            .bind(encode(&create.access)?)
            .bind(createdBy)
            .execute(&mut **transaction)
            .await
            .map_err(database)?
            .rows_affected();
        if inserted == 0 {
            return Err(Fault::new(
                "principal.idConflict",
                "A principal with this ID exists",
            ));
        }
        let _guard = transaction.commit().await.map_err(database)?;
        self.principal(&create.id).await
    }
    pub async fn principal(&self, id: &str) -> Result<PrincipalView> {
        let row = sqlx::query(&format!(
            "SELECT {PRINCIPAL_COLUMNS} FROM Principals WHERE Id=?"
        ))
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .map_err(database)?
        .ok_or_else(principalMissing)?;
        principalRow(&row)
    }
    /// Principals by ID after the cursor of a previous page.
    pub async fn principals(&self, after: Option<&str>, limit: u64) -> Result<PrincipalList> {
        let limit = page(limit);
        let rows = sqlx::query(&format!(
            "SELECT {PRINCIPAL_COLUMNS} FROM Principals WHERE (?1 IS NULL OR Id>?1) ORDER BY Id LIMIT ?2"
        ))
        .bind(after)
        .bind(i64::try_from(limit + 1).map_err(database)?)
        .fetch_all(&self.pool)
        .await
        .map_err(database)?;
        let mut items = rows.iter().map(principalRow).collect::<Result<Vec<_>>>()?;
        let more = items.len() as u64 > limit;
        items.truncate(limit as usize);
        let next = match more {
            true => items.last().map(|principal| principal.id.clone()),
            false => None,
        };
        Ok(PrincipalList { items, next })
    }
    pub async fn setPrincipalAccess(
        &self,
        id: &str,
        access: &PrincipalAccess,
    ) -> Result<PrincipalView> {
        ArmillaryProtocol::ValidateDocument("PrincipalAccess", &json!(access))
            .map_err(|error| Fault::new("request.invalid", error))?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let changed = sqlx::query("UPDATE Principals SET Access=? WHERE Id=?")
            .bind(encode(access)?)
            .bind(id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?
            .rows_affected();
        if changed == 0 {
            return Err(principalMissing());
        }
        let _guard = transaction.commit().await.map_err(database)?;
        self.principal(id).await
    }
    pub async fn setPrincipalStatus(
        &self,
        id: &str,
        status: PrincipalStatus,
    ) -> Result<PrincipalView> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let changed = sqlx::query("UPDATE Principals SET Status=?1,DisabledAt=CASE WHEN ?1='disabled' THEN strftime('%Y-%m-%dT%H:%M:%fZ','now') END WHERE Id=?2")
            .bind(wire(&status)?)
            .bind(id)
            .execute(&mut **transaction)
            .await
            .map_err(database)?
            .rows_affected();
        if changed == 0 {
            return Err(principalMissing());
        }
        let _guard = transaction.commit().await.map_err(database)?;
        self.principal(id).await
    }
    /// Records a key by its public ID and verifier.
    pub async fn createKey(
        &self,
        principal: &str,
        keyId: &str,
        verifier: &str,
        create: &KeyCreate,
        createdBy: Option<&str>,
    ) -> Result<KeyView> {
        ArmillaryProtocol::ValidateDocument("KeyCreate", &json!(create))
            .map_err(|error| Fault::new("request.invalid", error))?;
        self.principal(principal).await?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        sqlx::query("INSERT INTO PrincipalKeys(KeyId,PrincipalId,Name,Verifier,Access,CreatedBy,ExpiresAt) VALUES(?,?,?,?,?,?,?)")
            .bind(keyId)
            .bind(principal)
            .bind(&create.name)
            .bind(verifier)
            .bind(encode(&create.access)?)
            .bind(createdBy)
            .bind(&create.expiresAt)
            .execute(&mut **transaction)
            .await
            .map_err(|error| match error.as_database_error().map(|error| error.kind()) {
                Some(sqlx::error::ErrorKind::CheckViolation) => {
                    Fault::new("request.invalid", "expiresAt is not a timestamp")
                }
                _ => database(error),
            })?;
        let _guard = transaction.commit().await.map_err(database)?;
        self.key(principal, keyId).await
    }
    pub async fn key(&self, principal: &str, keyId: &str) -> Result<KeyView> {
        let row = sqlx::query(&format!(
            "SELECT {KEY_COLUMNS} FROM PrincipalKeys WHERE KeyId=? AND PrincipalId=?"
        ))
        .bind(keyId)
        .bind(principal)
        .fetch_optional(&self.pool)
        .await
        .map_err(database)?
        .ok_or_else(keyMissing)?;
        Ok(keyRow(&row)?.key)
    }
    pub async fn keys(&self, principal: &str, after: Option<&str>, limit: u64) -> Result<KeyList> {
        self.principal(principal).await?;
        let limit = page(limit);
        let rows = sqlx::query(&format!(
            "SELECT {KEY_COLUMNS} FROM PrincipalKeys WHERE PrincipalId=?1 AND (?2 IS NULL OR KeyId>?2) ORDER BY KeyId LIMIT ?3"
        ))
        .bind(principal)
        .bind(after)
        .bind(i64::try_from(limit + 1).map_err(database)?)
        .fetch_all(&self.pool)
        .await
        .map_err(database)?;
        let mut items = rows
            .iter()
            .map(|row| keyRow(row).map(|stored| stored.key))
            .collect::<Result<Vec<_>>>()?;
        let more = items.len() as u64 > limit;
        items.truncate(limit as usize);
        let next = match more {
            true => items.last().map(|key| key.keyId.clone()),
            false => None,
        };
        Ok(KeyList { items, next })
    }
    pub async fn revokeKey(&self, principal: &str, keyId: &str) -> Result<KeyView> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let changed = sqlx::query("UPDATE PrincipalKeys SET RevokedAt=COALESCE(RevokedAt,strftime('%Y-%m-%dT%H:%M:%fZ','now')) WHERE KeyId=? AND PrincipalId=?")
            .bind(keyId)
            .bind(principal)
            .execute(&mut **transaction)
            .await
            .map_err(database)?
            .rows_affected();
        if changed == 0 {
            return Err(keyMissing());
        }
        let _guard = transaction.commit().await.map_err(database)?;
        self.key(principal, keyId).await
    }
    /// A key by its public ID with its verifier, for authentication.
    pub async fn storedKey(&self, keyId: &str) -> Result<Option<StoredKey>> {
        sqlx::query(&format!(
            "SELECT {KEY_COLUMNS} FROM PrincipalKeys WHERE KeyId=?"
        ))
        .bind(keyId)
        .fetch_optional(&self.pool)
        .await
        .map_err(database)?
        .map(|row| keyRow(&row))
        .transpose()
    }
    /// Records that a key authenticated a request.
    pub async fn touchKey(&self, keyId: &str) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        sqlx::query("UPDATE PrincipalKeys SET LastUsedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE KeyId=?")
            .bind(keyId)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        let _guard = transaction.commit().await.map_err(database)?;
        Ok(())
    }
}
