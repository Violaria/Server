//! Principals and their keys. A key's secret never reaches the Store; only
//! its domain-separated verifier does.
use super::*;
use sqlx::Row;

/// A key as authentication reads it.
pub struct StoredKey {
    pub key: KeyView,
    pub verifier: String,
}

const PRINCIPAL_COLUMNS: &str = "id,name,status,access,createdAt,createdBy,disabledAt";
const KEY_COLUMNS: &str = "keyId,principalId,name,verifier,access,createdAt,createdBy,expiresAt,revokedAt,lastUsedAt,\
CASE WHEN revokedAt IS NOT NULL THEN 'revoked' WHEN expiresAt IS NOT NULL AND julianday(expiresAt)<=julianday('now') THEN 'expired' ELSE 'active' END AS keyStatus";

fn principalRow(row: &SqliteRow) -> Result<PrincipalView> {
    Ok(PrincipalView {
        id: row.get("id"),
        name: row.get("name"),
        status: decode(&encode(&row.get::<String, _>("status"))?)?,
        access: decode(row.get("access"))?,
        createdAt: row.get("createdAt"),
        createdBy: row.get("createdBy"),
        disabledAt: row.get("disabledAt"),
    })
}
fn keyRow(row: &SqliteRow) -> Result<StoredKey> {
    Ok(StoredKey {
        verifier: row.get("verifier"),
        key: KeyView {
            keyId: row.get("keyId"),
            principalId: row.get("principalId"),
            name: row.get("name"),
            status: decode(&encode(&row.get::<String, _>("keyStatus"))?)?,
            access: decode(row.get("access"))?,
            createdAt: row.get("createdAt"),
            createdBy: row.get("createdBy"),
            expiresAt: row.get("expiresAt"),
            revokedAt: row.get("revokedAt"),
            lastUsedAt: row.get("lastUsedAt"),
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
    limit.clamp(1, armillaryProtocol::LIMIT_LIST_PAGE)
}

impl Store {
    pub async fn createPrincipal(
        &self,
        create: &PrincipalCreate,
        createdBy: Option<&str>,
    ) -> Result<PrincipalView> {
        armillaryProtocol::validate("PrincipalCreate", &json!(create))
            .map_err(|error| Fault::new("request.invalid", error))?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let inserted = sqlx::query("INSERT OR IGNORE INTO principals(id,name,status,access,createdBy) VALUES(?,?,'active',?,?)")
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
            "SELECT {PRINCIPAL_COLUMNS} FROM principals WHERE id=?"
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
            "SELECT {PRINCIPAL_COLUMNS} FROM principals WHERE (?1 IS NULL OR id>?1) ORDER BY id LIMIT ?2"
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
        armillaryProtocol::validate("PrincipalAccess", &json!(access))
            .map_err(|error| Fault::new("request.invalid", error))?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let changed = sqlx::query("UPDATE principals SET access=? WHERE id=?")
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
        let changed = sqlx::query("UPDATE principals SET status=?1,disabledAt=CASE WHEN ?1='disabled' THEN strftime('%Y-%m-%dT%H:%M:%fZ','now') END WHERE id=?2")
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
        armillaryProtocol::validate("KeyCreate", &json!(create))
            .map_err(|error| Fault::new("request.invalid", error))?;
        self.principal(principal).await?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        sqlx::query("INSERT INTO principalKeys(keyId,principalId,name,verifier,access,createdBy,expiresAt) VALUES(?,?,?,?,?,?,?)")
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
            "SELECT {KEY_COLUMNS} FROM principalKeys WHERE keyId=? AND principalId=?"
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
            "SELECT {KEY_COLUMNS} FROM principalKeys WHERE principalId=?1 AND (?2 IS NULL OR keyId>?2) ORDER BY keyId LIMIT ?3"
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
        let changed = sqlx::query("UPDATE principalKeys SET revokedAt=COALESCE(revokedAt,strftime('%Y-%m-%dT%H:%M:%fZ','now')) WHERE keyId=? AND principalId=?")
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
            "SELECT {KEY_COLUMNS} FROM principalKeys WHERE keyId=?"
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
        sqlx::query("UPDATE principalKeys SET lastUsedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE keyId=?")
            .bind(keyId)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        let _guard = transaction.commit().await.map_err(database)?;
        Ok(())
    }
}
