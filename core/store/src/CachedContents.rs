//! Provider cached contents of Sessions: one per Session and binding. Rows go
//! with their Session; the Host deletes the provider caches they name.
use super::*;
use ArmillaryServerPorts::CachedContents::{CachedContent, CachedContents};

fn Content(Row: &sqlx::sqlite::SqliteRow) -> CachedContent {
    CachedContent {
        SessionId: Row.get("SessionId"),
        Binding: Row.get("Binding"),
        Instance: VersionRef {
            Id: Row.get("InstanceId"),
            Revision: Row.get::<i64, _>("InstanceRevision") as u64,
        },
        Digest: Row.get("Digest"),
        Name: Row.get("Name"),
        Tokens: Row.get::<i64, _>("Tokens") as u64,
        TtlSeconds: Row.get::<i64, _>("TtlSeconds") as u64,
        ExpiresAtMs: Row.get::<i64, _>("ExpiresAt") as u64,
    }
}

fn Integer(Value: u64) -> Result<i64> {
    i64::try_from(Value).map_err(Database)
}

impl Store {
    /// The cached contents recorded for `session`.
    pub async fn SessionCachedContents(&self, Session: &str) -> Result<Vec<CachedContent>> {
        let Rows = sqlx::query("SELECT * FROM CachedContents WHERE SessionId=? ORDER BY Binding")
            .bind(Session)
            .fetch_all(&self.Pool)
            .await
            .map_err(Database)?;
        Ok(Rows.iter().map(Content).collect())
    }
    /// Removes every cached content record of `session`.
    pub async fn ForgetSessionCachedContents(&self, Session: &str) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        sqlx::query("DELETE FROM CachedContents WHERE SessionId=?")
            .bind(Session)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}

#[async_trait]
impl CachedContents for Store {
    async fn CachedContent(&self, Session: &str, Binding: &str) -> Result<Option<CachedContent>> {
        let Row = sqlx::query("SELECT * FROM CachedContents WHERE SessionId=? AND Binding=?")
            .bind(Session)
            .bind(Binding)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)?;
        Ok(Row.as_ref().map(Content))
    }
    async fn RecordCachedContent(&self, Content: &CachedContent) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        // A Session that is gone keeps no record.
        sqlx::query(
            "INSERT INTO CachedContents(SessionId,Binding,InstanceId,InstanceRevision,Digest,Name,Tokens,TtlSeconds,ExpiresAt)
             SELECT ?1,?2,?3,?4,?5,?6,?7,?8,?9 WHERE EXISTS(SELECT 1 FROM Sessions WHERE Id=?1)
             ON CONFLICT(SessionId,Binding) DO UPDATE SET InstanceId=excluded.InstanceId,InstanceRevision=excluded.InstanceRevision,
             Digest=excluded.Digest,Name=excluded.Name,Tokens=excluded.Tokens,TtlSeconds=excluded.TtlSeconds,ExpiresAt=excluded.ExpiresAt",
        )
        .bind(&Content.SessionId)
        .bind(&Content.Binding)
        .bind(&Content.Instance.Id)
        .bind(Integer(Content.Instance.Revision)?)
        .bind(&Content.Digest)
        .bind(&Content.Name)
        .bind(Integer(Content.Tokens)?)
        .bind(Integer(Content.TtlSeconds)?)
        .bind(Integer(Content.ExpiresAtMs)?)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
    async fn ForgetCachedContent(&self, Session: &str, Binding: &str) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        sqlx::query("DELETE FROM CachedContents WHERE SessionId=? AND Binding=?")
            .bind(Session)
            .bind(Binding)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}
