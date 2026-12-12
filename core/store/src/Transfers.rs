//! Files copied between devices and their chunks.
use super::*;
use ArmillaryProtocol::{
    TransferChunk, TransferChunkState, TransferManifest, TransferMode, TransferOffer,
    TransferPoint, TransferState, TransferView,
};

/// A transfer as the Host keeps it.
#[derive(Clone)]
pub struct TransferRecord {
    pub Id: String,
    pub SessionId: String,
    pub Principal: String,
    pub SourceDevice: String,
    pub SourcePath: String,
    pub TargetDevice: String,
    pub TargetPath: String,
    pub Manifest: TransferManifest,
    pub Mode: TransferMode,
    /// The address of the source the destination reached directly.
    pub Endpoint: Option<String>,
    pub Ticket: Option<String>,
    /// The key that seals the chunks of a direct connection.
    pub Key: Option<String>,
    pub Offer: Option<TransferOffer>,
    pub State: TransferState,
}

const Columns: &str = "Id,SessionId,PrincipalId,SourceDevice,SourcePath,TargetDevice,TargetPath,Manifest,Mode,Endpoint,Ticket,Key,Offer,State";
/// The chunks of a transfer that are staged or delivered, in bytes.
const Sizes: &str = "(SELECT COALESCE(SUM(Bytes),0) FROM TransferChunks c WHERE c.TransferId=t.Id AND c.State='Delivered') AS Delivered,\
     (SELECT COALESCE(SUM(Bytes),0) FROM TransferChunks c WHERE c.TransferId=t.Id AND c.State='Staged') AS Staged";

fn Record(Row: &sqlx::sqlite::SqliteRow) -> Result<TransferRecord> {
    Ok(TransferRecord {
        Id: Row.get("Id"),
        SessionId: Row.get("SessionId"),
        Principal: Row.get("PrincipalId"),
        SourceDevice: Row.get("SourceDevice"),
        SourcePath: Row.get("SourcePath"),
        TargetDevice: Row.get("TargetDevice"),
        TargetPath: Row.get("TargetPath"),
        Manifest: Decode(&Row.get::<String, _>("Manifest"))?,
        Mode: Decode(&Encode(&Row.get::<String, _>("Mode"))?)?,
        Endpoint: Row.get("Endpoint"),
        Ticket: Row.get("Ticket"),
        Key: Row.get("Key"),
        Offer: Row
            .get::<Option<String>, _>("Offer")
            .map(|Text| Decode(&Text))
            .transpose()?,
        State: Decode(&Encode(&Row.get::<String, _>("State"))?)?,
    })
}
fn Chunk(Row: &sqlx::sqlite::SqliteRow) -> Result<TransferChunk> {
    Ok(TransferChunk {
        File: Row.get::<i64, _>("File") as u64,
        Index: Row.get::<i64, _>("Chunk") as u64,
        Bytes: Row.get::<i64, _>("Bytes") as u64,
        Sha256: Row.get("Sha256"),
        State: Decode(&Encode(&Row.get::<String, _>("State"))?)?,
    })
}
fn Ended() -> Fault {
    Fault::New("Transfer.Ended", "The transfer has ended")
}

impl Store {
    /// Records a transfer once; a transfer that exists keeps what it has.
    pub async fn CreateTransfer(&self, Transfer: &TransferRecord, Hours: u32) -> Result<()> {
        let _Lock = self.Write.Lock().await;
        sqlx::query(&format!(
            "INSERT OR IGNORE INTO Transfers({Columns},ExpiresAt) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,strftime('%Y-%m-%dT%H:%M:%fZ','now','+{Hours} hours'))"
        ))
        .bind(&Transfer.Id)
        .bind(&Transfer.SessionId)
        .bind(&Transfer.Principal)
        .bind(&Transfer.SourceDevice)
        .bind(&Transfer.SourcePath)
        .bind(&Transfer.TargetDevice)
        .bind(&Transfer.TargetPath)
        .bind(Encode(&Transfer.Manifest)?)
        .bind(Wire(&Transfer.Mode)?)
        .bind(&Transfer.Endpoint)
        .bind(&Transfer.Ticket)
        .bind(&Transfer.Key)
        .bind(Transfer.Offer.as_ref().map(Encode).transpose()?)
        .bind(Wire(&Transfer.State)?)
        .execute(&self.Pool)
        .await
        .map_err(Database)?;
        Ok(())
    }
    pub async fn Transfer(&self, Id: &str) -> Result<Option<TransferRecord>> {
        sqlx::query(&format!("SELECT {Columns} FROM Transfers WHERE Id=?"))
            .bind(Id)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)?
            .as_ref()
            .map(Record)
            .transpose()
    }
    /// Whether a transfer has passed its deadline.
    pub async fn TransferExpired(&self, Id: &str) -> Result<bool> {
        Ok(sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM Transfers WHERE Id=? AND ExpiresAt<=strftime('%Y-%m-%dT%H:%M:%fZ','now')",
        )
        .bind(Id)
        .fetch_one(&self.Pool)
        .await
        .map_err(Database)?
            > 0)
    }
    async fn TransferViews(&self, Filter: &str, Value: &str) -> Result<Vec<TransferView>> {
        let mut Views = vec![];
        let Selected: Vec<String> = Columns
            .split(',')
            .map(|Column| format!("t.{Column}"))
            .collect();
        let Selected = Selected.join(",");
        for Row in sqlx::query(&format!(
            "SELECT {Selected},t.CreatedAt,t.ExpiresAt,t.FinishedAt,{Sizes},\
             s.Number AS SourceNumber,s.Name AS SourceName,d.Number AS TargetNumber,d.Name AS TargetName \
             FROM Transfers t JOIN Devices s ON s.Id=t.SourceDevice JOIN Devices d ON d.Id=t.TargetDevice \
             WHERE {Filter} ORDER BY t.CreatedAt DESC LIMIT 50"
        ))
        .bind(Value)
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?
        {
            let Transfer = Record(&Row)?;
            Views.push(TransferView {
                Id: Transfer.Id.clone(),
                SessionId: Transfer.SessionId,
                JobId: Transfer.Id,
                From: TransferPoint {
                    Device: Transfer.SourceDevice,
                    Number: Row.get::<i64, _>("SourceNumber") as u64,
                    Name: Row.get("SourceName"),
                    Path: Transfer.SourcePath,
                },
                To: TransferPoint {
                    Device: Transfer.TargetDevice,
                    Number: Row.get::<i64, _>("TargetNumber") as u64,
                    Name: Row.get("TargetName"),
                    Path: Transfer.TargetPath,
                },
                Files: Transfer.Manifest.Files.len() as u64,
                Bytes: Transfer.Manifest.Bytes,
                DeliveredBytes: Row.get::<i64, _>("Delivered") as u64,
                StagedBytes: Row.get::<i64, _>("Staged") as u64,
                Mode: Transfer.Mode,
                Endpoint: Transfer.Endpoint,
                State: Transfer.State,
                CreatedAt: Row.get("CreatedAt"),
                ExpiresAt: Row.get("ExpiresAt"),
                FinishedAt: Row.get("FinishedAt"),
            });
        }
        Ok(Views)
    }
    pub async fn TransferView(&self, Id: &str) -> Result<Option<TransferView>> {
        Ok(self.TransferViews("t.Id=?", Id).await?.pop())
    }
    /// The transfers of a principal, newest first: the running ones and the
    /// latest that ended.
    pub async fn Transfers(&self, Principal: &str) -> Result<Vec<TransferView>> {
        self.TransferViews("t.PrincipalId=?", Principal).await
    }
    pub async fn TransferChunks(&self, Id: &str) -> Result<Vec<TransferChunk>> {
        sqlx::query("SELECT File,Chunk,Bytes,Sha256,State FROM TransferChunks WHERE TransferId=? ORDER BY File,Chunk")
            .bind(Id)
            .fetch_all(&self.Pool)
            .await
            .map_err(Database)?
            .iter()
            .map(Chunk)
            .collect()
    }
    async fn ChunkOf(&self, Id: &str, File: u64, Index: u64) -> Result<Option<TransferChunk>> {
        sqlx::query("SELECT File,Chunk,Bytes,Sha256,State FROM TransferChunks WHERE TransferId=? AND File=? AND Chunk=?")
            .bind(Id)
            .bind(File as i64)
            .bind(Index as i64)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)?
            .as_ref()
            .map(Chunk)
            .transpose()
    }
    pub async fn TransferChunk(
        &self,
        Id: &str,
        File: u64,
        Index: u64,
    ) -> Result<Option<TransferChunk>> {
        self.ChunkOf(Id, File, Index).await
    }
    /// The bytes staged by the transfers that run.
    pub async fn StagedTransferBytes(&self) -> Result<u64> {
        Ok(sqlx::query_scalar::<_, i64>(
            "SELECT COALESCE(SUM(c.Bytes),0) FROM TransferChunks c JOIN Transfers t ON t.Id=c.TransferId WHERE c.State='Staged' AND t.State='Running'",
        )
        .fetch_one(&self.Pool)
        .await
        .map_err(Database)? as u64)
    }
    /// Records a staged chunk; a chunk staged or delivered before stays as it
    /// was, and is returned with `false`.
    pub async fn StageTransferChunk(
        &self,
        Id: &str,
        Staged: &TransferChunk,
    ) -> Result<(TransferChunk, bool)> {
        let _Lock = self.Write.Lock().await;
        if self
            .Transfer(Id)
            .await?
            .is_none_or(|Transfer| Transfer.State != TransferState::Running)
            || self.TransferExpired(Id).await?
        {
            return Err(Ended());
        }
        if let Some(Known) = self.ChunkOf(Id, Staged.File, Staged.Index).await? {
            return Ok((Known, false));
        }
        sqlx::query("INSERT INTO TransferChunks(TransferId,File,Chunk,Bytes,Sha256,State) VALUES(?,?,?,?,?,'Staged')")
            .bind(Id)
            .bind(Staged.File as i64)
            .bind(Staged.Index as i64)
            .bind(Staged.Bytes as i64)
            .bind(&Staged.Sha256)
            .execute(&self.Pool)
            .await
            .map_err(Database)?;
        Ok((
            TransferChunk {
                State: TransferChunkState::Staged,
                ..Staged.clone()
            },
            true,
        ))
    }
    /// Records a chunk the destination wrote; true when it was staged.
    pub async fn DeliverTransferChunk(
        &self,
        Id: &str,
        Delivered: &TransferChunk,
    ) -> Result<(TransferChunk, bool)> {
        let _Lock = self.Write.Lock().await;
        if self
            .Transfer(Id)
            .await?
            .is_none_or(|Transfer| Transfer.State != TransferState::Running)
            || self.TransferExpired(Id).await?
        {
            return Err(Ended());
        }
        let Known = self.ChunkOf(Id, Delivered.File, Delivered.Index).await?;
        if let Some(Known) = &Known
            && (Known.Sha256 != Delivered.Sha256 || Known.Bytes != Delivered.Bytes)
        {
            return Err(Fault::New(
                "Transfer.Mismatch",
                "The chunk differs from the one the source sent",
            ));
        }
        sqlx::query("INSERT INTO TransferChunks(TransferId,File,Chunk,Bytes,Sha256,State) VALUES(?,?,?,?,?,'Delivered') ON CONFLICT(TransferId,File,Chunk) DO UPDATE SET State='Delivered'")
            .bind(Id)
            .bind(Delivered.File as i64)
            .bind(Delivered.Index as i64)
            .bind(Delivered.Bytes as i64)
            .bind(&Delivered.Sha256)
            .execute(&self.Pool)
            .await
            .map_err(Database)?;
        Ok((
            TransferChunk {
                State: TransferChunkState::Delivered,
                ..Delivered.clone()
            },
            Known.is_some_and(|Known| Known.State == TransferChunkState::Staged),
        ))
    }
    /// The rest of a direct transfer goes through the Host.
    pub async fn RelayTransfer(&self, Id: &str) -> Result<()> {
        let _Lock = self.Write.Lock().await;
        let Updated=sqlx::query("UPDATE Transfers SET Mode='Relay',Endpoint=NULL WHERE Id=? AND State='Running' AND ExpiresAt>strftime('%Y-%m-%dT%H:%M:%fZ','now')")
            .bind(Id)
            .execute(&self.Pool)
            .await
            .map_err(Database)?;
        if Updated.rows_affected() != 1 {
            return Err(Ended());
        }
        Ok(())
    }
    /// The destination reached the source directly at `endpoint`.
    pub async fn ReachTransfer(&self, Id: &str, Endpoint: &str) -> Result<()> {
        let _Lock = self.Write.Lock().await;
        sqlx::query("UPDATE Transfers SET Endpoint=? WHERE Id=? AND State='Running' AND ExpiresAt>strftime('%Y-%m-%dT%H:%M:%fZ','now') AND Mode='Direct'")
            .bind(Endpoint)
            .bind(Id)
            .execute(&self.Pool)
            .await
            .map_err(Database)?;
        Ok(())
    }
    /// Both ends met at the Host: the rest goes through it, sealed.
    pub async fn BridgeTransfer(&self, Id: &str) -> Result<()> {
        let _Lock = self.Write.Lock().await;
        let Updated=sqlx::query(
            "UPDATE Transfers SET Mode='Bridge', Endpoint=NULL WHERE Id=? AND Mode<>'Relay' AND State='Running' AND ExpiresAt>strftime('%Y-%m-%dT%H:%M:%fZ','now')",
        )
        .bind(Id)
        .execute(&self.Pool)
        .await
        .map_err(Database)?;
        if Updated.rows_affected() != 1 {
            return Err(Ended());
        }
        Ok(())
    }
    pub async fn OfferTransfer(&self, Id: &str, Offer: &TransferOffer) -> Result<()> {
        let _Lock = self.Write.Lock().await;
        let Updated=sqlx::query("UPDATE Transfers SET Offer=? WHERE Id=? AND State='Running' AND ExpiresAt>strftime('%Y-%m-%dT%H:%M:%fZ','now')")
            .bind(Encode(Offer)?)
            .bind(Id)
            .execute(&self.Pool)
            .await
            .map_err(Database)?;
        if Updated.rows_affected() != 1 {
            return Err(Ended());
        }
        Ok(())
    }
    /// Ends a running transfer; one that ended keeps its state.
    pub async fn FinishTransfer(&self, Id: &str, State: TransferState) -> Result<()> {
        let _Lock = self.Write.Lock().await;
        sqlx::query("UPDATE Transfers SET State=?,FinishedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE Id=? AND State='Running'")
            .bind(Wire(&State)?)
            .bind(Id)
            .execute(&self.Pool)
            .await
            .map_err(Database)?;
        Ok(())
    }
    /// Ends the running transfers past their deadline.
    pub async fn ExpireTransfers(&self) -> Result<()> {
        let _Lock = self.Write.Lock().await;
        sqlx::query("UPDATE Transfers SET State='Expired',FinishedAt=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE State='Running' AND ExpiresAt<=strftime('%Y-%m-%dT%H:%M:%fZ','now')")
            .execute(&self.Pool)
            .await
            .map_err(Database)?;
        Ok(())
    }
    /// The transfers that ended.
    pub async fn EndedTransfers(&self) -> Result<Vec<String>> {
        sqlx::query_scalar("SELECT Id FROM Transfers WHERE State<>'Running'")
            .fetch_all(&self.Pool)
            .await
            .map_err(Database)
    }
}
