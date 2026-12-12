//! Explicit historical selection in bounded, atomic batches. The durable outbox
//! is the checkpoint: later batches skip every already selected source, including
//! failed/cancelled captures, so retries cannot resurrect deliberately removed data.
use super::*;
use ArmillaryServerPorts::{MemoryArchiveAccess, MemoryCapture};

impl Store {
    pub async fn BackfillMemory(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        Input: &MemoryBackfillRequest,
    ) -> Result<MemoryBackfillReceipt> {
        ValidateDocument("MemoryBackfillRequest", &json!(Input))
            .map_err(MemoryArchiveAccess::Invalid)?;
        if Input.Policy.MaxRecordBytes > Archive.MaxSourceBytes {
            return Err(MemoryArchiveAccess::Invalid(
                "Backfill record limit exceeds archive limit",
            ));
        }
        let Hash = Digest(
            Encode(&json!({"Archive":Archive,"Workspace":Workspace,"Request":Input}))?.as_bytes(),
        );
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        super::MemoryArchive::AuthorizeCurrent(&mut Transaction, Archive, Workspace).await?;
        let Session = sqlx::query("SELECT WorkspaceId,Seq,Anonymous FROM Sessions WHERE Id=?")
            .bind(&Input.SessionId)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
            .ok_or_else(|| Fault::New("Session.NotFound", "Session does not exist"))?;
        if Session.get::<bool, _>("Anonymous") {
            return Err(crate::SessionRemoval::AnonymousRefusal());
        }
        if Session.get::<String, _>("WorkspaceId") != Workspace {
            return Err(Fault::New(
                "Memory.Workspace",
                "Backfill Session does not belong to the authorized workspace",
            ));
        }
        if let Some(Saved)=sqlx::query("SELECT RequestHash,Body FROM MemoryBackfillReceipts WHERE Authority=? AND SpaceId=? AND OperationId=?")
            .bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).bind(&Input.OperationId)
            .fetch_optional(&mut **Transaction).await.map_err(Database)? {
            if Saved.get::<String,_>("RequestHash")!=Hash { return Err(Fault::New("Memory.ReceiptConflict","Backfill key was used with different selection")); }
            return Decode(Saved.get("Body"));
        }
        let mut Receipt = MemoryBackfillReceipt {
            OperationId: Input.OperationId.clone(),
            SessionId: Input.SessionId.clone(),
            Space: Archive.Identity.clone(),
            ThroughSequence: Session.get::<i64, _>("Seq").to_string(),
            CaptureIds: vec![],
            Remaining: false,
        };
        if Input.Include.UserMessages || Input.Include.AgentReplies {
            let Rows=sqlx::query("SELECT m.Body,m.RunId,b.Key AS BlockIndex,json_extract(r.Snapshot,'$.Recipe.Id') AS Agent FROM Messages m JOIN Runs r ON r.Id=m.RunId AND r.SessionId=m.SessionId,json_each(m.Body,'$.Blocks') b WHERE m.SessionId=? AND ((? AND json_extract(m.Body,'$.Role')='User') OR (? AND json_extract(m.Body,'$.Role')='Assistant')) AND json_extract(b.value,'$.Kind')='Text' AND length(json_extract(b.value,'$.Text'))>0 AND json_extract(m.Body,'$.Source.Kind') IS NOT 'Hook' AND NOT EXISTS(SELECT 1 FROM MemorySourceProvenances c WHERE c.Authority=? AND c.SpaceId=? AND c.OriginSession=m.SessionId AND c.OriginKind='Message' AND c.OriginRun=m.RunId AND c.OriginRecord=m.Id AND c.OriginBlock=b.Key) ORDER BY m.Ordinal,b.Key LIMIT ?")
                .bind(&Input.SessionId).bind(Input.Include.UserMessages).bind(Input.Include.AgentReplies).bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId)
                .bind((Input.Limit+1) as i64).fetch_all(&mut **Transaction).await.map_err(Database)?;
            Receipt.Remaining = Rows.len() > Input.Limit as usize;
            for Row in Rows.into_iter().take(Input.Limit as usize) {
                let Message: Message = Decode(Row.get("Body"))?;
                let mut Source = MemoryCapture::MessageSource(
                    &Input.SessionId,
                    Row.get("RunId"),
                    &Message,
                    Row.get::<i64, _>("BlockIndex") as usize,
                )
                .ok_or_else(|| {
                    MemoryArchiveAccess::Invalid("Backfill source changed its visible block")
                })?;
                Source.Provenance.Agent = Row.get("Agent");
                Receipt.CaptureIds.push(
                    super::MemoryCapture::Enqueue(
                        &mut Transaction,
                        Archive,
                        &Input.Policy,
                        Workspace,
                        &Source,
                    )
                    .await?,
                );
            }
        }
        if Input.Include.ToolResults && !Receipt.Remaining {
            let Available = Input.Limit as usize - Receipt.CaptureIds.len();
            let Rows=sqlx::query("SELECT c.RunId,c.Intent,c.Result,json_extract(r.Snapshot,'$.Recipe.Id') AS Agent FROM Calls c JOIN Runs r ON r.Id=c.RunId WHERE r.SessionId=? AND c.Result IS NOT NULL AND NOT EXISTS(SELECT 1 FROM MemorySourceProvenances m WHERE m.Authority=? AND m.SpaceId=? AND m.OriginSession=r.SessionId AND m.OriginKind='ToolResult' AND m.OriginRun=c.RunId AND m.OriginRecord=c.CallId) ORDER BY c.RunId,c.CallId LIMIT ?")
                .bind(&Input.SessionId).bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId)
                .bind((Available+1) as i64).fetch_all(&mut **Transaction).await.map_err(Database)?;
            Receipt.Remaining = Rows.len() > Available;
            for Row in Rows.into_iter().take(Available) {
                let mut Source = MemoryCapture::ToolSource(
                    &Input.SessionId,
                    Row.get("RunId"),
                    &Decode(Row.get("Intent"))?,
                    &Decode(Row.get("Result"))?,
                )?;
                Source.Provenance.Agent = Row.get("Agent");
                Receipt.CaptureIds.push(
                    super::MemoryCapture::Enqueue(
                        &mut Transaction,
                        Archive,
                        &Input.Policy,
                        Workspace,
                        &Source,
                    )
                    .await?,
                );
            }
        }
        sqlx::query("INSERT INTO MemoryBackfillReceipts(Authority,SpaceId,OperationId,RequestHash,Body) VALUES(?,?,?,?,?)")
            .bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).bind(&Input.OperationId).bind(Hash).bind(Encode(&Receipt)?)
            .execute(&mut **Transaction).await.map_err(Database)?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Receipt)
    }
}
