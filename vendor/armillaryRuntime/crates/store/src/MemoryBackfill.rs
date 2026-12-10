//! Explicit historical selection in bounded, atomic batches. The durable outbox
//! is the checkpoint: later batches skip every already selected source, including
//! failed/cancelled captures, so retries cannot resurrect deliberately removed data.
use super::*;
use ArmillaryCore::{MemoryArchiveAccess, MemoryCapture};

impl Store {
    pub async fn backfillMemory(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
        input: &MemoryBackfillRequest,
    ) -> Result<MemoryBackfillReceipt> {
        ValidateDocument("MemoryBackfillRequest", &json!(input)).map_err(MemoryArchiveAccess::invalid)?;
        if input.policy.maxRecordBytes > archive.maxSourceBytes {
            return Err(MemoryArchiveAccess::invalid(
                "Backfill record limit exceeds archive limit",
            ));
        }
        let hash = digest(
            encode(&json!({"archive":archive,"workspace":workspace,"request":input}))?.as_bytes(),
        );
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        super::MemoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await?;
        let session = sqlx::query("SELECT WorkspaceId,Seq,Anonymous FROM Sessions WHERE Id=?")
            .bind(&input.sessionId)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
            .ok_or_else(|| Fault::new("session.notFound", "Session does not exist"))?;
        if session.get::<bool, _>("Anonymous") {
            return Err(crate::SessionRemoval::anonymousRefusal());
        }
        if session.get::<String, _>("WorkspaceId") != workspace {
            return Err(Fault::new(
                "memory.workspace",
                "Backfill Session does not belong to the authorized workspace",
            ));
        }
        if let Some(saved)=sqlx::query("SELECT RequestHash,Body FROM MemoryBackfillReceipts WHERE Authority=? AND SpaceId=? AND OperationId=?")
            .bind(&archive.identity.authority).bind(&archive.identity.spaceId).bind(&input.operationId)
            .fetch_optional(&mut **transaction).await.map_err(database)? {
            if saved.get::<String,_>("RequestHash")!=hash { return Err(Fault::new("memory.receiptConflict","Backfill key was used with different selection")); }
            return decode(saved.get("Body"));
        }
        let mut receipt = MemoryBackfillReceipt {
            operationId: input.operationId.clone(),
            sessionId: input.sessionId.clone(),
            space: archive.identity.clone(),
            throughSequence: session.get::<i64, _>("Seq").to_string(),
            captureIds: vec![],
            remaining: false,
        };
        if input.policy.visibleMessages {
            let rows=sqlx::query("SELECT m.Body,m.RunId,b.Key AS BlockIndex FROM Messages m JOIN Runs r ON r.Id=m.RunId AND r.SessionId=m.SessionId,json_each(m.Body,'$.blocks') b WHERE m.SessionId=? AND (json_extract(m.Body,'$.role')='user' OR (? AND json_extract(m.Body,'$.role')='assistant')) AND json_extract(b.value,'$.kind')='text' AND length(json_extract(b.value,'$.text'))>0 AND json_extract(m.Body,'$.source.kind') IS NOT 'hook' AND NOT EXISTS(SELECT 1 FROM MemoryCaptures c WHERE c.Authority=? AND c.SpaceId=? AND c.OriginSession=m.SessionId AND c.OriginKind='message' AND c.OriginRun=m.RunId AND c.OriginRecord=m.Id AND c.OriginBlock=b.Key) ORDER BY m.Ordinal,b.Key LIMIT ?")
                .bind(&input.sessionId).bind(input.policy.assistantText).bind(&archive.identity.authority).bind(&archive.identity.spaceId)
                .bind((input.limit+1) as i64).fetch_all(&mut **transaction).await.map_err(database)?;
            receipt.remaining = rows.len() > input.limit as usize;
            for row in rows.into_iter().take(input.limit as usize) {
                let message: Message = decode(row.get("Body"))?;
                let source = MemoryCapture::messageSource(
                    &input.sessionId,
                    row.get("RunId"),
                    &message,
                    row.get::<i64, _>("BlockIndex") as usize,
                )
                .ok_or_else(|| {
                    MemoryArchiveAccess::invalid("Backfill source changed its visible block")
                })?;
                receipt.captureIds.push(
                    super::MemoryCapture::enqueue(
                        &mut transaction,
                        archive,
                        &input.policy,
                        workspace,
                        &source,
                    )
                    .await?,
                );
            }
        }
        if input.policy.toolResults && !receipt.remaining {
            let available = input.limit as usize - receipt.captureIds.len();
            let rows=sqlx::query("SELECT c.RunId,c.Intent,c.Result FROM Calls c JOIN Runs r ON r.Id=c.RunId WHERE r.SessionId=? AND c.Result IS NOT NULL AND c.Capture=1 AND NOT EXISTS(SELECT 1 FROM MemoryCaptures m WHERE m.Authority=? AND m.SpaceId=? AND m.OriginSession=r.SessionId AND m.OriginKind='toolResult' AND m.OriginRun=c.RunId AND m.OriginRecord=c.CallId) ORDER BY c.RunId,c.CallId LIMIT ?")
                .bind(&input.sessionId).bind(&archive.identity.authority).bind(&archive.identity.spaceId)
                .bind((available+1) as i64).fetch_all(&mut **transaction).await.map_err(database)?;
            receipt.remaining = rows.len() > available;
            for row in rows.into_iter().take(available) {
                let source = MemoryCapture::toolSource(
                    &input.sessionId,
                    row.get("RunId"),
                    &decode(row.get("Intent"))?,
                    &decode(row.get("Result"))?,
                )?;
                receipt.captureIds.push(
                    super::MemoryCapture::enqueue(
                        &mut transaction,
                        archive,
                        &input.policy,
                        workspace,
                        &source,
                    )
                    .await?,
                );
            }
        }
        sqlx::query("INSERT INTO MemoryBackfillReceipts(Authority,SpaceId,OperationId,RequestHash,Body) VALUES(?,?,?,?,?)")
            .bind(&archive.identity.authority).bind(&archive.identity.spaceId).bind(&input.operationId).bind(hash).bind(encode(&receipt)?)
            .execute(&mut **transaction).await.map_err(database)?;
        transaction.commit().await.map_err(database)?;
        Ok(receipt)
    }
}
