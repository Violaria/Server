use super::*;
use ArmillaryCore::{
    SessionContext,
    Memory::{self, MemoryStore},
};

#[async_trait]
impl MemoryStore for Store {
    fn id(&self) -> &str {
        "sqliteMemory"
    }
    fn validate(&self, space: &MemorySpaceDefinition) -> Result<()> {
        Memory::validateSpace(space)?;
        if space.store != MemoryStore::id(self)
            || space
                .storeParameters
                .as_ref()
                .is_some_and(|parameters| !parameters.is_empty())
        {
            return Err(Memory::invalid(
                "Unsupported SQLite memory parameters or store",
            ));
        }
        Ok(())
    }
    async fn read(
        &self,
        space: &MemorySpaceDefinition,
        path: &str,
    ) -> Result<Option<MemoryDocument>> {
        MemoryStore::validate(self, space)?;
        Memory::validatePath(path)?;
        let body: Option<String> =
            sqlx::query_scalar("SELECT Body FROM MemoryDocuments WHERE Namespace=? AND Path=?")
                .bind(&space.namespace)
                .bind(path)
                .fetch_optional(&self.pool)
                .await
                .map_err(database)?;
        body.map(|encoded| decode(&encoded)).transpose()
    }
    async fn scan(&self, space: &MemorySpaceDefinition) -> Result<Vec<MemoryDocument>> {
        MemoryStore::validate(self, space)?;
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let (count, bytes): (i64, i64) = sqlx::query_as(
            "SELECT COUNT(*),COALESCE(SUM(Bytes),0) FROM MemoryDocuments WHERE Namespace=?",
        )
        .bind(&space.namespace)
        .fetch_one(&mut *transaction)
        .await
        .map_err(database)?;
        if count > space.maxDocuments as i64 || bytes > space.maxTotalBytes as i64 {
            return Err(Fault::new(
                "memory.quota",
                "Existing namespace exceeds configured scan limits",
            ));
        }
        let rows: Vec<String> = sqlx::query_scalar(
            "SELECT Body FROM MemoryDocuments WHERE Namespace=? ORDER BY Path LIMIT ?",
        )
        .bind(&space.namespace)
        .bind(space.maxDocuments as i64)
        .fetch_all(&mut *transaction)
        .await
        .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        rows.iter().map(|encoded| decode(encoded)).collect()
    }
    async fn mutate(
        &self,
        context: &SessionContext,
        call: &ToolCall,
        alias: &str,
        path: &str,
        expected: u64,
        content: Option<&str>,
    ) -> Result<MemoryDocument> {
        Memory::validatePath(path)?;
        let (schema, arguments) = match content {
            Some(text) => (
                "MemoryWriteInput",
                json!({"memory":alias,"path":path,"expectedRevision":expected,"content":text}),
            ),
            None => (
                "MemoryForgetInput",
                json!({"memory":alias,"path":path,"expectedRevision":expected}),
            ),
        };
        ValidateDocument(schema, &arguments).map_err(Memory::invalid)?;
        // The two mutations take different arguments, so equal arguments also
        // bind the kind of mutation to the durable call.
        if call.arguments != arguments {
            return Err(Memory::invalid("Mutation differs from durable tool call"));
        }
        let supplied = Memory::space(&context.snapshot, &context.workspaceId, alias, true)?;
        MemoryStore::validate(self, supplied)?;
        let hash = digest(
            encode(&json!({"call":call,"space":supplied,"sessionId":context.sessionId} ))?
                .as_bytes(),
        );
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        if let Some(row) =
            sqlx::query("SELECT RequestHash,Body FROM MemoryReceipts WHERE RunId=? AND CallId=?")
                .bind(&context.runId)
                .bind(&call.id)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?
        {
            if row.get::<String, _>("RequestHash") != hash {
                return Err(Fault::new(
                    "memory.receiptConflict",
                    "Operation key was used with different arguments",
                ));
            }
            return decode(row.get("Body"));
        }
        let row = sqlx::query("SELECT r.State,r.Snapshot,s.WorkspaceId,s.State AS SessionState,s.Anonymous,EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=r.Id) AS Cancelled FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.Id=? AND r.SessionId=?").bind(&context.runId).bind(&context.sessionId).fetch_optional(&mut **transaction).await.map_err(database)?.ok_or_else(|| Memory::invalid("Mutation does not own Run"))?;
        if context.control.cancel.is_cancelled()
            || row.get::<i64, _>("Cancelled") != 0
            || row.get::<String, _>("SessionState") != "active"
        {
            return Err(Fault::cancelled());
        }
        if row.get::<bool, _>("Anonymous") {
            return Err(crate::SessionRemoval::anonymousRefusal());
        }
        if row.get::<String, _>("State") != "running"
            || row.get::<String, _>("WorkspaceId") != context.workspaceId
        {
            return Err(Memory::invalid(
                "Mutation does not own active workspace Run",
            ));
        }
        let snapshot: SessionSnapshot = decode(row.get("Snapshot"))?;
        let space = Memory::space(&snapshot, &context.workspaceId, alias, true)?;
        if space != supplied
            || !snapshot
                .recipe
                .permissions
                .allowedTools
                .contains(&call.name)
        {
            return Err(Fault::new(
                "memory.permission",
                "Mutation differs from pinned authorization",
            ));
        }
        let intent: Option<String> = sqlx::query_scalar(
            "SELECT Intent FROM Calls WHERE RunId=? AND CallId=? AND Effect='idempotent'",
        )
        .bind(&context.runId)
        .bind(&call.id)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?;
        if intent
            .as_deref()
            .map(decode::<ToolCall>)
            .transpose()?
            .as_ref()
            != Some(call)
        {
            return Err(Memory::invalid(
                "Mutation requires matching durable tool intent",
            ));
        }
        let prior: Option<String> =
            sqlx::query_scalar("SELECT Body FROM MemoryDocuments WHERE Namespace=? AND Path=?")
                .bind(&space.namespace)
                .bind(path)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?;
        let prior: Option<MemoryDocument> = prior.as_deref().map(decode).transpose()?;
        let revision = prior.as_ref().map_or(0, |document| document.revision);
        if expected != revision {
            return Err(Fault::new(
                "memory.revisionConflict",
                "Document changed; read its current revision before editing",
            )
            .param("currentRevision", revision));
        }
        // A forget carries no content: its tombstone stores empty text.
        let text = content.unwrap_or("");
        if text.len() as u64 > space.maxDocumentBytes {
            return Err(Fault::new("memory.quota", "Document exceeds byte limit"));
        }
        let (count, bytes): (i64, i64) = sqlx::query_as(
            "SELECT COUNT(*),COALESCE(SUM(Bytes),0) FROM MemoryDocuments WHERE Namespace=?",
        )
        .bind(&space.namespace)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        let total = bytes as u64
            - prior
                .as_ref()
                .map_or(0, |document| document.content.len() as u64)
            + text.len() as u64;
        if content.is_some()
            && (total > space.maxTotalBytes
                || count as u64 + u64::from(prior.is_none()) > space.maxDocuments)
        {
            return Err(Fault::new(
                "memory.quota",
                "Space exceeds total byte or tracked document limit",
            ));
        }
        let now: String = sqlx::query_scalar("SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')")
            .fetch_one(&mut **transaction)
            .await
            .map_err(database)?;
        let doc = MemoryDocument {
            path: path.into(),
            revision: revision + 1,
            content: text.into(),
            sha256: digest(text.as_bytes()),
            deleted: content.is_none(),
            updatedAt: now,
            source: MemoryProvenance {
                sessionId: context.sessionId.clone(),
                runId: context.runId.clone(),
                callId: call.id.clone(),
            },
        };
        ValidateDocument("MemoryDocument", &json!(doc)).map_err(Memory::invalid)?;
        sqlx::query("INSERT INTO MemoryDocuments(Namespace,Path,Revision,Bytes,Body) VALUES(?,?,?,?,?) ON CONFLICT(Namespace,Path) DO UPDATE SET Revision=excluded.Revision,Bytes=excluded.Bytes,Body=excluded.Body").bind(&space.namespace).bind(path).bind(doc.revision as i64).bind(text.len() as i64).bind(encode(&doc)?).execute(&mut **transaction).await.map_err(database)?;
        sqlx::query("INSERT INTO MemoryReceipts(RunId,CallId,RequestHash,Body) VALUES(?,?,?,?)")
            .bind(&context.runId)
            .bind(&call.id)
            .bind(&hash)
            .bind(encode(&doc)?)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        if context.control.cancel.is_cancelled() {
            return Err(Fault::cancelled());
        }
        transaction.commit().await.map_err(database)?;
        Ok(doc)
    }
}
impl StoreJournal {
    pub(crate) async fn freezeMemoryContext(
        &self,
        context: &MemoryContext,
    ) -> Result<MemoryContext> {
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        let row = sqlx::query("SELECT r.State,r.Snapshot,s.State AS SessionState,EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=r.Id) AS Cancelled FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.Id=? AND r.SessionId=?").bind(&self.runId).bind(&self.sessionId).fetch_one(&mut **transaction).await.map_err(database)?;
        let mut snapshot: SessionSnapshot = decode(row.get("Snapshot"))?;
        Memory::validateContext(context, &snapshot, &self.sessionId, &self.runId)?;
        if let Some(frozen) = snapshot.memoryContext {
            return Ok(frozen);
        }
        if row.get::<i64, _>("Cancelled") != 0 {
            return Err(Fault::cancelled());
        }
        if matches!(row.get::<&str, _>("SessionState"), "paused" | "pausing") {
            return Err(Fault::new(
                "memory.paused",
                "Session paused before recall commit",
            ));
        }
        if row.get::<String, _>("State") != "running"
            || row.get::<String, _>("SessionState") != "active"
        {
            return Err(Fault::new("memory.state", "Recall does not own active Run"));
        }
        snapshot.memoryContext = Some(context.clone());
        sqlx::query("UPDATE Runs SET Snapshot=? WHERE Id=?")
            .bind(encode(&snapshot)?)
            .bind(&self.runId)
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        eventTransaction(
            &mut transaction,
            &self.sessionId,
            Some(&self.runId),
            None,
            "extension.memory.loaded",
            json!(context),
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok(context.clone())
    }
}
