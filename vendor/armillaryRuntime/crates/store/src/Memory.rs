use super::*;
use ArmillaryCore::{
    Memory::{self, MemoryStore},
    SessionContext,
};

#[async_trait]
impl MemoryStore for Store {
    fn Id(&self) -> &str {
        "SqliteMemory"
    }
    fn Validate(&self, Space: &MemorySpaceDefinition) -> Result<()> {
        Memory::ValidateSpace(Space)?;
        if Space.Store != MemoryStore::Id(self)
            || Space
                .StoreParameters
                .as_ref()
                .is_some_and(|Parameters| !Parameters.is_empty())
        {
            return Err(Memory::Invalid(
                "Unsupported SQLite memory parameters or store",
            ));
        }
        Ok(())
    }
    async fn Read(
        &self,
        Space: &MemorySpaceDefinition,
        Path: &str,
    ) -> Result<Option<MemoryDocument>> {
        MemoryStore::Validate(self, Space)?;
        Memory::ValidatePath(Path)?;
        let Body: Option<String> =
            sqlx::query_scalar("SELECT Body FROM MemoryDocuments WHERE Namespace=? AND Path=?")
                .bind(&Space.Namespace)
                .bind(Path)
                .fetch_optional(&self.Pool)
                .await
                .map_err(Database)?;
        Body.map(|Encoded| Decode(&Encoded)).transpose()
    }
    async fn Scan(&self, Space: &MemorySpaceDefinition) -> Result<Vec<MemoryDocument>> {
        MemoryStore::Validate(self, Space)?;
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let (Count, Bytes): (i64, i64) = sqlx::query_as(
            "SELECT COUNT(*),COALESCE(SUM(Bytes),0) FROM MemoryDocuments WHERE Namespace=?",
        )
        .bind(&Space.Namespace)
        .fetch_one(&mut *Transaction)
        .await
        .map_err(Database)?;
        if Count > Space.MaxDocuments as i64 || Bytes > Space.MaxTotalBytes as i64 {
            return Err(Fault::New(
                "Memory.Quota",
                "Existing namespace exceeds configured scan limits",
            ));
        }
        let Rows: Vec<String> = sqlx::query_scalar(
            "SELECT Body FROM MemoryDocuments WHERE Namespace=? ORDER BY Path LIMIT ?",
        )
        .bind(&Space.Namespace)
        .bind(Space.MaxDocuments as i64)
        .fetch_all(&mut *Transaction)
        .await
        .map_err(Database)?;
        Transaction.commit().await.map_err(Database)?;
        Rows.iter().map(|Encoded| Decode(Encoded)).collect()
    }
    async fn Mutate(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Alias: &str,
        Path: &str,
        Expected: u64,
        Content: Option<&str>,
    ) -> Result<MemoryDocument> {
        Memory::ValidatePath(Path)?;
        let (Schema, Arguments) = match Content {
            Some(Text) => (
                "MemoryWriteInput",
                json!({"Memory":Alias,"Path":Path,"ExpectedRevision":Expected,"Content":Text}),
            ),
            None => (
                "MemoryForgetInput",
                json!({"Memory":Alias,"Path":Path,"ExpectedRevision":Expected}),
            ),
        };
        ValidateDocument(Schema, &Arguments).map_err(Memory::Invalid)?;
        // The two mutations take different arguments, so equal arguments also
        // bind the kind of mutation to the durable call.
        if Call.Arguments != Arguments {
            return Err(Memory::Invalid("Mutation differs from durable tool call"));
        }
        let Supplied = Memory::Space(&Context.Snapshot, &Context.WorkspaceId, Alias, true)?;
        MemoryStore::Validate(self, Supplied)?;
        let Hash = Digest(
            Encode(&json!({"Call":Call,"Space":Supplied,"SessionId":Context.SessionId} ))?
                .as_bytes(),
        );
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        if let Some(Row) =
            sqlx::query("SELECT RequestHash,Body FROM MemoryReceipts WHERE RunId=? AND CallId=?")
                .bind(&Context.RunId)
                .bind(&Call.Id)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?
        {
            if Row.get::<String, _>("RequestHash") != Hash {
                return Err(Fault::New(
                    "Memory.ReceiptConflict",
                    "Operation key was used with different arguments",
                ));
            }
            return Decode(Row.get("Body"));
        }
        let Row = sqlx::query("SELECT r.State,r.Snapshot,s.WorkspaceId,s.State AS SessionState,s.Anonymous,EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=r.Id) AS Cancelled FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.Id=? AND r.SessionId=?").bind(&Context.RunId).bind(&Context.SessionId).fetch_optional(&mut **Transaction).await.map_err(Database)?.ok_or_else(|| Memory::Invalid("Mutation does not own Run"))?;
        if Context.Control.Cancel.is_cancelled()
            || Row.get::<i64, _>("Cancelled") != 0
            || Row.get::<String, _>("SessionState") != "Active"
        {
            return Err(Fault::Cancelled());
        }
        if Row.get::<bool, _>("Anonymous") {
            return Err(crate::SessionRemoval::AnonymousRefusal());
        }
        if Row.get::<String, _>("State") != "Running"
            || Row.get::<String, _>("WorkspaceId") != Context.WorkspaceId
        {
            return Err(Memory::Invalid(
                "Mutation does not own active workspace Run",
            ));
        }
        let Snapshot: SessionSnapshot = Decode(Row.get("Snapshot"))?;
        let Space = Memory::Space(&Snapshot, &Context.WorkspaceId, Alias, true)?;
        if Space != Supplied
            || !Snapshot
                .Recipe
                .Permissions
                .AllowedTools
                .contains(&Call.Name)
        {
            return Err(Fault::New(
                "Memory.Permission",
                "Mutation differs from pinned authorization",
            ));
        }
        let Intent: Option<String> = sqlx::query_scalar(
            "SELECT Intent FROM Calls WHERE RunId=? AND CallId=? AND Effect='Idempotent'",
        )
        .bind(&Context.RunId)
        .bind(&Call.Id)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?;
        if Intent
            .as_deref()
            .map(Decode::<ToolCall>)
            .transpose()?
            .as_ref()
            != Some(Call)
        {
            return Err(Memory::Invalid(
                "Mutation requires matching durable tool intent",
            ));
        }
        let Prior: Option<String> =
            sqlx::query_scalar("SELECT Body FROM MemoryDocuments WHERE Namespace=? AND Path=?")
                .bind(&Space.Namespace)
                .bind(Path)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?;
        let Prior: Option<MemoryDocument> = Prior.as_deref().map(Decode).transpose()?;
        let Revision = Prior.as_ref().map_or(0, |Document| Document.Revision);
        if Expected != Revision {
            return Err(Fault::New(
                "Memory.RevisionConflict",
                "Document changed; read its current revision before editing",
            )
            .Param("CurrentRevision", Revision));
        }
        // A forget carries no content: its tombstone stores empty text.
        let Text = Content.unwrap_or("");
        if Text.len() as u64 > Space.MaxDocumentBytes {
            return Err(Fault::New("Memory.Quota", "Document exceeds byte limit"));
        }
        let (Count, Bytes): (i64, i64) = sqlx::query_as(
            "SELECT COUNT(*),COALESCE(SUM(Bytes),0) FROM MemoryDocuments WHERE Namespace=?",
        )
        .bind(&Space.Namespace)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
        let Total = Bytes as u64
            - Prior
                .as_ref()
                .map_or(0, |Document| Document.Content.len() as u64)
            + Text.len() as u64;
        if Content.is_some()
            && (Total > Space.MaxTotalBytes
                || Count as u64 + u64::from(Prior.is_none()) > Space.MaxDocuments)
        {
            return Err(Fault::New(
                "Memory.Quota",
                "Space exceeds total byte or tracked document limit",
            ));
        }
        let Now: String = sqlx::query_scalar("SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')")
            .fetch_one(&mut **Transaction)
            .await
            .map_err(Database)?;
        let Doc = MemoryDocument {
            Path: Path.into(),
            Revision: Revision + 1,
            Content: Text.into(),
            Sha256: Digest(Text.as_bytes()),
            Deleted: Content.is_none(),
            UpdatedAt: Now,
            Source: MemoryProvenance {
                SessionId: Context.SessionId.clone(),
                RunId: Context.RunId.clone(),
                CallId: Call.Id.clone(),
            },
        };
        ValidateDocument("MemoryDocument", &json!(Doc)).map_err(Memory::Invalid)?;
        sqlx::query("INSERT INTO MemoryDocuments(Namespace,Path,Revision,Bytes,Body) VALUES(?,?,?,?,?) ON CONFLICT(Namespace,Path) DO UPDATE SET Revision=excluded.Revision,Bytes=excluded.Bytes,Body=excluded.Body").bind(&Space.Namespace).bind(Path).bind(Doc.Revision as i64).bind(Text.len() as i64).bind(Encode(&Doc)?).execute(&mut **Transaction).await.map_err(Database)?;
        sqlx::query("INSERT INTO MemoryReceipts(RunId,CallId,RequestHash,Body) VALUES(?,?,?,?)")
            .bind(&Context.RunId)
            .bind(&Call.Id)
            .bind(&Hash)
            .bind(Encode(&Doc)?)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        if Context.Control.Cancel.is_cancelled() {
            return Err(Fault::Cancelled());
        }
        Transaction.Commit().await.map_err(Database)?;
        Ok(Doc)
    }
}
impl StoreJournal {
    pub(crate) async fn FreezeMemoryContext(
        &self,
        Context: &MemoryContext,
    ) -> Result<MemoryContext> {
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        let Row = sqlx::query("SELECT r.State,r.Snapshot,s.State AS SessionState,EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=r.Id) AS Cancelled FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.Id=? AND r.SessionId=?").bind(&self.RunId).bind(&self.SessionId).fetch_one(&mut **Transaction).await.map_err(Database)?;
        let mut Snapshot: SessionSnapshot = Decode(Row.get("Snapshot"))?;
        Memory::ValidateContext(Context, &Snapshot, &self.SessionId, &self.RunId)?;
        if let Some(Frozen) = Snapshot.MemoryContext {
            return Ok(Frozen);
        }
        if Row.get::<i64, _>("Cancelled") != 0 {
            return Err(Fault::Cancelled());
        }
        if matches!(Row.get::<&str, _>("SessionState"), "Paused" | "Pausing") {
            return Err(Fault::New(
                "Memory.Paused",
                "Session paused before recall commit",
            ));
        }
        if Row.get::<String, _>("State") != "Running"
            || Row.get::<String, _>("SessionState") != "Active"
        {
            return Err(Fault::New("Memory.State", "Recall does not own active Run"));
        }
        Snapshot.MemoryContext = Some(Context.clone());
        sqlx::query("UPDATE Runs SET Snapshot=? WHERE Id=?")
            .bind(Encode(&Snapshot)?)
            .bind(&self.RunId)
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        EventTransaction(
            &mut Transaction,
            &self.SessionId,
            Some(&self.RunId),
            None,
            "Extension.Memory.Loaded",
            json!(Context),
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Context.clone())
    }
}
