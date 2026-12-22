use super::*;

async fn Watermark(
    Transaction: &mut Transaction<'_, Sqlite>,
    Archive: &MemoryArchiveDefinition,
) -> Result<u64> {
    let Value: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(Sequence),0) FROM MemorySourceChanges WHERE Authority=? AND SpaceId=?",
    )
    .bind(&Archive.Identity.Authority)
    .bind(&Archive.Identity.SpaceId)
    .fetch_one(&mut **Transaction)
    .await
    .map_err(Database)?;
    Ok(Value as u64)
}

impl Store {
    pub async fn MemorySourceList(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        Page: &MemorySourceListRequest,
    ) -> Result<MemorySourceList> {
        ValidateDocument("MemorySourceListRequest", &json!(Page))
            .map_err(ArmillaryServerPorts::MemoryArchiveAccess::Invalid)?;
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        MemoryArchive::AuthorizeCurrent(&mut Transaction, Archive, Workspace).await?;
        // Newest source first: a head's rowid grows with its first write. The page
        // cursor stays the last SourceId, and its rowid continues the order.
        let Rows: Vec<String> = sqlx::query_scalar("SELECT v.Body FROM MemorySourceHeads h JOIN MemorySourceVersions v USING(Authority,SpaceId,SourceId,Revision) WHERE h.Authority=?1 AND h.SpaceId=?2 AND (?3 IS NULL OR h.rowid<(SELECT a.rowid FROM MemorySourceHeads a WHERE a.Authority=?1 AND a.SpaceId=?2 AND a.SourceId=?3)) ORDER BY h.rowid DESC LIMIT ?4")
            .bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId)
            .bind(Page.AfterId.as_deref()).bind((Page.Limit+1) as i64)
            .fetch_all(&mut *Transaction).await.map_err(Database)?;
        let mut Items: Vec<MemorySourceVersion> =
            Rows.iter().map(|Row| Decode(Row)).collect::<Result<_>>()?;
        let More = Items.len() > Page.Limit as usize;
        Items.truncate(Page.Limit as usize);
        for Item in &mut Items {
            // The first collection is the version's own provenance; the rest follow it.
            let Own = Encode(&Item.Provenance)?;
            let Later: Vec<String> = sqlx::query_scalar("SELECT Provenance FROM MemorySourceProvenances WHERE Authority=? AND SpaceId=? AND SourceId=? AND Provenance<>? ORDER BY Sequence LIMIT 100")
                .bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).bind(&Item.Source.SourceId).bind(Own)
                .fetch_all(&mut *Transaction).await.map_err(Database)?;
            if !Later.is_empty() {
                Item.LaterProvenances = Some(
                    Later
                        .iter()
                        .map(|Value| Decode(Value))
                        .collect::<Result<_>>()?,
                );
            }
        }
        let Ids: Vec<String> = Items
            .iter()
            .map(|Item| Item.Source.SourceId.clone())
            .collect();
        let mut States =
            crate::MemoryEntries::States(&mut Transaction, &Archive.Identity, &Ids).await?;
        for Item in &mut Items {
            Item.Entry = States.remove(&Item.Source.SourceId);
        }
        let NextAfterId = if More {
            Items.last().map(|Value| Value.Source.SourceId.clone())
        } else {
            None
        };
        let SourceWatermark = Watermark(&mut Transaction, Archive).await?;
        Transaction.commit().await.map_err(Database)?;
        Ok(MemorySourceList {
            Space: Archive.Identity.clone(),
            Items,
            SourceWatermark,
            NextAfterId,
        })
    }

    /// One transaction keeps counts, publication and current ACL consistent.
    /// Public views deliberately exclude resolved credentials and engine paths.
    /// Configuration digests are those of the engine that holds the indexes.
    pub async fn MemoryGenerationViews(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        Selected: Option<&str>,
        Engine: &ArmillaryServerPorts::MemoryIndexContracts::EngineIdentity,
    ) -> Result<MemoryGenerationList> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        MemoryArchive::AuthorizeCurrent(&mut Transaction, Archive, Workspace).await?;
        let Rows = sqlx::query("SELECT g.*,r.State AS RetirementState,r.ErrorCode AS RetirementError,
            (SELECT COUNT(*) FROM MemoryGenerationSources s WHERE s.GenerationId=g.Id) AS Sources,
            (SELECT COUNT(*) FROM MemoryGenerationSources s WHERE s.GenerationId=g.Id AND s.Prepared=1) AS Prepared,
            (SELECT COUNT(*) FROM MemoryGenerationChunks c WHERE c.GenerationId=g.Id AND c.RowDigest IS NOT NULL) AS Chunks,
            (SELECT COUNT(*) FROM MemoryGenerationChunks c WHERE c.GenerationId=g.Id AND c.RowDigest IS NOT NULL AND c.Written=1) AS Written
            FROM MemoryGenerations g LEFT JOIN MemoryIndexRetirements r ON r.GenerationId=g.Id
            WHERE g.Authority=? AND g.SpaceId=? AND (? IS NULL OR g.Id=?) ORDER BY g.rowid DESC LIMIT ?")
            .bind(&Archive.Identity.Authority).bind(&Archive.Identity.SpaceId).bind(Selected).bind(Selected)
            .bind(crate::Limits::HistoryPage as i64 + 1).fetch_all(&mut *Transaction).await.map_err(Database)?;
        let Truncated = Rows.len() > crate::Limits::HistoryPage;
        let mut Items = Vec::new();
        for Row in Rows.into_iter().take(crate::Limits::HistoryPage) {
            let Build = MemoryGeneration::View(&Row)?;
            let Retirement: Option<String> = Row.get("RetirementState");
            let State = match Retirement.as_deref() {
                Some("Removed") => "Retired",
                Some("Failed") => "Failed",
                Some(_) => "Retiring",
                None => &Build.State,
            };
            let State = serde_json::from_value(json!(State))
                .map_err(ArmillaryServerPorts::MemoryArchiveAccess::Invalid)?;
            let ErrorCode = if Retirement.is_some() {
                Row.get("RetirementError")
            } else {
                Build.ErrorCode
            };
            Items.push(MemoryGenerationView {
                Id: Build.Target.Generation,
                Space: Build.Target.Space,
                ConfigurationDigest: Build.Target.Spec.Fingerprint(Engine),
                State,
                Watermark: Build.Watermark,
                SourceCount: Row.get::<i64, _>("Sources") as u64,
                PreparedSources: Row.get::<i64, _>("Prepared") as u64,
                ChunkCount: Row.get::<i64, _>("Chunks") as u64,
                WrittenChunks: Row.get::<i64, _>("Written") as u64,
                Attempt: Build.Attempt,
                LeaseEpoch: Build.LeaseEpoch,
                ErrorCode,
                Embedding: Build
                    .Target
                    .Spec
                    .Embedding
                    .map(|Embedding| MemoryEmbeddingVersion {
                        Binding: Embedding.Binding,
                        Dimensions: Embedding.Dimensions as u64,
                    }),
            });
        }
        let PublishedId: Option<String> = sqlx::query_scalar(
            "SELECT Published FROM MemoryIndexSpaces WHERE Authority=? AND SpaceId=?",
        )
        .bind(&Archive.Identity.Authority)
        .bind(&Archive.Identity.SpaceId)
        .fetch_optional(&mut *Transaction)
        .await
        .map_err(Database)?
        .flatten();
        let SourceWatermark = Watermark(&mut Transaction, Archive).await?;
        Transaction.commit().await.map_err(Database)?;
        Ok(MemoryGenerationList {
            Items,
            PublishedId,
            SourceWatermark,
            Truncated: Some(Truncated),
        })
    }
}
