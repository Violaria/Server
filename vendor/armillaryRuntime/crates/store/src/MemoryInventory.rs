use super::*;

async fn watermark(
    transaction: &mut Transaction<'_, Sqlite>,
    archive: &MemoryArchiveDefinition,
) -> Result<u64> {
    let value: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(Sequence),0) FROM MemorySourceChanges WHERE Authority=? AND SpaceId=?",
    )
    .bind(&archive.identity.authority)
    .bind(&archive.identity.spaceId)
    .fetch_one(&mut **transaction)
    .await
    .map_err(database)?;
    Ok(value as u64)
}

impl Store {
    pub async fn memorySourceList(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
        page: &MemorySourceListRequest,
    ) -> Result<MemorySourceList> {
        ValidateDocument("MemorySourceListRequest", &json!(page))
            .map_err(ArmillaryCore::MemoryArchiveAccess::invalid)?;
        let mut transaction = self.pool.begin().await.map_err(database)?;
        MemoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await?;
        let rows: Vec<String> = sqlx::query_scalar("SELECT v.Body FROM MemorySourceHeads h JOIN MemorySourceVersions v USING(Authority,SpaceId,SourceId,Revision) WHERE h.Authority=? AND h.SpaceId=? AND h.SourceId>? ORDER BY h.SourceId LIMIT ?")
            .bind(&archive.identity.authority).bind(&archive.identity.spaceId)
            .bind(afterIdentifier(page.afterId.as_deref())).bind((page.limit+1) as i64)
            .fetch_all(&mut *transaction).await.map_err(database)?;
        let mut items: Vec<MemorySourceVersion> =
            rows.iter().map(|row| decode(row)).collect::<Result<_>>()?;
        let more = items.len() > page.limit as usize;
        items.truncate(page.limit as usize);
        let nextAfterId = if more {
            items.last().map(|value| value.source.sourceId.clone())
        } else {
            None
        };
        let sourceWatermark = watermark(&mut transaction, archive).await?;
        transaction.commit().await.map_err(database)?;
        Ok(MemorySourceList {
            space: archive.identity.clone(),
            items,
            sourceWatermark,
            nextAfterId,
        })
    }

    /// One transaction keeps counts, publication and current ACL consistent.
    /// Public views deliberately exclude resolved credentials and engine paths.
    /// Configuration digests are those of the engine that holds the indexes.
    pub async fn memoryGenerationViews(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
        selected: Option<&str>,
        engine: &ArmillaryCore::MemoryIndexContracts::EngineIdentity,
    ) -> Result<MemoryGenerationList> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        MemoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await?;
        let rows = sqlx::query("SELECT g.*,r.State AS RetirementState,r.ErrorCode AS RetirementError,
            (SELECT COUNT(*) FROM MemoryGenerationSources s WHERE s.GenerationId=g.Id) AS Sources,
            (SELECT COUNT(*) FROM MemoryGenerationSources s WHERE s.GenerationId=g.Id AND s.Prepared=1) AS Prepared,
            (SELECT COUNT(*) FROM MemoryGenerationChunks c WHERE c.GenerationId=g.Id AND c.RowDigest IS NOT NULL) AS Chunks,
            (SELECT COUNT(*) FROM MemoryGenerationChunks c WHERE c.GenerationId=g.Id AND c.RowDigest IS NOT NULL AND c.Written=1) AS Written
            FROM MemoryGenerations g LEFT JOIN MemoryIndexRetirements r ON r.GenerationId=g.Id
            WHERE g.Authority=? AND g.SpaceId=? AND (? IS NULL OR g.Id=?) ORDER BY g.rowid DESC LIMIT ?")
            .bind(&archive.identity.authority).bind(&archive.identity.spaceId).bind(selected).bind(selected)
            .bind(crate::Limits::HISTORY_PAGE as i64 + 1).fetch_all(&mut *transaction).await.map_err(database)?;
        let truncated = rows.len() > crate::Limits::HISTORY_PAGE;
        let mut items = Vec::new();
        for row in rows.into_iter().take(crate::Limits::HISTORY_PAGE) {
            let build = MemoryGeneration::view(&row)?;
            let retirement: Option<String> = row.get("RetirementState");
            let state = match retirement.as_deref() {
                Some("removed") => "retired",
                Some("failed") => "failed",
                Some(_) => "retiring",
                None => &build.state,
            };
            let state = serde_json::from_value(json!(state))
                .map_err(ArmillaryCore::MemoryArchiveAccess::invalid)?;
            let errorCode = if retirement.is_some() {
                row.get("RetirementError")
            } else {
                build.errorCode
            };
            items.push(MemoryGenerationView {
                id: build.target.generation,
                space: build.target.space,
                configurationDigest: build.target.spec.fingerprint(engine),
                state,
                watermark: build.watermark,
                sourceCount: row.get::<i64, _>("Sources") as u64,
                preparedSources: row.get::<i64, _>("Prepared") as u64,
                chunkCount: row.get::<i64, _>("Chunks") as u64,
                writtenChunks: row.get::<i64, _>("Written") as u64,
                attempt: build.attempt,
                leaseEpoch: build.leaseEpoch,
                errorCode,
                embedding: build.target.spec.embedding.map(|embedding| {
                    MemoryEmbeddingConfiguration {
                        binding: embedding.binding,
                        dimensions: embedding.dimensions as u64,
                    }
                }),
            });
        }
        let publishedId: Option<String> = sqlx::query_scalar(
            "SELECT Published FROM MemoryIndexSpaces WHERE Authority=? AND SpaceId=?",
        )
        .bind(&archive.identity.authority)
        .bind(&archive.identity.spaceId)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(database)?
        .flatten();
        let sourceWatermark = watermark(&mut transaction, archive).await?;
        transaction.commit().await.map_err(database)?;
        Ok(MemoryGenerationList {
            items,
            publishedId,
            sourceWatermark,
            truncated: Some(truncated),
        })
    }
}
