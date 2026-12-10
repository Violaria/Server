use super::*;

async fn watermark(
    transaction: &mut Transaction<'_, Sqlite>,
    archive: &MemoryArchiveDefinition,
) -> Result<u64> {
    let value: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(sequence),0) FROM memorySourceChanges WHERE authority=? AND spaceId=?",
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
        validate("MemorySourceListRequest", &json!(page))
            .map_err(armillaryCore::memoryArchive::invalid)?;
        let mut transaction = self.pool.begin().await.map_err(database)?;
        memoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await?;
        let rows: Vec<String> = sqlx::query_scalar("SELECT v.body FROM memorySourceHeads h JOIN memorySourceVersions v USING(authority,spaceId,sourceId,revision) WHERE h.authority=? AND h.spaceId=? AND h.sourceId>? ORDER BY h.sourceId LIMIT ?")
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
        engine: &armillaryCore::memoryIndex::EngineIdentity,
    ) -> Result<MemoryGenerationList> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        memoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await?;
        let rows = sqlx::query("SELECT g.*,r.state AS retirementState,r.errorCode AS retirementError,
            (SELECT COUNT(*) FROM memoryGenerationSources s WHERE s.generationId=g.id) AS sources,
            (SELECT COUNT(*) FROM memoryGenerationSources s WHERE s.generationId=g.id AND s.prepared=1) AS prepared,
            (SELECT COUNT(*) FROM memoryGenerationChunks c WHERE c.generationId=g.id AND c.rowDigest IS NOT NULL) AS chunks,
            (SELECT COUNT(*) FROM memoryGenerationChunks c WHERE c.generationId=g.id AND c.rowDigest IS NOT NULL AND c.written=1) AS written
            FROM memoryGenerations g LEFT JOIN memoryIndexRetirements r ON r.generationId=g.id
            WHERE g.authority=? AND g.spaceId=? AND (? IS NULL OR g.id=?) ORDER BY g.rowid DESC LIMIT ?")
            .bind(&archive.identity.authority).bind(&archive.identity.spaceId).bind(selected).bind(selected)
            .bind(crate::limits::HISTORY_PAGE as i64 + 1).fetch_all(&mut *transaction).await.map_err(database)?;
        let truncated = rows.len() > crate::limits::HISTORY_PAGE;
        let mut items = Vec::new();
        for row in rows.into_iter().take(crate::limits::HISTORY_PAGE) {
            let build = memoryGeneration::view(&row)?;
            let retirement: Option<String> = row.get("retirementState");
            let state = match retirement.as_deref() {
                Some("removed") => "retired",
                Some("failed") => "failed",
                Some(_) => "retiring",
                None => &build.state,
            };
            let state = serde_json::from_value(json!(state))
                .map_err(armillaryCore::memoryArchive::invalid)?;
            let errorCode = if retirement.is_some() {
                row.get("retirementError")
            } else {
                build.errorCode
            };
            items.push(MemoryGenerationView {
                id: build.target.generation,
                space: build.target.space,
                configurationDigest: build.target.spec.fingerprint(engine),
                state,
                watermark: build.watermark,
                sourceCount: row.get::<i64, _>("sources") as u64,
                preparedSources: row.get::<i64, _>("prepared") as u64,
                chunkCount: row.get::<i64, _>("chunks") as u64,
                writtenChunks: row.get::<i64, _>("written") as u64,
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
            "SELECT published FROM memoryIndexSpaces WHERE authority=? AND spaceId=?",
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
