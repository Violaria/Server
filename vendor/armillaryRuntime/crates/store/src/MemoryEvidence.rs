use super::*;
use ArmillaryCore::{
    MemoryArchiveAccess::verifyDocument,
    MemoryIndexContracts::{IndexRow, invalid},
    MemoryQuery::*,
};

#[derive(serde::Deserialize)]
struct ChunkMetadata {
    chunk: MemoryChunkRef,
}

/// Query evidence uses the current head. Historical archive reads have separate
/// semantics; correction cannot leave obsolete facts eligible for injection.
async fn active(
    transaction: &mut Transaction<'_, Sqlite>,
    source: &MemorySourceRef,
) -> Result<bool> {
    if !crate::MemoryFederation::sourceUsable(transaction, source).await? {
        return Ok(false);
    }
    let body:Option<String>=sqlx::query_scalar("SELECT v.Body FROM MemorySourceHeads h JOIN MemorySourceVersions v USING(Authority,SpaceId,SourceId,Revision) WHERE h.Authority=? AND h.SpaceId=? AND h.SourceId=? AND h.Deleted=0 AND h.Revision=? AND h.Epoch=?")
        .bind(&source.space.authority).bind(&source.space.spaceId).bind(&source.sourceId).bind(source.revision as i64).bind(source.epoch as i64)
        .fetch_optional(&mut **transaction).await.map_err(database)?;
    let Some(body) = body else {
        return Ok(false);
    };
    Ok(decode::<MemorySourceVersion>(&body)?.source == *source)
}
pub(super) async fn redactReceipt(
    transaction: &mut Transaction<'_, Sqlite>,
    receipt: &mut Option<MemoryQueryReceipt>,
) -> Result<()> {
    if let Some(receipt) = receipt {
        let mut matches = Vec::new();
        for matched in std::mem::take(&mut receipt.matches) {
            if active(transaction, &matched.citation.source).await? {
                matches.push(matched);
            }
        }
        receipt.matches = matches;
    }
    Ok(())
}
pub(super) async fn candidateRow(
    transaction: &mut Transaction<'_, Sqlite>,
    work: &QueryWork,
    chunk: &MemoryChunkRef,
) -> Result<Option<IndexRow>> {
    if chunk.source.space != work.archive.identity {
        return Err(invalid("Candidate crossed archive authority"));
    }
    let body: Option<String> = sqlx::query_scalar(
        "SELECT Body FROM MemoryIndexChunks WHERE Lineage=? AND Id=? AND RowDigest IS NOT NULL",
    )
    .bind(work.generation.target.lineage())
    .bind(&chunk.id)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?;
    let Some(body) = body else {
        return Err(invalid("Candidate has no frozen generation row"));
    };
    let row: IndexRow = decode(&body)?;
    if row.chunk != *chunk {
        return Err(invalid(
            "Candidate differs from authoritative chunk reference",
        ));
    }
    let filter = candidateFilter(&work.request);
    if (!filter.sourceIds.is_empty() && !filter.sourceIds.contains(&chunk.source.sourceId))
        || filter.kind.as_ref().is_some_and(|kind| *kind != row.kind)
        || filter
            .actor
            .as_ref()
            .is_some_and(|actor| *actor != row.actor)
    {
        return Err(invalid(
            "Index returned a candidate outside the requested filter",
        ));
    }
    if !active(transaction, &chunk.source).await? {
        return Ok(None);
    }
    Ok(Some(row))
}
pub(super) async fn readCitation(
    transaction: &mut Transaction<'_, Sqlite>,
    archive: &MemoryArchiveDefinition,
    citation: &MemorySourceCitation,
    maxBytes: u64,
) -> Result<Option<MemoryEvidenceSnippet>> {
    ValidateDocument("MemorySourceCitation", &json!(citation)).map_err(invalid)?;
    if citation.source.space != archive.identity {
        return Err(Fault::new(
            "memory.workspace",
            "Citation belongs to another archive",
        ));
    }
    let bytes = citation
        .range
        .end
        .checked_sub(citation.range.start)
        .filter(|length| *length > 0 && *length <= maxBytes)
        .ok_or_else(|| {
            Fault::new(
                "memory.evidenceBudget",
                "Citation exceeds evidence byte budget",
            )
        })?;
    if maxBytes > ArmillaryCore::Limits::MEMORY_CITATION_BYTES {
        return Err(invalid(format!(
            "Citation budget exceeds {}",
            ArmillaryCore::Limits::byteSize(ArmillaryCore::Limits::MEMORY_CITATION_BYTES as usize)
        )));
    }
    if !active(transaction, &citation.source).await? {
        return Ok(None);
    }
    let row=sqlx::query("SELECT Body,Content FROM MemorySourceVersions WHERE Authority=? AND SpaceId=? AND SourceId=? AND Revision=? AND Content IS NOT NULL")
        .bind(&citation.source.space.authority).bind(&citation.source.space.spaceId).bind(&citation.source.sourceId).bind(citation.source.revision as i64).fetch_one(&mut **transaction).await.map_err(database)?;
    let document = MemorySourceDocument {
        version: decode(row.get("Body"))?,
        content: row.get("Content"),
    };
    verifyDocument(&document)?;
    if document.version.source != citation.source {
        return Err(invalid("Citation digest does not match original"));
    }
    let text = document
        .content
        .get(citation.range.start as usize..citation.range.end as usize)
        .filter(|start| start.len() == bytes as usize)
        .ok_or_else(|| invalid("Citation is not an original UTF-8 byte range"))?;
    let mut headingPath = None;
    if let Some(id) = &citation.chunkId {
        // Identity includes source and chunker, so duplicates across generations
        // have the same reference. Parent rows contain references directly.
        let row = sqlx::query("SELECT Body,RowDigest FROM MemoryIndexChunks WHERE Id=? LIMIT 1")
            .bind(id)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
            .ok_or_else(|| invalid("Citation names an unknown chunk"))?;
        let chunk: MemoryChunkRef = if row.get::<Option<String>, _>("RowDigest").is_some() {
            decode::<ChunkMetadata>(row.get("Body"))?.chunk
        } else {
            decode(row.get("Body"))?
        };
        if chunk.source != citation.source || chunk.range != citation.range {
            return Err(invalid("Citation range differs from its chunk identity"));
        }
        headingPath = Some(chunk.headingPath);
    }
    Ok(Some(MemoryEvidenceSnippet {
        citation: citation.clone(),
        content: text.into(),
        expansion: "child".into(),
        actor: document.version.actor,
        kind: document.version.provenance.kind,
        headingPath,
    }))
}
async fn expansionRefs(
    transaction: &mut Transaction<'_, Sqlite>,
    work: &QueryWork,
    child: &MemoryChunkRef,
) -> Result<(Option<MemoryChunkRef>, Vec<MemoryChunkRef>)> {
    let mut parent = None;
    if work.request.plan.expandParent
        && let Some(id) = &child.parentId
    {
        let body: Option<String> = sqlx::query_scalar(
            "SELECT Body FROM MemoryIndexChunks WHERE Lineage=? AND Id=? AND RowDigest IS NULL",
        )
        .bind(work.generation.target.lineage())
        .bind(id)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(database)?;
        if let Some(body) = body {
            let parentChunk: MemoryChunkRef = decode(&body)?;
            if parentChunk.source != child.source
                || parentChunk.groupId != child.groupId
                || parentChunk.range.start > child.range.start
                || parentChunk.range.end < child.range.end
            {
                return Err(invalid("Parent does not contain its original child group"));
            }
            parent = Some(parentChunk);
        }
    }
    let mut neighbors = Vec::new();
    if work.request.plan.neighborChunks > 0 {
        for (comparison, order) in [("<", "DESC"), (">", "ASC")] {
            // Both SQL fragments are fixed constants above, never caller input.
            let sql = format!(
                "SELECT Body FROM MemoryIndexChunks WHERE Lineage=? AND Source=? AND RowDigest IS NOT NULL AND json_extract(Body,'$.chunk.range.start') {comparison} ? ORDER BY json_extract(Body,'$.chunk.range.start') {order},Id LIMIT ?"
            );
            let bodies: Vec<String> = sqlx::query_scalar(&sql)
                .bind(work.generation.target.lineage())
                .bind(encode(&child.source)?)
                .bind(child.range.start as i64)
                .bind(work.request.plan.neighborChunks as i64)
                .fetch_all(&mut **transaction)
                .await
                .map_err(database)?;
            for body in bodies {
                let row: ChunkMetadata = decode(&body)?;
                if row.chunk.source == child.source && row.chunk.groupId == child.groupId {
                    neighbors.push(row.chunk);
                }
            }
        }
        neighbors.sort_by(|left, right| {
            left.range
                .start
                .cmp(&right.range.start)
                .then_with(|| left.id.cmp(&right.id))
        });
    }
    Ok((parent, neighbors))
}
impl Store {
    pub async fn readMemoryCitation(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
        input: &MemoryCitationRead,
    ) -> Result<Option<MemoryEvidenceSnippet>> {
        ValidateDocument("MemoryCitationRead", &json!(input)).map_err(invalid)?;
        let mut transaction = self.pool.begin().await.map_err(database)?;
        MemoryArchive::authorizeCurrent(&mut transaction, archive, workspace).await?;
        readCitation(&mut transaction, archive, &input.citation, input.maxBytes).await
    }
    pub async fn memoryQueryPage(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
        page: &MemoryQueryPageRequest,
    ) -> Result<MemoryQueryPage> {
        ValidateDocument("MemoryQueryPageRequest", &json!(page)).map_err(invalid)?;
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let work =
            MemoryQuery::authorizedQuery(&mut transaction, archive, workspace, &page.queryId)
                .await?;
        if work.view.state != MemoryQueryState::Ready {
            return Err(Fault::new(
                "memory.queryNotReady",
                "Query has no completed result snapshot",
            ));
        }
        let frozen = work
            .view
            .receipt
            .as_ref()
            .ok_or_else(|| invalid("Ready query has no receipt"))?;
        if page.offset > frozen.matches.len() as u64 {
            return Err(invalid("Page offset exceeds frozen result count"));
        }
        let end = (page.offset + page.limit).min(frozen.matches.len() as u64) as usize;
        let mut position = page.offset as usize;
        let mut items: Vec<MemoryEvidenceSnippet> = Vec::new();
        let mut withheld = 0;
        let mut remaining = work.request.plan.maxEvidenceBytes;
        while position < end {
            let hit = &frozen.matches[position];
            if !active(&mut transaction, &hit.citation.source).await? {
                withheld += 1;
                position += 1;
                continue;
            }
            if items.iter().any(|item| {
                item.citation.source == hit.citation.source
                    && item.citation.range.start <= hit.citation.range.start
                    && item.citation.range.end >= hit.citation.range.end
            }) {
                position += 1;
                continue;
            }
            let body:String=sqlx::query_scalar("SELECT Body FROM MemoryIndexChunks WHERE Lineage=? AND Id=? AND RowDigest IS NOT NULL")
                .bind(work.generation.target.lineage()).bind(&hit.citation.chunkId).fetch_one(&mut *transaction).await.map_err(database)?;
            let row: ChunkMetadata = decode(&body)?;
            if citation(&row.chunk) != hit.citation {
                return Err(invalid(
                    "Frozen result no longer matches generation evidence",
                ));
            }
            let (parent, neighbors) = expansionRefs(&mut transaction, &work, &row.chunk).await?;
            let selected = parent
                .as_ref()
                .filter(|parent| parent.range.end - parent.range.start <= remaining)
                // The parent replaces its chunk only when it fits the remaining budget.
                .unwrap_or(&row.chunk);
            if selected.range.end - selected.range.start > remaining {
                if items.is_empty() && withheld == 0 {
                    return Err(Fault::new(
                        "memory.evidenceBudget",
                        "Evidence budget cannot hold the next child; use a bounded citation read or a new query plan",
                    ));
                }
                break;
            }
            if let Some(mut snippet) =
                readCitation(&mut transaction, archive, &citation(selected), remaining).await?
            {
                if selected.id != row.chunk.id {
                    snippet.expansion = "parent".into();
                }
                remaining -= snippet.content.len() as u64;
                items.push(snippet);
            } else {
                withheld += 1;
            }
            for neighbor in neighbors {
                if neighbor.range.end - neighbor.range.start > remaining
                    || items.iter().any(|item| {
                        item.citation.source == neighbor.source
                            && item.citation.range.start <= neighbor.range.start
                            && item.citation.range.end >= neighbor.range.end
                    })
                {
                    continue;
                }
                if let Some(mut snippet) =
                    readCitation(&mut transaction, archive, &citation(&neighbor), remaining).await?
                {
                    snippet.expansion = "neighbor".into();
                    remaining -= snippet.content.len() as u64;
                    items.push(snippet);
                }
            }
            position += 1;
        }
        let mut receipt = work.view.receipt.clone();
        redactReceipt(&mut transaction, &mut receipt).await?;
        Ok(MemoryQueryPage {
            receipt: receipt.expect("ready receipt"),
            items,
            nextOffset: (position < frozen.matches.len()).then_some(position as u64),
            withheld,
        })
    }
}
