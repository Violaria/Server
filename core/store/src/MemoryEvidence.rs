use super::*;
use ArmillaryServerPorts::{
    MemoryArchiveAccess::VerifyDocument,
    MemoryIndexContracts::{IndexRow, Invalid},
    MemoryQuery::*,
};

#[derive(serde::Deserialize)]
struct ChunkMetadata {
    Chunk: MemoryChunkRef,
}

/// Query evidence uses the current head. Historical archive reads have separate
/// semantics; correction cannot leave obsolete facts eligible for injection.
async fn Active(
    Transaction: &mut Transaction<'_, Sqlite>,
    Source: &MemorySourceRef,
) -> Result<bool> {
    if !crate::MemoryFederation::SourceUsable(Transaction, Source).await? {
        return Ok(false);
    }
    let Body:Option<String>=sqlx::query_scalar("SELECT v.Body FROM MemorySourceHeads h JOIN MemorySourceVersions v USING(Authority,SpaceId,SourceId,Revision) WHERE h.Authority=? AND h.SpaceId=? AND h.SourceId=? AND h.Deleted=0 AND h.Revision=? AND h.Epoch=?")
        .bind(&Source.Space.Authority).bind(&Source.Space.SpaceId).bind(&Source.SourceId).bind(Source.Revision as i64).bind(Source.Epoch as i64)
        .fetch_optional(&mut **Transaction).await.map_err(Database)?;
    let Some(Body) = Body else {
        return Ok(false);
    };
    Ok(Decode::<MemorySourceVersion>(&Body)?.Source == *Source)
}
pub(super) async fn RedactReceipt(
    Transaction: &mut Transaction<'_, Sqlite>,
    Receipt: &mut Option<MemoryQueryReceipt>,
) -> Result<()> {
    if let Some(Receipt) = Receipt {
        let mut Matches = Vec::new();
        for Matched in std::mem::take(&mut Receipt.Matches) {
            if Active(Transaction, &Matched.Citation.Source).await? {
                Matches.push(Matched);
            }
        }
        Receipt.Matches = Matches;
    }
    Ok(())
}
pub(super) async fn CandidateRow(
    Transaction: &mut Transaction<'_, Sqlite>,
    Work: &QueryWork,
    Chunk: &MemoryChunkRef,
) -> Result<Option<IndexRow>> {
    if Chunk.Source.Space != Work.Archive.Identity {
        return Err(Invalid("Candidate crossed archive authority"));
    }
    let Body: Option<String> = sqlx::query_scalar(
        "SELECT Body FROM MemoryIndexChunks WHERE Lineage=? AND Id=? AND RowDigest IS NOT NULL",
    )
    .bind(Work.Generation.Target.Lineage())
    .bind(&Chunk.Id)
    .fetch_optional(&mut **Transaction)
    .await
    .map_err(Database)?;
    let Some(Body) = Body else {
        return Err(Invalid("Candidate has no frozen generation row"));
    };
    let Row: IndexRow = Decode(&Body)?;
    if Row.Chunk != *Chunk {
        return Err(Invalid(
            "Candidate differs from authoritative chunk reference",
        ));
    }
    let Filter = CandidateFilter(&Work.Request);
    if (!Filter.SourceIds.is_empty() && !Filter.SourceIds.contains(&Chunk.Source.SourceId))
        || Filter.Kind.as_ref().is_some_and(|Kind| *Kind != Row.Kind)
        || Filter
            .Actor
            .as_ref()
            .is_some_and(|Actor| *Actor != Row.Actor)
    {
        return Err(Invalid(
            "Index returned a candidate outside the requested filter",
        ));
    }
    if !Active(Transaction, &Chunk.Source).await? {
        return Ok(None);
    }
    Ok(Some(Row))
}
pub(super) async fn ReadCitation(
    Transaction: &mut Transaction<'_, Sqlite>,
    Archive: &MemoryArchiveDefinition,
    Citation: &MemorySourceCitation,
    MaxBytes: u64,
) -> Result<Option<MemoryEvidenceSnippet>> {
    ValidateDocument("MemorySourceCitation", &json!(Citation)).map_err(Invalid)?;
    if Citation.Source.Space != Archive.Identity {
        return Err(Fault::New(
            "Memory.Workspace",
            "Citation belongs to another archive",
        ));
    }
    let Bytes = Citation
        .Range
        .End
        .checked_sub(Citation.Range.Start)
        .filter(|Length| *Length > 0 && *Length <= MaxBytes)
        .ok_or_else(|| {
            Fault::New(
                "Memory.EvidenceBudget",
                "Citation exceeds evidence byte budget",
            )
        })?;
    if MaxBytes > ArmillaryServerPorts::Limits::MemoryCitationBytes {
        return Err(Invalid(format!(
            "Citation budget exceeds {}",
            ArmillaryServerPorts::Limits::ByteSize(
                ArmillaryServerPorts::Limits::MemoryCitationBytes as usize
            )
        )));
    }
    if !Active(Transaction, &Citation.Source).await? {
        return Ok(None);
    }
    let Row=sqlx::query("SELECT Body,Content FROM MemorySourceVersions WHERE Authority=? AND SpaceId=? AND SourceId=? AND Revision=? AND Content IS NOT NULL")
        .bind(&Citation.Source.Space.Authority).bind(&Citation.Source.Space.SpaceId).bind(&Citation.Source.SourceId).bind(Citation.Source.Revision as i64).fetch_one(&mut **Transaction).await.map_err(Database)?;
    let Document = MemorySourceDocument {
        Version: Decode(Row.get("Body"))?,
        Content: Row.get("Content"),
    };
    VerifyDocument(&Document)?;
    if Document.Version.Source != Citation.Source {
        return Err(Invalid("Citation digest does not match original"));
    }
    let Text = Document
        .Content
        .get(Citation.Range.Start as usize..Citation.Range.End as usize)
        .filter(|Start| Start.len() == Bytes as usize)
        .ok_or_else(|| Invalid("Citation is not an original UTF-8 byte range"))?;
    let mut HeadingPath = None;
    if let Some(Id) = &Citation.ChunkId {
        // Identity includes source and chunker, so duplicates across generations
        // have the same reference. Parent rows contain references directly.
        let Row = sqlx::query("SELECT Body,RowDigest FROM MemoryIndexChunks WHERE Id=? LIMIT 1")
            .bind(Id)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
            .ok_or_else(|| Invalid("Citation names an unknown chunk"))?;
        let Chunk: MemoryChunkRef = if Row.get::<Option<String>, _>("RowDigest").is_some() {
            Decode::<ChunkMetadata>(Row.get("Body"))?.Chunk
        } else {
            Decode(Row.get("Body"))?
        };
        if Chunk.Source != Citation.Source || Chunk.Range != Citation.Range {
            return Err(Invalid("Citation range differs from its chunk identity"));
        }
        HeadingPath = Some(Chunk.HeadingPath);
    }
    let Entry = crate::MemoryEntries::States(
        &mut **Transaction,
        &Citation.Source.Space,
        std::slice::from_ref(&Citation.Source.SourceId),
    )
    .await?
    .remove(&Citation.Source.SourceId);
    Ok(Some(MemoryEvidenceSnippet {
        Entry,
        Citation: Citation.clone(),
        Content: Text.into(),
        Expansion: "Child".into(),
        Actor: Document.Version.Actor,
        Agent: Document.Version.Provenance.Agent,
        Kind: Document.Version.Provenance.Kind,
        HeadingPath,
    }))
}
async fn ExpansionRefs(
    Transaction: &mut Transaction<'_, Sqlite>,
    Work: &QueryWork,
    Child: &MemoryChunkRef,
) -> Result<(Option<MemoryChunkRef>, Vec<MemoryChunkRef>)> {
    let mut Parent = None;
    if Work.Request.Plan.ExpandParent
        && let Some(Id) = &Child.ParentId
    {
        let Body: Option<String> = sqlx::query_scalar(
            "SELECT Body FROM MemoryIndexChunks WHERE Lineage=? AND Id=? AND RowDigest IS NULL",
        )
        .bind(Work.Generation.Target.Lineage())
        .bind(Id)
        .fetch_optional(&mut **Transaction)
        .await
        .map_err(Database)?;
        if let Some(Body) = Body {
            let ParentChunk: MemoryChunkRef = Decode(&Body)?;
            if ParentChunk.Source != Child.Source
                || ParentChunk.GroupId != Child.GroupId
                || ParentChunk.Range.Start > Child.Range.Start
                || ParentChunk.Range.End < Child.Range.End
            {
                return Err(Invalid("Parent does not contain its original child group"));
            }
            Parent = Some(ParentChunk);
        }
    }
    let mut Neighbors = Vec::new();
    if Work.Request.Plan.NeighborChunks > 0 {
        for (Comparison, Order) in [("<", "DESC"), (">", "ASC")] {
            // Both SQL fragments are fixed constants above, never caller input.
            let Sql = format!(
                "SELECT Body FROM MemoryIndexChunks WHERE Lineage=? AND Source=? AND RowDigest IS NOT NULL AND json_extract(Body,'$.Chunk.Range.Start') {Comparison} ? ORDER BY json_extract(Body,'$.Chunk.Range.Start') {Order},Id LIMIT ?"
            );
            let Bodies: Vec<String> = sqlx::query_scalar(&Sql)
                .bind(Work.Generation.Target.Lineage())
                .bind(Encode(&Child.Source)?)
                .bind(Child.Range.Start as i64)
                .bind(Work.Request.Plan.NeighborChunks as i64)
                .fetch_all(&mut **Transaction)
                .await
                .map_err(Database)?;
            for Body in Bodies {
                let Row: ChunkMetadata = Decode(&Body)?;
                if Row.Chunk.Source == Child.Source && Row.Chunk.GroupId == Child.GroupId {
                    Neighbors.push(Row.Chunk);
                }
            }
        }
        Neighbors.sort_by(|Left, Right| {
            Left.Range
                .Start
                .cmp(&Right.Range.Start)
                .then_with(|| Left.Id.cmp(&Right.Id))
        });
    }
    Ok((Parent, Neighbors))
}
impl Store {
    pub async fn ReadMemoryCitation(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        Input: &MemoryCitationRead,
    ) -> Result<Option<MemoryEvidenceSnippet>> {
        ValidateDocument("MemoryCitationRead", &json!(Input)).map_err(Invalid)?;
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        MemoryArchive::AuthorizeCurrent(&mut Transaction, Archive, Workspace).await?;
        ReadCitation(&mut Transaction, Archive, &Input.Citation, Input.MaxBytes).await
    }
    pub async fn MemoryQueryPage(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        Page: &MemoryQueryPageRequest,
    ) -> Result<MemoryQueryPage> {
        ValidateDocument("MemoryQueryPageRequest", &json!(Page)).map_err(Invalid)?;
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Work =
            MemoryQuery::AuthorizedQuery(&mut Transaction, Archive, Workspace, &Page.QueryId)
                .await?;
        if Work.View.State != MemoryQueryState::Ready {
            return Err(Fault::New(
                "Memory.QueryNotReady",
                "Query has no completed result snapshot",
            ));
        }
        let Frozen = Work
            .View
            .Receipt
            .as_ref()
            .ok_or_else(|| Invalid("Ready query has no receipt"))?;
        if Page.Offset > Frozen.Matches.len() as u64 {
            return Err(Invalid("Page offset exceeds frozen result count"));
        }
        let End = (Page.Offset + Page.Limit).min(Frozen.Matches.len() as u64) as usize;
        let mut Position = Page.Offset as usize;
        let mut Items: Vec<MemoryEvidenceSnippet> = Vec::new();
        let mut Withheld = 0;
        let mut Remaining = Work.Request.Plan.MaxEvidenceBytes;
        while Position < End {
            let Hit = &Frozen.Matches[Position];
            if !Active(&mut Transaction, &Hit.Citation.Source).await? {
                Withheld += 1;
                Position += 1;
                continue;
            }
            if Items.iter().any(|Item| {
                Item.Citation.Source == Hit.Citation.Source
                    && Item.Citation.Range.Start <= Hit.Citation.Range.Start
                    && Item.Citation.Range.End >= Hit.Citation.Range.End
            }) {
                Position += 1;
                continue;
            }
            let Body:String=sqlx::query_scalar("SELECT Body FROM MemoryIndexChunks WHERE Lineage=? AND Id=? AND RowDigest IS NOT NULL")
                .bind(Work.Generation.Target.Lineage()).bind(&Hit.Citation.ChunkId).fetch_one(&mut *Transaction).await.map_err(Database)?;
            let Row: ChunkMetadata = Decode(&Body)?;
            if Citation(&Row.Chunk) != Hit.Citation {
                return Err(Invalid(
                    "Frozen result no longer matches generation evidence",
                ));
            }
            let (Parent, Neighbors) = ExpansionRefs(&mut Transaction, &Work, &Row.Chunk).await?;
            let Selected = match Parent
                .as_ref()
                .filter(|Parent| Parent.Range.End - Parent.Range.Start <= Remaining)
            {
                Some(Explicit) => Explicit,
                // The parent replaces its chunk only when it fits the remaining budget.
                None => &Row.Chunk,
            };
            if Selected.Range.End - Selected.Range.Start > Remaining {
                if Items.is_empty() && Withheld == 0 {
                    return Err(Fault::New(
                        "Memory.EvidenceBudget",
                        "Evidence budget cannot hold the next child; use a bounded citation read or a new query plan",
                    ));
                }
                break;
            }
            if let Some(mut Snippet) =
                ReadCitation(&mut Transaction, Archive, &Citation(Selected), Remaining).await?
            {
                if Selected.Id != Row.Chunk.Id {
                    Snippet.Expansion = "Parent".into();
                }
                Remaining -= Snippet.Content.len() as u64;
                Items.push(Snippet);
            } else {
                Withheld += 1;
            }
            for Neighbor in Neighbors {
                if Neighbor.Range.End - Neighbor.Range.Start > Remaining
                    || Items.iter().any(|Item| {
                        Item.Citation.Source == Neighbor.Source
                            && Item.Citation.Range.Start <= Neighbor.Range.Start
                            && Item.Citation.Range.End >= Neighbor.Range.End
                    })
                {
                    continue;
                }
                if let Some(mut Snippet) =
                    ReadCitation(&mut Transaction, Archive, &Citation(&Neighbor), Remaining).await?
                {
                    Snippet.Expansion = "Neighbor".into();
                    Remaining -= Snippet.Content.len() as u64;
                    Items.push(Snippet);
                }
            }
            Position += 1;
        }
        let mut Receipt = Work.View.Receipt.clone();
        RedactReceipt(&mut Transaction, &mut Receipt).await?;
        Ok(MemoryQueryPage {
            Receipt: Receipt.expect("ready receipt"),
            Items,
            NextOffset: (Position < Frozen.Matches.len()).then_some(Position as u64),
            Withheld,
        })
    }
}
