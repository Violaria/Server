use super::*;
use armillaryCore::sourceContext;

impl StoreJournal {
    pub(crate) async fn freezeSourceContext(
        &self,
        context: &SourceMemoryContext,
    ) -> Result<SourceMemoryContext> {
        let mut transaction = self
            .store
            .write
            .begin(&self.store.pool)
            .await
            .map_err(database)?;
        let row=sqlx::query("SELECT r.state,r.snapshot,s.state AS sessionState,s.workspaceId,EXISTS(SELECT 1 FROM runCancelIntents WHERE runId=r.id) AS cancelled FROM runs r JOIN sessions s ON s.id=r.sessionId WHERE r.id=? AND r.sessionId=?")
            .bind(&self.runId).bind(&self.sessionId).fetch_one(&mut **transaction).await.map_err(database)?;
        let mut snapshot: SessionSnapshot = decode(row.get("snapshot"))?;
        sourceContext::validateContext(context, &snapshot, &self.sessionId, &self.runId)?;
        if let Some(saved) = snapshot.sourceMemoryContext {
            return Ok(saved);
        }
        if row.get::<bool, _>("cancelled") {
            return Err(Fault::cancelled());
        }
        if matches!(row.get::<&str, _>("sessionState"), "paused" | "pausing") {
            return Err(Fault::new(
                "memory.paused",
                "Session paused before source selection commit",
            ));
        }
        if row.get::<&str, _>("state") != "running"
            || row.get::<&str, _>("sessionState") != "active"
        {
            return Err(Fault::new(
                "memory.state",
                "Source selection does not own an active Run",
            ));
        }
        let body: Option<String> =
            sqlx::query_scalar("SELECT body FROM messages WHERE id=? AND sessionId=?")
                .bind(&context.queryMessageId)
                .bind(&self.sessionId)
                .fetch_optional(&mut **transaction)
                .await
                .map_err(database)?;
        let message: Message = decode(body.as_deref().ok_or_else(|| {
            Fault::new(
                "memory.contextQuery",
                "Query input does not belong to this Session",
            )
        })?)?;
        validateSelection(
            &mut transaction,
            &snapshot,
            row.get("workspaceId"),
            context,
            message,
        )
        .await?;
        snapshot.sourceMemoryContext = Some(context.clone());
        sqlx::query("UPDATE runs SET snapshot=? WHERE id=?")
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
            "extension.sourceMemory.loaded",
            json!(context),
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok(context.clone())
    }
}

pub(super) async fn validateSelection(
    transaction: &mut Transaction<'_, Sqlite>,
    snapshot: &SessionSnapshot,
    workspace: &str,
    context: &SourceMemoryContext,
    message: Message,
) -> Result<()> {
    sourceContext::validateContext(context, snapshot, &context.sessionId, &context.runId)?;
    let (_, queryText, truncated) = sourceContext::query(&[message])?;
    if digest(queryText.as_bytes()) != context.queryDigest || truncated != context.queryTruncated {
        return Err(Fault::new(
            "memory.contextQuery",
            "Query differs from original user input",
        ));
    }
    for recall in &context.recalls {
        let archive = &snapshot.memoryArchives.as_ref().expect("validated")[&recall.memory];
        if recall.state == "unavailable" {
            continue;
        }
        let query = memoryQuery::authorizedQuery(
            transaction,
            archive,
            workspace,
            recall.queryId.as_deref().expect("validated ready query"),
        )
        .await?;
        let planned = &snapshot
            .recipe
            .sourceMemory
            .as_ref()
            .expect("validated")
            .bindings[&recall.memory]
            .recall
            .as_ref()
            .expect("validated")
            .plan;
        if query.request.plan != *planned || query.request.filter.is_some() {
            return Err(Fault::new(
                "memory.contextQuery",
                "Query plan differs from pinned context policy",
            ));
        }
        if query.view.state != MemoryQueryState::Ready
            || query.request.query != queryText
            || query.request.operationId
                != sourceContext::scopedOperation(
                    &context.sessionId,
                    &context.runId,
                    &recall.memory,
                    context.execution.as_ref(),
                )
        {
            return Err(Fault::new(
                "memory.contextQuery",
                "Source selection does not own a ready frozen query",
            ));
        }
        let receipt = query
            .view
            .receipt
            .as_ref()
            .ok_or_else(|| Fault::new("memory.contextQuery", "Ready query has no receipt"))?;
        for selection in &recall.selections {
            if !receipt
                .matches
                .iter()
                .any(|matched| matched.citation.source == selection.citation.source)
            {
                return Err(Fault::new(
                    "memory.contextQuery",
                    "Selected source is outside the frozen candidate set",
                ));
            }
            // Recheck before freezing. A deleted selection may be omitted on
            // subsequent projection; it must never be replaced by a new hit.
            memoryEvidence::readCitation(
                transaction,
                archive,
                &selection.citation,
                armillaryCore::limits::MEMORY_CITATION_BYTES,
            )
            .await?;
        }
    }
    Ok(())
}
