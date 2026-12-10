use super::*;
use ArmillaryCore::SourceContext;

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
        let row=sqlx::query("SELECT r.State,r.Snapshot,s.State AS SessionState,s.WorkspaceId,EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=r.Id) AS Cancelled FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.Id=? AND r.SessionId=?")
            .bind(&self.runId).bind(&self.sessionId).fetch_one(&mut **transaction).await.map_err(database)?;
        let mut snapshot: SessionSnapshot = decode(row.get("Snapshot"))?;
        SourceContext::validateContext(context, &snapshot, &self.sessionId, &self.runId)?;
        if let Some(saved) = snapshot.sourceMemoryContext {
            return Ok(saved);
        }
        if row.get::<bool, _>("Cancelled") {
            return Err(Fault::cancelled());
        }
        if matches!(row.get::<&str, _>("SessionState"), "paused" | "pausing") {
            return Err(Fault::new(
                "memory.paused",
                "Session paused before source selection commit",
            ));
        }
        if row.get::<&str, _>("State") != "running"
            || row.get::<&str, _>("SessionState") != "active"
        {
            return Err(Fault::new(
                "memory.state",
                "Source selection does not own an active Run",
            ));
        }
        let body: Option<String> =
            sqlx::query_scalar("SELECT Body FROM Messages WHERE Id=? AND SessionId=?")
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
            row.get("WorkspaceId"),
            context,
            message,
        )
        .await?;
        snapshot.sourceMemoryContext = Some(context.clone());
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
    SourceContext::validateContext(context, snapshot, &context.sessionId, &context.runId)?;
    let (_, queryText, truncated) = SourceContext::query(&[message])?;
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
        let query = MemoryQuery::authorizedQuery(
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
                != SourceContext::scopedOperation(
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
            MemoryEvidence::readCitation(
                transaction,
                archive,
                &selection.citation,
                ArmillaryCore::Limits::MEMORY_CITATION_BYTES,
            )
            .await?;
        }
    }
    Ok(())
}
