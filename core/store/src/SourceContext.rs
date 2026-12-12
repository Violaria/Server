use super::*;
use ArmillaryServerPorts::SourceContext;

impl StoreJournal {
    pub(crate) async fn FreezeSourceContext(
        &self,
        Context: &SourceMemoryContext,
    ) -> Result<SourceMemoryContext> {
        let mut Transaction = self
            .Store
            .Write
            .Begin(&self.Store.Pool)
            .await
            .map_err(Database)?;
        let Row=sqlx::query("SELECT r.State,r.Snapshot,s.State AS SessionState,s.WorkspaceId,EXISTS(SELECT 1 FROM RunCancelIntents WHERE RunId=r.Id) AS Cancelled FROM Runs r JOIN Sessions s ON s.Id=r.SessionId WHERE r.Id=? AND r.SessionId=?")
            .bind(&self.RunId).bind(&self.SessionId).fetch_one(&mut **Transaction).await.map_err(Database)?;
        let mut Snapshot: SessionSnapshot = Decode(Row.get("Snapshot"))?;
        SourceContext::ValidateContext(Context, &Snapshot, &self.SessionId, &self.RunId)?;
        if let Some(Saved) = Snapshot.SourceMemoryContext {
            return Ok(Saved);
        }
        if Row.get::<bool, _>("Cancelled") {
            return Err(Fault::Cancelled());
        }
        if matches!(Row.get::<&str, _>("SessionState"), "Paused" | "Pausing") {
            return Err(Fault::New(
                "Memory.Paused",
                "Session paused before source selection commit",
            ));
        }
        if Row.get::<&str, _>("State") != "Running"
            || Row.get::<&str, _>("SessionState") != "Active"
        {
            return Err(Fault::New(
                "Memory.State",
                "Source selection does not own an active Run",
            ));
        }
        let Body: Option<String> =
            sqlx::query_scalar("SELECT Body FROM Messages WHERE Id=? AND SessionId=?")
                .bind(&Context.QueryMessageId)
                .bind(&self.SessionId)
                .fetch_optional(&mut **Transaction)
                .await
                .map_err(Database)?;
        let Message: Message = Decode(Body.as_deref().ok_or_else(|| {
            Fault::New(
                "Memory.ContextQuery",
                "Query input does not belong to this Session",
            )
        })?)?;
        ValidateSelection(
            &mut Transaction,
            &Snapshot,
            Row.get("WorkspaceId"),
            Context,
            Message,
        )
        .await?;
        Snapshot.SourceMemoryContext = Some(Context.clone());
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
            "Extension.SourceMemory.Loaded",
            json!(Context),
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok(Context.clone())
    }
}

pub(super) async fn ValidateSelection(
    Transaction: &mut Transaction<'_, Sqlite>,
    Snapshot: &SessionSnapshot,
    Workspace: &str,
    Context: &SourceMemoryContext,
    Message: Message,
) -> Result<()> {
    SourceContext::ValidateContext(Context, Snapshot, &Context.SessionId, &Context.RunId)?;
    let (_, QueryText, Truncated) = SourceContext::Query(&[Message])?;
    if Digest(QueryText.as_bytes()) != Context.QueryDigest || Truncated != Context.QueryTruncated {
        return Err(Fault::New(
            "Memory.ContextQuery",
            "Query differs from original user input",
        ));
    }
    for Recall in &Context.Recalls {
        let Archive = &Snapshot.MemoryArchives.as_ref().expect("validated")[&Recall.Memory];
        if Recall.State == "Unavailable" {
            continue;
        }
        let Query = MemoryQuery::AuthorizedQuery(
            Transaction,
            Archive,
            Workspace,
            Recall.QueryId.as_deref().expect("validated ready query"),
        )
        .await?;
        let Planned = &Snapshot
            .Recipe
            .SourceMemory
            .as_ref()
            .expect("validated")
            .Bindings[&Recall.Memory]
            .Recall
            .as_ref()
            .expect("validated")
            .Plan;
        if Query.Request.Plan != *Planned || Query.Request.Filter.is_some() {
            return Err(Fault::New(
                "Memory.ContextQuery",
                "Query plan differs from pinned context policy",
            ));
        }
        if Query.View.State != MemoryQueryState::Ready
            || Query.Request.Query != QueryText
            || Query.Request.OperationId
                != SourceContext::ScopedOperation(
                    &Context.SessionId,
                    &Context.RunId,
                    &Recall.Memory,
                    Context.Execution.as_ref(),
                )
        {
            return Err(Fault::New(
                "Memory.ContextQuery",
                "Source selection does not own a ready frozen query",
            ));
        }
        let Receipt = Query
            .View
            .Receipt
            .as_ref()
            .ok_or_else(|| Fault::New("Memory.ContextQuery", "Ready query has no receipt"))?;
        for Selection in &Recall.Selections {
            if !Receipt
                .Matches
                .iter()
                .any(|Matched| Matched.Citation.Source == Selection.Citation.Source)
            {
                return Err(Fault::New(
                    "Memory.ContextQuery",
                    "Selected source is outside the frozen candidate set",
                ));
            }
            // Recheck before freezing. A deleted selection may be omitted on
            // subsequent projection; it must never be replaced by a new hit.
            MemoryEvidence::ReadCitation(
                Transaction,
                Archive,
                &Selection.Citation,
                ArmillaryServerPorts::Limits::MemoryCitationBytes,
            )
            .await?;
        }
    }
    Ok(())
}
