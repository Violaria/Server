//! The task memo of a workspace, shared by the Sessions working in it. Each
//! update is also announced to the Session that made it.
use super::*;
use ArmillaryCore::TaskMemoCommands::{EVENT, apply, quote};
use ArmillaryProtocol::{TaskMemo, TaskMemoInput, TaskMemoQuote};

/// The memo of the workspace `session` works in, if one has been written.
pub(crate) async fn latest(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
) -> Result<Option<TaskMemo>> {
    let body: Option<String> = sqlx::query_scalar(
        "SELECT memo.Body FROM TaskMemos memo JOIN Sessions ON Sessions.WorkspaceId=memo.WorkspaceId WHERE Sessions.Id=?",
    )
    .bind(session)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(database)?;
    body.as_deref().map(decode).transpose()
}

/// The quote of the person's message `named` designates: the message with
/// that ID, or else the latest one whose text holds `named` as an excerpt.
async fn quoted(
    transaction: &mut Transaction<'_, Sqlite>,
    session: &str,
    named: &str,
) -> Result<TaskMemoQuote> {
    let bodies: Vec<String> = sqlx::query_scalar(
        "SELECT Body FROM Messages WHERE SessionId=? AND json_extract(Body,'$.role')='user'
         ORDER BY Id=? DESC, Ordinal DESC",
    )
    .bind(session)
    .bind(named)
    .fetch_all(&mut **transaction)
    .await
    .map_err(database)?;
    let excerpt = named.trim();
    for body in bodies {
        let message: Message = decode(&body)?;
        let Some((full, text)) = quote(&message) else {
            continue;
        };
        if message.id == named || (!excerpt.is_empty() && text.contains(excerpt)) {
            return Ok(full);
        }
    }
    Err(Fault::new(
        "taskMemo.quote",
        "A quote must name a person's message of this Session by its ID or an excerpt of its text",
    )
    .param("quote", named))
}

impl Store {
    /// The memo of the workspace `session` works in, if any.
    pub async fn taskMemo(&self, session: &str) -> Result<Option<TaskMemo>> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        latest(&mut transaction, session).await
    }
    /// Applies `input` to the memo of the workspace `session` works in, within
    /// one transaction, and announces the new revision as an event of `run`. A quote names a person's
    /// message of the Session, whose text is copied as it stands.
    pub async fn updateTaskMemo(
        &self,
        session: &str,
        run: &str,
        call: &str,
        input: &TaskMemoInput,
    ) -> Result<TaskMemo> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let mut quotes = Vec::new();
        for named in input.quote.iter().flatten() {
            quotes.push(quoted(&mut transaction, session, named).await?);
        }
        let current = latest(&mut transaction, session).await?;
        let memo = apply(current, input, quotes)?;
        sqlx::query(
            "INSERT INTO TaskMemos(WorkspaceId,Revision,Body) SELECT WorkspaceId,?,? FROM Sessions WHERE Id=?
             ON CONFLICT(WorkspaceId) DO UPDATE SET Revision=excluded.Revision,Body=excluded.Body",
        )
        .bind(memo.revision as i64)
        .bind(encode(&memo)?)
        .bind(session)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        eventTransaction(
            &mut transaction,
            session,
            Some(run),
            Some(call),
            EVENT,
            json!(memo),
        )
        .await?;
        transaction.commit().await.map_err(database)?;
        Ok(memo)
    }
}
