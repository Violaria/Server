//! The task memo of a workspace, shared by the Sessions working in it. Each
//! update is also announced to the Session that made it.
use super::*;
use ArmillaryProtocol::{TaskMemo, TaskMemoInput, TaskMemoQuote};
use ArmillaryServerPorts::TaskMemoCommands::{Apply, Event, Quote};

/// The memo of the workspace `session` works in, if one has been written.
pub(crate) async fn Latest(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
) -> Result<Option<TaskMemo>> {
    let Body: Option<String> = sqlx::query_scalar(
        "SELECT memo.Body FROM TaskMemos memo JOIN Sessions ON Sessions.WorkspaceId=memo.WorkspaceId WHERE Sessions.Id=?",
    )
    .bind(Session)
    .fetch_optional(&mut **Transaction)
    .await
    .map_err(Database)?;
    Body.as_deref().map(Decode).transpose()
}

/// The quote of the person's message `named` designates: the message with
/// that ID, or else the latest one whose text holds `named` as an excerpt.
async fn Quoted(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Named: &str,
) -> Result<TaskMemoQuote> {
    let Bodies: Vec<String> = sqlx::query_scalar(
        "SELECT Body FROM Messages WHERE SessionId=? AND json_extract(Body,'$.Role')='User'
         ORDER BY Id=? DESC, Ordinal DESC",
    )
    .bind(Session)
    .bind(Named)
    .fetch_all(&mut **Transaction)
    .await
    .map_err(Database)?;
    let Excerpt = Named.trim();
    for Body in Bodies {
        let Message: Message = Decode(&Body)?;
        let Some((Full, Text)) = Quote(&Message) else {
            continue;
        };
        if Message.Id == Named || (!Excerpt.is_empty() && Text.contains(Excerpt)) {
            return Ok(Full);
        }
    }
    Err(Fault::New(
        "TaskMemo.Quote",
        "A quote must name a person's message of this Session by its ID or an excerpt of its text",
    )
    .Param("Quote", Named))
}

impl Store {
    /// The memo of the workspace `session` works in, if any.
    pub async fn TaskMemo(&self, Session: &str) -> Result<Option<TaskMemo>> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        Latest(&mut Transaction, Session).await
    }
    /// Applies `input` to the memo of the workspace `session` works in, within
    /// one transaction, and announces the new revision as an event of `run`. A quote names a person's
    /// message of the Session, whose text is copied as it stands; a quote that names
    /// none is left out and returned beside the memo, and the rest of the update applies.
    pub async fn UpdateTaskMemo(
        &self,
        Session: &str,
        Run: &str,
        Call: &str,
        Input: &TaskMemoInput,
    ) -> Result<(TaskMemo, Vec<String>)> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let mut Quotes = Vec::new();
        let mut Dropped = Vec::new();
        for Named in Input.Quote.iter().flatten() {
            match Quoted(&mut Transaction, Session, Named).await {
                Ok(Quote) => Quotes.push(Quote),
                Err(Error) if Error.Code == "TaskMemo.Quote" => Dropped.push(Named.clone()),
                Err(Error) => return Err(Error),
            }
        }
        let Current = Latest(&mut Transaction, Session).await?;
        let Memo = Apply(Current, Input, Quotes)?;
        sqlx::query(
            "INSERT INTO TaskMemos(WorkspaceId,Revision,Body) SELECT WorkspaceId,?,? FROM Sessions WHERE Id=?
             ON CONFLICT(WorkspaceId) DO UPDATE SET Revision=excluded.Revision,Body=excluded.Body",
        )
        .bind(Memo.Revision as i64)
        .bind(Encode(&Memo)?)
        .bind(Session)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
        EventTransaction(
            &mut Transaction,
            Session,
            Some(Run),
            Some(Call),
            Event,
            json!(Memo),
        )
        .await?;
        Transaction.Commit().await.map_err(Database)?;
        Ok((Memo, Dropped))
    }
}
