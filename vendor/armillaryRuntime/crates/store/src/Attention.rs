//! The attention projection: items that need the person or report an
//! outcome, the events that change them, and each principal's seen cursors.
//! The schema's triggers write items and events with their cause; this module
//! reads them, moves seen cursors and rebuilds the projection.
use super::*;
use sqlx::Row;

/// Where an item belongs, so the Host filters it by the caller's grants.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AttentionPlace {
    pub workspaceId: Option<String>,
    pub recipeId: Option<String>,
}
/// An item and where it belongs.
#[derive(Clone, Debug, PartialEq)]
pub struct AttentionEntry {
    pub item: AttentionItem,
    pub place: AttentionPlace,
}
/// An event and where its item belongs.
#[derive(Clone, Debug, PartialEq)]
pub struct AttentionChange {
    pub event: AttentionEvent,
    pub place: AttentionPlace,
}

/// Items the person must act on rank first, then interruptions and failures, then completions.
const RANK: &str = "CASE kind WHEN 'approval' THEN 0 WHEN 'decision' THEN 0 WHEN 'reconcile' THEN 0 \
WHEN 'interrupted' THEN 1 WHEN 'failed' THEN 1 ELSE 2 END";
/// The condition that a row of `table` is not an outcome `?1` has seen: an
/// outcome item at or below the principal's seen cursor of its Session is seen,
/// the outcomes of an archived Session are put away with it, and an anonymous
/// Session raises none.
fn unseen(table: &str, kind: &str) -> String {
    format!(
        "NOT ({table}.{kind} IN ('completed','failed') AND {table}.SessionSequence IS NOT NULL AND EXISTS \
         (SELECT 1 FROM AttentionSeen v WHERE v.PrincipalId=?1 AND v.SessionId={table}.SessionId \
         AND v.Cursor>={table}.SessionSequence)) \
         AND NOT ({table}.{kind} IN {OUTCOMES} AND EXISTS \
         (SELECT 1 FROM Sessions a WHERE a.Id={table}.SessionId AND a.Archived)) \
         AND NOT EXISTS (SELECT 1 FROM Sessions n WHERE n.Id={table}.SessionId AND n.Anonymous)"
    )
}
/// Item kinds that report how a Run or Job ended.
const OUTCOMES: &str = "('completed','failed','interrupted')";
impl Store {
    /// Removes the outcome items of an archived Session from every view.
    pub(crate) async fn putAwayOutcomes(
        transaction: &mut sqlx::Transaction<'_, Sqlite>,
        session: &str,
    ) -> Result<()> {
        let rows = sqlx::query(&format!(
            "SELECT Id,SessionId,WorkspaceId,RecipeId,RecipeRevision,TriggerId FROM AttentionItems \
             WHERE SessionId=? AND Kind IN {OUTCOMES} ORDER BY Sequence"
        ))
        .bind(session)
        .fetch_all(&mut **transaction)
        .await
        .map_err(database)?;
        for row in &rows {
            sqlx::query("UPDATE AttentionCounter SET Sequence=Sequence+1")
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            sqlx::query(
                "INSERT INTO AttentionEvents(Sequence,EventKind,ItemId,PrincipalId,SessionId,WorkspaceId,RecipeId,\
                 RecipeRevision,TriggerId) SELECT Sequence,'attention.removed',?,NULL,?,?,?,?,? FROM AttentionCounter",
            )
            .bind(row.get::<String, _>("Id"))
            .bind(row.get::<Option<String>, _>("SessionId"))
            .bind(row.get::<Option<String>, _>("WorkspaceId"))
            .bind(row.get::<Option<String>, _>("RecipeId"))
            .bind(row.get::<Option<i64>, _>("RecipeRevision"))
            .bind(row.get::<Option<String>, _>("TriggerId"))
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        }
        Ok(())
    }
}

fn place(row: &SqliteRow) -> AttentionPlace {
    AttentionPlace {
        workspaceId: row.get("WorkspaceId"),
        recipeId: row.get("RecipeId"),
    }
}
fn decimal(value: Option<i64>) -> Option<String> {
    value.map(|value| value.to_string())
}
/// The item a row of `attentionItems`, or of an upserted event, describes.
fn itemRow(row: &SqliteRow, kind: &str) -> Result<AttentionItem> {
    let recipe = match (
        row.get::<Option<String>, _>("RecipeId"),
        row.get::<Option<i64>, _>("RecipeRevision"),
    ) {
        (Some(id), Some(revision)) => Some(VersionRef {
            id,
            revision: u64::try_from(revision).map_err(database)?,
        }),
        _ => None,
    };
    Ok(AttentionItem {
        id: row.get("ItemId"),
        sequence: row.get::<i64, _>("Sequence").to_string(),
        kind: decode(&encode(&row.get::<String, _>(kind))?)?,
        subject: decode(row.get("Subject"))?,
        workspaceId: row.get("WorkspaceId"),
        recipe,
        reason: row.get("Reason"),
        sessionSequence: decimal(row.get("SessionSequence")),
        createdAt: row.get("CreatedAt"),
    })
}

impl Store {
    /// The Host attention sequence: the sequence of the latest event.
    pub async fn attentionSequence(&self) -> Result<u64> {
        let sequence: i64 = sqlx::query_scalar("SELECT Sequence FROM AttentionCounter")
            .fetch_one(&self.pool)
            .await
            .map_err(database)?;
        u64::try_from(sequence).map_err(database)
    }
    /// The items `principal` has not seen, by rank and then age, with the
    /// sequence they reflect.
    pub async fn attentionItems(&self, principal: &str) -> Result<(Vec<AttentionEntry>, u64)> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let sequence: i64 = sqlx::query_scalar("SELECT Sequence FROM AttentionCounter")
            .fetch_one(&mut *transaction)
            .await
            .map_err(database)?;
        let rows = sqlx::query(&format!(
            "SELECT Id AS ItemId,Kind,Reason,Subject,SessionId,WorkspaceId,RecipeId,RecipeRevision,SessionSequence,\
             Sequence,CreatedAt FROM AttentionItems WHERE {} ORDER BY {RANK},Sequence",
            unseen("AttentionItems", "Kind")
        ))
        .bind(principal)
        .fetch_all(&mut *transaction)
        .await
        .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        let entries = rows
            .iter()
            .map(|row| {
                Ok(AttentionEntry {
                    item: itemRow(row, "Kind")?,
                    place: place(row),
                })
            })
            .collect::<Result<_>>()?;
        Ok((entries, u64::try_from(sequence).map_err(database)?))
    }
    /// Events after `after` that concern every principal or `principal`,
    /// leaving out an upsert of an outcome `principal` has seen. A cursor
    /// older than the retained events fails with `events.resetRequired`.
    pub async fn attentionEvents(
        &self,
        principal: &str,
        after: u64,
        limit: u64,
    ) -> Result<Vec<AttentionChange>> {
        let after = i64::try_from(after).map_err(database)?;
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let (sequence, oldest): (i64, Option<i64>) = sqlx::query_as(
            "SELECT (SELECT Sequence FROM AttentionCounter),(SELECT MIN(Sequence) FROM AttentionEvents)",
        )
        .fetch_one(&mut *transaction)
        .await
        .map_err(database)?;
        if after > sequence {
            return Err(Fault::new(
                "events.invalidCursor",
                "Cursor is beyond the attention sequence",
            ));
        }
        // Events after the cursor were pruned when the oldest retained one comes later.
        if after < sequence && oldest.is_none_or(|oldest| oldest > after + 1) {
            return Err(Fault::new(
                "events.resetRequired",
                "Attention events after this cursor are no longer retained",
            ));
        }
        let rows = sqlx::query(&format!(
            "SELECT Sequence,EventKind,ItemId,ItemKind,Reason,Subject,SessionId,WorkspaceId,RecipeId,RecipeRevision,\
             SessionSequence,CreatedAt FROM AttentionEvents WHERE Sequence>?2 AND (PrincipalId IS NULL OR PrincipalId=?1) \
             AND (EventKind='attention.removed' OR {}) ORDER BY Sequence LIMIT ?3",
            unseen("AttentionEvents", "ItemKind")
        ))
        .bind(principal)
        .bind(after)
        .bind(i64::try_from(limit).map_err(database)?)
        .fetch_all(&mut *transaction)
        .await
        .map_err(database)?;
        transaction.commit().await.map_err(database)?;
        rows.iter()
            .map(|row| {
                let kind: String = row.get("EventKind");
                let item = if kind == "attention.upserted" {
                    Some(itemRow(row, "ItemKind")?)
                } else {
                    None
                };
                Ok(AttentionChange {
                    event: AttentionEvent {
                        sequence: row.get::<i64, _>("Sequence").to_string(),
                        kind,
                        itemId: row.get("ItemId"),
                        item,
                    },
                    place: place(row),
                })
            })
            .collect()
    }
    /// Moves `principal`'s seen cursor of `session` forward to `cursor` and
    /// answers the cursor in force. Outcome items the move covers leave that
    /// principal's view through removal events of its own.
    pub async fn markSessionSeen(
        &self,
        principal: &str,
        session: &str,
        cursor: u64,
    ) -> Result<u64> {
        let cursor = i64::try_from(cursor).map_err(database)?;
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        let current: i64 = sqlx::query_scalar("SELECT Seq FROM Sessions WHERE Id=?")
            .bind(session)
            .fetch_optional(&mut **transaction)
            .await
            .map_err(database)?
            .ok_or_else(|| Fault::new("session.notFound", "Session does not exist"))?;
        if cursor > current {
            return Err(Fault::new(
                "attention.cursorAhead",
                "Cursor is beyond the Session's events",
            )
            .param("cursor", current.to_string()));
        }
        // Without a cursor the principal has seen nothing of the Session.
        let previous: i64 = sqlx::query_scalar(
            "SELECT COALESCE((SELECT Cursor FROM AttentionSeen WHERE PrincipalId=? AND SessionId=?),-1)",
        )
        .bind(principal)
        .bind(session)
        .fetch_one(&mut **transaction)
        .await
        .map_err(database)?;
        if cursor <= previous {
            transaction.rollback().await.map_err(database)?;
            return u64::try_from(previous).map_err(database);
        }
        sqlx::query(
            "INSERT INTO AttentionSeen(PrincipalId,SessionId,Cursor) VALUES(?,?,?) \
             ON CONFLICT(PrincipalId,SessionId) DO UPDATE SET Cursor=excluded.Cursor",
        )
        .bind(principal)
        .bind(session)
        .bind(cursor)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        let seen = sqlx::query(
            "SELECT Id,SessionId,WorkspaceId,RecipeId,RecipeRevision,TriggerId FROM AttentionItems \
             WHERE SessionId=? AND Kind IN ('completed','failed') AND SessionSequence>? AND SessionSequence<=? \
             ORDER BY Sequence",
        )
        .bind(session)
        .bind(previous)
        .bind(cursor)
        .fetch_all(&mut **transaction)
        .await
        .map_err(database)?;
        for row in &seen {
            sqlx::query("UPDATE AttentionCounter SET Sequence=Sequence+1")
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            sqlx::query(
                "INSERT INTO AttentionEvents(Sequence,EventKind,ItemId,PrincipalId,SessionId,WorkspaceId,RecipeId,\
                 RecipeRevision,TriggerId) SELECT Sequence,'attention.removed',?,?,?,?,?,?,? FROM AttentionCounter",
            )
            .bind(row.get::<String, _>("Id"))
            .bind(principal)
            .bind(row.get::<Option<String>, _>("SessionId"))
            .bind(row.get::<Option<String>, _>("WorkspaceId"))
            .bind(row.get::<Option<String>, _>("RecipeId"))
            .bind(row.get::<Option<i64>, _>("RecipeRevision"))
            .bind(row.get::<Option<String>, _>("TriggerId"))
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        }
        let _guard = transaction.commit().await.map_err(database)?;
        u64::try_from(cursor).map_err(database)
    }
    /// Compares every item with the state of its source and corrects what
    /// differs; on a consistent projection nothing changes.
    pub async fn rebuildAttention(&self) -> Result<()> {
        let mut transaction = self.write.begin(&self.pool).await.map_err(database)?;
        sqlx::query(
            "INSERT OR IGNORE INTO AttentionDirty(SourceKind,SourceId) \
             SELECT SourceKind,SourceId FROM AttentionDesired UNION SELECT SourceKind,SourceId FROM AttentionItems",
        )
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        let _guard = transaction.commit().await.map_err(database)?;
        Ok(())
    }
}
