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
        "NOT ({table}.{kind} IN ('completed','failed') AND {table}.sessionSequence IS NOT NULL AND EXISTS \
         (SELECT 1 FROM attentionSeen v WHERE v.principalId=?1 AND v.sessionId={table}.sessionId \
         AND v.cursor>={table}.sessionSequence)) \
         AND NOT ({table}.{kind} IN {OUTCOMES} AND EXISTS \
         (SELECT 1 FROM sessions a WHERE a.id={table}.sessionId AND a.archived)) \
         AND NOT EXISTS (SELECT 1 FROM sessions n WHERE n.id={table}.sessionId AND n.anonymous)"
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
            "SELECT id,sessionId,workspaceId,recipeId,recipeRevision,triggerId FROM attentionItems \
             WHERE sessionId=? AND kind IN {OUTCOMES} ORDER BY sequence"
        ))
        .bind(session)
        .fetch_all(&mut **transaction)
        .await
        .map_err(database)?;
        for row in &rows {
            sqlx::query("UPDATE attentionCounter SET sequence=sequence+1")
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            sqlx::query(
                "INSERT INTO attentionEvents(sequence,eventKind,itemId,principalId,sessionId,workspaceId,recipeId,\
                 recipeRevision,triggerId) SELECT sequence,'attention.removed',?,NULL,?,?,?,?,? FROM attentionCounter",
            )
            .bind(row.get::<String, _>("id"))
            .bind(row.get::<Option<String>, _>("sessionId"))
            .bind(row.get::<Option<String>, _>("workspaceId"))
            .bind(row.get::<Option<String>, _>("recipeId"))
            .bind(row.get::<Option<i64>, _>("recipeRevision"))
            .bind(row.get::<Option<String>, _>("triggerId"))
            .execute(&mut **transaction)
            .await
            .map_err(database)?;
        }
        Ok(())
    }
}

fn place(row: &SqliteRow) -> AttentionPlace {
    AttentionPlace {
        workspaceId: row.get("workspaceId"),
        recipeId: row.get("recipeId"),
    }
}
fn decimal(value: Option<i64>) -> Option<String> {
    value.map(|value| value.to_string())
}
/// The item a row of `attentionItems`, or of an upserted event, describes.
fn itemRow(row: &SqliteRow, kind: &str) -> Result<AttentionItem> {
    let recipe = match (
        row.get::<Option<String>, _>("recipeId"),
        row.get::<Option<i64>, _>("recipeRevision"),
    ) {
        (Some(id), Some(revision)) => Some(VersionRef {
            id,
            revision: u64::try_from(revision).map_err(database)?,
        }),
        _ => None,
    };
    Ok(AttentionItem {
        id: row.get("itemId"),
        sequence: row.get::<i64, _>("sequence").to_string(),
        kind: decode(&encode(&row.get::<String, _>(kind))?)?,
        subject: decode(row.get("subject"))?,
        workspaceId: row.get("workspaceId"),
        recipe,
        reason: row.get("reason"),
        sessionSequence: decimal(row.get("sessionSequence")),
        createdAt: row.get("createdAt"),
    })
}

impl Store {
    /// The Host attention sequence: the sequence of the latest event.
    pub async fn attentionSequence(&self) -> Result<u64> {
        let sequence: i64 = sqlx::query_scalar("SELECT sequence FROM attentionCounter")
            .fetch_one(&self.pool)
            .await
            .map_err(database)?;
        u64::try_from(sequence).map_err(database)
    }
    /// The items `principal` has not seen, by rank and then age, with the
    /// sequence they reflect.
    pub async fn attentionItems(&self, principal: &str) -> Result<(Vec<AttentionEntry>, u64)> {
        let mut transaction = self.pool.begin().await.map_err(database)?;
        let sequence: i64 = sqlx::query_scalar("SELECT sequence FROM attentionCounter")
            .fetch_one(&mut *transaction)
            .await
            .map_err(database)?;
        let rows = sqlx::query(&format!(
            "SELECT id AS itemId,kind,reason,subject,sessionId,workspaceId,recipeId,recipeRevision,sessionSequence,\
             sequence,createdAt FROM attentionItems WHERE {} ORDER BY {RANK},sequence",
            unseen("attentionItems", "kind")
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
                    item: itemRow(row, "kind")?,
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
            "SELECT (SELECT sequence FROM attentionCounter),(SELECT MIN(sequence) FROM attentionEvents)",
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
            "SELECT sequence,eventKind,itemId,itemKind,reason,subject,sessionId,workspaceId,recipeId,recipeRevision,\
             sessionSequence,createdAt FROM attentionEvents WHERE sequence>?2 AND (principalId IS NULL OR principalId=?1) \
             AND (eventKind='attention.removed' OR {}) ORDER BY sequence LIMIT ?3",
            unseen("attentionEvents", "itemKind")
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
                let kind: String = row.get("eventKind");
                let item = if kind == "attention.upserted" {
                    Some(itemRow(row, "itemKind")?)
                } else {
                    None
                };
                Ok(AttentionChange {
                    event: AttentionEvent {
                        sequence: row.get::<i64, _>("sequence").to_string(),
                        kind,
                        itemId: row.get("itemId"),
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
        let current: i64 = sqlx::query_scalar("SELECT seq FROM sessions WHERE id=?")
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
            "SELECT COALESCE((SELECT cursor FROM attentionSeen WHERE principalId=? AND sessionId=?),-1)",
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
            "INSERT INTO attentionSeen(principalId,sessionId,cursor) VALUES(?,?,?) \
             ON CONFLICT(principalId,sessionId) DO UPDATE SET cursor=excluded.cursor",
        )
        .bind(principal)
        .bind(session)
        .bind(cursor)
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        let seen = sqlx::query(
            "SELECT id,sessionId,workspaceId,recipeId,recipeRevision,triggerId FROM attentionItems \
             WHERE sessionId=? AND kind IN ('completed','failed') AND sessionSequence>? AND sessionSequence<=? \
             ORDER BY sequence",
        )
        .bind(session)
        .bind(previous)
        .bind(cursor)
        .fetch_all(&mut **transaction)
        .await
        .map_err(database)?;
        for row in &seen {
            sqlx::query("UPDATE attentionCounter SET sequence=sequence+1")
                .execute(&mut **transaction)
                .await
                .map_err(database)?;
            sqlx::query(
                "INSERT INTO attentionEvents(sequence,eventKind,itemId,principalId,sessionId,workspaceId,recipeId,\
                 recipeRevision,triggerId) SELECT sequence,'attention.removed',?,?,?,?,?,?,? FROM attentionCounter",
            )
            .bind(row.get::<String, _>("id"))
            .bind(principal)
            .bind(row.get::<Option<String>, _>("sessionId"))
            .bind(row.get::<Option<String>, _>("workspaceId"))
            .bind(row.get::<Option<String>, _>("recipeId"))
            .bind(row.get::<Option<i64>, _>("recipeRevision"))
            .bind(row.get::<Option<String>, _>("triggerId"))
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
            "INSERT OR IGNORE INTO attentionDirty(sourceKind,sourceId) \
             SELECT sourceKind,sourceId FROM attentionDesired UNION SELECT sourceKind,sourceId FROM attentionItems",
        )
        .execute(&mut **transaction)
        .await
        .map_err(database)?;
        let _guard = transaction.commit().await.map_err(database)?;
        Ok(())
    }
}
