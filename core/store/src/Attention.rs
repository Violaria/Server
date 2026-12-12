//! The attention projection: items that need the person or report an
//! outcome, the events that change them, and each principal's seen cursors.
//! The schema's triggers write items and events with their cause; this module
//! reads them, moves seen cursors and rebuilds the projection.
use super::*;
use sqlx::Row;

/// Where an item belongs, so the Host filters it by the caller's grants.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AttentionPlace {
    pub SessionId: Option<String>,
    pub WorkspaceId: Option<String>,
    pub RecipeId: Option<String>,
}
/// An item and where it belongs.
#[derive(Clone, Debug, PartialEq)]
pub struct AttentionEntry {
    pub Item: AttentionItem,
    pub Place: AttentionPlace,
}
/// An event and where its item belongs.
#[derive(Clone, Debug, PartialEq)]
pub struct AttentionChange {
    pub Event: AttentionEvent,
    pub Place: AttentionPlace,
}

/// Items the person must act on rank first, then interruptions and failures, then completions.
const Rank: &str = "CASE Kind WHEN 'Approval' THEN 0 WHEN 'Decision' THEN 0 WHEN 'Reconcile' THEN 0 \
WHEN 'Interrupted' THEN 1 WHEN 'Failed' THEN 1 ELSE 2 END";
/// The condition that a row of `table` is not an outcome `?1` has seen: an
/// outcome item at or below the principal's seen cursor of its Session is seen,
/// the outcomes of an archived Session are put away with it, and an anonymous
/// Session raises none.
fn Unseen(Table: &str, Kind: &str) -> String {
    format!(
        "NOT ({Table}.{Kind} IN ('Completed','Failed') AND {Table}.SessionSequence IS NOT NULL AND EXISTS \
         (SELECT 1 FROM AttentionSeen v WHERE v.PrincipalId=?1 AND v.SessionId={Table}.SessionId \
         AND v.Cursor>={Table}.SessionSequence)) \
         AND NOT ({Table}.{Kind} IN {Outcomes} AND EXISTS \
         (SELECT 1 FROM Sessions a WHERE a.Id={Table}.SessionId AND a.Archived)) \
         AND NOT EXISTS (SELECT 1 FROM Sessions n WHERE n.Id={Table}.SessionId AND n.Anonymous)"
    )
}
/// Item kinds that report how a Run or Job ended.
const Outcomes: &str = "('Completed','Failed','Interrupted')";
impl Store {
    /// Removes the outcome items of an archived Session from every view.
    pub(crate) async fn PutAwayOutcomes(
        Transaction: &mut sqlx::Transaction<'_, Sqlite>,
        Session: &str,
    ) -> Result<()> {
        let Rows = sqlx::query(&format!(
            "SELECT Id,SessionId,WorkspaceId,RecipeId,RecipeRevision,TriggerId FROM AttentionItems \
             WHERE SessionId=? AND Kind IN {Outcomes} ORDER BY Sequence"
        ))
        .bind(Session)
        .fetch_all(&mut **Transaction)
        .await
        .map_err(Database)?;
        for Row in &Rows {
            sqlx::query("UPDATE AttentionCounter SET Sequence=Sequence+1")
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
            sqlx::query(
                "INSERT INTO AttentionEvents(Sequence,EventKind,ItemId,PrincipalId,SessionId,WorkspaceId,RecipeId,\
                 RecipeRevision,TriggerId) SELECT Sequence,'Attention.Removed',?,NULL,?,?,?,?,? FROM AttentionCounter",
            )
            .bind(Row.get::<String, _>("Id"))
            .bind(Row.get::<Option<String>, _>("SessionId"))
            .bind(Row.get::<Option<String>, _>("WorkspaceId"))
            .bind(Row.get::<Option<String>, _>("RecipeId"))
            .bind(Row.get::<Option<i64>, _>("RecipeRevision"))
            .bind(Row.get::<Option<String>, _>("TriggerId"))
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        }
        Ok(())
    }
}

fn Place(Row: &SqliteRow) -> AttentionPlace {
    AttentionPlace {
        SessionId: Row.get("SessionId"),
        WorkspaceId: Row.get("WorkspaceId"),
        RecipeId: Row.get("RecipeId"),
    }
}
fn Decimal(Value: Option<i64>) -> Option<String> {
    Value.map(|Value| Value.to_string())
}
/// The item a row of `AttentionItems`, or of an upserted event, describes.
fn ItemRow(Row: &SqliteRow, Kind: &str) -> Result<AttentionItem> {
    let Recipe = match (
        Row.get::<Option<String>, _>("RecipeId"),
        Row.get::<Option<i64>, _>("RecipeRevision"),
    ) {
        (Some(Id), Some(Revision)) => Some(VersionRef {
            Id,
            Revision: u64::try_from(Revision).map_err(Database)?,
        }),
        _ => None,
    };
    Ok(AttentionItem {
        Id: Row.get("ItemId"),
        Sequence: Row.get::<i64, _>("Sequence").to_string(),
        Kind: Decode(&Encode(&Row.get::<String, _>(Kind))?)?,
        Subject: Decode(Row.get("Subject"))?,
        WorkspaceId: Row.get("WorkspaceId"),
        Recipe,
        Reason: Row.get("Reason"),
        SessionSequence: Decimal(Row.get("SessionSequence")),
        CreatedAt: Row.get("CreatedAt"),
    })
}

impl Store {
    /// The Host attention sequence: the sequence of the latest event.
    pub async fn AttentionSequence(&self) -> Result<u64> {
        let Sequence: i64 = sqlx::query_scalar("SELECT Sequence FROM AttentionCounter")
            .fetch_one(&self.Pool)
            .await
            .map_err(Database)?;
        u64::try_from(Sequence).map_err(Database)
    }
    /// The items `principal` has not seen, by rank and then age, with the
    /// sequence they reflect.
    pub async fn AttentionItems(&self, Principal: &str) -> Result<(Vec<AttentionEntry>, u64)> {
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let Sequence: i64 = sqlx::query_scalar("SELECT Sequence FROM AttentionCounter")
            .fetch_one(&mut *Transaction)
            .await
            .map_err(Database)?;
        let Rows = sqlx::query(&format!(
            "SELECT Id AS ItemId,Kind,Reason,Subject,SessionId,WorkspaceId,RecipeId,RecipeRevision,SessionSequence,\
             Sequence,CreatedAt FROM AttentionItems WHERE {} ORDER BY {Rank},Sequence",
            Unseen("AttentionItems", "Kind")
        ))
        .bind(Principal)
        .fetch_all(&mut *Transaction)
        .await
        .map_err(Database)?;
        Transaction.commit().await.map_err(Database)?;
        let Entries = Rows
            .iter()
            .map(|Row| {
                Ok(AttentionEntry {
                    Item: ItemRow(Row, "Kind")?,
                    Place: Place(Row),
                })
            })
            .collect::<Result<_>>()?;
        Ok((Entries, u64::try_from(Sequence).map_err(Database)?))
    }
    /// Events after `after` that concern every principal or `principal`,
    /// leaving out an upsert of an outcome `principal` has seen. A cursor
    /// older than the retained events fails with `events.resetRequired`.
    pub async fn AttentionEvents(
        &self,
        Principal: &str,
        After: u64,
        Limit: u64,
    ) -> Result<Vec<AttentionChange>> {
        let After = i64::try_from(After).map_err(Database)?;
        let mut Transaction = self.Pool.begin().await.map_err(Database)?;
        let (Sequence, Oldest): (i64, Option<i64>) = sqlx::query_as(
            "SELECT (SELECT Sequence FROM AttentionCounter),(SELECT MIN(Sequence) FROM AttentionEvents)",
        )
        .fetch_one(&mut *Transaction)
        .await
        .map_err(Database)?;
        if After > Sequence {
            return Err(Fault::New(
                "Events.InvalidCursor",
                "Cursor is beyond the attention sequence",
            ));
        }
        // Events after the cursor were pruned when the oldest retained one comes later.
        if After < Sequence && Oldest.is_none_or(|Oldest| Oldest > After + 1) {
            return Err(Fault::New(
                "Events.ResetRequired",
                "Attention events after this cursor are no longer retained",
            ));
        }
        let Rows = sqlx::query(&format!(
            "SELECT Sequence,EventKind,ItemId,ItemKind,Reason,Subject,SessionId,WorkspaceId,RecipeId,RecipeRevision,\
             SessionSequence,CreatedAt FROM AttentionEvents WHERE Sequence>?2 AND (PrincipalId IS NULL OR PrincipalId=?1) \
             AND (EventKind='Attention.Removed' OR {}) ORDER BY Sequence LIMIT ?3",
            Unseen("AttentionEvents", "ItemKind")
        ))
        .bind(Principal)
        .bind(After)
        .bind(i64::try_from(Limit).map_err(Database)?)
        .fetch_all(&mut *Transaction)
        .await
        .map_err(Database)?;
        Transaction.commit().await.map_err(Database)?;
        Rows.iter()
            .map(|Row| {
                let Kind: String = Row.get("EventKind");
                let Item = if Kind == "Attention.Upserted" {
                    Some(ItemRow(Row, "ItemKind")?)
                } else {
                    None
                };
                Ok(AttentionChange {
                    Event: AttentionEvent {
                        Sequence: Row.get::<i64, _>("Sequence").to_string(),
                        Kind,
                        ItemId: Row.get("ItemId"),
                        Item,
                    },
                    Place: Place(Row),
                })
            })
            .collect()
    }
    /// Moves `principal`'s seen cursor of `session` forward to `cursor` and
    /// answers the cursor in force. Outcome items the move covers leave that
    /// principal's view through removal events of its own.
    pub async fn MarkSessionSeen(
        &self,
        Principal: &str,
        Session: &str,
        Cursor: u64,
    ) -> Result<u64> {
        let Cursor = i64::try_from(Cursor).map_err(Database)?;
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        let Current: i64 = sqlx::query_scalar("SELECT Seq FROM Sessions WHERE Id=?")
            .bind(Session)
            .fetch_optional(&mut **Transaction)
            .await
            .map_err(Database)?
            .ok_or_else(|| Fault::New("Session.NotFound", "Session does not exist"))?;
        if Cursor > Current {
            return Err(Fault::New(
                "Attention.CursorAhead",
                "Cursor is beyond the Session's events",
            )
            .Param("Cursor", Current.to_string()));
        }
        // Without a cursor the principal has seen nothing of the Session.
        let Previous: i64 = sqlx::query_scalar(
            "SELECT COALESCE((SELECT Cursor FROM AttentionSeen WHERE PrincipalId=? AND SessionId=?),-1)",
        )
        .bind(Principal)
        .bind(Session)
        .fetch_one(&mut **Transaction)
        .await
        .map_err(Database)?;
        if Cursor <= Previous {
            Transaction.Rollback().await.map_err(Database)?;
            return u64::try_from(Previous).map_err(Database);
        }
        sqlx::query(
            "INSERT INTO AttentionSeen(PrincipalId,SessionId,Cursor) VALUES(?,?,?) \
             ON CONFLICT(PrincipalId,SessionId) DO UPDATE SET Cursor=excluded.Cursor",
        )
        .bind(Principal)
        .bind(Session)
        .bind(Cursor)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
        let Seen = sqlx::query(
            "SELECT Id,SessionId,WorkspaceId,RecipeId,RecipeRevision,TriggerId FROM AttentionItems \
             WHERE SessionId=? AND Kind IN ('Completed','Failed') AND SessionSequence>? AND SessionSequence<=? \
             ORDER BY Sequence",
        )
        .bind(Session)
        .bind(Previous)
        .bind(Cursor)
        .fetch_all(&mut **Transaction)
        .await
        .map_err(Database)?;
        for Row in &Seen {
            sqlx::query("UPDATE AttentionCounter SET Sequence=Sequence+1")
                .execute(&mut **Transaction)
                .await
                .map_err(Database)?;
            sqlx::query(
                "INSERT INTO AttentionEvents(Sequence,EventKind,ItemId,PrincipalId,SessionId,WorkspaceId,RecipeId,\
                 RecipeRevision,TriggerId) SELECT Sequence,'Attention.Removed',?,?,?,?,?,?,? FROM AttentionCounter",
            )
            .bind(Row.get::<String, _>("Id"))
            .bind(Principal)
            .bind(Row.get::<Option<String>, _>("SessionId"))
            .bind(Row.get::<Option<String>, _>("WorkspaceId"))
            .bind(Row.get::<Option<String>, _>("RecipeId"))
            .bind(Row.get::<Option<i64>, _>("RecipeRevision"))
            .bind(Row.get::<Option<String>, _>("TriggerId"))
            .execute(&mut **Transaction)
            .await
            .map_err(Database)?;
        }
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        u64::try_from(Cursor).map_err(Database)
    }
    /// Compares every item with the state of its source and corrects what
    /// differs; on a consistent projection nothing changes.
    pub async fn RebuildAttention(&self) -> Result<()> {
        let mut Transaction = self.Write.Begin(&self.Pool).await.map_err(Database)?;
        sqlx::query(
            "INSERT OR IGNORE INTO AttentionDirty(SourceKind,SourceId) \
             SELECT SourceKind,SourceId FROM AttentionDesired UNION SELECT SourceKind,SourceId FROM AttentionItems",
        )
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
        let _Guard = Transaction.Commit().await.map_err(Database)?;
        Ok(())
    }
}
