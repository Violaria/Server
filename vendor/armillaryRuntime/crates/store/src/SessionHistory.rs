use super::*;

const PageSize: usize = 40;
const ScanSize: usize = 128;
const Preview: i64 = 320;
const MatchContext: i64 = 72;

impl Store {
    /// Scan one fixed window of stored messages. The cursor progresses even
    /// when the window has few or no matching text blocks.
    pub async fn SessionHistory(
        &self,
        Session: &str,
        Before: Option<i64>,
        Text: &str,
    ) -> Result<SessionHistoryPage> {
        let Rows = sqlx::query(
            "WITH window AS MATERIALIZED (
                SELECT Ordinal, Id, RunId, Body FROM Messages
                WHERE SessionId=?1 AND Ordinal < coalesce(?2, 9223372036854775807)
                ORDER BY Ordinal DESC LIMIT ?3
            ), excerpts AS MATERIALIZED (
                SELECT Ordinal, Id, RunId, json_extract(Body,'$.Role') AS Role,
                    (SELECT json_extract(value,'$.Text') FROM json_each(Body,'$.Blocks')
                     WHERE json_type(value,'$.Text')='text' -- SQLite's own type name
                       AND (?4='' OR instr(json_extract(value,'$.Text'),?4)>0)
                     ORDER BY Key LIMIT 1) AS Excerpt,
                    coalesce(json_extract(Body,'$.Blocks[0].ToolCall.Name'),
                             json_extract(Body,'$.Blocks[0].ToolResult.Name'),'') AS Tool
                FROM window
            ), positions AS (
                SELECT Ordinal, Id, RunId, Role, excerpt, tool,
                    CASE WHEN ?4='' THEN 1 ELSE max(1,instr(excerpt,?4)-?6) END AS Start
                FROM excerpts
            )
            SELECT Ordinal, Id, RunId, Role, excerpt IS NOT NULL AS Matched,
                   coalesce(substr(excerpt,start,?5),substr(tool,1,?5)) AS Preview,
                   coalesce(start>1 OR length(excerpt)>start+?5-1,0) AS Clipped
            FROM positions ORDER BY Ordinal DESC",
        )
        .bind(Session)
        .bind(Before)
        .bind((ScanSize + 1) as i64)
        .bind(Text)
        .bind(Preview)
        .bind(MatchContext)
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?;

        let mut Items = Vec::new();
        let mut Before = None;
        for (Index, Row) in Rows.iter().take(ScanSize).enumerate() {
            let Ordinal = Row.get::<i64, _>("Ordinal").to_string();
            if Text.is_empty() || Row.get::<bool, _>("Matched") {
                Items.push(SessionHistoryItem {
                    Ordinal: Ordinal.clone(),
                    MessageId: Row.try_get("Id").map_err(Database)?,
                    RunId: Row.try_get("RunId").map_err(Database)?,
                    Role: Row.try_get("Role").map_err(Database)?,
                    Preview: Row.try_get("Preview").map_err(Database)?,
                    Truncated: Row.get("Clipped"),
                });
            }
            Before = (Index + 1 < Rows.len()).then_some(Ordinal);
            if Items.len() == PageSize {
                break;
            }
        }
        Ok(SessionHistoryPage {
            SessionId: Session.into(),
            Items,
            Before,
        })
    }
}
