use super::*;

const PAGE_SIZE: usize = 40;
const SCAN_SIZE: usize = 128;
const PREVIEW: i64 = 320;
const MATCH_CONTEXT: i64 = 72;

impl Store {
    /// Scan one fixed window of stored messages. The cursor progresses even
    /// when the window has few or no matching text blocks.
    pub async fn sessionHistory(
        &self,
        session: &str,
        before: Option<i64>,
        text: &str,
    ) -> Result<SessionHistoryPage> {
        let rows = sqlx::query(
            "WITH window AS MATERIALIZED (
                SELECT Ordinal, Id, RunId, Body FROM Messages
                WHERE SessionId=?1 AND Ordinal < coalesce(?2, 9223372036854775807)
                ORDER BY Ordinal DESC LIMIT ?3
            ), excerpts AS MATERIALIZED (
                SELECT Ordinal, Id, RunId, json_extract(Body,'$.role') AS Role,
                    (SELECT json_extract(value,'$.text') FROM json_each(Body,'$.blocks')
                     WHERE json_type(value,'$.text')='text'
                       AND (?4='' OR instr(json_extract(value,'$.text'),?4)>0)
                     ORDER BY Key LIMIT 1) AS Excerpt,
                    coalesce(json_extract(Body,'$.blocks[0].toolCall.name'),
                             json_extract(Body,'$.blocks[0].toolResult.name'),'') AS Tool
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
        .bind(session)
        .bind(before)
        .bind((SCAN_SIZE + 1) as i64)
        .bind(text)
        .bind(PREVIEW)
        .bind(MATCH_CONTEXT)
        .fetch_all(&self.pool)
        .await
        .map_err(database)?;

        let mut items = Vec::new();
        let mut before = None;
        for (index, row) in rows.iter().take(SCAN_SIZE).enumerate() {
            let ordinal = row.get::<i64, _>("Ordinal").to_string();
            if text.is_empty() || row.get::<bool, _>("Matched") {
                items.push(SessionHistoryItem {
                    ordinal: ordinal.clone(),
                    messageId: row.try_get("Id").map_err(database)?,
                    runId: row.try_get("RunId").map_err(database)?,
                    role: row.try_get("Role").map_err(database)?,
                    preview: row.try_get("Preview").map_err(database)?,
                    truncated: row.get("Clipped"),
                });
            }
            before = (index + 1 < rows.len()).then_some(ordinal);
            if items.len() == PAGE_SIZE {
                break;
            }
        }
        Ok(SessionHistoryPage {
            sessionId: session.into(),
            items,
            before,
        })
    }
}
