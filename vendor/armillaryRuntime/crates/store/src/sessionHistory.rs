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
                SELECT ordinal, id, runId, body FROM messages
                WHERE sessionId=?1 AND ordinal < coalesce(?2, 9223372036854775807)
                ORDER BY ordinal DESC LIMIT ?3
            ), excerpts AS MATERIALIZED (
                SELECT ordinal, id, runId, json_extract(body,'$.role') AS role,
                    (SELECT json_extract(value,'$.text') FROM json_each(body,'$.blocks')
                     WHERE json_type(value,'$.text')='text'
                       AND (?4='' OR instr(json_extract(value,'$.text'),?4)>0)
                     ORDER BY key LIMIT 1) AS excerpt,
                    coalesce(json_extract(body,'$.blocks[0].toolCall.name'),
                             json_extract(body,'$.blocks[0].toolResult.name'),'') AS tool
                FROM window
            ), positions AS (
                SELECT ordinal, id, runId, role, excerpt, tool,
                    CASE WHEN ?4='' THEN 1 ELSE max(1,instr(excerpt,?4)-?6) END AS start
                FROM excerpts
            )
            SELECT ordinal, id, runId, role, excerpt IS NOT NULL AS matched,
                   coalesce(substr(excerpt,start,?5),substr(tool,1,?5)) AS preview,
                   coalesce(start>1 OR length(excerpt)>start+?5-1,0) AS clipped
            FROM positions ORDER BY ordinal DESC",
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
            let ordinal = row.get::<i64, _>("ordinal").to_string();
            if text.is_empty() || row.get::<bool, _>("matched") {
                items.push(SessionHistoryItem {
                    ordinal: ordinal.clone(),
                    messageId: row.try_get("id").map_err(database)?,
                    runId: row.try_get("runId").map_err(database)?,
                    role: row.try_get("role").map_err(database)?,
                    preview: row.try_get("preview").map_err(database)?,
                    truncated: row.get("clipped"),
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
