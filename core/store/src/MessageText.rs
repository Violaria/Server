//! The visible text of Session messages, searchable across Sessions: what a
//! person wrote and what an Agent replied. Notices the Host delivered, hook
//! messages, tool records and anonymous Sessions are not indexed.
use super::*;
use ArmillaryServerPorts::{Hooks, MemoryCapture};

/// Characters of one match returned to the model.
const MatchCharacters: usize = 600;

/// The text of a message history search finds, or nothing.
fn Searchable(Message: &Message) -> Option<String> {
    let Spoken = match Message.Role.as_str() {
        "User" => !MemoryCapture::Delivered(Message),
        "Assistant" => true,
        _ => false,
    };
    if !Spoken || Hooks::WroteMessage(Message) {
        return None;
    }
    let Text = Message
        .Blocks
        .iter()
        .filter(|Block| Block.Kind == "Text")
        .filter_map(|Block| Block.Text.as_deref())
        .filter(|Text| !Text.trim().is_empty())
        .collect::<Vec<_>>()
        .join("\n\n");
    (!Text.is_empty()).then_some(Text)
}

/// Indexes a committed message of a Session that is not anonymous.
pub(super) async fn IndexTransaction(
    Transaction: &mut Transaction<'_, Sqlite>,
    Session: &str,
    Message: &Message,
) -> Result<()> {
    let Some(Text) = Searchable(Message) else {
        return Ok(());
    };
    sqlx::query("INSERT INTO MessageText(Text,SessionId,MessageId) SELECT ?,Id,? FROM Sessions WHERE Id=? AND NOT Anonymous")
        .bind(Text)
        .bind(&Message.Id)
        .bind(Session)
        .execute(&mut **Transaction)
        .await
        .map_err(Database)?;
    Ok(())
}

/// Schema step 49: indexes the messages committed before the index existed.
pub(super) async fn Backfill(Transaction: &mut Transaction<'_, Sqlite>) -> sqlx::Result<()> {
    let Rows = sqlx::query("SELECT m.SessionId,m.Body FROM Messages m JOIN Sessions s ON s.Id=m.SessionId WHERE NOT s.Anonymous AND json_extract(m.Body,'$.Role') IN ('User','Assistant') ORDER BY m.Ordinal")
        .fetch_all(&mut **Transaction)
        .await?;
    for Row in Rows {
        let Ok(Message) = serde_json::from_str::<Message>(Row.get("Body")) else {
            continue;
        };
        if let Some(Text) = Searchable(&Message) {
            sqlx::query("INSERT INTO MessageText(Text,SessionId,MessageId) VALUES(?,?,?)")
                .bind(Text)
                .bind(Row.get::<String, _>("SessionId"))
                .bind(&Message.Id)
                .execute(&mut **Transaction)
                .await?;
        }
    }
    Ok(())
}

/// A query in the FTS5 syntax that matches any word of `Query` as a phrase;
/// bm25 ranks the texts that contain more of them first. The trigram
/// tokenizer matches a phrase of three or more characters inside any text; a
/// query of shorter words only is matched with `LIKE`, any of them.
fn Phrases(Query: &str) -> (Option<String>, Vec<String>) {
    let mut Long = Vec::new();
    let mut Short = Vec::new();
    for Word in Query.split_whitespace() {
        if Word.chars().count() >= 3 {
            Long.push(format!("\"{}\"", Word.replace('"', "\"\"")));
        } else {
            Short.push(Word.to_owned());
        }
    }
    if Long.is_empty() {
        (None, Short)
    } else {
        (Some(Long.join(" OR ")), Vec::new())
    }
}

fn Excerpt(Text: &str, Query: &str) -> String {
    let Lower = Text.to_lowercase();
    let At = Query
        .split_whitespace()
        .filter_map(|Word| Lower.find(&Word.to_lowercase()))
        .min()
        .unwrap_or(0);
    let Start = Text[..At]
        .char_indices()
        .rev()
        .nth(MatchCharacters / 4)
        .map_or(0, |(Index, _)| Index);
    let Body: String = Text[Start..].chars().take(MatchCharacters).collect();
    let Prefix = if Start > 0 { "…" } else { "" };
    let Suffix = if Text[Start..].chars().count() > MatchCharacters {
        "…"
    } else {
        ""
    };
    format!("{Prefix}{Body}{Suffix}")
}

impl Store {
    /// Searches the user messages and Agent replies of the other Sessions of
    /// `workspace`, best matches first.
    pub async fn SearchHistory(
        &self,
        Workspace: &str,
        CurrentSession: &str,
        Query: &str,
        Limit: usize,
    ) -> Result<HistorySearchResult> {
        let (Match, Short) = Phrases(Query);
        let mut Sql = String::from(
            "SELECT t.SessionId,t.MessageId,t.Text,s.Name,m.Body,r.CreatedAt,json_extract(r.Snapshot,'$.Recipe.Id') AS Agent FROM MessageText t JOIN Sessions s ON s.Id=t.SessionId JOIN Messages m ON m.Id=t.MessageId JOIN Runs r ON r.Id=m.RunId WHERE s.WorkspaceId=? AND s.Id<>? AND NOT s.Anonymous",
        );
        if Match.is_some() {
            Sql.push_str(" AND MessageText MATCH ?");
        }
        if !Short.is_empty() {
            let Any = vec!["t.Text LIKE ? ESCAPE '\\'"; Short.len()].join(" OR ");
            Sql.push_str(&format!(" AND ({Any})"));
        }
        Sql.push_str(if Match.is_some() {
            " ORDER BY bm25(MessageText), r.CreatedAt DESC LIMIT ?"
        } else {
            " ORDER BY r.CreatedAt DESC LIMIT ?"
        });
        let mut Statement = sqlx::query(&Sql).bind(Workspace).bind(CurrentSession);
        if let Some(Match) = &Match {
            Statement = Statement.bind(Match);
        }
        for Word in &Short {
            let Escaped = Word
                .replace('\\', "\\\\")
                .replace('%', "\\%")
                .replace('_', "\\_");
            Statement = Statement.bind(format!("%{Escaped}%"));
        }
        let Rows = Statement
            .bind(Limit as i64)
            .fetch_all(&self.Pool)
            .await
            .map_err(Database)?;
        let mut Matches = Vec::new();
        for Row in Rows {
            let Message: Message = Decode(Row.get("Body"))?;
            let User = Message.Role == "User";
            Matches.push(HistorySearchMatch {
                SessionId: Row.get("SessionId"),
                SessionName: Row.get::<Option<String>, _>("Name"),
                MessageId: Row.get("MessageId"),
                Speaker: if User { "User" } else { "Agent" }.into(),
                Agent: if User { None } else { Row.get("Agent") },
                At: Row.get::<String, _>("CreatedAt"),
                Text: Excerpt(Row.get("Text"), Query),
            });
        }
        Ok(HistorySearchResult { Matches })
    }
}
