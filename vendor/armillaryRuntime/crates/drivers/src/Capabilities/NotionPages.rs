//! Notion. Its search matches titles alone, so the Host keeps a copy of the
//! pages shared with a connection and searches that; this reads the pages.
use super::MarkdownSources::NoteSource;
use super::*;
use serde::{Deserialize, Serialize};
use std::time::Duration;

pub struct Notion {
    pub transport: Arc<HttpTransport>,
}
const VERSION: &str = "2026-12-01";
/// Notion allows three requests a second on average.
const PACE: Duration = Duration::from_millis(350);
const ANSWER_LIMIT: Duration = Duration::from_secs(60);
/// How often a refused rate is waited out, and for how long at most.
const ATTEMPTS: usize = 5;
const WAIT: Duration = Duration::from_secs(120);
const ANSWER_BYTES: usize = 16_777_216;
/// Pages of one answer, and answers of one listing.
const LISTED: usize = 100;
const LISTINGS: usize = 200;

/// What holds a page.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum NotionParent {
    /// A page or a table, by its ID.
    Entry(String),
    Block(String),
    Top,
}
/// A page, or a table whose rows are pages.
#[derive(Clone, Debug, PartialEq)]
pub struct NotionEntry {
    pub id: String,
    pub title: String,
    pub edited: String,
    pub parent: NotionParent,
    pub page: bool,
    /// Whether a page is the row of a table, which has properties.
    pub row: bool,
}

/// An ID as the Host writes it: 32 hexadecimal digits.
fn identity(value: &Value) -> Option<String> {
    let id = value.as_str()?.replace('-', "").to_ascii_lowercase();
    (id.len() == 32 && id.bytes().all(|byte| byte.is_ascii_hexdigit())).then_some(id)
}
fn parent(value: &Value) -> NotionParent {
    let kind = value["type"].as_str().unwrap_or_default();
    let id = identity(&value[kind]);
    match (kind, id) {
        ("page_id" | "data_source_id", Some(id)) => NotionParent::Entry(id),
        ("block_id", Some(id)) => NotionParent::Block(id),
        _ => NotionParent::Top,
    }
}
fn richText(value: &Value) -> String {
    value
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|piece| piece["plain_text"].as_str())
        .collect()
}
fn entry(value: &Value) -> Option<NotionEntry> {
    if value["in_trash"] == true {
        return None;
    }
    let page = match value["object"].as_str()? {
        "page" => true,
        "data_source" => false,
        _ => return None,
    };
    let title = if page {
        value["properties"]
            .as_object()
            .into_iter()
            .flat_map(|properties| properties.values())
            .find(|property| property["type"] == "title")
            .map(|property| richText(&property["title"]))
            .unwrap_or_default()
    } else {
        richText(&value["title"])
    };
    Some(NotionEntry {
        id: identity(&value["id"])?,
        title,
        edited: value["last_edited_time"].as_str().unwrap_or("").into(),
        parent: parent(&value[if page { "parent" } else { "database_parent" }]),
        page,
        row: value["parent"]["type"] == "data_source_id",
    })
}
/// The value of a page's property as text; none for a kind that has no text.
fn property(value: &Value) -> Option<String> {
    let kind = value["type"].as_str()?;
    let value = &value[kind];
    let named = |value: &Value| value["name"].as_str().map(str::to_owned);
    let text = match kind {
        "rich_text" => richText(value),
        "select" | "status" => named(value)?,
        "multi_select" | "people" => value
            .as_array()?
            .iter()
            .filter_map(named)
            .collect::<Vec<_>>()
            .join(", "),
        "date" => match value["end"].as_str() {
            Some(end) => format!("{} – {end}", value["start"].as_str()?),
            None => value["start"].as_str()?.into(),
        },
        "number" => value.as_number()?.to_string(),
        "url" | "email" | "phone_number" => value.as_str()?.into(),
        "checkbox" => value.as_bool()?.to_string(),
        "formula" => {
            let result = &value[value["type"].as_str()?];
            result
                .as_str()
                .map_or_else(|| result.to_string(), str::to_owned)
        }
        _ => return None,
    };
    (!text.trim().is_empty() && text != "null").then_some(text)
}
/// Notion's Markdown without the tags and attributes it adds.
fn prose(markdown: &str) -> String {
    let mut text = String::with_capacity(markdown.len());
    let mut code = false;
    for line in markdown.lines() {
        if line.trim_start().starts_with("```") {
            code = !code;
        } else if !code {
            let line = match line.trim_end().rsplit_once(" {") {
                Some((before, attributes))
                    if attributes.ends_with('}') && attributes.contains("=\"") =>
                {
                    before
                }
                _ => line,
            };
            let line = untagged(line);
            // A line of tags alone leaves nothing behind.
            if !line.trim().is_empty() || text.ends_with("\n\n") || text.is_empty() {
                if line.trim().is_empty() {
                    continue;
                }
                text.push_str(&line);
                text.push('\n');
            } else {
                text.push('\n');
            }
            continue;
        }
        text.push_str(line);
        text.push('\n');
    }
    text
}
fn untagged(line: &str) -> String {
    let mut text = String::with_capacity(line.len());
    let mut rest = line;
    while let Some(start) = rest.find('<') {
        let tag = &rest[start + 1..];
        let name = tag.strip_prefix('/').unwrap_or(tag);
        match tag.find('>') {
            Some(end) if name.starts_with(|letter: char| letter.is_ascii_alphabetic()) => {
                text.push_str(&rest[..start]);
                if tag.starts_with("/td") {
                    text.push_str(" | ");
                }
                rest = &tag[end + 1..];
            }
            _ => {
                text.push_str(&rest[..=start]);
                rest = tag;
            }
        }
    }
    text.push_str(rest);
    text
}

impl Notion {
    /// One request. None tells that the connection does not see what it asks for.
    async fn call(
        &self,
        instance: &BackendInstance,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Option<Value>> {
        let endpoint = instance.endpoint.trim_end_matches('/');
        let endpoint = endpoint.strip_suffix("/v1").unwrap_or(endpoint);
        let endpoint = format!("{endpoint}/v1/{path}");
        let secret = self.transport.secret(instance).await?.ok_or_else(|| {
            Fault::new("secret.missing", "Notion needs the secret of a connection")
        })?;
        let mut attempt = 0;
        loop {
            let client = self.transport.clientFor(&endpoint);
            let request = match body {
                Some(body) => client.post(&endpoint).json(body),
                None => client.get(&endpoint),
            };
            let response = request
                .bearer_auth(&secret)
                .header("Notion-Version", VERSION)
                .timeout(ANSWER_LIMIT)
                .send()
                .await
                .map_err(|error| {
                    crate::Transport::requestFailure(
                        error,
                        "capability.unavailable",
                        "Notion could not be reached",
                    )
                })?;
            let status = response.status();
            if status.as_u16() == 404 {
                return Ok(None);
            }
            if [429, 529].contains(&status.as_u16()) && attempt < ATTEMPTS {
                attempt += 1;
                let wait = response
                    .headers()
                    .get(reqwest::header::RETRY_AFTER)
                    .and_then(|value| value.to_str().ok()?.parse().ok())
                    .map_or(Duration::from_secs(1 << attempt), Duration::from_secs);
                tokio::time::sleep(wait.min(WAIT)).await;
                continue;
            }
            if !status.is_success() {
                return Err(crate::Transport::responseFailure(
                    &response,
                    &[401, 403, 429],
                    "capability.http",
                    "Notion refused the request",
                ));
            }
            let bytes = boundedBody(response, ANSWER_BYTES).await?;
            return serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|_| invalidOutput("Notion returned invalid JSON"));
        }
    }
    async fn paced(
        &self,
        instance: &BackendInstance,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Option<Value>> {
        tokio::time::sleep(PACE).await;
        self.call(instance, path, body).await
    }
    /// Everything shared with the connection, and whether that is all of it.
    pub async fn list(&self, instance: &BackendInstance) -> Result<(Vec<NotionEntry>, bool)> {
        let mut entries = vec![];
        let mut cursor: Option<String> = None;
        for _ in 0..LISTINGS {
            let mut body = json!({"page_size":LISTED});
            if let Some(cursor) = &cursor {
                body["start_cursor"] = json!(cursor);
            }
            let answer = self
                .paced(instance, "search", Some(&body))
                .await?
                .ok_or_else(|| {
                    Fault::new("capability.http", "Notion has no search at this address")
                })?;
            let results = answer["results"]
                .as_array()
                .ok_or_else(|| invalidOutput("Notion returned no list of pages"))?;
            entries.extend(results.iter().filter_map(entry));
            if answer["request_status"]["type"] == "incomplete" {
                return Ok((entries, false));
            }
            cursor = answer["next_cursor"].as_str().map(str::to_owned);
            if answer["has_more"] != true || cursor.is_none() {
                return Ok((entries, true));
            }
        }
        Ok((entries, false))
    }
    /// What holds a block.
    pub async fn block(&self, instance: &BackendInstance, id: &str) -> Result<NotionParent> {
        let block = self.paced(instance, &format!("blocks/{id}"), None).await?;
        Ok(block.map_or(NotionParent::Top, |block| parent(&block["parent"])))
    }
    /// A page as Markdown; none once it is no longer shared.
    pub async fn read(
        &self,
        instance: &BackendInstance,
        page: &NotionEntry,
    ) -> Result<Option<String>> {
        let mut text = String::new();
        if page.row {
            let Some(row) = self
                .paced(instance, &format!("pages/{}", page.id), None)
                .await?
            else {
                return Ok(None);
            };
            for (name, value) in row["properties"].as_object().into_iter().flatten() {
                if let Some(value) = property(value) {
                    text.push_str(&format!("{name}: {value}\n"));
                }
            }
            if !text.is_empty() {
                text.push('\n');
            }
        }
        let path = format!("pages/{}/markdown", page.id);
        let Some(answer) = self.paced(instance, &path, None).await? else {
            return Ok(None);
        };
        text.push_str(&prose(
            answer["markdown"]
                .as_str()
                .ok_or_else(|| invalidOutput("Notion returned no Markdown"))?,
        ));
        Ok(Some(text))
    }
}
#[async_trait::async_trait]
impl NoteSource for Notion {
    const ID: &'static str = "Notion";
    const FAMILY: &'static str = "notion";
    fn instance(&self, instance: &BackendInstance) -> Result<()> {
        self.transport.validateInstance(instance, &[])
    }
    async fn reach(&self, instance: &BackendInstance) -> Result<()> {
        tokio::time::timeout(
            crate::Transport::PROBE_LIMIT,
            self.call(instance, "users/me", None),
        )
        .await
        .map_err(|_| Fault::new("capability.unavailable", "Notion did not answer in time"))?
        .map(|_| ())
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn aListingTellsPagesAndTablesAndWhatHoldsThem() {
        let id = |digit: &str| digit.repeat(32);
        let row = entry(&json!({
            "object":"page","id":"11111111-1111-1111-1111-111111111111","last_edited_time":"2026-12-01T00:00:00.000Z",
            "in_trash":false,
            "parent":{"type":"data_source_id","data_source_id":"2".repeat(32),"database_id":"3".repeat(32)},
            "properties":{"Name":{"type":"title","title":[{"plain_text":"Back"},{"plain_text":"ups"}]}}
        }))
        .unwrap();
        assert_eq!((row.id, row.title.as_str()), (id("1"), "Backups"));
        assert_eq!(row.parent, NotionParent::Entry(id("2")));
        assert!(row.page && row.row);
        let table = entry(&json!({
            "object":"data_source","id":"2".repeat(32),"title":[{"plain_text":"Tasks"}],
            "parent":{"type":"database_id","database_id":"3".repeat(32)},
            "database_parent":{"type":"block_id","block_id":"4".repeat(32)}
        }))
        .unwrap();
        assert!(!table.page);
        assert_eq!(table.parent, NotionParent::Block(id("4")));
        assert!(entry(&json!({"object":"page","id":"../etc"})).is_none());
        assert!(entry(&json!({"object":"page","id":"5".repeat(32),"in_trash":true})).is_none());
    }
    #[test]
    fn aPageIsReadWithoutTagsOutsideItsCode() {
        assert_eq!(
            prose(
                "# Title {color=\"blue\"}\n<callout icon=\"x\">\n\tKeep <b>this</b> if a < b\n</callout>\n```\n<kept>\n```\n<tr><td>a</td><td>b</td></tr>"
            ),
            "# Title\n\n\tKeep this if a < b\n\n```\n<kept>\n```\na | b | \n"
        );
        assert_eq!(
            property(&json!({"type":"multi_select","multi_select":[{"name":"a"},{"name":"b"}]})),
            Some("a, b".into())
        );
        assert_eq!(property(&json!({"type":"select","select":null})), None);
        assert_eq!(
            property(&json!({"type":"number","number":3})),
            Some("3".into())
        );
    }
}
