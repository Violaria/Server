//! Notion. Its search matches titles alone, so the Host keeps a copy of the
//! pages shared with a connection and searches that; this reads the pages.
use super::MarkdownSources::NoteSource;
use super::*;
use serde::{Deserialize, Serialize};
use std::time::Duration;

pub struct Notion {
    pub Transport: Arc<HttpTransport>,
}
const Version: &str = "2026-12-01";
/// Notion allows three requests a second on average.
const Pace: Duration = Duration::from_millis(350);
const AnswerLimit: Duration = Duration::from_secs(60);
/// How often a refused rate is waited out, and for how long at most.
const Attempts: usize = 5;
const WaitLimit: Duration = Duration::from_secs(120);
const AnswerBytes: usize = 16_777_216;
/// Pages of one answer, and answers of one listing.
const Listed: usize = 100;
const Listings: usize = 200;

/// What holds a page.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum NotionParent {
    /// A page or a table, by its ID.
    Entry(String),
    Block(String),
    Top,
}
/// A page, or a table whose rows are pages.
#[derive(Clone, Debug, PartialEq)]
pub struct NotionEntry {
    pub Id: String,
    pub Title: String,
    pub Edited: String,
    pub Parent: NotionParent,
    pub Page: bool,
    /// Whether a page is the row of a table, which has properties.
    pub Row: bool,
}

/// An ID as the Host writes it: 32 hexadecimal digits.
fn Identity(Value: &Value) -> Option<String> {
    let Id = Value.as_str()?.replace('-', "").to_ascii_lowercase();
    (Id.len() == 32 && Id.bytes().all(|Byte| Byte.is_ascii_hexdigit())).then_some(Id)
}
fn Parent(Value: &Value) -> NotionParent {
    let Kind = Value["type"].as_str().unwrap_or_default();
    let Id = Identity(&Value[Kind]);
    match (Kind, Id) {
        ("page_id" | "data_source_id", Some(Id)) => NotionParent::Entry(Id),
        ("block_id", Some(Id)) => NotionParent::Block(Id),
        _ => NotionParent::Top,
    }
}
fn RichText(Value: &Value) -> String {
    Value
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|Piece| Piece["plain_text"].as_str())
        .collect()
}
fn Entry(Value: &Value) -> Option<NotionEntry> {
    if Value["in_trash"] == true {
        return None;
    }
    let Page = match Value["object"].as_str()? {
        "page" => true,
        "data_source" => false,
        _ => return None,
    };
    let Title = if Page {
        Value["properties"]
            .as_object()
            .into_iter()
            .flat_map(|Properties| Properties.values())
            .find(|Property| Property["type"] == "title")
            .map(|Property| RichText(&Property["title"]))
            .unwrap_or_default()
    } else {
        RichText(&Value["title"])
    };
    Some(NotionEntry {
        Id: Identity(&Value["id"])?,
        Title,
        Edited: Value["last_edited_time"].as_str().unwrap_or("").into(),
        Parent: Parent(&Value[if Page { "parent" } else { "database_parent" }]),
        Page,
        Row: Value["parent"]["type"] == "data_source_id",
    })
}
/// The value of a page's property as text; none for a kind that has no text.
fn Property(Value: &Value) -> Option<String> {
    let Kind = Value["type"].as_str()?;
    let Value = &Value[Kind];
    let Named = |Value: &Value| Value["name"].as_str().map(str::to_owned);
    let Text = match Kind {
        "rich_text" => RichText(Value),
        "select" | "status" => Named(Value)?,
        "multi_select" | "people" => Value
            .as_array()?
            .iter()
            .filter_map(Named)
            .collect::<Vec<_>>()
            .join(", "),
        "date" => match Value["end"].as_str() {
            Some(End) => format!("{} – {End}", Value["start"].as_str()?),
            None => Value["start"].as_str()?.into(),
        },
        "number" => Value.as_number()?.to_string(),
        "url" | "email" | "phone_number" => Value.as_str()?.into(),
        "checkbox" => Value.as_bool()?.to_string(),
        "formula" => {
            let Result = &Value[Value["type"].as_str()?];
            Result
                .as_str()
                .map_or_else(|| Result.to_string(), str::to_owned)
        }
        _ => return None,
    };
    (!Text.trim().is_empty() && Text != "null").then_some(Text)
}
/// Notion's Markdown without the tags and attributes it adds.
fn Prose(Source: &str) -> String {
    let mut Text = String::with_capacity(Source.len());
    let mut Code = false;
    for Line in Source.lines() {
        if Line.trim_start().starts_with("```") {
            Code = !Code;
        } else if !Code {
            let Line = match Line.trim_end().rsplit_once(" {") {
                Some((Before, Attributes))
                    if Attributes.ends_with('}') && Attributes.contains("=\"") =>
                {
                    Before
                }
                _ => Line,
            };
            let Line = Untagged(Line);
            // A line of tags alone leaves nothing behind.
            if !Line.trim().is_empty() || Text.ends_with("\n\n") || Text.is_empty() {
                if Line.trim().is_empty() {
                    continue;
                }
                Text.push_str(&Line);
                Text.push('\n');
            } else {
                Text.push('\n');
            }
            continue;
        }
        Text.push_str(Line);
        Text.push('\n');
    }
    Text
}
fn Untagged(Line: &str) -> String {
    let mut Text = String::with_capacity(Line.len());
    let mut Rest = Line;
    while let Some(Start) = Rest.find('<') {
        let Tag = &Rest[Start + 1..];
        let Name = Tag.strip_prefix('/').unwrap_or(Tag);
        match Tag.find('>') {
            Some(End) if Name.starts_with(|Letter: char| Letter.is_ascii_alphabetic()) => {
                Text.push_str(&Rest[..Start]);
                if Tag.starts_with("/td") {
                    Text.push_str(" | ");
                }
                Rest = &Tag[End + 1..];
            }
            _ => {
                Text.push_str(&Rest[..=Start]);
                Rest = Tag;
            }
        }
    }
    Text.push_str(Rest);
    Text
}

impl Notion {
    /// One request. None tells that the connection does not see what it asks for.
    async fn Call(
        &self,
        Instance: &BackendInstance,
        Path: &str,
        Body: Option<&Value>,
    ) -> Result<Option<Value>> {
        let Endpoint = Instance.Endpoint.trim_end_matches('/');
        let Endpoint = Endpoint.strip_suffix("/v1").unwrap_or(Endpoint);
        let Endpoint = format!("{Endpoint}/v1/{Path}");
        let Secret = self.Transport.Secret(Instance).await?.ok_or_else(|| {
            Fault::New("Secret.Missing", "Notion needs the secret of a connection")
        })?;
        let mut Attempt = 0;
        loop {
            let Client = self.Transport.ClientFor(&Endpoint);
            let Request = match Body {
                Some(Body) => Client.post(&Endpoint).json(Body),
                None => Client.get(&Endpoint),
            };
            let Response = Request
                .bearer_auth(&Secret)
                .header("Notion-Version", Version)
                .timeout(AnswerLimit)
                .send()
                .await
                .map_err(|Error| {
                    crate::Transport::RequestFailure(
                        Error,
                        "Capability.Unavailable",
                        "Notion could not be reached",
                    )
                })?;
            let Status = Response.status();
            if Status.as_u16() == 404 {
                return Ok(None);
            }
            if [429, 529].contains(&Status.as_u16()) && Attempt < Attempts {
                Attempt += 1;
                let Wait = Response
                    .headers()
                    .get(reqwest::header::RETRY_AFTER)
                    .and_then(|Value| Value.to_str().ok()?.parse().ok())
                    .map_or(Duration::from_secs(1 << Attempt), Duration::from_secs);
                tokio::time::sleep(Wait.min(WaitLimit)).await;
                continue;
            }
            if !Status.is_success() {
                return Err(crate::Transport::ResponseFailure(
                    &Response,
                    &[401, 403, 429],
                    "Capability.Http",
                    "Notion refused the request",
                ));
            }
            let Bytes = BoundedBody(Response, AnswerBytes).await?;
            return serde_json::from_slice(&Bytes)
                .map(Some)
                .map_err(|_| InvalidOutput("Notion returned invalid JSON"));
        }
    }
    async fn Paced(
        &self,
        Instance: &BackendInstance,
        Path: &str,
        Body: Option<&Value>,
    ) -> Result<Option<Value>> {
        tokio::time::sleep(Pace).await;
        self.Call(Instance, Path, Body).await
    }
    /// Everything shared with the connection, and whether that is all of it.
    pub async fn List(&self, Instance: &BackendInstance) -> Result<(Vec<NotionEntry>, bool)> {
        let mut Entries = vec![];
        let mut Cursor: Option<String> = None;
        for _ in 0..Listings {
            let mut Body = json!({"page_size":Listed});
            if let Some(Cursor) = &Cursor {
                Body["start_cursor"] = json!(Cursor);
            }
            let Answer = self
                .Paced(Instance, "search", Some(&Body))
                .await?
                .ok_or_else(|| {
                    Fault::New("Capability.Http", "Notion has no search at this address")
                })?;
            let Results = Answer["results"]
                .as_array()
                .ok_or_else(|| InvalidOutput("Notion returned no list of pages"))?;
            Entries.extend(Results.iter().filter_map(Entry));
            if Answer["request_status"]["type"] == "incomplete" {
                return Ok((Entries, false));
            }
            Cursor = Answer["next_cursor"].as_str().map(str::to_owned);
            if Answer["has_more"] != true || Cursor.is_none() {
                return Ok((Entries, true));
            }
        }
        Ok((Entries, false))
    }
    /// What holds a block.
    pub async fn Block(&self, Instance: &BackendInstance, Id: &str) -> Result<NotionParent> {
        let Block = self.Paced(Instance, &format!("blocks/{Id}"), None).await?;
        Ok(Block.map_or(NotionParent::Top, |Block| Parent(&Block["parent"])))
    }
    /// A page as Markdown; none once it is no longer shared.
    pub async fn Read(
        &self,
        Instance: &BackendInstance,
        Page: &NotionEntry,
    ) -> Result<Option<String>> {
        let mut Text = String::new();
        if Page.Row {
            let Some(Row) = self
                .Paced(Instance, &format!("pages/{}", Page.Id), None)
                .await?
            else {
                return Ok(None);
            };
            for (Name, Value) in Row["properties"].as_object().into_iter().flatten() {
                if let Some(Value) = Property(Value) {
                    Text.push_str(&format!("{Name}: {Value}\n"));
                }
            }
            if !Text.is_empty() {
                Text.push('\n');
            }
        }
        let Path = format!("pages/{}/markdown", Page.Id);
        let Some(Answer) = self.Paced(Instance, &Path, None).await? else {
            return Ok(None);
        };
        Text.push_str(&Prose(
            Answer["markdown"]
                .as_str()
                .ok_or_else(|| InvalidOutput("Notion returned no Markdown"))?,
        ));
        Ok(Some(Text))
    }
}
#[async_trait::async_trait]
impl NoteSource for Notion {
    const Id: &'static str = "Notion";
    const Family: &'static str = "Notion";
    fn Instance(&self, Instance: &BackendInstance) -> Result<()> {
        self.Transport.ValidateInstance(Instance, &[])
    }
    async fn Reach(&self, Instance: &BackendInstance) -> Result<()> {
        tokio::time::timeout(
            crate::Transport::ProbeLimit,
            self.Call(Instance, "users/me", None),
        )
        .await
        .map_err(|_| Fault::New("Capability.Unavailable", "Notion did not answer in time"))?
        .map(|_| ())
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn AListingTellsPagesAndTablesAndWhatHoldsThem() {
        let Id = |Digit: &str| Digit.repeat(32);
        let Row = Entry(&json!({
            "object":"page","id":"11111111-1111-1111-1111-111111111111","last_edited_time":"2026-12-01T00:00:00.000Z",
            "in_trash":false,
            "parent":{"type":"data_source_id","data_source_id":"2".repeat(32),"database_id":"3".repeat(32)},
            "properties":{"Name":{"type":"title","title":[{"plain_text":"Back"},{"plain_text":"ups"}]}}
        }))
        .unwrap();
        assert_eq!((Row.Id, Row.Title.as_str()), (Id("1"), "Backups"));
        assert_eq!(Row.Parent, NotionParent::Entry(Id("2")));
        assert!(Row.Page && Row.Row);
        let Table = Entry(&json!({
            "object":"data_source","id":"2".repeat(32),"title":[{"plain_text":"Tasks"}],
            "parent":{"type":"database_id","database_id":"3".repeat(32)},
            "database_parent":{"type":"block_id","block_id":"4".repeat(32)}
        }))
        .unwrap();
        assert!(!Table.Page);
        assert_eq!(Table.Parent, NotionParent::Block(Id("4")));
        assert!(Entry(&json!({"object":"page","id":"../etc"})).is_none());
        assert!(Entry(&json!({"object":"page","id":"5".repeat(32),"in_trash":true})).is_none());
    }
    #[test]
    fn APageIsReadWithoutTagsOutsideItsCode() {
        assert_eq!(
            Prose(
                "# Title {color=\"blue\"}\n<callout icon=\"x\">\n\tKeep <b>this</b> if a < b\n</callout>\n```\n<kept>\n```\n<tr><td>a</td><td>b</td></tr>"
            ),
            "# Title\n\n\tKeep this if a < b\n\n```\n<kept>\n```\na | b | \n"
        );
        assert_eq!(
            Property(&json!({"type":"multi_select","multi_select":[{"name":"a"},{"name":"b"}]})),
            Some("a, b".into())
        );
        assert_eq!(Property(&json!({"type":"select","select":null})), None);
        assert_eq!(
            Property(&json!({"type":"number","number":3})),
            Some("3".into())
        );
    }
}
