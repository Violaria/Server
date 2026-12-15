//! Confluence, in Atlassian's cloud or on a server of one's own: a search in
//! CQL, which returns the pages it found with their text.
use super::WikiText::{Excerpt, Terms};
use super::*;
use scraper::{ElementRef, Html};

pub struct Confluence {
    pub Transport: Arc<HttpTransport>,
}
/// Characters of a query one search takes.
const QueryCharacters: usize = 300;
/// Words the second search of a question looks for.
const QueryWords: usize = 8;
/// Pages one search returns with their text.
const Pages: u64 = 25;
/// Spaces listed when a service is probed.
const SpacePageSize: &str = "250";
/// Elements nested deeper than this are read as plain text.
const Depth: usize = 128;

/// The address that requests start from, and whether it is Atlassian's cloud,
/// whose sites keep Confluence under `/wiki`.
fn Site(Endpoint: &str) -> Result<(String, bool)> {
    let Host = url::Url::parse(Endpoint)
        .ok()
        .and_then(|Url| Url.host_str().map(str::to_owned))
        .ok_or_else(|| Fault::New("Instance.Endpoint", "Endpoint URL is invalid"))?;
    let Cloud = Host.ends_with(".atlassian.net") || Host == "api.atlassian.com";
    let Endpoint = Endpoint.trim_end_matches('/');
    Ok(if Cloud && !Endpoint.ends_with("/wiki") {
        (format!("{Endpoint}/wiki"), true)
    } else {
        (Endpoint.to_owned(), Cloud)
    })
}
/// Text as CQL's search reads it: words, without the signs its syntax gives a
/// meaning.
fn Plain(Query: &str) -> String {
    let Words: String = Query
        .chars()
        .take(QueryCharacters)
        .map(|Character| {
            if Character.is_alphanumeric() || "-_'.".contains(Character) {
                Character
            } else {
                ' '
            }
        })
        .collect();
    Words
        .split_whitespace()
        .map(|Word| Word.trim_matches(['-', '\'', '.']))
        .filter(|Word| !Word.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}
/// A search for pages that name every one of `texts` words, or any of them.
fn Search(Resolved: &ResolvedCapability, Texts: &[&str], Limit: u64) -> Result<String> {
    let Named = Texts
        .iter()
        .map(|Text| format!("text ~ \"{Text}\""))
        .collect::<Vec<_>>()
        .join(" or ");
    let mut Cql = format!("type in (page, blogpost) and ({Named})");
    if let Some(Spaces) = Resolved.Binding.Parameters["Spaces"].as_array() {
        let Keys: Vec<_> = Spaces
            .iter()
            .filter_map(Value::as_str)
            .map(|Key| format!("\"{Key}\""))
            .collect();
        Cql.push_str(&format!(" and space in ({})", Keys.join(", ")));
    }
    let (Site, _) = Site(&Resolved.Instance.Endpoint)?;
    url::Url::parse_with_params(
        &format!("{Site}/rest/api/content/search"),
        &[
            ("cql", Cql.as_str()),
            ("limit", &Limit.min(Pages).to_string()),
            ("expand", "space,body.view"),
        ],
    )
    .map(String::from)
    .map_err(|_| Fault::New("Instance.Endpoint", "Endpoint URL is invalid"))
}
fn Results(Answer: &Value) -> &[Value] {
    Answer["results"].as_array().map_or(&[], Vec::as_slice)
}

/// The text of a page's markup: headings marked as in Markdown, one line for
/// each paragraph, item and table row.
pub(super) fn Prose(Markup: &str) -> String {
    let mut Text = String::new();
    Write(
        Html::parse_fragment(Markup).root_element(),
        &mut Text,
        Place::default(),
    );
    Text.trim().to_owned()
}
#[derive(Clone, Copy, Default)]
struct Place {
    Depth: usize,
    /// Within a table cell, whose paragraphs share the row's line.
    Cell: bool,
    Preformatted: bool,
}
fn Write(Element: ElementRef, Text: &mut String, mut Place: Place) {
    let Name = Element.value().name();
    if matches!(Name, "script" | "style") {
        return;
    }
    Place.Depth += 1;
    Place.Preformatted |= Name == "pre";
    let Cell = matches!(Name, "td" | "th");
    let Block = matches!(
        Name,
        "p" | "div"
            | "section"
            | "blockquote"
            | "pre"
            | "ul"
            | "ol"
            | "li"
            | "table"
            | "tr"
            | "br"
            | "hr"
            | "h1"
            | "h2"
            | "h3"
            | "h4"
            | "h5"
            | "h6"
    );
    if Block {
        Line(Text, Place.Cell);
    }
    match Name {
        "li" if !Place.Cell => Text.push_str("- "),
        "h1" | "h2" | "h3" | "h4" | "h5" | "h6" if !Place.Cell => {
            let Level = Name[1..].parse().unwrap_or(1);
            Text.push_str(&"#".repeat(Level));
            Text.push(' ');
        }
        _ => {}
    }
    Place.Cell |= Cell;
    if Place.Depth > Depth {
        for Piece in Element.text() {
            Words(Text, Piece, Place);
        }
    } else {
        for Child in Element.children() {
            if let Some(Piece) = Child.value().as_text() {
                Words(Text, Piece, Place);
            } else if let Some(Child) = ElementRef::wrap(Child) {
                Write(Child, Text, Place);
            }
        }
    }
    if Cell {
        // A paragraph that closed inside the cell already left a space.
        Text.truncate(Text.trim_end_matches(' ').len());
        Text.push_str(" | ");
    } else if Block {
        Line(Text, Place.Cell);
    }
}
fn Words(Text: &mut String, Piece: &str, Place: Place) {
    if Place.Preformatted && !Place.Cell {
        Text.push_str(Piece);
        return;
    }
    for (Index, Word) in Piece.split_whitespace().enumerate() {
        let Apart = Index > 0 || Piece.starts_with(char::is_whitespace);
        if Apart && !Text.is_empty() && !Text.ends_with(char::is_whitespace) {
            Text.push(' ');
        }
        Text.push_str(Word);
    }
    if Piece.ends_with(char::is_whitespace)
        && !Text.is_empty()
        && !Text.ends_with(char::is_whitespace)
    {
        Text.push(' ');
    }
}
/// Ends a line that holds more than the mark it began with.
fn Line(Text: &mut String, Cell: bool) {
    if Text.is_empty() || Text.ends_with('\n') {
        return;
    }
    if Cell {
        if !Text.ends_with(' ') {
            Text.push(' ');
        }
        return;
    }
    let Last = Text
        .rsplit('\n')
        .next()
        .expect("split always yields at least one field");
    if Last == "- " || (Last.ends_with("# ") && Last.trim_end().chars().all(|Sign| Sign == '#')) {
        return;
    }
    Text.truncate(Text.trim_end().len());
    Text.push('\n');
}
fn Heading(Line: &str) -> bool {
    Line.starts_with('#')
}

impl Provider for Confluence {
    const Id: &'static str = "Confluence";
    const Capability: &'static str = "Text.Retrieve";
    const Family: &'static str = "Confluence";
    const Model: bool = false;
    const Reads: bool = true;
    /// 401 and 403 refuse a credential, 429 a rate.
    const Refusals: &'static [u16] = &[401, 403, 429];
    fn Transport(&self) -> &HttpTransport {
        &self.Transport
    }
    /// A secret with a colon is a cloud account and its API token, any other
    /// the personal access token of a server.
    fn Authorize(
        &self,
        Request: reqwest::RequestBuilder,
        Secret: String,
    ) -> reqwest::RequestBuilder {
        match Secret.split_once(':') {
            Some((Account, Token)) => Request.basic_auth(Account, Some(Token)),
            None => Request.bearer_auth(Secret),
        }
    }
    fn ProbeEndpoint(&self, Instance: &BackendInstance) -> Option<String> {
        let (Site, Cloud) = Site(&Instance.Endpoint).ok()?;
        let Path = if Cloud {
            "api/v2/spaces"
        } else {
            "rest/api/space"
        };
        Some(format!("{Site}/{Path}?limit={SpacePageSize}"))
    }
    /// The spaces people share; those of one person are left out.
    fn Collections(&self, Body: &Value) -> Vec<Value> {
        Results(Body)
            .iter()
            .filter(|Space| Space["type"] != "personal")
            .filter_map(|Space| {
                let Key = Space["key"].as_str()?;
                Some(json!({"Id":Key,"Name":Space["name"].as_str().unwrap_or(Key)}))
            })
            .collect()
    }
    fn Parameters(&self, Parameters: &serde_json::Map<String, Value>) -> Result<()> {
        for (Key, Value) in Parameters {
            let Valid = match Key.as_str() {
                "Spaces" => Value.as_array().is_some_and(|Items| {
                    (1..=64).contains(&Items.len())
                        && Items.iter().all(|Key| {
                            BoundedText(Key, 255)
                                && Key.as_str().is_some_and(|Key| {
                                    Key.bytes().all(|Byte| {
                                        Byte.is_ascii_alphanumeric() || b"~_.-".contains(&Byte)
                                    })
                                })
                        })
                }),
                _ => KnowledgeParameter(Key, Value),
            };
            if !Valid {
                return Err(UnsupportedParameter(Key));
            }
        }
        Ok(())
    }
    fn Request(
        &self,
        Resolved: &ResolvedCapability,
        _Model: &str,
        Input: &Value,
    ) -> Result<(String, Value)> {
        let (Query, Limit) = Retrieval(Input, &Resolved.Binding.Parameters)?;
        let Query = Plain(Query);
        if Query.is_empty() {
            return Err(InvalidInput("The query names nothing to search for"));
        }
        Ok((Search(Resolved, &[&Query], Limit)?, json!({})))
    }
    /// A search asks for every word; one that finds nothing is made once more
    /// for any of the words that matter.
    fn Next(
        &self,
        Resolved: &ResolvedCapability,
        Input: &Value,
        Answers: &[Value],
    ) -> Result<Option<(String, Value)>> {
        let (Query, Limit) = Retrieval(Input, &Resolved.Binding.Parameters)?;
        if Answers.len() != 1 || !Results(&Answers[0]).is_empty() {
            return Ok(None);
        }
        let Query = Plain(Query);
        let Kept = match Terms(&Query) {
            Some(Explicit) => Explicit,
            // Use the original query when there are no extractable terms.
            None => Query.clone(),
        };
        let Words: Vec<_> = Kept.split_whitespace().take(QueryWords).collect();
        if Words == [Query.as_str()] {
            return Ok(None);
        }
        Ok(Some((Search(Resolved, &Words, Limit)?, json!({}))))
    }
    fn Usage(&self, _Body: &Value) -> Value {
        json!({})
    }
    fn Output(
        &self,
        Resolved: &ResolvedCapability,
        Input: &Value,
        Body: &Value,
    ) -> Result<(Value, Value)> {
        let (Query, Limit) = Retrieval(Input, &Resolved.Binding.Parameters)?;
        // The answers of both searches, when there were two.
        let Answer = Body
            .as_array()
            .and_then(|Answers| Answers.last())
            .unwrap_or(Body);
        if !Answer["results"].is_array() {
            return Err(InvalidOutput("Confluence returned no list of pages"));
        }
        let Base = match Answer["_links"]["base"].as_str() {
            Some(Base) => Base.to_owned(),
            None => Site(&Resolved.Instance.Endpoint)?.0,
        };
        let Passages: Vec<_> = Results(Answer)
            .iter()
            .take(Limit as usize)
            .filter_map(|Page| {
                let Text = Prose(Page["body"]["view"]["value"].as_str()?);
                let (Content, Partial) = Excerpt(&Text, Query, Heading);
                let Link = Page["_links"]["webui"]
                    .as_str()
                    .map(|Path| format!("{Base}{Path}"));
                let mut Value = Passage(
                    &Content,
                    Page["title"].as_str(),
                    Page["space"]["name"].as_str(),
                    Link.as_deref(),
                    None,
                )?;
                if Partial {
                    Value["Truncated"] = json!(true);
                }
                Some(Value)
            })
            .collect();
        let Summary = json!({"Passages":Passages.len()});
        Ok((json!({"Passages":Passages}), Summary))
    }
}
ImplementCapabilityDriver!(
    Confluence,
    KnowledgeSource,
    ArmillaryServerPorts::Gateway::Accounting::OpaqueUsage
);

#[cfg(test)]
mod Tests {
    use super::*;
    use std::collections::BTreeMap;

    fn Resolved(Endpoint: &str, Parameters: Value) -> ResolvedCapability {
        serde_json::from_value(json!({
            "Capability":{"Id":"Text.Retrieve","Revision":1,"Version":"1.0.0","InputSchema":{"type":"object"},"OutputSchema":{"type":"object"},"ParametersSchema":{"type":"object"},"Streaming":false,"SideEffect":"None"},
            "Binding":{"Id":"Wiki","Revision":1,"Capability":{"Id":"Text.Retrieve"},"Instance":{"Id":"i"},"Parameters":Parameters,"TimeoutSeconds":5,"MaxOutputBytes":65536},
            "Instance":{"Id":"i","Revision":1,"Driver":"Confluence","Endpoint":Endpoint,"ResourceGroup":"g","MaxConcurrency":1,"Parameters":{}},
            "DriverDigest":"0".repeat(64)
        }))
        .unwrap()
    }
    fn Driver() -> Confluence {
        Confluence {
            Transport: Arc::new(HttpTransport::New(BTreeMap::new()).unwrap()),
        }
    }
    fn Cql(Address: &str) -> String {
        url::Url::parse(Address)
            .unwrap()
            .query_pairs()
            .find(|(Key, _)| Key == "cql")
            .unwrap()
            .1
            .into_owned()
    }

    #[test]
    fn AQueryIsSearchedInTheSpacesOfABaseAndCannotLeaveItsQuotes() {
        let Base = Resolved(
            "https://x.atlassian.net",
            json!({"Spaces":["OPS","~me"],"Limit":3}),
        );
        Validate(&Driver(), &Base).unwrap();
        let (Url, _) = Request(&Driver(), &Base, &json!({"Query":"a\" or space = \"HR"})).unwrap();
        assert!(Url.starts_with("https://x.atlassian.net/wiki/rest/api/content/search?"));
        assert!(Url.contains("limit=3"));
        assert_eq!(
            Cql(&Url),
            "type in (page, blogpost) and (text ~ \"a or space HR\") and space in (\"OPS\", \"~me\")"
        );
        for Spaces in [json!([]), json!(["a\""]), json!("OPS")] {
            assert!(Validate(&Driver(), &Resolved("http://w", json!({"Spaces":Spaces}))).is_err());
        }
        assert!(Request(&Driver(), &Base, &json!({"Query":"\"?!"})).is_err());
    }
    #[test]
    fn AQuestionThatFindsNothingIsSearchedOnceMoreByItsWords() {
        let Base = Resolved("http://w/confluence/", json!({}));
        let Input = json!({"Query":"备份的策略是什么？"});
        let Empty = json!({"results":[]});
        let (Url, _) = Driver()
            .Next(&Base, &Input, std::slice::from_ref(&Empty))
            .unwrap()
            .unwrap();
        assert!(Url.starts_with("http://w/confluence/rest/api/content/search?"));
        assert!(Cql(&Url).contains("(text ~ \"备份\" or text ~ \"策略\")"));
        assert!(
            Driver()
                .Next(&Base, &Input, &[Empty.clone(), Empty.clone()])
                .unwrap()
                .is_none()
        );
        assert!(
            Driver()
                .Next(
                    &Base,
                    &json!({"Query":"备份"}),
                    std::slice::from_ref(&Empty)
                )
                .unwrap()
                .is_none()
        );
        let (Data, _) = Driver()
            .Output(&Base, &Input, &json!([Empty, Empty]))
            .unwrap();
        assert_eq!(Data, json!({"Passages":[]}));
    }
    #[test]
    fn ThePagesOfAnAnswerBecomePassagesOfPlainText() {
        let Base = Resolved("https://x.atlassian.net/wiki", json!({}));
        let Answer = json!({"results":[{
            "title":"Backups","space":{"name":"Operations"},"_links":{"webui":"/spaces/OPS/pages/1"},
            "body":{"view":{"value":"<h1>Daily</h1><p>Runs at <b>03:00</b>.</p><ul><li><p>GitLab</p></li></ul><table><tr><td><p>a</p></td><td>b</td></tr></table>"}}
        }],"_links":{"base":"https://x.atlassian.net/wiki"}});
        let (Data, _) = Driver()
            .Output(&Base, &json!({"Query":"backups"}), &Answer)
            .unwrap();
        assert_eq!(
            Data,
            json!({"Passages":[{
                "Text":"# Daily\nRuns at 03:00.\n- GitLab\na | b |",
                "Title":"Backups","Location":"Operations",
                "Url":"https://x.atlassian.net/wiki/spaces/OPS/pages/1"
            }]})
        );
    }
}
