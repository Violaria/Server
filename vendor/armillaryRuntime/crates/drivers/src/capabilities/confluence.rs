//! Confluence, in Atlassian's cloud or on a server of one's own: a search in
//! CQL, which returns the pages it found with their text.
use super::wikiText::{excerpt, terms};
use super::*;
use scraper::{ElementRef, Html};

pub struct Confluence {
    pub transport: Arc<HttpTransport>,
}
/// Characters of a query one search takes.
const QUERY_CHARACTERS: usize = 300;
/// Words the second search of a question looks for.
const QUERY_WORDS: usize = 8;
/// Pages one search returns with their text.
const PAGES: u64 = 25;
/// Spaces listed when a service is probed.
const SPACES: &str = "250";
/// Elements nested deeper than this are read as plain text.
const DEPTH: usize = 128;

/// The address that requests start from, and whether it is Atlassian's cloud,
/// whose sites keep Confluence under `/wiki`.
fn site(endpoint: &str) -> Result<(String, bool)> {
    let host = url::Url::parse(endpoint)
        .ok()
        .and_then(|url| url.host_str().map(str::to_owned))
        .ok_or_else(|| Fault::new("instance.endpoint", "Endpoint URL is invalid"))?;
    let cloud = host.ends_with(".atlassian.net") || host == "api.atlassian.com";
    let endpoint = endpoint.trim_end_matches('/');
    Ok(if cloud && !endpoint.ends_with("/wiki") {
        (format!("{endpoint}/wiki"), true)
    } else {
        (endpoint.to_owned(), cloud)
    })
}
/// Text as CQL's search reads it: words, without the signs its syntax gives a
/// meaning.
fn plain(query: &str) -> String {
    let words: String = query
        .chars()
        .take(QUERY_CHARACTERS)
        .map(|character| {
            if character.is_alphanumeric() || "-_'.".contains(character) {
                character
            } else {
                ' '
            }
        })
        .collect();
    words
        .split_whitespace()
        .map(|word| word.trim_matches(['-', '\'', '.']))
        .filter(|word| !word.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}
/// A search for pages that name every one of `texts` words, or any of them.
fn search(resolved: &ResolvedCapability, texts: &[&str], limit: u64) -> Result<String> {
    let named = texts
        .iter()
        .map(|text| format!("text ~ \"{text}\""))
        .collect::<Vec<_>>()
        .join(" or ");
    let mut cql = format!("type in (page, blogpost) and ({named})");
    if let Some(spaces) = resolved.binding.parameters["spaces"].as_array() {
        let keys: Vec<_> = spaces
            .iter()
            .filter_map(Value::as_str)
            .map(|key| format!("\"{key}\""))
            .collect();
        cql.push_str(&format!(" and space in ({})", keys.join(", ")));
    }
    let (site, _) = site(&resolved.instance.endpoint)?;
    url::Url::parse_with_params(
        &format!("{site}/rest/api/content/search"),
        &[
            ("cql", cql.as_str()),
            ("limit", &limit.min(PAGES).to_string()),
            ("expand", "space,body.view"),
        ],
    )
    .map(String::from)
    .map_err(|_| Fault::new("instance.endpoint", "Endpoint URL is invalid"))
}
fn results(answer: &Value) -> &[Value] {
    answer["results"].as_array().map_or(&[], Vec::as_slice)
}

/// The text of a page's markup: headings marked as in Markdown, one line for
/// each paragraph, item and table row.
fn prose(markup: &str) -> String {
    let mut text = String::new();
    write(
        Html::parse_fragment(markup).root_element(),
        &mut text,
        Place::default(),
    );
    text.trim().to_owned()
}
#[derive(Clone, Copy, Default)]
struct Place {
    depth: usize,
    /// Within a table cell, whose paragraphs share the row's line.
    cell: bool,
    preformatted: bool,
}
fn write(element: ElementRef, text: &mut String, mut place: Place) {
    let name = element.value().name();
    if matches!(name, "script" | "style") {
        return;
    }
    place.depth += 1;
    place.preformatted |= name == "pre";
    let cell = matches!(name, "td" | "th");
    let block = matches!(
        name,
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
    if block {
        line(text, place.cell);
    }
    match name {
        "li" if !place.cell => text.push_str("- "),
        "h1" | "h2" | "h3" | "h4" | "h5" | "h6" if !place.cell => {
            let level = name[1..].parse().unwrap_or(1);
            text.push_str(&"#".repeat(level));
            text.push(' ');
        }
        _ => {}
    }
    place.cell |= cell;
    if place.depth > DEPTH {
        for piece in element.text() {
            words(text, piece, place);
        }
    } else {
        for child in element.children() {
            if let Some(piece) = child.value().as_text() {
                words(text, piece, place);
            } else if let Some(child) = ElementRef::wrap(child) {
                write(child, text, place);
            }
        }
    }
    if cell {
        // A paragraph that closed inside the cell already left a space.
        text.truncate(text.trim_end_matches(' ').len());
        text.push_str(" | ");
    } else if block {
        line(text, place.cell);
    }
}
fn words(text: &mut String, piece: &str, place: Place) {
    if place.preformatted && !place.cell {
        text.push_str(piece);
        return;
    }
    for (index, word) in piece.split_whitespace().enumerate() {
        let apart = index > 0 || piece.starts_with(char::is_whitespace);
        if apart && !text.is_empty() && !text.ends_with(char::is_whitespace) {
            text.push(' ');
        }
        text.push_str(word);
    }
    if piece.ends_with(char::is_whitespace)
        && !text.is_empty()
        && !text.ends_with(char::is_whitespace)
    {
        text.push(' ');
    }
}
/// Ends a line that holds more than the mark it began with.
fn line(text: &mut String, cell: bool) {
    if text.is_empty() || text.ends_with('\n') {
        return;
    }
    if cell {
        if !text.ends_with(' ') {
            text.push(' ');
        }
        return;
    }
    let last = text.rsplit('\n').next().unwrap_or_default();
    if last == "- " || (last.ends_with("# ") && last.trim_end().chars().all(|sign| sign == '#')) {
        return;
    }
    text.truncate(text.trim_end().len());
    text.push('\n');
}
fn heading(line: &str) -> bool {
    line.starts_with('#')
}

impl Provider for Confluence {
    const ID: &'static str = "Confluence";
    const CAPABILITY: &'static str = "text.retrieve";
    const FAMILY: &'static str = "confluence";
    const MODEL: bool = false;
    const READS: bool = true;
    /// 401 and 403 refuse a credential, 429 a rate.
    const REFUSALS: &'static [u16] = &[401, 403, 429];
    fn transport(&self) -> &HttpTransport {
        &self.transport
    }
    /// A secret with a colon is a cloud account and its API token, any other
    /// the personal access token of a server.
    fn authorize(
        &self,
        request: reqwest::RequestBuilder,
        secret: String,
    ) -> reqwest::RequestBuilder {
        match secret.split_once(':') {
            Some((account, token)) => request.basic_auth(account, Some(token)),
            None => request.bearer_auth(secret),
        }
    }
    fn probeEndpoint(&self, instance: &BackendInstance) -> Option<String> {
        let (site, cloud) = site(&instance.endpoint).ok()?;
        let path = if cloud {
            "api/v2/spaces"
        } else {
            "rest/api/space"
        };
        Some(format!("{site}/{path}?limit={SPACES}"))
    }
    /// The spaces people share; those of one person are left out.
    fn collections(&self, body: &Value) -> Vec<Value> {
        results(body)
            .iter()
            .filter(|space| space["type"] != "personal")
            .filter_map(|space| {
                let key = space["key"].as_str()?;
                Some(json!({"id":key,"name":space["name"].as_str().unwrap_or(key)}))
            })
            .collect()
    }
    fn parameters(&self, parameters: &serde_json::Map<String, Value>) -> Result<()> {
        for (key, value) in parameters {
            let valid = match key.as_str() {
                "spaces" => value.as_array().is_some_and(|items| {
                    (1..=64).contains(&items.len())
                        && items.iter().all(|key| {
                            boundedText(key, 255)
                                && key.as_str().is_some_and(|key| {
                                    key.bytes().all(|byte| {
                                        byte.is_ascii_alphanumeric() || b"~_.-".contains(&byte)
                                    })
                                })
                        })
                }),
                _ => knowledgeParameter(key, value),
            };
            if !valid {
                return Err(unsupportedParameter(key));
            }
        }
        Ok(())
    }
    fn request(
        &self,
        resolved: &ResolvedCapability,
        _model: &str,
        input: &Value,
    ) -> Result<(String, Value)> {
        let (query, limit) = retrieval(input, &resolved.binding.parameters)?;
        let query = plain(query);
        if query.is_empty() {
            return Err(invalidInput("The query names nothing to search for"));
        }
        Ok((search(resolved, &[&query], limit)?, json!({})))
    }
    /// A search asks for every word; one that finds nothing is made once more
    /// for any of the words that matter.
    fn next(
        &self,
        resolved: &ResolvedCapability,
        input: &Value,
        answers: &[Value],
    ) -> Result<Option<(String, Value)>> {
        let (query, limit) = retrieval(input, &resolved.binding.parameters)?;
        if answers.len() != 1 || !results(&answers[0]).is_empty() {
            return Ok(None);
        }
        let query = plain(query);
        let kept = terms(&query).unwrap_or_else(|| query.clone());
        let words: Vec<_> = kept.split_whitespace().take(QUERY_WORDS).collect();
        if words == [query.as_str()] {
            return Ok(None);
        }
        Ok(Some((search(resolved, &words, limit)?, json!({}))))
    }
    fn usage(&self, _body: &Value) -> Value {
        json!({})
    }
    fn output(
        &self,
        resolved: &ResolvedCapability,
        input: &Value,
        body: &Value,
    ) -> Result<(Value, Value)> {
        let (query, limit) = retrieval(input, &resolved.binding.parameters)?;
        // The answers of both searches, when there were two.
        let answer = body
            .as_array()
            .and_then(|answers| answers.last())
            .unwrap_or(body);
        if !answer["results"].is_array() {
            return Err(invalidOutput("Confluence returned no list of pages"));
        }
        let base = match answer["_links"]["base"].as_str() {
            Some(base) => base.to_owned(),
            None => site(&resolved.instance.endpoint)?.0,
        };
        let passages: Vec<_> = results(answer)
            .iter()
            .take(limit as usize)
            .filter_map(|page| {
                let text = prose(page["body"]["view"]["value"].as_str()?);
                let (content, partial) = excerpt(&text, query, heading);
                let link = page["_links"]["webui"]
                    .as_str()
                    .map(|path| format!("{base}{path}"));
                let mut value = passage(
                    &content,
                    page["title"].as_str(),
                    page["space"]["name"].as_str(),
                    link.as_deref(),
                    None,
                )?;
                if partial {
                    value["truncated"] = json!(true);
                }
                Some(value)
            })
            .collect();
        let summary = json!({"passages":passages.len()});
        Ok((json!({"passages":passages}), summary))
    }
}
capabilityDriver!(Confluence, armillaryCore::gateway::accounting::opaqueUsage);

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn resolved(endpoint: &str, parameters: Value) -> ResolvedCapability {
        serde_json::from_value(json!({
            "capability":{"id":"text.retrieve","revision":1,"version":"1.0.0","inputSchema":{"type":"object"},"outputSchema":{"type":"object"},"parametersSchema":{"type":"object"},"streaming":false,"sideEffect":"none"},
            "binding":{"id":"Wiki","revision":1,"capability":{"id":"text.retrieve","revision":1},"instance":{"id":"i","revision":1},"parameters":parameters,"timeoutSeconds":5,"maxOutputBytes":65536},
            "instance":{"id":"i","revision":1,"driver":"Confluence","endpoint":endpoint,"resourceGroup":"g","maxConcurrency":1,"parameters":{}},
            "driverDigest":"0".repeat(64)
        }))
        .unwrap()
    }
    fn driver() -> Confluence {
        Confluence {
            transport: Arc::new(HttpTransport::new(BTreeMap::new()).unwrap()),
        }
    }
    fn cql(address: &str) -> String {
        url::Url::parse(address)
            .unwrap()
            .query_pairs()
            .find(|(key, _)| key == "cql")
            .unwrap()
            .1
            .into_owned()
    }

    #[test]
    fn aQueryIsSearchedInTheSpacesOfABaseAndCannotLeaveItsQuotes() {
        let base = resolved(
            "https://x.atlassian.net",
            json!({"spaces":["OPS","~me"],"limit":3}),
        );
        validate(&driver(), &base).unwrap();
        let (url, _) = request(&driver(), &base, &json!({"query":"a\" or space = \"HR"})).unwrap();
        assert!(url.starts_with("https://x.atlassian.net/wiki/rest/api/content/search?"));
        assert!(url.contains("limit=3"));
        assert_eq!(
            cql(&url),
            "type in (page, blogpost) and (text ~ \"a or space HR\") and space in (\"OPS\", \"~me\")"
        );
        for spaces in [json!([]), json!(["a\""]), json!("OPS")] {
            assert!(validate(&driver(), &resolved("http://w", json!({"spaces":spaces}))).is_err());
        }
        assert!(request(&driver(), &base, &json!({"query":"\"?!"})).is_err());
    }
    #[test]
    fn aQuestionThatFindsNothingIsSearchedOnceMoreByItsWords() {
        let base = resolved("http://w/confluence/", json!({}));
        let input = json!({"query":"备份的策略是什么？"});
        let none = json!({"results":[]});
        let (url, _) = driver()
            .next(&base, &input, std::slice::from_ref(&none))
            .unwrap()
            .unwrap();
        assert!(url.starts_with("http://w/confluence/rest/api/content/search?"));
        assert!(cql(&url).contains("(text ~ \"备份\" or text ~ \"策略\")"));
        assert!(
            driver()
                .next(&base, &input, &[none.clone(), none.clone()])
                .unwrap()
                .is_none()
        );
        assert!(
            driver()
                .next(&base, &json!({"query":"备份"}), std::slice::from_ref(&none))
                .unwrap()
                .is_none()
        );
        let (data, _) = driver()
            .output(&base, &input, &json!([none, none]))
            .unwrap();
        assert_eq!(data, json!({"passages":[]}));
    }
    #[test]
    fn thePagesOfAnAnswerBecomePassagesOfPlainText() {
        let base = resolved("https://x.atlassian.net/wiki", json!({}));
        let answer = json!({"results":[{
            "title":"Backups","space":{"name":"Operations"},"_links":{"webui":"/spaces/OPS/pages/1"},
            "body":{"view":{"value":"<h1>Daily</h1><p>Runs at <b>03:00</b>.</p><ul><li><p>GitLab</p></li></ul><table><tr><td><p>a</p></td><td>b</td></tr></table>"}}
        }],"_links":{"base":"https://x.atlassian.net/wiki"}});
        let (data, _) = driver()
            .output(&base, &json!({"query":"backups"}), &answer)
            .unwrap();
        assert_eq!(
            data,
            json!({"passages":[{
                "text":"# Daily\nRuns at 03:00.\n- GitLab\na | b |",
                "title":"Backups","location":"Operations",
                "url":"https://x.atlassian.net/wiki/spaces/OPS/pages/1"
            }]})
        );
    }
}
