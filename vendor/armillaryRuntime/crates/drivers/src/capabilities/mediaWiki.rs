//! MediaWiki's Action API (1.35 and later): a full-text search, then the
//! wikitext of the pages it found.
use super::*;

pub struct MediaWiki {
    pub transport: Arc<HttpTransport>,
}
/// Characters of a query a wiki's search accepts.
const QUERY_CHARACTERS: usize = 300;
/// Pages a search lists before the best are read.
const CANDIDATES: u64 = 20;
/// The namespace of a wiki's articles.
const ARTICLES: u64 = 0;
/// Words of a question that name nothing. A wiki whose index requires every
/// word finds no page for a whole sentence; longer words come first.
const QUESTION_WORDS: &[&str] = &[
    "什么时候",
    "是什么",
    "为什么",
    "有哪些",
    "有什么",
    "怎么样",
    "有没有",
    "多少",
    "什么",
    "怎么",
    "怎样",
    "如何",
    "哪些",
    "哪个",
    "哪里",
    "哪位",
    "几个",
    "是否",
    "请问",
    "关于",
    "介绍",
    "的",
    "是",
    "吗",
    "呢",
    "和",
    "与",
    "及",
    "了",
    "谁",
    "有",
    "在",
];
const QUESTION_WORDS_LATIN: &[&str] = &[
    "a", "an", "and", "are", "about", "did", "do", "does", "for", "how", "in", "is", "of", "on",
    "or", "the", "to", "was", "were", "what", "when", "where", "which", "who", "why",
];

/// The wiki's `api.php`, which an endpoint names itself or is the folder of.
fn url(endpoint: &str, query: &[(&str, &str)]) -> Result<String> {
    let endpoint = endpoint.trim_end_matches('/');
    let path = if endpoint.ends_with(".php") {
        endpoint.to_owned()
    } else {
        format!("{endpoint}/api.php")
    };
    url::Url::parse_with_params(&path, query)
        .map(String::from)
        .map_err(|_| Fault::new("instance.endpoint", "Endpoint URL is invalid"))
}
/// The words of a question that say what it is about, when they differ from it.
fn terms(query: &str) -> Option<String> {
    let mut text: String = query
        .chars()
        .map(|character| {
            if character.is_alphanumeric() || "-_'.".contains(character) {
                character
            } else {
                ' '
            }
        })
        .collect();
    for word in QUESTION_WORDS {
        text = text.replace(word, " ");
    }
    let kept: Vec<&str> = text
        .split_whitespace()
        .filter(|word| !QUESTION_WORDS_LATIN.contains(&word.to_lowercase().as_str()))
        .collect();
    let kept = kept.join(" ");
    (!kept.is_empty() && kept != query).then_some(kept)
}
fn search(resolved: &ResolvedCapability, query: &str, limit: u64) -> Result<String> {
    let namespaces = resolved.binding.parameters["namespaces"]
        .as_array()
        .map_or_else(
            || ARTICLES.to_string(),
            |items| {
                items
                    .iter()
                    .map(Value::to_string)
                    .collect::<Vec<_>>()
                    .join("|")
            },
        );
    let query: String = query.chars().take(QUERY_CHARACTERS).collect();
    url(
        &resolved.instance.endpoint,
        &[
            ("action", "query"),
            ("format", "json"),
            ("formatversion", "2"),
            ("generator", "search"),
            ("gsrsearch", &query),
            // A wiki may search titles alone unless its text is asked for.
            ("gsrwhat", "text"),
            ("gsrnamespace", &namespaces),
            ("gsrlimit", &limit.max(CANDIDATES).to_string()),
            ("prop", "info|pageprops"),
            ("inprop", "url"),
            ("ppprop", "displaytitle"),
        ],
    )
}
/// A page's name as its readers see it.
fn title(page: &Value) -> String {
    let shown = page["pageprops"]["displaytitle"].as_str().unwrap_or("");
    let shown = plain(shown);
    if shown.is_empty() {
        page["title"].as_str().unwrap_or("").to_owned()
    } else {
        shown
    }
}
/// Text without its tags.
fn plain(markup: &str) -> String {
    let mut text = String::new();
    let mut tag = false;
    for character in markup.chars() {
        match character {
            '<' => tag = true,
            '>' if tag => tag = false,
            _ if !tag => text.push(character),
            _ => {}
        }
    }
    text.trim().to_owned()
}
/// The pages of a search, best first: a page the query names goes before the
/// wiki's own order.
fn found(answer: &Value, query: &str, limit: u64) -> Vec<Value> {
    let query = query.to_lowercase();
    let mut pages: Vec<Value> = answer["query"]["pages"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    pages.sort_by_cached_key(|page| {
        let named = [title(page), page["title"].as_str().unwrap_or("").to_owned()]
            .iter()
            .any(|name| name.chars().count() > 1 && query.contains(&name.to_lowercase()));
        (!named, page["index"].as_u64().unwrap_or(u64::MAX))
    });
    pages.truncate(limit as usize);
    pages
}
/// Wikitext as prose: links by their text, without emphasis and comments.
fn prose(wikitext: &str) -> String {
    let mut text = String::with_capacity(wikitext.len());
    let mut rest = wikitext;
    while let Some(start) = rest.find("<!--") {
        text.push_str(&rest[..start]);
        rest = rest[start..]
            .find("-->")
            .map_or("", |end| &rest[start + end + 3..]);
    }
    text.push_str(rest);
    let source = text.replace("'''", "").replace("''", "");
    let mut text = String::with_capacity(source.len());
    let mut rest = source.as_str();
    while let Some(start) = rest.find("[[") {
        text.push_str(&rest[..start]);
        let link = &rest[start + 2..];
        let Some(end) = link.find("]]") else {
            rest = &rest[start..];
            break;
        };
        let target = &link[..end];
        text.push_str(target.rsplit('|').next().unwrap_or(target));
        rest = &link[end + 2..];
    }
    text.push_str(rest);
    text
}
/// The part of a page that answers a query within a passage: its lead and the
/// sections that name what is asked, in the page's order. Also tells whether
/// anything was left out.
fn excerpt(page: &str, query: &str) -> (String, bool) {
    let limit = crate::limits::PASSAGE_CHARACTERS;
    let mut sections: Vec<String> = vec![String::new()];
    for line in page.lines() {
        if line.starts_with("==") {
            sections.push(String::new());
        }
        let section = sections.last_mut().expect("a section");
        section.push_str(line);
        section.push('\n');
    }
    let words: Vec<String> = terms(query)
        .unwrap_or_else(|| query.to_owned())
        .to_lowercase()
        .split_whitespace()
        .map(str::to_owned)
        .collect();
    let mut order: Vec<usize> = (0..sections.len()).collect();
    order.sort_by_key(|&index| {
        let section = sections[index].to_lowercase();
        let named = words.iter().filter(|word| section.contains(*word)).count();
        (index != 0, std::cmp::Reverse(named), index)
    });
    let mut left = limit;
    let mut kept = vec![];
    for index in order {
        let length = sections[index].chars().count();
        if length <= left {
            left -= length;
            kept.push(index);
        } else if kept.is_empty() {
            return (sections[index].clone(), true);
        }
    }
    let partial = kept.len() < sections.len();
    kept.sort_unstable();
    (
        kept.into_iter()
            .map(|index| sections[index].as_str())
            .collect(),
        partial,
    )
}
impl Provider for MediaWiki {
    const ID: &'static str = "MediaWiki";
    const CAPABILITY: &'static str = "text.retrieve";
    const FAMILY: &'static str = "mediaWiki";
    const MODEL: bool = false;
    /// 401 and 403 refuse a credential, 429 a rate.
    const REFUSALS: &'static [u16] = &[401, 403, 429];
    fn transport(&self) -> &HttpTransport {
        &self.transport
    }
    fn probeEndpoint(&self, instance: &BackendInstance) -> Option<String> {
        url(
            &instance.endpoint,
            &[
                ("action", "query"),
                ("format", "json"),
                ("formatversion", "2"),
                ("meta", "siteinfo"),
                ("siprop", "general|namespaces"),
            ],
        )
        .ok()
    }
    /// A wiki's namespaces of pages; those of discussions have odd numbers.
    fn collections(&self, body: &Value) -> Vec<Value> {
        let mut listed: Vec<_> = body["query"]["namespaces"]
            .as_object()
            .into_iter()
            .flat_map(|namespaces| namespaces.values())
            .filter_map(|namespace| Some((namespace["id"].as_u64()?, namespace)))
            .filter(|(id, _)| id % 2 == 0)
            .map(|(id, namespace)| (id, namespace["name"].as_str().unwrap_or("")))
            .collect();
        listed.sort_unstable();
        listed
            .into_iter()
            .map(|(id, name)| json!({"id":id,"name":name}))
            .collect()
    }
    fn parameters(&self, parameters: &serde_json::Map<String, Value>) -> Result<()> {
        for (key, value) in parameters {
            let valid = match key.as_str() {
                "namespaces" => value.as_array().is_some_and(|items| {
                    (1..=64).contains(&items.len())
                        && items
                            .iter()
                            .all(|id| id.as_u64().is_some_and(|id| id <= 65535))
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
        Ok((search(resolved, query, limit)?, json!({})))
    }
    /// A search without pages is made once more with the words that matter; the
    /// pages found are then read.
    fn next(
        &self,
        resolved: &ResolvedCapability,
        input: &Value,
        answers: &[Value],
    ) -> Result<Option<(String, Value)>> {
        let (query, limit) = retrieval(input, &resolved.binding.parameters)?;
        let Some(last) = answers.last() else {
            return Ok(None);
        };
        if answers.len() > 1 && answers[..answers.len() - 1].iter().any(pages) {
            return Ok(None);
        }
        if !pages(last) {
            return match terms(query).filter(|_| answers.len() == 1) {
                Some(terms) => Ok(Some((search(resolved, &terms, limit)?, json!({})))),
                None => Ok(None),
            };
        }
        let ids: Vec<_> = found(last, query, limit)
            .iter()
            .map(|page| page["pageid"].to_string())
            .collect();
        Ok(Some((
            url(
                &resolved.instance.endpoint,
                &[
                    ("action", "query"),
                    ("format", "json"),
                    ("formatversion", "2"),
                    ("pageids", &ids.join("|")),
                    ("prop", "revisions"),
                    ("rvprop", "content"),
                    ("rvslots", "main"),
                ],
            )?,
            json!({}),
        )))
    }
    fn accepted(&self, body: &Value) -> Result<()> {
        // Failures arrive as 200 with an error.
        match body.get("error") {
            None => Ok(()),
            Some(error) => Err(invalidOutput(&format!(
                "MediaWiki refused the request: {}",
                error["info"]
                    .as_str()
                    .or_else(|| error["code"].as_str())
                    .unwrap_or("no reason given")
                    .chars()
                    .take(300)
                    .collect::<String>()
            ))),
        }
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
        let mut passages = vec![];
        // The answers of the searches and, when one found pages, of the read.
        if let Some([.., listed, read]) = body.as_array().map(Vec::as_slice)
            && pages(listed)
        {
            let texts = read["query"]["pages"]
                .as_array()
                .ok_or_else(|| invalidOutput("MediaWiki returned no page list"))?;
            for page in found(listed, query, limit) {
                let Some(text) = texts
                    .iter()
                    .find(|text| text["pageid"] == page["pageid"])
                    .and_then(|text| text["revisions"][0]["slots"]["main"]["content"].as_str())
                else {
                    continue;
                };
                let (content, partial) = excerpt(&prose(text), query);
                if let Some(mut value) = passage(
                    &content,
                    Some(&title(&page)),
                    None,
                    page["fullurl"].as_str(),
                    None,
                ) {
                    if partial {
                        value["truncated"] = json!(true);
                    }
                    passages.push(value);
                }
            }
        }
        let summary = json!({"passages":passages.len()});
        Ok((json!({"passages":passages}), summary))
    }
}
/// Whether a search found pages.
fn pages(answer: &Value) -> bool {
    answer["query"]["pages"]
        .as_array()
        .is_some_and(|pages| !pages.is_empty())
}
capabilityDriver!(MediaWiki, armillaryCore::gateway::accounting::opaqueUsage);

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn resolved(parameters: Value) -> ResolvedCapability {
        serde_json::from_value(json!({
            "capability":{"id":"text.retrieve","revision":1,"version":"1.0.0","inputSchema":{"type":"object"},"outputSchema":{"type":"object"},"parametersSchema":{"type":"object"},"streaming":false,"sideEffect":"none"},
            "binding":{"id":"Wiki","revision":1,"capability":{"id":"text.retrieve","revision":1},"instance":{"id":"i","revision":1},"parameters":parameters,"timeoutSeconds":5,"maxOutputBytes":65536},
            "instance":{"id":"i","revision":1,"driver":"MediaWiki","endpoint":"http://127.0.0.1:1","resourceGroup":"g","maxConcurrency":1,"parameters":{}},
            "driverDigest":"0".repeat(64)
        }))
        .unwrap()
    }
    fn driver() -> MediaWiki {
        MediaWiki {
            transport: Arc::new(HttpTransport::new(BTreeMap::new()).unwrap()),
        }
    }

    #[test]
    fn aSearchIsReadAsTheWikitextOfThePagesItFound() {
        let base = resolved(json!({"namespaces":[0,4],"limit":1}));
        validate(&driver(), &base).unwrap();
        let input = json!({"query":"精灵"});
        let (url, _) = request(&driver(), &base, &input).unwrap();
        assert!(url.starts_with("http://127.0.0.1:1/api.php?action=query"));
        assert!(url.contains("gsrnamespace=0%7C4"));
        let listed = json!({"query":{"pages":[
            {"pageid":1,"title":"Fineo Elf","index":1,"fullurl":"http://w/1"},
            {"pageid":2,"title":"Elf","index":2,"fullurl":"http://w/2","pageprops":{"displaytitle":"<i>精灵</i>"}},
        ]}});
        let (url, _) = driver()
            .next(&base, &input, std::slice::from_ref(&listed))
            .unwrap()
            .unwrap();
        assert!(url.contains("pageids=2&"));
        let read = json!({"query":{"pages":[{"pageid":2,"revisions":[{"slots":{"main":{
            "content":"'''精灵'''<!-- x -->是[[Mortal Human|人类]]的近亲。"}}}]}]}});
        let answers = [listed, read];
        assert!(driver().next(&base, &input, &answers).unwrap().is_none());
        let (data, _) = driver().output(&base, &input, &json!(answers)).unwrap();
        assert_eq!(
            data,
            json!({"passages":[{"text":"精灵是人类的近亲。","title":"精灵","url":"http://w/2"}]})
        );
    }
    #[test]
    fn aSentenceThatFindsNothingIsSearchedOnceMoreByItsWords() {
        let base = resolved(json!({}));
        let input = json!({"query":"精灵的语言是什么？"});
        assert_eq!(terms("精灵的语言是什么？").unwrap(), "精灵 语言");
        assert!(terms("精灵").is_none());
        let none = json!({"batchcomplete":true});
        assert!(
            driver()
                .next(&base, &input, std::slice::from_ref(&none))
                .unwrap()
                .is_some()
        );
        let answers = [none.clone(), none.clone()];
        assert!(driver().next(&base, &input, &answers).unwrap().is_none());
        let (data, _) = driver().output(&base, &input, &json!(answers)).unwrap();
        assert_eq!(data, json!({"passages":[]}));
        let (data, _) = driver().output(&base, &input, &none).unwrap();
        assert_eq!(data, json!({"passages":[]}));
    }
    #[test]
    fn aLongPageKeepsItsLeadAndTheSectionsThatAreAskedFor() {
        let page = format!(
            "Lead\n==A==\n{}\n==B==\ntides\n==C==\n{}\n",
            "a".repeat(3990),
            "c".repeat(3990)
        );
        let (text, partial) = excerpt(&page, "tides");
        assert_eq!(text, "Lead\n==B==\ntides\n");
        assert!(partial);
    }
}
