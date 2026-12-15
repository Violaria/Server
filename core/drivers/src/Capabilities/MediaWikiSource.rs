//! MediaWiki's Action API (1.35 and later): a full-text search, then the
//! wikitext of the pages it found.
use super::WikiText::{Excerpt, Terms};
use super::*;

pub struct MediaWiki {
    pub Transport: Arc<HttpTransport>,
}
/// Characters of a query a wiki's search accepts.
const QueryCharacters: usize = 300;
/// Pages a search lists before the best are read.
const Candidates: u64 = 20;
/// The namespace of a wiki's articles.
const Articles: u64 = 0;
/// The wiki's `api.php`, which an endpoint names itself or is the folder of.
fn Url(Endpoint: &str, Query: &[(&str, &str)]) -> Result<String> {
    let Endpoint = Endpoint.trim_end_matches('/');
    let Path = if Endpoint.ends_with(".php") {
        Endpoint.to_owned()
    } else {
        format!("{Endpoint}/api.php")
    };
    url::Url::parse_with_params(&Path, Query)
        .map(String::from)
        .map_err(|_| Fault::New("Instance.Endpoint", "Endpoint URL is invalid"))
}
fn Search(Resolved: &ResolvedCapability, Query: &str, Limit: u64) -> Result<String> {
    let Namespaces = Resolved.Binding.Parameters["Namespaces"]
        .as_array()
        .map_or_else(
            || Articles.to_string(),
            |Items| {
                Items
                    .iter()
                    .map(Value::to_string)
                    .collect::<Vec<_>>()
                    .join("|")
            },
        );
    let Query: String = Query.chars().take(QueryCharacters).collect();
    Url(
        &Resolved.Instance.Endpoint,
        &[
            ("action", "query"),
            ("format", "json"),
            ("formatversion", "2"),
            ("generator", "search"),
            ("gsrsearch", &Query),
            // A wiki may search titles alone unless its text is asked for.
            ("gsrwhat", "text"),
            ("gsrnamespace", &Namespaces),
            ("gsrlimit", &Limit.max(Candidates).to_string()),
            ("prop", "info|pageprops"),
            ("inprop", "url"),
            ("ppprop", "displaytitle"),
        ],
    )
}
/// A page's name as its readers see it.
fn Title(Page: &Value) -> String {
    let Shown = crate::OptionalText(&Page["pageprops"]["displaytitle"]);
    let Shown = Plain(Shown);
    if Shown.is_empty() {
        crate::OptionalText(&Page["title"]).to_owned()
    } else {
        Shown
    }
}
/// Text without its tags.
fn Plain(Markup: &str) -> String {
    let mut Text = String::new();
    let mut Tag = false;
    for Character in Markup.chars() {
        match Character {
            '<' => Tag = true,
            '>' if Tag => Tag = false,
            _ if !Tag => Text.push(Character),
            _ => {}
        }
    }
    Text.trim().to_owned()
}
/// The pages of a search, best first: a page the query names goes before the
/// wiki's own order.
fn Found(Answer: &Value, Query: &str, Limit: u64) -> Vec<Value> {
    let Query = Query.to_lowercase();
    let mut Pages: Vec<Value> = Answer["query"]["pages"]
        .as_array()
        .map_or_else(Default::default, Clone::clone);
    Pages.sort_by_cached_key(|Page| {
        let Named = [Title(Page), crate::OptionalText(&Page["title"]).to_owned()]
            .iter()
            .any(|Name| Name.chars().count() > 1 && Query.contains(&Name.to_lowercase()));
        (
            !Named,
            match Page["index"].as_u64() {
                Some(Explicit) => Explicit,
                // Unranked pages sort after ranked hits.
                None => u64::MAX,
            },
        )
    });
    Pages.truncate(Limit as usize);
    Pages
}
/// Wikitext as prose: links by their text, without emphasis and comments.
fn Prose(Wikitext: &str) -> String {
    let mut Text = String::with_capacity(Wikitext.len());
    let mut Rest = Wikitext;
    while let Some(Start) = Rest.find("<!--") {
        Text.push_str(&Rest[..Start]);
        Rest = Rest[Start..]
            .find("-->")
            .map_or("", |End| &Rest[Start + End + 3..]);
    }
    Text.push_str(Rest);
    let Source = Text.replace("'''", "").replace("''", "");
    let mut Text = String::with_capacity(Source.len());
    let mut Rest = Source.as_str();
    while let Some(Start) = Rest.find("[[") {
        Text.push_str(&Rest[..Start]);
        let Link = &Rest[Start + 2..];
        let Some(End) = Link.find("]]") else {
            Rest = &Rest[Start..];
            break;
        };
        let Target = &Link[..End];
        Text.push_str(
            Target
                .rsplit('|')
                .next()
                .expect("split always yields at least one field"),
        );
        Rest = &Link[End + 2..];
    }
    Text.push_str(Rest);
    Text
}
fn Heading(Line: &str) -> bool {
    Line.starts_with("==")
}
impl Provider for MediaWiki {
    const Id: &'static str = "MediaWiki";
    const Capability: &'static str = "Text.Retrieve";
    const Family: &'static str = "MediaWiki";
    const Model: bool = false;
    /// 401 and 403 refuse a credential, 429 a rate.
    const Refusals: &'static [u16] = &[401, 403, 429];
    fn Transport(&self) -> &HttpTransport {
        &self.Transport
    }
    fn ProbeEndpoint(&self, Instance: &BackendInstance) -> Option<String> {
        Url(
            &Instance.Endpoint,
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
    fn Collections(&self, Body: &Value) -> Vec<Value> {
        let mut Listed: Vec<_> = Body["query"]["namespaces"]
            .as_object()
            .into_iter()
            .flat_map(|Namespaces| Namespaces.values())
            .filter_map(|Namespace| Some((Namespace["id"].as_u64()?, Namespace)))
            .filter(|(Id, _)| Id % 2 == 0)
            .map(|(Id, Namespace)| (Id, crate::OptionalText(&Namespace["name"])))
            .collect();
        Listed.sort_unstable();
        Listed
            .into_iter()
            .map(|(Id, Name)| json!({"Id":Id,"Name":Name}))
            .collect()
    }
    fn Parameters(&self, Parameters: &serde_json::Map<String, Value>) -> Result<()> {
        for (Key, Value) in Parameters {
            let Valid = match Key.as_str() {
                "Namespaces" => Value.as_array().is_some_and(|Items| {
                    (1..=64).contains(&Items.len())
                        && Items
                            .iter()
                            .all(|Id| Id.as_u64().is_some_and(|Id| Id <= 65535))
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
        Ok((Search(Resolved, Query, Limit)?, json!({})))
    }
    /// A search without pages is made once more with the words that matter; the
    /// pages found are then read.
    fn Next(
        &self,
        Resolved: &ResolvedCapability,
        Input: &Value,
        Answers: &[Value],
    ) -> Result<Option<(String, Value)>> {
        let (Query, Limit) = Retrieval(Input, &Resolved.Binding.Parameters)?;
        let Some(Last) = Answers.last() else {
            return Ok(None);
        };
        if Answers.len() > 1 && Answers[..Answers.len() - 1].iter().any(Pages) {
            return Ok(None);
        }
        if !Pages(Last) {
            return match Terms(Query).filter(|_| Answers.len() == 1) {
                Some(Terms) => Ok(Some((Search(Resolved, &Terms, Limit)?, json!({})))),
                None => Ok(None),
            };
        }
        let Ids: Vec<_> = Found(Last, Query, Limit)
            .iter()
            .map(|Page| Page["pageid"].to_string())
            .collect();
        Ok(Some((
            Url(
                &Resolved.Instance.Endpoint,
                &[
                    ("action", "query"),
                    ("format", "json"),
                    ("formatversion", "2"),
                    ("pageids", &Ids.join("|")),
                    ("prop", "revisions"),
                    ("rvprop", "content"),
                    ("rvslots", "main"),
                ],
            )?,
            json!({}),
        )))
    }
    fn Accepted(&self, Body: &Value) -> Result<()> {
        // Failures arrive as 200 with an error.
        match Body.get("error") {
            None => Ok(()),
            Some(Error) => Err(InvalidOutput(&format!(
                "MediaWiki refused the request: {}",
                Error["info"]
                    .as_str()
                    .or_else(|| Error["code"].as_str())
                    .unwrap_or("no reason given")
                    .chars()
                    .take(300)
                    .collect::<String>()
            ))),
        }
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
        let mut Passages = vec![];
        // The answers of the searches and, when one found pages, of the read.
        if let Some([.., Listed, Read]) = Body.as_array().map(Vec::as_slice)
            && Pages(Listed)
        {
            let Texts = Read["query"]["pages"]
                .as_array()
                .ok_or_else(|| InvalidOutput("MediaWiki returned no page list"))?;
            for Page in Found(Listed, Query, Limit) {
                let Some(Text) = Texts
                    .iter()
                    .find(|Text| Text["pageid"] == Page["pageid"])
                    .and_then(|Text| Text["revisions"][0]["slots"]["main"]["content"].as_str())
                else {
                    continue;
                };
                let (Content, Partial) = Excerpt(&Prose(Text), Query, Heading);
                if let Some(mut Value) = Passage(
                    &Content,
                    Some(&Title(&Page)),
                    None,
                    Page["fullurl"].as_str(),
                    None,
                ) {
                    if Partial {
                        Value["Truncated"] = json!(true);
                    }
                    Passages.push(Value);
                }
            }
        }
        let Summary = json!({"Passages":Passages.len()});
        Ok((json!({"Passages":Passages}), Summary))
    }
}
/// Whether a search found pages.
fn Pages(Answer: &Value) -> bool {
    Answer["query"]["pages"]
        .as_array()
        .is_some_and(|Pages| !Pages.is_empty())
}
ImplementCapabilityDriver!(
    MediaWiki,
    KnowledgeSource,
    ArmillaryServerPorts::Gateway::Accounting::OpaqueUsage
);

#[cfg(test)]
mod Tests {
    use super::*;
    use std::collections::BTreeMap;

    fn Resolved(Parameters: Value) -> ResolvedCapability {
        serde_json::from_value(json!({
            "Capability":{"Id":"Text.Retrieve","Revision":1,"Version":"1.0.0","InputSchema":{"type":"object"},"OutputSchema":{"type":"object"},"ParametersSchema":{"type":"object"},"Streaming":false,"SideEffect":"None"},
            "Binding":{"Id":"Wiki","Revision":1,"Capability":{"Id":"Text.Retrieve"},"Instance":{"Id":"i"},"Parameters":Parameters,"TimeoutSeconds":5,"MaxOutputBytes":65536},
            "Instance":{"Id":"i","Revision":1,"Driver":"MediaWiki","Endpoint":"http://127.0.0.1:1","ResourceGroup":"g","MaxConcurrency":1,"Parameters":{}},
            "DriverDigest":"0".repeat(64)
        }))
        .unwrap()
    }
    fn Driver() -> MediaWiki {
        MediaWiki {
            Transport: Arc::new(HttpTransport::New(BTreeMap::new()).unwrap()),
        }
    }

    #[test]
    fn ASearchIsReadAsTheWikitextOfThePagesItFound() {
        let Base = Resolved(json!({"Namespaces":[0,4],"Limit":1}));
        Validate(&Driver(), &Base).unwrap();
        let Input = json!({"Query":"精灵"});
        let (Url, _) = Request(&Driver(), &Base, &Input).unwrap();
        assert!(Url.starts_with("http://127.0.0.1:1/api.php?action=query"));
        assert!(Url.contains("gsrnamespace=0%7C4"));
        let Listed = json!({"query":{"pages":[
            {"pageid":1,"title":"Fineo Elf","index":1,"fullurl":"http://w/1"},
            {"pageid":2,"title":"Elf","index":2,"fullurl":"http://w/2","pageprops":{"displaytitle":"<i>精灵</i>"}},
        ]}});
        let (Url, _) = Driver()
            .Next(&Base, &Input, std::slice::from_ref(&Listed))
            .unwrap()
            .unwrap();
        assert!(Url.contains("pageids=2&"));
        let Read = json!({"query":{"pages":[{"pageid":2,"revisions":[{"slots":{"main":{
            "content":"'''精灵'''<!-- x -->是[[Mortal Human|人类]]的近亲。"}}}]}]}});
        let Answers = [Listed, Read];
        assert!(Driver().Next(&Base, &Input, &Answers).unwrap().is_none());
        let (Data, _) = Driver().Output(&Base, &Input, &json!(Answers)).unwrap();
        assert_eq!(
            Data,
            json!({"Passages":[{"Text":"精灵是人类的近亲。","Title":"精灵","Url":"http://w/2"}]})
        );
    }
    #[test]
    fn ASentenceThatFindsNothingIsSearchedOnceMoreByItsWords() {
        let Base = Resolved(json!({}));
        let Input = json!({"Query":"精灵的语言是什么？"});
        assert_eq!(Terms("精灵的语言是什么？").unwrap(), "精灵 语言");
        assert!(Terms("精灵").is_none());
        let Empty = json!({"batchcomplete":true});
        assert!(
            Driver()
                .Next(&Base, &Input, std::slice::from_ref(&Empty))
                .unwrap()
                .is_some()
        );
        let Answers = [Empty.clone(), Empty.clone()];
        assert!(Driver().Next(&Base, &Input, &Answers).unwrap().is_none());
        let (Data, _) = Driver().Output(&Base, &Input, &json!(Answers)).unwrap();
        assert_eq!(Data, json!({"Passages":[]}));
        let (Data, _) = Driver().Output(&Base, &Input, &Empty).unwrap();
        assert_eq!(Data, json!({"Passages":[]}));
    }
    #[test]
    fn ALongPageKeepsItsLeadAndTheSectionsThatAreAskedFor() {
        let Page = format!(
            "Lead\n==A==\n{}\n==B==\ntides\n==C==\n{}\n",
            "a".repeat(3990),
            "c".repeat(3990)
        );
        let (Text, Partial) = Excerpt(&Page, "tides", Heading);
        assert_eq!(Text, "Lead\n==B==\ntides\n");
        assert!(Partial);
    }
}
