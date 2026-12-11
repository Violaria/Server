//! Brave Web Search API.
use super::*;

/// Words the Brave API accepts in one query.
const QueryWords: usize = 75;
pub struct BraveSearch {
    Engine: Engine,
}
impl Service for BraveSearch {
    const Id: &'static str = "BraveWeb";
    const Snippet: &'static str = "description";
    fn Engine(&self) -> &Engine {
        &self.Engine
    }
    fn Parameters(Query: &mut Map<String, Value>, Headers: &mut Map<String, Value>) {
        let String = json!({"type":"string","maxLength":16384});
        let Boolean = json!({"type":"boolean"});
        for Name in [
            "country",
            "search_lang",
            "ui_lang",
            "freshness",
            "goggles_id",
        ] {
            Query.insert(Name.into(), String.clone());
        }
        for Name in [
            "spellcheck",
            "text_decorations",
            "extra_snippets",
            "summary",
            "enable_rich_callback",
            "include_fetch_metadata",
            "operators",
            "operators_fallback",
        ] {
            Query.insert(Name.into(), Boolean.clone());
        }
        Query.insert(
            "q".into(),
            json!({"type":"string","minLength":1,"maxLength":600}),
        );
        Query.insert(
            "count".into(),
            json!({"type":"integer","minimum":1,"maximum":20}),
        );
        Query.insert(
            "offset".into(),
            json!({"type":"integer","minimum":0,"maximum":9}),
        );
        Query.insert(
            "safesearch".into(),
            json!({"type":"string","enum":["off","moderate","strict"]}),
        );
        Query.insert(
            "units".into(),
            json!({"type":"string","enum":["metric","imperial"]}),
        );
        Query.insert(
            "goggles".into(),
            json!({"type":["string","array"],"items":{"type":"string"},"maxItems":3}),
        );
        Query.insert(
            "result_filter".into(),
            json!({"type":["string","array"],"items":{"type":"string"},"maxItems":16}),
        );
        for Name in [
            "x-loc-timezone",
            "x-loc-city",
            "x-loc-state",
            "x-loc-state-name",
            "x-loc-country",
            "x-loc-postal-code",
            "api-version",
            "user-agent",
        ] {
            Headers.insert(Name.into(), String.clone());
        }
        Headers.insert(
            "x-loc-lat".into(),
            json!({"type":"number","minimum":-90,"maximum":90}),
        );
        Headers.insert(
            "x-loc-long".into(),
            json!({"type":"number","minimum":-180,"maximum":180}),
        );
        Headers.insert(
            "accept".into(),
            json!({"type":"string","enum":["application/json","*/*"]}),
        );
        Headers.insert(
            "cache-control".into(),
            json!({"type":"string","enum":["no-cache"]}),
        );
    }
    fn CheckInstance(Url: &reqwest::Url, Instance: &WebSearchInstance) -> Result<()> {
        if Url.scheme() != "https" || Instance.SecretRef.is_none() {
            return Err(Fault::New(
                "Research.Credential",
                "Brave Web Search requires HTTPS and a credential reference",
            ));
        }
        Ok(())
    }
    fn CheckQuery(Query: &Map<String, Value>) -> Result<()> {
        if Query
            .get("q")
            .and_then(Value::as_str)
            .is_some_and(|Query| Query.split_whitespace().count() > QueryWords)
        {
            return Err(Fault::New(
                "Research.Parameters",
                format!("Brave query exceeds {QueryWords} words"),
            ));
        }
        Ok(())
    }
    /// `result_filter` is one comma-separated value; other lists repeat the key.
    fn AppendQuery(Url: &mut reqwest::Url, Key: &str, Value: &Value) -> Result<()> {
        let Values = ScalarValues(Value)?;
        if Key == "result_filter" && Value.is_array() {
            Url.query_pairs_mut().append_pair(Key, &Values.join(","));
        } else {
            for Value in Values {
                Url.query_pairs_mut().append_pair(Key, &Value);
            }
        }
        Ok(())
    }
    fn Credential(Token: &str) -> (&'static str, String) {
        ("x-subscription-token", Token.to_owned())
    }
    fn Results(Native: &Value) -> Option<&Value> {
        Native.pointer("/web/results")
    }
    fn Conforms(Native: &Value) -> bool {
        Native["type"] == "search"
    }
}
ImplementWebSearchProvider!(BraveSearch);
