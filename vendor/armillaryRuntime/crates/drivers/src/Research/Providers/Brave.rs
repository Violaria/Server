//! Brave Web Search API.
use super::*;

/// Words the Brave API accepts in one query.
const QUERY_WORDS: usize = 75;
pub struct BraveSearch {
    engine: Engine,
}
impl Service for BraveSearch {
    const ID: &'static str = "braveWeb";
    const SNIPPET: &'static str = "description";
    fn engine(&self) -> &Engine {
        &self.engine
    }
    fn parameters(query: &mut Map<String, Value>, headers: &mut Map<String, Value>) {
        let string = json!({"type":"string","maxLength":16384});
        let boolean = json!({"type":"boolean"});
        for name in [
            "country",
            "search_lang",
            "ui_lang",
            "freshness",
            "goggles_id",
        ] {
            query.insert(name.into(), string.clone());
        }
        for name in [
            "spellcheck",
            "text_decorations",
            "extra_snippets",
            "summary",
            "enable_rich_callback",
            "include_fetch_metadata",
            "operators",
            "operators_fallback",
        ] {
            query.insert(name.into(), boolean.clone());
        }
        query.insert(
            "q".into(),
            json!({"type":"string","minLength":1,"maxLength":600}),
        );
        query.insert(
            "count".into(),
            json!({"type":"integer","minimum":1,"maximum":20}),
        );
        query.insert(
            "offset".into(),
            json!({"type":"integer","minimum":0,"maximum":9}),
        );
        query.insert(
            "safesearch".into(),
            json!({"type":"string","enum":["off","moderate","strict"]}),
        );
        query.insert(
            "units".into(),
            json!({"type":"string","enum":["metric","imperial"]}),
        );
        query.insert(
            "goggles".into(),
            json!({"type":["string","array"],"items":{"type":"string"},"maxItems":3}),
        );
        query.insert(
            "result_filter".into(),
            json!({"type":["string","array"],"items":{"type":"string"},"maxItems":16}),
        );
        for name in [
            "x-loc-timezone",
            "x-loc-city",
            "x-loc-state",
            "x-loc-state-name",
            "x-loc-country",
            "x-loc-postal-code",
            "api-version",
            "user-agent",
        ] {
            headers.insert(name.into(), string.clone());
        }
        headers.insert(
            "x-loc-lat".into(),
            json!({"type":"number","minimum":-90,"maximum":90}),
        );
        headers.insert(
            "x-loc-long".into(),
            json!({"type":"number","minimum":-180,"maximum":180}),
        );
        headers.insert(
            "accept".into(),
            json!({"type":"string","enum":["application/json","*/*"]}),
        );
        headers.insert(
            "cache-control".into(),
            json!({"type":"string","enum":["no-cache"]}),
        );
    }
    fn checkInstance(url: &reqwest::Url, instance: &WebSearchInstance) -> Result<()> {
        if url.scheme() != "https" || instance.secretRef.is_none() {
            return Err(Fault::new(
                "research.credential",
                "Brave Web Search requires HTTPS and a credential reference",
            ));
        }
        Ok(())
    }
    fn checkQuery(query: &Map<String, Value>) -> Result<()> {
        if query
            .get("q")
            .and_then(Value::as_str)
            .is_some_and(|query| query.split_whitespace().count() > QUERY_WORDS)
        {
            return Err(Fault::new(
                "research.parameters",
                format!("Brave query exceeds {QUERY_WORDS} words"),
            ));
        }
        Ok(())
    }
    /// `result_filter` is one comma-separated value; other lists repeat the key.
    fn appendQuery(url: &mut reqwest::Url, key: &str, value: &Value) -> Result<()> {
        let values = scalarValues(value)?;
        if key == "result_filter" && value.is_array() {
            url.query_pairs_mut().append_pair(key, &values.join(","));
        } else {
            for value in values {
                url.query_pairs_mut().append_pair(key, &value);
            }
        }
        Ok(())
    }
    fn credential(token: &str) -> (&'static str, String) {
        ("x-subscription-token", token.to_owned())
    }
    fn results(native: &Value) -> Option<&Value> {
        native.pointer("/web/results")
    }
    fn conforms(native: &Value) -> bool {
        native["type"] == "search"
    }
}
webSearchProvider!(BraveSearch);
