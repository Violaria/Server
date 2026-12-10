//! SearXNG JSON search.
use super::*;

pub struct SearxngSearch {
    engine: Engine,
}
impl Service for SearxngSearch {
    const ID: &'static str = "searxng";
    const SNIPPET: &'static str = "content";
    fn engine(&self) -> &Engine {
        &self.engine
    }
    fn parameters(query: &mut Map<String, Value>, _headers: &mut Map<String, Value>) {
        let string = json!({"type":"string","maxLength":16384});
        let boolean = json!({"type":"boolean"});
        for name in [
            "engines",
            "categories",
            "language",
            "theme",
            "enabled_engines",
            "disabled_engines",
            "enabled_plugins",
            "disabled_plugins",
            "autocomplete",
            "preferences",
        ] {
            query.insert(name.into(), string.clone());
        }
        query.insert(
            "q".into(),
            json!({"type":"string","minLength":1,"maxLength":4096}),
        );
        query.insert(
            "pageno".into(),
            json!({"type":"integer","minimum":1,"maximum":1000}),
        );
        query.insert(
            "safesearch".into(),
            json!({"type":"integer","minimum":0,"maximum":2}),
        );
        query.insert(
            "time_range".into(),
            json!({"type":"string","enum":["","day","month","year"]}),
        );
        query.insert("format".into(), json!({"type":"string","enum":["json"]}));
        query.insert("image_proxy".into(), boolean.clone());
    }
    fn checkQuery(query: &Map<String, Value>) -> Result<()> {
        if query.get("format").is_some_and(|format| format != "json") {
            return Err(Fault::new(
                "research.parameters",
                "SearXNG research requires JSON output",
            ));
        }
        Ok(())
    }
    /// SearXNG answers HTML unless JSON is requested.
    fn complete(effective: &mut Value) {
        effective["query"]["format"] = json!("json");
    }
    fn credential(token: &str) -> (&'static str, String) {
        ("authorization", format!("Bearer {token}"))
    }
    fn results(native: &Value) -> Option<&Value> {
        native.get("results")
    }
    /// A search response always carries its result list.
    fn conforms(native: &Value) -> bool {
        native.get("results").is_some()
    }
    fn partialErrors(native: &Value) -> Vec<Value> {
        native["unresponsive_engines"]
            .as_array()
            .cloned()
            // A response that lists no unresponsive engines reports no partial errors.
            .unwrap_or_default()
    }
}
webSearchProvider!(SearxngSearch);
