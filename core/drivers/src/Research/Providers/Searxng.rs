//! SearXNG JSON search.
use super::*;

pub struct SearxngSearch {
    Engine: Engine,
}
impl Service for SearxngSearch {
    const Id: &'static str = "Searxng";
    const Snippet: &'static str = "content";
    fn Engine(&self) -> &Engine {
        &self.Engine
    }
    fn Parameters(Query: &mut Map<String, Value>, _Headers: &mut Map<String, Value>) {
        let String = json!({"type":"string","maxLength":16384});
        let Boolean = json!({"type":"boolean"});
        for Name in [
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
            Query.insert(Name.into(), String.clone());
        }
        Query.insert(
            "q".into(),
            json!({"type":"string","minLength":1,"maxLength":4096}),
        );
        Query.insert(
            "pageno".into(),
            json!({"type":"integer","minimum":1,"maximum":1000}),
        );
        Query.insert(
            "safesearch".into(),
            json!({"type":"integer","minimum":0,"maximum":2}),
        );
        Query.insert(
            "time_range".into(),
            json!({"type":"string","enum":["","day","month","year"]}),
        );
        Query.insert("format".into(), json!({"type":"string","enum":["json"]}));
        Query.insert("image_proxy".into(), Boolean.clone());
    }
    fn CheckQuery(Query: &Map<String, Value>) -> Result<()> {
        if Query.get("format").is_some_and(|Format| Format != "json") {
            return Err(Fault::New(
                "Research.Parameters",
                "SearXNG research requires JSON output",
            ));
        }
        Ok(())
    }
    /// SearXNG answers HTML unless JSON is requested.
    fn Complete(Effective: &mut Value) {
        Effective["Query"]["format"] = json!("json");
    }
    fn Credential(Token: &str) -> (&'static str, String) {
        ("authorization", format!("Bearer {Token}"))
    }
    fn Results(Native: &Value) -> Option<&Value> {
        Native.get("results")
    }
    /// A search response always carries its result list.
    fn Conforms(Native: &Value) -> bool {
        Native.get("results").is_some()
    }
    fn PartialErrors(Native: &Value) -> Vec<Value> {
        // A response that lists no unresponsive engines reports no partial errors.
        Native["unresponsive_engines"]
            .as_array()
            .map_or_else(|| Default::default(), Clone::clone)
    }
}
ImplementWebSearchProvider!(SearxngSearch);
