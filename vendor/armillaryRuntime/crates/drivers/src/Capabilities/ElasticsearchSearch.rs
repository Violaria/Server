//! Elasticsearch full-text search: `POST /{index}/_search`.
use super::*;

pub struct Elasticsearch {
    pub transport: Arc<HttpTransport>,
}
/// Characters of one highlighted part of a document, and parts taken from it.
const FRAGMENT_CHARACTERS: u64 = 800;
const FRAGMENTS: u64 = 3;

fn field(value: &Value) -> bool {
    value.as_str().is_some_and(|name| {
        !name.is_empty()
            && name.len() <= 256
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"_.@-".contains(&byte))
    })
}
/// An index name or pattern; a path separator would reach another API.
fn index(value: &Value) -> bool {
    value.as_str().is_some_and(|name| {
        !name.is_empty()
            && name.len() <= 255
            && !name.starts_with(['_', '-', '.'])
            && name.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"_.*,-".contains(&byte)
            })
    })
}
fn plain(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.clone()),
        Value::Array(items) => Some(
            items
                .iter()
                .filter_map(plain)
                .collect::<Vec<_>>()
                .join("\n"),
        ),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}
/// A document's value at a field, stored under its path or nested along it.
fn at<'a>(source: &'a Value, name: &str) -> Option<&'a Value> {
    source.get(name).or_else(|| {
        let mut value = source;
        for part in name.split('.') {
            value = value.get(part)?;
        }
        Some(value)
    })
}
impl Provider for Elasticsearch {
    const ID: &'static str = "Elasticsearch";
    const CAPABILITY: &'static str = "text.retrieve";
    const FAMILY: &'static str = "elasticsearch";
    const MODEL: bool = false;
    /// 401 and 403 refuse a credential, 429 a full search queue.
    const REFUSALS: &'static [u16] = &[401, 403, 429];
    fn transport(&self) -> &HttpTransport {
        &self.transport
    }
    /// A secret with a colon is a user and password, any other an API key.
    fn authorize(
        &self,
        request: reqwest::RequestBuilder,
        secret: String,
    ) -> reqwest::RequestBuilder {
        match secret.split_once(':') {
            Some((user, password)) => request.basic_auth(user, Some(password)),
            None => request.header("authorization", format!("ApiKey {secret}")),
        }
    }
    fn probeEndpoint(&self, instance: &BackendInstance) -> Option<String> {
        Some(instance.endpoint.clone())
    }
    fn parameters(&self, parameters: &serde_json::Map<String, Value>) -> Result<()> {
        for required in ["index", "textFields"] {
            if !parameters.contains_key(required) {
                return Err(Fault::new(
                    "binding.parameters",
                    "An Elasticsearch knowledge base names its index and the text fields to search",
                )
                .param("parameter", required));
            }
        }
        for (key, value) in parameters {
            let valid = match key.as_str() {
                "index" => index(value),
                // A field, or a field and the weight of its matches.
                "textFields" => value.as_array().is_some_and(|items| {
                    (1..=32).contains(&items.len())
                        && items.iter().all(|item| {
                            item.as_str().is_some_and(|text| {
                                let (name, weight) = text.split_once('^').unwrap_or((text, "1"));
                                field(&json!(name))
                                    && weight
                                        .parse::<f64>()
                                        .is_ok_and(|weight| weight > 0.0 && weight <= 1000.0)
                            })
                        })
                }),
                "titleField" | "locationField" | "urlField" => field(value),
                "filter" => value.is_object(),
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
        let parameters = &resolved.binding.parameters;
        let (query, limit) = retrieval(input, parameters)?;
        let fields = textFields(parameters);
        let mut search = json!({"bool":{"must":[{"multi_match":{
            "query": query,
            "fields": parameters["textFields"],
            "type": "best_fields",
            "tie_breaker": 0.3,
        }}]}});
        if let Some(filter) = parameters.get("filter") {
            search["bool"]["filter"] = json!([filter]);
        }
        let mut source = fields.clone();
        for name in ["titleField", "locationField", "urlField"] {
            source.extend(parameters[name].as_str().map(str::to_owned));
        }
        let highlighted: serde_json::Map<_, _> =
            fields.into_iter().map(|name| (name, json!({}))).collect();
        let body = json!({
            "size": limit,
            "query": search,
            "_source": source,
            "highlight": {
                "pre_tags": [""],
                "post_tags": [""],
                "fragment_size": FRAGMENT_CHARACTERS,
                "number_of_fragments": FRAGMENTS,
                "fields": highlighted,
            },
        });
        Ok((
            format!(
                "{}/{}/_search",
                resolved.instance.endpoint.trim_end_matches('/'),
                parameters["index"].as_str().expect("validated index")
            ),
            body,
        ))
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
        let parameters = &resolved.binding.parameters;
        let (_, limit) = retrieval(input, parameters)?;
        let fields = textFields(parameters);
        let hits = body["hits"]["hits"]
            .as_array()
            .ok_or_else(|| invalidOutput("Elasticsearch returned no hit list"))?;
        let passages: Vec<_> = hits
            .iter()
            .filter_map(|hit| {
                let source = &hit["_source"];
                let stated = |name: &str| {
                    parameters[name]
                        .as_str()
                        .and_then(|name| at(source, name))
                        .and_then(plain)
                };
                // The parts that match, or the document's own text.
                let content = fields
                    .iter()
                    .filter(|name| parameters["titleField"].as_str() != Some(name.as_str()))
                    .find_map(|name| plain(&hit["highlight"][name]))
                    .or_else(|| {
                        fields
                            .iter()
                            .rev()
                            .find_map(|name| at(source, name).and_then(plain))
                    })?;
                passage(
                    &content,
                    stated("titleField")
                        .or_else(|| plain(&hit["_id"]))
                        .as_deref(),
                    stated("locationField").as_deref(),
                    stated("urlField").as_deref(),
                    hit["_score"].as_f64(),
                )
            })
            .take(limit as usize)
            .collect();
        let summary = json!({"passages":passages.len()});
        Ok((json!({"passages":passages}), summary))
    }
}
/// The names of the fields searched, without their weights.
fn textFields(parameters: &Value) -> Vec<String> {
    parameters["textFields"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(|name| name.split('^').next().unwrap_or(name).to_owned())
        .collect()
}
capabilityDriver!(
    Elasticsearch,
    ArmillaryCore::Gateway::Accounting::opaqueUsage
);

#[cfg(test)]
mod Tests {
    use super::*;
    use std::collections::BTreeMap;

    fn resolved(parameters: Value) -> ResolvedCapability {
        serde_json::from_value(json!({
            "capability":{"id":"text.retrieve","revision":1,"version":"1.0.0","inputSchema":{"type":"object"},"outputSchema":{"type":"object"},"parametersSchema":{"type":"object"},"streaming":false,"sideEffect":"none"},
            "binding":{"id":"Notes","revision":1,"capability":{"id":"text.retrieve","revision":1},"instance":{"id":"i","revision":1},"parameters":parameters,"timeoutSeconds":5,"maxOutputBytes":65536},
            "instance":{"id":"i","revision":1,"driver":"Elasticsearch","endpoint":"http://127.0.0.1:1/","resourceGroup":"g","maxConcurrency":1,"parameters":{}},
            "driverDigest":"0".repeat(64)
        }))
        .unwrap()
    }
    fn driver() -> Elasticsearch {
        Elasticsearch {
            transport: Arc::new(HttpTransport::new(BTreeMap::new()).unwrap()),
        }
    }

    #[test]
    fn aQuerySearchesTheWeightedFieldsAndTheMatchingPartsBecomePassages() {
        let base = resolved(json!({
            "index":"notes","textFields":["title^2","meta.body"],
            "titleField":"title","urlField":"link",
        }));
        validate(&driver(), &base).unwrap();
        let (url, body) = request(&driver(), &base, &json!({"query":"backup","limit":3})).unwrap();
        assert_eq!(url, "http://127.0.0.1:1/notes/_search");
        assert_eq!(body["size"], 3);
        assert_eq!(
            body["query"]["bool"]["must"][0]["multi_match"]["fields"],
            json!(["title^2", "meta.body"])
        );
        let answer = json!({"hits":{"hits":[
            {"_id":"1","_score":4.5,"_source":{"title":"Backups","link":"https://n/1","meta":{"body":"whole"}},
             "highlight":{"title":["Backups"],"meta.body":["daily backup"]}},
            {"_id":"2","_score":1.0,"_source":{"meta":{"body":"whole text"}}},
        ]}});
        let (data, _) = driver()
            .output(&base, &json!({"query":"backup"}), &answer)
            .unwrap();
        assert_eq!(
            data,
            json!({"passages":[
                {"text":"daily backup","title":"Backups","url":"https://n/1","score":4.5},
                {"text":"whole text","title":"2","score":1.0},
            ]})
        );
    }
    #[test]
    fn anIndexNameCannotReachAnotherPath() {
        for index in ["../_cluster", "_all", "a/b", "A", ""] {
            assert_eq!(
                validate(
                    &driver(),
                    &resolved(json!({"index":index,"textFields":["body"]}))
                )
                .unwrap_err()
                .code,
                "binding.parameters"
            );
        }
    }
}
