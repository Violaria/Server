//! Elasticsearch full-text search: `POST /{index}/_search`.
use super::*;

pub struct Elasticsearch {
    pub Transport: Arc<HttpTransport>,
}
/// Characters of one highlighted part of a document, and parts taken from it.
const FragmentCharacters: u64 = 800;
const Fragments: u64 = 3;

fn Field(Value: &Value) -> bool {
    Value.as_str().is_some_and(|Name| {
        !Name.is_empty()
            && Name.len() <= 256
            && Name
                .bytes()
                .all(|Byte| Byte.is_ascii_alphanumeric() || b"_.@-".contains(&Byte))
    })
}
/// An index name or pattern; a path separator would reach another API.
fn Index(Value: &Value) -> bool {
    Value.as_str().is_some_and(|Name| {
        !Name.is_empty()
            && Name.len() <= 255
            && !Name.starts_with(['_', '-', '.'])
            && Name.bytes().all(|Byte| {
                Byte.is_ascii_lowercase() || Byte.is_ascii_digit() || b"_.*,-".contains(&Byte)
            })
    })
}
fn Plain(Value: &Value) -> Option<String> {
    match Value {
        Value::String(Text) => Some(Text.clone()),
        Value::Array(Items) => Some(
            Items
                .iter()
                .filter_map(Plain)
                .collect::<Vec<_>>()
                .join("\n"),
        ),
        Value::Number(Number) => Some(Number.to_string()),
        _ => None,
    }
}
/// A document's value at a field, stored under its path or nested along it.
fn At<'a>(Source: &'a Value, Name: &str) -> Option<&'a Value> {
    Source.get(Name).or_else(|| {
        let mut Value = Source;
        for Part in Name.split('.') {
            Value = Value.get(Part)?;
        }
        Some(Value)
    })
}
impl Provider for Elasticsearch {
    const Id: &'static str = "Elasticsearch";
    const Capability: &'static str = "Text.Retrieve";
    const Family: &'static str = "Elasticsearch";
    const Model: bool = false;
    /// 401 and 403 refuse a credential, 429 a full search queue.
    const Refusals: &'static [u16] = &[401, 403, 429];
    fn Transport(&self) -> &HttpTransport {
        &self.Transport
    }
    /// A secret with a colon is a user and password, any other an API key.
    fn Authorize(
        &self,
        Request: reqwest::RequestBuilder,
        Secret: String,
    ) -> reqwest::RequestBuilder {
        match Secret.split_once(':') {
            Some((User, Password)) => Request.basic_auth(User, Some(Password)),
            None => Request.header("authorization", format!("ApiKey {Secret}")),
        }
    }
    fn ProbeEndpoint(&self, Instance: &BackendInstance) -> Option<String> {
        Some(Instance.Endpoint.clone())
    }
    fn Parameters(&self, Parameters: &serde_json::Map<String, Value>) -> Result<()> {
        for Required in ["Index", "TextFields"] {
            if !Parameters.contains_key(Required) {
                return Err(Fault::New(
                    "Binding.Parameters",
                    "An Elasticsearch knowledge base names its index and the text fields to search",
                )
                .Param("Parameter", Required));
            }
        }
        for (Key, Value) in Parameters {
            let Valid = match Key.as_str() {
                "Index" => Index(Value),
                // A field, or a field and the weight of its matches.
                "TextFields" => Value.as_array().is_some_and(|Items| {
                    (1..=32).contains(&Items.len())
                        && Items.iter().all(|Item| {
                            Item.as_str().is_some_and(|Text| {
                                let (Name, Weight) = Text.split_once('^').unwrap_or((Text, "1"));
                                Field(&json!(Name))
                                    && Weight
                                        .parse::<f64>()
                                        .is_ok_and(|Weight| Weight > 0.0 && Weight <= 1000.0)
                            })
                        })
                }),
                "TitleField" | "LocationField" | "UrlField" => Field(Value),
                "Filter" => Value.is_object(),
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
        let Parameters = &Resolved.Binding.Parameters;
        let (Query, Limit) = Retrieval(Input, Parameters)?;
        let Fields = TextFields(Parameters);
        let mut Search = json!({"bool":{"must":[{"multi_match":{
            "query": Query,
            "fields": Parameters["TextFields"],
            "type": "best_fields",
            "tie_breaker": 0.3,
        }}]}});
        if let Some(Filter) = Parameters.get("Filter") {
            Search["bool"]["filter"] = json!([Filter]);
        }
        let mut Source = Fields.clone();
        for Name in ["TitleField", "LocationField", "UrlField"] {
            Source.extend(Parameters[Name].as_str().map(str::to_owned));
        }
        let Highlighted: serde_json::Map<_, _> =
            Fields.into_iter().map(|Name| (Name, json!({}))).collect();
        let Body = json!({
            "size": Limit,
            "query": Search,
            "_source": Source,
            "highlight": {
                "pre_tags": [""],
                "post_tags": [""],
                "fragment_size": FragmentCharacters,
                "number_of_fragments": Fragments,
                "fields": Highlighted,
            },
        });
        Ok((
            format!(
                "{}/{}/_search",
                Resolved.Instance.Endpoint.trim_end_matches('/'),
                Parameters["Index"].as_str().expect("validated index")
            ),
            Body,
        ))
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
        let Parameters = &Resolved.Binding.Parameters;
        let (_, Limit) = Retrieval(Input, Parameters)?;
        let Fields = TextFields(Parameters);
        let Hits = Body["hits"]["hits"]
            .as_array()
            .ok_or_else(|| InvalidOutput("Elasticsearch returned no hit list"))?;
        let Passages: Vec<_> = Hits
            .iter()
            .filter_map(|Hit| {
                let Source = &Hit["_source"];
                let Stated = |Name: &str| {
                    Parameters[Name]
                        .as_str()
                        .and_then(|Name| At(Source, Name))
                        .and_then(Plain)
                };
                // The parts that match, or the document's own text.
                let Content = Fields
                    .iter()
                    .filter(|Name| Parameters["TitleField"].as_str() != Some(Name.as_str()))
                    .find_map(|Name| Plain(&Hit["highlight"][Name]))
                    .or_else(|| {
                        Fields
                            .iter()
                            .rev()
                            .find_map(|Name| At(Source, Name).and_then(Plain))
                    })?;
                Passage(
                    &Content,
                    Stated("TitleField")
                        .or_else(|| Plain(&Hit["_id"]))
                        .as_deref(),
                    Stated("LocationField").as_deref(),
                    Stated("UrlField").as_deref(),
                    Hit["_score"].as_f64(),
                )
            })
            .take(Limit as usize)
            .collect();
        let Summary = json!({"Passages":Passages.len()});
        Ok((json!({"Passages":Passages}), Summary))
    }
}
/// The names of the fields searched, without their weights.
fn TextFields(Parameters: &Value) -> Vec<String> {
    Parameters["TextFields"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(|Name| {
            Name.split('^')
                .next()
                .expect("split always yields at least one field")
                .to_owned()
        })
        .collect()
}
ImplementCapabilityDriver!(
    Elasticsearch,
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
            "Binding":{"Id":"Notes","Revision":1,"Capability":{"Id":"Text.Retrieve"},"Instance":{"Id":"i"},"Parameters":Parameters,"TimeoutSeconds":5,"MaxOutputBytes":65536},
            "Instance":{"Id":"i","Revision":1,"Driver":"Elasticsearch","Endpoint":"http://127.0.0.1:1/","ResourceGroup":"g","MaxConcurrency":1,"Parameters":{}},
            "DriverDigest":"0".repeat(64)
        }))
        .unwrap()
    }
    fn Driver() -> Elasticsearch {
        Elasticsearch {
            Transport: Arc::new(HttpTransport::New(BTreeMap::new()).unwrap()),
        }
    }

    #[test]
    fn AQuerySearchesTheWeightedFieldsAndTheMatchingPartsBecomePassages() {
        let Base = Resolved(json!({
            "Index":"notes","TextFields":["title^2","meta.body"],
            "TitleField":"title","UrlField":"link",
        }));
        Validate(&Driver(), &Base).unwrap();
        let (Url, Body) = Request(&Driver(), &Base, &json!({"Query":"backup","Limit":3})).unwrap();
        assert_eq!(Url, "http://127.0.0.1:1/notes/_search");
        assert_eq!(Body["size"], 3);
        assert_eq!(
            Body["query"]["bool"]["must"][0]["multi_match"]["fields"],
            json!(["title^2", "meta.body"])
        );
        let Answer = json!({"hits":{"hits":[
            {"_id":"1","_score":4.5,"_source":{"title":"Backups","link":"https://n/1","meta":{"body":"whole"}},
             "highlight":{"title":["Backups"],"meta.body":["daily backup"]}},
            {"_id":"2","_score":1.0,"_source":{"meta":{"body":"whole text"}}},
        ]}});
        let (Data, _) = Driver()
            .Output(&Base, &json!({"Query":"backup"}), &Answer)
            .unwrap();
        assert_eq!(
            Data,
            json!({"Passages":[
                {"Text":"daily backup","Title":"Backups","Url":"https://n/1","Score":4.5},
                {"Text":"whole text","Title":"2","Score":1.0},
            ]})
        );
    }
    #[test]
    fn AnIndexNameCannotReachAnotherPath() {
        for Index in ["../_cluster", "_all", "a/b", "A", ""] {
            assert_eq!(
                Validate(
                    &Driver(),
                    &Resolved(json!({"Index":Index,"TextFields":["body"]}))
                )
                .unwrap_err()
                .Code,
                "Binding.Parameters"
            );
        }
    }
}
