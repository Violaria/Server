//! RAGFlow's retrieval API (0.2x): `POST /api/v1/retrieval`.
use super::*;

pub struct RagFlow {
    pub Transport: Arc<HttpTransport>,
}
/// Datasets listed when a service is probed.
const Datasets: u64 = 100;

fn Api(Endpoint: &str, Path: &str) -> String {
    format!("{}/api/v1/{Path}", Endpoint.trim_end_matches('/'))
}
fn Fraction(Value: &Value) -> bool {
    Value
        .as_f64()
        .is_some_and(|Number| (0.0..=1.0).contains(&Number))
}
impl Provider for RagFlow {
    const Id: &'static str = "RAGFlow";
    const Capability: &'static str = "Text.Retrieve";
    const Family: &'static str = "RAGFlow";
    const Model: bool = false;
    /// RAGFlow answers 401 before it reads a request that has no valid key.
    const Refusals: &'static [u16] = &[401];
    fn Transport(&self) -> &HttpTransport {
        &self.Transport
    }
    fn ProbeEndpoint(&self, Instance: &BackendInstance) -> Option<String> {
        Some(Api(
            &Instance.Endpoint,
            &format!("datasets?page=1&page_size={Datasets}"),
        ))
    }
    fn Collections(&self, Body: &Value) -> Vec<Value> {
        Body["data"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|Dataset| {
                let mut Listed = json!({
                    "Id": Dataset["id"].as_str()?,
                    "Name": Dataset["name"].as_str()?,
                });
                if let Some(Count) = Dataset["document_count"].as_u64() {
                    Listed["Documents"] = json!(Count);
                }
                Some(Listed)
            })
            .collect()
    }
    fn Parameters(&self, Parameters: &serde_json::Map<String, Value>) -> Result<()> {
        if !Parameters.contains_key("Datasets") {
            return Err(Fault::New(
                "Binding.Parameters",
                "A RAGFlow knowledge base names the datasets it searches",
            ));
        }
        for (Key, Value) in Parameters {
            let Valid = match Key.as_str() {
                "Datasets" => Value.as_array().is_some_and(|Items| {
                    (1..=64).contains(&Items.len()) && Items.iter().all(|Id| BoundedText(Id, 64))
                }),
                "SimilarityThreshold" | "VectorWeight" => Fraction(Value),
                "Candidates" => Value
                    .as_u64()
                    .is_some_and(|Count| (1..=1024).contains(&Count)),
                "RerankModel" => BoundedText(Value, 256),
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
        let mut Body = json!({
            "question": Query,
            "dataset_ids": Parameters["Datasets"],
            "page": 1,
            "page_size": Limit,
        });
        for (Name, Parameter) in [
            ("similarity_threshold", "SimilarityThreshold"),
            ("vector_similarity_weight", "VectorWeight"),
            ("top_k", "Candidates"),
            ("rerank_id", "RerankModel"),
        ] {
            if let Some(Value) = Parameters.get(Parameter) {
                Body[Name] = Value.clone();
            }
        }
        Ok((Api(&Resolved.Instance.Endpoint, "retrieval"), Body))
    }
    fn Accepted(&self, Body: &Value) -> Result<()> {
        // Failures arrive as 200 with a code and a message.
        if Body["code"].as_i64() == Some(0) {
            return Ok(());
        }
        Err(InvalidOutput(&format!(
            "RAGFlow refused the request: {}",
            Body["message"]
                .as_str()
                .unwrap_or("no reason given")
                .chars()
                .take(300)
                .collect::<String>()
        )))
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
        let (_, Limit) = Retrieval(Input, &Resolved.Binding.Parameters)?;
        let Chunks = Body["data"]["chunks"]
            .as_array()
            .ok_or_else(|| InvalidOutput("RAGFlow returned no chunk list"))?;
        let Passages: Vec<_> = Chunks
            .iter()
            .filter_map(|Chunk| {
                Passage(
                    Chunk["content"].as_str()?,
                    Chunk["document_keyword"]
                        .as_str()
                        .or_else(|| Chunk["document_name"].as_str()),
                    None,
                    None,
                    Chunk["similarity"].as_f64(),
                )
            })
            .take(Limit as usize)
            .collect();
        let Summary = json!({"Passages":Passages.len()});
        Ok((json!({"Passages":Passages}), Summary))
    }
}
ImplementCapabilityDriver!(
    RagFlow,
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
            "Instance":{"Id":"i","Revision":1,"Driver":"RAGFlow","Endpoint":"http://127.0.0.1:1/","ResourceGroup":"g","MaxConcurrency":1,"Parameters":{}},
            "DriverDigest":"0".repeat(64)
        }))
        .unwrap()
    }
    fn Driver() -> RagFlow {
        RagFlow {
            Transport: Arc::new(HttpTransport::New(BTreeMap::new()).unwrap()),
        }
    }

    #[test]
    fn AQueryGoesToTheBoundDatasetsAndItsChunksBecomePassages() {
        let Base = Resolved(json!({"Datasets":["d1"],"VectorWeight":0.7,"Limit":2}));
        Validate(&Driver(), &Base).unwrap();
        let (Url, Body) = Request(&Driver(), &Base, &json!({"Query":"备份"})).unwrap();
        assert_eq!(Url, "http://127.0.0.1:1/api/v1/retrieval");
        assert_eq!(Body["dataset_ids"], json!(["d1"]));
        assert_eq!(Body["page_size"], 2);
        let Answer = json!({"code":0,"data":{"chunks":[
            {"content":"每日备份","document_keyword":"GitLab.md","similarity":0.8},
            {"content":" "},
        ]}});
        Driver().Accepted(&Answer).unwrap();
        let (Data, _) = Driver()
            .Output(&Base, &json!({"Query":"备份"}), &Answer)
            .unwrap();
        assert_eq!(
            Data,
            json!({"Passages":[{"Text":"每日备份","Title":"GitLab.md","Score":0.8}]})
        );
    }
    #[test]
    fn ARefusalUnderASuccessfulStatusAndABaseWithoutDatasetsAreErrors() {
        let Error = Driver()
            .Accepted(&json!({"code":102,"message":"no such dataset"}))
            .unwrap_err();
        assert!(Error.Message.contains("no such dataset"));
        for Parameters in [
            json!({}),
            json!({"Datasets":[]}),
            json!({"Datasets":["d"],"VectorWeight":2}),
            json!({"Datasets":["d"],"Unknown":1}),
        ] {
            assert_eq!(
                Validate(&Driver(), &Resolved(Parameters)).unwrap_err().Code,
                "Binding.Parameters"
            );
        }
    }
}
