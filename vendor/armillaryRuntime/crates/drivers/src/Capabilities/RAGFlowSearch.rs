//! RAGFlow's retrieval API (0.2x): `POST /api/v1/retrieval`.
use super::*;

pub struct RagFlow {
    pub transport: Arc<HttpTransport>,
}
/// Datasets listed when a service is probed.
const DATASETS: u64 = 100;

fn api(endpoint: &str, path: &str) -> String {
    format!("{}/api/v1/{path}", endpoint.trim_end_matches('/'))
}
fn fraction(value: &Value) -> bool {
    value
        .as_f64()
        .is_some_and(|number| (0.0..=1.0).contains(&number))
}
impl Provider for RagFlow {
    const ID: &'static str = "RAGFlow";
    const CAPABILITY: &'static str = "text.retrieve";
    const FAMILY: &'static str = "ragFlow";
    const MODEL: bool = false;
    /// RAGFlow answers 401 before it reads a request that has no valid key.
    const REFUSALS: &'static [u16] = &[401];
    fn transport(&self) -> &HttpTransport {
        &self.transport
    }
    fn probeEndpoint(&self, instance: &BackendInstance) -> Option<String> {
        Some(api(
            &instance.endpoint,
            &format!("datasets?page=1&page_size={DATASETS}"),
        ))
    }
    fn collections(&self, body: &Value) -> Vec<Value> {
        body["data"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|dataset| {
                let mut listed = json!({
                    "id": dataset["id"].as_str()?,
                    "name": dataset["name"].as_str()?,
                });
                if let Some(count) = dataset["document_count"].as_u64() {
                    listed["documents"] = json!(count);
                }
                Some(listed)
            })
            .collect()
    }
    fn parameters(&self, parameters: &serde_json::Map<String, Value>) -> Result<()> {
        if !parameters.contains_key("datasets") {
            return Err(Fault::new(
                "binding.parameters",
                "A RAGFlow knowledge base names the datasets it searches",
            ));
        }
        for (key, value) in parameters {
            let valid = match key.as_str() {
                "datasets" => value.as_array().is_some_and(|items| {
                    (1..=64).contains(&items.len()) && items.iter().all(|id| boundedText(id, 64))
                }),
                "similarityThreshold" | "vectorWeight" => fraction(value),
                "candidates" => value
                    .as_u64()
                    .is_some_and(|count| (1..=1024).contains(&count)),
                "rerankModel" => boundedText(value, 256),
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
        let mut body = json!({
            "question": query,
            "dataset_ids": parameters["datasets"],
            "page": 1,
            "page_size": limit,
        });
        for (name, parameter) in [
            ("similarity_threshold", "similarityThreshold"),
            ("vector_similarity_weight", "vectorWeight"),
            ("top_k", "candidates"),
            ("rerank_id", "rerankModel"),
        ] {
            if let Some(value) = parameters.get(parameter) {
                body[name] = value.clone();
            }
        }
        Ok((api(&resolved.instance.endpoint, "retrieval"), body))
    }
    fn accepted(&self, body: &Value) -> Result<()> {
        // Failures arrive as 200 with a code and a message.
        if body["code"].as_i64() == Some(0) {
            return Ok(());
        }
        Err(invalidOutput(&format!(
            "RAGFlow refused the request: {}",
            body["message"]
                .as_str()
                .unwrap_or("no reason given")
                .chars()
                .take(300)
                .collect::<String>()
        )))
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
        let (_, limit) = retrieval(input, &resolved.binding.parameters)?;
        let chunks = body["data"]["chunks"]
            .as_array()
            .ok_or_else(|| invalidOutput("RAGFlow returned no chunk list"))?;
        let passages: Vec<_> = chunks
            .iter()
            .filter_map(|chunk| {
                passage(
                    chunk["content"].as_str()?,
                    chunk["document_keyword"]
                        .as_str()
                        .or_else(|| chunk["document_name"].as_str()),
                    None,
                    None,
                    chunk["similarity"].as_f64(),
                )
            })
            .take(limit as usize)
            .collect();
        let summary = json!({"passages":passages.len()});
        Ok((json!({"passages":passages}), summary))
    }
}
capabilityDriver!(RagFlow, ArmillaryCore::Gateway::Accounting::opaqueUsage);

#[cfg(test)]
mod Tests {
    use super::*;
    use std::collections::BTreeMap;

    fn resolved(parameters: Value) -> ResolvedCapability {
        serde_json::from_value(json!({
            "capability":{"id":"text.retrieve","revision":1,"version":"1.0.0","inputSchema":{"type":"object"},"outputSchema":{"type":"object"},"parametersSchema":{"type":"object"},"streaming":false,"sideEffect":"none"},
            "binding":{"id":"Notes","revision":1,"capability":{"id":"text.retrieve","revision":1},"instance":{"id":"i","revision":1},"parameters":parameters,"timeoutSeconds":5,"maxOutputBytes":65536},
            "instance":{"id":"i","revision":1,"driver":"RAGFlow","endpoint":"http://127.0.0.1:1/","resourceGroup":"g","maxConcurrency":1,"parameters":{}},
            "driverDigest":"0".repeat(64)
        }))
        .unwrap()
    }
    fn driver() -> RagFlow {
        RagFlow {
            transport: Arc::new(HttpTransport::new(BTreeMap::new()).unwrap()),
        }
    }

    #[test]
    fn aQueryGoesToTheBoundDatasetsAndItsChunksBecomePassages() {
        let base = resolved(json!({"datasets":["d1"],"vectorWeight":0.7,"limit":2}));
        validate(&driver(), &base).unwrap();
        let (url, body) = request(&driver(), &base, &json!({"query":"备份"})).unwrap();
        assert_eq!(url, "http://127.0.0.1:1/api/v1/retrieval");
        assert_eq!(body["dataset_ids"], json!(["d1"]));
        assert_eq!(body["page_size"], 2);
        let answer = json!({"code":0,"data":{"chunks":[
            {"content":"每日备份","document_keyword":"GitLab.md","similarity":0.8},
            {"content":" "},
        ]}});
        driver().accepted(&answer).unwrap();
        let (data, _) = driver()
            .output(&base, &json!({"query":"备份"}), &answer)
            .unwrap();
        assert_eq!(
            data,
            json!({"passages":[{"text":"每日备份","title":"GitLab.md","score":0.8}]})
        );
    }
    #[test]
    fn aRefusalUnderASuccessfulStatusAndABaseWithoutDatasetsAreErrors() {
        let error = driver()
            .accepted(&json!({"code":102,"message":"no such dataset"}))
            .unwrap_err();
        assert!(error.message.contains("no such dataset"));
        for parameters in [
            json!({}),
            json!({"datasets":[]}),
            json!({"datasets":["d"],"vectorWeight":2}),
            json!({"datasets":["d"],"unknown":1}),
        ] {
            assert_eq!(
                validate(&driver(), &resolved(parameters)).unwrap_err().code,
                "binding.parameters"
            );
        }
    }
}
