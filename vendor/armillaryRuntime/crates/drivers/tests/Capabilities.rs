use ArmillaryCore::CapabilityDriver;
use ArmillaryDrivers::{HttpTransport, Capabilities};
use ArmillaryProtocol::ResolvedCapability;
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc};

fn resolved(
    driver: &str,
    capability: &str,
    endpoint: &str,
    parameters: serde_json::Value,
) -> ResolvedCapability {
    serde_json::from_value(json!({
        "capability":{"id":capability,"revision":1,"version":"1.0.0","inputSchema":{"type":"object"},"outputSchema":{"type":"object"},"parametersSchema":{"type":"object"},"streaming":false,"sideEffect":"none"},
        "binding":{"id":"b","revision":1,"capability":{"id":capability,"revision":1},"instance":{"id":"i","revision":1},"model":"fixture","parameters":parameters,"timeoutSeconds":5,"maxInputBytes":65536,"maxOutputBytes":65536},
        "instance":{"id":"i","revision":1,"driver":driver,"endpoint":endpoint,"resourceGroup":"g","maxConcurrency":1,"parameters":{}},
        "driverDigest":"d"
    }))
    .unwrap()
}

#[test]
fn eachCapabilityProviderOwnsItsEndpointBodyAndParameters() {
    let drivers = Capabilities::builtIn(&Arc::new(HttpTransport::new(BTreeMap::new()).unwrap()));
    let find = |id: &str| -> Arc<dyn CapabilityDriver> {
        drivers
            .iter()
            .find(|driver| driver.manifest().id == id)
            .unwrap()
            .clone()
    };
    let ids: Vec<_> = drivers.iter().map(|driver| driver.manifest().id).collect();
    assert_eq!(
        ids,
        [
            "OpenAI-Embeddings",
            "Cohere-Rerank",
            "Ollama-Embeddings",
            "RAGFlow",
            "Elasticsearch",
            "MediaWiki",
            "Confluence"
        ]
    );
    let texts = json!({"texts":["a","b"]});
    let ranking = json!({"query":"q","documents":["a","b"],"topN":1});
    let openai = resolved(
        "OpenAI-Embeddings",
        "text.embedding",
        "http://127.0.0.1:1",
        json!({"dimensions":8}),
    );
    let ollama = resolved(
        "Ollama-Embeddings",
        "text.embedding",
        "http://127.0.0.1:1/api",
        json!({}),
    );
    let cohere = resolved(
        "Cohere-Rerank",
        "text.rerank",
        "http://127.0.0.1:1/v1",
        json!({}),
    );
    // Three providers, three different native requests for their own input.
    let digests = [
        find("OpenAI-Embeddings")
            .preflight(&openai, &texts)
            .unwrap(),
        find("Ollama-Embeddings")
            .preflight(&ollama, &texts)
            .unwrap(),
        find("Cohere-Rerank").preflight(&cohere, &ranking).unwrap(),
    ];
    assert!(digests[0] != digests[1] && digests[1] != digests[2]);
    // A provider refuses another provider's instance, capability, input and parameters.
    assert_eq!(
        find("Ollama-Embeddings")
            .validate(&openai)
            .unwrap_err()
            .code,
        "driver.missing"
    );
    assert!(find("Cohere-Rerank").preflight(&cohere, &texts).is_err());
    assert!(
        find("OpenAI-Embeddings")
            .preflight(&openai, &ranking)
            .is_err()
    );
    let dimensioned = resolved(
        "Cohere-Rerank",
        "text.rerank",
        "http://127.0.0.1:1/v1",
        json!({"dimensions":8}),
    );
    assert_eq!(
        find("Cohere-Rerank")
            .validate(&dimensioned)
            .unwrap_err()
            .code,
        "binding.parameters"
    );
    // Only Ollama reads keep-alive and GPU instance parameters.
    for driver in &drivers {
        let manifest = driver.manifest();
        let properties = &manifest.instanceParametersSchema.unwrap()["properties"];
        assert_eq!(
            properties.get("keepAliveSeconds").is_some(),
            manifest.id == "Ollama-Embeddings"
        );
    }
}
