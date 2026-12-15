use ArmillaryDrivers::{Capabilities, HttpTransport};
use ArmillaryProtocol::ResolvedCapability;
use ArmillaryServerPorts::CapabilityDriver;
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc};

fn Resolved(
    Driver: &str,
    Capability: &str,
    Endpoint: &str,
    Parameters: serde_json::Value,
) -> ResolvedCapability {
    serde_json::from_value(json!({
        "Capability":{"Id":Capability,"Revision":1,"Version":"1.0.0","InputSchema":{"type":"object"},"OutputSchema":{"type":"object"},"ParametersSchema":{"type":"object"},"Streaming":false,"SideEffect":"None"},
        "Binding":{"Id":"b","Revision":1,"Capability":{"Id":Capability},"Instance":{"Id":"i"},"Model":"fixture","Parameters":Parameters,"TimeoutSeconds":5,"MaxInputBytes":65536,"MaxOutputBytes":65536},
        "Instance":{"Id":"i","Revision":1,"Driver":Driver,"Endpoint":Endpoint,"ResourceGroup":"g","MaxConcurrency":1,"Parameters":{}},
        "DriverDigest":"d"
    }))
    .unwrap()
}

#[test]
fn EachCapabilityProviderOwnsItsEndpointBodyAndParameters() {
    let Drivers = Capabilities::BuiltIn(&Arc::new(HttpTransport::New(BTreeMap::new()).unwrap()));
    let Find = |Id: &str| -> Arc<dyn CapabilityDriver> {
        Drivers
            .iter()
            .find(|Driver| Driver.Manifest().Id == Id)
            .unwrap()
            .clone()
    };
    let Ids: Vec<_> = Drivers.iter().map(|Driver| Driver.Manifest().Id).collect();
    assert_eq!(
        Ids,
        [
            "OpenAI-Embeddings",
            "Cohere-Rerank",
            "Ollama-Embeddings",
            "RAGFlow",
            "Elasticsearch",
            "MediaWiki",
            "Confluence",
            "JMAP"
        ]
    );
    let Texts = json!({"Texts":["a","b"]});
    let Ranking = json!({"Query":"q","Documents":["a","b"],"TopN":1});
    let Openai = Resolved(
        "OpenAI-Embeddings",
        "Text.Embedding",
        "http://127.0.0.1:1",
        json!({"Dimensions":8}),
    );
    let Ollama = Resolved(
        "Ollama-Embeddings",
        "Text.Embedding",
        "http://127.0.0.1:1/api",
        json!({}),
    );
    let Cohere = Resolved(
        "Cohere-Rerank",
        "Text.Rerank",
        "http://127.0.0.1:1/v1",
        json!({}),
    );
    // Three providers, three different native requests for their own input.
    let Digests = [
        Find("OpenAI-Embeddings")
            .Preflight(&Openai, &Texts)
            .unwrap(),
        Find("Ollama-Embeddings")
            .Preflight(&Ollama, &Texts)
            .unwrap(),
        Find("Cohere-Rerank").Preflight(&Cohere, &Ranking).unwrap(),
    ];
    assert!(Digests[0] != Digests[1] && Digests[1] != Digests[2]);
    // A provider refuses another provider's instance, capability, input and parameters.
    assert_eq!(
        Find("Ollama-Embeddings")
            .Validate(&Openai)
            .unwrap_err()
            .Code,
        "Driver.Missing"
    );
    assert!(Find("Cohere-Rerank").Preflight(&Cohere, &Texts).is_err());
    assert!(
        Find("OpenAI-Embeddings")
            .Preflight(&Openai, &Ranking)
            .is_err()
    );
    let Dimensioned = Resolved(
        "Cohere-Rerank",
        "Text.Rerank",
        "http://127.0.0.1:1/v1",
        json!({"Dimensions":8}),
    );
    assert_eq!(
        Find("Cohere-Rerank")
            .Validate(&Dimensioned)
            .unwrap_err()
            .Code,
        "Binding.Parameters"
    );
    // Only Ollama reads keep-alive and GPU instance parameters.
    for Driver in &Drivers {
        let Manifest = Driver.Manifest();
        let Properties = &Manifest.InstanceParametersSchema.unwrap()["properties"];
        assert_eq!(
            Properties.get("KeepAliveSeconds").is_some(),
            Manifest.Id == "Ollama-Embeddings"
        );
    }
}
