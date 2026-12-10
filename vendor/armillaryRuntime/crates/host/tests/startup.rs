//! Independent Hosts must finish initialization before serving any operation.
use armillaryHost::{Host, HostConfig};
use serde_json::json;

async fn cycle() {
    for _ in 0..12 {
        let dir = tempfile::tempdir().unwrap();
        let config: HostConfig = serde_json::from_value(json!({
            "dataDir":dir.path().join("data"),
            "workspaces":{"work":dir.path()},
            "readDescription":"Read workspace text."
        }))
        .unwrap();
        let host = Host::open(config, armillaryHost::HostExtensions::default())
            .await
            .unwrap();
        assert!(host.store.ready().await);
        host.stop().await;
    }
}

#[tokio::test]
async fn independentHostStartup0() {
    cycle().await;
}
#[tokio::test]
async fn independentHostStartup1() {
    cycle().await;
}
#[tokio::test]
async fn independentHostStartup2() {
    cycle().await;
}
#[tokio::test]
async fn independentHostStartup3() {
    cycle().await;
}

#[tokio::test]
async fn metaAnnouncesTheRegisteredFeaturesAndLimitsOfThisHost() {
    let dir = tempfile::tempdir().unwrap();
    let config: HostConfig = serde_json::from_value(json!({
        "dataDir":dir.path().join("data"),
        "workspaces":{"work":dir.path()},
        "readDescription":"Read workspace text."
    }))
    .unwrap();
    let host = Host::open(config, armillaryHost::HostExtensions::default())
        .await
        .unwrap();
    let meta = host.meta();
    host.stop().await;
    assert_eq!(meta.supportedProtocols, ["2.0"]);
    let always: Vec<_> = armillaryProtocol::FEATURES
        .iter()
        .filter_map(|(name, when)| (*when == "always").then_some(*name))
        .collect();
    assert_eq!(meta.features, always);
    assert!(meta.features.contains(&"workflowSubmissionPreview".into()));
    assert!(meta.features.contains(&"attentionView".into()));
    assert_eq!(meta.features[0], "jobNotices");
    assert_eq!(meta.features[37], "sessionInputQueue");
    assert!(!meta.features.contains(&"sessionCronTools".into()));
    assert!(!meta.features.contains(&"serviceTriggers".into()));
    assert_eq!(
        meta.limits,
        json!({
            "requestBytes":1048576,
            "memoryRequestBytes":16777216,
            "eventPage":256,
            "oneMainRunPerSession":true,
            "workflowValueBytes":65536,
            "workflowSchemaDepth":32,
            "workflowMappingDepth":16,
            "workflowExpandedNodes":32,
            "workflowNesting":4,
            "workflowCollectionItems":16,
            "workflowIterations":16,
            "workflowConcurrency":8,
            "workflowAttempts":3,
            "workflowLeafSeconds":300,
            "workflowSeconds":2592000,
            "workflowExpressionDepth":16,
            "workflowExpressionNodes":256,
            "workflowRetryDelayMilliseconds":300000
        })
    );
}
