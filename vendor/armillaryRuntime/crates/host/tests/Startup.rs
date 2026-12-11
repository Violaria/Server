//! Independent Hosts must finish initialization before serving any operation.
use ArmillaryHost::{Host, HostConfig};
use serde_json::json;

async fn Cycle() {
    for _ in 0..12 {
        let Dir = tempfile::tempdir().unwrap();
        let Config: HostConfig = serde_json::from_value(json!({
            "DataDir":Dir.path().join("data"),
            "Workspaces":{"work":Dir.path()},
            "readDescription":"Read workspace text."
        }))
        .unwrap();
        let Host = Host::Open(Config, ArmillaryHost::HostExtensions::default())
            .await
            .unwrap();
        assert!(Host.Store.Ready().await);
        Host.Stop().await;
    }
}

#[tokio::test]
async fn IndependentHostStartup0() {
    Cycle().await;
}
#[tokio::test]
async fn IndependentHostStartup1() {
    Cycle().await;
}
#[tokio::test]
async fn IndependentHostStartup2() {
    Cycle().await;
}
#[tokio::test]
async fn IndependentHostStartup3() {
    Cycle().await;
}

#[tokio::test]
async fn MetaAnnouncesTheRegisteredFeaturesAndLimitsOfThisHost() {
    let Dir = tempfile::tempdir().unwrap();
    let Config: HostConfig = serde_json::from_value(json!({
        "DataDir":Dir.path().join("data"),
        "Workspaces":{"work":Dir.path()},
        "readDescription":"Read workspace text."
    }))
    .unwrap();
    let Host = Host::Open(Config, ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    let Meta = Host.Meta();
    Host.Stop().await;
    assert_eq!(Meta.SupportedProtocols, ["2.0"]);
    let Always: Vec<_> = ArmillaryProtocol::Features
        .iter()
        .filter_map(|(Name, When)| (*When == "Always").then_some(*Name))
        .collect();
    assert_eq!(Meta.Features, Always);
    assert!(Meta.Features.contains(&"workflowSubmissionPreview".into()));
    assert!(Meta.Features.contains(&"attentionView".into()));
    assert_eq!(Meta.Features[0], "jobNotices");
    assert_eq!(Meta.Features[37], "sessionInputQueue");
    assert!(!Meta.Features.contains(&"sessionCronTools".into()));
    assert!(!Meta.Features.contains(&"serviceTriggers".into()));
    assert_eq!(
        Meta.Limits,
        json!({
            "RequestBytes":1048576,
            "MemoryRequestBytes":16777216,
            "EventPage":256,
            "OneMainRunPerSession":true,
            "WorkflowValueBytes":65536,
            "WorkflowSchemaDepth":32,
            "WorkflowMappingDepth":16,
            "WorkflowExpandedNodes":32,
            "WorkflowNesting":4,
            "WorkflowCollectionItems":16,
            "WorkflowIterations":16,
            "WorkflowConcurrency":8,
            "WorkflowAttempts":3,
            "WorkflowLeafSeconds":300,
            "WorkflowSeconds":2592000,
            "WorkflowExpressionDepth":16,
            "WorkflowExpressionNodes":256,
            "WorkflowRetryDelayMilliseconds":300000
        })
    );
}
