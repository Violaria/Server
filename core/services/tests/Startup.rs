//! Independent Hosts must finish initialization before serving any operation.
use ArmillaryServerCore::{Host, HostConfig};
use serde_json::json;

async fn Cycle() {
    for _ in 0..12 {
        let Dir = tempfile::tempdir().unwrap();
        let Config: HostConfig = serde_json::from_value(json!({
            "DataDir":Dir.path().join("data"),
            "Workspaces":{"work":Dir.path()},
            "ReadDescription":"Read workspace text."
        }))
        .unwrap();
        let Host = Host::Open(
            Config,
            ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
        )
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
        "ReadDescription":"Read workspace text."
    }))
    .unwrap();
    let Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    let Meta = Host.Meta();
    Host.Stop().await;
    assert_eq!(Meta.SupportedProtocols, ["3.0"]);
    let Always: Vec<_> = ArmillaryProtocol::Features
        .iter()
        .filter_map(|(Name, When)| (*When == "Always").then_some(*Name))
        .collect();
    assert_eq!(Meta.Features, Always);
    assert!(Meta.Features.contains(&"WorkflowSubmissionPreview".into()));
    assert!(Meta.Features.contains(&"AttentionView".into()));
    assert_eq!(Meta.Features[0], "JobNotices");
    assert!(Meta.Features.contains(&"SessionInputQueue".into()));
    assert!(!Meta.Features.contains(&"SessionCronTools".into()));
    assert!(!Meta.Features.contains(&"ServiceTriggers".into()));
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

struct UnexpectedWake;

#[async_trait::async_trait]
impl ArmillaryServerPorts::Orchestration::BackgroundService for UnexpectedWake {
    async fn Wake(
        &self,
        _: tokio_util::sync::CancellationToken,
    ) -> ArmillaryServerCore::Result<()> {
        panic!("a rejected registration must not start")
    }
}

#[tokio::test]
async fn DuplicateMaintenanceRegistrationReleasesTheDirectoryForRetry() {
    use ArmillaryServerCore::{HostExtensions, ReadHostId};
    use std::sync::Arc;
    let Root = tempfile::tempdir().unwrap();
    let Config: HostConfig = serde_json::from_value(json!({
        "DataDir": Root.path().join("data"),
        "Workspaces": {"work":Root.path()},
        "ReadDescription": "Read text"
    }))
    .unwrap();
    let Extensions = || HostExtensions::New(ArmillaryServerOrchestration::Executors());
    let mut Duplicate = Extensions();
    Duplicate
        .Background
        .Register(
            "Memory capture",
            std::time::Duration::from_secs(60),
            Arc::new(UnexpectedWake),
        )
        .unwrap();
    let Error = Host::Open(Config.clone(), Duplicate)
        .await
        .err()
        .expect("duplicate registration");
    assert_eq!(Error.Code, "Config.Intervals");
    let Id = ReadHostId(&Config.DataDir).await.unwrap();
    let Host = Host::Open(Config, Extensions()).await.unwrap();
    assert_eq!(Host.HostId, Id);
    Host.Stop().await;
}
