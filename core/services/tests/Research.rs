#[path = "../../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryProtocol::*;
use ArmillaryServerCore::{Host, HostConfig, HostExtensions};
use serde_json::{Value, json};
use std::{path::Path, sync::Arc};

fn Config(Root: &Path) -> HostConfig {
    serde_json::from_value(json!({"DataDir":Root.join("data"),"Workspaces":{"work":Root},"ResearchEgress":{"lan":{"Mode":"Direct"}},"ReadDescription":"Read configured text"})).unwrap()
}
fn Scope() -> Value {
    json!({"Id":"lan-scope","Revision":1,"PublicWeb":false,"AllowedOrigins":["http://127.0.0.1:9888"],"AllowedPorts":[9888],"EgressRef":"lan","MaxRedirects":0,"TimeoutMs":1000,"MaxWireBytes":4096,"MaxDecodedBytes":8192,"MaxTextBytes":1024})
}
fn Instance() -> Value {
    json!({"Id":"search-local","Revision":1,"Provider":"Searxng","Endpoint":"http://127.0.0.1:9888/search","Scope":{"Id":"lan-scope"},"MaxConcurrency":2})
}
fn SearchRecipe() -> Value {
    json!({"Id":"Search","Revision":1,"Instance":{"Id":"search-local"},"NativeParameters":{"Query":{"language":"en","engines":"brave"}},"AllowedOverrides":["/Query/pageno"],"AllowedDomains":[],"BlockedDomains":[],"MaxResults":10})
}
async fn Seed(Host: &Host) {
    for (Kind, Body) in [
        (
            "Instances",
            json!({"Id":"brain-host","Revision":1,"Driver":"vLLM","Endpoint":"http://127.0.0.1:1","ResourceGroup":"test","MaxConcurrency":1,"Parameters":{"ContextMeter":"Utf8Estimate"}}),
        ),
        (
            "Bindings",
            json!({"Id":"brain","Revision":1,"Instance":{"Id":"brain-host"},"ProviderModel":"fixture","ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}}),
        ),
        ("ResearchScopes", Scope()),
        ("SearchInstances", Instance()),
        ("SearchRecipes", SearchRecipe()),
        (
            "Recipes",
            json!({"Id":"Agent","Revision":1,"ModelRoute":{"Id":"brain"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":[],"RequireApproval":[]},"Budget":{"MaxTurns":4,"MaxOutputTokens":4096,"TimeoutSeconds":20}}),
        ),
    ] {
        if Kind == "Recipes" {
            crate::ModelRoutes::Single(&Host.Store, "brain", 1).await;
        }
        Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, Kind, 0, Body)
            .await
            .unwrap();
    }
    let mut Recipe = Host.Config("Recipes", "Agent", 1).await.unwrap();
    Recipe["Revision"] = json!(2);
    Recipe["Research"] = json!({"Search":{"Web":{"Id":"Search"}},"FetchScope":{"Id":"lan-scope"},"Budget":{"MaxRequests":4,"MaxTotalBytes":16384}});
    Host.PublishConfig(
        &ArmillaryServerCore::Caller::LocalOwner,
        "Recipes",
        1,
        Recipe,
    )
    .await
    .unwrap();
}
async fn Session(Host: &Host, Revision: u64) -> SessionView {
    Host.CreateSession(
        &ArmillaryServerCore::Caller::LocalOwner,
        SessionCreate {
            Anonymous: None,
            ApprovalMode: None,
            Worktree: None,
            Model: None,
            Controls: None,
            Recipe: VersionRef {
                Id: "Agent".into(),
                Revision,
            }
            .into(),
            WorkspaceId: "work".into(),
        },
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn ResearchBindingsFreezeFullClosureAndLeaveHistoricalSessionsUnchanged() {
    let Temp = tempfile::tempdir().unwrap();
    let Host = Host::Open(
        Config(Temp.path()),
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    Seed(&Host).await;
    let Old = Session(&Host, 1).await;
    let Current = Session(&Host, 2).await;
    assert!(
        !json!(Host.Store.SessionSnapshot(&Old.Id).await.unwrap())
            .as_object()
            .unwrap()
            .contains_key("Research")
    );
    let Snapshot = Host.Store.SessionSnapshot(&Current.Id).await.unwrap();
    let Resolved = Snapshot.Research.as_ref().unwrap();
    assert_eq!(
        Resolved.Search["Web"].Recipe.NativeParameters["Query"]["engines"],
        "brave"
    );
    assert_eq!(Resolved.EgressDigests["lan"].len(), 64);
    let mut Next = SearchRecipe();
    Next["Revision"] = json!(2);
    Next["NativeParameters"]["Query"]["engines"] = json!("duckduckgo");
    Host.PublishConfig(
        &ArmillaryServerCore::Caller::LocalOwner,
        "SearchRecipes",
        1,
        Next,
    )
    .await
    .unwrap();
    assert_eq!(
        Host.Store.SessionSnapshot(&Current.Id).await.unwrap(),
        Snapshot
    );
    // A new Session resolves the search recipe to its newest revision.
    let Another = Session(&Host, 2).await;
    let Newest = Host
        .Store
        .SessionSnapshot(&Another.Id)
        .await
        .unwrap()
        .Research
        .unwrap();
    assert_eq!(Newest.Search["Web"].Recipe.Revision, 2);
    assert_eq!(
        Newest.Search["Web"].Recipe.NativeParameters["Query"]["engines"],
        "duckduckgo"
    );
    assert_eq!(
        Newest.Search["Web"].Instance,
        Resolved.Search["Web"].Instance
    );
    Host.Stop().await;
}

#[tokio::test]
async fn ResearchPublicationRejectsMissingAuthorityAndCredentialOverridesWithoutNetworkIo() {
    let Temp = tempfile::tempdir().unwrap();
    let Host = Host::Open(
        Config(Temp.path()),
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    let mut Bad = Scope();
    Bad["EgressRef"] = json!("missing");
    assert_eq!(
        Host.PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "ResearchScopes",
            0,
            Bad
        )
        .await
        .unwrap_err()
        .Code,
        "Research.EgressMissing"
    );
    let mut Bad = Scope();
    Bad["AllowedOrigins"] = json!(["http://127.0.0.1:9888/private"]);
    assert_eq!(
        Host.PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "ResearchScopes",
            0,
            Bad
        )
        .await
        .unwrap_err()
        .Code,
        "Research.Scope"
    );
    Host.PublishConfig(
        &ArmillaryServerCore::Caller::LocalOwner,
        "ResearchScopes",
        0,
        Scope(),
    )
    .await
    .unwrap();
    let mut Bad = Instance();
    Bad["Provider"] = json!("retiredBing");
    assert_eq!(
        Host.PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "SearchInstances",
            0,
            Bad
        )
        .await
        .unwrap_err()
        .Code,
        "Research.ProviderMissing"
    );
    let mut Bad = Instance();
    Bad["SecretRef"] = json!("missing");
    assert_eq!(
        Host.PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "SearchInstances",
            0,
            Bad
        )
        .await
        .unwrap_err()
        .Code,
        "Research.Credential"
    );
    let mut Bad = Instance();
    Bad["Endpoint"] = json!("http://127.0.0.1:9889/search");
    assert_eq!(
        Host.PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "SearchInstances",
            0,
            Bad
        )
        .await
        .unwrap_err()
        .Code,
        "Research.Destination"
    );
    Host.PublishConfig(
        &ArmillaryServerCore::Caller::LocalOwner,
        "SearchInstances",
        0,
        Instance(),
    )
    .await
    .unwrap();
    let mut Bad = SearchRecipe();
    Bad["AllowedOverrides"] = json!(["/Headers/Authorization"]);
    assert_eq!(
        Host.PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "SearchRecipes",
            0,
            Bad
        )
        .await
        .unwrap_err()
        .Code,
        "Research.Override"
    );
    let mut Bad = SearchRecipe();
    Bad["NativeParameters"]["Query"]["safesearch"] = json!(9);
    assert_eq!(
        Host.PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "SearchRecipes",
            0,
            Bad
        )
        .await
        .unwrap_err()
        .Code,
        "Research.Parameters"
    );
    assert!(Host.Configs("SearchRecipes").await.unwrap().is_empty());
    Host.Stop().await;
}

#[tokio::test]
async fn ResearchEgressChangesAfterRestartDoNotExpandExistingSessionAuthority() {
    let Temp = tempfile::tempdir().unwrap();
    let mut Machine = Config(Temp.path());
    let Host = Host::Open(
        Machine.clone(),
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    Seed(&Host).await;
    let Current = Session(&Host, 2).await;
    let Before = Host.Store.SessionSnapshot(&Current.Id).await.unwrap();
    Host.Stop().await;
    drop(Host);
    // This is only configuration publication. No proxy or provider is contacted.
    let Egress = Machine.ResearchEgress.get_mut("lan").unwrap();
    Egress.Mode = ArmillaryServerCore::ResearchEgressMode::RequiredProxy;
    Egress.ProxyEndpoint = Some("http://127.0.0.1:9999".into());
    let Host = Host::Open(
        Machine,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    let Request = serde_json::from_value(json!({"Input":"Must not dispatch"})).unwrap();
    let Error = Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Current.Id,
            "after-policy-change",
            Request,
        )
        .await
        .unwrap_err();
    assert_eq!(Error.Code, "Research.EgressChanged");
    assert_eq!(
        Host.Store.SessionSnapshot(&Current.Id).await.unwrap(),
        Before
    );
    let Fresh = Session(&Host, 2).await;
    assert_ne!(
        Host.Store
            .SessionSnapshot(&Fresh.Id)
            .await
            .unwrap()
            .Research
            .unwrap()
            .EgressDigests,
        Before.Research.unwrap().EgressDigests
    );
    Host.Stop().await;
}

#[tokio::test]
async fn ResearchCatalogIsTypedHonestPrivateAndRegistryRejectsDuplicates() {
    let Temp = tempfile::tempdir().unwrap();
    let Machine = Config(Temp.path());
    let Host = Host::Open(
        Machine.clone(),
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    let Value = json!(Host.ResearchCapabilities());
    ArmillaryProtocol::ValidateDocument("ResearchCapabilities", &Value).unwrap();
    assert_eq!(Value["SessionToolsAvailable"], false);
    assert_eq!(Value["EgressRefs"], json!(["lan"]));
    assert_eq!(Value["Providers"].as_array().unwrap().len(), 2);
    assert!(!Value.to_string().contains("127.0.0.1"));
    assert!(Host.Meta().Features.contains(&"ResearchProviders".into()));
    Host.Stop().await;
    drop(Host);
    let Duplicate =
        ArmillaryDrivers::Research::SearxngSearch::New(&Machine.ResearchEgress, Default::default())
            .unwrap();
    let Result = Host::Open(
        Machine,
        HostExtensions {
            SearchProviders: vec![Arc::new(Duplicate)],
            ..HostExtensions::New(ArmillaryServerOrchestration::Executors())
        },
    )
    .await;
    assert_eq!(Result.err().unwrap().Code, "Research.ProviderDuplicate");
}
