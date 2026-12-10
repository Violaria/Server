#[path = "Support/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryHost::{Host, HostConfig, HostExtensions};
use ArmillaryProtocol::*;
use serde_json::{Value, json};
use std::{path::Path, sync::Arc};

fn config(root: &Path) -> HostConfig {
    serde_json::from_value(json!({"dataDir":root.join("data"),"workspaces":{"work":root},"researchEgress":{"lan":{"mode":"direct"}},"readDescription":"Read configured text"})).unwrap()
}
fn scope() -> Value {
    json!({"id":"lan-scope","revision":1,"publicWeb":false,"allowedOrigins":["http://127.0.0.1:9888"],"allowedPorts":[9888],"egressRef":"lan","maxRedirects":0,"timeoutMs":1000,"maxWireBytes":4096,"maxDecodedBytes":8192,"maxTextBytes":1024})
}
fn instance() -> Value {
    json!({"id":"search-local","revision":1,"provider":"searxng","endpoint":"http://127.0.0.1:9888/search","scope":{"id":"lan-scope","revision":1},"maxConcurrency":2})
}
fn searchRecipe() -> Value {
    json!({"id":"search","revision":1,"instance":{"id":"search-local","revision":1},"nativeParameters":{"query":{"language":"en","engines":"brave"}},"allowedOverrides":["/query/pageno"],"allowedDomains":[],"blockedDomains":[],"maxResults":10})
}
async fn seed(host: &Host) {
    for (kind, body) in [
        (
            "instances",
            json!({"id":"brain-host","revision":1,"driver":"vLLM","endpoint":"http://127.0.0.1:1","resourceGroup":"test","maxConcurrency":1,"parameters":{"contextMeter":"utf8Estimate"}}),
        ),
        (
            "bindings",
            json!({"id":"brain","revision":1,"instance":{"id":"brain-host","revision":1},"providerModel":"fixture","contextTokens":32768,"maxOutputTokens":1024,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}}),
        ),
        ("researchScopes", scope()),
        ("searchInstances", instance()),
        ("searchRecipes", searchRecipe()),
        (
            "recipes",
            json!({"id":"agent","revision":1,"modelRoute":{"id":"brain","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":[],"requireApproval":[]},"budget":{"maxTurns":4,"maxOutputTokens":4096,"timeoutSeconds":20}}),
        ),
    ] {
        if kind == "recipes" {
            crate::ModelRoutes::single(&host.store, "brain", 1).await;
        }
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, kind, 0, body)
            .await
            .unwrap();
    }
    let mut recipe = host.config("recipes", "agent", 1).await.unwrap();
    recipe["revision"] = json!(2);
    recipe["research"] = json!({"search":{"web":{"id":"search","revision":1}},"fetchScope":{"id":"lan-scope","revision":1},"budget":{"maxRequests":4,"maxTotalBytes":16384}});
    host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "recipes", 1, recipe)
        .await
        .unwrap();
}
async fn session(host: &Host, revision: u64) -> SessionView {
    host.createSession(
        &ArmillaryHost::Caller::LocalOwner,
        SessionCreate {
            anonymous: None,
            approvalMode: None,
            worktree: None,
            model: None,
            controls: None,
            recipe: VersionRef {
                id: "agent".into(),
                revision,
            }
            .into(),
            workspaceId: "work".into(),
        },
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn researchBindingsFreezeFullClosureAndLeaveHistoricalSessionsUnchanged() {
    let temp = tempfile::tempdir().unwrap();
    let host = Host::open(
        config(temp.path()),
        ArmillaryHost::HostExtensions::default(),
    )
    .await
    .unwrap();
    seed(&host).await;
    let old = session(&host, 1).await;
    let current = session(&host, 2).await;
    assert!(
        !json!(host.store.sessionSnapshot(&old.id).await.unwrap())
            .as_object()
            .unwrap()
            .contains_key("research")
    );
    let snapshot = host.store.sessionSnapshot(&current.id).await.unwrap();
    let resolved = snapshot.research.as_ref().unwrap();
    assert_eq!(
        resolved.search["web"].recipe.nativeParameters["query"]["engines"],
        "brave"
    );
    assert_eq!(resolved.egressDigests["lan"].len(), 64);
    let mut next = searchRecipe();
    next["revision"] = json!(2);
    next["nativeParameters"]["query"]["engines"] = json!("duckduckgo");
    host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "searchRecipes", 1, next)
        .await
        .unwrap();
    assert_eq!(
        host.store.sessionSnapshot(&current.id).await.unwrap(),
        snapshot
    );
    let another = session(&host, 2).await;
    assert_eq!(
        host.store
            .sessionSnapshot(&another.id)
            .await
            .unwrap()
            .research,
        snapshot.research
    );
    host.stop().await;
}

#[tokio::test]
async fn researchPublicationRejectsMissingAuthorityAndCredentialOverridesWithoutNetworkIo() {
    let temp = tempfile::tempdir().unwrap();
    let host = Host::open(
        config(temp.path()),
        ArmillaryHost::HostExtensions::default(),
    )
    .await
    .unwrap();
    let mut bad = scope();
    bad["egressRef"] = json!("missing");
    assert_eq!(
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "researchScopes", 0, bad)
            .await
            .unwrap_err()
            .code,
        "research.egressMissing"
    );
    let mut bad = scope();
    bad["allowedOrigins"] = json!(["http://127.0.0.1:9888/private"]);
    assert_eq!(
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "researchScopes", 0, bad)
            .await
            .unwrap_err()
            .code,
        "research.scope"
    );
    host.publishConfig(
        &ArmillaryHost::Caller::LocalOwner,
        "researchScopes",
        0,
        scope(),
    )
    .await
    .unwrap();
    let mut bad = instance();
    bad["provider"] = json!("retiredBing");
    assert_eq!(
        host.publishConfig(
            &ArmillaryHost::Caller::LocalOwner,
            "searchInstances",
            0,
            bad
        )
        .await
        .unwrap_err()
        .code,
        "research.providerMissing"
    );
    let mut bad = instance();
    bad["secretRef"] = json!("missing");
    assert_eq!(
        host.publishConfig(
            &ArmillaryHost::Caller::LocalOwner,
            "searchInstances",
            0,
            bad
        )
        .await
        .unwrap_err()
        .code,
        "research.credential"
    );
    let mut bad = instance();
    bad["endpoint"] = json!("http://127.0.0.1:9889/search");
    assert_eq!(
        host.publishConfig(
            &ArmillaryHost::Caller::LocalOwner,
            "searchInstances",
            0,
            bad
        )
        .await
        .unwrap_err()
        .code,
        "research.destination"
    );
    host.publishConfig(
        &ArmillaryHost::Caller::LocalOwner,
        "searchInstances",
        0,
        instance(),
    )
    .await
    .unwrap();
    let mut bad = searchRecipe();
    bad["allowedOverrides"] = json!(["/headers/authorization"]);
    assert_eq!(
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "searchRecipes", 0, bad)
            .await
            .unwrap_err()
            .code,
        "research.override"
    );
    let mut bad = searchRecipe();
    bad["nativeParameters"]["query"]["safesearch"] = json!(9);
    assert_eq!(
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "searchRecipes", 0, bad)
            .await
            .unwrap_err()
            .code,
        "research.parameters"
    );
    assert!(host.configs("searchRecipes").await.unwrap().is_empty());
    host.stop().await;
}

#[tokio::test]
async fn researchEgressChangesAfterRestartDoNotExpandExistingSessionAuthority() {
    let temp = tempfile::tempdir().unwrap();
    let mut machine = config(temp.path());
    let host = Host::open(machine.clone(), ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    seed(&host).await;
    let current = session(&host, 2).await;
    let before = host.store.sessionSnapshot(&current.id).await.unwrap();
    host.stop().await;
    drop(host);
    // This is only configuration publication. No proxy or provider is contacted.
    let egress = machine.researchEgress.get_mut("lan").unwrap();
    egress.mode = ArmillaryHost::ResearchEgressMode::RequiredProxy;
    egress.proxyEndpoint = Some("http://127.0.0.1:9999".into());
    let host = Host::open(machine, ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    let request = serde_json::from_value(json!({"input":"Must not dispatch"})).unwrap();
    let error = host
        .startRun(
            &ArmillaryHost::Caller::LocalOwner,
            &current.id,
            "after-policy-change",
            request,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "research.egressChanged");
    assert_eq!(
        host.store.sessionSnapshot(&current.id).await.unwrap(),
        before
    );
    let fresh = session(&host, 2).await;
    assert_ne!(
        host.store
            .sessionSnapshot(&fresh.id)
            .await
            .unwrap()
            .research
            .unwrap()
            .egressDigests,
        before.research.unwrap().egressDigests
    );
    host.stop().await;
}

#[tokio::test]
async fn researchCatalogIsTypedHonestPrivateAndRegistryRejectsDuplicates() {
    let temp = tempfile::tempdir().unwrap();
    let machine = config(temp.path());
    let host = Host::open(machine.clone(), ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    let value = json!(host.researchCapabilities());
    ArmillaryProtocol::ValidateDocument("ResearchCapabilities", &value).unwrap();
    assert_eq!(value["sessionToolsAvailable"], false);
    assert_eq!(value["egressRefs"], json!(["lan"]));
    assert_eq!(value["providers"].as_array().unwrap().len(), 2);
    assert!(!value.to_string().contains("127.0.0.1"));
    assert!(host.meta().features.contains(&"researchProviders".into()));
    host.stop().await;
    drop(host);
    let duplicate =
        ArmillaryDrivers::Research::SearxngSearch::new(&machine.researchEgress, Default::default())
            .unwrap();
    let result = Host::open(
        machine,
        HostExtensions {
            searchProviders: vec![Arc::new(duplicate)],
            ..HostExtensions::default()
        },
    )
    .await;
    assert_eq!(result.err().unwrap().code, "research.providerDuplicate");
}
