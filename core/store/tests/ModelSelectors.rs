use ArmillaryProtocol::*;
use ArmillaryServerPorts::ModelResults::Selectors;
use ArmillaryStore::Store;
use serde_json::json;
use std::collections::BTreeMap;
#[tokio::test]
async fn SelectorModelInstanceAndRenderedPromptSurviveNewRevisionsAndReopen() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Instance = json!({"Id":"local","Revision":1,"Driver":"Fixture","Endpoint":"http://127.0.0.1:1","ResourceGroup":"gpu","MaxConcurrency":1,"Parameters":{}});
    let Model = json!({"Id":"selector","Revision":1,"Instance":{"Id":"local"},"ProviderModel":"judge","ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}});
    let mut Source = Model.clone();
    Source["Id"] = json!("brain");
    Source["Recipe"] = json!({"Version":"1","Profile":"Candidates","CandidateSelection":{"Kind":"Model","Binding":{"Id":"selector"},"Prompt":{"Id":"judge","Language":"en"}}});
    let Prompt = json!({"Id":"judge","Revision":1,"Variants":{"en":"Evaluate candidates in {{workspaceId}}.","zh-CN":"依据证据选择。"},"Variables":["workspaceId"]});
    for (Kind, Value) in [
        ("Instances", Instance),
        ("Bindings", Model.clone()),
        ("Prompts", Prompt.clone()),
        ("Bindings", Source),
        (
            "Recipes",
            json!({"Id":"Agent","Revision":1,"ModelRoute":{"Id":"brain"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":[],"RequireApproval":[]},"Budget":{"MaxTurns":4,"MaxOutputTokens":4096,"TimeoutSeconds":30}}),
        ),
    ] {
        if Kind == "Recipes" {
            ModelRoutes::Single(&Store, "brain", 1).await;
        }
        Store.PublishConfig(Kind, 0, Value).await.unwrap();
    }
    let Values = BTreeMap::from([("workspaceId".into(), "local-workspace".into())]);
    // A Session resolves each configuration ID once and records the revision.
    let (mut Snapshot, Revisions) = ArmillaryStore::References::Resolving(BTreeMap::new(), async {
        let mut Snapshot = Store
            .Resolve(
                &VersionRef {
                    Id: "Agent".into(),
                    Revision: 1,
                },
                &Values,
            )
            .await?;
        assert!(
            Selectors::Validate(&Snapshot).is_err(),
            "unfrozen selectors are rejected"
        );
        Store.PinModelSelectors(&mut Snapshot, &Values).await?;
        Ok(Snapshot)
    })
    .await
    .unwrap();
    Snapshot.ConfigurationRevisions = Some(Revisions.clone());
    let Saved = Snapshot.ModelSelectors.clone();
    assert_eq!(
        Saved.as_ref().unwrap()["brain@1"].Prompt.Content,
        "Evaluate candidates in local-workspace."
    );
    Store
        .CreateSession(
            "Session",
            "local-workspace",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let mut Newer = Model;
    Newer["Revision"] = json!(2);
    Newer["Parameters"] = json!({"temperature":0.9});
    Store.PublishConfig("Bindings", 1, Newer).await.unwrap();
    let mut Newer = Prompt;
    Newer["Revision"] = json!(2);
    Newer["Variants"]["en"] = json!("different criteria");
    Store.PublishConfig("Prompts", 1, Newer).await.unwrap();
    Store.Close().await;
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Restored = Store.SessionSnapshot("Session").await.unwrap();
    assert_eq!(Restored.ModelSelectors, Saved);
    Selectors::Validate(&Restored).unwrap();
    // Pinning again with the recorded revisions reproduces the same selectors.
    ArmillaryStore::References::Resolving(
        Revisions,
        Store.PinModelSelectors(&mut Snapshot, &Values),
    )
    .await
    .unwrap();
    assert_eq!(
        Snapshot.ModelSelectors, Saved,
        "exact revisions never become newest revisions"
    );
    let Selector = Snapshot
        .ModelSelectors
        .as_mut()
        .unwrap()
        .get_mut("brain@1")
        .unwrap();
    Selector
        .Model
        .Binding
        .Recipe
        .as_mut()
        .unwrap()
        .CandidateSelection = Some(serde_json::from_value(json!({"Kind":"Manual"})).unwrap());
    assert!(Selectors::Validate(&Snapshot).is_err());
    Store.Close().await;
}

#[path = "../../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
