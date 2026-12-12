use super::*;

#[tokio::test]
async fn SkippedOverlapsPaginateAndRestoreWithoutNewSessions() {
    let Fixture = Fixture::New(Flow()).await;
    Fixture
        .Host
        .StartServiceTriggers(TriggerConfig { MaxActive: 1 })
        .unwrap();
    let mut Definition = EventDefinition("Skip");
    Definition.Overlap = "Skip".into();
    Enable(&Fixture.Host, &Publish(&Fixture.Host, Definition).await).await;
    let First = Fixture
        .Host
        .DeliverTriggerEvent(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Skip",
            &Delivery("First"),
        )
        .await
        .unwrap();
    FireState(&Fixture.Host, "Skip", &First.Id, "Submitted").await;
    for Index in 0..105 {
        let View = Fixture
            .Host
            .DeliverTriggerEvent(
                &ArmillaryServerCore::Caller::LocalOwner,
                "Skip",
                &Delivery(&format!("other-{Index}")),
            )
            .await
            .unwrap();
        assert_eq!(View.State, "Skipped");
        assert_eq!(View.Error.unwrap().Code, "Trigger.Overlap");
        assert!(View.SessionId.is_none());
    }
    assert_eq!(
        Fixture
            .Host
            .Sessions(&ArmillaryServerCore::Caller::LocalOwner)
            .await
            .unwrap()
            .len(),
        1
    );
    let Page = Fixture.Host.TriggerHistory("Skip", None).await.unwrap();
    assert_eq!(Page.Items.len(), 100);
    let Last = Fixture
        .Host
        .TriggerHistory("Skip", Some(Page.NextCursor.unwrap().parse().unwrap()))
        .await
        .unwrap();
    assert_eq!(Last.Items.len(), 6);
    assert!(Last.NextCursor.is_none());
    let mut Ids = Page
        .Items
        .iter()
        .map(|Value| Value.Id.clone())
        .collect::<Vec<_>>();
    Ids.extend(Last.Items.iter().map(|Value| Value.Id.clone()));
    Ids.sort();
    Ids.dedup();
    assert_eq!(Ids.len(), 106);
    Fixture.Host.Stop().await;
    let Before = Fixture
        .Host
        .Store
        .TriggerFire("Skip", &First.Id)
        .await
        .unwrap();
    let Backup = Fixture._Dir.path().join("backup");
    Fixture.Host.Store.Backup(&Backup).await.unwrap();
    let Restored = Fixture._Dir.path().join("restored");
    ArmillaryStore::Store::Restore(&Backup, &Restored)
        .await
        .unwrap();
    let Store = ArmillaryStore::Store::Open(&Restored).await.unwrap();
    assert_eq!(Store.TriggerFire("Skip", &First.Id).await.unwrap(), Before);
    assert_eq!(
        Store
            .TriggerHistory("Skip", None)
            .await
            .unwrap()
            .Items
            .len(),
        100
    );
    assert_eq!(Store.Sessions().await.unwrap().len(), 1);
    Store.Close().await;
    Fixture.Model.abort();
}

#[tokio::test]
async fn ChangedDependenciesRequireAReviewedRevisionAndPreserveHistory() {
    let mut Fixture = Fixture::New(Flow()).await;
    Fixture
        .Host
        .StartServiceTriggers(TriggerConfig { MaxActive: 2 })
        .unwrap();
    Enable(
        &Fixture.Host,
        &Publish(&Fixture.Host, EventDefinition("drift")).await,
    )
    .await;
    let mut Config = Fixture.Host.Config.clone();
    Config.Jobs.as_mut().unwrap().WorkflowDescription = Some("Changed submission contract".into());
    Fixture.Host.Stop().await;
    drop(Fixture.Host);
    Fixture.Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions {
            WorkflowNodes: vec![Fixture.Probe.clone()],
            ..ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors())
        },
    )
    .await
    .unwrap();
    Fixture
        .Host
        .StartServiceTriggers(TriggerConfig { MaxActive: 2 })
        .unwrap();
    let First = Fixture
        .Host
        .DeliverTriggerEvent(
            &ArmillaryServerCore::Caller::LocalOwner,
            "drift",
            &Delivery("First"),
        )
        .await
        .unwrap();
    let Failed = FireState(&Fixture.Host, "drift", &First.Id, "Failed").await;
    assert_eq!(Failed.Error.unwrap().Code, "Trigger.DependencyChanged");
    assert!(Failed.SessionId.is_none());
    let Current = Fixture.Host.Trigger("drift").await.unwrap();
    let Paused = Fixture
        .Host
        .SetTriggerState(
            &ArmillaryServerCore::Caller::LocalOwner,
            "drift",
            &TriggerStateRequest {
                ExpectedVersion: Current.Version,
                State: "Paused".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        Fixture
            .Host
            .SetTriggerState(
                &ArmillaryServerCore::Caller::LocalOwner,
                "drift",
                &TriggerStateRequest {
                    ExpectedVersion: Paused.Version,
                    State: "Enabled".into()
                }
            )
            .await
            .unwrap_err()
            .Code,
        "Trigger.DependencyChanged"
    );
    let mut Definition = EventDefinition("drift");
    Definition.Revision = 2;
    let Revised = Fixture
        .Host
        .PublishTrigger(
            &ArmillaryServerCore::Caller::LocalOwner,
            &TriggerPublishRequest {
                ExpectedVersion: Paused.Version,
                Definition,
            },
        )
        .await
        .unwrap();
    assert_eq!(Revised.State, "Paused");
    Enable(&Fixture.Host, &Revised).await;
    let mut Second = Delivery("Second");
    Second.Revision = 2;
    let Receipt = Fixture
        .Host
        .DeliverTriggerEvent(&ArmillaryServerCore::Caller::LocalOwner, "drift", &Second)
        .await
        .unwrap();
    FireState(&Fixture.Host, "drift", &Receipt.Id, "Submitted").await;
    assert_eq!(
        Fixture
            .Host
            .TriggerFire("drift", &First.Id)
            .await
            .unwrap()
            .Revision,
        1
    );
    Fixture.Finish().await;
}

#[tokio::test]
async fn RevokedPublisherKeyEndsFutureFires() {
    let Fixture = Fixture::New(Flow()).await;
    let Host = &Fixture.Host;
    let Owner = ArmillaryServerCore::Caller::LocalOwner;
    Host.StartServiceTriggers(TriggerConfig { MaxActive: 2 })
        .unwrap();
    let Access = json!({"Scopes":["Triggers:Write","Sessions:Write"],
        "Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"Ids","Ids":["r"]},"Workspaces":{"Kind":"Ids","Ids":["work"]}}});
    Host.CreatePrincipal(
        &Owner,
        serde_json::from_value(json!({"Id":"publisher","Name":"Publisher","Access":Access}))
            .unwrap(),
    )
    .await
    .unwrap();
    let Key = Host
        .CreateKey(
            &Owner,
            "publisher",
            serde_json::from_value(json!({"Name":"schedule","Access":Access})).unwrap(),
        )
        .await
        .unwrap();
    let (Caller, _) = Host.Authenticate(&Key.Secret).await.unwrap();
    for Name in ["allowed", "Revoked"] {
        let Published = Host
            .PublishTrigger(
                &Caller,
                &TriggerPublishRequest {
                    ExpectedVersion: 0,
                    Definition: EventDefinition(Name),
                },
            )
            .await
            .unwrap();
        Enable(Host, &Published).await;
    }
    let First = Host
        .DeliverTriggerEvent(
            &ArmillaryServerCore::Caller::LocalOwner,
            "allowed",
            &Delivery("First"),
        )
        .await
        .unwrap();
    let Submitted = FireState(Host, "allowed", &First.Id, "Submitted").await;
    assert_eq!(
        Host.Store
            .SessionPrincipal(Submitted.SessionId.as_deref().unwrap())
            .await
            .unwrap()
            .as_deref(),
        Some("publisher")
    );
    Host.RevokeKey(
        &ArmillaryServerCore::Caller::LocalOwner,
        "publisher",
        &Key.Key.KeyId,
    )
    .await
    .unwrap();
    let Next = Host
        .DeliverTriggerEvent(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Revoked",
            &Delivery("Next"),
        )
        .await
        .unwrap();
    let Failed = FireState(Host, "Revoked", &Next.Id, "Failed").await;
    assert_eq!(Failed.Error.unwrap().Code, "Auth.KeyRevoked");
    assert!(Failed.SessionId.is_none());
    assert!(Failed.RunId.is_none());
    Fixture.Finish().await;
}

#[tokio::test]
async fn LegacyTriggerNeedsAReviewedPublisher() {
    let mut Fixture = Fixture::New(Flow()).await;
    Fixture
        .Host
        .StartServiceTriggers(TriggerConfig { MaxActive: 2 })
        .unwrap();
    Enable(
        &Fixture.Host,
        &Publish(&Fixture.Host, EventDefinition("legacy")).await,
    )
    .await;
    let Config = Fixture.Host.Config.clone();
    Fixture.Host.Stop().await;
    drop(Fixture.Host);
    let Pool = sqlx::SqlitePool::connect(&format!(
        "sqlite:{}",
        Config.DataDir.join("armillarium.sqlite3").display()
    ))
    .await
    .unwrap();
    // A migrated revision has no publisher. The Store upgrade test checks
    // this representation against a database created before the column existed.
    sqlx::query("UPDATE TriggerDefinitions SET Publisher=NULL WHERE TriggerId='legacy'")
        .execute(&Pool)
        .await
        .unwrap();
    Pool.close().await;
    Fixture.Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions {
            WorkflowNodes: vec![Fixture.Probe.clone()],
            ..ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors())
        },
    )
    .await
    .unwrap();
    Fixture
        .Host
        .StartServiceTriggers(TriggerConfig { MaxActive: 2 })
        .unwrap();
    let First = Fixture
        .Host
        .DeliverTriggerEvent(
            &ArmillaryServerCore::Caller::LocalOwner,
            "legacy",
            &Delivery("old"),
        )
        .await
        .unwrap();
    let Failed = FireState(&Fixture.Host, "legacy", &First.Id, "Failed").await;
    assert_eq!(Failed.Error.unwrap().Code, "Trigger.Invalid");
    assert!(Failed.SessionId.is_none());

    let Current = Fixture.Host.Trigger("legacy").await.unwrap();
    let Paused = Fixture
        .Host
        .SetTriggerState(
            &ArmillaryServerCore::Caller::LocalOwner,
            "legacy",
            &TriggerStateRequest {
                ExpectedVersion: Current.Version,
                State: "Paused".into(),
            },
        )
        .await
        .unwrap();
    let mut Definition = Current.Definition;
    Definition.Revision += 1;
    let Revised = Fixture
        .Host
        .PublishTrigger(
            &ArmillaryServerCore::Caller::LocalOwner,
            &TriggerPublishRequest {
                ExpectedVersion: Paused.Version,
                Definition,
            },
        )
        .await
        .unwrap();
    Enable(&Fixture.Host, &Revised).await;
    let mut Event = Delivery("reviewed");
    Event.Revision = 2;
    let Next = Fixture
        .Host
        .DeliverTriggerEvent(&ArmillaryServerCore::Caller::LocalOwner, "legacy", &Event)
        .await
        .unwrap();
    let Submitted = FireState(&Fixture.Host, "legacy", &Next.Id, "Submitted").await;
    assert!(Submitted.RunId.is_some());
    Fixture.Finish().await;
}
