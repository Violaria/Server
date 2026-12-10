use super::*;

#[tokio::test]
async fn skippedOverlapsPaginateAndRestoreWithoutNewSessions() {
    let fixture = Fixture::new(flow()).await;
    fixture
        .host
        .startServiceTriggers(TriggerConfig { maxActive: 1 })
        .unwrap();
    let mut definition = eventDefinition("skip");
    definition.overlap = "skip".into();
    enable(&fixture.host, &publish(&fixture.host, definition).await).await;
    let first = fixture
        .host
        .deliverTriggerEvent(
            &armillaryHost::Caller::LocalOwner,
            "skip",
            &delivery("first"),
        )
        .await
        .unwrap();
    fireState(&fixture.host, "skip", &first.id, "submitted").await;
    for index in 0..105 {
        let view = fixture
            .host
            .deliverTriggerEvent(
                &armillaryHost::Caller::LocalOwner,
                "skip",
                &delivery(&format!("other-{index}")),
            )
            .await
            .unwrap();
        assert_eq!(view.state, "skipped");
        assert_eq!(view.error.unwrap().code, "trigger.overlap");
        assert!(view.sessionId.is_none());
    }
    assert_eq!(
        fixture
            .host
            .sessions(&armillaryHost::Caller::LocalOwner)
            .await
            .unwrap()
            .len(),
        1
    );
    let page = fixture.host.triggerHistory("skip", None).await.unwrap();
    assert_eq!(page.items.len(), 100);
    let last = fixture
        .host
        .triggerHistory("skip", Some(page.nextCursor.unwrap().parse().unwrap()))
        .await
        .unwrap();
    assert_eq!(last.items.len(), 6);
    assert!(last.nextCursor.is_none());
    let mut ids = page
        .items
        .iter()
        .map(|value| value.id.clone())
        .collect::<Vec<_>>();
    ids.extend(last.items.iter().map(|value| value.id.clone()));
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 106);
    fixture.host.stop().await;
    let before = fixture
        .host
        .store
        .triggerFire("skip", &first.id)
        .await
        .unwrap();
    let backup = fixture._dir.path().join("backup");
    fixture.host.store.backup(&backup).await.unwrap();
    let restored = fixture._dir.path().join("restored");
    armillaryStore::Store::restore(&backup, &restored)
        .await
        .unwrap();
    let store = armillaryStore::Store::open(&restored).await.unwrap();
    assert_eq!(store.triggerFire("skip", &first.id).await.unwrap(), before);
    assert_eq!(
        store
            .triggerHistory("skip", None)
            .await
            .unwrap()
            .items
            .len(),
        100
    );
    assert_eq!(store.sessions().await.unwrap().len(), 1);
    store.close().await;
    fixture.model.abort();
}

#[tokio::test]
async fn changedDependenciesRequireAReviewedRevisionAndPreserveHistory() {
    let mut fixture = Fixture::new(flow()).await;
    fixture
        .host
        .startServiceTriggers(TriggerConfig { maxActive: 2 })
        .unwrap();
    enable(
        &fixture.host,
        &publish(&fixture.host, eventDefinition("drift")).await,
    )
    .await;
    let mut config = fixture.host.config.clone();
    config.jobs.as_mut().unwrap().workflowDescription = Some("Changed submission contract".into());
    fixture.host.stop().await;
    drop(fixture.host);
    fixture.host = Host::open(
        config,
        armillaryHost::HostExtensions {
            workflowNodes: vec![fixture.probe.clone()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    fixture
        .host
        .startServiceTriggers(TriggerConfig { maxActive: 2 })
        .unwrap();
    let first = fixture
        .host
        .deliverTriggerEvent(
            &armillaryHost::Caller::LocalOwner,
            "drift",
            &delivery("first"),
        )
        .await
        .unwrap();
    let failed = fireState(&fixture.host, "drift", &first.id, "failed").await;
    assert_eq!(failed.error.unwrap().code, "trigger.dependencyChanged");
    assert!(failed.sessionId.is_none());
    let current = fixture.host.trigger("drift").await.unwrap();
    let paused = fixture
        .host
        .setTriggerState(
            &armillaryHost::Caller::LocalOwner,
            "drift",
            &TriggerStateRequest {
                expectedVersion: current.version,
                state: "paused".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        fixture
            .host
            .setTriggerState(
                &armillaryHost::Caller::LocalOwner,
                "drift",
                &TriggerStateRequest {
                    expectedVersion: paused.version,
                    state: "enabled".into()
                }
            )
            .await
            .unwrap_err()
            .code,
        "trigger.dependencyChanged"
    );
    let mut definition = eventDefinition("drift");
    definition.revision = 2;
    let revised = fixture
        .host
        .publishTrigger(
            &armillaryHost::Caller::LocalOwner,
            &TriggerPublishRequest {
                expectedVersion: paused.version,
                definition,
            },
        )
        .await
        .unwrap();
    assert_eq!(revised.state, "paused");
    enable(&fixture.host, &revised).await;
    let mut second = delivery("second");
    second.revision = 2;
    let receipt = fixture
        .host
        .deliverTriggerEvent(&armillaryHost::Caller::LocalOwner, "drift", &second)
        .await
        .unwrap();
    fireState(&fixture.host, "drift", &receipt.id, "submitted").await;
    assert_eq!(
        fixture
            .host
            .triggerFire("drift", &first.id)
            .await
            .unwrap()
            .revision,
        1
    );
    fixture.finish().await;
}

#[tokio::test]
async fn revokedPublisherKeyEndsFutureFires() {
    let fixture = Fixture::new(flow()).await;
    let host = &fixture.host;
    let owner = armillaryHost::Caller::LocalOwner;
    host.startServiceTriggers(TriggerConfig { maxActive: 2 })
        .unwrap();
    let access = json!({"scopes":["triggers:write","sessions:write"],
        "grants":{"models":{"kind":"all"},"recipes":{"kind":"ids","ids":["r"]},"workspaces":{"kind":"ids","ids":["work"]}}});
    host.createPrincipal(
        &owner,
        serde_json::from_value(json!({"id":"publisher","name":"Publisher","access":access}))
            .unwrap(),
    )
    .await
    .unwrap();
    let key = host
        .createKey(
            &owner,
            "publisher",
            serde_json::from_value(json!({"name":"schedule","access":access})).unwrap(),
        )
        .await
        .unwrap();
    let (caller, _) = host.authenticate(&key.secret).await.unwrap();
    for name in ["allowed", "revoked"] {
        let published = host
            .publishTrigger(
                &caller,
                &TriggerPublishRequest {
                    expectedVersion: 0,
                    definition: eventDefinition(name),
                },
            )
            .await
            .unwrap();
        enable(host, &published).await;
    }
    let first = host
        .deliverTriggerEvent(
            &armillaryHost::Caller::LocalOwner,
            "allowed",
            &delivery("first"),
        )
        .await
        .unwrap();
    let submitted = fireState(host, "allowed", &first.id, "submitted").await;
    assert_eq!(
        host.store
            .sessionPrincipal(submitted.sessionId.as_deref().unwrap())
            .await
            .unwrap()
            .as_deref(),
        Some("publisher")
    );
    host.revokeKey(
        &armillaryHost::Caller::LocalOwner,
        "publisher",
        &key.key.keyId,
    )
    .await
    .unwrap();
    let next = host
        .deliverTriggerEvent(
            &armillaryHost::Caller::LocalOwner,
            "revoked",
            &delivery("next"),
        )
        .await
        .unwrap();
    let failed = fireState(host, "revoked", &next.id, "failed").await;
    assert_eq!(failed.error.unwrap().code, "auth.keyRevoked");
    assert!(failed.sessionId.is_none());
    assert!(failed.runId.is_none());
    fixture.finish().await;
}

#[tokio::test]
async fn legacyTriggerNeedsAReviewedPublisher() {
    let mut fixture = Fixture::new(flow()).await;
    fixture
        .host
        .startServiceTriggers(TriggerConfig { maxActive: 2 })
        .unwrap();
    enable(
        &fixture.host,
        &publish(&fixture.host, eventDefinition("legacy")).await,
    )
    .await;
    let config = fixture.host.config.clone();
    fixture.host.stop().await;
    drop(fixture.host);
    let pool = sqlx::SqlitePool::connect(&format!(
        "sqlite:{}",
        config.dataDir.join("armillarium.sqlite3").display()
    ))
    .await
    .unwrap();
    // A migrated revision has no publisher. The Store upgrade test checks
    // this representation against a database created before the column existed.
    sqlx::query("UPDATE triggerDefinitions SET publisher=NULL WHERE triggerId='legacy'")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    fixture.host = Host::open(
        config,
        armillaryHost::HostExtensions {
            workflowNodes: vec![fixture.probe.clone()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    fixture
        .host
        .startServiceTriggers(TriggerConfig { maxActive: 2 })
        .unwrap();
    let first = fixture
        .host
        .deliverTriggerEvent(
            &armillaryHost::Caller::LocalOwner,
            "legacy",
            &delivery("old"),
        )
        .await
        .unwrap();
    let failed = fireState(&fixture.host, "legacy", &first.id, "failed").await;
    assert_eq!(failed.error.unwrap().code, "trigger.invalid");
    assert!(failed.sessionId.is_none());

    let current = fixture.host.trigger("legacy").await.unwrap();
    let paused = fixture
        .host
        .setTriggerState(
            &armillaryHost::Caller::LocalOwner,
            "legacy",
            &TriggerStateRequest {
                expectedVersion: current.version,
                state: "paused".into(),
            },
        )
        .await
        .unwrap();
    let mut definition = current.definition;
    definition.revision += 1;
    let revised = fixture
        .host
        .publishTrigger(
            &armillaryHost::Caller::LocalOwner,
            &TriggerPublishRequest {
                expectedVersion: paused.version,
                definition,
            },
        )
        .await
        .unwrap();
    enable(&fixture.host, &revised).await;
    let mut event = delivery("reviewed");
    event.revision = 2;
    let next = fixture
        .host
        .deliverTriggerEvent(&armillaryHost::Caller::LocalOwner, "legacy", &event)
        .await
        .unwrap();
    let submitted = fireState(&fixture.host, "legacy", &next.id, "submitted").await;
    assert!(submitted.runId.is_some());
    fixture.finish().await;
}
