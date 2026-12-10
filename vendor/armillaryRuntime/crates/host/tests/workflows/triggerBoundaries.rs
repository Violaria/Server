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
        .deliverTriggerEvent("skip", &delivery("first"))
        .await
        .unwrap();
    fireState(&fixture.host, "skip", &first.id, "submitted").await;
    for index in 0..105 {
        let view = fixture
            .host
            .deliverTriggerEvent("skip", &delivery(&format!("other-{index}")))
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
        .deliverTriggerEvent("drift", &delivery("first"))
        .await
        .unwrap();
    let failed = fireState(&fixture.host, "drift", &first.id, "failed").await;
    assert_eq!(failed.error.unwrap().code, "trigger.dependencyChanged");
    assert!(failed.sessionId.is_none());
    let current = fixture.host.trigger("drift").await.unwrap();
    let paused = fixture
        .host
        .setTriggerState(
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
        .deliverTriggerEvent("drift", &second)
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
