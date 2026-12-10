use super::*;

// Astra's independently resolved target identity is retained even when URL and
// model are identical. Armillary adds durable per-instance accounting and keeps
// the native transport's credential reference; URL is never an account key.
#[tokio::test]
async fn sameUrlAndModelKeepCredentialsAndSettledUsageOnTheSelectedAccount() {
    let (dir, store, context, _, _) = fixture().await;
    let (url, calls, server) = http().await;
    let mut secrets = BTreeMap::new();
    for id in ["a", "b"] {
        let path = dir.path().join(format!("key-{id}"));
        std::fs::write(&path, format!("fixture-key-{id}")).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        secrets.insert(id.to_owned(), path);
    }
    let drivers = Arc::new(nativeDrivers(&store, secrets, None));
    let mut requirements = requirements();
    requirements.profiles.clear();
    let messages = [textMessage("user", "account attribution")];
    for id in ["a", "b"] {
        let mut target = target(id, "local-brain");
        target.model.instance.endpoint = url.clone();
        vllmTarget(&mut target, &drivers);
        target.model.instance.secretRef = Some(id.into());
        persistTarget(&store, &target, &policy(), &requirements).await;
        let prepared = PreparedModel::admit(
            drivers.clone(),
            &target,
            &policy(),
            &requirements,
            ModelInput {
                owner: ArmillaryCore::InferenceOwner::Session(&context),
                messages: &messages,
                tools: &[],
                remaining: 20,
            },
        )
        .unwrap();
        let measured = admitAttempt(
            &store,
            &context,
            &prepared,
            &format!("measure-{id}"),
            GatewayPurpose::Measure,
            None,
        )
        .await;
        let grant = prepared
            .grant(
                Arc::new(store.clone()),
                &measured.attemptId,
                ModelPhase::Measure,
            )
            .await
            .unwrap();
        prepared.measure(grant).await.unwrap();
        let attempt = admitAttempt(
            &store,
            &context,
            &prepared,
            id,
            GatewayPurpose::Generate,
            Some(20),
        )
        .await;
        let grant = prepared
            .grant(
                Arc::new(store.clone()),
                &attempt.attemptId,
                ModelPhase::Generate,
            )
            .await
            .unwrap();
        let output = prepared
            .generate(
                grant,
                &Events {
                    store: store.clone(),
                    attempt: attempt.attemptId.clone(),
                },
            )
            .await
            .unwrap();
        store
            .journal("s", &context.runId)
            .commitSampling(
                &SamplingReservation {
                    id: attempt.attemptId,
                    tokens: 20,
                },
                &output,
            )
            .await
            .unwrap();
    }
    assert_eq!(
        *calls.credentials.lock().unwrap(),
        vec![
            Some("Bearer fixture-key-a".into()),
            Some("Bearer fixture-key-b".into())
        ]
    );
    assert_eq!(calls.chat.load(Ordering::SeqCst), 2);
    let store = Store::open(dir.path()).await.unwrap();
    for id in ["a", "b"] {
        let query:GatewayUsageQuery=serde_json::from_value(json!({"fromUnixMs":0,"untilUnixMs":9007199254740991_u64,"limit":10,"instanceId":id,"state":"settled"})).unwrap();
        let page = store.gatewayUsage(&query).await.unwrap();
        assert_eq!(page.items.len(), 2);
        assert!(
            page.items
                .iter()
                .all(|item| item.attempt.decision.target.instance.id == id)
        );
        let generation = page
            .items
            .iter()
            .find(|item| item.call.callId == id)
            .unwrap();
        assert_eq!(
            generation.attempt.usage.as_ref().unwrap().quantities[0]
                .quantity
                .as_deref(),
            Some("5")
        );
        assert!(
            !serde_json::to_string(&page)
                .unwrap()
                .contains("fixture-key")
        );
    }
    server.abort();
}
