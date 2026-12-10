use super::*;
use reqwest::Method;

#[tokio::test]
async fn serviceTriggerRoutesRequireAuthAndPreserveDeliveryReceipts() {
    let fixture = Fixture::withTriggers(false, false, true).await;
    for (method, path) in [
        (Method::GET, "/api/v2/triggers"),
        (Method::POST, "/api/v2/triggers"),
        (Method::POST, "/api/v2/triggers/preview"),
        (Method::GET, "/api/v2/triggers/event"),
        (Method::POST, "/api/v2/triggers/event/state"),
        (Method::POST, "/api/v2/triggers/event/events"),
        (Method::GET, "/api/v2/triggers/event/history"),
        (Method::GET, "/api/v2/triggers/event/fires/absent"),
        (Method::POST, "/api/v2/triggers/event/fires/absent/decision"),
    ] {
        assert_eq!(
            fixture
                .client
                .request(method, format!("{}{path}", fixture.url))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
    }
    assert!(
        fixture
            .service
            .host
            .meta()
            .features
            .contains(&"serviceTriggers".into())
    );
    let definition = json!({"id":"event","revision":1,"recipe":{"id":"agent","revision":1},"workspaceId":"a","schedule":{"kind":"event","name":"ready","payloadSchema":{"type":"object","required":["value"]}},"action":{"kind":"prompt","input":"no-tool","eventPayload":false},"overlap":"defer","expiresAtUnixMs":0});
    let response = fixture
        .request(Method::POST, "/api/v2/triggers")
        .json(&json!({"expectedVersion":0,"definition":definition}))
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    let view: Value = response.json().await.unwrap();
    ValidateDocument("TriggerView", &view).unwrap();
    assert_eq!(view["state"], "paused");
    let event =
        json!({"revision":1,"name":"ready","idempotencyKey":"original","payload":{"value":"星"}});
    assert_eq!(
        fixture
            .request(Method::POST, "/api/v2/triggers/event/events")
            .json(&event)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    let enabled = fixture
        .request(Method::POST, "/api/v2/triggers/event/state")
        .json(&json!({"expectedVersion":view["version"],"state":"enabled"}))
        .send()
        .await
        .unwrap();
    assert!(enabled.status().is_success());
    let enabled: Value = enabled.json().await.unwrap();
    let invalid = fixture
        .request(Method::POST, "/api/v2/triggers/event/events")
        .json(&json!({"revision":1,"name":"ready","idempotencyKey":"invalid","payload":{}}))
        .send()
        .await
        .unwrap();
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
    let delivered = fixture
        .request(Method::POST, "/api/v2/triggers/event/events")
        .json(&event)
        .send()
        .await
        .unwrap();
    assert!(delivered.status().is_success());
    let receipt: Value = delivered.json().await.unwrap();
    ValidateDocument("TriggerFireView", &receipt).unwrap();
    let firePath = format!(
        "/api/v2/triggers/event/fires/{}",
        receipt["id"].as_str().unwrap()
    );
    let completed = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let reply: Value = fixture
                .request(Method::GET, &firePath)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if reply["run"]["state"] == "completed" {
                break reply;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(completed["state"], "submitted");
    assert_eq!(
        fixture
            .service
            .host
            .sessions(&ArmillaryHost::Caller::LocalOwner,)
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(
        fixture
            .request(Method::POST, "/api/v2/triggers/event/state")
            .json(&json!({"expectedVersion":enabled["version"],"state":"paused"}))
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    let repeat: Value = fixture
        .request(Method::POST, "/api/v2/triggers/event/events")
        .json(&event)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(repeat["id"], receipt["id"]);
    assert_eq!(repeat["sessionId"], completed["sessionId"]);
    let mut changed = event.clone();
    changed["payload"] = json!({"value":"changed"});
    let conflict = fixture
        .request(Method::POST, "/api/v2/triggers/event/events")
        .json(&changed)
        .send()
        .await
        .unwrap();
    assert_eq!(conflict.status(), StatusCode::CONFLICT);
    assert_eq!(
        fixture
            .request(Method::GET, "/api/v2/triggers/event/history?before=wrong")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    let history: Value = fixture
        .request(Method::GET, "/api/v2/triggers/event/history")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("TriggerHistory", &history).unwrap();
    assert_eq!(history["items"].as_array().unwrap().len(), 1);
    fixture.stop().await;
    let noScheduler = Fixture::new(false).await;
    assert_eq!(
        noScheduler
            .request(Method::GET, "/api/v2/triggers")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_IMPLEMENTED
    );
    noScheduler.stop().await;
}
