use super::*;
use reqwest::Method;

#[tokio::test]
async fn theStageSettingsAreReadAndWrittenVersionByVersionUnderTheConfigurationScopes() {
    let fixture = Fixture::new(false).await;
    for method in [Method::GET, Method::POST] {
        let status = fixture
            .client
            .request(method, format!("{}/api/v2/stage", fixture.url))
            .send()
            .await
            .unwrap()
            .status();
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }
    assert!(
        fixture
            .service
            .host
            .meta()
            .features
            .contains(&"stageSettings".into())
    );
    let initial: Value = fixture
        .request(Method::GET, "/api/v2/stage")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("StageSettings", &initial).unwrap();
    assert_eq!(
        initial,
        json!({"version":0,"without":[],"maxObjects":2,"emptyPercent":33})
    );
    let update = json!({"expectedVersion":0,"without":["dragon","hotAirBalloon"],"maxObjects":1,"emptyPercent":45});
    let stored: Value = fixture
        .request(Method::POST, "/api/v2/stage")
        .json(&update)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("StageSettings", &stored).unwrap();
    assert_eq!(
        stored,
        json!({"version":1,"without":["dragon","hotAirBalloon"],"maxObjects":1,"emptyPercent":45})
    );
    // A second writer that read version 0 is told the current version and changes nothing.
    let late = fixture
        .request(Method::POST, "/api/v2/stage")
        .json(&update)
        .send()
        .await
        .unwrap();
    assert_eq!(late.status(), StatusCode::CONFLICT);
    let fault: Value = late.json().await.unwrap();
    assert_eq!(fault["error"]["code"], "stage.conflict");
    assert_eq!(fault["error"]["params"]["currentVersion"], 1);
    for refused in [
        json!({"expectedVersion":1,"without":[],"maxObjects":3,"emptyPercent":33}),
        json!({"expectedVersion":1,"without":["hot air balloon"],"maxObjects":2,"emptyPercent":33}),
        json!({"expectedVersion":1,"without":[],"maxObjects":2,"emptyPercent":33,"extra":true}),
    ] {
        let response = fixture
            .request(Method::POST, "/api/v2/stage")
            .json(&refused)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    let access = json!({"scopes":["configuration:read"],"grants":{"models":{"kind":"all"},"recipes":{"kind":"all"},"workspaces":{"kind":"ids","ids":[]}}});
    fixture
        .request(Method::POST, "/api/v2/principals")
        .json(&json!({"id":"reader","name":"Reader","access":access}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let reader = fixture.issue("reader", &access).await;
    let read: Value = fixture
        .with(&reader, Method::GET, "/api/v2/stage")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(read, stored);
    let written = fixture
        .with(&reader, Method::POST, "/api/v2/stage")
        .json(&json!({"expectedVersion":1,"without":[],"maxObjects":2,"emptyPercent":33}))
        .send()
        .await
        .unwrap();
    assert_eq!(written.status(), StatusCode::FORBIDDEN);
}
