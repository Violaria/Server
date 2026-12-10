use super::*;

#[tokio::test]
async fn managedCredentialsUseAuthenticatedPrivateReceiptsAndConditionalRotation() {
    let fixture = Fixture::new(false).await;
    let path = "/api/v2/gateway/credentials/write";
    let first = json!({"secretRef":"managed:http-account","expectedRevision":0,"operationId":"create","value":"http-key-never-returned"});
    for _ in 0..2 {
        let response = fixture
            .request(reqwest::Method::POST, path)
            .json(&first)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        let result: Value = response.json().await.unwrap();
        ValidateDocument("GatewayCredentialReceipt", &result).unwrap();
        assert_eq!(result["appliedRevision"], 1);
        assert!(!result.to_string().contains("http-key-never-returned"));
    }
    let second = json!({"secretRef":"managed:http-account","expectedRevision":1,"operationId":"rotate","value":"rotated-key-never-returned"});
    assert_eq!(
        fixture
            .request(reqwest::Method::POST, path)
            .json(&second)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let old: Value = fixture
        .request(reqwest::Method::POST, path)
        .json(&first)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(old["appliedRevision"], 1);
    assert_eq!(old["status"]["revision"], 2);
    let mut stale = first.clone();
    stale["operationId"] = json!("different");
    assert_eq!(
        fixture
            .request(reqwest::Method::POST, path)
            .json(&stale)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    let mut invalid = first;
    invalid["unexpected"] = json!("key-must-not-be-echoed");
    let response = fixture
        .request(reqwest::Method::POST, path)
        .json(&invalid)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let error = response.text().await.unwrap();
    assert!(!error.contains("key-must-not-be-echoed"));
    assert!(!error.contains("http-key-never-returned"));
    assert!(fixture.model.requests.lock().await.is_empty());
    fixture.stop().await;
}

#[tokio::test]
async fn gatewayManagementAuthenticatesEveryOperationAndMatchesEmbeddedResults() {
    let fixture = Fixture::new(false).await;
    // A browser session without its CSRF token is refused on every operation.
    let login = fixture
        .request(reqwest::Method::POST, "/api/v2/auth")
        .send()
        .await
        .unwrap();
    let cookie = login.headers()[header::SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    for (operation, _, _, _) in GatewayOperations {
        let path = format!("/api/v2/gateway/{operation}");
        assert_eq!(
            fixture
                .client
                .post(format!("{}{path}", fixture.url))
                .json(&json!({}))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            fixture
                .client
                .post(format!("{}{path}", fixture.url))
                .bearer_auth(&fixture.token)
                .json(&json!({}))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_IMPLEMENTED
        );
        assert_eq!(
            fixture
                .client
                .post(format!("{}{path}", fixture.url))
                .header(header::COOKIE, &cookie)
                .header("Armillary-Protocol", "2.0")
                .json(&json!({}))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );
    }
    for (operation, input, schema) in [
        (
            "catalog/list",
            json!({"kind":"instances","limit":1}),
            "GatewayCatalogPage",
        ),
        (
            "rosters/list",
            json!({"instance":{"id":"local","revision":1},"limit":1}),
            "GatewayCatalogPage",
        ),
        (
            "instances/status",
            json!({"instance":{"id":"local","revision":1}}),
            "GatewayInstanceStatus",
        ),
        (
            "credentials/status",
            json!({"secretRef":"unconfigured"}),
            "GatewayCredentialStatus",
        ),
        (
            "configurations/list",
            json!({"kind":"routes","limit":2}),
            "GatewayConfigPage",
        ),
        (
            "usage/query",
            json!({"fromUnixMs":0,"untilUnixMs":100,"limit":2}),
            "GatewayUsagePage",
        ),
    ] {
        let response = fixture
            .request(
                reqwest::Method::POST,
                &format!("/api/v2/gateway/{operation}"),
            )
            .json(&input)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{operation}");
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        let value: Value = response.json().await.unwrap();
        ValidateDocument(schema, &value).unwrap();
        assert_eq!(
            value,
            fixture
                .service
                .host
                .gatewayOperation(&ArmillaryHost::Caller::LocalOwner, operation, input)
                .await
                .unwrap()
        );
    }
    assert!(fixture.model.requests.lock().await.is_empty());
    fixture.stop().await;
}

#[tokio::test]
async fn gatewayPublicationErrorsLimitsAndNativeReadbackUseSharedContract() {
    let fixture = Fixture::new(false).await;
    let body = json!({"operationId":"policy","expectedRevision":0,"configuration":{"kind":"policies","value":{
        "id":"local-policy","revision":1,"retry":{"maxAttempts":1,"allowFallback":false},"maxQueueMs":30000,"maxQueued":32}}});
    let path = "/api/v2/gateway/configurations/publish";
    for _ in 0..2 {
        let response = fixture
            .request(reqwest::Method::POST, path)
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.json::<Value>().await.unwrap(),
            body["configuration"]
        );
    }
    let mut conflict = body;
    conflict["configuration"]["value"]["maxQueued"] = json!(1);
    let response = fixture
        .request(reqwest::Method::POST, path)
        .json(&conflict)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert_eq!(
        response.json::<Value>().await.unwrap()["error"]["code"],
        "gateway.operationConflict"
    );
    let missing = fixture
        .request(reqwest::Method::POST, "/api/v2/gateway/configurations/read")
        .json(&json!({"kind":"routes","reference":{"id":"missing","revision":1}}))
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    let invalid = fixture
        .request(reqwest::Method::POST, "/api/v2/gateway/catalog/list")
        .json(&json!({"kind":"instances","limit":201}))
        .send()
        .await
        .unwrap();
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
    let oversized = fixture
        .request(reqwest::Method::POST, path)
        .json(&json!({"padding":"x".repeat(1_048_577)}))
        .send()
        .await
        .unwrap();
    assert_eq!(oversized.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let origin = fixture
        .request(reqwest::Method::POST, path)
        .header(header::ORIGIN, "https://untrusted.example")
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(origin.status(), StatusCode::FORBIDDEN);
    let mut binding = fixture
        .service
        .host
        .config("bindings", "brain", 1)
        .await
        .unwrap();
    binding["revision"] = json!(2);
    binding["parameters"] = json!({"temperature":0.3,"stop":["end","finish"]});
    let published = fixture
        .request(reqwest::Method::POST, "/api/v2/gateway/catalog/publish")
        .json(&json!({"expectedRevision":1,"configuration":{"kind":"bindings","value":binding}}))
        .send()
        .await
        .unwrap();
    assert_eq!(published.status(), StatusCode::OK);
    let read = fixture
        .request(reqwest::Method::POST, "/api/v2/gateway/catalog/read")
        .json(&json!({"kind":"bindings","reference":{"id":"brain","revision":2}}))
        .send()
        .await
        .unwrap();
    assert_eq!(read.json::<Value>().await.unwrap()["value"], binding);
    fixture.stop().await;
}
