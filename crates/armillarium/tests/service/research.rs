use super::*;

#[tokio::test]
async fn selectedResearchCollectionRequiresAuthProtocolCsrfAndRealEvidence() {
    let fixture = Fixture::new(false).await;
    let session = fixture.session("a").await;
    fixture.service.publishConfig(&armillaryHost::Caller::LocalOwner, "memoryArchives",0,json!({"id":"archive","revision":1,"identity":{"authority":fixture.service.host.hostId,"spaceId":"web"},"scope":{"kind":"project","key":"a"},"workspaceIds":["a"],"maxSourceBytes":4096,"maxTotalBytes":65536,"maxVersions":10})).await.unwrap();
    let input = json!({"operationId":"collect-once","sessionId":session.id,"evidenceArtifactId":"not-a-page","archive":{"id":"archive","revision":1}});
    let url = format!("{}/api/v2/research/collect", fixture.url);
    assert_eq!(
        fixture
            .client
            .post(&url)
            .json(&input)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        fixture
            .client
            .post(&url)
            .bearer_auth(&fixture.token)
            .json(&input)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_IMPLEMENTED
    );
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
        .to_owned();
    let login: Value = login.json().await.unwrap();
    let request = || {
        fixture
            .client
            .post(&url)
            .header(header::COOKIE, &cookie)
            .header("Armillary-Protocol", "2.0")
            .json(&input)
    };
    assert_eq!(
        request().send().await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    let denied = request()
        .header("X-CSRF-Token", login["csrfToken"].as_str().unwrap())
        .send()
        .await
        .unwrap();
    assert!(!denied.status().is_success());
    assert_eq!(
        denied.json::<Value>().await.unwrap()["error"]["code"],
        "research.evidenceMissing"
    );
    let direct = fixture
        .service
        .host
        .collectResearchPage(
            &armillaryHost::Caller::LocalOwner,
            serde_json::from_value(input.clone()).unwrap(),
        )
        .await
        .unwrap_err();
    assert_eq!(direct.code, "research.evidenceMissing");
    let mut malformed = input;
    malformed["rawHtml"] = json!("forged");
    assert_eq!(
        fixture
            .request(reqwest::Method::POST, "/api/v2/research/collect")
            .json(&malformed)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert!(
        fixture
            .service
            .host
            .meta()
            .features
            .contains(&"researchCollection".into())
    );
    fixture.stop().await;
}
