use super::*;

async fn archive(fixture: &Fixture) -> Value {
    fixture.service.publishConfig(&ArmillaryHost::Caller::LocalOwner, "memoryArchives",0,json!({"id":"archive","identity":{"authority":fixture.service.host.hostId,"spaceId":"project"},"revision":1,"scope":{"kind":"project","key":"p"},"workspaceIds":["a"],"maxSourceBytes":2097152,"maxTotalBytes":8388608,"maxVersions":100})).await.unwrap();
    json!({"archive":{"id":"archive","revision":1},"workspaceId":"a"})
}
fn with(access: &Value, key: &str, value: Value) -> Value {
    let mut extended = access.clone();
    extended[key] = value;
    extended
}
async fn call(fixture: &Fixture, operation: &str, body: &Value) -> Value {
    let response = fixture
        .request(
            reqwest::Method::POST,
            &format!("/api/v2/memory/{operation}"),
        )
        .json(body)
        .send()
        .await
        .unwrap();
    let status = response.status();
    let value: Value = response.json().await.unwrap();
    assert!(status.is_success(), "{status}: {value}");
    let contract = MemoryOperations
        .iter()
        .find(|row| row.0 == operation)
        .unwrap();
    ValidateDocument(contract.2, &value).unwrap();
    value
}

#[tokio::test]
async fn memoryRoutesRequireAuthVersionOriginCsrfAndCurrentArchiveScope() {
    let fixture = Fixture::new(false).await;
    let access = archive(&fixture).await;
    for (path, _, _, _) in MemoryOperations {
        assert_eq!(
            fixture
                .client
                .post(format!("{}/api/v2/memory/{path}", fixture.url))
                .json(&access)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
    }
    let url = format!("{}/api/v2/memory/captures/list", fixture.url);
    assert_eq!(
        fixture
            .client
            .post(&url)
            .bearer_auth(&fixture.token)
            .json(&access)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_IMPLEMENTED
    );
    assert_eq!(
        fixture
            .request(reqwest::Method::POST, "/api/v2/memory/captures/list")
            .header(header::ORIGIN, "http://untrusted.invalid")
            .json(&access)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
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
            .json(&access)
    };
    assert_eq!(
        request().send().await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    assert!(
        request()
            .header("X-CSRF-Token", login["csrfToken"].as_str().unwrap())
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    let denied = with(&access, "workspaceId", json!("b"));
    assert_eq!(
        fixture
            .request(reqwest::Method::POST, "/api/v2/memory/captures/list")
            .json(&denied)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    let mut latest = fixture
        .service
        .config("memoryArchives", "archive", 1)
        .await
        .unwrap();
    latest["revision"] = json!(2);
    latest["workspaceIds"] = json!(["b"]);
    fixture
        .service
        .publishConfig(
            &ArmillaryHost::Caller::LocalOwner,
            "memoryArchives",
            1,
            latest,
        )
        .await
        .unwrap();
    assert_eq!(
        fixture
            .request(reqwest::Method::POST, "/api/v2/memory/captures/list")
            .json(&access)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    fixture.stop().await;
}

#[tokio::test]
async fn memoryHttpAndEmbeddedShareReceiptsRecallAndTombstones() {
    let fixture = Fixture::new(false).await;
    let access = archive(&fixture).await;
    let source = json!({"operationId":"import","sourceId":"port","expectedRevision":0,"actor":"user","provenance":{"kind":"document","recordId":"note"},"mediaType":"text/plain","content":"Relay port 7315. 中文原文。"});
    let request = with(&access, "source", source);
    let imported = call(&fixture, "sources/import", &request).await;
    assert_eq!(
        fixture
            .service
            .host
            .memoryOperation(
                &ArmillaryHost::Caller::LocalOwner,
                "sources/import",
                request.clone()
            )
            .await
            .unwrap(),
        imported
    );
    let inventory = with(&access, "page", json!({"limit":100}));
    assert_eq!(
        call(&fixture, "sources/list", &inventory).await,
        fixture
            .service
            .host
            .memoryOperation(
                &ArmillaryHost::Caller::LocalOwner,
                "sources/list",
                inventory
            )
            .await
            .unwrap()
    );
    let rebuild=call(&fixture,"indexes/rebuild",&with(&access,"rebuild",json!({"operationId":"build","chunking":{"maxBytes":128,"overlapBytes":0,"maxChunks":64}}))).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let status = call(&fixture, "indexes/list", &access).await;
            if status["publishedId"] == rebuild["id"] {
                break;
            }
            assert!(
                !status["items"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|item| item["state"] == "failed"),
                "{status}"
            );
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap();
    let recall = with(
        &access,
        "recall",
        json!({"operationId":"query","query":"7315","plan":{"lexicalCandidates":10,"denseCandidates":0,"resultLimit":5,"rankConstant":60,"lexicalWeight":1,"denseWeight":0,"vectorFailure":"error","rerankFailure":"error","rerankCandidates":0,"expandParent":true,"neighborChunks":0,"maxEvidenceBytes":4096}}),
    );
    let query = call(&fixture, "queries/recall", &recall).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let status = call(
                &fixture,
                "queries/status",
                &with(&access, "queryId", query["id"].clone()),
            )
            .await;
            if status["state"] == "ready" {
                break;
            }
            assert_ne!(status["state"], "failed", "{status}");
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap();
    let request = with(
        &access,
        "page",
        json!({"queryId":query["id"],"offset":0,"limit":10}),
    );
    let page = call(&fixture, "queries/page", &request).await;
    assert_eq!(
        page,
        fixture
            .service
            .host
            .memoryOperation(
                &ArmillaryHost::Caller::LocalOwner,
                "queries/page",
                request.clone()
            )
            .await
            .unwrap()
    );
    assert_eq!(page["items"].as_array().unwrap().len(), 1);
    let cite = with(
        &access,
        "read",
        json!({"citation":page["items"][0]["citation"],"maxBytes":4096}),
    );
    assert_eq!(
        call(&fixture, "citations/read", &cite).await["evidence"]["content"],
        "Relay port 7315. 中文原文。"
    );
    call(
        &fixture,
        "sources/delete",
        &with(
            &access,
            "source",
            json!({"operationId":"delete","sourceId":"port","expectedRevision":1}),
        ),
    )
    .await;
    assert!(
        call(&fixture, "citations/read", &cite)
            .await
            .get("evidence")
            .is_none()
    );
    assert!(
        call(&fixture, "queries/page", &request).await["items"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert!(fixture.model.requests.lock().await.is_empty());
    fixture.stop().await;
}

#[tokio::test]
async fn memoryBodyLimitSupportsOriginalImportsAndRejectsOversizedEnvelopes() {
    let fixture = Fixture::new(false).await;
    let access = archive(&fixture).await;
    let source = json!({"operationId":"large","sourceId":"large","expectedRevision":0,"actor":"user","provenance":{"kind":"document","recordId":"note"},"mediaType":"text/plain","content":"x".repeat(1_100_000)});
    let mut input = with(&access, "source", source);
    assert_eq!(
        call(&fixture, "sources/import", &input).await["bytes"],
        1_100_000
    );
    input["source"]["content"] = json!("\0".repeat(3_000_000));
    let response = fixture
        .request(reqwest::Method::POST, "/api/v2/memory/sources/import")
        .json(&input)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let value: Value = response.json().await.unwrap();
    assert_eq!(value["error"]["code"], "request.tooLarge");
    fixture.stop().await;
}

#[tokio::test]
async fn signedFederationHasHttpLocalParityAndWithdrawsAfterSourceAclRemoval() {
    let source = Fixture::new(false).await;
    let target = Fixture::new(false).await;
    let sourceAccess = archive(&source).await;
    let targetAccess = archive(&target).await;
    let original = call(&source,"sources/import",&with(&sourceAccess,"source",json!({"operationId":"original","sourceId":"fact","expectedRevision":0,"actor":"user","provenance":{"kind":"document","recordId":"observation"},"mediaType":"text/plain","content":"Numerus 23871. 原始证据。"}))).await;
    let left = call(&source, "federation/identity", &sourceAccess).await;
    let right = call(&target, "federation/identity", &targetAccess).await;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let mut definition = json!({"operationId":"receive","kind":"receive","peer":left,"sourceSpace":original["source"]["space"],"destinationSpace":{"authority":target.service.host.hostId,"spaceId":"project"},"mode":"durable","sourceIds":["fact"],"maxBytes":4096,"expiresAtUnixMs":now+3600000,"leaseSeconds":60,"disconnect":"retain"});
    let receive = call(
        &target,
        "federation/grants/create",
        &with(&targetAccess, "grant", definition.clone()),
    )
    .await;
    definition["kind"] = json!("export");
    definition["operationId"] = json!("export");
    definition["peer"] = right;
    definition["destinationGrantId"] = receive["id"].clone();
    let export = call(
        &source,
        "federation/grants/create",
        &with(&sourceAccess, "grant", definition),
    )
    .await;
    let mut request = with(&sourceAccess, "grantId", export["id"].clone());
    request["operationId"] = json!("first");
    let packet = call(&source, "federation/export", &request).await;
    assert_eq!(
        packet,
        source
            .service
            .host
            .memoryOperation(
                &ArmillaryHost::Caller::LocalOwner,
                "federation/export",
                request.clone()
            )
            .await
            .unwrap()
    );
    let incoming = with(&targetAccess, "packet", packet.clone());
    let receipt = call(&target, "federation/receive", &incoming).await;
    assert_eq!(
        receipt,
        target
            .service
            .host
            .memoryOperation(
                &ArmillaryHost::Caller::LocalOwner,
                "federation/receive",
                incoming
            )
            .await
            .unwrap()
    );
    let read = with(
        &targetAccess,
        "source",
        receipt["items"][0]["source"].clone(),
    );
    assert_eq!(
        call(&target, "sources/read", &read).await["document"]["content"],
        "Numerus 23871. 原始证据。"
    );
    let mut forged = packet;
    forged["payload"]["destinationSpace"]["spaceId"] = json!("unapproved");
    let response = target
        .request(reqwest::Method::POST, "/api/v2/memory/federation/receive")
        .json(&with(&targetAccess, "packet", forged))
        .send()
        .await
        .unwrap();
    assert!(!response.status().is_success());
    let mut latest = source
        .service
        .config("memoryArchives", "archive", 1)
        .await
        .unwrap();
    latest["revision"] = json!(2);
    latest["workspaceIds"] = json!(["b"]);
    source
        .service
        .publishConfig(
            &ArmillaryHost::Caller::LocalOwner,
            "memoryArchives",
            1,
            latest,
        )
        .await
        .unwrap();
    request["operationId"] = json!("withdraw");
    let withdrawal = call(&source, "federation/export", &request).await;
    assert_eq!(withdrawal["payload"]["state"], "revoked");
    assert_eq!(
        call(
            &target,
            "federation/receive",
            &with(&targetAccess, "packet", withdrawal)
        )
        .await["state"],
        "revoked"
    );
    assert!(
        call(&target, "sources/read", &read)
            .await
            .get("document")
            .is_none()
    );
    source.stop().await;
    target.stop().await;
}
