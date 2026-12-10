use super::*;
#[tokio::test]
async fn cronRoutesPreserveIdentityReviewAndNotificationSource() {
    const GET: reqwest::Method = reqwest::Method::GET;
    const POST: reqwest::Method = reqwest::Method::POST;
    let fixture = Fixture::withOptions(false, false, false, true).await;
    let session = fixture.session("a").await;
    let other = fixture.session("b").await;
    let root = format!("/api/v2/sessions/{}/crons", session.id);
    assert_eq!(
        fixture
            .client
            .get(format!("{}{root}", fixture.url))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    fixture
        .request(POST, &format!("/api/v2/sessions/{}/pause", session.id))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let body = json!({"cron":"* * * * *","prompt":"literal /notification 中 ē","timezone":"UTC","recurring":false,"durable":true});
    assert_eq!(
        fixture
            .request(POST, &root)
            .json(&body)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    let create = || {
        fixture
            .request(POST, &root)
            .header("Idempotency-Key", "same")
            .json(&body)
    };
    let first: SessionCronView = create()
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let replay: SessionCronView = create().send().await.unwrap().json().await.unwrap();
    assert_eq!(first, replay);
    let mut invalid = body.clone();
    invalid["source"] = json!({"kind":"human"});
    assert_eq!(
        fixture
            .request(POST, &root)
            .header("Idempotency-Key", "invalid")
            .json(&invalid)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    invalid = body.clone();
    invalid["prompt"] = json!("different");
    assert_eq!(
        fixture
            .request(POST, &root)
            .header("Idempotency-Key", "same")
            .json(&invalid)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        fixture
            .request(
                GET,
                &format!("/api/v2/sessions/{}/crons/{}", other.id, first.id)
            )
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    fixture
        .service
        .store
        .recoverCrons(first.nextDueUnixMs.unwrap() + 1)
        .await
        .unwrap();
    let decision = format!("{root}/{}/decision", first.id);
    for _ in 0..2 {
        let reviewed: SessionCronView = fixture
            .request(POST, &decision)
            .json(&json!({"action":"run"}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(reviewed.state, "completed");
        assert_eq!(reviewed.decision.as_deref(), Some("run"));
    }
    assert_eq!(
        fixture
            .request(POST, &decision)
            .json(&json!({"action":"skip"}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    let fires: SessionCronFirePage = fixture
        .request(GET, &format!("{root}/{}/fires", first.id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(fires.items.len(), 1);
    assert_eq!(
        fixture
            .request(GET, &format!("{root}/{}/fires?before=invalid", first.id))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    let inputRoot = format!("/api/v2/sessions/{}/inputs", session.id);
    let inputs: SessionInputList = fixture
        .request(GET, &inputRoot)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(inputs.pending.len(), 1);
    assert_eq!(inputs.pending[0].source.as_ref().unwrap().taskId, first.id);
    assert_eq!(
        fixture
            .request(
                POST,
                &format!("{inputRoot}/{}/withdraw", inputs.pending[0].id)
            )
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    fixture
        .request(POST, &format!("/api/v2/sessions/{}/close", session.id))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let replay: SessionCronView = create()
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(replay.id, first.id);
    assert!(fixture.model.requests.lock().await.is_empty());
    fixture.stop().await;
}

#[tokio::test]
async fn cronIsDeletedWithTheMethodItsRouteDeclares() {
    let fixture = Fixture::withOptions(false, false, false, true).await;
    let session = fixture.session("a").await;
    let root = format!("/api/v2/sessions/{}/crons", session.id);
    fixture
        .request(
            reqwest::Method::POST,
            &format!("/api/v2/sessions/{}/pause", session.id),
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let body = json!({"cron":"* * * * *","prompt":"fixture","timezone":"UTC","recurring":false,"durable":true});
    let created: SessionCronView = fixture
        .request(reqwest::Method::POST, &root)
        .header("Idempotency-Key", "delete")
        .json(&body)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let unknown = fixture
        .request(
            reqwest::Method::POST,
            &format!("{root}/{}/delete", created.id),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(unknown.status(), StatusCode::NOT_FOUND);
    let fault: Value = unknown.json().await.unwrap();
    assert_eq!(fault["error"]["code"], "request.notFound");
    let deleted: SessionCronView = fixture
        .request(reqwest::Method::DELETE, &format!("{root}/{}", created.id))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(deleted.id, created.id);
    assert_eq!(deleted.state, "deleted");
    fixture.stop().await;
}
