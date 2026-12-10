use super::*;

#[tokio::test]
async fn inputRoutesEnforceAuthIdentityValidationReplayAndClose() {
    let fixture = Fixture::new(false).await;
    let session = fixture.session("a").await;
    let other = fixture.session("b").await;
    let root = format!("/api/v2/sessions/{}/inputs", session.id);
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
        .request(
            reqwest::Method::POST,
            &format!("/api/v2/sessions/{}/pause", session.id),
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let body = json!({"input":"literal /command 中 ē","priority":"next"});
    let send = || {
        fixture
            .request(reqwest::Method::POST, &root)
            .header("Idempotency-Key", "same")
            .json(&body)
    };
    let first: SessionInput = send()
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let repeat: SessionInput = send()
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(first, repeat);
    assert_eq!(
        fixture
            .request(reqwest::Method::POST, &root)
            .header("Idempotency-Key", "same")
            .json(&json!({"input":"different","priority":"next"}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    for invalid in [
        json!({"input":"x","priority":"soon"}),
        json!({"input":"x","priority":"next","agentId":"child"}),
    ] {
        assert_eq!(
            fixture
                .request(reqwest::Method::POST, &root)
                .header("Idempotency-Key", "invalid")
                .json(&invalid)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    assert_eq!(
        fixture
            .request(
                reqwest::Method::GET,
                &format!("/api/v2/sessions/{}/inputs/{}", other.id, first.id)
            )
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    let list: SessionInputList = fixture
        .request(reqwest::Method::GET, &root)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list.pending, vec![first.clone()]);
    for _ in 0..2 {
        let withdrawn: SessionInput = fixture
            .request(
                reqwest::Method::POST,
                &format!("{root}/{}/withdraw", first.id),
            )
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(withdrawn.state, InputState::Withdrawn);
    }
    fixture
        .request(
            reqwest::Method::POST,
            &format!("/api/v2/sessions/{}/close", session.id),
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let replay: SessionInput = send()
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(replay.id, first.id);
    assert_eq!(replay.state, InputState::Withdrawn);
    assert!(fixture.model.requests.lock().await.is_empty());
    fixture.service.stop().await;
    fixture.server.abort();
    fixture.modelServer.abort();
}
