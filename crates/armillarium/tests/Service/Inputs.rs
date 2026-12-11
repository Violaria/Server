use super::*;

#[tokio::test]
async fn InputRoutesEnforceAuthIdentityValidationReplayAndClose() {
    let Fixture = Fixture::New(false).await;
    let Session = Fixture.Session("a").await;
    let Other = Fixture.Session("b").await;
    let Root = format!("/Api/V3/Sessions/{}/Inputs", Session.Id);
    assert_eq!(
        Fixture
            .Client
            .get(format!("{}{Root}", Fixture.Url))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    Fixture
        .Request(
            reqwest::Method::POST,
            &format!("/Api/V3/Sessions/{}/Pause", Session.Id),
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let Body = json!({"Input":"literal /command 中 ē","Priority":"Next"});
    let Send = || {
        Fixture
            .Request(reqwest::Method::POST, &Root)
            .header("Idempotency-Key", "same")
            .json(&Body)
    };
    let First: SessionInput = Send()
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let Repeat: SessionInput = Send()
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(First, Repeat);
    assert_eq!(
        Fixture
            .Request(reqwest::Method::POST, &Root)
            .header("Idempotency-Key", "same")
            .json(&json!({"Input":"different","Priority":"Next"}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    for Invalid in [
        json!({"Input":"x","Priority":"soon"}),
        json!({"Input":"x","Priority":"Next","AgentId":"Child"}),
    ] {
        assert_eq!(
            Fixture
                .Request(reqwest::Method::POST, &Root)
                .header("Idempotency-Key", "Invalid")
                .json(&Invalid)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    assert_eq!(
        Fixture
            .Request(
                reqwest::Method::GET,
                &format!("/Api/V3/Sessions/{}/Inputs/{}", Other.Id, First.Id)
            )
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    let List: SessionInputList = Fixture
        .Request(reqwest::Method::GET, &Root)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(List.Pending, vec![First.clone()]);
    for _ in 0..2 {
        let Withdrawn: SessionInput = Fixture
            .Request(
                reqwest::Method::POST,
                &format!("{Root}/{}/withdraw", First.Id),
            )
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(Withdrawn.State, InputState::Withdrawn);
    }
    Fixture
        .Request(
            reqwest::Method::POST,
            &format!("/Api/V3/Sessions/{}/Close", Session.Id),
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let Replay: SessionInput = Send()
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(Replay.Id, First.Id);
    assert_eq!(Replay.State, InputState::Withdrawn);
    assert!(Fixture.Model.Requests.lock().await.is_empty());
    Fixture.Service.Stop().await;
    Fixture.Server.abort();
    Fixture.ModelServer.abort();
}
