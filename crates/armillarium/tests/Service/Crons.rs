use super::*;
#[tokio::test]
async fn CronRoutesPreserveIdentityReviewAndNotificationSource() {
    const Get: reqwest::Method = reqwest::Method::GET;
    const Post: reqwest::Method = reqwest::Method::POST;
    let Fixture = Fixture::WithOptions(false, false, false, true).await;
    let Session = Fixture.Session("a").await;
    let Other = Fixture.Session("b").await;
    let Root = format!("/Api/V3/Sessions/{}/Crons", Session.Id);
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
        .Request(Post, &format!("/Api/V3/Sessions/{}/Pause", Session.Id))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let Body = json!({"Cron":"* * * * *","Prompt":"literal /notification 中 ē","Timezone":"UTC","Recurring":false,"Durable":true});
    assert_eq!(
        Fixture
            .Request(Post, &Root)
            .json(&Body)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    let Create = || {
        Fixture
            .Request(Post, &Root)
            .header("Idempotency-Key", "same")
            .json(&Body)
    };
    let First: SessionCronView = Create()
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let Replay: SessionCronView = Create().send().await.unwrap().json().await.unwrap();
    assert_eq!(First, Replay);
    let mut Invalid = Body.clone();
    Invalid["Source"] = json!({"Kind":"human"});
    assert_eq!(
        Fixture
            .Request(Post, &Root)
            .header("Idempotency-Key", "Invalid")
            .json(&Invalid)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    Invalid = Body.clone();
    Invalid["Prompt"] = json!("different");
    assert_eq!(
        Fixture
            .Request(Post, &Root)
            .header("Idempotency-Key", "same")
            .json(&Invalid)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        Fixture
            .Request(
                Get,
                &format!("/Api/V3/Sessions/{}/Crons/{}", Other.Id, First.Id)
            )
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    Fixture
        .Service
        .Store
        .RecoverCrons(First.NextDueUnixMs.unwrap() + 1)
        .await
        .unwrap();
    let Decision = format!("{Root}/{}/decision", First.Id);
    for _ in 0..2 {
        let Reviewed: SessionCronView = Fixture
            .Request(Post, &Decision)
            .json(&json!({"Action":"Run"}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(Reviewed.State, "Completed");
        assert_eq!(Reviewed.Decision.as_deref(), Some("Run"));
    }
    assert_eq!(
        Fixture
            .Request(Post, &Decision)
            .json(&json!({"Action":"Skip"}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    let Fires: SessionCronFirePage = Fixture
        .Request(Get, &format!("{Root}/{}/fires", First.Id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(Fires.Items.len(), 1);
    assert_eq!(
        Fixture
            .Request(Get, &format!("{Root}/{}/fires?before=invalid", First.Id))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    let InputRoot = format!("/Api/V3/Sessions/{}/Inputs", Session.Id);
    let Inputs: SessionInputList = Fixture
        .Request(Get, &InputRoot)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(Inputs.Pending.len(), 1);
    assert_eq!(Inputs.Pending[0].Source.as_ref().unwrap().TaskId, First.Id);
    assert_eq!(
        Fixture
            .Request(
                Post,
                &format!("{InputRoot}/{}/withdraw", Inputs.Pending[0].Id)
            )
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    Fixture
        .Request(Post, &format!("/Api/V3/Sessions/{}/Close", Session.Id))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let Replay: SessionCronView = Create()
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(Replay.Id, First.Id);
    assert!(Fixture.Model.Requests.lock().await.is_empty());
    Fixture.Stop().await;
}

#[tokio::test]
async fn CronIsDeletedWithTheMethodItsRouteDeclares() {
    let Fixture = Fixture::WithOptions(false, false, false, true).await;
    let Session = Fixture.Session("a").await;
    let Root = format!("/Api/V3/Sessions/{}/Crons", Session.Id);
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
    let Body = json!({"Cron":"* * * * *","Prompt":"Fixture","Timezone":"UTC","Recurring":false,"Durable":true});
    let Created: SessionCronView = Fixture
        .Request(reqwest::Method::POST, &Root)
        .header("Idempotency-Key", "delete")
        .json(&Body)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let Unknown = Fixture
        .Request(
            reqwest::Method::POST,
            &format!("{Root}/{}/delete", Created.Id),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(Unknown.status(), StatusCode::NOT_FOUND);
    let Fault: Value = Unknown.json().await.unwrap();
    assert_eq!(Fault["Error"]["Code"], "Request.NotFound");
    let Deleted: SessionCronView = Fixture
        .Request(reqwest::Method::DELETE, &format!("{Root}/{}", Created.Id))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(Deleted.Id, Created.Id);
    assert_eq!(Deleted.State, "Deleted");
    Fixture.Stop().await;
}
