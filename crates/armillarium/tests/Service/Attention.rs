use super::ClientApi::{ReadUntil, Refusal};
use super::*;
use reqwest::Method;

/// Waits until the caller's attention list satisfies `ready`.
async fn Listed(Fixture: &Fixture, Key: &str, Ready: impl Fn(&Value) -> bool) -> Value {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let List: Value = Fixture
                .With(Key, Method::GET, "/Api/V3/Attention")
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            ValidateDocument("AttentionList", &List).unwrap();
            if Ready(&List) {
                return List;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}
fn Kinds(List: &Value) -> Vec<&str> {
    List["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|Item| Item["Kind"].as_str().unwrap())
        .collect()
}

#[tokio::test]
async fn AttentionFollowsARunAcrossItsApprovalAndCompletionUntilSeen() {
    let Fixture = Fixture::New(true).await;
    let Owner = Fixture.Token.clone();
    let Access = json!({"Scopes":["Sessions:Read"],"Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"All"},"Workspaces":{"Kind":"Ids","Ids":["b"]}}});
    Fixture
        .Request(Method::POST, "/Api/V3/Principals")
        .json(&json!({"Id":"guest","Name":"Guest","Access":Access}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let Guest = Fixture.Issue("guest", &Access).await;
    let Start: Value = Fixture
        .With(&Owner, Method::GET, "/Api/V3/Attention")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let Streaming = reqwest::Client::builder().no_proxy().build().unwrap();
    let Stream = Streaming
        .get(format!(
            "{}/Api/V3/Attention/Events?after={}",
            Fixture.Url,
            Start["Cursor"].as_str().unwrap()
        ))
        .bearer_auth(&Owner)
        .header("Armillary-Protocol", "2.0")
        .send()
        .await
        .unwrap();
    assert!(Stream.status().is_success());

    let Session = Fixture.Session("a").await;
    Fixture.Send(&Session, "Read", "First").await;
    let Waiting = Listed(&Fixture, &Owner, |List| Kinds(List) == ["Approval"]).await;
    let Item = &Waiting["Items"][0];
    assert_eq!(Item["Subject"]["SessionId"], Session.Id.as_str());
    assert_eq!(Item["WorkspaceId"], "a");
    let Sessions: Value = Fixture
        .Request(Method::GET, "/Api/V3/Sessions")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(Sessions[0]["Activity"], "Waiting");
    let Text = ReadUntil(Stream, "Attention.Upserted", Duration::from_secs(5)).await;
    assert!(Text.contains(Item["Id"].as_str().unwrap()), "{Text}");
    // Grants outside workspace a reach none of it.
    assert_eq!(Listed(&Fixture, &Guest, |_| true).await["Items"], json!([]));

    let Approval = Item["Subject"]["ApprovalId"].as_str().unwrap();
    let Preview = Fixture
        .Request(Method::GET, &format!("/Api/V3/Sessions/{}", Session.Id))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap()["Approvals"][0]["Preview"]["Digest"]
        .clone();
    let mut Decision = json!({"Decision":"Approve"});
    if let Some(Digest) = Preview.as_str() {
        Decision["PreviewDigest"] = json!(Digest);
    }
    Fixture
        .Request(Method::POST, &format!("/Api/V3/Approvals/{Approval}"))
        .json(&Decision)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let Done = Listed(&Fixture, &Owner, |List| Kinds(List) == ["Completed"]).await;
    let Completed = &Done["Items"][0];
    let Cursor = Completed["SessionSequence"].as_str().unwrap();
    let Mark = |Key: &str, Cursor: &str| {
        Fixture
            .With(
                Key,
                Method::POST,
                &format!("/Api/V3/Sessions/{}/MarkSeen", Session.Id),
            )
            .json(&json!({"Cursor":Cursor}))
            .send()
    };
    let Ahead = Mark(&Owner, "999999").await.unwrap();
    assert_eq!(Refusal(Ahead).await.1, "Attention.CursorAhead");
    let Seen: Value = Mark(&Owner, Cursor)
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("SessionSeen", &Seen).unwrap();
    assert_eq!(Seen["Cursor"], Cursor);
    Listed(&Fixture, &Owner, |List| Kinds(List).is_empty()).await;
    // A reconnect resumes after the event it names.
    let Resumed = Streaming
        .get(format!("{}/Api/V3/Attention/Events", Fixture.Url))
        .bearer_auth(&Owner)
        .header("Armillary-Protocol", "2.0")
        .header(
            "Last-Event-ID",
            Done["Items"][0]["Sequence"].as_str().unwrap(),
        )
        .send()
        .await
        .unwrap();
    let Text = ReadUntil(Resumed, "Attention.Removed", Duration::from_secs(5)).await;
    assert!(Text.contains(Completed["Id"].as_str().unwrap()), "{Text}");
    Fixture.Stop().await;
}
