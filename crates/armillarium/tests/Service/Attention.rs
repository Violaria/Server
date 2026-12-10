use super::ClientApi::{readUntil, refusal};
use super::*;
use reqwest::Method;

/// Waits until the caller's attention list satisfies `ready`.
async fn listed(fixture: &Fixture, key: &str, ready: impl Fn(&Value) -> bool) -> Value {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let list: Value = fixture
                .with(key, Method::GET, "/api/v2/attention")
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            ValidateDocument("AttentionList", &list).unwrap();
            if ready(&list) {
                return list;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}
fn kinds(list: &Value) -> Vec<&str> {
    list["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["kind"].as_str().unwrap())
        .collect()
}

#[tokio::test]
async fn attentionFollowsARunAcrossItsApprovalAndCompletionUntilSeen() {
    let fixture = Fixture::new(true).await;
    let owner = fixture.token.clone();
    let access = json!({"scopes":["sessions:read"],"grants":{"models":{"kind":"all"},"recipes":{"kind":"all"},"workspaces":{"kind":"ids","ids":["b"]}}});
    fixture
        .request(Method::POST, "/api/v2/principals")
        .json(&json!({"id":"guest","name":"Guest","access":access}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let guest = fixture.issue("guest", &access).await;
    let start: Value = fixture
        .with(&owner, Method::GET, "/api/v2/attention")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let streaming = reqwest::Client::builder().no_proxy().build().unwrap();
    let stream = streaming
        .get(format!(
            "{}/api/v2/attention/events?after={}",
            fixture.url,
            start["cursor"].as_str().unwrap()
        ))
        .bearer_auth(&owner)
        .header("Armillary-Protocol", "2.0")
        .send()
        .await
        .unwrap();
    assert!(stream.status().is_success());

    let session = fixture.session("a").await;
    fixture.send(&session, "read", "first").await;
    let waiting = listed(&fixture, &owner, |list| kinds(list) == ["approval"]).await;
    let item = &waiting["items"][0];
    assert_eq!(item["subject"]["sessionId"], session.id.as_str());
    assert_eq!(item["workspaceId"], "a");
    let sessions: Value = fixture
        .request(Method::GET, "/api/v2/sessions")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(sessions[0]["activity"], "waiting");
    let text = readUntil(stream, "attention.upserted", Duration::from_secs(5)).await;
    assert!(text.contains(item["id"].as_str().unwrap()), "{text}");
    // Grants outside workspace a reach none of it.
    assert_eq!(listed(&fixture, &guest, |_| true).await["items"], json!([]));

    let approval = item["subject"]["approvalId"].as_str().unwrap();
    let preview = fixture
        .request(Method::GET, &format!("/api/v2/sessions/{}", session.id))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap()["approvals"][0]["preview"]["digest"]
        .clone();
    let mut decision = json!({"decision":"approve"});
    if let Some(digest) = preview.as_str() {
        decision["previewDigest"] = json!(digest);
    }
    fixture
        .request(Method::POST, &format!("/api/v2/approvals/{approval}"))
        .json(&decision)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let done = listed(&fixture, &owner, |list| kinds(list) == ["completed"]).await;
    let completed = &done["items"][0];
    let cursor = completed["sessionSequence"].as_str().unwrap();
    let mark = |key: &str, cursor: &str| {
        fixture
            .with(
                key,
                Method::POST,
                &format!("/api/v2/sessions/{}/markSeen", session.id),
            )
            .json(&json!({"cursor":cursor}))
            .send()
    };
    let ahead = mark(&owner, "999999").await.unwrap();
    assert_eq!(refusal(ahead).await.1, "attention.cursorAhead");
    let seen: Value = mark(&owner, cursor)
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("SessionSeen", &seen).unwrap();
    assert_eq!(seen["cursor"], cursor);
    listed(&fixture, &owner, |list| kinds(list).is_empty()).await;
    // A reconnect resumes after the event it names.
    let resumed = streaming
        .get(format!("{}/api/v2/attention/events", fixture.url))
        .bearer_auth(&owner)
        .header("Armillary-Protocol", "2.0")
        .header(
            "Last-Event-ID",
            done["items"][0]["sequence"].as_str().unwrap(),
        )
        .send()
        .await
        .unwrap();
    let text = readUntil(resumed, "attention.removed", Duration::from_secs(5)).await;
    assert!(text.contains(completed["id"].as_str().unwrap()), "{text}");
    fixture.stop().await;
}
