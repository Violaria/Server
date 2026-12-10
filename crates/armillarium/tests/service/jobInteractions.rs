use super::*;
use reqwest::Method;

#[tokio::test]
async fn interactionRoutesEnforceTheirIndependentScopeAndSessionGrants() {
    let fixture = Fixture::new(false).await;
    let session = fixture.session("a").await;
    let path = format!("/api/v2/sessions/{}/jobs/job/interactions", session.id);
    for (principal, scopes, grants, expected) in [
        (
            "writer",
            json!(["sessions:read", "sessions:write"]),
            json!({"kind":"all"}),
            403,
        ),
        (
            "operator",
            json!(["jobs:interact"]),
            json!({"kind":"ids","ids":[]}),
            404,
        ),
    ] {
        let access = json!({"scopes":scopes,"grants":{"models":{"kind":"all"},"recipes":{"kind":"all"},"workspaces":grants}});
        fixture
            .request(Method::POST, "/api/v2/principals")
            .json(&json!({"id":principal,"name":principal,"access":access}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        let key = fixture.issue(principal, &access).await;
        let response = fixture
            .with(&key, Method::POST, &path)
            .json(&json!({"sequence":"1","operation":{"kind":"input","data":"YQ=="}}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), expected);
    }
    let observation = fixture
        .request(
            Method::GET,
            &format!(
                "/api/v2/sessions/{}/jobs/job/observation?after=-1",
                session.id
            ),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(observation.status().as_u16(), 400);
    fixture.stop().await;
}
