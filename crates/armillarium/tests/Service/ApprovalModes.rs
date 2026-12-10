use super::*;
use reqwest::Method;

#[tokio::test]
async fn approvalModeRouteRequiresItsOwnScope() {
    let fixture = Fixture::new(false).await;
    let session = fixture.session("a").await;
    let path = format!("/api/v2/sessions/{}/approvalMode", session.id);
    let access = json!({"scopes":["sessions:read","sessions:write","approvals:write"],"grants":{"models":{"kind":"all"},"recipes":{"kind":"all"},"workspaces":{"kind":"all"}}});
    fixture
        .request(Method::POST, "/api/v2/principals")
        .json(&json!({"id":"approver","name":"approver","access":access}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let key = fixture.issue("approver", &access).await;
    let refused = fixture
        .with(&key, Method::POST, &path)
        .json(&json!({"mode":"approveAll"}))
        .send()
        .await
        .unwrap();
    assert_eq!(refused.status().as_u16(), 403);
    let set: Value = fixture
        .request(Method::POST, &path)
        .json(&json!({"mode":"approveAll"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("SessionApprovalMode", &set).unwrap();
    assert_eq!(set["mode"], "approveAll");
    let view: Value = fixture
        .request(Method::GET, &format!("/api/v2/sessions/{}", session.id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(view["session"]["approvalMode"]["mode"], "approveAll");
    fixture.stop().await;
}
