use super::*;
use reqwest::Method;

#[tokio::test]
async fn ApprovalModeRouteRequiresItsOwnScope() {
    let Fixture = Fixture::New(false).await;
    let Session = Fixture.Session("a").await;
    let Path = format!("/Api/V3/Sessions/{}/ApprovalMode", Session.Id);
    let Access = json!({"Scopes":["Sessions:Read","Sessions:Write","Approvals:Write"],"Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"All"},"Workspaces":{"Kind":"All"}}});
    Fixture
        .Request(Method::POST, "/Api/V3/Principals")
        .json(&json!({"Id":"approver","Name":"approver","Access":Access}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let Key = Fixture.Issue("approver", &Access).await;
    let Refused = Fixture
        .With(&Key, Method::POST, &Path)
        .json(&json!({"Mode":"ApproveAll"}))
        .send()
        .await
        .unwrap();
    assert_eq!(Refused.status().as_u16(), 403);
    let Set: Value = Fixture
        .Request(Method::POST, &Path)
        .json(&json!({"Mode":"ApproveAll"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("SessionApprovalMode", &Set).unwrap();
    assert_eq!(Set["Mode"], "ApproveAll");
    let View: Value = Fixture
        .Request(Method::GET, &format!("/Api/V3/Sessions/{}", Session.Id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(View["Session"]["ApprovalMode"]["Mode"], "ApproveAll");
    Fixture.Stop().await;
}
