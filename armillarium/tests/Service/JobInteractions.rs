use super::*;
use reqwest::Method;

#[tokio::test]
async fn InteractionRoutesEnforceTheirIndependentScopeAndSessionGrants() {
    let Fixture = Fixture::New(false).await;
    let Session = Fixture.Session("a").await;
    let Path = format!("/Api/V3/Sessions/{}/Jobs/Job/Interactions", Session.Id);
    for (Principal, Granted, Grants, Expected) in [
        (
            "writer",
            json!(["Sessions:Read", "Sessions:Write"]),
            json!({"Kind":"All"}),
            403,
        ),
        (
            "Operator",
            json!(["Jobs:Interact"]),
            json!({"Kind":"Ids","Ids":[]}),
            404,
        ),
    ] {
        let Access = json!({"Scopes":Granted,"Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"All"},"Workspaces":Grants}});
        Fixture
            .Request(Method::POST, "/Api/V3/Principals")
            .json(&json!({"Id":Principal,"Name":Principal,"Access":Access}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        let Key = Fixture.Issue(Principal, &Access).await;
        let Response = Fixture
            .With(&Key, Method::POST, &Path)
            .json(&json!({"Sequence":"1","Operation":{"Kind":"Input","Data":"YQ=="}}))
            .send()
            .await
            .unwrap();
        assert_eq!(Response.status().as_u16(), Expected);
    }
    let Observation = Fixture
        .Request(
            Method::GET,
            &format!(
                "/Api/V3/Sessions/{}/Jobs/Job/Observation?after=-1",
                Session.Id
            ),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(Observation.status().as_u16(), 400);
    Fixture.Stop().await;
}
