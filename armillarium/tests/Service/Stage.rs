use super::*;
use reqwest::Method;

#[tokio::test]
async fn TheStageSettingsAreReadAndWrittenVersionByVersionUnderTheConfigurationScopes() {
    let Fixture = Fixture::New(false).await;
    for Method in [Method::GET, Method::POST] {
        let Status = Fixture
            .Client
            .request(Method, format!("{}/Api/V3/Stage", Fixture.Url))
            .send()
            .await
            .unwrap()
            .status();
        assert_eq!(Status, StatusCode::UNAUTHORIZED);
    }
    assert!(
        Fixture
            .Service
            .Host
            .Meta()
            .Features
            .contains(&"stageSettings".into())
    );
    let Initial: Value = Fixture
        .Request(Method::GET, "/Api/V3/Stage")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("StageSettings", &Initial).unwrap();
    assert_eq!(
        Initial,
        json!({"Version":0,"Without":[],"MaxObjects":2,"EmptyPercent":33})
    );
    let Update = json!({"ExpectedVersion":0,"Without":["dragon","hotAirBalloon"],"MaxObjects":1,"EmptyPercent":45});
    let Stored: Value = Fixture
        .Request(Method::POST, "/Api/V3/Stage")
        .json(&Update)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("StageSettings", &Stored).unwrap();
    assert_eq!(
        Stored,
        json!({"Version":1,"Without":["dragon","hotAirBalloon"],"MaxObjects":1,"EmptyPercent":45})
    );
    // A second writer that read version 0 is told the current version and changes nothing.
    let Late = Fixture
        .Request(Method::POST, "/Api/V3/Stage")
        .json(&Update)
        .send()
        .await
        .unwrap();
    assert_eq!(Late.status(), StatusCode::CONFLICT);
    let Fault: Value = Late.json().await.unwrap();
    assert_eq!(Fault["Error"]["Code"], "Stage.Conflict");
    assert_eq!(Fault["Error"]["Params"]["currentVersion"], 1);
    for Refused in [
        json!({"ExpectedVersion":1,"Without":[],"MaxObjects":3,"EmptyPercent":33}),
        json!({"ExpectedVersion":1,"Without":["hot air balloon"],"MaxObjects":2,"EmptyPercent":33}),
        json!({"ExpectedVersion":1,"Without":[],"MaxObjects":2,"EmptyPercent":33,"extra":true}),
    ] {
        let Response = Fixture
            .Request(Method::POST, "/Api/V3/Stage")
            .json(&Refused)
            .send()
            .await
            .unwrap();
        assert_eq!(Response.status(), StatusCode::BAD_REQUEST);
    }
    let Access = json!({"Scopes":["Configuration:Read"],"Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"All"},"Workspaces":{"Kind":"Ids","Ids":[]}}});
    Fixture
        .Request(Method::POST, "/Api/V3/Principals")
        .json(&json!({"Id":"reader","Name":"Reader","Access":Access}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let Reader = Fixture.Issue("reader", &Access).await;
    let Read: Value = Fixture
        .With(&Reader, Method::GET, "/Api/V3/Stage")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(Read, Stored);
    let Written = Fixture
        .With(&Reader, Method::POST, "/Api/V3/Stage")
        .json(&json!({"ExpectedVersion":1,"Without":[],"MaxObjects":2,"EmptyPercent":33}))
        .send()
        .await
        .unwrap();
    assert_eq!(Written.status(), StatusCode::FORBIDDEN);
}
