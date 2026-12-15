use super::*;
use reqwest::Method;

#[tokio::test]
async fn ServiceTriggerRoutesRequireAuthAndPreserveDeliveryReceipts() {
    let Fixture = Fixture::WithTriggers(false, false, true).await;
    for (Method, Path) in [
        (Method::GET, "/Api/V3/Triggers"),
        (Method::POST, "/Api/V3/Triggers"),
        (Method::POST, "/Api/V3/Triggers/Preview"),
        (Method::GET, "/Api/V3/Triggers/Event"),
        (Method::POST, "/Api/V3/Triggers/Event/State"),
        (Method::POST, "/Api/V3/Triggers/Event/Events"),
        (Method::GET, "/Api/V3/Triggers/Event/History"),
        (Method::GET, "/Api/V3/Triggers/Event/Fires/Absent"),
        (Method::POST, "/Api/V3/Triggers/Event/Fires/Absent/Decision"),
    ] {
        assert_eq!(
            Fixture
                .Client
                .request(Method, format!("{}{Path}", Fixture.Url))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );
    }
    assert!(
        Fixture
            .Service
            .Host
            .Meta()
            .Features
            .contains(&"ServiceTriggers".into())
    );
    let Definition = json!({"Id":"Event","Revision":1,"Recipe":{"Id":"Agent"},"WorkspaceId":"a","Schedule":{"Kind":"Event","Name":"Ready","PayloadSchema":{"type":"object","required":["Value"]}},"Action":{"Kind":"Prompt","Input":"no-tool","EventPayload":false},"Overlap":"Defer","ExpiresAtUnixMs":0});
    let Response = Fixture
        .Request(Method::POST, "/Api/V3/Triggers")
        .json(&json!({"ExpectedVersion":0,"Definition":Definition}))
        .send()
        .await
        .unwrap();
    let Status = Response.status();
    let View: Value = Response.json().await.unwrap();
    assert!(Status.is_success(), "{Status}: {View}");
    ValidateDocument("TriggerView", &View).unwrap();
    assert_eq!(View["State"], "Paused");
    let Event =
        json!({"Revision":1,"Name":"Ready","IdempotencyKey":"original","Payload":{"Value":"星"}});
    assert_eq!(
        Fixture
            .Request(Method::POST, "/Api/V3/Triggers/Event/Events")
            .json(&Event)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    let Enabled = Fixture
        .Request(Method::POST, "/Api/V3/Triggers/Event/State")
        .json(&json!({"ExpectedVersion":View["Version"],"State":"Enabled"}))
        .send()
        .await
        .unwrap();
    assert!(Enabled.status().is_success());
    let Enabled: Value = Enabled.json().await.unwrap();
    let Invalid = Fixture
        .Request(Method::POST, "/Api/V3/Triggers/Event/Events")
        .json(&json!({"Revision":1,"Name":"Ready","IdempotencyKey":"Invalid","Payload":{}}))
        .send()
        .await
        .unwrap();
    assert_eq!(Invalid.status(), StatusCode::BAD_REQUEST);
    let Delivered = Fixture
        .Request(Method::POST, "/Api/V3/Triggers/Event/Events")
        .json(&Event)
        .send()
        .await
        .unwrap();
    assert!(Delivered.status().is_success());
    let Receipt: Value = Delivered.json().await.unwrap();
    ValidateDocument("TriggerFireView", &Receipt).unwrap();
    let FirePath = format!(
        "/Api/V3/Triggers/Event/Fires/{}",
        Receipt["Id"].as_str().unwrap()
    );
    let Completed = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let Reply: Value = Fixture
                .Request(Method::GET, &FirePath)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if Reply["Run"]["State"] == "Completed" {
                break Reply;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(Completed["State"], "Submitted");
    assert_eq!(
        Fixture
            .Service
            .Host
            .Sessions(&ArmillaryServerCore::Caller::LocalOwner,)
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(
        Fixture
            .Request(Method::POST, "/Api/V3/Triggers/Event/State")
            .json(&json!({"ExpectedVersion":Enabled["Version"],"State":"Paused"}))
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    let Repeat: Value = Fixture
        .Request(Method::POST, "/Api/V3/Triggers/Event/Events")
        .json(&Event)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(Repeat["Id"], Receipt["Id"]);
    assert_eq!(Repeat["SessionId"], Completed["SessionId"]);
    let mut Changed = Event.clone();
    Changed["Payload"] = json!({"Value":"changed"});
    let Conflict = Fixture
        .Request(Method::POST, "/Api/V3/Triggers/Event/Events")
        .json(&Changed)
        .send()
        .await
        .unwrap();
    assert_eq!(Conflict.status(), StatusCode::CONFLICT);
    assert_eq!(
        Fixture
            .Request(Method::GET, "/Api/V3/Triggers/Event/History?Before=wrong")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    let History: Value = Fixture
        .Request(Method::GET, "/Api/V3/Triggers/Event/History")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("TriggerHistory", &History).unwrap();
    assert_eq!(History["Items"].as_array().unwrap().len(), 1);
    Fixture.Stop().await;
    let NoScheduler = Fixture::New(false).await;
    assert_eq!(
        NoScheduler
            .Request(Method::GET, "/Api/V3/Triggers")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_IMPLEMENTED
    );
    NoScheduler.Stop().await;
}
