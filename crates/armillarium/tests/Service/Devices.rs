use super::*;
use ClientApi::{ReadUntil, Refusal};
use reqwest::Method;

/// A principal that opens Sessions on its devices, and its operator's key.
async fn Operator(Fixture: &Fixture) -> String {
    let Access = json!({"Scopes":["Sessions:Read","Sessions:Write","Devices:Join","Devices:Connect"],"Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"All"},"Workspaces":{"Kind":"All"}}});
    Fixture
        .Request(Method::POST, "/Api/V3/Principals")
        .json(&json!({"Id":"studio","Name":"Studio","Access":Access}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    Fixture
        .Issue(
            "studio",
            &json!({"Scopes":["Sessions:Read","Sessions:Write","Devices:Join"],"Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"All"},"Workspaces":{"Kind":"All"}}}),
        )
        .await
}

async fn Join(
    Fixture: &Fixture,
    Key: &str,
    Name: &str,
    Rejoin: Option<&str>,
) -> (DeviceView, String) {
    let Joined: Value = Fixture
        .With(Key, Method::POST, "/Api/V3/Devices")
        .json(&match Rejoin {
            Some(Id) => json!({"Name":Name,"Platform":"Windows","Rejoin":Id}),
            None => json!({"Name":Name,"Platform":"Windows"}),
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    ValidateDocument("DeviceJoined", &Joined).unwrap();
    (
        serde_json::from_value(Joined["Device"].clone()).unwrap(),
        Joined["Credential"].as_str().unwrap().to_owned(),
    )
}

async fn Renew(Fixture: &Fixture, Key: &str, Device: &str) -> reqwest::Response {
    Fixture
        .With(
            Key,
            Method::POST,
            &format!("/Api/V3/Devices/{Device}/Lease"),
        )
        .json(&json!({"Platform":"Windows"}))
        .send()
        .await
        .unwrap()
}

#[tokio::test]
async fn ADeviceCredentialReachesOnlyItsDeviceAndEndsWhenRevoked() {
    let Fixture = Fixture::New(false).await;
    let Operator = Operator(&Fixture).await;
    let (Lilies, LiliesKey) = Join(&Fixture, &Operator, "LILIES", None).await;
    let (Studio, _) = Join(&Fixture, &Operator, "STUDIO", None).await;
    assert_eq!((Lilies.Number, Studio.Number), (1, 2));
    assert_eq!(Lilies.Membership, DeviceMembership::Active);

    assert!(
        Renew(&Fixture, &LiliesKey, &Lilies.Id)
            .await
            .status()
            .is_success()
    );
    // The credential reaches no other device and nothing else.
    assert_eq!(
        Refusal(Renew(&Fixture, &LiliesKey, &Studio.Id).await).await,
        (404, "Device.NotFound".into())
    );
    let Sessions = Fixture
        .With(&LiliesKey, Method::GET, "/Api/V3/Sessions")
        .send()
        .await
        .unwrap();
    assert_eq!(Refusal(Sessions).await, (403, "Auth.ScopeMissing".into()));
    // The operator's key does not stand for the device.
    assert_eq!(
        Refusal(Renew(&Fixture, &Operator, &Lilies.Id).await).await,
        (403, "Auth.ScopeMissing".into())
    );
    // The credential appears in the principal's keys, marked with its device.
    let Keys: KeyList = Fixture
        .Request(Method::GET, "/Api/V3/Principals/studio/Keys")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        Keys.Items
            .iter()
            .any(|Key| Key.DeviceId.as_deref() == Some(Lilies.Id.as_str()))
    );

    let Streaming = reqwest::Client::builder().no_proxy().build().unwrap();
    let Open = |Key: &str, Host: &str| {
        Streaming
            .get(format!(
                "{}/Api/V3/Devices/{}/Calls?Host={Host}",
                Fixture.Url, Lilies.Id
            ))
            .bearer_auth(Key)
            .header("Armillary-Protocol", "3.0")
            .send()
    };
    let Stream = Open(&LiliesKey, "LILIES").await.unwrap();
    assert!(Stream.status().is_success());
    // A second machine with the same credential is refused; the same one is not.
    assert_eq!(
        Refusal(Open(&LiliesKey, "STUDIO").await.unwrap()).await,
        (409, "Device.Duplicate".into())
    );
    let Again = Open(&LiliesKey, "LILIES").await.unwrap();
    assert!(Again.status().is_success());

    let Revoked: DeviceView = Fixture
        .With(
            &Operator,
            Method::POST,
            &format!("/Api/V3/Devices/{}/Revoke", Lilies.Id),
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(Revoked.Membership, DeviceMembership::Revoked);
    // Both streams end.
    for Stream in [Stream, Again] {
        ReadUntil(Stream, "never sent", Duration::from_secs(5)).await;
    }
    assert_eq!(
        Refusal(Renew(&Fixture, &LiliesKey, &Lilies.Id).await).await,
        (401, "Device.Revoked".into())
    );

    // Joining again keeps the device and issues another credential.
    let (Rejoined, Fresh) = Join(&Fixture, &Operator, "LILIES", Some(&Lilies.Id)).await;
    assert_eq!(
        (Rejoined.Id.as_str(), Rejoined.Number),
        (Lilies.Id.as_str(), 1)
    );
    assert_eq!(Rejoined.Membership, DeviceMembership::Active);
    assert!(
        Renew(&Fixture, &Fresh, &Lilies.Id)
            .await
            .status()
            .is_success()
    );
    assert_eq!(
        Refusal(Renew(&Fixture, &LiliesKey, &Lilies.Id).await).await,
        (401, "Device.Revoked".into())
    );
    Fixture.Stop().await;
}
