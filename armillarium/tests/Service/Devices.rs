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
    let (Workstation, WorkstationKey) = Join(&Fixture, &Operator, "WORKSTATION", None).await;
    let (Studio, _) = Join(&Fixture, &Operator, "STUDIO", None).await;
    assert_eq!((Workstation.Number, Studio.Number), (1, 2));
    assert_eq!(Workstation.Membership, DeviceMembership::Active);

    assert!(
        Renew(&Fixture, &WorkstationKey, &Workstation.Id)
            .await
            .status()
            .is_success()
    );
    // The credential reaches no other device and nothing else.
    assert_eq!(
        Refusal(Renew(&Fixture, &WorkstationKey, &Studio.Id).await).await,
        (404, "Device.NotFound".into())
    );
    let Sessions = Fixture
        .With(&WorkstationKey, Method::GET, "/Api/V3/Sessions")
        .send()
        .await
        .unwrap();
    assert_eq!(Refusal(Sessions).await, (403, "Auth.ScopeMissing".into()));
    // The operator's key does not stand for the device.
    assert_eq!(
        Refusal(Renew(&Fixture, &Operator, &Workstation.Id).await).await,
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
            .any(|Key| Key.DeviceId.as_deref() == Some(Workstation.Id.as_str()))
    );

    let Streaming = reqwest::Client::builder().no_proxy().build().unwrap();
    let Open = |Key: &str, Host: &str| {
        Streaming
            .get(format!(
                "{}/Api/V3/Devices/{}/Calls?Host={Host}",
                Fixture.Url, Workstation.Id
            ))
            .bearer_auth(Key)
            .header("Armillary-Protocol", "3.0")
            .send()
    };
    let Stream = Open(&WorkstationKey, "WORKSTATION").await.unwrap();
    assert!(Stream.status().is_success());
    // A second machine with the same credential is refused; the same one is not.
    assert_eq!(
        Refusal(Open(&WorkstationKey, "STUDIO").await.unwrap()).await,
        (409, "Device.Duplicate".into())
    );
    let Again = Open(&WorkstationKey, "WORKSTATION").await.unwrap();
    assert!(Again.status().is_success());

    let Revoked: DeviceView = Fixture
        .With(
            &Operator,
            Method::POST,
            &format!("/Api/V3/Devices/{}/Revoke", Workstation.Id),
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
        Refusal(Renew(&Fixture, &WorkstationKey, &Workstation.Id).await).await,
        (401, "Device.Revoked".into())
    );

    // Joining again keeps the device and issues another credential.
    let (Rejoined, Fresh) = Join(&Fixture, &Operator, "WORKSTATION", Some(&Workstation.Id)).await;
    assert_eq!(
        (Rejoined.Id.as_str(), Rejoined.Number),
        (Workstation.Id.as_str(), 1)
    );
    assert_eq!(Rejoined.Membership, DeviceMembership::Active);
    assert!(
        Renew(&Fixture, &Fresh, &Workstation.Id)
            .await
            .status()
            .is_success()
    );
    assert_eq!(
        Refusal(Renew(&Fixture, &WorkstationKey, &Workstation.Id).await).await,
        (401, "Device.Revoked".into())
    );
    Fixture.Stop().await;
}

#[tokio::test]
async fn PairingNeedsAReadyEndpointAndNeverAuthenticatesAsManagement() {
    let mut Fixture = Fixture::New(false).await;
    let Operator = Operator(&Fixture).await;
    let Path = "/Api/V3/DevicePairings";
    let Request = json!({"Purpose":"New"});
    let Disabled = Fixture
        .With(&Operator, Method::POST, Path)
        .json(&Request)
        .send()
        .await
        .unwrap();
    assert_eq!(
        Refusal(Disabled).await,
        (400, "Device.InvalidEndpoint".into())
    );

    // Supply only the ready-listener policy to the management test router.
    let Config = DeviceEndpointConfig {
        Bind: "127.0.0.1:8643".into(),
        CertificateChain: "chain".into(),
        PrivateKeyRef: "tls".into(),
        IdentityRef: "identity".into(),
        PairingSeconds: 60,
        AllowWebSocket: None,
        PairingAttemptsPerMinute: 10,
    };
    let Router = Fixture
        .Service
        .Router()
        .unwrap()
        .layer(axum::Extension(Config));
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    Fixture.Url = format!("http://{}", Listener.local_addr().unwrap());
    let Ready = tokio::spawn(async move { axum::serve(Listener, Router).await.unwrap() });
    for Text in [
        r#"{"Purpose":"New","Purpose":"New"}"#,
        r#"{"Purpose":"Rejoin"}"#,
        r#"{"Purpose":"New","Rejoin":null}"#,
        r#"{"Purpose":"New","Rejoin":"other"}"#,
    ] {
        let Bad = Fixture
            .With(&Operator, Method::POST, Path)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Text)
            .send()
            .await
            .unwrap();
        assert!(Bad.status().is_client_error());
    }
    let Issue = || Fixture.With(&Operator, Method::POST, Path).json(&Request);
    let Response = Issue().send().await.unwrap().error_for_status().unwrap();
    assert_eq!(Response.headers()[header::CACHE_CONTROL], "no-store");
    let Grant: DevicePairingIssued = Response.json().await.unwrap();
    assert_eq!(Grant.HostId, Fixture.Service.Host.HostId);
    let Join = DeviceJoin {
        Name: "router".into(),
        Platform: DevicePlatform::Linux,
        Rejoin: None,
        Capabilities: None,
    };
    let Denied = Fixture
        .With(&Grant.Credential, Method::POST, "/Api/V3/Devices")
        .json(&Join)
        .send()
        .await
        .unwrap();
    assert_eq!(Denied.status(), StatusCode::UNAUTHORIZED);
    assert!(
        Fixture
            .Service
            .Host
            .RedeemDevicePairing(&Operator, &Join)
            .await
            .is_err()
    );
    let Joined = Fixture
        .Service
        .Host
        .RedeemDevicePairing(&Grant.Credential, &Join)
        .await
        .unwrap();
    let Key = Joined.Credential.unwrap();
    assert!(
        Renew(&Fixture, &Key, &Joined.Device.Id)
            .await
            .status()
            .is_success()
    );
    let Forbidden = Fixture
        .With(&Key, Method::POST, Path)
        .json(&Request)
        .send()
        .await
        .unwrap();
    assert_eq!(Forbidden.status(), StatusCode::FORBIDDEN);
    let Pending: DevicePairingIssued = Issue()
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let Cancel = format!("{Path}/{}", Pending.PairingId);
    let Forbidden = Fixture
        .With(&Key, Method::DELETE, &Cancel)
        .send()
        .await
        .unwrap();
    assert_eq!(Forbidden.status(), StatusCode::FORBIDDEN);
    Fixture
        .With(&Operator, Method::DELETE, &Cancel)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert!(
        Fixture
            .Service
            .Host
            .RedeemDevicePairing(&Pending.Credential, &Join)
            .await
            .is_err()
    );
    Ready.abort();
    Fixture.Stop().await;
}

#[cfg(unix)]
#[path = "DeviceTls.rs"]
mod DeviceTls;

#[tokio::test]
async fn SandboxInventoryRequiresAnOperatorAndNeverBecomesAnOwnedDevice() {
    let Directory = tempfile::tempdir().unwrap();
    let Data = Directory.path().join("data");
    let Store = ArmillaryStore::Store::Open(&Data).await.unwrap();
    let Join = serde_json::from_value(json!({"Name":"Prism","Platform":"Linux"})).unwrap();
    let Guest = Store.JoinDevice("guest", &Join, None, 90).await.unwrap();
    Store
        .OpenFolder(
            "folder-test",
            &Guest,
            "/private",
            ArmillaryProtocol::FolderMode::ReadWrite,
        )
        .await
        .unwrap();
    drop(Store);
    let Config:Config=serde_json::from_value(json!({
        "Bind":"127.0.0.1:0","AllowLan":false,"DataDir":Data,"BrowserKeyFile":Directory.path().join("browser.key"),
        "SandboxInventory":{"Items":[{"Id":"vm","Name":"Sandbox","PrincipalId":"guest","DeviceId":Guest,
            "FolderId":"folder-test","Grants":[{"PrincipalId":"owner","Abilities":["Observe"]}]}]}
    })).unwrap();
    let Service = Service::New(Config).await.unwrap();
    let Token = OwnerKey(&Service).await;
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Url = format!("http://{}", Listener.local_addr().unwrap());
    let Router = Service.Router().unwrap();
    let Server = tokio::spawn(async move { axum::serve(Listener, Router).await.unwrap() });
    let Client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let Get = |Name: &str| {
        Client
            .get(format!("{Url}/Api/V3/{Name}"))
            .header("Armillary-Protocol", "3.0")
            .bearer_auth(&Token)
    };
    let Meta: ProtocolMeta = Get("Meta")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(Meta.Features.iter().any(|Name| Name == "SandboxInventory"));
    let List: Value = Get("Sandboxes")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        List,
        json!({"Items":[{"Id":"vm","Name":"Sandbox","PrincipalId":"guest","Connection":"Offline"}]})
    );
    let Devices: DeviceList = Get("Devices")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(Devices.Items.is_empty());
    Service.Stop().await;
    Server.abort();
}

#[tokio::test]
async fn DeviceAndOrdinarySessionKeysCannotObserveSandboxes() {
    let Fixture = Fixture::New(false).await;
    let Operator = Operator(&Fixture).await;
    let (_, Key) = Join(&Fixture, &Operator, "Guest", None).await;
    for Secret in [&Operator, &Key] {
        let Response = Fixture
            .With(Secret, Method::GET, "/Api/V3/Sandboxes")
            .send()
            .await
            .unwrap();
        assert_eq!(Response.status(), StatusCode::FORBIDDEN);
    }
    Fixture.Stop().await;
}
