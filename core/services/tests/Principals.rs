//! Principals and keys: issuance within the issuer's access, authentication
//! and the end of a key or principal.
use ArmillaryProtocol::*;
use ArmillaryServerCore::{Caller, Host, HostConfig};
use serde_json::{Value, json};

fn Access(Value: Value) -> PrincipalAccess {
    serde_json::from_value(Value).unwrap()
}

#[tokio::test]
async fn SessionWriteScopeDoesNotGrantJobInteraction() {
    let (_Dir, Host) = Host().await;
    let Caller = Caller::Principal {
        KeyId: None,
        Id: "writer".into(),
        Access: Box::new(Access(json!({
            "Scopes":["Sessions:Read","Sessions:Write"],
            "Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"All"},"Workspaces":{"Kind":"All"}}
        }))),
    };
    assert_eq!(
        Host.SetPrincipalStatus(&Caller, "writer", PrincipalStatus::Disabled)
            .await
            .unwrap_err()
            .Code,
        "Auth.ScopeMissing"
    );
    let Request = JobInteractionRequest {
        Sequence: "1".into(),
        Operation: json!({"Kind":"Input","Data":"YQ=="}),
    };
    assert_eq!(
        Host.InteractJob(&Caller, "Session", "Job", &Request)
            .await
            .unwrap_err()
            .Code,
        "Auth.ScopeMissing"
    );
    Host.Stop().await;
}
async fn Host() -> (tempfile::TempDir, std::sync::Arc<Host>) {
    let Dir = tempfile::tempdir().unwrap();
    let Config: HostConfig = serde_json::from_value(json!({
        "DataDir": Dir.path().join("data"),
        "Workspaces": {"work": Dir.path()},
        "ReadDescription": "Read workspace text."
    }))
    .unwrap();
    let Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    (Dir, Host)
}

#[tokio::test]
async fn KeysAuthenticateWithinTheirPrincipalAndEndByRevocationExpiryOrDisablement() {
    let (_Dir, Host) = Host().await;
    let Owner = Access(
        json!({"Scopes":["Principals:Read","Principals:Write","Models:Read","Calls:Write"],
        "Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"All"},"Workspaces":{"Kind":"All"}}}),
    );
    Host.CreatePrincipal(
        &Caller::LocalOwner,
        serde_json::from_value(json!({"Id":"operator","Name":"Operator","Access":Owner})).unwrap(),
    )
    .await
    .unwrap();
    let Laptop = Access(json!({"Scopes":["Principals:Write","Models:Read"],
        "Grants":{"Models":{"Kind":"Ids","Ids":["fast"]},"Recipes":{"Kind":"Ids","Ids":[]},"Workspaces":{"Kind":"Ids","Ids":[]}}}));
    let Issued = Host
        .CreateKey(
            &Caller::LocalOwner,
            "operator",
            serde_json::from_value(json!({"Name":"laptop","Access":Laptop})).unwrap(),
        )
        .await
        .unwrap();
    assert!(
        Issued
            .Secret
            .starts_with(&format!("arm_sk_{}_", Issued.Key.KeyId))
    );
    assert_eq!(Issued.Key.Status, KeyStatus::Active);
    let (Caller, Identity) = Host.Authenticate(&Issued.Secret).await.unwrap();
    assert_eq!(Caller.PrincipalId(), Some("operator"));
    assert_eq!(Identity.Access.Scopes, Laptop.Scopes);
    assert!(Caller.Allows(ArmillaryServerPorts::Principals::Resource::Models, "fast"));
    assert!(!Caller.Allows(
        ArmillaryServerPorts::Principals::Resource::Models,
        "Reasoning"
    ));
    assert!(
        Host.Key("operator", &Issued.Key.KeyId)
            .await
            .unwrap()
            .LastUsedAt
            .is_some()
    );

    // A principal holding only `fast` cannot hand out more.
    let Wider = Access(json!({"Scopes":["Models:Read"],
        "Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"Ids","Ids":[]},"Workspaces":{"Kind":"Ids","Ids":[]}}}));
    assert_eq!(
        Host.CreatePrincipal(
            &Caller,
            serde_json::from_value(json!({"Id":"guest","Name":"Guest","Access":Wider})).unwrap()
        )
        .await
        .unwrap_err()
        .Code,
        "Auth.DelegationExceeded"
    );
    Host.CreatePrincipal(
        &Caller,
        serde_json::from_value(json!({"Id":"guest","Name":"Guest","Access":Laptop})).unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        Host.CreateKey(
            &Caller::LocalOwner,
            "guest",
            serde_json::from_value(json!({"Name":"wide","Access":Wider})).unwrap()
        )
        .await
        .unwrap_err()
        .Code,
        "Auth.DelegationExceeded"
    );

    for (Key, Code) in [
        ("sk-not-ours", "Auth.KeyInvalid"),
        (
            &format!("arm_sk_{}_{}", Issued.Key.KeyId, "0".repeat(64)) as &str,
            "Auth.KeyInvalid",
        ),
    ] {
        assert_eq!(Host.Authenticate(Key).await.unwrap_err().Code, Code);
    }
    let Expired = Host
        .CreateKey(
            &Caller::LocalOwner,
            "operator",
            serde_json::from_value(
                json!({"Name":"old","Access":Laptop,"ExpiresAt":"2000-01-01T00:00:00Z"}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(Expired.Key.Status, KeyStatus::Expired);
    assert_eq!(
        Host.Authenticate(&Expired.Secret).await.unwrap_err().Code,
        "Auth.KeyExpired"
    );

    Host.SetPrincipalStatus(
        &ArmillaryServerCore::Caller::LocalOwner,
        "operator",
        PrincipalStatus::Disabled,
    )
    .await
    .unwrap();
    assert_eq!(
        Host.Authenticate(&Issued.Secret).await.unwrap_err().Code,
        "Auth.PrincipalDisabled"
    );
    Host.SetPrincipalStatus(
        &ArmillaryServerCore::Caller::LocalOwner,
        "operator",
        PrincipalStatus::Active,
    )
    .await
    .unwrap();
    Host.Authenticate(&Issued.Secret).await.unwrap();
    let Revoked = Host
        .RevokeKey(
            &ArmillaryServerCore::Caller::LocalOwner,
            "operator",
            &Issued.Key.KeyId,
        )
        .await
        .unwrap();
    assert_eq!(Revoked.Status, KeyStatus::Revoked);
    assert_eq!(
        Host.Authenticate(&Issued.Secret).await.unwrap_err().Code,
        "Auth.KeyRevoked"
    );
    let Keys = Host.Keys("operator", None, 10).await.unwrap();
    assert_eq!(Keys.Items.len(), 2);
    assert!(
        !serde_json::to_string(&Keys)
            .unwrap()
            .contains(&Issued.Secret)
    );
    // Workspace-scoped work needs the workspace grant.
    let (Guest, _) = Host
        .Authenticate(
            &Host
                .CreateKey(
                    &Caller::LocalOwner,
                    "guest",
                    serde_json::from_value(json!({"Name":"guest","Access":Laptop})).unwrap(),
                )
                .await
                .unwrap()
                .Secret,
        )
        .await
        .unwrap();
    assert_eq!(
        Host.MemoryOperation(
            &Guest,
            "Indexes/List",
            json!({"Archive":{"Id":"notes","Revision":1},"WorkspaceId":"work"})
        )
        .await
        .unwrap_err()
        .Code,
        "Workspace.NotFound"
    );
    Host.Stop().await;
}

#[tokio::test]
async fn AKeyIdReauthenticatesWithoutItsSecretAndEndsWithTheKey() {
    let (_Dir, Host) = Host().await;
    let Owner = Access(json!({"Scopes":["Models:Read"],
        "Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"All"},"Workspaces":{"Kind":"All"}}}));
    Host.CreatePrincipal(
        &Caller::LocalOwner,
        serde_json::from_value(json!({"Id":"web","Name":"Web","Access":Owner})).unwrap(),
    )
    .await
    .unwrap();
    let Issued = Host
        .CreateKey(
            &Caller::LocalOwner,
            "web",
            serde_json::from_value(json!({"Name":"Browser","Access":Owner})).unwrap(),
        )
        .await
        .unwrap();
    let (Caller, _) = Host.KeyCaller(&Issued.Key.KeyId).await.unwrap();
    assert_eq!(Caller.PrincipalId(), Some("web"));
    Host.RevokeKey(
        &ArmillaryServerCore::Caller::LocalOwner,
        "web",
        &Issued.Key.KeyId,
    )
    .await
    .unwrap();
    assert_eq!(
        Host.KeyCaller(&Issued.Key.KeyId).await.unwrap_err().Code,
        "Auth.KeyRevoked"
    );
    assert_eq!(
        Host.KeyCaller("unknownkey00").await.unwrap_err().Code,
        "Auth.KeyInvalid"
    );
    Host.Stop().await;
}
