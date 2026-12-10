//! Principals and keys: issuance within the issuer's access, authentication
//! and the end of a key or principal.
use ArmillaryHost::{Caller, Host, HostConfig};
use ArmillaryProtocol::*;
use serde_json::{Value, json};

fn access(value: Value) -> PrincipalAccess {
    serde_json::from_value(value).unwrap()
}

#[tokio::test]
async fn sessionWriteScopeDoesNotGrantJobInteraction() {
    let (_dir, host) = host().await;
    let caller = Caller::Principal {
        keyId: None,
        id: "writer".into(),
        access: access(json!({
            "scopes":["sessions:read","sessions:write"],
            "grants":{"models":{"kind":"all"},"recipes":{"kind":"all"},"workspaces":{"kind":"all"}}
        })),
    };
    assert_eq!(
        host.setPrincipalStatus(&caller, "writer", PrincipalStatus::Disabled)
            .await
            .unwrap_err()
            .code,
        "auth.scopeMissing"
    );
    let request = JobInteractionRequest {
        sequence: "1".into(),
        operation: json!({"kind":"input","data":"YQ=="}),
    };
    assert_eq!(
        host.interactJob(&caller, "session", "job", &request)
            .await
            .unwrap_err()
            .code,
        "auth.scopeMissing"
    );
    host.stop().await;
}
async fn host() -> (tempfile::TempDir, std::sync::Arc<Host>) {
    let dir = tempfile::tempdir().unwrap();
    let config: HostConfig = serde_json::from_value(json!({
        "dataDir": dir.path().join("data"),
        "workspaces": {"work": dir.path()},
        "readDescription": "Read workspace text."
    }))
    .unwrap();
    let host = Host::open(config, ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    (dir, host)
}

#[tokio::test]
async fn keysAuthenticateWithinTheirPrincipalAndEndByRevocationExpiryOrDisablement() {
    let (_dir, host) = host().await;
    let owner = access(
        json!({"scopes":["principals:read","principals:write","models:read","calls:write"],
        "grants":{"models":{"kind":"all"},"recipes":{"kind":"all"},"workspaces":{"kind":"all"}}}),
    );
    host.createPrincipal(
        &Caller::LocalOwner,
        serde_json::from_value(json!({"id":"operator","name":"Operator","access":owner})).unwrap(),
    )
    .await
    .unwrap();
    let laptop = access(json!({"scopes":["principals:write","models:read"],
        "grants":{"models":{"kind":"ids","ids":["fast"]},"recipes":{"kind":"ids","ids":[]},"workspaces":{"kind":"ids","ids":[]}}}));
    let issued = host
        .createKey(
            &Caller::LocalOwner,
            "operator",
            serde_json::from_value(json!({"name":"laptop","access":laptop})).unwrap(),
        )
        .await
        .unwrap();
    assert!(
        issued
            .secret
            .starts_with(&format!("arm_sk_{}_", issued.key.keyId))
    );
    assert_eq!(issued.key.status, KeyStatus::Active);
    let (caller, identity) = host.authenticate(&issued.secret).await.unwrap();
    assert_eq!(caller.principalId(), Some("operator"));
    assert_eq!(identity.access.scopes, laptop.scopes);
    assert!(caller.allows(ArmillaryCore::Principals::Resource::Models, "fast"));
    assert!(!caller.allows(ArmillaryCore::Principals::Resource::Models, "reasoning"));
    assert!(
        host.key("operator", &issued.key.keyId)
            .await
            .unwrap()
            .lastUsedAt
            .is_some()
    );

    // A principal holding only `fast` cannot hand out more.
    let wider = access(json!({"scopes":["models:read"],
        "grants":{"models":{"kind":"all"},"recipes":{"kind":"ids","ids":[]},"workspaces":{"kind":"ids","ids":[]}}}));
    assert_eq!(
        host.createPrincipal(
            &caller,
            serde_json::from_value(json!({"id":"guest","name":"Guest","access":wider})).unwrap()
        )
        .await
        .unwrap_err()
        .code,
        "auth.delegationExceeded"
    );
    host.createPrincipal(
        &caller,
        serde_json::from_value(json!({"id":"guest","name":"Guest","access":laptop})).unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        host.createKey(
            &Caller::LocalOwner,
            "guest",
            serde_json::from_value(json!({"name":"wide","access":wider})).unwrap()
        )
        .await
        .unwrap_err()
        .code,
        "auth.delegationExceeded"
    );

    for (key, code) in [
        ("sk-not-ours", "auth.keyInvalid"),
        (
            &format!("arm_sk_{}_{}", issued.key.keyId, "0".repeat(64)) as &str,
            "auth.keyInvalid",
        ),
    ] {
        assert_eq!(host.authenticate(key).await.unwrap_err().code, code);
    }
    let expired = host
        .createKey(
            &Caller::LocalOwner,
            "operator",
            serde_json::from_value(
                json!({"name":"old","access":laptop,"expiresAt":"2000-01-01T00:00:00Z"}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(expired.key.status, KeyStatus::Expired);
    assert_eq!(
        host.authenticate(&expired.secret).await.unwrap_err().code,
        "auth.keyExpired"
    );

    host.setPrincipalStatus(
        &ArmillaryHost::Caller::LocalOwner,
        "operator",
        PrincipalStatus::Disabled,
    )
    .await
    .unwrap();
    assert_eq!(
        host.authenticate(&issued.secret).await.unwrap_err().code,
        "auth.principalDisabled"
    );
    host.setPrincipalStatus(
        &ArmillaryHost::Caller::LocalOwner,
        "operator",
        PrincipalStatus::Active,
    )
    .await
    .unwrap();
    host.authenticate(&issued.secret).await.unwrap();
    let revoked = host
        .revokeKey(
            &ArmillaryHost::Caller::LocalOwner,
            "operator",
            &issued.key.keyId,
        )
        .await
        .unwrap();
    assert_eq!(revoked.status, KeyStatus::Revoked);
    assert_eq!(
        host.authenticate(&issued.secret).await.unwrap_err().code,
        "auth.keyRevoked"
    );
    let keys = host.keys("operator", None, 10).await.unwrap();
    assert_eq!(keys.items.len(), 2);
    assert!(
        !serde_json::to_string(&keys)
            .unwrap()
            .contains(&issued.secret)
    );
    // Workspace-scoped work needs the workspace grant.
    let (guest, _) = host
        .authenticate(
            &host
                .createKey(
                    &Caller::LocalOwner,
                    "guest",
                    serde_json::from_value(json!({"name":"guest","access":laptop})).unwrap(),
                )
                .await
                .unwrap()
                .secret,
        )
        .await
        .unwrap();
    assert_eq!(
        host.memoryOperation(
            &guest,
            "indexes/list",
            json!({"archive":{"id":"notes","revision":1},"workspaceId":"work"})
        )
        .await
        .unwrap_err()
        .code,
        "workspace.notFound"
    );
    host.stop().await;
}

#[tokio::test]
async fn aKeyIdReauthenticatesWithoutItsSecretAndEndsWithTheKey() {
    let (_dir, host) = host().await;
    let owner = access(json!({"scopes":["models:read"],
        "grants":{"models":{"kind":"all"},"recipes":{"kind":"all"},"workspaces":{"kind":"all"}}}));
    host.createPrincipal(
        &Caller::LocalOwner,
        serde_json::from_value(json!({"id":"web","name":"Web","access":owner})).unwrap(),
    )
    .await
    .unwrap();
    let issued = host
        .createKey(
            &Caller::LocalOwner,
            "web",
            serde_json::from_value(json!({"name":"browser","access":owner})).unwrap(),
        )
        .await
        .unwrap();
    let (caller, _) = host.keyCaller(&issued.key.keyId).await.unwrap();
    assert_eq!(caller.principalId(), Some("web"));
    host.revokeKey(&ArmillaryHost::Caller::LocalOwner, "web", &issued.key.keyId)
        .await
        .unwrap();
    assert_eq!(
        host.keyCaller(&issued.key.keyId).await.unwrap_err().code,
        "auth.keyRevoked"
    );
    assert_eq!(
        host.keyCaller("unknownkey00").await.unwrap_err().code,
        "auth.keyInvalid"
    );
    host.stop().await;
}
