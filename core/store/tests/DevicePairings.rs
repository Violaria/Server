use ArmillaryProtocol::*;
use ArmillaryServerPorts::Principals::{IssueKey, IssuePairing, IssuedKey, PairingProof, ParseKey};
use ArmillaryStore::{DeviceCredential, DevicePairingGrant, Store};

struct Fixture {
    Store: Store,
    Issuer: IssuedKey,
    Sql: sqlx::SqlitePool,
    _Dir: tempfile::TempDir,
}
fn Access(Allowed: Vec<Scope>) -> PrincipalAccess {
    let Nothing = ResourceGrant::Ids(ResourceGrantList {
        Kind: "Ids".into(),
        Ids: vec![],
    });
    PrincipalAccess {
        Rate: None,
        Scopes: Allowed,
        Grants: ResourceGrants {
            Phones: None,
            Models: Nothing.clone(),
            Recipes: Nothing.clone(),
            Workspaces: Nothing,
        },
    }
}

impl Fixture {
    async fn New() -> Self {
        let Dir = tempfile::tempdir().unwrap();
        let Store = Store::Open(Dir.path()).await.unwrap();
        let Sql = sqlx::SqlitePool::connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(Dir.path().join("armillarium.sqlite3")),
        )
        .await
        .unwrap();
        let Access = Access(vec![Scope::DevicesJoin, Scope::DevicesConnect]);
        for Id in ["alice", "bob"] {
            Store
                .CreatePrincipal(
                    &PrincipalCreate {
                        Id: Id.into(),
                        Name: Id.into(),
                        Access: Access.clone(),
                    },
                    None,
                )
                .await
                .unwrap();
        }
        let Issuer = IssueKey().unwrap();
        Store
            .CreateKey(
                "alice",
                &Issuer.KeyId,
                &Issuer.Verifier,
                &KeyCreate {
                    Name: "operator".into(),
                    Access,
                    ExpiresAt: None,
                },
                None,
            )
            .await
            .unwrap();
        Self {
            Store,
            Issuer,
            Sql,
            _Dir: Dir,
        }
    }
    async fn Issue(&self, Id: Option<&str>) -> ArmillaryServerPorts::Result<IssuedKey> {
        let Grant = IssuePairing().unwrap();
        assert!(ParseKey(&Grant.Secret).is_none());
        assert!(PairingProof::Parse(&self.Issuer.Secret).is_err());
        let Target = DevicePairingIssue {
            Purpose: if Id.is_some() {
                DevicePairingPurpose::Rejoin
            } else {
                DevicePairingPurpose::New
            },
            Rejoin: Id.map(str::to_string),
        };
        self.Store
            .IssueDevicePairing(DevicePairingGrant {
                Id: &Grant.KeyId,
                Verifier: &Grant.Verifier,
                HostId: "host",
                Issuer: &self.Issuer.KeyId,
                Principal: "alice",
                Target: &Target,
                Seconds: 60,
            })
            .await?;
        Ok(Grant)
    }
    async fn Redeem(
        &self,
        Host: &str,
        Bearer: &str,
        Rejoin: Option<&str>,
    ) -> ArmillaryServerPorts::Result<String> {
        let Key = IssueKey().unwrap();
        let Join = DeviceJoin {
            Name: "router".into(),
            Platform: DevicePlatform::Linux,
            Rejoin: Rejoin.map(str::to_string),
            Capabilities: None,
        };
        let (Owner, Id) = self
            .Store
            .RedeemDevicePairing(
                Host,
                PairingProof::Parse(Bearer)?,
                &Join,
                DeviceCredential {
                    KeyId: &Key.KeyId,
                    Verifier: &Key.Verifier,
                    Access: &Access(vec![Scope::DevicesConnect]),
                },
                90,
            )
            .await?;
        assert_eq!(Owner, "alice");
        Ok(Id)
    }
    async fn Exec(&self, Sql: &str) {
        sqlx::raw_sql(Sql).execute(&self.Sql).await.unwrap();
    }
}

#[tokio::test]
async fn OnlyOneConcurrentRegistrationAndNoCrossHostOrWrongSecret() {
    let F = Fixture::New().await;
    let G = F.Issue(None).await.unwrap();
    let Stored: String =
        sqlx::query_scalar("SELECT Verifier FROM DevicePairings WHERE PairingId=?")
            .bind(&G.KeyId)
            .fetch_one(&F.Sql)
            .await
            .unwrap();
    assert!(PairingProof::Parse(&G.Secret).unwrap().Matches(&Stored));
    assert!(!Stored.contains(&G.Secret));
    let Other = IssuePairing().unwrap();
    assert!(F.Redeem("other", &G.Secret, None).await.is_err());
    assert!(
        F.Redeem("host", &Other.Secret.replace(&Other.KeyId, &G.KeyId), None)
            .await
            .is_err()
    );
    assert!(F.Redeem("host", &G.Secret, Some("other")).await.is_err());
    let (A, B) = tokio::join!(
        F.Redeem("host", &G.Secret, None),
        F.Redeem("host", &G.Secret, None)
    );
    assert_ne!(A.is_ok(), B.is_ok());
    assert_eq!(F.Store.Devices("alice").await.unwrap().len(), 1);
    assert_eq!(
        F.Store.Keys("alice", None, 100).await.unwrap().Items.len(),
        2
    );
    assert!(F.Redeem("host", &G.Secret, None).await.is_err());
}

#[tokio::test]
async fn RollbackRestoresGrantNumberAndOldCredential() {
    let F = Fixture::New().await;
    let G = F.Issue(None).await.unwrap();
    let Fail = "CREATE TRIGGER Fail BEFORE INSERT ON PrincipalKeys BEGIN SELECT RAISE(ABORT,'fault injection'); END;";
    F.Exec(Fail).await;
    assert!(F.Redeem("host", &G.Secret, None).await.is_err());
    assert!(F.Store.Devices("alice").await.unwrap().is_empty());
    F.Exec("DROP TRIGGER Fail").await;
    let Id = F.Redeem("host", &G.Secret, None).await.unwrap();
    assert_eq!(F.Store.Devices("alice").await.unwrap()[0].Number, 1);
    let Old = F
        .Store
        .DeviceStanding(&Id)
        .await
        .unwrap()
        .unwrap()
        .KeyId
        .unwrap();
    let G = F.Issue(Some(&Id)).await.unwrap();
    let Parallel = F.Issue(Some(&Id)).await.unwrap();
    assert!(F.Redeem("host", &G.Secret, None).await.is_err());
    assert!(F.Redeem("host", &G.Secret, Some("other")).await.is_err());
    F.Exec(Fail).await;
    assert!(F.Redeem("host", &G.Secret, Some(&Id)).await.is_err());
    assert_eq!(
        F.Store.Key("alice", &Old).await.unwrap().Status,
        KeyStatus::Active
    );
    F.Exec("DROP TRIGGER Fail").await;
    assert_eq!(F.Redeem("host", &G.Secret, Some(&Id)).await.unwrap(), Id);
    assert_eq!(
        F.Store.Key("alice", &Old).await.unwrap().Status,
        KeyStatus::Revoked
    );
    assert!(F.Redeem("host", &Parallel.Secret, Some(&Id)).await.is_err());
}

#[tokio::test]
async fn RevocationDeletionAndForeignDevicesCannotRedirectRejoin() {
    let F = Fixture::New().await;
    assert!(F.Issue(Some("missing")).await.is_err());
    let Foreign = F
        .Store
        .JoinDevice(
            "bob",
            &DeviceJoin {
                Name: "bob".into(),
                Platform: DevicePlatform::Linux,
                Rejoin: None,
                Capabilities: None,
            },
            None,
            90,
        )
        .await
        .unwrap();
    assert!(F.Issue(Some(&Foreign)).await.is_err());
    let G = F.Issue(None).await.unwrap();
    let Id = F.Redeem("host", &G.Secret, None).await.unwrap();
    let G = F.Issue(Some(&Id)).await.unwrap();
    F.Store.RevokeDevice(&Id).await.unwrap();
    assert!(F.Redeem("host", &G.Secret, Some(&Id)).await.is_err());
    let G = F.Issue(Some(&Id)).await.unwrap();
    F.Store.DeleteDevice(&Id).await.unwrap();
    assert!(F.Redeem("host", &G.Secret, Some(&Id)).await.is_err());
    assert!(F.Store.Devices("alice").await.unwrap().is_empty());
}

#[tokio::test]
async fn ExpiryRevocationAndLossOfAuthorityAreFinal() {
    let F = Fixture::New().await;
    let G = F.Issue(None).await.unwrap();
    assert!(
        F.Store
            .RevokeDevicePairing("host", "bob", &F.Issuer.KeyId, &G.KeyId)
            .await
            .is_err()
    );
    F.Store
        .RevokeDevicePairing("host", "alice", &F.Issuer.KeyId, &G.KeyId)
        .await
        .unwrap();
    assert!(F.Redeem("host", &G.Secret, None).await.is_err());
    let G = F.Issue(None).await.unwrap();
    F.Exec("UPDATE DevicePairings SET ExpiresAt='2000-01-01T00:00:00Z'")
        .await;
    assert!(F.Redeem("host", &G.Secret, None).await.is_err());
    let G = F.Issue(None).await.unwrap();
    F.Store
        .SetPrincipalAccess("alice", &Access(vec![Scope::DevicesConnect]))
        .await
        .unwrap();
    F.Store
        .SetPrincipalAccess(
            "alice",
            &Access(vec![Scope::DevicesJoin, Scope::DevicesConnect]),
        )
        .await
        .unwrap();
    assert!(F.Redeem("host", &G.Secret, None).await.is_err());
    let G = F.Issue(None).await.unwrap();
    F.Store
        .SetPrincipalStatus("alice", PrincipalStatus::Disabled)
        .await
        .unwrap();
    F.Store
        .SetPrincipalStatus("alice", PrincipalStatus::Active)
        .await
        .unwrap();
    assert!(F.Redeem("host", &G.Secret, None).await.is_err());
    let G = F.Issue(None).await.unwrap();
    F.Store.RevokeKey("alice", &F.Issuer.KeyId).await.unwrap();
    assert!(F.Redeem("host", &G.Secret, None).await.is_err());
    assert!(F.Issue(None).await.is_err());
    assert!(F.Store.Devices("alice").await.unwrap().is_empty());
}

#[tokio::test]
async fn OutstandingGrantEndsWithLeaseButNewRecoveryIsAllowed() {
    let F = Fixture::New().await;
    let New = F.Issue(None).await.unwrap();
    let Id = F.Redeem("host", &New.Secret, None).await.unwrap();
    F.Exec("UPDATE Devices SET LeaseExpiresAt=strftime('%Y-%m-%dT%H:%M:%fZ','now','+10 seconds')")
        .await;
    let Pending = F.Issue(Some(&Id)).await.unwrap();
    let Clipped: bool = sqlx::query_scalar(
        "SELECT p.ExpiresAt=d.LeaseExpiresAt FROM DevicePairings p
         JOIN Devices d ON d.Id=p.Rejoin WHERE p.PairingId=?",
    )
    .bind(Pending.KeyId)
    .fetch_one(&F.Sql)
    .await
    .unwrap();
    assert!(Clipped);
    F.Exec("UPDATE Devices SET LeaseExpiresAt='2000-01-01T00:00:00Z'; UPDATE DevicePairings SET ExpiresAt='2000-01-01T00:00:00Z'").await;
    assert!(F.Redeem("host", &Pending.Secret, Some(&Id)).await.is_err());
    let Recovery = F.Issue(Some(&Id)).await.unwrap();
    assert_eq!(
        F.Redeem("host", &Recovery.Secret, Some(&Id)).await.unwrap(),
        Id
    );
}

#[tokio::test]
async fn ExpiredIssuerAndRevokedDeviceKeysCancelPendingGrants() {
    let F = Fixture::New().await;
    let New = F.Issue(None).await.unwrap();
    let Id = F.Redeem("host", &New.Secret, None).await.unwrap();
    let Grant = F.Issue(Some(&Id)).await.unwrap();
    let Key = F
        .Store
        .DeviceStanding(&Id)
        .await
        .unwrap()
        .unwrap()
        .KeyId
        .unwrap();
    F.Store.RevokeKey("alice", &Key).await.unwrap();
    assert!(F.Redeem("host", &Grant.Secret, Some(&Id)).await.is_err());
    let Pending = F.Issue(None).await.unwrap();
    F.Exec("UPDATE PrincipalKeys SET ExpiresAt='2000-01-01T00:00:00Z' WHERE DeviceId IS NULL")
        .await;
    assert!(F.Redeem("host", &Pending.Secret, None).await.is_err());
    assert!(F.Issue(None).await.is_err());
}

#[tokio::test]
async fn PairingSurvivesAnEmptySandboxRollbackAndUpgrade() {
    let F = Fixture::New().await;
    let Grant = F.Issue(None).await.unwrap();
    F.Exec(concat!(
        include_str!("../schema/rollback/69-ScreenTime.sql"),
        "\n",
        include_str!("../schema/rollback/68-ScreenInputs.sql"),
        "\n",
        include_str!("../schema/rollback/67-ApprovalReview.sql"),
        "\n",
        include_str!("../schema/rollback/66-DeviceScreens.sql"),
        "\n",
        include_str!("../schema/rollback/65-ScreenConfigurations.sql"),
        "\n",
        include_str!("../schema/rollback/64-MemoryEntryStates.sql"),
        "\n",
        include_str!("../schema/rollback/63-FolderUnmount.sql"),
        "\n",
        include_str!("../schema/rollback/62-AdministratorPhones.sql")
    ))
    .await;
    F.Exec(include_str!("../schema/rollback/61-Phones.sql"))
        .await;
    F.Exec(include_str!("../schema/rollback/60-Billing.sql"))
        .await;
    F.Exec(include_str!("../schema/rollback/59-FolderMounts.sql"))
        .await;
    F.Exec(include_str!("../schema/rollback/58-FolderNames.sql"))
        .await;
    F.Exec(include_str!("../schema/rollback/57-SandboxSessions.sql"))
        .await;
    F.Exec(include_str!("../schema/rollback/56-SandboxDecisions.sql"))
        .await;
    F.Exec(include_str!("../schema/rollback/55-Sandboxes.sql"))
        .await;
    let Reopened = Store::Open(F._Dir.path()).await.unwrap();
    Reopened.Close().await;
    let Device = F.Redeem("host", &Grant.Secret, None).await.unwrap();
    assert_eq!(F.Store.Devices("alice").await.unwrap()[0].Id, Device);
    assert!(F.Redeem("host", &Grant.Secret, None).await.is_err());
}

#[tokio::test]
async fn OriginIsAtomicBoundToTheCurrentDeviceKeyAndRevokedWithIt() {
    let F = Fixture::New().await;
    let Grant = F.Issue(None).await.unwrap();
    F.Exec("CREATE TRIGGER RejectOrigin BEFORE INSERT ON DevicePairingOrigins BEGIN SELECT RAISE(ABORT,'fixture'); END;").await;
    assert!(F.Redeem("host", &Grant.Secret, None).await.is_err());
    assert!(F.Store.Devices("alice").await.unwrap().is_empty());
    F.Exec("DROP TRIGGER RejectOrigin;").await;
    let Id = F.Redeem("host", &Grant.Secret, None).await.unwrap();
    F.Store
        .OpenFolder(
            "folder-test",
            &Id,
            "/work",
            ArmillaryProtocol::FolderMode::ReadWrite,
        )
        .await
        .unwrap();
    let mut Target = SandboxIdentity {
        ManagerId: "manager".into(),
        InstanceId: "vm".into(),
        Generation: 1,
        PrincipalId: "alice".into(),
        DeviceId: Id.clone(),
        KeyId: F
            .Store
            .DeviceStanding(&Id)
            .await
            .unwrap()
            .unwrap()
            .KeyId
            .unwrap(),
        FolderId: "folder-test".into(),
        TemplateDigest: "a".repeat(64),
    };
    assert!(
        F.Store
            .MatchesPairedGuest(&Target, "host", &Grant.KeyId)
            .await
            .unwrap()
    );
    assert!(
        !F.Store
            .MatchesPairedGuest(&Target, "other", &Grant.KeyId)
            .await
            .unwrap()
    );
    let Next = F.Issue(Some(&Id)).await.unwrap();
    F.Redeem("host", &Next.Secret, Some(&Id)).await.unwrap();
    assert!(
        !F.Store
            .MatchesPairedGuest(&Target, "host", &Grant.KeyId)
            .await
            .unwrap()
    );
    Target.KeyId = F
        .Store
        .DeviceStanding(&Id)
        .await
        .unwrap()
        .unwrap()
        .KeyId
        .unwrap();
    assert!(
        !F.Store
            .MatchesPairedGuest(&Target, "host", &Grant.KeyId)
            .await
            .unwrap()
    );
    assert!(
        F.Store
            .MatchesPairedGuest(&Target, "host", &Next.KeyId)
            .await
            .unwrap()
    );
    F.Exec(concat!(
        include_str!("../schema/rollback/69-ScreenTime.sql"),
        "\n",
        include_str!("../schema/rollback/68-ScreenInputs.sql"),
        "\n",
        include_str!("../schema/rollback/67-ApprovalReview.sql"),
        "\n",
        include_str!("../schema/rollback/66-DeviceScreens.sql"),
        "\n",
        include_str!("../schema/rollback/65-ScreenConfigurations.sql"),
        "\n",
        include_str!("../schema/rollback/64-MemoryEntryStates.sql"),
        "\n",
        include_str!("../schema/rollback/63-FolderUnmount.sql"),
        "\n",
        include_str!("../schema/rollback/62-AdministratorPhones.sql")
    ))
    .await;
    F.Exec(include_str!("../schema/rollback/61-Phones.sql"))
        .await;
    F.Exec(include_str!("../schema/rollback/60-Billing.sql"))
        .await;
    F.Exec(include_str!("../schema/rollback/59-FolderMounts.sql"))
        .await;
    F.Exec(include_str!("../schema/rollback/58-FolderNames.sql"))
        .await;
    F.Exec(include_str!("../schema/rollback/57-SandboxSessions.sql"))
        .await;
    F.Exec(include_str!("../schema/rollback/56-SandboxDecisions.sql"))
        .await;
    assert!(
        sqlx::raw_sql(include_str!("../schema/rollback/55-Sandboxes.sql"))
            .execute(&F.Sql)
            .await
            .is_err()
    );
    F.Store.RevokeDevice(&Id).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM DevicePairingOrigins")
            .fetch_one(&F.Sql)
            .await
            .unwrap(),
        0
    );
}
