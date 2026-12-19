//! Explicit local upgrade for one existing administrator login.
use super::*;
use ArmillaryServerPorts::Principals::{Caller, Intersect};

fn Conflict() -> Fault {
    Fault::New(
        "Login.Access",
        "Expected an active administrator with no conflicting mobile grants",
    )
}

fn DirectoryAccess(Access: &PrincipalAccess) -> Result<PrincipalAccess> {
    if !Access.Scopes.contains(&Scope::PrincipalsWrite)
        || matches!(Access.Grants.Phones, Some(ResourceGrant::Ids(_)))
    {
        return Err(Conflict());
    }
    let mut Next = Access.clone();
    for Required in [Scope::PhonesRead, Scope::PhonesManage] {
        if !Next.Scopes.contains(&Required) {
            Next.Scopes.push(Required);
        }
    }
    Next.Grants.Phones = Some(ResourceGrant::All(ResourceGrantAll { Kind: "All".into() }));
    ArmillaryProtocol::ValidateDocument("PrincipalAccess", &json!(Next))
        .map_err(|Error| Fault::New("Request.Invalid", Error))?;
    Ok(Next)
}

fn InteractionAccess(Access: &PrincipalAccess) -> Result<PrincipalAccess> {
    let mut Next = DirectoryAccess(Access)?;
    if &Next != Access {
        return Err(Conflict());
    }
    for Required in [Scope::PhonesUse, Scope::PhonesControl] {
        if !Next.Scopes.contains(&Required) {
            Next.Scopes.push(Required);
        }
    }
    ArmillaryProtocol::ValidateDocument("PrincipalAccess", &json!(Next))
        .map_err(|Error| Fault::New("Request.Invalid", Error))?;
    Ok(Next)
}

impl Store {
    /// Only local administration may extend a credential beyond its current scope.
    pub async fn GrantMobileDirectory(&self, Caller: &Caller, KeyId: &str) -> Result<bool> {
        self.GrantMobileAccess(Caller, KeyId, DirectoryAccess).await
    }

    /// Enable action scopes only after the administrator explicitly has directory access.
    pub async fn GrantMobileInteraction(&self, Caller: &Caller, KeyId: &str) -> Result<bool> {
        self.GrantMobileAccess(Caller, KeyId, InteractionAccess)
            .await
    }

    async fn GrantMobileAccess(
        &self,
        Caller: &Caller,
        KeyId: &str,
        Upgrade: fn(&PrincipalAccess) -> Result<PrincipalAccess>,
    ) -> Result<bool> {
        if !matches!(Caller, Caller::LocalOwner) {
            return Err(Conflict());
        }
        let mut Tx = self
            .Write
            .BeginImmediate(&self.Pool)
            .await
            .map_err(Database)?;
        let Row = sqlx::query(&format!(
            "SELECT {KeyColumns} FROM PrincipalKeys WHERE KeyId=?"
        ))
        .bind(KeyId)
        .fetch_optional(&mut **Tx)
        .await
        .map_err(Database)?
        .ok_or_else(KeyMissing)?;
        let Key = KeyRow(&Row)?.Key;
        let Row = sqlx::query(&format!(
            "SELECT {PrincipalColumns} FROM Principals WHERE Id=?"
        ))
        .bind(&Key.PrincipalId)
        .fetch_optional(&mut **Tx)
        .await
        .map_err(Database)?
        .ok_or_else(PrincipalMissing)?;
        let Owner = PrincipalRow(&Row)?;
        if Owner.Status != PrincipalStatus::Active
            || Key.Status != KeyStatus::Active
            || Key.DeviceId.is_some()
        {
            return Err(Conflict());
        }
        let Principal = Upgrade(&Owner.Access)?;
        let Login = Upgrade(&Key.Access)?;
        let Current = Intersect(&Owner.Access, &Key.Access);
        if Current.Grants.Phones.is_none()
            && Current
                .Scopes
                .iter()
                .any(|S| matches!(S, Scope::PhonesUse | Scope::PhonesControl))
        {
            return Err(Conflict());
        }
        if Owner.Access != Principal {
            // Another key may carry dormant scopes masked by its principal.
            let Others = sqlx::query_scalar::<_, String>(
                "SELECT Access FROM PrincipalKeys WHERE PrincipalId=? AND KeyId<>?
                 AND RevokedAt IS NULL AND (ExpiresAt IS NULL OR julianday(ExpiresAt)>julianday('now'))",
            )
                .bind(&Owner.Id).bind(KeyId).fetch_all(&mut **Tx).await.map_err(Database)?;
            for Stored in Others {
                let Other = Decode(&Stored)?;
                if Intersect(&Owner.Access, &Other) != Intersect(&Principal, &Other) {
                    return Err(Conflict());
                }
            }
            let Written = sqlx::query("UPDATE Principals SET Access=? WHERE Id=?")
                .bind(Encode(&Principal)?)
                .bind(&Owner.Id)
                .execute(&mut **Tx)
                .await
                .map_err(Database)?;
            if Written.rows_affected() != 1 {
                return Err(Conflict());
            }
        }
        if Key.Access != Login {
            let Written = sqlx::query("UPDATE PrincipalKeys SET Access=? WHERE KeyId=?")
                .bind(Encode(&Login)?)
                .bind(KeyId)
                .execute(&mut **Tx)
                .await
                .map_err(Database)?;
            if Written.rows_affected() != 1 {
                return Err(Conflict());
            }
        }
        let _Guard = Tx.Commit().await.map_err(Database)?;
        Ok(Owner.Access != Principal || Key.Access != Login)
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    fn Legacy() -> PrincipalAccess {
        let All = ResourceGrant::All(ResourceGrantAll { Kind: "All".into() });
        PrincipalAccess {
            Rate: None,
            Scopes: vec![Scope::PrincipalsWrite, Scope::SessionsRead],
            Grants: ResourceGrants {
                Phones: None,
                Models: All.clone(),
                Recipes: All.clone(),
                Workspaces: All,
            },
        }
    }

    async fn Fixture(Path: &Path, Other: PrincipalAccess) -> Store {
        let Store = Store::Open(Path).await.unwrap();
        Store
            .CreatePrincipal(
                &PrincipalCreate {
                    Id: "admin".into(),
                    Name: "Admin".into(),
                    Access: Legacy(),
                },
                None,
            )
            .await
            .unwrap();
        for (KeyId, Access) in [("1111111111111111", Legacy()), ("2222222222222222", Other)] {
            Store
                .CreateKey(
                    "admin",
                    KeyId,
                    &"0".repeat(64),
                    &KeyCreate {
                        Name: KeyId.into(),
                        Access,
                        ExpiresAt: None,
                    },
                    None,
                )
                .await
                .unwrap();
        }
        Store
    }

    const Target: &str = "1111111111111111";
    const Local: Caller = Caller::LocalOwner;

    #[tokio::test]
    async fn InteractionRequiresDirectoryAndDoesNotEnableDormantKeys() {
        let Dir = tempfile::tempdir().unwrap();
        let Store = Fixture(Dir.path(), Legacy()).await;
        assert!(Store.GrantMobileInteraction(&Local, Target).await.is_err());
        Store.GrantMobileDirectory(&Local, Target).await.unwrap();
        assert!(Store.GrantMobileInteraction(&Local, Target).await.unwrap());
        assert!(!Store.GrantMobileInteraction(&Local, Target).await.unwrap());
        Store.Close().await;
        let Alt = tempfile::tempdir().unwrap();
        let mut Other = Legacy();
        Other.Scopes.push(Scope::PhonesUse);
        let Store = Fixture(Alt.path(), Other).await;
        Store.GrantMobileDirectory(&Local, Target).await.unwrap();
        assert!(Store.GrantMobileInteraction(&Local, Target).await.is_err());
        Store.Close().await;
    }

    #[tokio::test]
    async fn RejectRemoteCaller() {
        let Dir = tempfile::tempdir().unwrap();
        let Store = Fixture(Dir.path(), Legacy()).await;
        let Remote = Caller::Principal {
            Id: "admin".into(),
            KeyId: Some(Target.into()),
            Access: Box::new(Legacy()),
        };
        assert!(Store.GrantMobileDirectory(&Remote, Target).await.is_err());
    }

    #[tokio::test]
    async fn SkippedKeyWriteRollsBackPrincipal() {
        let Dir = tempfile::tempdir().unwrap();
        let Store = Fixture(Dir.path(), Legacy()).await;
        sqlx::query("CREATE TRIGGER Reject BEFORE UPDATE OF Access ON PrincipalKeys BEGIN SELECT RAISE(IGNORE); END")
            .execute(&Store.Pool).await.unwrap();
        assert!(Store.GrantMobileDirectory(&Local, Target).await.is_err());
        assert_eq!(Store.Principal("admin").await.unwrap().Access, Legacy());
        assert_eq!(Store.Key("admin", Target).await.unwrap().Access, Legacy());
        sqlx::query("DROP TRIGGER Reject")
            .execute(&Store.Pool)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn LocalGrantIsScopedAndIdempotent() {
        let Dir = tempfile::tempdir().unwrap();
        let Store = Fixture(Dir.path(), Legacy()).await;
        assert!(Store.GrantMobileDirectory(&Local, Target).await.unwrap());
        assert!(!Store.GrantMobileDirectory(&Local, Target).await.unwrap());
        let Effective = Intersect(
            &Store.Principal("admin").await.unwrap().Access,
            &Store.Key("admin", Target).await.unwrap().Access,
        );
        assert_eq!(
            Effective.Scopes,
            vec![
                Scope::PrincipalsWrite,
                Scope::SessionsRead,
                Scope::PhonesRead,
                Scope::PhonesManage
            ]
        );
        assert!(matches!(
            Effective.Grants.Phones,
            Some(ResourceGrant::All(_))
        ));
        assert_eq!(
            Store.Key("admin", "2222222222222222").await.unwrap().Access,
            Legacy()
        );
    }

    #[tokio::test]
    async fn RejectRevokedKey() {
        let Dir = tempfile::tempdir().unwrap();
        let Store = Fixture(Dir.path(), Legacy()).await;
        Store.RevokeKey("admin", Target).await.unwrap();
        assert!(Store.GrantMobileDirectory(&Local, Target).await.is_err());
    }

    #[tokio::test]
    async fn NoImplicitGrantForAnotherKey() {
        let Dir = tempfile::tempdir().unwrap();
        let Store = Fixture(Dir.path(), DirectoryAccess(&Legacy()).unwrap()).await;
        assert!(
            Store
                .GrantMobileDirectory(&Caller::LocalOwner, "1111111111111111")
                .await
                .is_err()
        );
        assert_eq!(Store.Principal("admin").await.unwrap().Access, Legacy());
    }

    #[test]
    fn PreserveLimitedScope() {
        let mut Limited = Legacy();
        Limited.Grants.Phones = Some(ResourceGrant::Ids(ResourceGrantList {
            Kind: "Ids".into(),
            Ids: vec![],
        }));
        assert!(DirectoryAccess(&Limited).is_err());
    }

    #[test]
    fn RejectOrdinaryUser() {
        let mut Ordinary = Legacy();
        Ordinary.Scopes = vec![Scope::SessionsRead];
        assert!(DirectoryAccess(&Ordinary).is_err());
    }
}
