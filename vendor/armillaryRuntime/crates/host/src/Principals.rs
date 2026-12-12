//! Principals, keys and authentication. Issuing never exceeds the issuer's
//! own access; a key never exceeds its principal's.
use crate::*;
use ArmillaryCore::Principals::{self, Caller};

fn InvalidKey() -> Fault {
    Fault::New("Auth.KeyInvalid", "The key is malformed, unknown or wrong")
}

impl Host {
    /// The caller a presented key authenticates, with its identity.
    pub async fn Authenticate(&self, Key: &str) -> Result<(Caller, AuthIdentity)> {
        let (KeyId, Secret) = Principals::ParseKey(Key).ok_or_else(InvalidKey)?;
        let Stored = self.Store.StoredKey(KeyId).await?.ok_or_else(InvalidKey)?;
        if !Principals::Verify(&Stored.Verifier, KeyId, Secret) {
            return Err(InvalidKey());
        }
        self.Store.TouchKey(KeyId).await?;
        self.Standing(Stored.Key).await
    }
    /// The caller of a key that already proved itself, such as the key a
    /// browser session was opened with: the key and its principal are checked
    /// again, so revocation, expiry and disablement take effect at once.
    pub async fn KeyCaller(&self, KeyId: &str) -> Result<(Caller, AuthIdentity)> {
        let Stored = self.Store.StoredKey(KeyId).await?.ok_or_else(InvalidKey)?;
        self.Standing(Stored.Key).await
    }
    async fn Standing(&self, Key: KeyView) -> Result<(Caller, AuthIdentity)> {
        match Key.Status {
            KeyStatus::Revoked if Key.DeviceId.is_some() => return Err(crate::Folders::Revoked()),
            KeyStatus::Revoked => return Err(Fault::New("Auth.KeyRevoked", "The key was revoked")),
            KeyStatus::Expired => return Err(Fault::New("Auth.KeyExpired", "The key has expired")),
            KeyStatus::Active => {}
        }
        let Principal = self.Store.Principal(&Key.PrincipalId).await?;
        if Principal.Status == PrincipalStatus::Disabled {
            return Err(Fault::New(
                "Auth.PrincipalDisabled",
                "The principal is disabled",
            ));
        }
        let Access = Principals::Intersect(&Principal.Access, &Key.Access);
        let Caller = Caller::Principal {
            KeyId: Some(Key.KeyId.clone()),
            Id: Principal.Id.clone(),
            Access: Access.clone(),
        };
        Ok((
            Caller,
            AuthIdentity {
                Principal,
                Credential: AuthCredential::Key(AuthKeyCredential {
                    Kind: "Key".into(),
                    KeyId: Key.KeyId,
                    ExpiresAt: Key.ExpiresAt,
                }),
                Access,
            },
        ))
    }

    async fn NormalizeRecipeGrants(&self, Access: &mut PrincipalAccess) -> Result<()> {
        if let ArmillaryProtocol::ResourceGrant::Ids(Grant) = &mut Access.Grants.Recipes {
            for Id in &mut Grant.Ids {
                if Id.ends_with("@root") {
                    let (Stored, _) = self.Store.RecipeNames(Id).await?;
                    *Id = Stored.to_owned();
                }
            }
            let mut Seen = std::collections::HashSet::new();
            Grant.Ids.retain(|Id| Seen.insert(Id.clone()));
        }
        Ok(())
    }

    pub async fn CreatePrincipal(
        &self,
        Caller: &Caller,
        mut Create: PrincipalCreate,
    ) -> Result<PrincipalView> {
        Caller.RequireScope(&Scope::PrincipalsWrite)?;
        if Create.Id == Principals::LocalOwner {
            return Err(Fault::New(
                "Principal.IdConflict",
                "This ID names the embedded Host's owner",
            ));
        }
        self.NormalizeRecipeGrants(&mut Create.Access).await?;
        Caller.Delegate(&Create.Access)?;
        self.Store
            .CreatePrincipal(&Create, Caller.PrincipalId())
            .await
    }
    pub async fn Principal(&self, Id: &str) -> Result<PrincipalView> {
        self.Store.Principal(Id).await
    }
    pub async fn Principals(&self, After: Option<&str>, Limit: u64) -> Result<PrincipalList> {
        self.Store.Principals(After, Limit).await
    }
    pub async fn SetPrincipalAccess(
        &self,
        Caller: &Caller,
        Id: &str,
        mut Access: PrincipalAccess,
    ) -> Result<PrincipalView> {
        Caller.RequireScope(&Scope::PrincipalsWrite)?;
        self.NormalizeRecipeGrants(&mut Access).await?;
        Caller.Delegate(&Access)?;
        self.Store.SetPrincipalAccess(Id, &Access).await
    }
    /// Disables or enables a principal. Disabling refuses its keys and stops
    /// further dispatch of the work it submitted.
    pub async fn SetPrincipalStatus(
        &self,
        Caller: &Caller,
        Id: &str,
        Status: PrincipalStatus,
    ) -> Result<PrincipalView> {
        Caller.RequireScope(&Scope::PrincipalsWrite)?;
        self.Store.SetPrincipalStatus(Id, Status).await
    }

    /// Issues a key to a principal. Its access lies within the principal's
    /// and the issuer's; the complete key appears only in this response.
    pub async fn CreateKey(
        &self,
        Caller: &Caller,
        Principal: &str,
        mut Create: KeyCreate,
    ) -> Result<KeyIssued> {
        Caller.RequireScope(&Scope::PrincipalsWrite)?;
        let Owner = self.Store.Principal(Principal).await?;
        self.NormalizeRecipeGrants(&mut Create.Access).await?;
        Caller.Delegate(&Create.Access)?;
        if !Principals::Within(&Create.Access, &Owner.Access) {
            return Err(Fault::New(
                "Auth.DelegationExceeded",
                "A key cannot exceed its principal's access",
            ));
        }
        let Issued = Principals::IssueKey()?;
        let Key = self
            .Store
            .CreateKey(
                Principal,
                &Issued.KeyId,
                &Issued.Verifier,
                &Create,
                Caller.PrincipalId(),
            )
            .await?;
        Ok(KeyIssued {
            Key,
            Secret: Issued.Secret,
        })
    }
    pub async fn Key(&self, Principal: &str, KeyId: &str) -> Result<KeyView> {
        self.Store.Key(Principal, KeyId).await
    }
    pub async fn Keys(&self, Principal: &str, After: Option<&str>, Limit: u64) -> Result<KeyList> {
        self.Store.Keys(Principal, After, Limit).await
    }
    pub async fn RevokeKey(
        &self,
        Caller: &Caller,
        Principal: &str,
        KeyId: &str,
    ) -> Result<KeyView> {
        Caller.RequireScope(&Scope::PrincipalsWrite)?;
        self.Store.RevokeKey(Principal, KeyId).await
    }
}
