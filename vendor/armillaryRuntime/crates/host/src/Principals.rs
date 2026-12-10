//! Principals, keys and authentication. Issuing never exceeds the issuer's
//! own access; a key never exceeds its principal's.
use crate::*;
use ArmillaryCore::Principals::{self, Caller};

fn invalidKey() -> Fault {
    Fault::new("auth.keyInvalid", "The key is malformed, unknown or wrong")
}

impl Host {
    /// The caller a presented key authenticates, with its identity.
    pub async fn authenticate(&self, key: &str) -> Result<(Caller, AuthIdentity)> {
        let (keyId, secret) = Principals::parseKey(key).ok_or_else(invalidKey)?;
        let stored = self.store.storedKey(keyId).await?.ok_or_else(invalidKey)?;
        if !Principals::verify(&stored.verifier, keyId, secret) {
            return Err(invalidKey());
        }
        self.store.touchKey(keyId).await?;
        self.standing(stored.key).await
    }
    /// The caller of a key that already proved itself, such as the key a
    /// browser session was opened with: the key and its principal are checked
    /// again, so revocation, expiry and disablement take effect at once.
    pub async fn keyCaller(&self, keyId: &str) -> Result<(Caller, AuthIdentity)> {
        let stored = self.store.storedKey(keyId).await?.ok_or_else(invalidKey)?;
        self.standing(stored.key).await
    }
    async fn standing(&self, key: KeyView) -> Result<(Caller, AuthIdentity)> {
        match key.status {
            KeyStatus::Revoked => return Err(Fault::new("auth.keyRevoked", "The key was revoked")),
            KeyStatus::Expired => return Err(Fault::new("auth.keyExpired", "The key has expired")),
            KeyStatus::Active => {}
        }
        let principal = self.store.principal(&key.principalId).await?;
        if principal.status == PrincipalStatus::Disabled {
            return Err(Fault::new(
                "auth.principalDisabled",
                "The principal is disabled",
            ));
        }
        let access = Principals::intersect(&principal.access, &key.access);
        let caller = Caller::Principal {
            keyId: Some(key.keyId.clone()),
            id: principal.id.clone(),
            access: access.clone(),
        };
        Ok((
            caller,
            AuthIdentity {
                principal,
                credential: AuthCredential::Key(AuthKeyCredential {
                    kind: "key".into(),
                    keyId: key.keyId,
                    expiresAt: key.expiresAt,
                }),
                access,
            },
        ))
    }

    async fn normalizeRecipeGrants(&self, access: &mut PrincipalAccess) -> Result<()> {
        if let ArmillaryProtocol::ResourceGrant::Ids(grant) = &mut access.grants.recipes {
            for id in &mut grant.ids {
                if id.ends_with("@root") {
                    let (stored, _) = self.store.recipeNames(id).await?;
                    *id = stored.to_owned();
                }
            }
            let mut seen = std::collections::HashSet::new();
            grant.ids.retain(|id| seen.insert(id.clone()));
        }
        Ok(())
    }

    pub async fn createPrincipal(
        &self,
        caller: &Caller,
        mut create: PrincipalCreate,
    ) -> Result<PrincipalView> {
        caller.requireScope(&Scope::PrincipalsWrite)?;
        if create.id == Principals::LOCAL_OWNER {
            return Err(Fault::new(
                "principal.idConflict",
                "This ID names the embedded Host's owner",
            ));
        }
        self.normalizeRecipeGrants(&mut create.access).await?;
        caller.delegate(&create.access)?;
        self.store
            .createPrincipal(&create, caller.principalId())
            .await
    }
    pub async fn principal(&self, id: &str) -> Result<PrincipalView> {
        self.store.principal(id).await
    }
    pub async fn principals(&self, after: Option<&str>, limit: u64) -> Result<PrincipalList> {
        self.store.principals(after, limit).await
    }
    pub async fn setPrincipalAccess(
        &self,
        caller: &Caller,
        id: &str,
        mut access: PrincipalAccess,
    ) -> Result<PrincipalView> {
        caller.requireScope(&Scope::PrincipalsWrite)?;
        self.normalizeRecipeGrants(&mut access).await?;
        caller.delegate(&access)?;
        self.store.setPrincipalAccess(id, &access).await
    }
    /// Disables or enables a principal. Disabling refuses its keys and stops
    /// further dispatch of the work it submitted.
    pub async fn setPrincipalStatus(
        &self,
        caller: &Caller,
        id: &str,
        status: PrincipalStatus,
    ) -> Result<PrincipalView> {
        caller.requireScope(&Scope::PrincipalsWrite)?;
        self.store.setPrincipalStatus(id, status).await
    }

    /// Issues a key to a principal. Its access lies within the principal's
    /// and the issuer's; the complete key appears only in this response.
    pub async fn createKey(
        &self,
        caller: &Caller,
        principal: &str,
        mut create: KeyCreate,
    ) -> Result<KeyIssued> {
        caller.requireScope(&Scope::PrincipalsWrite)?;
        let owner = self.store.principal(principal).await?;
        self.normalizeRecipeGrants(&mut create.access).await?;
        caller.delegate(&create.access)?;
        if !Principals::within(&create.access, &owner.access) {
            return Err(Fault::new(
                "auth.delegationExceeded",
                "A key cannot exceed its principal's access",
            ));
        }
        let issued = Principals::issueKey()?;
        let key = self
            .store
            .createKey(
                principal,
                &issued.keyId,
                &issued.verifier,
                &create,
                caller.principalId(),
            )
            .await?;
        Ok(KeyIssued {
            key,
            secret: issued.secret,
        })
    }
    pub async fn key(&self, principal: &str, keyId: &str) -> Result<KeyView> {
        self.store.key(principal, keyId).await
    }
    pub async fn keys(&self, principal: &str, after: Option<&str>, limit: u64) -> Result<KeyList> {
        self.store.keys(principal, after, limit).await
    }
    pub async fn revokeKey(
        &self,
        caller: &Caller,
        principal: &str,
        keyId: &str,
    ) -> Result<KeyView> {
        caller.requireScope(&Scope::PrincipalsWrite)?;
        self.store.revokeKey(principal, keyId).await
    }
}
