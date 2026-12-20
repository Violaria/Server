//! Principals, keys and authentication. Issuing never exceeds the issuer's
//! own access; a key never exceeds its principal's.
use crate::*;
use ArmillaryServerPorts::Principals::{self, Caller};

use ArmillaryServerPorts::Principals::Resource;

pub struct IdentityService {
    pub(crate) Sandbox: Option<SandboxAccess::SandboxAccess>,
    Store: Store,
    Workspaces: std::collections::BTreeSet<String>,
}
impl IdentityService {
    pub(crate) fn SessionStore(&self) -> &Store {
        &self.Store
    }
    pub(super) fn New(
        Store: Store,
        Workspaces: impl Iterator<Item = String>,
        Sandbox: Option<SandboxAccess::SandboxAccess>,
    ) -> Self {
        Self {
            Sandbox,
            Store,
            Workspaces: Workspaces.collect(),
        }
    }
    pub(crate) fn HostWorkspace(&self, Id: &str) -> bool {
        self.Workspaces.contains(Id)
    }
}
pub(crate) fn Absent() -> Fault {
    Fault::New("Device.NotFound", "Device does not exist")
}
fn Revoked() -> Fault {
    Fault::New(
        "Device.Revoked",
        "The device's credential was revoked; it may join again",
    )
}

/// Who may reach which workspace: a folder is its principal's, and a
/// workspace of the Host is for those with a grant.
/// An unmounted folder is nobody's until it is mounted again.
pub(crate) struct Places(
    BTreeMap<String, String>,
    std::collections::BTreeSet<String>,
    std::collections::BTreeSet<String>,
);
impl Places {
    pub(crate) fn Managed(&self, Workspace: &str) -> bool {
        self.1.contains(Workspace)
    }
    pub(crate) fn Unmounted(&self, Workspace: &str) -> bool {
        self.2.contains(Workspace)
    }
    pub(crate) fn Allows(&self, Caller: &Caller, Workspace: &str) -> bool {
        if self.Managed(Workspace) || self.Unmounted(Workspace) {
            return false;
        }
        match self.0.get(Workspace) {
            Some(Owner) => Owner == Caller.Owner(),
            None => Caller.Allows(Resource::Workspaces, Workspace),
        }
    }
}

fn InvalidKey() -> Fault {
    Fault::New("Auth.KeyInvalid", "The key is malformed, unknown or wrong")
}

impl IdentityService {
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
            KeyStatus::Revoked if Key.DeviceId.is_some() => return Err(Revoked()),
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
            Access: Box::new(Access.clone()),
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

impl IdentityService {
    /// The device listener never accepts an operator key, including one
    /// that has Devices:Connect. Path ownership is checked again at use.
    pub async fn AuthenticateDevice(
        &self,
        Key: &str,
        Device: &str,
    ) -> Result<(Caller, AuthIdentity)> {
        let (KeyId, Secret) = Principals::ParseKey(Key).ok_or_else(InvalidKey)?;
        let Stored = self.Store.StoredKey(KeyId).await?.ok_or_else(InvalidKey)?;
        if !Principals::Verify(&Stored.Verifier, KeyId, Secret) || Stored.Key.DeviceId.is_none() {
            return Err(InvalidKey());
        }
        if Stored.Key.DeviceId.as_deref() != Some(Device) {
            return Err(Fault::New("Device.NotFound", "Device does not exist"));
        }
        let (Caller, Identity) = self.Standing(Stored.Key).await?;
        Caller.RequireScope(&Scope::DevicesConnect)?;
        self.OwnDevice(&Caller, Device).await?;
        self.Store.TouchKey(KeyId).await?;
        Ok((Caller, Identity))
    }
}
impl IdentityService {
    /// A Session the caller may reach: one in a workspace and of an Agent
    /// Recipe it holds grants for. Any other reads as absent.
    pub(crate) async fn Reach(&self, Caller: &Caller, Session: &str) -> Result<SessionView> {
        let Absent = || Fault::New("Session.NotFound", "Session does not exist");
        let View = self.Store.Session(Session).await?;
        let Bound = self
            .SessionBinding(Caller, Session)
            .await
            .map_err(|_| Absent())?;
        if (Bound.is_some() || self.Places().await?.Allows(Caller, &View.WorkspaceId))
            && Caller.Allows(Resource::Recipes, &View.Recipe.Id)
        {
            Ok(View)
        } else {
            Err(Absent())
        }
    }
    /// A Run the caller may reach, through its Session.
    pub(crate) async fn ReachRun(&self, Caller: &Caller, Run: &str) -> Result<RunView> {
        let View = self.Store.Run(Run).await?;
        self.Reach(Caller, &View.SessionId)
            .await
            .map_err(|_| Fault::New("Run.NotFound", "Run does not exist"))?;
        Ok(View)
    }
    /// The Session of an approval the caller may reach.
    pub(crate) async fn ReachApproval(
        &self,
        Caller: &Caller,
        Approval: &str,
    ) -> Result<SessionView> {
        let Session = self.Store.ApprovalSession(Approval).await?;
        self.Reach(Caller, &Session)
            .await
            .map_err(|_| Fault::New("Approval.NotFound", "Approval does not exist"))
    }
    /// Admits a device of the caller.
    pub(crate) async fn ReachDevice(&self, Caller: &Caller, Id: &str) -> Result<()> {
        match self.Store.DeviceStanding(Id).await? {
            Some(Standing) if Standing.Owner == Caller.Owner() => Ok(()),
            _ => Err(Absent()),
        }
    }
    /// Admits the device a credential belongs to while that is valid; a
    /// credential reaches no other device.
    pub async fn OwnDevice(&self, Caller: &Caller, Id: &str) -> Result<()> {
        let Standing = self
            .Store
            .DeviceStanding(Id)
            .await?
            .filter(|Standing| Standing.Owner == Caller.Owner())
            .ok_or_else(Absent)?;
        if let Caller::Principal { KeyId, .. } = Caller
            && (Standing.KeyId.is_none() || Standing.KeyId != *KeyId)
        {
            return Err(Absent());
        }
        match Standing.Membership {
            DeviceMembership::Active => Ok(()),
            DeviceMembership::Revoked => Err(Revoked()),
            DeviceMembership::Expired => Err(Fault::New(
                "Device.LeaseExpired",
                "The device's registration lease has ended; it may join again",
            )),
        }
    }
    /// The principals of the folders, by folder.
    pub(crate) async fn Places(&self) -> Result<Places> {
        Ok(Places(
            self.Store.FolderOwners().await?,
            self.Store.SandboxFolders().await?,
            self.Store.UnmountedFolders().await?,
        ))
    }
    /// The workspace a Session is to work in, with the folder when it is one.
    pub(crate) async fn Placed(&self, Caller: &Caller, Workspace: &str) -> Result<Option<Folder>> {
        let Known = self.Places().await?;
        if Known.Unmounted(Workspace) {
            return Err(Fault::New(
                "Workspace.Unmounted",
                "The folder is unmounted; mount it again to work in it",
            )
            .Param("Workspace", Workspace));
        }
        if !Known.Allows(Caller, Workspace) {
            return Err(Fault::New("Workspace.NotFound", "Workspace does not exist")
                .Param("Workspace", Workspace));
        }
        let Folder = self.Store.Folder(Workspace).await?;
        if let Some(Item) = &Folder
            && self.Store.SandboxDevice(&Item.DeviceId).await?
        {
            return Err(Fault::New(
                "Workspace.NotFound",
                "Managed folders require a sandbox selection",
            ));
        }
        if Folder.is_none() && !self.HostWorkspace(Workspace) {
            return Err(Fault::New(
                "Workspace.NotAuthorized",
                "Workspace ID is not authorized by this server",
            ));
        }
        Ok(Folder)
    }
    /// A folder reaches the memory of a Recipe when its principal reaches a
    /// workspace of that memory.
    pub(crate) fn ReachMemory(&self, Caller: &Caller, Snapshot: &SessionSnapshot) -> Result<()> {
        let Roles = Snapshot
            .AgentDefinitions
            .iter()
            .flat_map(|All| All.values());
        let Archives = [&Snapshot.MemoryArchives]
            .into_iter()
            .chain(Roles.map(|Role| &Role.MemoryArchives))
            .flatten()
            .flat_map(|Archives| Archives.values().map(|Archive| &Archive.WorkspaceIds));
        for Workspaces in Archives {
            if !Workspaces
                .iter()
                .any(|Workspace| Caller.Allows(Resource::Workspaces, Workspace))
            {
                return Err(Fault::New(
                    "Memory.Workspace",
                    "The memory of this Agent Recipe is outside the caller's workspaces",
                ));
            }
        }
        Ok(())
    }
}
