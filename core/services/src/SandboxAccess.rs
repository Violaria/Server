//! Session authority never comes from a device's name, owner or capabilities.
use crate::*;
use ArmillaryServerPorts::{
    Principals::Resource,
    Sandboxes::{Enrollment, Granted, Unconfirmed},
};
use ArmillaryStore::SandboxBinding;
use tokio::time::Instant;

pub(crate) struct SandboxAccess {
    HostId: String,
    Policy: Enrollment,
}

impl SandboxAccess {
    pub(crate) fn New(HostId: &str, Policy: &Enrollment) -> Self {
        Self {
            HostId: HostId.to_owned(),
            Policy: Enrollment {
                Policy: Policy.Policy.clone(),
                Manager: Policy.Manager.clone(),
            },
        }
    }
    fn Require(
        &self,
        Binding: &SandboxBinding,
    ) -> Result<ArmillaryServerPorts::Sandboxes::Confirmation> {
        let Approval = self
            .Policy
            .Policy
            .Confirmed(&Binding.Selection.Id)
            .ok_or_else(Unconfirmed)?;
        if Binding.HostId != self.HostId
            || Approval.Target != Binding.Identity
            || Approval.PairingId.as_ref() != Some(&Binding.PairingId)
            || Approval.Deadline <= Instant::now()
            || Approval.Operator.is_empty()
            || Approval.Operator == Approval.Target.PrincipalId
            || !Approval.Grants.iter().any(|G| {
                G.PrincipalId == Binding.PrincipalId && G.Abilities.contains(&SandboxAbility::Use)
            })
        {
            return Err(Unconfirmed());
        }
        Ok(Approval)
    }
}

impl IdentityService {
    pub(crate) async fn SessionBinding(
        &self,
        Caller: &Caller,
        Session: &str,
    ) -> Result<Option<SandboxBinding>> {
        let Some(Binding) = self.SessionStore().SandboxSession(Session).await? else {
            return Ok(None);
        };
        self.CheckBinding(Caller, &Binding).await?;
        Ok(Some(Binding))
    }
    pub(crate) async fn CheckBinding(
        &self,
        Caller: &Caller,
        Binding: &SandboxBinding,
    ) -> Result<()> {
        match Caller {
            Caller::LocalOwner => (),
            Caller::Principal {
                KeyId: Some(Key),
                Access,
                ..
            } => {
                let (Live, _) = self.KeyCaller(Key).await?;
                if Live.Owner() != Caller.Owner()
                    || !Live.Access().is_some_and(|Allowed| {
                        ArmillaryServerPorts::Principals::Within(Access, Allowed)
                    })
                    || self
                        .SessionStore()
                        .Key(Caller.Owner(), Key)
                        .await?
                        .DeviceId
                        .is_some()
                {
                    return Err(Unconfirmed());
                }
            }
            _ => return Err(Unconfirmed()),
        }
        let Policy = self.Sandbox.as_ref().ok_or_else(Unconfirmed)?;
        let Approval = Policy.Require(Binding)?;
        if Caller.Owner() != Binding.PrincipalId
            || !Granted(Caller, &Approval.Grants, SandboxAbility::Use)
            || !Caller.Allows(Resource::Workspaces, &Binding.Identity.FolderId)
        {
            return Err(Unconfirmed());
        }
        Ok(())
    }
    pub(crate) async fn CheckSandboxSnapshot(
        &self,
        Session: &str,
        Snapshot: &SessionSnapshot,
    ) -> Result<bool> {
        let Some(Binding) = self.SessionStore().SandboxSession(Session).await? else {
            return Ok(false);
        };
        let Folder = Snapshot.Folder.as_ref().ok_or_else(Unconfirmed)?;
        if Folder.Id != Binding.Identity.FolderId
            || Folder.DeviceId != Binding.Identity.DeviceId
            || Folders::FolderId(&Folder.DeviceId, &Folder.Path) != Folder.Id
            || !crate::DeviceGrants::DeviceGrants::Of(&Snapshot.Recipe).Sees(&Folder.DeviceId)
        {
            return Err(Unconfirmed());
        }
        self.Sandbox
            .as_ref()
            .ok_or_else(Unconfirmed)?
            .Require(&Binding)?;
        Ok(true)
    }

    /// A disconnected guest may still have a readable conversation. Only a
    /// new device operation needs a live manager and a dedicated call stream.
    pub(crate) async fn DispatchBinding(&self, Session: &str) -> Result<Option<SandboxBinding>> {
        let Binding = self.VerifiedGuest(Session).await?;
        if Binding.is_some()
            && self.SessionStore().Session(Session).await?.State != SessionState::Active
        {
            return Err(Unconfirmed());
        }
        Ok(Binding)
    }

    // While closing, cancellation may still reach the original live guest.
    pub(crate) async fn VerifiedGuest(&self, Session: &str) -> Result<Option<SandboxBinding>> {
        let Store = self.SessionStore();
        let Some(Binding) = Store.SandboxSession(Session).await? else {
            return Ok(None);
        };
        let Policy = self.Sandbox.as_ref().ok_or_else(Unconfirmed)?;
        let Approval = Policy.Require(&Binding)?;
        let Guest = &Binding.Identity;
        let End = Approval
            .Deadline
            .min(Instant::now() + Duration::from_millis(LimitSandboxManagerRequestMilliseconds));
        let Live = tokio::time::timeout_at(
            End,
            Policy
                .Policy
                .Manager
                .Inspect(&Guest.ManagerId, &Guest.InstanceId),
        )
        .await
        .map_err(|_| Unconfirmed())??;
        if !Live.ReadyForProbe
            || Live.SandboxId != Binding.Selection.Id
            || Live.Identity != *Guest
            || !Store
                .MatchesPairedGuest(Guest, &Binding.HostId, &Binding.PairingId)
                .await?
            || Store.SandboxSession(Session).await?.is_none()
            || Policy.Require(&Binding)? != Approval
        {
            return Err(Unconfirmed());
        }
        Ok(Some(Binding))
    }
}

impl ServerCore {
    async fn ReserveSandbox(
        &self,
        Caller: &Caller,
        Choice: SandboxSelection,
    ) -> Result<SandboxBinding> {
        Caller.RequireScope(&Scope::SessionsWrite)?;
        Caller.RequireScope(&Scope::SandboxesUse)?;
        ValidateDocument("SandboxSelection", &json!(&Choice))
            .map_err(|_| Fault::New("Sandbox.Invalid", "Invalid sandbox selection"))?;
        let End = Instant::now()
            + Duration::from_millis(
                Choice
                    .WaitMilliseconds
                    .min(LimitSandboxManagerRequestMilliseconds),
            );
        let Policy = &self
            .SandboxEnrollment
            .as_ref()
            .ok_or_else(Unconfirmed)?
            .Policy;
        let Approval = Policy.Confirmed(&Choice.Id).ok_or_else(Unconfirmed)?;
        if !Granted(Caller, &Approval.Grants, SandboxAbility::Use)
            || !Caller.Allows(Resource::Workspaces, &Approval.Target.FolderId)
        {
            return Err(Unconfirmed());
        }
        if Approval.Target.Generation != Choice.Generation {
            return Err(Fault::New(
                "Sandbox.StaleGeneration",
                "The selected generation changed",
            ));
        }
        match (&Choice.Mode, Choice.ExpiresAtUnixSeconds) {
            (SandboxMode::Resident, None) => {}
            (SandboxMode::Exclusive, Some(Until)) => {
                let Now = chrono::Utc::now().timestamp() as u64;
                if Until <= Now || Until - Now > LimitSandboxLeaseSeconds {
                    return Err(Fault::New(
                        "Sandbox.RequestExpired",
                        "Invalid lease deadline",
                    ));
                }
                while self
                    .Store
                    .SandboxLeaseForInstance(&Choice.Id)
                    .await?
                    .is_some()
                {
                    if Instant::now() >= End {
                        return Err(Fault::New(
                            "Sandbox.Capacity",
                            "The instance is already leased",
                        ));
                    }
                    tokio::time::sleep_until(End.min(Instant::now() + Duration::from_millis(100)))
                        .await;
                    if Policy.Confirmed(&Choice.Id).as_ref() != Some(&Approval)
                        || Approval.Deadline <= Instant::now()
                    {
                        return Err(Unconfirmed());
                    }
                }
            }
            _ => {
                return Err(Fault::New(
                    "Sandbox.Invalid",
                    "Only exclusive selections have a lease deadline",
                ));
            }
        }
        self.CheckSandboxUse(Caller, &Choice.Id).await?;
        if Policy.Confirmed(&Choice.Id).as_ref() != Some(&Approval)
            || Approval.Deadline <= Instant::now()
        {
            return Err(Unconfirmed());
        }
        Ok(SandboxBinding {
            Selection: Choice,
            Identity: Approval.Target,
            PrincipalId: Caller.Owner().to_owned(),
            IssuerKeyId: match Caller {
                Caller::Principal { KeyId, .. } => KeyId.clone(),
                Caller::LocalOwner => None,
            },
            HostId: self.HostId.clone(),
            PairingId: Approval.PairingId.ok_or_else(Unconfirmed)?,
        })
    }
    pub async fn CreateSandboxSession(
        &self,
        Caller: &Caller,
        mut Request: SessionCreate,
        Sandbox: SandboxSelection,
    ) -> Result<SessionView> {
        if Request.Worktree.is_some() || Request.Anonymous == Some(true) {
            return Err(Unconfirmed());
        }
        let Binding = self.ReserveSandbox(Caller, Sandbox).await?;
        // An empty workspace names the guest's own folder, which the caller
        // need not know.
        if Request.WorkspaceId.is_empty() {
            Request.WorkspaceId = Binding.Identity.FolderId.clone();
        }
        if Binding.Identity.FolderId != Request.WorkspaceId {
            return Err(Unconfirmed());
        }
        self.Sessions
            .CreateSession(self, Caller, Request, Some(&Binding))
            .await
    }
    pub async fn CreateSandboxBranch(
        &self,
        Caller: &Caller,
        Session: &str,
        Key: &str,
        Request: SessionBranchRequest,
        Sandbox: SandboxSelection,
    ) -> Result<SessionBranchReceipt> {
        Caller.RequireScope(&Scope::SessionsWrite)?;
        self.Identity.Reach(Caller, Session).await?;
        let Source = self
            .Identity
            .SessionBinding(Caller, Session)
            .await?
            .ok_or_else(Unconfirmed)?;
        if Source.Selection.Mode == SandboxMode::Exclusive
            && (Sandbox.Mode != SandboxMode::Exclusive || Sandbox.Id == Source.Selection.Id)
        {
            return Err(Unconfirmed());
        }
        let Target = Session::BranchId(Caller, Session, Key);
        if let Some(Receipt) = self
            .Store
            .ExistingBranch(&Target, Session, &Request)
            .await?
        {
            let Saved = self
                .Identity
                .SessionBinding(Caller, &Target)
                .await?
                .ok_or_else(Unconfirmed)?;
            if !Saved.SameSelection(&Sandbox) {
                return Err(Fault::New(
                    "Idempotency.Conflict",
                    "The branch selected a different sandbox",
                ));
            }
            return Ok(Receipt);
        }
        let Binding = self.ReserveSandbox(Caller, Sandbox).await?;
        self.Sessions
            .BranchWithBinding(Caller, Session, Key, Request, Some(&Binding))
            .await
    }
}
