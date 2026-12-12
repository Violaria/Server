//! Configuration grants observation only. No device or workspace grant is
//! derived from it, and an unlisted caller sees the same result as no pins.
use crate::*;
mod Lifecycle;
mod Operations;
use ArmillaryServerPorts::{
    Principals::Resource,
    Sandboxes::{Confirmation, Enrollment, Granted, Unconfirmed},
};
pub(crate) use Lifecycle::Watch;
pub(super) use Operations::Recover;
pub use Operations::{SandboxController, SandboxRecovery};
use std::collections::BTreeSet;
use tokio::time::Instant;

pub(super) fn ReadInventory<'de, D: serde::Deserializer<'de>>(
    Input: D,
) -> std::result::Result<Option<SandboxInventory>, D::Error> {
    use serde::Deserialize;
    let Raw = serde_json::Value::deserialize(Input)?;
    ValidateDocument("SandboxInventory", &Raw).map_err(serde::de::Error::custom)?;
    serde_json::from_value(Raw)
        .map(Some)
        .map_err(serde::de::Error::custom)
}

pub(super) fn ValidateInventory(Inventory: &SandboxInventory) -> Result<()> {
    ValidateDocument("SandboxInventory", &json!(Inventory))
        .map_err(|Why| Fault::New("Config.Host", Why))?;
    let mut Ids = BTreeSet::new();
    let mut Devices = BTreeSet::new();
    let mut Folders = BTreeSet::new();
    for Pin in &Inventory.Items {
        let mut Observers = BTreeSet::new();
        if !Ids.insert(&Pin.Id)
            || !Devices.insert(&Pin.DeviceId)
            || !Folders.insert(&Pin.FolderId)
            || Pin.Name.trim() != Pin.Name
            || Pin.Name.chars().any(char::is_control)
            || Pin.Grants.iter().any(|Grant| {
                Grant.Abilities != [SandboxAbility::Observe]
                    || Grant.PrincipalId == Pin.PrincipalId
                    || !Observers.insert(&Grant.PrincipalId)
            })
        {
            return Err(Fault::New(
                "Config.Host",
                "Sandbox observations need distinct identities and explicit observers",
            ));
        }
    }
    Ok(())
}

impl Host {
    pub async fn Sandboxes(&self, Caller: &Caller) -> Result<SandboxList> {
        Caller.RequireScope(&Scope::PrincipalsRead)?;
        let Pins: Vec<_> = self
            .Config
            .SandboxInventory
            .iter()
            .flat_map(|List| &List.Items)
            .filter(|Pin| Granted(Caller, &Pin.Grants, SandboxAbility::Observe))
            .collect();
        self.Store.ObserveSandboxes(&Pins).await
    }

    /// Preflight only. This result is not a capability and must never be
    /// cached as permission for a later mutation or Session dispatch.
    pub async fn CheckSandboxEnrollment(&self, Caller: &Caller, Id: &str) -> Result<()> {
        Caller.RequireScope(&Scope::SandboxesManage)?;
        self.CheckSandbox(Caller, Id, SandboxAbility::Manage).await
    }

    /// A successful probe does not bind a session or delegate a guest key.
    pub async fn CheckSandboxUse(&self, Caller: &Caller, Id: &str) -> Result<()> {
        Caller.RequireScope(&Scope::SandboxesUse)?;
        self.CheckSandbox(Caller, Id, SandboxAbility::Use).await
    }

    async fn CheckSandbox(&self, Caller: &Caller, Id: &str, Ability: SandboxAbility) -> Result<()> {
        let Enrollment = self.SandboxEnrollment.as_ref().ok_or_else(Unconfirmed)?;
        let Approval = Enrollment.Policy.Confirmed(Id).ok_or_else(Unconfirmed)?;
        let Target = &Approval.Target;
        let Using = Ability == SandboxAbility::Use;
        if Target.PrincipalId == Caller.Owner()
            || Approval.Operator == Target.PrincipalId
            || Approval.Operator.is_empty()
            || !Granted(Caller, &Approval.Grants, Ability)
            || ValidateDocument("SandboxIdentity", &json!(Target)).is_err()
        {
            return Err(Unconfirmed());
        }
        if Using {
            Caller.Require(Resource::Workspaces, &Target.FolderId, Unconfirmed)?;
            if Approval.PairingId.as_deref().is_none_or(str::is_empty) {
                return Err(Unconfirmed());
            }
        } else if Approval.Operator != Caller.Owner() {
            return Err(Unconfirmed());
        }
        let End = Approval
            .Deadline
            .min(Instant::now() + Duration::from_millis(LimitSandboxManagerRequestMilliseconds));
        if Instant::now() >= End {
            return Err(Expired());
        }
        tokio::time::timeout_at(End, async {
            if Using {
                self.RecheckUser(Caller).await?;
            }
            self.VerifyGuest(Enrollment, Id, &Approval, Using).await?;
            if Using {
                let Folder = self
                    .Store
                    .Folder(&Target.FolderId)
                    .await?
                    .ok_or_else(Unconfirmed)?;
                if Folder.DeviceId != Target.DeviceId
                    || Folders::FolderId(&Folder.DeviceId, &Folder.Path) != Target.FolderId
                {
                    return Err(Unconfirmed());
                }
                Current(Enrollment, Id, &Approval)?;
                let Probe = self
                    .Workspace
                    .Folders
                    .ProbeFolder(Target, Folder.Path.clone())
                    .await?;
                self.VerifyGuest(Enrollment, Id, &Approval, true).await?;
                if self.Store.Folder(&Target.FolderId).await?.as_ref() != Some(&Folder) {
                    return Err(Unconfirmed());
                }
                self.RecheckUser(Caller).await?;
                if !Probe.Current() {
                    return Err(Unconfirmed());
                }
            }
            Current(Enrollment, Id, &Approval)
        })
        .await
        .map_err(|_| Expired())?
    }

    async fn RecheckUser(&self, Caller: &Caller) -> Result<()> {
        match Caller {
            Caller::Principal {
                KeyId: Some(Key), ..
            } => {
                let (Live, _) = self.Identity.KeyCaller(Key).await?;
                if &Live != Caller
                    || self
                        .Store
                        .Key(Caller.Owner(), Key)
                        .await?
                        .DeviceId
                        .is_some()
                {
                    return Err(Unconfirmed());
                }
                Ok(())
            }
            Caller::LocalOwner => Ok(()),
            _ => Err(Unconfirmed()),
        }
    }

    async fn VerifyGuest(
        &self,
        Enrollment: &Enrollment,
        Id: &str,
        Approval: &Confirmation,
        Using: bool,
    ) -> Result<()> {
        let Target = &Approval.Target;
        let Inspected = Enrollment
            .Manager
            .Inspect(&Target.ManagerId, &Target.InstanceId)
            .await?;
        if Inspected.SandboxId != Id {
            return Err(Unconfirmed());
        }
        if Inspected.Identity.Generation != Target.Generation {
            return Err(Fault::New(
                "Sandbox.StaleGeneration",
                "The confirmed generation has ended",
            ));
        }
        if Inspected.Identity != *Target {
            return Err(Unconfirmed());
        }
        let Matches = if Using {
            let Pairing = Approval.PairingId.as_deref().ok_or_else(Unconfirmed)?;
            Inspected.ReadyForProbe
                && self.Store.SandboxCanProbe(Id, Target).await?
                && self
                    .Store
                    .MatchesPairedGuest(Target, &self.HostId, Pairing)
                    .await?
        } else {
            self.Store.MatchesSandboxGuest(Target).await?
        };
        Matches.then_some(()).ok_or_else(Unconfirmed)
    }
}

fn Expired() -> Fault {
    Fault::New(
        "Sandbox.ApprovalExpired",
        "The sandbox confirmation expired",
    )
}

fn Current(Enrollment: &Enrollment, Id: &str, Approval: &Confirmation) -> Result<()> {
    if Instant::now() >= Approval.Deadline
        || Enrollment.Policy.Confirmed(Id).as_ref() != Some(Approval)
    {
        return Err(Expired());
    }
    Ok(())
}

/// Reserve public identifiers only. The key itself is created at redemption.
pub fn ReserveGuest(
    ManagerId: String,
    InstanceId: String,
    Generation: u64,
    PrincipalId: String,
    TemplateDigest: String,
    Path: &str,
) -> Result<SandboxIdentity> {
    if !Path.starts_with('/') || Path.contains('\0') {
        return Err(Unconfirmed());
    }
    let DeviceId = Id();
    let Identity = SandboxIdentity {
        ManagerId,
        InstanceId,
        Generation,
        PrincipalId,
        TemplateDigest,
        FolderId: Folders::FolderId(&DeviceId, Path),
        KeyId: ArmillaryServerPorts::Principals::ReserveKeyId()?,
        DeviceId,
    };
    ValidateDocument("SandboxIdentity", &json!(Identity)).map_err(|_| Unconfirmed())?;
    Ok(Identity)
}
