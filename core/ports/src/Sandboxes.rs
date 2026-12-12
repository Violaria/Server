//! Trust originates at Host assembly. Neither the guest nor a request body
//! supplies the manager, the operator's confirmation or the grants.
use crate::{Fault, Principals::Caller, Result};
use ArmillaryProtocol::{SandboxAbility, SandboxGrant, Scope};
use async_trait::async_trait;
use std::sync::Arc;
use tokio::time::Instant;

pub use ArmillaryProtocol::SandboxIdentity as Identity;

/// The management transport is not a Device call. Only approved intents
/// can be sent to a manager, and their receipts survive disconnection.
#[async_trait]
pub trait Control: Inventory {
    async fn List(&self) -> Result<Vec<Identity>>;
    async fn Dispatch(
        &self,
        Intent: &ArmillaryProtocol::SandboxIntent,
    ) -> Result<ArmillaryProtocol::SandboxReceipt>;
    async fn Receipt(&self, OperationId: &str) -> Result<ArmillaryProtocol::SandboxReceipt>;
}

/// This record is read from the operator's trusted policy, independently
/// of the manager's live inventory. The deadline also bounds lookup time.
#[derive(Clone, PartialEq)]
pub struct Confirmation {
    /// Public pairing reference. Required for use, optional for an identity-only check.
    pub PairingId: Option<String>,
    pub Target: Identity,
    pub Operator: String,
    pub Deadline: Instant,
    pub Grants: Vec<SandboxGrant>,
}

pub struct Enrollment {
    pub Policy: Arc<dyn Policy>,
    pub Manager: Arc<dyn Inventory>,
}

/// Local approvals. A manager's reply cannot grant its own admission.
#[derive(Clone, PartialEq)]
pub struct Management {
    pub Mode: ArmillaryProtocol::SandboxMode,
    pub Retirement: Option<ArmillaryProtocol::SandboxRetirement>,
    /// Pre-authorized retention on lease expiry. No plan means stop and retain.
    pub Reclaim: bool,
}
pub trait Policy: Send + Sync {
    fn Management(&self, _Id: &str) -> Option<Management> {
        None
    }

    fn Confirmed(&self, SandboxId: &str) -> Option<Confirmation>;
}

#[async_trait]
pub trait Inventory: Send + Sync {
    async fn Inspect(
        &self,
        ManagerId: &str,
        InstanceId: &str,
    ) -> Result<ArmillaryProtocol::SandboxInspected>;
}

pub fn Granted(Caller: &Caller, Grants: &[SandboxGrant], Ability: SandboxAbility) -> bool {
    let Scope = match Ability {
        SandboxAbility::Observe => Scope::PrincipalsRead,
        SandboxAbility::Manage => Scope::SandboxesManage,
        SandboxAbility::Use => Scope::SandboxesUse,
    };
    Caller.HasScope(&Scope)
        && Grants
            .iter()
            .any(|Grant| Grant.PrincipalId == Caller.Owner() && Grant.Abilities.contains(&Ability))
}

pub fn Unconfirmed() -> Fault {
    Fault::New("Sandbox.NotFound", "No matching sandbox confirmation")
}

/// Both ends derive the same local names without accepting any path from a guest.
#[cfg(target_os = "linux")]
pub mod DevicePorts {
    use super::*;
    use ArmillaryProtocol::{SandboxAssignment, SandboxIntent};
    use std::{
        os::unix::fs::MetadataExt,
        path::{Path, PathBuf},
    };

    pub const Names: [&str; 3] = ["pair", "requests", "calls"];

    pub fn Private(Path: &Path) -> Result<()> {
        let Meta = Path.symlink_metadata().map_err(|_| Unconfirmed())?;
        if !Path.is_absolute()
            || Path.canonicalize().map_err(|_| Unconfirmed())? != Path
            || !Meta.is_dir()
            || Meta.mode() & 0o777 != 0o700
            || Meta.uid()
                != std::fs::metadata("/proc/self")
                    .map_err(|_| Unconfirmed())?
                    .uid()
        {
            return Err(Unconfirmed());
        }
        Ok(())
    }

    pub fn Directory(
        Root: &Path,
        Target: &SandboxAssignment,
        Intent: &SandboxIntent,
    ) -> Result<PathBuf> {
        Private(Root)?;
        Ok(Root.join(Boot::Approved(Target, Intent)?.Binding))
    }
}

/// A local capability assembled from the exact intent approved for this
/// assignment. It is never deserialized from a device request.
#[derive(Clone)]
pub struct Boot {
    Target: Identity,
    Binding: String,
}

impl Boot {
    pub fn Approved(
        Target: &ArmillaryProtocol::SandboxAssignment,
        Intent: &ArmillaryProtocol::SandboxIntent,
    ) -> Result<Self> {
        use ArmillaryProtocol::{SandboxAction, SandboxOperationState, ValidateDocument};
        let Op = &Intent.Operation;
        let Parameters = serde_json::to_vec(&(Target, &Op.Action)).map_err(|_| Unconfirmed())?;
        if Op.Action != SandboxAction::Start
            || Op.State != SandboxOperationState::Approved
            || Op.SandboxId != Target.SandboxId
            || Op.ExpectedGeneration != Target.Identity.Generation
            || Intent.InstanceId != Target.Identity.InstanceId
            || Op.ParametersDigest != crate::Digest(&Parameters)
            || Target.Template.NetworkProfile != "Isolated"
            || ValidateDocument("SandboxAssignment", &serde_json::json!(Target)).is_err()
            || ValidateDocument("SandboxIntent", &serde_json::json!(Intent)).is_err()
        {
            return Err(Unconfirmed());
        }
        let Bytes = serde_json::to_vec(Intent).map_err(|_| Unconfirmed())?;
        Ok(Self {
            Target: Target.Identity.clone(),
            Binding: crate::Digest(&Bytes),
        })
    }
    pub fn Identity(&self) -> &Identity {
        &self.Target
    }
    pub fn Verifier(&self, Digest: &str) -> String {
        crate::Digest(format!("armillary-sandbox-boot-v1\0{}\0{Digest}", self.Binding).as_bytes())
    }
}

/// The old identity and every irreversible choice are part of the approval.
pub fn ActionDigest(
    Entry: &ArmillaryProtocol::SandboxAssignment,
    Action: &ArmillaryProtocol::SandboxAction,
    Retirement: Option<&ArmillaryProtocol::SandboxRetirement>,
) -> Result<String> {
    use ArmillaryProtocol::{SandboxAction as A, ValidateDocument};
    let Bytes = match (Action, Retirement) {
        (A::Destroy | A::Reset, Some(Plan)) => {
            ValidateDocument("SandboxRetirement", &serde_json::json!(Plan))
                .map_err(|_| Unconfirmed())?;
            if Plan.Discard == Plan.Saved.is_some()
                || Plan.Replacement.is_some() != (*Action == A::Reset)
            {
                return Err(Unconfirmed());
            }
            if let Some(Next) = &Plan.Replacement {
                let Old = &Entry.Identity;
                if Next.Generation != Old.Generation.checked_add(1).ok_or_else(Unconfirmed)?
                    || Next.ManagerId != Old.ManagerId
                    || Next.InstanceId != Old.InstanceId
                    || Next.PrincipalId != Old.PrincipalId
                    || Next.TemplateDigest != Old.TemplateDigest
                    || Next.DeviceId == Old.DeviceId
                    || Next.KeyId == Old.KeyId
                    || Next.FolderId == Old.FolderId
                {
                    return Err(Unconfirmed());
                }
            }
            serde_json::to_vec(&(Entry, Action, Plan))
        }
        (A::Create | A::Start | A::Stop, None) => serde_json::to_vec(&(Entry, Action)),
        _ => return Err(Unconfirmed()),
    }
    .map_err(|_| Unconfirmed())?;
    Ok(crate::Digest(&Bytes))
}
