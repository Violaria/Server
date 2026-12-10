//! Who calls the Runtime and what they may reach. A caller is the local owner
//! of an embedded Host, or a principal acting through a key or a browser
//! session with the intersection of their access.
use crate::{Fault, Result};
use ArmillaryProtocol::{PrincipalAccess, ResourceGrant, ResourceGrantList, ResourceGrants};

/// The resource categories a grant lists.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Resource {
    /// Routes, as client-callable models.
    Models,
    /// Agent Recipes.
    Recipes,
    Workspaces,
}

/// The authority a request runs with.
#[derive(Clone, Debug, PartialEq)]
pub enum Caller {
    /// The embedded Host's owner; HTTP requests cannot claim it.
    LocalOwner,
    Principal {
        id: String,
        keyId: Option<String>,
        access: PrincipalAccess,
    },
}

/// The grant of one resource category.
pub fn grant(grants: &ResourceGrants, resource: Resource) -> &ResourceGrant {
    match resource {
        Resource::Models => &grants.models,
        Resource::Recipes => &grants.recipes,
        Resource::Workspaces => &grants.workspaces,
    }
}

/// Whether a grant covers `id`.
pub fn grants(grant: &ResourceGrant, id: &str) -> bool {
    match grant {
        ResourceGrant::All(_) => true,
        ResourceGrant::Ids(list) => list.ids.iter().any(|item| item == id),
    }
}

fn intersectGrant(left: &ResourceGrant, right: &ResourceGrant) -> ResourceGrant {
    match (left, right) {
        (ResourceGrant::All(_), other) | (other, ResourceGrant::All(_)) => other.clone(),
        (ResourceGrant::Ids(left), ResourceGrant::Ids(right)) => {
            ResourceGrant::Ids(ResourceGrantList {
                kind: "ids".into(),
                ids: left
                    .ids
                    .iter()
                    .filter(|id| right.ids.contains(id))
                    .cloned()
                    .collect(),
            })
        }
    }
}

fn grantWithin(inner: &ResourceGrant, outer: &ResourceGrant) -> bool {
    match (inner, outer) {
        (_, ResourceGrant::All(_)) => true,
        (ResourceGrant::All(_), ResourceGrant::Ids(_)) => false,
        (ResourceGrant::Ids(inner), ResourceGrant::Ids(outer)) => {
            inner.ids.iter().all(|id| outer.ids.contains(id))
        }
    }
}

/// The access both sides allow.
pub fn intersect(left: &PrincipalAccess, right: &PrincipalAccess) -> PrincipalAccess {
    PrincipalAccess {
        scopes: left
            .scopes
            .iter()
            .filter(|scope| right.scopes.contains(scope))
            .cloned()
            .collect(),
        grants: ResourceGrants {
            models: intersectGrant(&left.grants.models, &right.grants.models),
            recipes: intersectGrant(&left.grants.recipes, &right.grants.recipes),
            workspaces: intersectGrant(&left.grants.workspaces, &right.grants.workspaces),
        },
    }
}

/// Whether `inner` asks for nothing beyond `outer`.
pub fn within(inner: &PrincipalAccess, outer: &PrincipalAccess) -> bool {
    inner
        .scopes
        .iter()
        .all(|scope| outer.scopes.contains(scope))
        && [Resource::Models, Resource::Recipes, Resource::Workspaces]
            .into_iter()
            .all(|resource| {
                grantWithin(
                    grant(&inner.grants, resource),
                    grant(&outer.grants, resource),
                )
            })
}

/// The owner name the embedded Host's owner records its work under. No
/// principal can take it.
pub const LOCAL_OWNER: &str = "localOwner";

/// The workspace ID of a folder starts with this.
pub const FOLDER: &str = "folder-";
/// Whether a workspace is a folder of a computer. Memory that a Recipe binds
/// is open to a folder; the Host checks that its principal may reach it.
pub fn isFolder(workspace: &str) -> bool {
    workspace
        .strip_prefix(FOLDER)
        .is_some_and(|rest| rest.len() == 32 && rest.bytes().all(|byte| byte.is_ascii_hexdigit()))
}

impl Caller {
    pub fn actor(&self) -> ArmillaryProtocol::ExecutionActor {
        use ArmillaryProtocol::{ExecutionActor, LocalOwnerActor, OperatorActor};
        match self {
            Self::LocalOwner => ExecutionActor::LocalOwner(LocalOwnerActor {
                kind: "localOwner".into(),
            }),
            Self::Principal { id, keyId, .. } => ExecutionActor::Operator(OperatorActor {
                kind: "operator".into(),
                principalId: id.clone(),
                keyId: keyId.clone(),
            }),
        }
    }

    pub fn access(&self) -> Option<&PrincipalAccess> {
        match self {
            Self::LocalOwner => None,
            Self::Principal { access, .. } => Some(access),
        }
    }

    /// The name the caller's work is recorded under.
    pub fn owner(&self) -> &str {
        match self {
            Caller::LocalOwner => LOCAL_OWNER,
            Caller::Principal { id, .. } => id,
        }
    }
    /// Whether the caller holds a scope.
    pub fn hasScope(&self, scope: &ArmillaryProtocol::Scope) -> bool {
        match self {
            Caller::LocalOwner => true,
            Caller::Principal { access, .. } => access.scopes.contains(scope),
        }
    }
    pub fn principalId(&self) -> Option<&str> {
        match self {
            Caller::LocalOwner => None,
            Caller::Principal { id, .. } => Some(id),
        }
    }
    pub fn requireScope(&self, scope: &ArmillaryProtocol::Scope) -> Result<()> {
        if self.hasScope(scope) {
            Ok(())
        } else {
            Err(
                Fault::new("auth.scopeMissing", "The caller lacks the required scope")
                    .param("scope", serde_json::json!(scope)),
            )
        }
    }
    /// Whether the caller may use resource `id` of a category.
    pub fn allows(&self, resource: Resource, id: &str) -> bool {
        match self {
            Caller::LocalOwner => true,
            Caller::Principal { access, .. } => grants(grant(&access.grants, resource), id),
        }
    }
    /// Admits a resource the caller may use; any other reads as absent.
    pub fn require(
        &self,
        resource: Resource,
        id: &str,
        absent: impl FnOnce() -> Fault,
    ) -> Result<()> {
        if self.allows(resource, id) {
            Ok(())
        } else {
            Err(absent())
        }
    }
    /// Admits access the caller may hand to another principal or key.
    pub fn delegate(&self, access: &PrincipalAccess) -> Result<()> {
        match self {
            Caller::LocalOwner => Ok(()),
            Caller::Principal { access: own, .. } if within(access, own) => Ok(()),
            Caller::Principal { .. } => Err(Fault::new(
                "auth.delegationExceeded",
                "Issued access exceeds the issuer's own access",
            )),
        }
    }
}
