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
        Id: String,
        KeyId: Option<String>,
        Access: PrincipalAccess,
    },
}

/// The grant of one resource category.
pub fn Grant(Grants: &ResourceGrants, Resource: Resource) -> &ResourceGrant {
    match Resource {
        Resource::Models => &Grants.Models,
        Resource::Recipes => &Grants.Recipes,
        Resource::Workspaces => &Grants.Workspaces,
    }
}

/// Whether a grant covers `id`.
pub fn Grants(Grant: &ResourceGrant, Id: &str) -> bool {
    match Grant {
        ResourceGrant::All(_) => true,
        ResourceGrant::Ids(List) => List.Ids.iter().any(|Item| Item == Id),
    }
}

fn IntersectGrant(Left: &ResourceGrant, Right: &ResourceGrant) -> ResourceGrant {
    match (Left, Right) {
        (ResourceGrant::All(_), Other) | (Other, ResourceGrant::All(_)) => Other.clone(),
        (ResourceGrant::Ids(Left), ResourceGrant::Ids(Right)) => {
            ResourceGrant::Ids(ResourceGrantList {
                Kind: "Ids".into(),
                Ids: Left
                    .Ids
                    .iter()
                    .filter(|Id| Right.Ids.contains(Id))
                    .cloned()
                    .collect(),
            })
        }
    }
}

fn GrantWithin(Inner: &ResourceGrant, Outer: &ResourceGrant) -> bool {
    match (Inner, Outer) {
        (_, ResourceGrant::All(_)) => true,
        (ResourceGrant::All(_), ResourceGrant::Ids(_)) => false,
        (ResourceGrant::Ids(Inner), ResourceGrant::Ids(Outer)) => {
            Inner.Ids.iter().all(|Id| Outer.Ids.contains(Id))
        }
    }
}

/// The access both sides allow.
pub fn Intersect(Left: &PrincipalAccess, Right: &PrincipalAccess) -> PrincipalAccess {
    PrincipalAccess {
        Scopes: Left
            .Scopes
            .iter()
            .filter(|Scope| Right.Scopes.contains(Scope))
            .cloned()
            .collect(),
        Grants: ResourceGrants {
            Models: IntersectGrant(&Left.Grants.Models, &Right.Grants.Models),
            Recipes: IntersectGrant(&Left.Grants.Recipes, &Right.Grants.Recipes),
            Workspaces: IntersectGrant(&Left.Grants.Workspaces, &Right.Grants.Workspaces),
        },
    }
}

/// Whether `inner` asks for nothing beyond `outer`.
pub fn Within(Inner: &PrincipalAccess, Outer: &PrincipalAccess) -> bool {
    Inner
        .Scopes
        .iter()
        .all(|Scope| Outer.Scopes.contains(Scope))
        && [Resource::Models, Resource::Recipes, Resource::Workspaces]
            .into_iter()
            .all(|Resource| {
                GrantWithin(
                    Grant(&Inner.Grants, Resource),
                    Grant(&Outer.Grants, Resource),
                )
            })
}

/// The owner name the embedded Host's owner records its work under. No
/// principal can take it.
pub const LocalOwner: &str = "LocalOwner";

/// The workspace ID of a folder starts with this.
pub const FolderPrefix: &str = "folder-";
/// Whether a workspace is a folder of a computer. Memory that a Recipe binds
/// is open to a folder; the Host checks that its principal may reach it.
pub fn IsFolder(Workspace: &str) -> bool {
    Workspace
        .strip_prefix(FolderPrefix)
        .is_some_and(|Rest| Rest.len() == 32 && Rest.bytes().all(|Byte| Byte.is_ascii_hexdigit()))
}

impl Caller {
    pub fn Actor(&self) -> ArmillaryProtocol::ExecutionActor {
        use ArmillaryProtocol::{ExecutionActor, LocalOwnerActor, OperatorActor};
        match self {
            Self::LocalOwner => ExecutionActor::LocalOwner(LocalOwnerActor {
                Kind: "LocalOwner".into(),
            }),
            Self::Principal { Id, KeyId, .. } => ExecutionActor::Operator(OperatorActor {
                Kind: "Operator".into(),
                PrincipalId: Id.clone(),
                KeyId: KeyId.clone(),
            }),
        }
    }

    pub fn Access(&self) -> Option<&PrincipalAccess> {
        match self {
            Self::LocalOwner => None,
            Self::Principal { Access, .. } => Some(Access),
        }
    }

    /// The name the caller's work is recorded under.
    pub fn Owner(&self) -> &str {
        match self {
            Caller::LocalOwner => LocalOwner,
            Caller::Principal { Id, .. } => Id,
        }
    }
    /// Whether the caller holds a scope.
    pub fn HasScope(&self, Scope: &ArmillaryProtocol::Scope) -> bool {
        match self {
            Caller::LocalOwner => true,
            Caller::Principal { Access, .. } => Access.Scopes.contains(Scope),
        }
    }
    pub fn PrincipalId(&self) -> Option<&str> {
        match self {
            Caller::LocalOwner => None,
            Caller::Principal { Id, .. } => Some(Id),
        }
    }
    pub fn RequireScope(&self, Scope: &ArmillaryProtocol::Scope) -> Result<()> {
        if self.HasScope(Scope) {
            Ok(())
        } else {
            Err(
                Fault::New("Auth.ScopeMissing", "The caller lacks the required scope")
                    .Param("Scope", serde_json::json!(Scope)),
            )
        }
    }
    /// Whether the caller may use resource `id` of a category.
    pub fn Allows(&self, Resource: Resource, Id: &str) -> bool {
        match self {
            Caller::LocalOwner => true,
            Caller::Principal { Access, .. } => Grants(Grant(&Access.Grants, Resource), Id),
        }
    }
    /// Admits a resource the caller may use; any other reads as absent.
    pub fn Require(
        &self,
        Resource: Resource,
        Id: &str,
        Absent: impl FnOnce() -> Fault,
    ) -> Result<()> {
        if self.Allows(Resource, Id) {
            Ok(())
        } else {
            Err(Absent())
        }
    }
    /// Admits access the caller may hand to another principal or key.
    pub fn Delegate(&self, Access: &PrincipalAccess) -> Result<()> {
        match self {
            Caller::LocalOwner => Ok(()),
            Caller::Principal { Access: Own, .. } if Within(Access, Own) => Ok(()),
            Caller::Principal { .. } => Err(Fault::New(
                "Auth.DelegationExceeded",
                "Issued access exceeds the issuer's own access",
            )),
        }
    }
}
