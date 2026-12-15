//! Intersection and containment of grants shared across execution nodes.
use ArmillaryProtocol::{PrincipalAccess, ResourceGrant, ResourceGrantList, ResourceGrants};

/// The resource categories a grant lists.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Resource {
    /// Routes, as client-callable models.
    Models,
    /// Agent Recipes.
    Recipes,
    Workspaces,
    Phones,
}

static Empty: std::sync::LazyLock<ResourceGrant> = std::sync::LazyLock::new(|| {
    ResourceGrant::Ids(ResourceGrantList {
        Kind: "Ids".into(),
        Ids: vec![],
    })
});

/// The grant of one resource category.
pub fn Grant(Grants: &ResourceGrants, Resource: Resource) -> &ResourceGrant {
    match Resource {
        Resource::Models => &Grants.Models,
        Resource::Recipes => &Grants.Recipes,
        Resource::Workspaces => &Grants.Workspaces,
        Resource::Phones => match Grants.Phones.as_ref() {
            Some(Explicit) => Explicit,
            // An omitted grant list confers no access.
            None => &Empty,
        },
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
        // Rate is enforced for the accounting principal, independently of key grants.
        Rate: Left.Rate.clone().or_else(|| Right.Rate.clone()),
        Scopes: Left
            .Scopes
            .iter()
            .filter(|Scope| Right.Scopes.contains(Scope))
            .cloned()
            .collect(),
        Grants: ResourceGrants {
            Phones: Left
                .Grants
                .Phones
                .as_ref()
                .zip(Right.Grants.Phones.as_ref())
                .map(|(A, B)| IntersectGrant(A, B)),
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
        && [
            Resource::Models,
            Resource::Recipes,
            Resource::Workspaces,
            Resource::Phones,
        ]
        .into_iter()
        .all(|Resource| {
            GrantWithin(
                Grant(&Inner.Grants, Resource),
                Grant(&Outer.Grants, Resource),
            )
        })
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn OldGrantCannotDelegateOrInheritPhones() {
        let Old: PrincipalAccess = serde_json::from_str(r#"{"Scopes":[],"Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"All"},"Workspaces":{"Kind":"All"}}}"#).unwrap();
        let mut New = Old.clone();
        New.Grants.Phones = Some(New.Grants.Models.clone());
        assert!(!Within(&New, &Old));
        assert!(Within(&Old, &New));
        for Both in [Intersect(&New, &Old), Intersect(&Old, &New)] {
            assert!(!Grants(Grant(&Both.Grants, Resource::Phones), "phone"));
        }
    }
}
