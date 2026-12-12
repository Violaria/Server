//! Principals and their keys. Ending a key or changing a principal tells open
//! event streams to check again.
use super::*;
use ArmillaryServerCore::Caller;

fn Page(Filter: &BTreeMap<String, String>) -> Option<&str> {
    Filter.get("After").map(String::as_str)
}
impl Service {
    /// Open event streams check their caller again.
    pub(crate) fn AnnounceRevocation(&self) {
        self.Revocations
            .send_modify(|Version| *Version = Version.wrapping_add(1));
    }
    /// A watch that changes when callers may have lost their standing.
    pub(crate) fn RevocationWatch(&self) -> tokio::sync::watch::Receiver<u64> {
        self.Revocations.subscribe()
    }
}
/// Whether the credential of an identity still authenticates, checked again
/// after a revocation announcement.
pub(crate) async fn StillAuthenticated(Service: &Service, Identity: &AuthIdentity) -> Result<()> {
    let KeyId = match &Identity.Credential {
        AuthCredential::Key(Key) => &Key.KeyId,
        AuthCredential::Browser(Browser) => &Browser.KeyId,
        AuthCredential::LocalOwner(_) => return Ok(()),
    };
    let (_, Current) = Service.Identity.KeyCaller(KeyId).await?;
    if Current.Access != Identity.Access {
        return Err(Fault::New(
            "Auth.ScopeMissing",
            "The caller's access changed",
        ));
    }
    Ok(())
}
pub(crate) async fn ListPrincipals(
    State(Service): State<Arc<Service>>,
    Query(Filter): Query<BTreeMap<String, String>>,
) -> Api<PrincipalList> {
    Ok(Json(
        Service
            .Identity
            .Principals(Page(&Filter), LimitListPage)
            .await?,
    ))
}
pub(crate) async fn CreatePrincipal(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    Body: Body,
) -> Api<PrincipalView> {
    Ok(Json(
        Service
            .Identity
            .CreatePrincipal(&Caller, Parse(Body, "PrincipalCreate")?)
            .await?,
    ))
}
pub(crate) async fn GetPrincipal(
    State(Service): State<Arc<Service>>,
    RoutePath(Principal): RoutePath<String>,
) -> Api<PrincipalView> {
    Ok(Json(Service.Identity.Principal(&Principal).await?))
}
pub(crate) async fn SetPrincipalAccess(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Principal): RoutePath<String>,
    Body: Body,
) -> Api<PrincipalView> {
    let View = Service
        .Identity
        .SetPrincipalAccess(&Caller, &Principal, Parse(Body, "PrincipalAccess")?)
        .await?;
    Service.AnnounceRevocation();
    Ok(Json(View))
}
pub(crate) async fn DisablePrincipal(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Principal): RoutePath<String>,
) -> Api<PrincipalView> {
    let View = Service
        .Identity
        .SetPrincipalStatus(&Caller, &Principal, PrincipalStatus::Disabled)
        .await?;
    Service.AnnounceRevocation();
    Ok(Json(View))
}
pub(crate) async fn EnablePrincipal(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Principal): RoutePath<String>,
) -> Api<PrincipalView> {
    Ok(Json(
        Service
            .Identity
            .SetPrincipalStatus(&Caller, &Principal, PrincipalStatus::Active)
            .await?,
    ))
}
pub(crate) async fn ListKeys(
    State(Service): State<Arc<Service>>,
    RoutePath(Principal): RoutePath<String>,
    Query(Filter): Query<BTreeMap<String, String>>,
) -> Api<KeyList> {
    Ok(Json(
        Service
            .Identity
            .Keys(&Principal, Page(&Filter), LimitListPage)
            .await?,
    ))
}
pub(crate) async fn CreateKey(
    Extension(Caller): Extension<Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath(Principal): RoutePath<String>,
    Body: Body,
) -> Api<KeyIssued> {
    Ok(Json(
        Service
            .Identity
            .CreateKey(&Caller, &Principal, Parse(Body, "KeyCreate")?)
            .await?,
    ))
}
pub(crate) async fn GetKey(
    State(Service): State<Arc<Service>>,
    RoutePath((Principal, Key)): RoutePath<(String, String)>,
) -> Api<KeyView> {
    Ok(Json(Service.Identity.Key(&Principal, &Key).await?))
}
pub(crate) async fn RevokeKey(
    Extension(Caller): Extension<ArmillaryServerCore::Caller>,
    State(Service): State<Arc<Service>>,
    RoutePath((Principal, Key)): RoutePath<(String, String)>,
) -> Api<KeyView> {
    let View = Service
        .Identity
        .RevokeKey(&Caller, &Principal, &Key)
        .await?;
    Service.AnnounceRevocation();
    Ok(Json(View))
}
