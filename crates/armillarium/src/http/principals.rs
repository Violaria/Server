//! Principals and their keys. Ending a key or changing a principal tells open
//! event streams to check again.
use super::*;
use armillaryHost::Caller;

fn page(query: &BTreeMap<String, String>) -> Option<&str> {
    query.get("after").map(String::as_str)
}
impl Service {
    /// Open event streams check their caller again.
    pub(crate) fn announceRevocation(&self) {
        self.revocations
            .send_modify(|version| *version = version.wrapping_add(1));
    }
    /// A watch that changes when callers may have lost their standing.
    pub(crate) fn revocationWatch(&self) -> tokio::sync::watch::Receiver<u64> {
        self.revocations.subscribe()
    }
}
/// Whether the credential of an identity still authenticates, checked again
/// after a revocation announcement.
pub(crate) async fn stillAuthenticated(service: &Service, identity: &AuthIdentity) -> Result<()> {
    let keyId = match &identity.credential {
        AuthCredential::Key(key) => &key.keyId,
        AuthCredential::Browser(browser) => &browser.keyId,
        AuthCredential::LocalOwner(_) => return Ok(()),
    };
    let (_, current) = service.keyCaller(keyId).await?;
    if current.access != identity.access {
        return Err(Fault::new(
            "auth.scopeMissing",
            "The caller's access changed",
        ));
    }
    Ok(())
}
pub(crate) async fn listPrincipals(
    State(service): State<Arc<Service>>,
    Query(query): Query<BTreeMap<String, String>>,
) -> Api<PrincipalList> {
    Ok(Json(
        service.principals(page(&query), LIMIT_LIST_PAGE).await?,
    ))
}
pub(crate) async fn createPrincipal(
    Extension(caller): Extension<Caller>,
    State(service): State<Arc<Service>>,
    body: Body,
) -> Api<PrincipalView> {
    Ok(Json(
        service
            .createPrincipal(&caller, parse(body, "PrincipalCreate")?)
            .await?,
    ))
}
pub(crate) async fn getPrincipal(
    State(service): State<Arc<Service>>,
    RoutePath(principal): RoutePath<String>,
) -> Api<PrincipalView> {
    Ok(Json(service.principal(&principal).await?))
}
pub(crate) async fn setPrincipalAccess(
    Extension(caller): Extension<Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(principal): RoutePath<String>,
    body: Body,
) -> Api<PrincipalView> {
    let view = service
        .setPrincipalAccess(&caller, &principal, parse(body, "PrincipalAccess")?)
        .await?;
    service.announceRevocation();
    Ok(Json(view))
}
pub(crate) async fn disablePrincipal(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(principal): RoutePath<String>,
) -> Api<PrincipalView> {
    let view = service
        .setPrincipalStatus(&caller, &principal, PrincipalStatus::Disabled)
        .await?;
    service.announceRevocation();
    Ok(Json(view))
}
pub(crate) async fn enablePrincipal(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(principal): RoutePath<String>,
) -> Api<PrincipalView> {
    Ok(Json(
        service
            .setPrincipalStatus(&caller, &principal, PrincipalStatus::Active)
            .await?,
    ))
}
pub(crate) async fn listKeys(
    State(service): State<Arc<Service>>,
    RoutePath(principal): RoutePath<String>,
    Query(query): Query<BTreeMap<String, String>>,
) -> Api<KeyList> {
    Ok(Json(
        service
            .keys(&principal, page(&query), LIMIT_LIST_PAGE)
            .await?,
    ))
}
pub(crate) async fn createKey(
    Extension(caller): Extension<Caller>,
    State(service): State<Arc<Service>>,
    RoutePath(principal): RoutePath<String>,
    body: Body,
) -> Api<KeyIssued> {
    Ok(Json(
        service
            .createKey(&caller, &principal, parse(body, "KeyCreate")?)
            .await?,
    ))
}
pub(crate) async fn getKey(
    State(service): State<Arc<Service>>,
    RoutePath((principal, key)): RoutePath<(String, String)>,
) -> Api<KeyView> {
    Ok(Json(service.key(&principal, &key).await?))
}
pub(crate) async fn revokeKey(
    Extension(caller): Extension<armillaryHost::Caller>,
    State(service): State<Arc<Service>>,
    RoutePath((principal, key)): RoutePath<(String, String)>,
) -> Api<KeyView> {
    let view = service.revokeKey(&caller, &principal, &key).await?;
    service.announceRevocation();
    Ok(Json(view))
}
