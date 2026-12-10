use super::*;
use ArmillaryHost::Caller;

/// How the current request proved itself; set by `authenticate`.
#[derive(Clone)]
pub(crate) enum Identity {
    /// A key in the Authorization header.
    Key,
    /// A browser session opened with a key or a password.
    Browser(String),
}
fn refuse(code: &str, message: &str) -> Response {
    ApiError(Fault::new(code, message)).into_response()
}
pub(crate) fn headerText(request: &Request, name: impl header::AsHeaderName) -> Option<&str> {
    request
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
}
pub(crate) fn originAllowed(service: &Service, origin: &str) -> bool {
    origin == format!("http://{}", service.config.bind)
        || service
            .config
            .allowedOrigins
            .iter()
            .any(|allowed| allowed == origin)
}
fn sessionCookieValue(request: &Request) -> Option<&str> {
    headerText(request, header::COOKIE).and_then(|cookies| {
        cookies.split(';').find_map(|cookie| {
            cookie
                .trim()
                .strip_prefix(BROWSER_SESSION_COOKIE)?
                .strip_prefix('=')
        })
    })
}
/// A UTC timestamp of seconds since the epoch, as `YYYY-MM-DDTHH:MM:SSZ`.
fn utc(seconds: u64) -> String {
    let days = (seconds / 86_400) as i64;
    let rest = seconds % 86_400;
    // Days to civil date (proleptic Gregorian), after Howard Hinnant.
    let shifted = days + 719_468;
    let era = shifted.div_euclid(146_097);
    let dayOfEra = shifted.rem_euclid(146_097);
    let yearOfEra = (dayOfEra - dayOfEra / 1460 + dayOfEra / 36_524 - dayOfEra / 146_096) / 365;
    let dayOfYear = dayOfEra - (365 * yearOfEra + yearOfEra / 4 - yearOfEra / 100);
    let monthIndex = (5 * dayOfYear + 2) / 153;
    let day = dayOfYear - (153 * monthIndex + 2) / 5 + 1;
    let month = if monthIndex < 10 {
        monthIndex + 3
    } else {
        monthIndex - 9
    };
    let year = yearOfEra + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        rest / 3600,
        rest / 60 % 60,
        rest % 60
    )
}
/// The caller a request carries: a key as a bearer, or the cookie of a
/// browser session whose key is still valid when no bearer is sent.
async fn identify(
    service: &Service,
    bearer: Option<String>,
    session: Option<String>,
) -> Result<(Identity, Caller, AuthIdentity)> {
    if let Some(bearer) = bearer {
        let (caller, identity) = service.authenticate(&bearer).await?;
        return Ok((Identity::Key, caller, identity));
    }
    let required = || Fault::new("auth.required", "A key or browser session is required");
    let session = session.ok_or_else(required)?;
    let (keyId, expiresAt) = service.browserSessions.key(&session).ok_or_else(required)?;
    let (caller, mut identity) = service.keyCaller(&keyId).await?;
    identity.credential = AuthCredential::Browser(AuthBrowserCredential {
        kind: "browser".into(),
        keyId,
        expiresAt: utc(expiresAt),
    });
    Ok((Identity::Browser(session), caller, identity))
}
fn unsupportedVersion() -> Response {
    ApiError(
        Fault::new(
            "protocol.unsupportedVersion",
            format!("Select a supported {ProtocolHeader} version"),
        )
        .param("supported", json!([CurrentProtocolVersion])),
    )
    .into_response()
}
/// Layer of the whole router, ahead of authentication: a request under the
/// API prefix that names another Protocol version is refused for that reason
/// whoever sends it and whatever path it names.
pub(crate) async fn protocolVersion(request: Request, next: Next) -> Response {
    let underApi = request
        .uri()
        .path()
        .strip_prefix(ApiPrefix)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'));
    let named = request.headers().get(ProtocolHeader);
    if underApi && named.is_some_and(|version| version != CurrentProtocolVersion) {
        return unsupportedVersion();
    }
    next.run(request).await
}
/// Layer of every Protocol route: admits allowed origins and authenticated
/// callers, and requires them to name the served Protocol version. The
/// caller and its identity travel with the request to the route.
pub(crate) async fn authenticate(
    State(service): State<Arc<Service>>,
    mut request: Request,
    next: Next,
) -> Response {
    let bearer = headerText(&request, header::AUTHORIZATION)
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(str::to_owned);
    let session = sessionCookieValue(&request).map(str::to_owned);
    if let Some(origin) = request.headers().get(header::ORIGIN) {
        let fromDashboard = dashboardReader(&service, &request);
        let allowed = if fromDashboard {
            request.method() == Method::GET
                && dashboardPath(request.uri().path())
                && bearer.is_some()
                && !request.headers().contains_key(header::COOKIE)
        } else {
            origin
                .to_str()
                .is_ok_and(|origin| originAllowed(&service, origin))
        };
        if !allowed {
            return refuse("auth.origin", "Browser origin is not allowed");
        }
    }
    // Password login is how a browser without a key or session proves itself.
    if request.method() == Method::POST
        && request.uri().path() == format!("{ApiPrefix}/auth/password")
    {
        if request.headers().get(ProtocolHeader).is_none() {
            return unsupportedVersion();
        }
        let mut response = next.run(request).await;
        response.headers_mut().insert(
            header::CACHE_CONTROL,
            header::HeaderValue::from_static("no-store"),
        );
        return response;
    }
    let (identity, caller, authIdentity) = match identify(&service, bearer, session).await {
        Ok(found) => found,
        Err(fault) => return ApiError(fault).into_response(),
    };
    // Logging in again with the session only reads its CSRF token, so a
    // reloaded page can recover it.
    let readsToken =
        request.method() == Method::POST && request.uri().path() == format!("{ApiPrefix}/auth");
    if let Identity::Browser(session) = &identity
        && ![Method::GET, Method::HEAD].contains(request.method())
        && !readsToken
    {
        let expected = service.browserSessions.csrf(session);
        // A browser command without the header carries no token to compare.
        let current = headerText(&request, ArmillaryProtocol::HeaderCsrfToken)
            .is_some_and(|csrf| bool::from(csrf.as_bytes().ct_eq(expected.as_bytes())));
        if !current {
            return refuse(
                "auth.csrf",
                "Browser command requires the current CSRF token",
            );
        }
    }
    // A remembered session in use is renewed, and its cookie sent again.
    let renewed = match &identity {
        Identity::Browser(session) if service.browserSessions.renew(session) => {
            Some(sessionCookie(
                session,
                request
                    .headers()
                    .get(header::ORIGIN)
                    .and_then(|value| value.to_str().ok()),
                REMEMBERED_SESSION_LIFETIME,
            ))
        }
        _ => None,
    };
    request.extensions_mut().insert(identity);
    request.extensions_mut().insert(caller);
    request.extensions_mut().insert(authIdentity);
    // Another version was refused before this layer; only absence remains.
    if request.headers().get(ProtocolHeader).is_none() {
        return unsupportedVersion();
    }
    let mut response = next.run(request).await;
    // Logging out sets its own cookie, which a renewal never replaces.
    if let Some(cookie) = renewed
        && !response.headers().contains_key(header::SET_COOKIE)
        && let Ok(value) = header::HeaderValue::from_str(&cookie)
    {
        response.headers_mut().insert(header::SET_COOKIE, value);
    }
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    response.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        header::HeaderValue::from_static("nosniff"),
    );
    response
}
/// Layer of one route: the caller must hold the scope the route registry
/// names for it.
pub(crate) async fn requireScope(scope: Scope, request: Request, next: Next) -> Response {
    let held = request
        .extensions()
        .get::<Caller>()
        .is_some_and(|caller| caller.hasScope(&scope));
    if !held {
        return ApiError(
            Fault::new(
                "auth.scopeMissing",
                "The caller lacks the scope this operation requires",
            )
            .param("scope", json!(scope)),
        )
        .into_response();
    }
    next.run(request).await
}
/// The caller's principal, credential and effective access.
pub(crate) async fn currentIdentity(
    Extension(identity): Extension<AuthIdentity>,
) -> Json<AuthIdentity> {
    Json(identity)
}
/// A key opens a new browser session bound to it; an existing session only
/// reads its CSRF token.
pub(crate) async fn browserLogin(
    State(service): State<Arc<Service>>,
    Extension(identity): Extension<Identity>,
    Extension(authIdentity): Extension<AuthIdentity>,
    headers: HeaderMap,
) -> std::result::Result<Response, ApiError> {
    match identity {
        Identity::Browser(session) => Ok(Json(BrowserLogin {
            csrfToken: service.browserSessions.csrf(&session),
            identity: authIdentity,
        })
        .into_response()),
        Identity::Key => Ok(openBrowserSession(
            &service,
            authIdentity,
            BROWSER_SESSION_LIFETIME,
            false,
            &headers,
        )?),
    }
}
/// An account and password open a browser session bound to the account's key.
/// A wrong account and a wrong password are refused alike, after the same work.
pub(crate) async fn passwordLogin(
    State(service): State<Arc<Service>>,
    headers: HeaderMap,
    body: Body,
) -> std::result::Result<Response, ApiError> {
    let request: PasswordLogin = parse(body, "PasswordLogin")?;
    let now = wallSeconds();
    if let Some(until) = service.loginThrottle.blocked(&request.account, now) {
        return Err(Fault::new(
            "auth.loginThrottled",
            "Too many failed logins; password login is paused",
        )
        .param("retryAt", json!(utc(until)))
        .into());
    }
    let logins = readLogins(&service.loginFile).await?;
    let login = logins.accounts.get(&request.account).cloned();
    let stored = match &login {
        Some(login) => login.hash.clone(),
        None => UNKNOWN_ACCOUNT_HASH.to_owned(),
    };
    let password = request.password;
    let matched = tokio::task::spawn_blocking(move || verifyPassword(&password, &stored))
        .await
        .map_err(|_| Fault::new("auth.password", "Could not verify the password"))?;
    let Some(login) = login.filter(|_| matched) else {
        service.loginThrottle.failed(&request.account, now);
        return Err(Fault::new(
            "auth.passwordInvalid",
            "The account or password is incorrect",
        )
        .into());
    };
    let (_, identity) = service.keyCaller(&login.keyId).await?;
    service.loginThrottle.succeeded(&request.account);
    let lifetime = if request.remember {
        REMEMBERED_SESSION_LIFETIME
    } else {
        BROWSER_SESSION_LIFETIME
    };
    Ok(openBrowserSession(
        &service,
        identity,
        lifetime,
        request.remember,
        &headers,
    )?)
}
/// Opens a browser session for the key of `identity` and answers with its
/// cookie, CSRF token and browser credential.
fn openBrowserSession(
    service: &Service,
    mut identity: AuthIdentity,
    lifetime: Duration,
    remember: bool,
    headers: &HeaderMap,
) -> Result<Response> {
    let AuthCredential::Key(key) = &identity.credential else {
        return Err(Fault::new("auth.required", "A key opens a browser session"));
    };
    let sessions = &service.browserSessions;
    let session = sessions.open(&key.keyId, lifetime, remember)?;
    let (_, expiresAt) = sessions
        .key(&session)
        .ok_or_else(|| Fault::new("auth.cookie", "Could not create browser session"))?;
    identity.credential = AuthCredential::Browser(AuthBrowserCredential {
        kind: "browser".into(),
        keyId: key.keyId.clone(),
        expiresAt: utc(expiresAt),
    });
    let mut response = Json(BrowserLogin {
        csrfToken: sessions.csrf(&session),
        identity,
    })
    .into_response();
    let origin = headers
        .get(header::ORIGIN)
        .and_then(|value| value.to_str().ok());
    response.headers_mut().insert(
        header::SET_COOKIE,
        header::HeaderValue::from_str(&sessionCookie(&session, origin, lifetime))
            .map_err(|_| Fault::new("auth.cookie", "Could not create browser session"))?,
    );
    Ok(response)
}
/// Ends the browser session the request came with.
pub(crate) async fn browserLogout(
    State(service): State<Arc<Service>>,
    Extension(identity): Extension<Identity>,
) -> std::result::Result<Response, ApiError> {
    let Identity::Browser(session) = identity else {
        return Err(Fault::new("auth.required", "Only a browser session can log out").into());
    };
    service.browserSessions.close(&session)?;
    let mut response = StatusCode::NO_CONTENT.into_response();
    response.headers_mut().insert(
        header::SET_COOKIE,
        header::HeaderValue::from_str(&format!(
            "{BROWSER_SESSION_COOKIE}=; HttpOnly; SameSite=Strict; Path={ApiPrefix}; Max-Age=0"
        ))
        .map_err(|_| Fault::new("auth.cookie", "Could not end browser session"))?,
    );
    Ok(response)
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn utcTimestampsUseTheCivilCalendar() {
        assert_eq!(utc(0), "1970-01-01T00:00:00Z");
        assert_eq!(utc(951_782_400), "2000-02-29T00:00:00Z");
        assert_eq!(utc(1_794_225_600), "2026-11-09T12:00:00Z");
    }
}
