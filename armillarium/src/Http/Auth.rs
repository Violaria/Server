use super::*;
use ArmillaryServerCore::Caller;

/// How the current request proved itself; set by `Authenticate`.
#[derive(Clone)]
pub(crate) enum Identity {
    /// A key in the Authorization header.
    Key,
    /// A browser session opened with a key or a password.
    Browser(String),
}
fn Refuse(Code: &str, Message: &str) -> Response {
    ApiError(Fault::New(Code, Message)).into_response()
}
pub(crate) fn HeaderText(Request: &Request, Name: impl header::AsHeaderName) -> Option<&str> {
    Request
        .headers()
        .get(Name)
        .and_then(|Value| Value.to_str().ok())
}
pub(crate) fn OriginAllowed(Service: &Service, Origin: &str) -> bool {
    Origin == format!("http://{}", Service.Config.Bind)
        || Service
            .Config
            .AllowedOrigins
            .iter()
            .any(|Allowed| Allowed == Origin)
}
fn SessionCookieValue(Request: &Request) -> Option<&str> {
    HeaderText(Request, header::COOKIE).and_then(|Cookies| {
        Cookies.split(';').find_map(|Cookie| {
            Cookie
                .trim()
                .strip_prefix(BrowserSessionCookie)?
                .strip_prefix('=')
        })
    })
}
/// A UTC timestamp of seconds since the epoch, as `YYYY-MM-DDTHH:MM:SSZ`.
fn Utc(Seconds: u64) -> String {
    let Days = (Seconds / 86_400) as i64;
    let Rest = Seconds % 86_400;
    // Days to civil date (proleptic Gregorian), after Howard Hinnant.
    let Shifted = Days + 719_468;
    let Era = Shifted.div_euclid(146_097);
    let DayOfEra = Shifted.rem_euclid(146_097);
    let YearOfEra = (DayOfEra - DayOfEra / 1460 + DayOfEra / 36_524 - DayOfEra / 146_096) / 365;
    let DayOfYear = DayOfEra - (365 * YearOfEra + YearOfEra / 4 - YearOfEra / 100);
    let MonthIndex = (5 * DayOfYear + 2) / 153;
    let Day = DayOfYear - (153 * MonthIndex + 2) / 5 + 1;
    let Month = if MonthIndex < 10 {
        MonthIndex + 3
    } else {
        MonthIndex - 9
    };
    let Year = YearOfEra + Era * 400 + i64::from(Month <= 2);
    format!(
        "{Year:04}-{Month:02}-{Day:02}T{:02}:{:02}:{:02}Z",
        Rest / 3600,
        Rest / 60 % 60,
        Rest % 60
    )
}
/// The caller a request carries: a key as a bearer, or the cookie of a
/// browser session whose key is still valid when no bearer is sent.
async fn Identify(
    Service: &Service,
    Bearer: Option<String>,
    Session: Option<String>,
) -> Result<(Identity, Caller, AuthIdentity)> {
    if let Some(Bearer) = Bearer {
        let (Caller, Identity) = Service.Identity.Authenticate(&Bearer).await?;
        return Ok((Identity::Key, Caller, Identity));
    }
    let Required = || Fault::New("Auth.Required", "A key or browser session is required");
    let Session = Session.ok_or_else(Required)?;
    let (KeyId, ExpiresAt) = Service.BrowserSessions.Key(&Session).ok_or_else(Required)?;
    let (Caller, mut Identity) = Service.Identity.KeyCaller(&KeyId).await?;
    Identity.Credential = AuthCredential::Browser(AuthBrowserCredential {
        Kind: "Browser".into(),
        KeyId,
        ExpiresAt: Utc(ExpiresAt),
    });
    Ok((Identity::Browser(Session), Caller, Identity))
}
fn UnsupportedVersion() -> Response {
    ApiError(
        Fault::New(
            "Protocol.UnsupportedVersion",
            format!("Select a supported {ProtocolHeader} version"),
        )
        .Param("Supported", json!([CurrentProtocolVersion])),
    )
    .into_response()
}
/// Layer of the whole router, ahead of authentication: a request under the
/// API prefix that names another Protocol version is refused for that reason
/// whoever sends it and whatever path it names.
pub(crate) async fn ProtocolVersion(mut Request: Request, Next: Next) -> Response {
    if Request.headers().get(ProtocolHeader).is_none()
        && let Some(Version) = OfferedVersion(Request.headers())
    {
        match header::HeaderValue::from_str(&Version) {
            Ok(Version) => {
                Request.headers_mut().insert(ProtocolHeader, Version);
            }
            Err(_) => return UnsupportedVersion(),
        }
    }
    let UnderApi = Request
        .uri()
        .path()
        .strip_prefix(ApiPrefix)
        .is_some_and(|Rest| Rest.is_empty() || Rest.starts_with('/'));
    let Named = Request.headers().get(ProtocolHeader);
    if UnderApi && Named.is_some_and(|Version| Version != CurrentProtocolVersion) {
        return UnsupportedVersion();
    }
    Next.run(Request).await
}
/// Layer of every Protocol route: admits allowed origins and authenticated
/// callers, and requires them to name the served Protocol version. The
/// caller and its identity travel with the request to the route.
pub(crate) async fn Authenticate(
    State(Service): State<Arc<Service>>,
    mut Request: Request,
    Next: Next,
) -> Response {
    let Bearer = HeaderText(&Request, header::AUTHORIZATION)
        .and_then(|Value| Value.strip_prefix("Bearer "))
        .map(str::to_owned);
    let Session = SessionCookieValue(&Request).map(str::to_owned);
    if let Some(Origin) = Request.headers().get(header::ORIGIN) {
        let FromDashboard = DashboardReader(&Service, &Request);
        let Allowed = if FromDashboard {
            Request.method() == Method::GET
                && DashboardPath(Request.uri().path())
                && Bearer.is_some()
                && !Request.headers().contains_key(header::COOKIE)
        } else {
            Origin
                .to_str()
                .is_ok_and(|Origin| OriginAllowed(&Service, Origin))
        };
        if !Allowed {
            return Refuse("Auth.Origin", "Browser origin is not allowed");
        }
    }
    // Password login is how a browser without a key or session proves itself.
    if Request.method() == Method::POST
        && Request.uri().path() == format!("{ApiPrefix}/Auth/Password")
    {
        if Request.headers().get(ProtocolHeader).is_none() {
            return UnsupportedVersion();
        }
        let mut Response = Next.run(Request).await;
        Response.headers_mut().insert(
            header::CACHE_CONTROL,
            header::HeaderValue::from_static("no-store"),
        );
        return Response;
    }
    let (Identity, Caller, AuthIdentity) = match Identify(&Service, Bearer, Session).await {
        Ok(Found) => Found,
        Err(Fault) => return ApiError(Fault).into_response(),
    };
    // Logging in again with the session only reads its CSRF token, so a
    // reloaded page can recover it.
    let ReadsToken =
        Request.method() == Method::POST && Request.uri().path() == format!("{ApiPrefix}/Auth");
    if let Identity::Browser(Session) = &Identity
        && ![Method::GET, Method::HEAD].contains(Request.method())
        && !ReadsToken
    {
        let Expected = Service.BrowserSessions.Csrf(Session);
        // A browser command without the header carries no token to compare.
        let Current = HeaderText(&Request, ArmillaryProtocol::HeaderCsrfToken)
            .is_some_and(|Csrf| bool::from(Csrf.as_bytes().ct_eq(Expected.as_bytes())));
        if !Current {
            return Refuse(
                "Auth.Csrf",
                "Browser command requires the current CSRF token",
            );
        }
    }
    // A remembered session in use is renewed, and its cookie sent again.
    let Renewed = match &Identity {
        Identity::Browser(Session) if Service.BrowserSessions.Renew(Session) => {
            Some(SessionCookie(
                Session,
                Request
                    .headers()
                    .get(header::ORIGIN)
                    .and_then(|Value| Value.to_str().ok()),
                RememberedSessionLifetime,
            ))
        }
        _ => None,
    };
    Request.extensions_mut().insert(Identity);
    Request.extensions_mut().insert(Caller);
    Request.extensions_mut().insert(AuthIdentity);
    // Another version was refused before this layer; only absence remains.
    if Request.headers().get(ProtocolHeader).is_none() {
        return UnsupportedVersion();
    }
    let mut Response = Next.run(Request).await;
    // Logging out sets its own cookie, which a renewal never replaces.
    if let Some(Cookie) = Renewed
        && !Response.headers().contains_key(header::SET_COOKIE)
        && let Ok(Value) = header::HeaderValue::from_str(&Cookie)
    {
        Response.headers_mut().insert(header::SET_COOKIE, Value);
    }
    Response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    Response.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        header::HeaderValue::from_static("nosniff"),
    );
    Response
}
/// Layer of one route: the caller must hold the scope the route registry
/// names for it.
pub(crate) async fn RequireScope(Scope: Scope, Request: Request, Next: Next) -> Response {
    let Held = Request
        .extensions()
        .get::<Caller>()
        .is_some_and(|Caller| Caller.HasScope(&Scope));
    if !Held {
        return ApiError(
            Fault::New(
                "Auth.ScopeMissing",
                "The caller lacks the scope this operation requires",
            )
            .Param("Scope", json!(Scope)),
        )
        .into_response();
    }
    Next.run(Request).await
}
/// The caller's principal, credential and effective access.
pub(crate) async fn CurrentIdentity(
    Extension(Identity): Extension<AuthIdentity>,
) -> Json<AuthIdentity> {
    Json(Identity)
}
/// A key opens a new browser session bound to it; an existing session only
/// reads its CSRF token.
pub(crate) async fn BrowserLogin(
    State(Service): State<Arc<Service>>,
    Extension(Identity): Extension<Identity>,
    Extension(AuthIdentity): Extension<AuthIdentity>,
    Headers: HeaderMap,
) -> std::result::Result<Response, ApiError> {
    match Identity {
        Identity::Browser(Session) => Ok(Json(BrowserLogin {
            CsrfToken: Service.BrowserSessions.Csrf(&Session),
            Identity: AuthIdentity,
        })
        .into_response()),
        Identity::Key => Ok(OpenBrowserSession(
            &Service,
            AuthIdentity,
            BrowserSessionLifetime,
            false,
            &Headers,
        )?),
    }
}
/// An account and password open a browser session bound to the account's key.
/// A wrong account and a wrong password are refused alike, after the same work.
pub(crate) async fn PasswordLogin(
    State(Service): State<Arc<Service>>,
    Headers: HeaderMap,
    Body: Body,
) -> std::result::Result<Response, ApiError> {
    let Request: PasswordLogin = Parse(Body, "PasswordLogin")?;
    let Now = WallSeconds();
    if let Some(Until) = Service.LoginThrottle.Blocked(&Request.Account, Now) {
        return Err(Fault::New(
            "Auth.LoginThrottled",
            "Too many failed logins; password login is paused",
        )
        .Param("RetryAt", json!(Utc(Until)))
        .into());
    }
    let Logins = ReadLogins(&Service.LoginFile).await?;
    let Login = Logins.Accounts.get(&Request.Account).cloned();
    let Stored = match &Login {
        Some(Login) => Login.Hash.clone(),
        None => UnknownAccountHash.to_owned(),
    };
    let Password = Request.Password;
    let Matched = tokio::task::spawn_blocking(move || VerifyPassword(&Password, &Stored))
        .await
        .map_err(|_| Fault::New("Auth.Password", "Could not verify the password"))?;
    let Some(Login) = Login.filter(|_| Matched) else {
        Service.LoginThrottle.Failed(&Request.Account, Now);
        return Err(Fault::New(
            "Auth.PasswordInvalid",
            "The account or password is incorrect",
        )
        .into());
    };
    let (_, Identity) = Service.Identity.KeyCaller(&Login.KeyId).await?;
    Service.LoginThrottle.Succeeded(&Request.Account);
    let Lifetime = if Request.Remember {
        RememberedSessionLifetime
    } else {
        BrowserSessionLifetime
    };
    Ok(OpenBrowserSession(
        &Service,
        Identity,
        Lifetime,
        Request.Remember,
        &Headers,
    )?)
}
/// Opens a browser session for the key of `identity` and answers with its
/// cookie, CSRF token and browser credential.
fn OpenBrowserSession(
    Service: &Service,
    mut Identity: AuthIdentity,
    Lifetime: Duration,
    Remember: bool,
    Headers: &HeaderMap,
) -> Result<Response> {
    let AuthCredential::Key(Key) = &Identity.Credential else {
        return Err(Fault::New("Auth.Required", "A key opens a browser session"));
    };
    let Sessions = &Service.BrowserSessions;
    let Session = Sessions.Open(&Key.KeyId, Lifetime, Remember)?;
    let (_, ExpiresAt) = Sessions
        .Key(&Session)
        .ok_or_else(|| Fault::New("Auth.Cookie", "Could not create browser session"))?;
    Identity.Credential = AuthCredential::Browser(AuthBrowserCredential {
        Kind: "Browser".into(),
        KeyId: Key.KeyId.clone(),
        ExpiresAt: Utc(ExpiresAt),
    });
    let mut Response = Json(BrowserLogin {
        CsrfToken: Sessions.Csrf(&Session),
        Identity,
    })
    .into_response();
    let Origin = Headers
        .get(header::ORIGIN)
        .and_then(|Value| Value.to_str().ok());
    Response.headers_mut().insert(
        header::SET_COOKIE,
        header::HeaderValue::from_str(&SessionCookie(&Session, Origin, Lifetime))
            .map_err(|_| Fault::New("Auth.Cookie", "Could not create browser session"))?,
    );
    Ok(Response)
}
/// Ends the browser session the request came with.
pub(crate) async fn BrowserLogout(
    State(Service): State<Arc<Service>>,
    Extension(Identity): Extension<Identity>,
) -> std::result::Result<Response, ApiError> {
    let Identity::Browser(Session) = Identity else {
        return Err(Fault::New("Auth.Required", "Only a browser session can log out").into());
    };
    Service.BrowserSessions.Close(&Session)?;
    let mut Response = StatusCode::NO_CONTENT.into_response();
    Response.headers_mut().insert(
        header::SET_COOKIE,
        header::HeaderValue::from_str(&format!(
            "{BrowserSessionCookie}=; HttpOnly; SameSite=Strict; Path={ApiPrefix}; Max-Age=0"
        ))
        .map_err(|_| Fault::New("Auth.Cookie", "Could not end browser session"))?,
    );
    Ok(Response)
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn UtcTimestampsUseTheCivilCalendar() {
        assert_eq!(Utc(0), "1970-01-01T00:00:00Z");
        assert_eq!(Utc(951_782_400), "2000-02-29T00:00:00Z");
        assert_eq!(Utc(1_794_225_600), "2026-11-09T12:00:00Z");
    }
}
