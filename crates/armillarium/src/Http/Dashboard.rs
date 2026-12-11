use super::*;

pub(crate) fn DashboardPath(Path: &str) -> bool {
    HttpRoutes.iter().any(|Route| {
        Route.Path == Path
            && Route.Method == "get"
            && matches!(
                Route.Operation,
                "Discover" | "ListAttention" | "AttentionEvents"
            )
    })
}

pub(crate) fn DashboardReader(Service: &Service, Request: &Request) -> bool {
    HeaderText(Request, header::ORIGIN).is_some_and(|Origin| {
        Service
            .Config
            .DashboardReaders
            .iter()
            .any(|Allowed| Allowed == Origin)
    })
}

fn DashboardPreflight(Request: &Request) -> bool {
    if HeaderText(Request, header::ACCESS_CONTROL_REQUEST_METHOD) != Some("GET") {
        return false;
    }
    let Some(Headers) = HeaderText(Request, header::ACCESS_CONTROL_REQUEST_HEADERS) else {
        return false;
    };
    let mut Names = Headers.split(',').map(str::trim);
    let (Some(First), Some(Second), None) = (Names.next(), Names.next(), Names.next()) else {
        return false;
    };
    let Pair = |Auth: &str, Protocol: &str| {
        Auth.eq_ignore_ascii_case("Authorization") && Protocol.eq_ignore_ascii_case(ProtocolHeader)
    };
    Pair(First, Second) || Pair(Second, First)
}

/// Adds CORS only to the registered bearer read endpoints and their preflight.
pub(crate) async fn DashboardCors(
    State(Service): State<Arc<Service>>,
    Request: Request,
    Next: Next,
) -> Response {
    if !DashboardPath(Request.uri().path()) || !DashboardReader(&Service, &Request) {
        return Next.run(Request).await;
    }
    let Origin = Request.headers()[header::ORIGIN].clone();
    let mut Response = match *Request.method() {
        Method::GET => Next.run(Request).await,
        Method::OPTIONS if DashboardPreflight(&Request) => {
            let mut Response = StatusCode::NO_CONTENT.into_response();
            let Headers = Response.headers_mut();
            Headers.insert(
                header::ACCESS_CONTROL_ALLOW_METHODS,
                header::HeaderValue::from_static("GET"),
            );
            Headers.insert(
                header::ACCESS_CONTROL_ALLOW_HEADERS,
                header::HeaderValue::from_str(&format!("Authorization, {ProtocolHeader}"))
                    .expect("registered HTTP header"),
            );
            Response
        }
        _ => return Next.run(Request).await,
    };
    let Headers = Response.headers_mut();
    Headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, Origin);
    Headers.append(
        header::VARY,
        header::HeaderValue::from_static(
            "Origin, Access-Control-Request-Method, Access-Control-Request-Headers",
        ),
    );
    Headers.insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    Response
}
