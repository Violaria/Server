use super::*;

pub(crate) fn dashboardPath(path: &str) -> bool {
    HttpRoutes.iter().any(|route| {
        route.path == path
            && route.method == "get"
            && matches!(
                route.operation,
                "discover" | "listAttention" | "attentionEvents"
            )
    })
}

pub(crate) fn dashboardReader(service: &Service, request: &Request) -> bool {
    headerText(request, header::ORIGIN).is_some_and(|origin| {
        service
            .config
            .dashboardReaders
            .iter()
            .any(|allowed| allowed == origin)
    })
}

fn dashboardPreflight(request: &Request) -> bool {
    if headerText(request, header::ACCESS_CONTROL_REQUEST_METHOD) != Some("GET") {
        return false;
    }
    let Some(headers) = headerText(request, header::ACCESS_CONTROL_REQUEST_HEADERS) else {
        return false;
    };
    let mut names = headers.split(',').map(str::trim);
    let (Some(first), Some(second), None) = (names.next(), names.next(), names.next()) else {
        return false;
    };
    let pair = |auth: &str, protocol: &str| {
        auth.eq_ignore_ascii_case("Authorization") && protocol.eq_ignore_ascii_case(ProtocolHeader)
    };
    pair(first, second) || pair(second, first)
}

/// Adds CORS only to the registered bearer read endpoints and their preflight.
pub(crate) async fn dashboardCors(
    State(service): State<Arc<Service>>,
    request: Request,
    next: Next,
) -> Response {
    if !dashboardPath(request.uri().path()) || !dashboardReader(&service, &request) {
        return next.run(request).await;
    }
    let origin = request.headers()[header::ORIGIN].clone();
    let mut response = match *request.method() {
        Method::GET => next.run(request).await,
        Method::OPTIONS if dashboardPreflight(&request) => {
            let mut response = StatusCode::NO_CONTENT.into_response();
            let headers = response.headers_mut();
            headers.insert(
                header::ACCESS_CONTROL_ALLOW_METHODS,
                header::HeaderValue::from_static("GET"),
            );
            headers.insert(
                header::ACCESS_CONTROL_ALLOW_HEADERS,
                header::HeaderValue::from_str(&format!("Authorization, {ProtocolHeader}"))
                    .expect("registered HTTP header"),
            );
            response
        }
        _ => return next.run(request).await,
    };
    let headers = response.headers_mut();
    headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
    headers.append(
        header::VARY,
        header::HeaderValue::from_static(
            "Origin, Access-Control-Request-Method, Access-Control-Request-Headers",
        ),
    );
    headers.insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    response
}
