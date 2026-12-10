use super::*;

/// Time allowed for a handler to produce its response head. A response body,
/// such as an event stream, continues past it.
pub(crate) const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

pub(crate) async fn notFound() -> Response {
    ApiError(Fault::new("request.notFound", "Resource does not exist")).into_response()
}
/// Outermost layer: a handler that panics or outlives `REQUEST_TIMEOUT`
/// answers with a structured fault instead of a dropped connection.
pub(crate) async fn guard(request: Request, next: Next) -> Response {
    guardWithin(REQUEST_TIMEOUT, request, next).await
}
async fn guardWithin(limit: Duration, request: Request, next: Next) -> Response {
    use futures_util::FutureExt;
    let handled = std::panic::AssertUnwindSafe(next.run(request)).catch_unwind();
    match tokio::time::timeout(limit, handled).await {
        Ok(Ok(response)) => response,
        Ok(Err(_)) => {
            ApiError(Fault::new("server.panic", "Request handler stopped")).into_response()
        }
        Err(_) => ApiError(Fault::new(
            "request.timeout",
            "Request exceeded the server time limit",
        ))
        .into_response(),
    }
}
pub(crate) fn staticPolicy(peers: &[String]) -> Result<header::HeaderValue> {
    let sources = peers
        .iter()
        .fold(String::from("'self'"), |mut sources, peer| {
            sources.push(' ');
            sources.push_str(peer);
            sources
        });
    header::HeaderValue::from_str(&format!(
        "default-src 'self'; script-src 'self'; style-src 'self'; connect-src {sources}; img-src 'self' data: blob:; media-src 'self' blob:; base-uri 'none'; form-action 'self'; frame-ancestors 'none'"
    ))
    .map_err(|_| Fault::new("server.config", "Invalid dashboard connection policy"))
}
pub(crate) async fn staticHeaders(
    State(policy): State<header::HeaderValue>,
    request: Request,
    next: Next,
) -> Response {
    // Asset names carry their content hash; every other path serves the page that names them.
    let hashed = request.uri().path().starts_with("/assets/");
    let mut response = next.run(request).await;
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static(if hashed {
            "public, max-age=31536000, immutable"
        } else {
            "no-cache"
        }),
    );
    for (name, value) in [
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        (header::X_FRAME_OPTIONS, "DENY"),
        (header::REFERRER_POLICY, "no-referrer"),
    ] {
        response
            .headers_mut()
            .insert(name, header::HeaderValue::from_static(value));
    }
    response
        .headers_mut()
        .insert(header::CONTENT_SECURITY_POLICY, policy);
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::get;
    #[tokio::test]
    async fn panickingAndStalledHandlersAnswerWithStructuredFaults() {
        let router = Router::new()
            .route(
                "/panic",
                get(|| async {
                    if true {
                        panic!("fixture panic");
                    }
                }),
            )
            .route(
                "/stall",
                get(|| async { tokio::time::sleep(Duration::from_secs(3600)).await }),
            )
            .layer(middleware::from_fn(|request, next| {
                guardWithin(Duration::from_millis(50), request, next)
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        for (path, status, code) in [
            ("/panic", 500, "server.panic"),
            ("/stall", 504, "request.timeout"),
        ] {
            let response = client.get(format!("{url}{path}")).send().await.unwrap();
            assert_eq!(response.status().as_u16(), status);
            let value: Value = response.json().await.unwrap();
            assert_eq!(value["error"]["code"], code);
        }
        server.abort();
    }
}
