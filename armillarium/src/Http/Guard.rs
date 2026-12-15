use super::*;

/// Time allowed for a handler to produce its response head. A response body,
/// such as an event stream, continues past it.
pub(crate) const RequestTimeout: Duration = Duration::from_secs(60);

pub(crate) async fn NotFound() -> Response {
    ApiError(Fault::New("Request.NotFound", "Resource does not exist")).into_response()
}
/// Outermost layer: a handler that panics or outlives `RequestTimeout`
/// answers with a structured fault instead of a dropped connection.
pub(crate) async fn Guard(Request: Request, Next: Next) -> Response {
    GuardWithin(RequestTimeout, Request, Next).await
}
async fn GuardWithin(Limit: Duration, Request: Request, Next: Next) -> Response {
    use futures_util::FutureExt;
    let Handled = std::panic::AssertUnwindSafe(Next.run(Request)).catch_unwind();
    match tokio::time::timeout(Limit, Handled).await {
        Ok(Ok(Response)) => Response,
        Ok(Err(_)) => {
            ApiError(Fault::New("Server.Panic", "Request handler stopped")).into_response()
        }
        Err(_) => ApiError(Fault::New(
            "Request.Timeout",
            "Request exceeded the server time limit",
        ))
        .into_response(),
    }
}
pub(crate) fn StaticPolicy(Config: &Config) -> Result<header::HeaderValue> {
    let Screens = Config
        .PhoneScreens
        .values()
        .filter_map(|S| S.Origin())
        .collect::<std::collections::BTreeSet<_>>();
    let Frames = Screens
        .into_iter()
        .fold(String::from("'self'"), |Rest, Origin| {
            format!("{Rest} {Origin}")
        });
    let Sources = Config
        .DashboardPeers
        .iter()
        .fold(String::from("'self'"), |mut Sources, Peer| {
            Sources.push(' ');
            Sources.push_str(Peer);
            Sources
        });
    header::HeaderValue::from_str(&format!(
        "default-src 'self'; script-src 'self'; style-src 'self'; connect-src {Sources}; frame-src {Frames}; img-src 'self' data: blob:; media-src 'self' blob:; base-uri 'none'; form-action 'self'; frame-ancestors 'none'"
    ))
    .map_err(|_| Fault::New("Server.Config", "Invalid dashboard connection policy"))
}
pub(crate) async fn StaticHeaders(
    State(Policy): State<header::HeaderValue>,
    Request: Request,
    Next: Next,
) -> Response {
    // Asset names carry their content hash; every other path serves the page that names them.
    let Hashed = Request.uri().path().starts_with("/assets/");
    let mut Response = Next.run(Request).await;
    Response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static(if Hashed {
            "public, max-age=31536000, immutable"
        } else {
            "no-cache"
        }),
    );
    for (Name, Value) in [
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        (header::X_FRAME_OPTIONS, "DENY"),
        (header::REFERRER_POLICY, "no-referrer"),
    ] {
        Response
            .headers_mut()
            .insert(Name, header::HeaderValue::from_static(Value));
    }
    Response
        .headers_mut()
        .insert(header::CONTENT_SECURITY_POLICY, Policy);
    Response
}

#[cfg(test)]
mod Tests {
    use super::*;
    use axum::routing::get;
    #[tokio::test]
    async fn PanickingAndStalledHandlersAnswerWithStructuredFaults() {
        let Router = Router::new()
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
            .layer(middleware::from_fn(|Request, Next| {
                GuardWithin(Duration::from_millis(50), Request, Next)
            }));
        let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let Url = format!("http://{}", Listener.local_addr().unwrap());
        let Server = tokio::spawn(async move { axum::serve(Listener, Router).await.unwrap() });
        let Client = reqwest::Client::builder().no_proxy().build().unwrap();
        for (Path, Status, Code) in [
            ("/panic", 500, "Server.Panic"),
            ("/stall", 504, "Request.Timeout"),
        ] {
            let Response = Client.get(format!("{Url}{Path}")).send().await.unwrap();
            assert_eq!(Response.status().as_u16(), Status);
            let Value: Value = Response.json().await.unwrap();
            assert_eq!(Value["Error"]["Code"], Code);
        }
        Server.abort();
    }
}
