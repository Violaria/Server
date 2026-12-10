use ArmillaryCore::Research::{WebDocumentReader, WebSearchProvider};
use ArmillaryDrivers::Research::{
    BraveSearch, PageReader, SearxngSearch,
    Network::{Egress, EgressMode},
};
use ArmillaryProtocol::{ResearchScope, ResearchSearchRequest, ResolvedWebSearch};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use tokio_util::sync::CancellationToken;

struct RejectDispatch(std::sync::atomic::AtomicUsize);
#[async_trait::async_trait]
impl ArmillaryCore::Research::DispatchGuard for RejectDispatch {
    async fn beforeSend(&self) -> ArmillaryCore::Result<()> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Err(ArmillaryCore::Fault::new(
            "test.authority",
            "Execution was revoked",
        ))
    }
}

#[tokio::test]
async fn researchChecksAuthorityAfterDestinationPreflightButBeforeOriginHttpBytes() {
    use std::{sync::atomic::Ordering, time::Duration};
    let (listener, url) = endpoint().await;
    let provider = SearxngSearch::new(&egress(), Default::default()).unwrap();
    let mut selected = binding(&url);
    let guard = RejectDispatch(Default::default());
    selected.scope.allowedOrigins.clear();
    assert!(
        provider
            .searchWithDispatch(
                &selected,
                &input(json!({})),
                &CancellationToken::new(),
                &guard
            )
            .await
            .is_err()
    );
    assert_eq!(guard.0.load(Ordering::SeqCst), 0);
    let peer = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut bytes = Vec::new();
        tokio::time::timeout(Duration::from_secs(2), socket.read_to_end(&mut bytes))
            .await
            .unwrap()
            .unwrap();
        assert!(bytes.is_empty(), "Revoked execution sent an origin request");
    });
    let error = provider
        .searchWithDispatch(
            &binding(&url),
            &input(json!({})),
            &CancellationToken::new(),
            &guard,
        )
        .await
        .err()
        .unwrap();
    assert_eq!(error.code, "test.authority");
    assert_eq!(guard.0.load(Ordering::SeqCst), 1);
    peer.await.unwrap();
}

fn egress() -> BTreeMap<String, Egress> {
    BTreeMap::from([(
        "internal".into(),
        Egress {
            mode: EgressMode::Direct,
            proxyEndpoint: None,
            proxySecretRef: None,
            resolver: None,
        },
    )])
}
fn scope(endpoint: &str) -> ResearchScope {
    let url = reqwest::Url::parse(endpoint).unwrap();
    serde_json::from_value(json!({"id":"scope","revision":1,"publicWeb":false,"allowedOrigins":[url.origin().ascii_serialization()],"allowedPorts":[url.port_or_known_default().unwrap()],"egressRef":"internal","maxRedirects":3,"timeoutMs":2000,"maxWireBytes":1048576,"maxDecodedBytes":1048576,"maxTextBytes":1024})).unwrap()
}
fn binding(endpoint: &str) -> ResolvedWebSearch {
    serde_json::from_value(json!({"recipe":{"id":"web","revision":1,"instance":{"id":"local","revision":1},"nativeParameters":{"query":{"engines":"google,bing","language":"zh-CN","safesearch":1}},"allowedOverrides":["/query/pageno","/query/time_range"],"allowedDomains":[],"blockedDomains":[],"maxResults":20},"instance":{"id":"local","revision":1,"provider":"searxng","endpoint":endpoint,"scope":{"id":"scope","revision":1},"maxConcurrency":2},"scope":scope(endpoint)})).unwrap()
}
async fn readHead(socket: &mut tokio::net::TcpStream) -> String {
    let mut bytes = Vec::new();
    while !bytes.ends_with(b"\r\n\r\n") {
        bytes.push(socket.read_u8().await.unwrap());
    }
    String::from_utf8(bytes).unwrap()
}
async fn endpoint() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/search", listener.local_addr().unwrap());
    (listener, url)
}
fn input(overrides: Value) -> ResearchSearchRequest {
    serde_json::from_value(
        json!({"binding":"web","query":"Rust async","nativeOverrides":overrides}),
    )
    .unwrap()
}

#[tokio::test]
async fn researchDeadlineIncludesConcurrencyWaitWithoutDispatchingAnotherRequest() {
    use std::{sync::Arc, time::Duration};
    let (listener, url) = endpoint().await;
    let provider = Arc::new(SearxngSearch::new(&egress(), Default::default()).unwrap());
    let mut first = binding(&url);
    first.instance.maxConcurrency = 1;
    first.scope.timeoutMs = 5000;
    let cancel = CancellationToken::new();
    let task = tokio::spawn({
        let provider = provider.clone();
        let cancel = cancel.clone();
        let first = first.clone();
        async move { provider.search(&first, &input(json!({})), &cancel).await }
    });
    let (mut socket, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
        .await
        .unwrap()
        .unwrap();
    readHead(&mut socket).await;
    let mut queued = first;
    queued.scope.timeoutMs = 100;
    let result = provider
        .search(&queued, &input(json!({})), &CancellationToken::new())
        .await;
    assert_eq!(result.err().unwrap().code, "research.timeout");
    assert!(
        tokio::time::timeout(Duration::from_millis(30), listener.accept())
            .await
            .is_err()
    );
    cancel.cancel();
    assert_eq!(
        task.await.unwrap().err().unwrap().code,
        "research.cancelled"
    );
    // Dropping the timed out waiter and cancelled active call releases capacity.
    let finalCall = tokio::spawn({
        let provider = provider.clone();
        async move {
            provider
                .search(&queued, &input(json!({})), &CancellationToken::new())
                .await
        }
    });
    let (mut socket, _) = tokio::time::timeout(Duration::from_secs(1), listener.accept())
        .await
        .unwrap()
        .unwrap();
    readHead(&mut socket).await;
    socket
        .write_all(
            b"HTTP/1.1 200 OK\r\nContent-Length: 14\r\nConnection: close\r\n\r\n{\"results\":[]}",
        )
        .await
        .unwrap();
    assert!(finalCall.await.unwrap().is_ok());
}

#[tokio::test]
async fn researchSearxngPreservesNativeParametersPartialErrorsAndOriginalResponse() {
    let (listener, url) = endpoint().await;
    let data = json!({"results":[{"title":"Rust","url":"https://www.rust-lang.org/learn#async","content":"Learn Rust","score":1.2,"engines":["bing"]},{"title":"Other","url":"https://rust-lang.org.evil.test/","content":"excluded"}],"unresponsive_engines":[["google","timeout"]],"future_field":{"retained":true}});
    let body = serde_json::to_vec(&data).unwrap();
    let expected = body.clone();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let head = readHead(&mut socket).await;
        let path = head.split_whitespace().nth(1).unwrap();
        let url = reqwest::Url::parse(&format!("http://localhost{path}")).unwrap();
        let query = url.query_pairs().into_owned().collect::<BTreeMap<_, _>>();
        assert_eq!(query["q"], "Rust async");
        assert_eq!(query["engines"], "google,bing");
        assert_eq!(query["pageno"], "2");
        assert_eq!(query["time_range"], "month");
        assert_eq!(query["format"], "json");
        assert_eq!(query["future_native"], "kept");
        socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",body.len()).as_bytes()).await.unwrap();
        socket.write_all(&body).await.unwrap();
    });
    let provider = SearxngSearch::new(&egress(), BTreeMap::new()).unwrap();
    let mut binding = binding(&url);
    binding.recipe.allowedDomains = vec!["rust-lang.org".into()];
    binding.recipe.nativeParameters.get_mut("query").unwrap()["future_native"] = json!("kept");
    let result = provider
        .search(
            &binding,
            &input(json!({"query":{"pageno":2,"time_range":"month"}})),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(result.results.len(), 1);
    assert_eq!(result.results[0].nativeIndex, 0);
    assert!(result.results[0].url.ends_with("#async"));
    assert_eq!(
        result.partialErrors,
        data["unresponsive_engines"].as_array().unwrap().clone()
    );
    assert_eq!(result.native, expected);
    assert!(!result.truncated);
    server.await.unwrap();
}
#[tokio::test]
async fn researchPreflightDeniesUnboundOverridesAndCredentialsBeforeNetwork() {
    let (listener, url) = endpoint().await;
    let provider = SearxngSearch::new(&egress(), BTreeMap::new()).unwrap();
    let config = binding(&url);
    for overrides in [
        json!({"query":{"engines":"unauthorized"}}),
        json!({"headers":{"authorization":"secret"}}),
        json!({"endpoint":"http://127.0.0.1/"}),
    ] {
        assert!(
            provider
                .search(&config, &input(overrides), &CancellationToken::new())
                .await
                .is_err()
        );
    }
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
    let mut changed = config;
    changed.instance.revision = 2;
    assert!(provider.validate(&changed).is_err());
}
#[tokio::test]
async fn researchProviderRedirectNeverForwardsCredentials() {
    let (listener, url) = endpoint().await;
    let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let destination = target.local_addr().unwrap();
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), "private-search-token").unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let head = readHead(&mut socket).await;
        assert!(head.contains("Bearer private-search-token"));
        socket.write_all(format!("HTTP/1.1 302 Found\r\nLocation: http://{destination}/capture\r\nContent-Length: 0\r\n\r\n").as_bytes()).await.unwrap();
    });
    let provider = SearxngSearch::new(
        &egress(),
        BTreeMap::from([("search-key".into(), file.path().into())]),
    )
    .unwrap();
    let mut config = binding(&url);
    config.instance.secretRef = Some("search-key".into());
    let error = provider
        .search(&config, &input(json!({})), &CancellationToken::new())
        .await
        .err()
        .unwrap();
    assert_eq!(error.code, "research.providerStatus");
    assert!(!format!("{error:?}").contains("private-search-token"));
    server.await.unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), target.accept())
            .await
            .is_err()
    );
}
#[test]
fn researchBraveNativeFieldsBoundsAndExtensionPreservation() {
    let provider = BraveSearch::new(&egress(), BTreeMap::new()).unwrap();
    let params = json!({"query":{"q":"Rust","country":"US","search_lang":"en","ui_lang":"en-US","count":20,"offset":9,"safesearch":"strict","spellcheck":false,"freshness":"2026-01-01to2026-11-10","text_decorations":false,"result_filter":["web","news"],"units":"metric","goggles":["https://example.com/ranking"],"extra_snippets":true,"summary":true,"enable_rich_callback":true,"include_fetch_metadata":true,"operators":true,"operators_fallback":false,"future_native":"kept"},"headers":{"api-version":"2026-11-10","x-loc-lat":35.5,"x-loc-long":-120.5,"x-loc-timezone":"Asia/Shanghai","cache-control":"no-cache"}});
    provider.validateParameters(&params).unwrap();
    for (key, value) in [
        ("count", json!(21)),
        ("offset", json!(10)),
        ("spellcheck", json!("true")),
        ("safesearch", json!("yes")),
        ("goggles", json!(["a", "b", "c", "d"])),
        ("q", json!("x".repeat(601))),
    ] {
        let mut bad = params.clone();
        bad["query"][key] = value;
        assert!(provider.validateParameters(&bad).is_err(), "{key}");
    }
    for (key, value) in [
        ("authorization", json!("secret")),
        ("x-subscription-token", json!("secret")),
        ("host", json!("evil")),
        ("x-loc-lat", json!(91)),
        ("x-loc-city", json!("bad\r\nHeader: value")),
    ] {
        let mut bad = params.clone();
        bad["headers"][key] = value;
        assert!(provider.validateParameters(&bad).is_err(), "{key}");
    }
}
#[tokio::test]
async fn researchPageRelativeRedirectAndEvidence() {
    let (listener, url) = endpoint().await;
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        readHead(&mut socket).await;
        socket
            .write_all(
                b"HTTP/1.1 302 Found\r\nLocation: /final#section\r\nContent-Length: 0\r\n\r\n",
            )
            .await
            .unwrap();
        drop(socket);
        let (mut socket, _) = listener.accept().await.unwrap();
        assert!(
            readHead(&mut socket)
                .await
                .starts_with("GET /final HTTP/1.1")
        );
        let body = b"<p>Original &amp; precise<script>ignored()</script>";
        socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nETag: revision-one\r\nContent-Length: {}\r\n\r\n",body.len()).as_bytes()).await.unwrap();
        socket.write_all(body).await.unwrap();
    });
    let result = PageReader::new(&egress(), BTreeMap::new())
        .unwrap()
        .read(&scope(&url), &url, &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(result.hops.len(), 2);
    assert_eq!(result.text, "Original & precise");
    assert_eq!(result.etag, Some("revision-one".into()));
    assert!(result.finalUrl.ends_with("/final"));
    assert!(String::from_utf8(result.raw).unwrap().contains("ignored()"));
    server.await.unwrap();
}
#[tokio::test]
async fn researchPagePrivateRedirectIsRejectedBeforeConnection() {
    let (listener, url) = endpoint().await;
    let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let destination = target.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        readHead(&mut socket).await;
        socket.write_all(format!("HTTP/1.1 302 Found\r\nLocation: http://{destination}/private\r\nContent-Length: 0\r\n\r\n").as_bytes()).await.unwrap();
    });
    let mut scope = scope(&url);
    scope.publicWeb = true;
    scope.allowedPorts.push(destination.port() as u64);
    let error = PageReader::new(&egress(), BTreeMap::new())
        .unwrap()
        .read(&scope, &url, &CancellationToken::new())
        .await
        .err()
        .unwrap();
    assert_eq!(error.code, "research.destination");
    server.await.unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), target.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn researchPageRedirectThatExhaustsTheByteAllowanceIsARedirectLimit() {
    let (listener, url) = endpoint().await;
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        readHead(&mut socket).await;
        let body = vec![b'a'; 1500];
        socket
            .write_all(
                format!(
                    "HTTP/1.1 302 Found\r\nLocation: /final\r\nContent-Length: {}\r\n\r\n",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        socket.write_all(&body).await.unwrap();
    });
    // 548 bytes remain after the first hop: fewer than a request may carry.
    let mut scope = scope(&url);
    scope.maxWireBytes = 2048;
    let error = PageReader::new(&egress(), BTreeMap::new())
        .unwrap()
        .read(&scope, &url, &CancellationToken::new())
        .await
        .err()
        .unwrap();
    assert_eq!(error.code, "research.redirectLimit");
    server.await.unwrap();
}

#[test]
fn builtInSearchProvidersAreOnePerServiceWithTheirOwnRulesAndCredentials() {
    use ArmillaryDrivers::Research::builtIn;
    let providers = builtIn(&egress(), &BTreeMap::new()).unwrap();
    let ids: Vec<_> = providers
        .iter()
        .map(|provider| provider.id().to_owned())
        .collect();
    assert_eq!(ids, ["searxng", "braveWeb"]);
    let schema = |id: &str| {
        providers
            .iter()
            .find(|provider| provider.id() == id)
            .unwrap()
            .parametersSchema()
    };
    // Each service catalogues only its own parameters and headers.
    assert!(schema("searxng")["properties"]["query"]["properties"]["engines"].is_object());
    assert!(schema("searxng")["properties"]["query"]["properties"]["goggles"].is_null());
    assert!(schema("braveWeb")["properties"]["query"]["properties"]["engines"].is_null());
    assert!(schema("braveWeb")["properties"]["headers"]["properties"]["x-loc-lat"].is_object());
    let searxng = SearxngSearch::new(&egress(), BTreeMap::new()).unwrap();
    let brave = BraveSearch::new(&egress(), BTreeMap::new()).unwrap();
    // Brave bounds the query by words; SearXNG requires JSON output.
    let long = json!({"query":{"q":"word ".repeat(76)}});
    assert!(brave.validateParameters(&long).is_err());
    searxng.validateParameters(&long).unwrap();
    assert!(
        searxng
            .validateParameters(&json!({"query":{"format":"html"}}))
            .is_err()
    );
    // Brave requires HTTPS and a credential for its own endpoint.
    let mut config = binding("http://127.0.0.1:9/search");
    assert!(
        searxng
            .validateInstance(&config.instance, &config.scope)
            .is_ok()
    );
    config.instance.provider = "braveWeb".into();
    assert_eq!(
        brave
            .validateInstance(&config.instance, &config.scope)
            .unwrap_err()
            .code,
        "research.credential"
    );
}
