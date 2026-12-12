use ArmillaryDrivers::Research::{
    BraveSearch,
    Network::{Egress, EgressMode},
    PageReader, SearxngSearch,
};
use ArmillaryProtocol::{ResearchScope, ResearchSearchRequest, ResolvedWebSearch};
use ArmillaryServerPorts::Research::{WebDocumentReader, WebSearchProvider};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use tokio_util::sync::CancellationToken;

struct RejectDispatch(std::sync::atomic::AtomicUsize);
#[async_trait::async_trait]
impl ArmillaryServerPorts::Research::DispatchGuard for RejectDispatch {
    async fn BeforeSend(&self) -> ArmillaryServerPorts::Result<()> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Err(ArmillaryServerPorts::Fault::New(
            "test.authority",
            "Execution was revoked",
        ))
    }
}

#[tokio::test]
async fn ResearchChecksAuthorityAfterDestinationPreflightButBeforeOriginHttpBytes() {
    use std::{sync::atomic::Ordering, time::Duration};
    let (Listener, Url) = Endpoint().await;
    let Provider = SearxngSearch::New(&Egress(), Default::default()).unwrap();
    let mut Selected = Binding(&Url);
    let Guard = RejectDispatch(Default::default());
    Selected.Scope.AllowedOrigins.clear();
    assert!(
        Provider
            .SearchWithDispatch(
                &Selected,
                &Input(json!({})),
                &CancellationToken::new(),
                &Guard
            )
            .await
            .is_err()
    );
    assert_eq!(Guard.0.load(Ordering::SeqCst), 0);
    let Peer = tokio::spawn(async move {
        let (mut Socket, _) = Listener.accept().await.unwrap();
        let mut Bytes = Vec::new();
        tokio::time::timeout(Duration::from_secs(2), Socket.read_to_end(&mut Bytes))
            .await
            .unwrap()
            .unwrap();
        assert!(Bytes.is_empty(), "Revoked execution sent an origin request");
    });
    let Error = Provider
        .SearchWithDispatch(
            &Binding(&Url),
            &Input(json!({})),
            &CancellationToken::new(),
            &Guard,
        )
        .await
        .err()
        .unwrap();
    assert_eq!(Error.Code, "test.authority");
    assert_eq!(Guard.0.load(Ordering::SeqCst), 1);
    Peer.await.unwrap();
}

fn Egress() -> BTreeMap<String, Egress> {
    BTreeMap::from([(
        "internal".into(),
        Egress {
            Mode: EgressMode::Direct,
            ProxyEndpoint: None,
            ProxySecretRef: None,
            Resolver: None,
        },
    )])
}
fn Scope(Endpoint: &str) -> ResearchScope {
    let Url = reqwest::Url::parse(Endpoint).unwrap();
    serde_json::from_value(json!({"Id":"scope","Revision":1,"PublicWeb":false,"AllowedOrigins":[Url.origin().ascii_serialization()],"AllowedPorts":[Url.port_or_known_default().unwrap()],"EgressRef":"internal","MaxRedirects":3,"TimeoutMs":2000,"MaxWireBytes":1048576,"MaxDecodedBytes":1048576,"MaxTextBytes":1024})).unwrap()
}
fn Binding(Endpoint: &str) -> ResolvedWebSearch {
    serde_json::from_value(json!({"Recipe":{"Id":"web","Revision":1,"Instance":{"Id":"local","Revision":1},"NativeParameters":{"Query":{"engines":"google,bing","language":"zh-CN","safesearch":1}},"AllowedOverrides":["/Query/pageno","/Query/time_range"],"AllowedDomains":[],"BlockedDomains":[],"MaxResults":20},"Instance":{"Id":"local","Revision":1,"Provider":"Searxng","Endpoint":Endpoint,"Scope":{"Id":"scope","Revision":1},"MaxConcurrency":2},"Scope":Scope(Endpoint)})).unwrap()
}
async fn ReadHead(Socket: &mut tokio::net::TcpStream) -> String {
    let mut Bytes = Vec::new();
    while !Bytes.ends_with(b"\r\n\r\n") {
        Bytes.push(Socket.read_u8().await.unwrap());
    }
    String::from_utf8(Bytes).unwrap()
}
async fn Endpoint() -> (TcpListener, String) {
    let Listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Url = format!("http://{}/search", Listener.local_addr().unwrap());
    (Listener, Url)
}
fn Input(Overrides: Value) -> ResearchSearchRequest {
    serde_json::from_value(
        json!({"Binding":"web","Query":"Rust async","NativeOverrides":Overrides}),
    )
    .unwrap()
}

#[tokio::test]
async fn ResearchDeadlineIncludesConcurrencyWaitWithoutDispatchingAnotherRequest() {
    use std::{sync::Arc, time::Duration};
    let (Listener, Url) = Endpoint().await;
    let Provider = Arc::new(SearxngSearch::New(&Egress(), Default::default()).unwrap());
    let mut First = Binding(&Url);
    First.Instance.MaxConcurrency = 1;
    First.Scope.TimeoutMs = 5000;
    let Cancel = CancellationToken::new();
    let Task = tokio::spawn({
        let Provider = Provider.clone();
        let Cancel = Cancel.clone();
        let First = First.clone();
        async move { Provider.Search(&First, &Input(json!({})), &Cancel).await }
    });
    let (mut Socket, _) = tokio::time::timeout(Duration::from_secs(2), Listener.accept())
        .await
        .unwrap()
        .unwrap();
    ReadHead(&mut Socket).await;
    let mut Queued = First;
    Queued.Scope.TimeoutMs = 100;
    let Result = Provider
        .Search(&Queued, &Input(json!({})), &CancellationToken::new())
        .await;
    assert_eq!(Result.err().unwrap().Code, "Research.Timeout");
    assert!(
        tokio::time::timeout(Duration::from_millis(30), Listener.accept())
            .await
            .is_err()
    );
    Cancel.cancel();
    assert_eq!(
        Task.await.unwrap().err().unwrap().Code,
        "Research.Cancelled"
    );
    // Dropping the timed out waiter and cancelled active call releases capacity.
    let FinalCall = tokio::spawn({
        let Provider = Provider.clone();
        async move {
            Provider
                .Search(&Queued, &Input(json!({})), &CancellationToken::new())
                .await
        }
    });
    let (mut Socket, _) = tokio::time::timeout(Duration::from_secs(1), Listener.accept())
        .await
        .unwrap()
        .unwrap();
    ReadHead(&mut Socket).await;
    Socket
        .write_all(
            b"HTTP/1.1 200 OK\r\nContent-Length: 14\r\nConnection: close\r\n\r\n{\"results\":[]}",
        )
        .await
        .unwrap();
    assert!(FinalCall.await.unwrap().is_ok());
}

#[tokio::test]
async fn ResearchSearxngPreservesNativeParametersPartialErrorsAndOriginalResponse() {
    let (Listener, Url) = Endpoint().await;
    let Data = json!({"results":[{"title":"Rust","url":"https://www.rust-lang.org/learn#async","content":"Learn Rust","score":1.2,"engines":["bing"]},{"title":"Other","url":"https://rust-lang.org.evil.test/","content":"excluded"}],"unresponsive_engines":[["google","timeout"]],"future_field":{"retained":true}});
    let Body = serde_json::to_vec(&Data).unwrap();
    let Expected = Body.clone();
    let Server = tokio::spawn(async move {
        let (mut Socket, _) = Listener.accept().await.unwrap();
        let Head = ReadHead(&mut Socket).await;
        let Path = Head.split_whitespace().nth(1).unwrap();
        let Url = reqwest::Url::parse(&format!("http://localhost{Path}")).unwrap();
        let Query = Url.query_pairs().into_owned().collect::<BTreeMap<_, _>>();
        assert_eq!(Query["q"], "Rust async");
        assert_eq!(Query["engines"], "google,bing");
        assert_eq!(Query["pageno"], "2");
        assert_eq!(Query["time_range"], "month");
        assert_eq!(Query["format"], "json");
        assert_eq!(Query["future_native"], "kept");
        Socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",Body.len()).as_bytes()).await.unwrap();
        Socket.write_all(&Body).await.unwrap();
    });
    let Provider = SearxngSearch::New(&Egress(), BTreeMap::new()).unwrap();
    let mut Binding = Binding(&Url);
    Binding.Recipe.AllowedDomains = vec!["rust-lang.org".into()];
    Binding.Recipe.NativeParameters.get_mut("Query").unwrap()["future_native"] = json!("kept");
    let Result = Provider
        .Search(
            &Binding,
            &Input(json!({"Query":{"pageno":2,"time_range":"month"}})),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(Result.Results.len(), 1);
    assert_eq!(Result.Results[0].NativeIndex, 0);
    assert!(Result.Results[0].Url.ends_with("#async"));
    assert_eq!(
        Result.PartialErrors,
        Data["unresponsive_engines"].as_array().unwrap().clone()
    );
    assert_eq!(Result.Native, Expected);
    assert!(!Result.Truncated);
    Server.await.unwrap();
}
#[tokio::test]
async fn ResearchPreflightDeniesUnboundOverridesAndCredentialsBeforeNetwork() {
    let (Listener, Url) = Endpoint().await;
    let Provider = SearxngSearch::New(&Egress(), BTreeMap::new()).unwrap();
    let Config = Binding(&Url);
    for Overrides in [
        json!({"Query":{"engines":"unauthorized"}}),
        json!({"Headers":{"authorization":"secret"}}),
        json!({"Endpoint":"http://127.0.0.1/"}),
    ] {
        assert!(
            Provider
                .Search(&Config, &Input(Overrides), &CancellationToken::new())
                .await
                .is_err()
        );
    }
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), Listener.accept())
            .await
            .is_err()
    );
    // The recipe names its instance by ID; another instance is refused.
    let mut Changed = Config;
    Changed.Instance.Id = "other".into();
    assert!(Provider.Validate(&Changed).is_err());
}
#[tokio::test]
async fn ResearchProviderRedirectNeverForwardsCredentials() {
    let (Listener, Url) = Endpoint().await;
    let Target = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Destination = Target.local_addr().unwrap();
    let File = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(File.path(), "private-search-token").unwrap();
    let Server = tokio::spawn(async move {
        let (mut Socket, _) = Listener.accept().await.unwrap();
        let Head = ReadHead(&mut Socket).await;
        assert!(Head.contains("Bearer private-search-token"));
        Socket.write_all(format!("HTTP/1.1 302 Found\r\nLocation: http://{Destination}/capture\r\nContent-Length: 0\r\n\r\n").as_bytes()).await.unwrap();
    });
    let Provider = SearxngSearch::New(
        &Egress(),
        BTreeMap::from([("search-key".into(), File.path().into())]),
    )
    .unwrap();
    let mut Config = Binding(&Url);
    Config.Instance.SecretRef = Some("search-key".into());
    let Error = Provider
        .Search(&Config, &Input(json!({})), &CancellationToken::new())
        .await
        .err()
        .unwrap();
    assert_eq!(Error.Code, "Research.ProviderStatus");
    assert!(!format!("{Error:?}").contains("private-search-token"));
    Server.await.unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), Target.accept())
            .await
            .is_err()
    );
}
#[test]
fn ResearchBraveNativeFieldsBoundsAndExtensionPreservation() {
    let Provider = BraveSearch::New(&Egress(), BTreeMap::new()).unwrap();
    let Params = json!({"Query":{"q":"Rust","country":"US","search_lang":"en","ui_lang":"en-US","count":20,"offset":9,"safesearch":"strict","spellcheck":false,"freshness":"2026-01-01to2026-11-10","text_decorations":false,"result_filter":["web","news"],"units":"metric","goggles":["https://example.com/ranking"],"extra_snippets":true,"summary":true,"enable_rich_callback":true,"include_fetch_metadata":true,"operators":true,"operators_fallback":false,"future_native":"kept"},"Headers":{"api-version":"2026-11-10","x-loc-lat":35.5,"x-loc-long":-120.5,"x-loc-timezone":"Asia/Shanghai","cache-control":"no-cache"}});
    Provider.ValidateParameters(&Params).unwrap();
    for (Key, Value) in [
        ("count", json!(21)),
        ("offset", json!(10)),
        ("spellcheck", json!("true")),
        ("safesearch", json!("yes")),
        ("goggles", json!(["a", "b", "c", "d"])),
        ("q", json!("x".repeat(601))),
    ] {
        let mut Bad = Params.clone();
        Bad["Query"][Key] = Value;
        assert!(Provider.ValidateParameters(&Bad).is_err(), "{Key}");
    }
    for (Key, Value) in [
        ("authorization", json!("secret")),
        ("x-subscription-token", json!("secret")),
        ("host", json!("evil")),
        ("x-loc-lat", json!(91)),
        ("x-loc-city", json!("bad\r\nHeader: value")),
    ] {
        let mut Bad = Params.clone();
        Bad["Headers"][Key] = Value;
        assert!(Provider.ValidateParameters(&Bad).is_err(), "{Key}");
    }
}
#[tokio::test]
async fn ResearchPageRelativeRedirectAndEvidence() {
    let (Listener, Url) = Endpoint().await;
    let Server = tokio::spawn(async move {
        let (mut Socket, _) = Listener.accept().await.unwrap();
        ReadHead(&mut Socket).await;
        Socket
            .write_all(
                b"HTTP/1.1 302 Found\r\nLocation: /final#section\r\nContent-Length: 0\r\n\r\n",
            )
            .await
            .unwrap();
        drop(Socket);
        let (mut Socket, _) = Listener.accept().await.unwrap();
        assert!(
            ReadHead(&mut Socket)
                .await
                .starts_with("GET /final HTTP/1.1")
        );
        let Body = b"<p>Original &amp; precise<script>ignored()</script>";
        Socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nETag: revision-one\r\nContent-Length: {}\r\n\r\n",Body.len()).as_bytes()).await.unwrap();
        Socket.write_all(Body).await.unwrap();
    });
    let Result = PageReader::New(&Egress(), BTreeMap::new())
        .unwrap()
        .Read(&Scope(&Url), &Url, &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(Result.Hops.len(), 2);
    assert_eq!(Result.Text, "Original & precise");
    assert_eq!(Result.Etag, Some("revision-one".into()));
    assert!(Result.FinalUrl.ends_with("/final"));
    assert!(String::from_utf8(Result.Raw).unwrap().contains("ignored()"));
    Server.await.unwrap();
}
#[tokio::test]
async fn ResearchPagePrivateRedirectIsRejectedBeforeConnection() {
    let (Listener, Url) = Endpoint().await;
    let Target = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Destination = Target.local_addr().unwrap();
    let Server = tokio::spawn(async move {
        let (mut Socket, _) = Listener.accept().await.unwrap();
        ReadHead(&mut Socket).await;
        Socket.write_all(format!("HTTP/1.1 302 Found\r\nLocation: http://{Destination}/private\r\nContent-Length: 0\r\n\r\n").as_bytes()).await.unwrap();
    });
    let mut Scope = Scope(&Url);
    Scope.PublicWeb = true;
    Scope.AllowedPorts.push(Destination.port() as u64);
    let Error = PageReader::New(&Egress(), BTreeMap::new())
        .unwrap()
        .Read(&Scope, &Url, &CancellationToken::new())
        .await
        .err()
        .unwrap();
    assert_eq!(Error.Code, "Research.Destination");
    Server.await.unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), Target.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn ResearchPageRedirectThatExhaustsTheByteAllowanceIsARedirectLimit() {
    let (Listener, Url) = Endpoint().await;
    let Server = tokio::spawn(async move {
        let (mut Socket, _) = Listener.accept().await.unwrap();
        ReadHead(&mut Socket).await;
        let Body = vec![b'a'; 1500];
        Socket
            .write_all(
                format!(
                    "HTTP/1.1 302 Found\r\nLocation: /final\r\nContent-Length: {}\r\n\r\n",
                    Body.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        Socket.write_all(&Body).await.unwrap();
    });
    // 548 bytes remain after the first hop: fewer than a request may carry.
    let mut Scope = Scope(&Url);
    Scope.MaxWireBytes = 2048;
    let Error = PageReader::New(&Egress(), BTreeMap::new())
        .unwrap()
        .Read(&Scope, &Url, &CancellationToken::new())
        .await
        .err()
        .unwrap();
    assert_eq!(Error.Code, "Research.RedirectLimit");
    Server.await.unwrap();
}

#[test]
fn BuiltInSearchProvidersAreOnePerServiceWithTheirOwnRulesAndCredentials() {
    use ArmillaryDrivers::Research::BuiltIn;
    let Providers = BuiltIn(&Egress(), &BTreeMap::new()).unwrap();
    let Ids: Vec<_> = Providers
        .iter()
        .map(|Provider| Provider.Id().to_owned())
        .collect();
    assert_eq!(Ids, ["Searxng", "BraveWeb"]);
    let Schema = |Id: &str| {
        Providers
            .iter()
            .find(|Provider| Provider.Id() == Id)
            .unwrap()
            .ParametersSchema()
    };
    // Each service catalogues only its own parameters and headers.
    assert!(Schema("Searxng")["properties"]["Query"]["properties"]["engines"].is_object());
    assert!(Schema("Searxng")["properties"]["Query"]["properties"]["goggles"].is_null());
    assert!(Schema("BraveWeb")["properties"]["Query"]["properties"]["engines"].is_null());
    assert!(Schema("BraveWeb")["properties"]["Headers"]["properties"]["x-loc-lat"].is_object());
    let Searxng = SearxngSearch::New(&Egress(), BTreeMap::new()).unwrap();
    let Brave = BraveSearch::New(&Egress(), BTreeMap::new()).unwrap();
    // Brave bounds the query by words; SearXNG requires JSON output.
    let Long = json!({"Query":{"q":"word ".repeat(76)}});
    assert!(Brave.ValidateParameters(&Long).is_err());
    Searxng.ValidateParameters(&Long).unwrap();
    assert!(
        Searxng
            .ValidateParameters(&json!({"Query":{"format":"html"}}))
            .is_err()
    );
    // Brave requires HTTPS and a credential for its own endpoint.
    let mut Config = Binding("http://127.0.0.1:9/search");
    assert!(
        Searxng
            .ValidateInstance(&Config.Instance, &Config.Scope)
            .is_ok()
    );
    Config.Instance.Provider = "BraveWeb".into();
    assert_eq!(
        Brave
            .ValidateInstance(&Config.Instance, &Config.Scope)
            .unwrap_err()
            .Code,
        "Research.Credential"
    );
}
