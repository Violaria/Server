//! Gemini cached content: created on a Session's first request, named by later
//! ones, extended near expiry, recreated once when the provider lost it, left
//! out below the model's minimum and when the held fields change.
mod NativeSupport;
use ArmillaryDrivers::{ModelDriver, Native::GeminiDriver};
use ArmillaryServerPorts::{
    CachedContents::{CachedContent, CachedContents},
    Native::NativeResponses,
    Result, TextMessage, ToolSpec,
};
use NativeSupport::*;
use async_trait::async_trait;
use axum::{
    Router,
    body::Bytes,
    extract::{OriginalUri, State},
    http::{Method, StatusCode, header},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex},
};

#[derive(Default)]
struct Memory(Mutex<BTreeMap<(String, String), CachedContent>>);
#[async_trait]
impl CachedContents for Memory {
    async fn CachedContent(&self, Session: &str, Binding: &str) -> Result<Option<CachedContent>> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .get(&(Session.into(), Binding.into()))
            .cloned())
    }
    async fn RecordCachedContent(&self, Content: &CachedContent) -> Result<()> {
        self.0.lock().unwrap().insert(
            (Content.SessionId.clone(), Content.Binding.clone()),
            Content.clone(),
        );
        Ok(())
    }
    async fn ForgetCachedContent(&self, Session: &str, Binding: &str) -> Result<()> {
        self.0
            .lock()
            .unwrap()
            .remove(&(Session.into(), Binding.into()));
        Ok(())
    }
}

/// The provider: what each call asked for, and the answers queued for creation
/// and generation; without a queued answer they succeed.
#[derive(Default)]
struct Provider {
    Calls: Mutex<Vec<Value>>,
    Created: Mutex<u64>,
    Creations: Mutex<VecDeque<u16>>,
    Generations: Mutex<VecDeque<u16>>,
}
fn Generated() -> Value {
    json!({"candidates":[{"index":0,"content":{"role":"model","parts":[{"text":"done"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":2100,"candidatesTokenCount":5,"cachedContentTokenCount":2000}})
}
async fn Answer(
    State(Provider): State<Arc<Provider>>,
    Method: Method,
    OriginalUri(Uri): OriginalUri,
    Body: Bytes,
) -> (StatusCode, [(header::HeaderName, &'static str); 1], String) {
    let Body: Value = serde_json::from_slice(&Body).unwrap_or(Value::Null);
    Provider
        .Calls
        .lock()
        .unwrap()
        .push(json!({"method":Method.as_str(),"path":Uri.path(),"query":Uri.query(),"body":Body}));
    let Json = [(header::CONTENT_TYPE, "application/json")];
    let Path = Uri.path();
    if Path.ends_with("/cachedContents") {
        if let Some(Status) = Provider.Creations.lock().unwrap().pop_front() {
            return (
                StatusCode::from_u16(Status).unwrap(),
                Json,
                json!({"error":{"code":Status,"message":"Cached content is too small"}})
                    .to_string(),
            );
        }
        let mut Created = Provider.Created.lock().unwrap();
        *Created += 1;
        let Expire = chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now())
            + chrono::Duration::seconds(3600);
        return (
            StatusCode::OK,
            Json,
            json!({"name":format!("cachedContents/c{Created}"),"model":Body["model"],"expireTime":Expire.to_rfc3339(),"usageMetadata":{"totalTokenCount":2000}}).to_string(),
        );
    }
    if Path.contains("/cachedContents/") {
        let Expire = chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now())
            + chrono::Duration::seconds(3600);
        return (
            StatusCode::OK,
            Json,
            json!({"expireTime":Expire.to_rfc3339()}).to_string(),
        );
    }
    if let Some(Status) = Provider.Generations.lock().unwrap().pop_front() {
        return (StatusCode::from_u16(Status).unwrap(), Json, json!({"error":{"code":Status,"message":"CachedContent not found (or permission denied)"}}).to_string());
    }
    (StatusCode::OK, Json, Generated().to_string())
}

struct Setup {
    Fixture: Fixture,
    Driver: GeminiDriver,
    Provider: Arc<Provider>,
    Memory: Arc<Memory>,
}
async fn Setup(Parameters: Value) -> Setup {
    let mut Fixture = Fixture::New().await;
    let Provider = Arc::new(Provider::default());
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Address = Listener.local_addr().unwrap();
    let App = Router::new().fallback(Answer).with_state(Provider.clone());
    tokio::spawn(async move { axum::serve(Listener, App).await.unwrap() });
    let Instance = &mut Fixture.Context.Snapshot.Instance;
    Instance.Driver = "Gemini".into();
    Instance.Endpoint = format!("http://{Address}/v1beta");
    Instance.Parameters = Parameters;
    Fixture.Context.Snapshot.Binding.ContextTokens = 16384;
    Fixture.Context.Snapshot.Binding.Parameters = json!({});
    let MemorySink = Arc::new(Memory::default());
    let Driver = GeminiDriver {
        Transport: Fixture.Driver.Transport.clone(),
        Responses: Arc::new(
            NativeResponses::New(Fixture.Artifacts.clone()).WithCachedContents(MemorySink.clone()),
        ),
    };
    Setup {
        Fixture,
        Driver,
        Provider,
        Memory: MemorySink,
    }
}
fn Caching() -> Value {
    json!({"ContextMeter":"Utf8Estimate","Stream":false,"IdleTimeoutSeconds":5,"CachedContent":true})
}
impl Setup {
    /// One request with `tools`; its usage as the sink last saw it.
    async fn Infer(&self, Tools: &[ToolSpec]) -> Result<Value> {
        let Recorder = Sink::default();
        self.Driver
            .InferMeasured(
                &self.Fixture.Context.Inference(),
                &[TextMessage("User", "question")],
                Tools,
                64,
                &Recorder,
            )
            .await?;
        let Events = Recorder.0.lock().await;
        Ok(Events
            .iter()
            .rev()
            .find(|(Key, _)| Key == "usage")
            .map(|(_, Usage)| Usage.clone())
            .unwrap_or_default())
    }
    /// The calls since the last look.
    fn Calls(&self) -> Vec<Value> {
        std::mem::take(&mut *self.Provider.Calls.lock().unwrap())
    }
    fn Record(&self) -> Option<CachedContent> {
        self.Memory.0.lock().unwrap().values().next().cloned()
    }
}
fn Storage(Usage: &Value) -> Option<Value> {
    Usage["Quantities"]
        .as_array()
        .unwrap()
        .iter()
        .find(|Quantity| Quantity["Metric"] == "CacheStorage")
        .cloned()
}
fn Other() -> ToolSpec {
    let mut Tool = Tool();
    Tool.Name = "Write".into();
    Tool
}

#[tokio::test]
async fn LaterRequestsNameTheCachedContentInPlaceOfItsFields() {
    let Setup = Setup(Caching()).await;
    let Usage = Setup.Infer(&[Tool()]).await.unwrap();
    let Calls = Setup.Calls();
    assert_eq!(Calls.len(), 2);
    let Created = &Calls[0];
    assert_eq!(Created["method"], "POST");
    assert_eq!(Created["path"], "/v1beta/cachedContents");
    assert_eq!(Created["body"]["model"], "models/opaque");
    assert_eq!(Created["body"]["ttl"], "3600s");
    assert_eq!(
        Created["body"]["tools"][0]["functionDeclarations"][0]["name"],
        "Read"
    );
    let Generate = &Calls[1]["body"];
    assert_eq!(Calls[1]["path"], "/v1beta/models/opaque:generateContent");
    assert_eq!(Generate["cachedContent"], "cachedContents/c1");
    for Field in ["systemInstruction", "tools", "toolConfig"] {
        assert!(Generate.get(Field).is_none(), "{Field}");
    }
    assert_eq!(
        Storage(&Usage).unwrap(),
        json!({"Metric":"CacheStorage","Unit":"TokenHour","Quantity":"2000","Provenance":"Estimated"})
    );
    let Record = Setup.Record().unwrap();
    assert_eq!(Record.SessionId, "s");
    assert_eq!(Record.Binding, "b@1");
    assert_eq!(Record.Name.as_deref(), Some("cachedContents/c1"));
    assert_eq!(Record.Tokens, 2000);

    // The second request names it and creates nothing.
    let Usage = Setup.Infer(&[Tool()]).await.unwrap();
    let Calls = Setup.Calls();
    assert_eq!(Calls.len(), 1);
    assert_eq!(Calls[0]["body"]["cachedContent"], "cachedContents/c1");
    assert!(Calls[0]["body"].get("tools").is_none());
    assert!(Storage(&Usage).is_none());
    let Cached = Usage["Quantities"]
        .as_array()
        .unwrap()
        .iter()
        .find(|Quantity| Quantity["Metric"] == "CacheRead")
        .unwrap();
    assert_eq!(Cached["Quantity"], "2000");
}

#[tokio::test]
async fn OtherToolsGoInFullAndTheNextRequestCachesThem() {
    let Setup = Setup(Caching()).await;
    Setup.Infer(&[Tool()]).await.unwrap();
    Setup.Calls();
    Setup.Infer(&[Tool(), Other()]).await.unwrap();
    let Calls = Setup.Calls();
    assert_eq!(Calls.len(), 2);
    assert_eq!(Calls[0]["method"], "DELETE");
    assert_eq!(Calls[0]["path"], "/v1beta/cachedContents/c1");
    let Generate = &Calls[1]["body"];
    assert!(Generate.get("cachedContent").is_none());
    assert_eq!(
        Generate["tools"][0]["functionDeclarations"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert!(Setup.Record().is_none());
    Setup.Infer(&[Tool(), Other()]).await.unwrap();
    let Calls = Setup.Calls();
    assert_eq!(Calls[0]["path"], "/v1beta/cachedContents");
    assert_eq!(Calls[1]["body"]["cachedContent"], "cachedContents/c2");
}

#[tokio::test]
async fn ALostCachedContentIsCreatedAgainAndTheRequestSentOnceMore() {
    let Setup = Setup(Caching()).await;
    Setup.Infer(&[Tool()]).await.unwrap();
    Setup.Calls();
    Setup.Provider.Generations.lock().unwrap().push_back(404);
    let Usage = Setup.Infer(&[Tool()]).await.unwrap();
    let Calls = Setup.Calls();
    let Paths: Vec<_> = Calls.iter().map(|Call| Call["path"].clone()).collect();
    assert_eq!(
        Paths,
        [
            "/v1beta/models/opaque:generateContent",
            "/v1beta/cachedContents",
            "/v1beta/models/opaque:generateContent"
        ]
    );
    assert_eq!(Calls[0]["body"]["cachedContent"], "cachedContents/c1");
    assert_eq!(Calls[2]["body"]["cachedContent"], "cachedContents/c2");
    assert!(Calls[2]["body"].get("tools").is_none());
    assert_eq!(Storage(&Usage).unwrap()["Quantity"], "2000");
    assert_eq!(
        Setup.Record().unwrap().Name.as_deref(),
        Some("cachedContents/c2")
    );

    // A second refusal is the request's failure.
    Setup
        .Provider
        .Generations
        .lock()
        .unwrap()
        .extend([404, 404]);
    assert!(Setup.Infer(&[Tool()]).await.is_err());
    assert_eq!(Setup.Calls().len(), 3);
}

#[tokio::test]
async fn ContentBelowTheMinimumGoesInFullWithoutAnotherCreation() {
    let Setup = Setup(Caching()).await;
    Setup.Provider.Creations.lock().unwrap().push_back(400);
    let Usage = Setup.Infer(&[Tool()]).await.unwrap();
    let Calls = Setup.Calls();
    assert_eq!(Calls.len(), 2);
    assert!(Calls[1]["body"].get("cachedContent").is_none());
    assert!(Calls[1]["body"]["tools"].is_array());
    assert!(Storage(&Usage).is_none());
    let Record = Setup.Record().unwrap();
    assert!(Record.Name.is_none());
    Setup.Infer(&[Tool()]).await.unwrap();
    let Calls = Setup.Calls();
    assert_eq!(Calls.len(), 1);
    assert!(Calls[0]["body"]["tools"].is_array());
}

#[tokio::test]
async fn ACachedContentNearExpiryIsExtendedAndMetered() {
    let Setup = Setup(Caching()).await;
    Setup.Infer(&[Tool()]).await.unwrap();
    Setup.Calls();
    let Soon = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
        + 600_000;
    {
        let mut Records = Setup.Memory.0.lock().unwrap();
        Records.values_mut().next().unwrap().ExpiresAtMs = Soon;
    }
    let Usage = Setup.Infer(&[Tool()]).await.unwrap();
    let Calls = Setup.Calls();
    assert_eq!(Calls[0]["method"], "PATCH");
    assert_eq!(Calls[0]["path"], "/v1beta/cachedContents/c1");
    assert_eq!(Calls[0]["query"], "updateMask=ttl");
    assert_eq!(Calls[0]["body"], json!({"ttl":"3600s"}));
    assert_eq!(Calls[1]["body"]["cachedContent"], "cachedContents/c1");
    assert_eq!(Storage(&Usage).unwrap()["Quantity"], "2000");
    assert!(Setup.Record().unwrap().ExpiresAtMs > Soon + 1_800_000);
}

#[tokio::test]
async fn WithoutTheParameterRequestsGoInFull() {
    let mut Parameters = Caching();
    Parameters["CachedContent"] = json!(false);
    let Setup = Setup(Parameters).await;
    Setup.Infer(&[Tool()]).await.unwrap();
    let Calls = Setup.Calls();
    assert_eq!(Calls.len(), 1);
    assert!(Calls[0]["body"]["tools"].is_array());
    assert!(Setup.Record().is_none());
    assert!(Setup.Fixture.Backend.Requests.lock().await.is_empty());
}

#[tokio::test]
async fn InstancesStateABooleanAndABoundedLifetime() {
    let Setup = Setup(Caching()).await;
    let mut Instance = Setup.Fixture.Context.Snapshot.Instance.clone();
    Instance.Parameters["CachedContentTtlSeconds"] = json!(7200);
    Setup.Driver.ValidateInstance(&Instance).unwrap();
    for (Name, Value) in [
        ("CachedContent", json!("yes")),
        ("CachedContentTtlSeconds", json!(10)),
        ("CachedContentTtlSeconds", json!(1_000_000)),
    ] {
        let mut Invalid = Instance.clone();
        Invalid.Parameters[Name] = Value;
        assert!(Setup.Driver.ValidateInstance(&Invalid).is_err(), "{Name}");
    }
    let Schema = Setup.Driver.Manifest().InstanceParametersSchema.unwrap();
    assert_eq!(
        Schema["properties"]["CachedContentTtlSeconds"]["default"],
        3600
    );
    assert_eq!(Schema["properties"]["CachedContent"]["type"], "boolean");
}
