//! HTTP connections, credential references and resource capacity shared by adapters.
use crate::{ApiUrl, BoundedBody};
use ArmillaryProtocol::BackendInstance;
use ArmillaryServerPorts::{Fault, ResourceScheduler, Result};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc, time::Duration};
use tokio::sync::Semaphore;
const MaxEvent: usize = 1_048_576;
/// Longest wait for a TCP/TLS connection to any model endpoint.
pub(crate) const ConnectLimit: Duration = Duration::from_secs(10);
/// Longest wait for a complete model roster during an instance probe.
pub(crate) const ProbeLimit: Duration = Duration::from_secs(10);
/// Pages of a model list one probe reads.
pub(crate) const ModelListPages: usize = 10;
/// OpenAI "Error codes" guide, API errors table: 401 invalid authentication or
/// API key, 403 unsupported country or region, 429 rate limit or exhausted
/// quota. Each is decided before a request reaches a model.
pub(crate) const OpenaiRefusals: &[u16] = &[401, 403, 429];

#[derive(Clone)]
pub struct HttpTransport {
    Client: reqwest::Client,
    LocalClient: reqwest::Client,
    Secrets: Arc<BTreeMap<String, PathBuf>>,
    Credentials: Option<Arc<dyn ArmillaryServerPorts::Credentials::CredentialProvider>>,
    pub Scheduler: Arc<ResourceScheduler>,
}
impl HttpTransport {
    pub fn New(Secrets: BTreeMap<String, PathBuf>) -> Result<Self> {
        let Client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(ConnectLimit)
            .build()
            .map_err(|_| Fault::New("Driver.Client", "Could not initialize HTTP transport"))?;
        let LocalClient = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(ConnectLimit)
            .build()
            .map_err(|_| {
                Fault::New("Driver.Client", "Could not initialize local HTTP transport")
            })?;
        Ok(Self {
            Client,
            LocalClient,
            Secrets: Arc::new(Secrets),
            Credentials: None,
            Scheduler: Arc::new(ResourceScheduler::default()),
        })
    }
    pub fn WithCredentials(
        mut self,
        Provider: Arc<dyn ArmillaryServerPorts::Credentials::CredentialProvider>,
    ) -> Self {
        self.Credentials = Some(Provider);
        self
    }
    pub fn ValidateInstance(&self, Instance: &BackendInstance, Allowed: &[&str]) -> Result<()> {
        let Url = reqwest::Url::parse(&Instance.Endpoint)
            .map_err(|_| Fault::New("Instance.Endpoint", "Endpoint URL is invalid"))?;
        if !["http", "https"].contains(&Url.scheme())
            || !Url.username().is_empty()
            || Url.password().is_some()
            || Url.query().is_some()
            || Url.fragment().is_some()
        {
            return Err(Fault::New(
                "Instance.Endpoint",
                "Endpoint must be HTTP(S) without embedded credentials, query or fragment",
            ));
        }
        if Instance.MaxConcurrency == 0
            || Instance.MaxConcurrency > ArmillaryServerPorts::Limits::ResourceGroupCapacity
            || Instance.ResourceGroup.is_empty()
        {
            return Err(Fault::New(
                "Instance.Capacity",
                format!(
                    "Resource capacity must be between 1 and {}",
                    ArmillaryServerPorts::Limits::ResourceGroupCapacity
                ),
            ));
        }
        let Parameters = Instance.Parameters.as_object().ok_or_else(|| {
            Fault::New(
                "Instance.Parameters",
                "Instance parameters must be an object",
            )
        })?;
        for (Key, Value) in Parameters {
            let Valid = match Key.as_str() {
                "IdleTimeoutSeconds" => Value.as_u64().is_some_and(|Number| {
                    (1..=crate::Limits::IdleTimeoutSeconds).contains(&Number)
                }),
                "KeepAliveSeconds" => Value
                    .as_u64()
                    .is_some_and(|Number| Number <= crate::Limits::KeepAliveSeconds),
                "NumGpu" => Value
                    .as_u64()
                    .is_some_and(|Number| Number <= crate::Limits::GpuCount),
                _ => false,
            };
            if !Allowed.contains(&Key.as_str()) || !Valid {
                return Err(Fault::New(
                    "Instance.Parameters",
                    "Unknown or invalid transport parameter",
                )
                .Param("Parameter", Key.clone()));
            }
        }
        if let Some(Key) = &Instance.SecretRef
            && !self.Secrets.contains_key(Key)
            && !self
                .Credentials
                .as_ref()
                .is_some_and(|Credentials| Credentials.AcceptsReference(Key))
        {
            return Err(
                Fault::New("Secret.Missing", "Secret reference is not configured")
                    .Param("SecretRef", Key.clone()),
            );
        }
        Ok(())
    }
    pub(crate) async fn Secret(&self, Instance: &BackendInstance) -> Result<Option<String>> {
        let Some(Key) = &Instance.SecretRef else {
            return Ok(None);
        };
        self.SecretValue(Key).await.map(Some)
    }
    /// Status uses the same bounded reader as dispatch and never returns paths or values.
    pub async fn CredentialStatus(
        &self,
        Key: &str,
    ) -> Result<ArmillaryProtocol::GatewayCredentialStatus> {
        if !self.Secrets.contains_key(Key)
            && let Some(Provider) = self
                .Credentials
                .as_ref()
                .filter(|Credentials| Credentials.AcceptsReference(Key))
        {
            return Provider.Status(Key).await;
        }
        Ok(ArmillaryProtocol::GatewayCredentialStatus {
            SecretRef: Key.into(),
            Configured: self.Secrets.contains_key(Key),
            Ready: Some(self.SecretValue(Key).await.is_ok()),
            Revision: None,
            Writable: Some(false),
        })
    }
    pub(crate) async fn SecretValue(&self, Key: &str) -> Result<String> {
        if !self.Secrets.contains_key(Key)
            && let Some(Provider) = self
                .Credentials
                .as_ref()
                .filter(|Credentials| Credentials.AcceptsReference(Key))
        {
            return Provider.Value(Key).await;
        }
        let Path = self
            .Secrets
            .get(Key)
            .ok_or_else(|| Fault::New("Secret.Missing", "Secret reference is not configured"))?;
        let Meta = tokio::fs::metadata(Path)
            .await
            .map_err(|_| Fault::New("Secret.Unreadable", "Secret file is unavailable"))?;
        if !Meta.is_file() || Meta.len() > 16384 {
            return Err(Fault::New(
                "Secret.Invalid",
                "Secret file has an invalid type or size",
            ));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if Meta.permissions().mode() & 0o077 != 0 {
                return Err(Fault::New(
                    "Secret.Permissions",
                    "Secret file must not be accessible by group or others",
                ));
            }
        }
        let Value = tokio::fs::read_to_string(Path)
            .await
            .map_err(|_| Fault::New("Secret.Unreadable", "Secret file is unavailable"))?;
        let Value = Value.trim();
        if Value.is_empty() || Value.contains(['\r', '\n']) {
            return Err(Fault::New(
                "Secret.Invalid",
                "Secret must be a nonempty single line",
            ));
        }
        Ok(Value.to_string())
    }
    /// Resolve Recipe references at dispatch. Existing adapter-owned headers cannot
    /// be silently replaced. The returned request contains secrets; never log it.
    pub async fn ApplyModelOptions(
        &self,
        mut Request: reqwest::Request,
        Options: &crate::Recipes::EffectiveRequest,
    ) -> Result<reqwest::Request> {
        crate::Recipes::ValidateOptions(Some(&ArmillaryProtocol::ModelRequestOptions {
            Headers: Some(Options.Headers.clone()),
            Query: Some(Options.Query.clone()),
            RemoveHeaders: None,
        }))?;
        for (Name, Value) in &Options.Headers {
            let Name = reqwest::header::HeaderName::from_bytes(Name.as_bytes())
                .map_err(|_| Fault::New("Model.RequestHeader", "Invalid request header name"))?;
            if Request.headers().contains_key(&Name) {
                return Err(Fault::New(
                    "Model.RequestHeader",
                    "Recipe conflicts with an adapter-owned request header",
                ));
            }
            let mut Resolved = reqwest::header::HeaderValue::from_str(
                &self.OptionValue(Value).await?,
            )
            .map_err(|_| Fault::New("Model.RequestHeader", "Invalid resolved request header"))?;
            Resolved.set_sensitive(true);
            Request.headers_mut().insert(Name, Resolved);
        }
        for Parameter in &Options.Query {
            let Value = self.OptionValue(&Parameter.Value).await?;
            Request
                .url_mut()
                .query_pairs_mut()
                .append_pair(&Parameter.Name, &Value);
        }
        Ok(Request)
    }
    async fn OptionValue(&self, Value: &ArmillaryProtocol::ModelRequestValue) -> Result<String> {
        if let Some(Reference) = &Value.SecretRef {
            Ok(format!(
                "{}{}",
                // A secret option that states no prefix is sent bare.
                Value.Prefix.as_deref().unwrap_or_default(),
                self.SecretValue(Reference).await?
            ))
        } else {
            Value.Value.clone().ok_or_else(|| {
                Fault::New("Model.RequestSecret", "Request option has no value source")
            })
        }
    }
    pub(crate) fn ClientFor(&self, Endpoint: &str) -> &reqwest::Client {
        let Local = reqwest::Url::parse(Endpoint)
            .ok()
            .and_then(|Url| Url.host().map(|Host| Host.to_owned()))
            .is_some_and(|Host| match Host {
                url::Host::Domain(Name) => Name == "localhost",
                url::Host::Ipv4(Ip) => Ip.is_loopback(),
                url::Host::Ipv6(Ip) => Ip.is_loopback(),
            });
        if Local {
            &self.LocalClient
        } else {
            &self.Client
        }
    }
    pub async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
        let Endpoint = ApiUrl(&Instance.Endpoint, "models");
        self.ProbeModels(Instance, &Endpoint).await
    }
    pub(crate) async fn ProbeModels(
        &self,
        Instance: &BackendInstance,
        Endpoint: &str,
    ) -> Result<Value> {
        self.ProbeModelsWith(Instance, Endpoint, |_| None).await
    }
    /// The model list at `endpoint`, keeping what `capabilities` reads from
    /// each entry under `modelCapabilities` by model.
    pub(crate) async fn ProbeModelsWith(
        &self,
        Instance: &BackendInstance,
        Endpoint: &str,
        Capabilities: fn(&Value) -> Option<Value>,
    ) -> Result<Value> {
        let Secret = self.Secret(Instance).await?;
        let mut Ids = Vec::new();
        let mut Reported = serde_json::Map::new();
        let mut After: Option<String> = None;
        // A paged list (`has_more`, continued `after` its last ID) is read to its end.
        for _ in 0..ModelListPages {
            let mut Request = self.ClientFor(Endpoint).get(Endpoint).timeout(ProbeLimit);
            if let Some(Last) = &After {
                Request = Request.query(&[("after", Last)]);
            }
            if let Some(Secret) = &Secret {
                Request = Request.bearer_auth(Secret);
            }
            let Response = Request
                .send()
                .await
                .map_err(|_| Fault::New("Model.Unavailable", "Model endpoint is unavailable"))?;
            if !Response.status().is_success() {
                return Err(
                    Fault::New("Model.Http", "Model endpoint rejected the probe")
                        .Param("Status", Response.status().as_u16() as u64),
                );
            }
            let Bytes = BoundedBody(Response, MaxEvent).await?;
            let Body: Value = serde_json::from_slice(&Bytes).map_err(|_| {
                Fault::New("Model.InvalidJson", "Model probe returned invalid JSON")
            })?;
            let mut Page = Vec::new();
            for Model in Body["data"].as_array().into_iter().flatten() {
                let Some(Id) = Model["id"].as_str() else {
                    continue;
                };
                if let Some(Value) = Capabilities(Model) {
                    Reported.insert(Id.into(), Value);
                }
                Page.push(Id.to_owned());
            }
            After = Page.last().cloned().filter(|_| Body["has_more"] == true);
            Ids.extend(Page);
            if After.is_none() {
                break;
            }
        }
        let mut Observation = json!({"Reachable":true,"Models":Ids,"CapabilitiesVerified":false,"Driver":Instance.Driver});
        if !Reported.is_empty() {
            Observation["ModelCapabilities"] = Value::Object(Reported);
        }
        Ok(Observation)
    }
    pub async fn Group(&self, Instance: &BackendInstance) -> Result<Arc<Semaphore>> {
        self.Scheduler
            .Group(&Instance.ResourceGroup, Instance.MaxConcurrency)
            .await
    }
}

/// A connect failure proves that this request did not reach the HTTP peer.
/// Timeout/read/status failures do not carry that proof. Secrets/URLs never enter facts.
pub(crate) fn RequestFailure(Error: reqwest::Error, Code: &str, Message: &str) -> Fault {
    let mut Fault = Fault::New(Code, Message);
    Fault.Inference = Some(Box::new(
        ArmillaryServerPorts::Gateway::Health::DriverFailure {
            Kind: if Error.is_connect() {
                ArmillaryServerPorts::Gateway::Health::FailureKind::BeforeRequest
            } else {
                ArmillaryServerPorts::Gateway::Health::FailureKind::Unknown
            },
            RetryAfterMs: None,
        },
    ));
    Fault
}
fn RetryAfter(Value: &str, Reference: std::time::SystemTime) -> Option<u64> {
    let Now = Reference
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_millis() as u64;
    let Delay = if Value.bytes().all(|Byte| Byte.is_ascii_digit()) && !Value.is_empty() {
        Value.parse::<u64>().ok()?.checked_mul(1000)?
    } else {
        let Date = chrono::DateTime::parse_from_rfc2822(Value)
            .ok()?
            .timestamp_millis();
        u64::try_from(Date).ok()?.saturating_sub(Now)
    };
    Some(Delay.min(ArmillaryServerPorts::Limits::ExactInteger.saturating_sub(Now)))
}
/// `refusals` are the statuses with which this provider documents that the
/// request was not executed. Any other status after dispatch proves nothing.
pub(crate) fn ResponseFailure(
    Response: &reqwest::Response,
    Refusals: &[u16],
    Code: &str,
    Message: &str,
) -> Fault {
    StatusFailure(
        Response.status().as_u16(),
        Response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|Header| Header.to_str().ok()),
        Refusals,
        Code,
        Message,
    )
}
/// The provider's own error message, which names the rejected field.
pub(crate) async fn Rejected(Fault: Fault, Response: reqwest::Response) -> Fault {
    let Ok(Body) = BoundedBody(Response, 16384).await else {
        return Fault;
    };
    let Ok(Value) = serde_json::from_slice::<Value>(&Body) else {
        return Fault;
    };
    match Value["error"]["message"].as_str() {
        Some(Text) => Fault.Param("Upstream", Text.chars().take(512).collect::<String>()),
        None => Fault,
    }
}
fn StatusFailure(
    Status: u16,
    Retry: Option<&str>,
    Refusals: &[u16],
    Code: &str,
    Message: &str,
) -> Fault {
    use ArmillaryServerPorts::Gateway::Health::{DriverFailure, FailureKind};
    let mut Fault = Fault::New(Code, Message).Param("Status", u64::from(Status));
    Fault.Inference = Some(Box::new(DriverFailure {
        Kind: if Refusals.contains(&Status) {
            FailureKind::RejectedBeforeExecution
        } else {
            FailureKind::Unknown
        },
        RetryAfterMs: Retry
            .and_then(|Value| RetryAfter(Value.trim(), std::time::SystemTime::now())),
    }));
    Fault
}
#[cfg(test)]
mod FailureTests {
    use super::*;
    #[test]
    fn OnlyDocumentedRefusalsProveNonExecution() {
        use ArmillaryServerPorts::Gateway::Health::FailureKind;
        for (Status, Kind) in [
            (429, FailureKind::RejectedBeforeExecution),
            (401, FailureKind::RejectedBeforeExecution),
            (500, FailureKind::Unknown),
            (400, FailureKind::Unknown),
        ] {
            let Fault = StatusFailure(Status, Some("2"), OpenaiRefusals, "Model.Http", "rejected");
            let Evidence = Fault.Inference.unwrap();
            assert_eq!(Evidence.Kind, Kind, "{Status}");
            assert_eq!(Evidence.RetryAfterMs, Some(2000));
        }
    }
    #[test]
    fn BracketedIpv6LoopbackUsesTheLocalClient() {
        let Transport = HttpTransport::New(BTreeMap::new()).unwrap();
        for Endpoint in [
            "http://[::1]:11434",
            "http://127.0.0.1:8000/v1",
            "http://localhost:1",
        ] {
            assert!(
                std::ptr::eq(Transport.ClientFor(Endpoint), &Transport.LocalClient),
                "{Endpoint}"
            );
        }
        for Endpoint in ["http://[2001:db8::1]:1", "http://10.0.0.7:8000"] {
            assert!(std::ptr::eq(
                Transport.ClientFor(Endpoint),
                &Transport.Client
            ));
        }
    }
    #[test]
    fn RetryAfterSecondsDatesAndInvalidValues() {
        let Reference = std::time::UNIX_EPOCH + Duration::from_secs(784111777);
        assert_eq!(RetryAfter("120", Reference), Some(120000));
        assert_eq!(
            RetryAfter("Sun, 06 Nov 1994 08:51:37 GMT", Reference),
            Some(120000)
        );
        assert_eq!(RetryAfter("-1", Reference), None);
        assert_eq!(RetryAfter("1.5", Reference), None);
        assert_eq!(RetryAfter("18446744073709551615", Reference), None);
        let mut Fault = Fault::New("example", "opaque");
        Fault.Inference = Some(Box::new(
            ArmillaryServerPorts::Gateway::Health::DriverFailure {
                Kind: ArmillaryServerPorts::Gateway::Health::FailureKind::BeforeRequest,
                RetryAfterMs: None,
            },
        ));
        let Wire = serde_json::to_value(&Fault).unwrap();
        assert!(Wire.get("inference").is_none());
        assert!(
            serde_json::from_value::<Fault>(Wire)
                .unwrap()
                .Inference
                .is_none()
        );
    }
}
