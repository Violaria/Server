//! HTTP connections, credential references and resource capacity shared by adapters.
use crate::{apiUrl, boundedBody};
use ArmillaryCore::{Fault, ResourceScheduler, Result};
use ArmillaryProtocol::BackendInstance;
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc, time::Duration};
use tokio::sync::Semaphore;
const MAX_EVENT: usize = 1_048_576;
/// Longest wait for a TCP/TLS connection to any model endpoint.
pub(crate) const CONNECT_LIMIT: Duration = Duration::from_secs(10);
/// Longest wait for a complete model roster during an instance probe.
pub(crate) const PROBE_LIMIT: Duration = Duration::from_secs(10);
/// Pages of a model list one probe reads.
pub(crate) const MODEL_LIST_PAGES: usize = 10;
/// OpenAI "Error codes" guide, API errors table: 401 invalid authentication or
/// API key, 403 unsupported country or region, 429 rate limit or exhausted
/// quota. Each is decided before a request reaches a model.
pub(crate) const OPENAI_REFUSALS: &[u16] = &[401, 403, 429];

#[derive(Clone)]
pub struct HttpTransport {
    client: reqwest::Client,
    localClient: reqwest::Client,
    secrets: Arc<BTreeMap<String, PathBuf>>,
    credentials: Option<Arc<dyn ArmillaryCore::Credentials::CredentialProvider>>,
    pub scheduler: Arc<ResourceScheduler>,
}
impl HttpTransport {
    pub fn new(secrets: BTreeMap<String, PathBuf>) -> Result<Self> {
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(CONNECT_LIMIT)
            .build()
            .map_err(|_| Fault::new("driver.client", "Could not initialize HTTP transport"))?;
        let localClient = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(CONNECT_LIMIT)
            .build()
            .map_err(|_| {
                Fault::new("driver.client", "Could not initialize local HTTP transport")
            })?;
        Ok(Self {
            client,
            localClient,
            secrets: Arc::new(secrets),
            credentials: None,
            scheduler: Arc::new(ResourceScheduler::default()),
        })
    }
    pub fn withCredentials(
        mut self,
        provider: Arc<dyn ArmillaryCore::Credentials::CredentialProvider>,
    ) -> Self {
        self.credentials = Some(provider);
        self
    }
    pub fn validateInstance(&self, instance: &BackendInstance, allowed: &[&str]) -> Result<()> {
        let url = reqwest::Url::parse(&instance.endpoint)
            .map_err(|_| Fault::new("instance.endpoint", "Endpoint URL is invalid"))?;
        if !["http", "https"].contains(&url.scheme())
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(Fault::new(
                "instance.endpoint",
                "Endpoint must be HTTP(S) without embedded credentials, query or fragment",
            ));
        }
        if instance.maxConcurrency == 0
            || instance.maxConcurrency > ArmillaryCore::Limits::RESOURCE_GROUP_CAPACITY
            || instance.resourceGroup.is_empty()
        {
            return Err(Fault::new(
                "instance.capacity",
                format!(
                    "Resource capacity must be between 1 and {}",
                    ArmillaryCore::Limits::RESOURCE_GROUP_CAPACITY
                ),
            ));
        }
        let parameters = instance.parameters.as_object().ok_or_else(|| {
            Fault::new(
                "instance.parameters",
                "Instance parameters must be an object",
            )
        })?;
        for (key, value) in parameters {
            let valid = match key.as_str() {
                "idleTimeoutSeconds" => value.as_u64().is_some_and(|number| {
                    (1..=crate::Limits::IDLE_TIMEOUT_SECONDS).contains(&number)
                }),
                "keepAliveSeconds" => value
                    .as_u64()
                    .is_some_and(|number| number <= crate::Limits::KEEP_ALIVE_SECONDS),
                "numGpu" => value
                    .as_u64()
                    .is_some_and(|number| number <= crate::Limits::GPU_COUNT),
                _ => false,
            };
            if !allowed.contains(&key.as_str()) || !valid {
                return Err(Fault::new(
                    "instance.parameters",
                    "Unknown or invalid transport parameter",
                )
                .param("parameter", key.clone()));
            }
        }
        if let Some(key) = &instance.secretRef
            && !self.secrets.contains_key(key)
            && !self
                .credentials
                .as_ref()
                .is_some_and(|credentials| credentials.acceptsReference(key))
        {
            return Err(
                Fault::new("secret.missing", "Secret reference is not configured")
                    .param("secretRef", key.clone()),
            );
        }
        Ok(())
    }
    pub(crate) async fn secret(&self, instance: &BackendInstance) -> Result<Option<String>> {
        let Some(key) = &instance.secretRef else {
            return Ok(None);
        };
        self.secretValue(key).await.map(Some)
    }
    /// Status uses the same bounded reader as dispatch and never returns paths or values.
    pub async fn credentialStatus(
        &self,
        key: &str,
    ) -> Result<ArmillaryProtocol::GatewayCredentialStatus> {
        if !self.secrets.contains_key(key)
            && let Some(provider) = self
                .credentials
                .as_ref()
                .filter(|credentials| credentials.acceptsReference(key))
        {
            return provider.status(key).await;
        }
        Ok(ArmillaryProtocol::GatewayCredentialStatus {
            secretRef: key.into(),
            configured: self.secrets.contains_key(key),
            ready: Some(self.secretValue(key).await.is_ok()),
            revision: None,
            writable: Some(false),
        })
    }
    pub(crate) async fn secretValue(&self, key: &str) -> Result<String> {
        if !self.secrets.contains_key(key)
            && let Some(provider) = self
                .credentials
                .as_ref()
                .filter(|credentials| credentials.acceptsReference(key))
        {
            return provider.value(key).await;
        }
        let path = self
            .secrets
            .get(key)
            .ok_or_else(|| Fault::new("secret.missing", "Secret reference is not configured"))?;
        let meta = tokio::fs::metadata(path)
            .await
            .map_err(|_| Fault::new("secret.unreadable", "Secret file is unavailable"))?;
        if !meta.is_file() || meta.len() > 16384 {
            return Err(Fault::new(
                "secret.invalid",
                "Secret file has an invalid type or size",
            ));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if meta.permissions().mode() & 0o077 != 0 {
                return Err(Fault::new(
                    "secret.permissions",
                    "Secret file must not be accessible by group or others",
                ));
            }
        }
        let value = tokio::fs::read_to_string(path)
            .await
            .map_err(|_| Fault::new("secret.unreadable", "Secret file is unavailable"))?;
        let value = value.trim();
        if value.is_empty() || value.contains(['\r', '\n']) {
            return Err(Fault::new(
                "secret.invalid",
                "Secret must be a nonempty single line",
            ));
        }
        Ok(value.to_string())
    }
    /// Resolve Recipe references at dispatch. Existing adapter-owned headers cannot
    /// be silently replaced. The returned request contains secrets; never log it.
    pub async fn applyModelOptions(
        &self,
        mut request: reqwest::Request,
        options: &crate::Recipes::EffectiveRequest,
    ) -> Result<reqwest::Request> {
        crate::Recipes::validateOptions(Some(&ArmillaryProtocol::ModelRequestOptions {
            headers: Some(options.headers.clone()),
            query: Some(options.query.clone()),
            removeHeaders: None,
        }))?;
        for (name, value) in &options.headers {
            let name = reqwest::header::HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| Fault::new("model.requestHeader", "Invalid request header name"))?;
            if request.headers().contains_key(&name) {
                return Err(Fault::new(
                    "model.requestHeader",
                    "Recipe conflicts with an adapter-owned request header",
                ));
            }
            let mut resolved = reqwest::header::HeaderValue::from_str(
                &self.optionValue(value).await?,
            )
            .map_err(|_| Fault::new("model.requestHeader", "Invalid resolved request header"))?;
            resolved.set_sensitive(true);
            request.headers_mut().insert(name, resolved);
        }
        for parameter in &options.query {
            let value = self.optionValue(&parameter.value).await?;
            request
                .url_mut()
                .query_pairs_mut()
                .append_pair(&parameter.name, &value);
        }
        Ok(request)
    }
    async fn optionValue(&self, value: &ArmillaryProtocol::ModelRequestValue) -> Result<String> {
        if let Some(reference) = &value.secretRef {
            Ok(format!(
                "{}{}",
                // A secret option that states no prefix is sent bare.
                value.prefix.as_deref().unwrap_or_default(),
                self.secretValue(reference).await?
            ))
        } else {
            value.value.clone().ok_or_else(|| {
                Fault::new("model.requestSecret", "Request option has no value source")
            })
        }
    }
    pub(crate) fn clientFor(&self, endpoint: &str) -> &reqwest::Client {
        let local = reqwest::Url::parse(endpoint)
            .ok()
            .and_then(|url| url.host().map(|host| host.to_owned()))
            .is_some_and(|host| match host {
                url::Host::Domain(name) => name == "localhost",
                url::Host::Ipv4(ip) => ip.is_loopback(),
                url::Host::Ipv6(ip) => ip.is_loopback(),
            });
        if local {
            &self.localClient
        } else {
            &self.client
        }
    }
    pub async fn probe(&self, instance: &BackendInstance) -> Result<Value> {
        let endpoint = apiUrl(&instance.endpoint, "models");
        self.probeModels(instance, &endpoint).await
    }
    pub(crate) async fn probeModels(
        &self,
        instance: &BackendInstance,
        endpoint: &str,
    ) -> Result<Value> {
        self.probeModelsWith(instance, endpoint, |_| None).await
    }
    /// The model list at `endpoint`, keeping what `capabilities` reads from
    /// each entry under `modelCapabilities` by model.
    pub(crate) async fn probeModelsWith(
        &self,
        instance: &BackendInstance,
        endpoint: &str,
        capabilities: fn(&Value) -> Option<Value>,
    ) -> Result<Value> {
        let secret = self.secret(instance).await?;
        let mut ids = Vec::new();
        let mut reported = serde_json::Map::new();
        let mut after: Option<String> = None;
        // A paged list (`has_more`, continued `after` its last ID) is read to its end.
        for _ in 0..MODEL_LIST_PAGES {
            let mut request = self.clientFor(endpoint).get(endpoint).timeout(PROBE_LIMIT);
            if let Some(last) = &after {
                request = request.query(&[("after", last)]);
            }
            if let Some(secret) = &secret {
                request = request.bearer_auth(secret);
            }
            let response = request
                .send()
                .await
                .map_err(|_| Fault::new("model.unavailable", "Model endpoint is unavailable"))?;
            if !response.status().is_success() {
                return Err(
                    Fault::new("model.http", "Model endpoint rejected the probe")
                        .param("status", response.status().as_u16() as u64),
                );
            }
            let bytes = boundedBody(response, MAX_EVENT).await?;
            let body: Value = serde_json::from_slice(&bytes).map_err(|_| {
                Fault::new("model.invalidJson", "Model probe returned invalid JSON")
            })?;
            let mut page = Vec::new();
            for model in body["data"].as_array().into_iter().flatten() {
                let Some(id) = model["id"].as_str() else {
                    continue;
                };
                if let Some(value) = capabilities(model) {
                    reported.insert(id.into(), value);
                }
                page.push(id.to_owned());
            }
            after = page.last().cloned().filter(|_| body["has_more"] == true);
            ids.extend(page);
            if after.is_none() {
                break;
            }
        }
        let mut observation = json!({"reachable":true,"models":ids,"capabilitiesVerified":false,"driver":instance.driver});
        if !reported.is_empty() {
            observation["modelCapabilities"] = Value::Object(reported);
        }
        Ok(observation)
    }
    pub async fn group(&self, instance: &BackendInstance) -> Result<Arc<Semaphore>> {
        self.scheduler
            .group(&instance.resourceGroup, instance.maxConcurrency)
            .await
    }
}

/// A connect failure proves that this request did not reach the HTTP peer.
/// Timeout/read/status failures do not carry that proof. Secrets/URLs never enter facts.
pub(crate) fn requestFailure(error: reqwest::Error, code: &str, message: &str) -> Fault {
    let mut fault = Fault::new(code, message);
    fault.inference = Some(Box::new(ArmillaryCore::Gateway::Health::DriverFailure {
        kind: if error.is_connect() {
            ArmillaryCore::Gateway::Health::FailureKind::BeforeRequest
        } else {
            ArmillaryCore::Gateway::Health::FailureKind::Unknown
        },
        retryAfterMs: None,
    }));
    fault
}
fn retryAfter(value: &str, reference: std::time::SystemTime) -> Option<u64> {
    let now = reference
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_millis() as u64;
    let delay = if value.bytes().all(|byte| byte.is_ascii_digit()) && !value.is_empty() {
        value.parse::<u64>().ok()?.checked_mul(1000)?
    } else {
        let date = chrono::DateTime::parse_from_rfc2822(value)
            .ok()?
            .timestamp_millis();
        u64::try_from(date).ok()?.saturating_sub(now)
    };
    Some(delay.min(ArmillaryCore::Limits::EXACT_INTEGER.saturating_sub(now)))
}
/// `refusals` are the statuses with which this provider documents that the
/// request was not executed. Any other status after dispatch proves nothing.
pub(crate) fn responseFailure(
    response: &reqwest::Response,
    refusals: &[u16],
    code: &str,
    message: &str,
) -> Fault {
    statusFailure(
        response.status().as_u16(),
        response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|header| header.to_str().ok()),
        refusals,
        code,
        message,
    )
}
fn statusFailure(
    status: u16,
    retry: Option<&str>,
    refusals: &[u16],
    code: &str,
    message: &str,
) -> Fault {
    use ArmillaryCore::Gateway::Health::{DriverFailure, FailureKind};
    let mut fault = Fault::new(code, message).param("status", u64::from(status));
    fault.inference = Some(Box::new(DriverFailure {
        kind: if refusals.contains(&status) {
            FailureKind::RejectedBeforeExecution
        } else {
            FailureKind::Unknown
        },
        retryAfterMs: retry
            .and_then(|value| retryAfter(value.trim(), std::time::SystemTime::now())),
    }));
    fault
}
#[cfg(test)]
mod FailureTests {
    use super::*;
    #[test]
    fn onlyDocumentedRefusalsProveNonExecution() {
        use ArmillaryCore::Gateway::Health::FailureKind;
        for (status, kind) in [
            (429, FailureKind::RejectedBeforeExecution),
            (401, FailureKind::RejectedBeforeExecution),
            (500, FailureKind::Unknown),
            (400, FailureKind::Unknown),
        ] {
            let fault = statusFailure(status, Some("2"), OPENAI_REFUSALS, "model.http", "rejected");
            let evidence = fault.inference.unwrap();
            assert_eq!(evidence.kind, kind, "{status}");
            assert_eq!(evidence.retryAfterMs, Some(2000));
        }
    }
    #[test]
    fn bracketedIpv6LoopbackUsesTheLocalClient() {
        let transport = HttpTransport::new(BTreeMap::new()).unwrap();
        for endpoint in [
            "http://[::1]:11434",
            "http://127.0.0.1:8000/v1",
            "http://localhost:1",
        ] {
            assert!(
                std::ptr::eq(transport.clientFor(endpoint), &transport.localClient),
                "{endpoint}"
            );
        }
        for endpoint in ["http://[2001:db8::1]:1", "http://10.0.0.7:8000"] {
            assert!(std::ptr::eq(
                transport.clientFor(endpoint),
                &transport.client
            ));
        }
    }
    #[test]
    fn retryAfterSecondsDatesAndInvalidValues() {
        let reference = std::time::UNIX_EPOCH + Duration::from_secs(784111777);
        assert_eq!(retryAfter("120", reference), Some(120000));
        assert_eq!(
            retryAfter("Sun, 06 Nov 1994 08:51:37 GMT", reference),
            Some(120000)
        );
        assert_eq!(retryAfter("-1", reference), None);
        assert_eq!(retryAfter("1.5", reference), None);
        assert_eq!(retryAfter("18446744073709551615", reference), None);
        let mut fault = Fault::new("example", "opaque");
        fault.inference = Some(Box::new(ArmillaryCore::Gateway::Health::DriverFailure {
            kind: ArmillaryCore::Gateway::Health::FailureKind::BeforeRequest,
            retryAfterMs: None,
        }));
        let wire = serde_json::to_value(&fault).unwrap();
        assert!(wire.get("inference").is_none());
        assert!(
            serde_json::from_value::<Fault>(wire)
                .unwrap()
                .inference
                .is_none()
        );
    }
}
