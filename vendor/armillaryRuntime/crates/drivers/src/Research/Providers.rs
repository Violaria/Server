//! One search service is one `WebSearchProvider`. Each owns its parameters,
//! query string, credential header and result shape; scope, network, limits and
//! the dispatch sequence they share are written once here.
use super::Network::{Egress, Network, Scope, documentUrl, parseUrl};
use ArmillaryCore::{
    Fault, Result,
    Research::{DispatchGuard, SearchOutput, WebSearchProvider, effectiveParameters},
};
use ArmillaryProtocol::{
    ResearchScope, ResearchSearchHit, ResearchSearchRequest, ResolvedWebSearch, WebSearchInstance,
    WebSearchProviderManifest,
};
use hyper::header::{HeaderMap, HeaderName, HeaderValue};
use serde_json::{Map, Value, json};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex},
};
use tokio::{io::AsyncReadExt, sync::Semaphore};
use tokio_util::sync::CancellationToken;

mod Brave;
mod Searxng;
pub use Brave::BraveSearch;
pub use Searxng::SearxngSearch;

/// Every search provider built into this crate, for one set of egress policies.
pub fn builtIn(
    egress: &BTreeMap<String, Egress>,
    secrets: &BTreeMap<String, PathBuf>,
) -> Result<Vec<Arc<dyn WebSearchProvider>>> {
    Ok(vec![
        Arc::new(SearxngSearch::new(egress, secrets.clone())?),
        Arc::new(BraveSearch::new(egress, secrets.clone())?),
    ])
}

#[derive(Default)]
pub struct SearchProviders {
    providers: BTreeMap<String, Arc<dyn WebSearchProvider>>,
}
impl SearchProviders {
    pub fn register(&mut self, provider: Arc<dyn WebSearchProvider>) -> Result<()> {
        if self.providers.len() >= 64
            || provider.id().is_empty()
            || provider.id().len() > 128
            || !provider.parametersSchema().is_object()
        {
            return Err(Fault::new(
                "research.providerConfig",
                "Invalid or excessive search provider registration",
            ));
        }
        if self.providers.contains_key(provider.id()) {
            return Err(Fault::new(
                "research.providerDuplicate",
                "Search provider is already registered",
            ));
        }
        self.providers.insert(provider.id().into(), provider);
        Ok(())
    }
    pub fn get(&self, id: &str) -> Result<Arc<dyn WebSearchProvider>> {
        self.providers.get(id).cloned().ok_or_else(|| {
            Fault::new(
                "research.providerMissing",
                "Search provider is not installed",
            )
        })
    }
    pub fn manifests(&self) -> Vec<WebSearchProviderManifest> {
        self.providers
            .values()
            .map(|provider| WebSearchProviderManifest {
                id: provider.id().into(),
                parametersSchema: provider.parametersSchema(),
            })
            .collect::<Vec<_>>()
    }
}
/// Instance revisions that may hold searches at the same time.
const MAX_ACTIVE_INSTANCES: usize = 1024;
/// Network policies, credential references and concurrency limits of one provider.
pub(super) struct Engine {
    networks: BTreeMap<String, Network>,
    secrets: BTreeMap<String, PathBuf>,
    limits: Mutex<BTreeMap<String, Arc<Semaphore>>>,
}
impl Engine {
    pub fn new(
        egress: &BTreeMap<String, Egress>,
        secrets: BTreeMap<String, PathBuf>,
    ) -> Result<Self> {
        let networks = egress
            .iter()
            .map(|(key, value)| Ok((key.clone(), Network::new(value.clone(), secrets.clone())?)))
            .collect::<Result<_>>()?;
        Ok(Self {
            networks,
            secrets,
            limits: Mutex::default(),
        })
    }
    fn network(&self, binding: &ResolvedWebSearch) -> Result<&Network> {
        self.networks.get(&binding.scope.egressRef).ok_or_else(|| {
            Fault::new(
                "research.egressMissing",
                "Search network policy is not installed",
            )
        })
    }
    /// The concurrency limit of one instance revision. An entry lives only while
    /// a search holds it, so superseded revisions leave the table when they drain.
    fn limit(&self, key: &str, capacity: usize) -> Result<Arc<Semaphore>> {
        let mut limits = self.limits.lock().expect("search locks");
        limits.retain(|name, semaphore| name == key || Arc::strong_count(semaphore) > 1);
        if limits.len() >= MAX_ACTIVE_INSTANCES && !limits.contains_key(key) {
            return Err(Fault::new(
                "research.capacity",
                "Search instance capacity reached",
            ));
        }
        Ok(limits
            .entry(key.into())
            .or_insert_with(|| Arc::new(Semaphore::new(capacity)))
            .clone())
    }
}

/// What one search service decides about its own API.
pub(super) trait Service: Send + Sync {
    const ID: &'static str;
    /// Result field that carries the snippet text.
    const SNIPPET: &'static str;
    fn engine(&self) -> &Engine;
    /// Catalogued query parameters and authorized request headers.
    fn parameters(query: &mut Map<String, Value>, headers: &mut Map<String, Value>);
    /// Requirements this service places on its own endpoint and credential.
    fn checkInstance(_url: &reqwest::Url, _instance: &WebSearchInstance) -> Result<()> {
        Ok(())
    }
    /// Requirements on the query beyond the catalogued bounds.
    fn checkQuery(_query: &Map<String, Value>) -> Result<()> {
        Ok(())
    }
    /// Parameters the service needs for a response this crate can parse.
    fn complete(_effective: &mut Value) {}
    /// Write one validated parameter into the query string.
    fn appendQuery(url: &mut reqwest::Url, key: &str, value: &Value) -> Result<()> {
        for value in scalarValues(value)? {
            url.query_pairs_mut().append_pair(key, &value);
        }
        Ok(())
    }
    /// Header name and value that carry the credential.
    fn credential(token: &str) -> (&'static str, String);
    /// The result list of a response, when it has one.
    fn results(native: &Value) -> Option<&Value>;
    /// Whether the response is what this service documents for a search.
    fn conforms(native: &Value) -> bool;
    /// Engines or sources the service reports as failed for this query.
    fn partialErrors(_native: &Value) -> Vec<Value> {
        vec![]
    }
}

pub(super) fn parametersSchema<S: Service>() -> Value {
    let mut query = Map::new();
    let mut headers = Map::new();
    S::parameters(&mut query, &mut headers);
    json!({"type":"object","properties":{"query":{"type":"object","properties":query,"additionalProperties":{"type":["string","number","boolean","array"]}},"headers":{"type":"object","properties":headers,"additionalProperties":false}},"required":["query"],"additionalProperties":false})
}
pub(super) fn validateParameters<S: Service>(parameters: &Value) -> Result<()> {
    let root = parameters
        .as_object()
        .ok_or_else(|| Fault::new("research.parameters", "Expected native parameters object"))?;
    if root
        .keys()
        .any(|location| !matches!(location.as_str(), "query" | "headers"))
    {
        return Err(Fault::new(
            "research.parameters",
            "Unsupported native parameter section",
        ));
    }
    let query = root
        .get("query")
        .and_then(Value::as_object)
        .ok_or_else(|| Fault::new("research.parameters", "Expected native query object"))?;
    if query.len() > 64 || serde_json::to_vec(parameters).expect("JSON").len() > 65536 {
        return Err(Fault::new(
            "research.parameters",
            "Native parameters exceed limits",
        ));
    }
    let schema = parametersSchema::<S>();
    // Catalogued parameters get native bounds. Additional scalar query
    // parameters are preserved for provider extensions; they never become
    // HTTP headers, endpoints or credentials and require explicit overrides.
    for (name, value) in query {
        if name.is_empty()
            || name.len() > 128
            || !name
                .chars()
                .all(|character| character.is_ascii_alphanumeric() || "_-".contains(character))
        {
            return Err(Fault::new(
                "research.parameters",
                "Invalid native query parameter name",
            ));
        }
        scalarValues(value)?;
        let rule = &schema["properties"]["query"]["properties"][name];
        if !rule.is_null() {
            validateRule(value, rule).map_err(|_| {
                Fault::new("research.parameters", "Invalid native query parameter")
                    .param("field", name.clone())
            })?;
        }
    }
    S::checkQuery(query)?;
    if let Some(headers) = root.get("headers") {
        let headers = headers
            .as_object()
            .ok_or_else(|| Fault::new("research.parameters", "Expected native headers object"))?;
        for (name, value) in headers {
            let rule = &schema["properties"]["headers"]["properties"][name];
            if rule.is_null()
                || validateRule(value, rule).is_err()
                || HeaderValue::from_str(&headerText(value)?).is_err()
            {
                return Err(Fault::new(
                    "research.headers",
                    "Native header is invalid or not authorized",
                )
                .param("field", name.clone()));
            }
        }
    }
    Ok(())
}
fn scalarValues(value: &Value) -> Result<Vec<String>> {
    fn scalar(value: &Value) -> Option<String> {
        match value {
            Value::String(text) if text.len() <= 16384 && !text.chars().any(char::is_control) => {
                Some(text.clone())
            }
            Value::Number(number) => Some(number.to_string()),
            Value::Bool(flag) => Some(flag.to_string()),
            _ => None,
        }
    }
    match value {
        Value::Array(array) if array.len() <= 64 => array
            .iter()
            .map(|value| {
                scalar(value).ok_or_else(|| {
                    Fault::new("research.parameters", "Expected scalar native query values")
                })
            })
            .collect(),
        _ => Ok(vec![scalar(value).ok_or_else(|| {
            Fault::new("research.parameters", "Expected scalar native query value")
        })?]),
    }
}
fn headerText(value: &Value) -> Result<String> {
    match value {
        Value::String(text) => Ok(text.clone()),
        Value::Number(number) => Ok(number.to_string()),
        _ => Err(Fault::new(
            "research.headers",
            "Expected string or number header",
        )),
    }
}
/// Characters a string parameter may hold when its rule states no `maxLength`.
const DEFAULT_MAX_LENGTH: u64 = 16384;
/// Items an array parameter may hold when its rule states no `maxItems`.
const DEFAULT_MAX_ITEMS: u64 = 64;
fn maxLength(rule: &Value) -> u64 {
    rule["maxLength"].as_u64().unwrap_or(DEFAULT_MAX_LENGTH)
}
fn maxItems(rule: &Value) -> u64 {
    rule["maxItems"].as_u64().unwrap_or(DEFAULT_MAX_ITEMS)
}
fn validateRule(value: &Value, rule: &Value) -> Result<()> {
    let valid = match rule["type"].as_str() {
        Some("integer") => value.as_u64().is_some(),
        Some("number") => value.is_number(),
        Some("boolean") => value.is_boolean(),
        Some("string") => value.is_string(),
        _ => {
            value.is_string()
                || value
                    .as_array()
                    .is_some_and(|items| items.iter().all(Value::is_string))
        }
    };
    let bad = !valid
        || rule
            .get("enum")
            .and_then(Value::as_array)
            .is_some_and(|allowed| !allowed.contains(value))
        || value.as_str().is_some_and(|text| {
            let length = text.chars().count() as u64;
            length > maxLength(rule)
                || rule["minLength"]
                    .as_u64()
                    .is_some_and(|minimum| length < minimum)
        })
        || value
            .as_array()
            .is_some_and(|items| items.len() as u64 > maxItems(rule))
        || value.as_f64().is_some_and(|number| {
            rule["minimum"]
                .as_f64()
                .is_some_and(|minimum| number < minimum)
                || rule["maximum"]
                    .as_f64()
                    .is_some_and(|maximum| number > maximum)
        });
    if bad {
        Err(Fault::new(
            "research.parameters",
            "Native parameter violates provider constraints",
        ))
    } else {
        Ok(())
    }
}
impl From<&ArmillaryProtocol::ResearchScope> for Scope {
    fn from(value: &ArmillaryProtocol::ResearchScope) -> Self {
        Self {
            publicWeb: value.publicWeb,
            allowedOrigins: value.allowedOrigins.clone(),
            allowedPorts: value.allowedPorts.iter().map(|port| *port as u16).collect(),
            maxWireBytes: value.maxWireBytes as usize,
            maxDecodedBytes: value.maxDecodedBytes as usize,
            timeoutMs: value.timeoutMs,
        }
    }
}
pub(super) fn validateInstance<S: Service>(
    service: &S,
    instance: &WebSearchInstance,
    scope: &ResearchScope,
) -> Result<()> {
    for (kind, value) in [
        (
            "WebSearchInstance",
            serde_json::to_value(instance).expect("instance"),
        ),
        ("ResearchScope", serde_json::to_value(scope).expect("scope")),
    ] {
        ArmillaryProtocol::ValidateDocument(kind, &value)
            .map_err(|error| Fault::new("research.binding", error))?;
    }
    if instance.provider != S::ID
        || instance.scope.id != scope.id
        || instance.scope.revision != scope.revision
    {
        return Err(Fault::new(
            "research.binding",
            "Search instance and scope revisions do not match",
        ));
    }
    let url = parseUrl(&instance.endpoint)?;
    if url.query().is_some() {
        return Err(Fault::new(
            "research.endpoint",
            "Search endpoint query belongs in native parameters",
        ));
    }
    S::checkInstance(&url, instance)?;
    if instance
        .secretRef
        .as_ref()
        .is_some_and(|secret| !service.engine().secrets.contains_key(secret))
    {
        return Err(Fault::new(
            "research.credential",
            "Search credential reference is unavailable",
        ));
    }
    Scope::from(scope).validateUrl(&url)?;
    for origin in &scope.allowedOrigins {
        let parsed = parseUrl(origin)?;
        if parsed.origin().ascii_serialization() != *origin {
            return Err(Fault::new(
                "research.scope",
                "Allowed destinations must be canonical origins",
            ));
        }
    }
    service
        .engine()
        .networks
        .get(&scope.egressRef)
        .ok_or_else(|| {
            Fault::new(
                "research.egressMissing",
                "Search network policy is not installed",
            )
        })?;
    Ok(())
}
pub(super) fn validate<S: Service>(service: &S, binding: &ResolvedWebSearch) -> Result<()> {
    ArmillaryProtocol::ValidateDocument(
        "ResolvedWebSearch",
        &serde_json::to_value(binding).expect("binding"),
    )
    .map_err(|error| Fault::new("research.binding", error))?;
    if binding.instance.provider != S::ID
        || binding.recipe.instance.id != binding.instance.id
        || binding.recipe.instance.revision != binding.instance.revision
        || binding.instance.scope.id != binding.scope.id
        || binding.instance.scope.revision != binding.scope.revision
    {
        return Err(Fault::new(
            "research.binding",
            "Search binding revisions do not match",
        ));
    }
    validateInstance(service, &binding.instance, &binding.scope)?;
    if !binding.recipe.allowedDomains.is_empty() && !binding.recipe.blockedDomains.is_empty() {
        return Err(Fault::new(
            "research.domains",
            "Allowed and blocked domain filters are mutually exclusive",
        ));
    }
    for domain in binding
        .recipe
        .allowedDomains
        .iter()
        .chain(&binding.recipe.blockedDomains)
    {
        let url = parseUrl(&format!("https://{domain}/"))?;
        if url.host_str() != Some(domain.as_str())
            || url.path() != "/"
            || url.port().is_some()
            || url.query().is_some()
        {
            return Err(Fault::new(
                "research.domains",
                "Expected a normalized domain filter",
            ));
        }
    }
    let parameters = serde_json::to_value(&binding.recipe.nativeParameters).expect("map");
    if parameters.pointer("/query/q").is_some() {
        return Err(Fault::new(
            "research.parameters",
            "Search query belongs to the tool request",
        ));
    }
    let schema = parametersSchema::<S>();
    for path in &binding.recipe.allowedOverrides {
        let parts: Vec<_> = path.split('/').collect();
        let permitted = parts.len() == 3
            && parts[0].is_empty()
            && ((parts[1] == "query" && parts[2] != "q")
                || (parts[1] == "headers"
                    && schema["properties"]["headers"]["properties"]
                        .get(parts[2])
                        .is_some()));
        if !permitted {
            return Err(Fault::new(
                "research.override",
                "Recipe contains an unsupported override path",
            )
            .param("path", path.clone()));
        }
    }
    validateParameters::<S>(&parameters)
}
pub(super) fn validateRequest<S: Service>(
    service: &S,
    binding: &ResolvedWebSearch,
    input: &ResearchSearchRequest,
) -> Result<Value> {
    validate(service, binding)?;
    ArmillaryProtocol::ValidateDocument(
        "ResearchSearchRequest",
        &serde_json::to_value(input).expect("input"),
    )
    .map_err(|error| Fault::new("research.input", error))?;
    let mut effective = effectiveParameters(binding, input)?;
    validateParameters::<S>(&effective)?;
    S::complete(&mut effective);
    validateParameters::<S>(&effective)?;
    Ok(effective)
}
/// The native request: the provider's query string, its authorized headers and
/// its credential. Credentials are read at dispatch and never stored.
async fn request<S: Service>(
    service: &S,
    binding: &ResolvedWebSearch,
    effective: &Value,
) -> Result<(reqwest::Url, HeaderMap)> {
    let mut url = parseUrl(&binding.instance.endpoint)?;
    for (key, value) in effective["query"].as_object().expect("validated query") {
        S::appendQuery(&mut url, key, value)?;
    }
    let mut headers = HeaderMap::new();
    if let Some(native) = effective["headers"].as_object() {
        for (key, value) in native {
            headers.insert(
                HeaderName::from_bytes(key.as_bytes())
                    .map_err(|_| Fault::new("research.headers", "Invalid native header name"))?,
                HeaderValue::from_str(&headerText(value)?)
                    .map_err(|_| Fault::new("research.headers", "Invalid native header value"))?,
            );
        }
    }
    if let Some(key) = &binding.instance.secretRef {
        let file = tokio::fs::File::open(&service.engine().secrets[key])
            .await
            .map_err(|_| Fault::new("research.credential", "Search credential is unavailable"))?;
        let mut token = String::new();
        file.take(8193)
            .read_to_string(&mut token)
            .await
            .map_err(|_| {
                Fault::new("research.credential", "Search credential could not be read")
            })?;
        if token.trim().is_empty() || token.len() > 8192 {
            return Err(Fault::new(
                "research.credential",
                "Search credential is invalid",
            ));
        }
        let (name, value) = S::credential(token.trim());
        let mut value = HeaderValue::from_str(&value)
            .map_err(|_| Fault::new("research.credential", "Search credential is invalid"))?;
        value.set_sensitive(true);
        headers.insert(name, value);
    }
    Ok((url, headers))
}
/// Normalized hits of one accepted provider response.
fn output<S: Service>(
    binding: &ResolvedWebSearch,
    effective: Value,
    response: super::Network::Response,
) -> Result<SearchOutput> {
    let native: Value = serde_json::from_slice(&response.decoded).map_err(|_| {
        Fault::new(
            "research.providerResponse",
            "Search provider returned invalid JSON",
        )
    })?;
    let items = S::results(&native);
    if !native.is_object()
        || native.get("error").is_some()
        || items.is_some_and(|value| !value.is_array())
        || !S::conforms(&native)
    {
        return Err(Fault::new(
            "research.providerResponse",
            "Search response does not match the provider contract",
        ));
    }
    let mut results = Vec::new();
    let mut truncated = false;
    for (index, item) in items
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .enumerate()
    {
        let Some(url) = item["url"].as_str() else {
            continue;
        };
        let Ok((_, parsed)) = documentUrl(url) else {
            continue;
        };
        // A URL without a host matches no domain rule.
        let host = parsed.host_str().unwrap_or("");
        let matches = |domain: &String| host == domain || host.ends_with(&format!(".{domain}"));
        if (!binding.recipe.allowedDomains.is_empty()
            && !binding.recipe.allowedDomains.iter().any(matches))
            || binding.recipe.blockedDomains.iter().any(matches)
        {
            continue;
        }
        if results.len() >= binding.recipe.maxResults as usize {
            truncated = true;
            break;
        }
        // A result without a title keeps an empty one; only its URL is required.
        let title = item["title"].as_str().unwrap_or("");
        // A result without a snippet keeps an empty one; only its URL is required.
        let snippet = item[S::SNIPPET].as_str().unwrap_or("");
        if title.len() > 16384 || snippet.len() > 65536 || index > 10000 {
            truncated = true;
            continue;
        }
        results.push(ResearchSearchHit {
            rank: results.len() as u64 + 1,
            title: title.into(),
            url: url.into(),
            snippet: snippet.into(),
            nativeIndex: index as u64,
        });
    }
    let mut partialErrors = S::partialErrors(&native);
    if partialErrors.len() > 100 {
        partialErrors.truncate(100);
        truncated = true;
    }
    Ok(SearchOutput {
        effectiveParameters: effective,
        results,
        partialErrors,
        native: response.decoded,
        wireBytes: response.wire.len() as u64,
        truncated,
    })
}
/// One search under the scope's total deadline, which includes the wait for a
/// concurrency slot. There is no retry: a response can be lost after a billable request.
pub(super) async fn search<S: Service>(
    service: &S,
    binding: &ResolvedWebSearch,
    input: &ResearchSearchRequest,
    cancel: &CancellationToken,
    dispatch: &dyn DispatchGuard,
) -> Result<SearchOutput> {
    let work = async {
        let effective = validateRequest(service, binding, input)?;
        let semaphore = service.engine().limit(
            &format!("{}@{}", binding.instance.id, binding.instance.revision),
            binding.instance.maxConcurrency as usize,
        )?;
        let _permit = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(Fault::new("research.cancelled", "Search was cancelled before dispatch")),
            permit = semaphore.acquire() => permit.map_err(|_| Fault::new("research.closed", "Search provider closed"))?,
        };
        let (url, headers) = request(service, binding, &effective).await?;
        let response = service
            .engine()
            .network(binding)?
            .getWithDispatch(
                &url,
                &Scope::from(&binding.scope),
                headers,
                cancel,
                dispatch,
            )
            .await?;
        // Credentials and queries never follow provider redirects.
        if response.status != 200 {
            return Err(Fault::new(
                "research.providerStatus",
                "Search provider did not return success",
            )
            .param("status", response.status as u64));
        }
        output::<S>(binding, effective, response)
    };
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(Fault::new("research.cancelled", "Search was cancelled")),
        result = tokio::time::timeout(std::time::Duration::from_millis(binding.scope.timeoutMs), work) => result.map_err(|_| Fault::new("research.timeout", "Search exceeded its total deadline, including queue wait"))?,
    }
}

/// `WebSearchProvider` for one service. The trait belongs to the core crate, so
/// every service states its own implementation; each method is the shared
/// function applied to that service.
macro_rules! webSearchProvider {
    ($service:ty) => {
        impl $service {
            pub fn new(
                egress: &std::collections::BTreeMap<String, super::Egress>,
                secrets: std::collections::BTreeMap<String, std::path::PathBuf>,
            ) -> ArmillaryCore::Result<Self> {
                Ok(Self {
                    engine: super::Engine::new(egress, secrets)?,
                })
            }
            pub fn validateParameters(
                &self,
                parameters: &serde_json::Value,
            ) -> ArmillaryCore::Result<()> {
                super::validateParameters::<Self>(parameters)
            }
        }
        #[async_trait::async_trait]
        impl ArmillaryCore::Research::WebSearchProvider for $service {
            fn id(&self) -> &str {
                <Self as super::Service>::ID
            }
            fn parametersSchema(&self) -> serde_json::Value {
                super::parametersSchema::<Self>()
            }
            fn validateInstance(
                &self,
                instance: &ArmillaryProtocol::WebSearchInstance,
                scope: &ArmillaryProtocol::ResearchScope,
            ) -> ArmillaryCore::Result<()> {
                super::validateInstance(self, instance, scope)
            }
            fn validate(
                &self,
                binding: &ArmillaryProtocol::ResolvedWebSearch,
            ) -> ArmillaryCore::Result<()> {
                super::validate(self, binding)
            }
            fn validateRequest(
                &self,
                binding: &ArmillaryProtocol::ResolvedWebSearch,
                input: &ArmillaryProtocol::ResearchSearchRequest,
            ) -> ArmillaryCore::Result<serde_json::Value> {
                super::validateRequest(self, binding, input)
            }
            async fn searchWithDispatch(
                &self,
                binding: &ArmillaryProtocol::ResolvedWebSearch,
                input: &ArmillaryProtocol::ResearchSearchRequest,
                cancel: &tokio_util::sync::CancellationToken,
                dispatch: &dyn ArmillaryCore::Research::DispatchGuard,
            ) -> ArmillaryCore::Result<ArmillaryCore::Research::SearchOutput> {
                super::search(self, binding, input, cancel, dispatch).await
            }
        }
    };
}
use webSearchProvider;

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn drainedInstanceLimitsLeaveTheTable() {
        let search = Engine::new(&BTreeMap::new(), BTreeMap::new()).unwrap();
        let held = search.limit("held@1", 1).unwrap();
        for revision in 0..2 * MAX_ACTIVE_INSTANCES {
            search.limit(&format!("idle@{revision}"), 1).unwrap();
        }
        assert_eq!(search.limits.lock().unwrap().len(), 2);
        assert!(Arc::ptr_eq(&held, &search.limit("held@1", 1).unwrap()));
        let active: Vec<_> = (0..MAX_ACTIVE_INSTANCES - 1)
            .map(|index| search.limit(&format!("busy@{index}"), 1).unwrap())
            .collect();
        assert_eq!(
            search.limit("oneTooMany", 1).unwrap_err().code,
            "research.capacity"
        );
        drop(active);
        search.limit("oneTooMany", 1).unwrap();
    }
}
