//! One search service is one `WebSearchProvider`. Each owns its parameters,
//! query string, credential header and result shape; scope, network, limits and
//! the dispatch sequence they share are written once here.
use super::Network::{DocumentUrl, Egress, Network, ParseUrl, Scope};
use ArmillaryProtocol::{
    ResearchScope, ResearchSearchHit, ResearchSearchRequest, ResolvedWebSearch, WebSearchInstance,
    WebSearchProviderManifest,
};
use ArmillaryServerPorts::{
    Fault,
    Research::{DispatchGuard, EffectiveParameters, SearchOutput, WebSearchProvider},
    Result,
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
pub fn BuiltIn(
    Egress: &BTreeMap<String, Egress>,
    Secrets: &BTreeMap<String, PathBuf>,
) -> Result<Vec<Arc<dyn WebSearchProvider>>> {
    Ok(vec![
        Arc::new(SearxngSearch::New(Egress, Secrets.clone())?),
        Arc::new(BraveSearch::New(Egress, Secrets.clone())?),
    ])
}

#[derive(Default)]
pub struct SearchProviders {
    Providers: BTreeMap<String, Arc<dyn WebSearchProvider>>,
}
impl SearchProviders {
    pub fn Register(&mut self, Provider: Arc<dyn WebSearchProvider>) -> Result<()> {
        if self.Providers.len() >= 64
            || Provider.Id().is_empty()
            || Provider.Id().len() > 128
            || !Provider.ParametersSchema().is_object()
        {
            return Err(Fault::New(
                "Research.ProviderConfig",
                "Invalid or excessive search provider registration",
            ));
        }
        if self.Providers.contains_key(Provider.Id()) {
            return Err(Fault::New(
                "Research.ProviderDuplicate",
                "Search provider is already registered",
            ));
        }
        self.Providers.insert(Provider.Id().into(), Provider);
        Ok(())
    }
    pub fn Get(&self, Id: &str) -> Result<Arc<dyn WebSearchProvider>> {
        self.Providers.get(Id).cloned().ok_or_else(|| {
            Fault::New(
                "Research.ProviderMissing",
                "Search provider is not installed",
            )
        })
    }
    pub fn Manifests(&self) -> Vec<WebSearchProviderManifest> {
        self.Providers
            .values()
            .map(|Provider| WebSearchProviderManifest {
                Id: Provider.Id().into(),
                ParametersSchema: Provider.ParametersSchema(),
            })
            .collect::<Vec<_>>()
    }
}
/// Instance revisions that may hold searches at the same time.
const MaxActiveInstances: usize = 1024;
/// Network policies, credential references and concurrency limits of one provider.
pub(super) struct Engine {
    Networks: BTreeMap<String, Network>,
    Secrets: BTreeMap<String, PathBuf>,
    Limits: Mutex<BTreeMap<String, Arc<Semaphore>>>,
}
impl Engine {
    pub fn New(
        Egress: &BTreeMap<String, Egress>,
        Secrets: BTreeMap<String, PathBuf>,
    ) -> Result<Self> {
        let Networks = Egress
            .iter()
            .map(|(Key, Value)| Ok((Key.clone(), Network::New(Value.clone(), Secrets.clone())?)))
            .collect::<Result<_>>()?;
        Ok(Self {
            Networks,
            Secrets,
            Limits: Mutex::default(),
        })
    }
    fn Network(&self, Binding: &ResolvedWebSearch) -> Result<&Network> {
        self.Networks.get(&Binding.Scope.EgressRef).ok_or_else(|| {
            Fault::New(
                "Research.EgressMissing",
                "Search network policy is not installed",
            )
        })
    }
    /// The concurrency limit of one instance revision. An entry lives only while
    /// a search holds it, so superseded revisions leave the table when they drain.
    fn Limit(&self, Key: &str, Capacity: usize) -> Result<Arc<Semaphore>> {
        let mut Limits = self.Limits.lock().expect("search locks");
        Limits.retain(|Name, Semaphore| Name == Key || Arc::strong_count(Semaphore) > 1);
        if Limits.len() >= MaxActiveInstances && !Limits.contains_key(Key) {
            return Err(Fault::New(
                "Research.Capacity",
                "Search instance capacity reached",
            ));
        }
        Ok(Limits
            .entry(Key.into())
            .or_insert_with(|| Arc::new(Semaphore::new(Capacity)))
            .clone())
    }
}

/// What one search service decides about its own API.
pub(super) trait Service: Send + Sync {
    const Id: &'static str;
    /// Result field that carries the snippet text.
    const Snippet: &'static str;
    fn Engine(&self) -> &Engine;
    /// Catalogued query parameters and authorized request headers.
    fn Parameters(Query: &mut Map<String, Value>, Headers: &mut Map<String, Value>);
    /// Requirements this service places on its own endpoint and credential.
    fn CheckInstance(_Url: &reqwest::Url, _Instance: &WebSearchInstance) -> Result<()> {
        Ok(())
    }
    /// Requirements on the query beyond the catalogued bounds.
    fn CheckQuery(_Query: &Map<String, Value>) -> Result<()> {
        Ok(())
    }
    /// Parameters the service needs for a response this crate can parse.
    fn Complete(_Effective: &mut Value) {}
    /// Write one validated parameter into the query string.
    fn AppendQuery(Url: &mut reqwest::Url, Key: &str, Value: &Value) -> Result<()> {
        for Value in ScalarValues(Value)? {
            Url.query_pairs_mut().append_pair(Key, &Value);
        }
        Ok(())
    }
    /// Header name and value that carry the credential.
    fn Credential(Token: &str) -> (&'static str, String);
    /// The result list of a response, when it has one.
    fn Results(Native: &Value) -> Option<&Value>;
    /// Whether the response is what this service documents for a search.
    fn Conforms(Native: &Value) -> bool;
    /// Engines or sources the service reports as failed for this query.
    fn PartialErrors(_Native: &Value) -> Vec<Value> {
        vec![]
    }
}

pub(super) fn ParametersSchema<S: Service>() -> Value {
    let mut Query = Map::new();
    let mut Headers = Map::new();
    S::Parameters(&mut Query, &mut Headers);
    json!({"type":"object","properties":{"Query":{"type":"object","properties":Query,"additionalProperties":{"type":["string","number","boolean","array"]}},"Headers":{"type":"object","properties":Headers,"additionalProperties":false}},"required":["Query"],"additionalProperties":false})
}
pub(super) fn ValidateParameters<S: Service>(Parameters: &Value) -> Result<()> {
    let Root = Parameters
        .as_object()
        .ok_or_else(|| Fault::New("Research.Parameters", "Expected native parameters object"))?;
    if Root
        .keys()
        .any(|Location| !matches!(Location.as_str(), "Query" | "Headers"))
    {
        return Err(Fault::New(
            "Research.Parameters",
            "Unsupported native parameter section",
        ));
    }
    let Query = Root
        .get("Query")
        .and_then(Value::as_object)
        .ok_or_else(|| Fault::New("Research.Parameters", "Expected native query object"))?;
    if Query.len() > 64 || serde_json::to_vec(Parameters).expect("JSON").len() > 65536 {
        return Err(Fault::New(
            "Research.Parameters",
            "Native parameters exceed limits",
        ));
    }
    let Schema = ParametersSchema::<S>();
    // Catalogued parameters get native bounds. Additional scalar query
    // parameters are preserved for provider extensions; they never become
    // HTTP headers, endpoints or credentials and require explicit overrides.
    for (Name, Value) in Query {
        if Name.is_empty()
            || Name.len() > 128
            || !Name
                .chars()
                .all(|Character| Character.is_ascii_alphanumeric() || "_-".contains(Character))
        {
            return Err(Fault::New(
                "Research.Parameters",
                "Invalid native query parameter name",
            ));
        }
        ScalarValues(Value)?;
        let Rule = &Schema["properties"]["Query"]["properties"][Name];
        if !Rule.is_null() {
            ValidateRule(Value, Rule).map_err(|_| {
                Fault::New("Research.Parameters", "Invalid native query parameter")
                    .Param("Field", Name.clone())
            })?;
        }
    }
    S::CheckQuery(Query)?;
    if let Some(Headers) = Root.get("Headers") {
        let Headers = Headers
            .as_object()
            .ok_or_else(|| Fault::New("Research.Parameters", "Expected native headers object"))?;
        for (Name, Value) in Headers {
            let Rule = &Schema["properties"]["Headers"]["properties"][Name];
            if Rule.is_null()
                || ValidateRule(Value, Rule).is_err()
                || HeaderValue::from_str(&HeaderText(Value)?).is_err()
            {
                return Err(Fault::New(
                    "Research.Headers",
                    "Native header is invalid or not authorized",
                )
                .Param("Field", Name.clone()));
            }
        }
    }
    Ok(())
}
fn ScalarValues(Value: &Value) -> Result<Vec<String>> {
    fn Scalar(Value: &Value) -> Option<String> {
        match Value {
            Value::String(Text) if Text.len() <= 16384 && !Text.chars().any(char::is_control) => {
                Some(Text.clone())
            }
            Value::Number(Number) => Some(Number.to_string()),
            Value::Bool(Flag) => Some(Flag.to_string()),
            _ => None,
        }
    }
    match Value {
        Value::Array(Array) if Array.len() <= 64 => Array
            .iter()
            .map(|Value| {
                Scalar(Value).ok_or_else(|| {
                    Fault::New("Research.Parameters", "Expected scalar native query values")
                })
            })
            .collect(),
        _ => Ok(vec![Scalar(Value).ok_or_else(|| {
            Fault::New("Research.Parameters", "Expected scalar native query value")
        })?]),
    }
}
fn HeaderText(Value: &Value) -> Result<String> {
    match Value {
        Value::String(Text) => Ok(Text.clone()),
        Value::Number(Number) => Ok(Number.to_string()),
        _ => Err(Fault::New(
            "Research.Headers",
            "Expected string or number header",
        )),
    }
}
/// Characters a string parameter may hold when its rule states no `maxLength`.
const DefaultMaxLength: u64 = 16384;
/// Items an array parameter may hold when its rule states no `maxItems`.
const DefaultMaxItems: u64 = 64;
fn MaxLength(Rule: &Value) -> u64 {
    match Rule["maxLength"].as_u64() {
        Some(Explicit) => Explicit,
        // Keep a finite bound even for schemas without an explicit maximum.
        None => DefaultMaxLength,
    }
}
fn MaxItems(Rule: &Value) -> u64 {
    match Rule["maxItems"].as_u64() {
        Some(Explicit) => Explicit,
        // Keep a finite bound even for schemas without an explicit maximum.
        None => DefaultMaxItems,
    }
}
fn ValidateRule(Value: &Value, Rule: &Value) -> Result<()> {
    let Valid = match Rule["type"].as_str() {
        Some("integer") => Value.as_u64().is_some(),
        Some("number") => Value.is_number(),
        Some("boolean") => Value.is_boolean(),
        Some("string") => Value.is_string(),
        _ => {
            Value.is_string()
                || Value
                    .as_array()
                    .is_some_and(|Items| Items.iter().all(Value::is_string))
        }
    };
    let Bad = !Valid
        || Rule
            .get("enum")
            .and_then(Value::as_array)
            .is_some_and(|Allowed| !Allowed.contains(Value))
        || Value.as_str().is_some_and(|Text| {
            let Length = Text.chars().count() as u64;
            Length > MaxLength(Rule)
                || Rule["minLength"]
                    .as_u64()
                    .is_some_and(|Minimum| Length < Minimum)
        })
        || Value
            .as_array()
            .is_some_and(|Items| Items.len() as u64 > MaxItems(Rule))
        || Value.as_f64().is_some_and(|Number| {
            Rule["minimum"]
                .as_f64()
                .is_some_and(|Minimum| Number < Minimum)
                || Rule["maximum"]
                    .as_f64()
                    .is_some_and(|Maximum| Number > Maximum)
        });
    if Bad {
        Err(Fault::New(
            "Research.Parameters",
            "Native parameter violates provider constraints",
        ))
    } else {
        Ok(())
    }
}
impl From<&ArmillaryProtocol::ResearchScope> for Scope {
    fn from(Value: &ArmillaryProtocol::ResearchScope) -> Self {
        Self {
            PublicWeb: Value.PublicWeb,
            AllowedOrigins: Value.AllowedOrigins.clone(),
            AllowedPorts: Value.AllowedPorts.iter().map(|Port| *Port as u16).collect(),
            MaxWireBytes: Value.MaxWireBytes as usize,
            MaxDecodedBytes: Value.MaxDecodedBytes as usize,
            TimeoutMs: Value.TimeoutMs,
        }
    }
}
pub(super) fn ValidateInstance<S: Service>(
    Service: &S,
    Instance: &WebSearchInstance,
    Scope: &ResearchScope,
) -> Result<()> {
    for (Kind, Value) in [
        (
            "WebSearchInstance",
            serde_json::to_value(Instance).expect("instance"),
        ),
        ("ResearchScope", serde_json::to_value(Scope).expect("scope")),
    ] {
        ArmillaryProtocol::ValidateDocument(Kind, &Value)
            .map_err(|Error| Fault::New("Research.Binding", Error))?;
    }
    if Instance.Provider != S::Id || Instance.Scope.Id != Scope.Id {
        return Err(Fault::New(
            "Research.Binding",
            "Search instance and scope do not match",
        ));
    }
    let Url = ParseUrl(&Instance.Endpoint)?;
    if Url.query().is_some() {
        return Err(Fault::New(
            "Research.Endpoint",
            "Search endpoint query belongs in native parameters",
        ));
    }
    S::CheckInstance(&Url, Instance)?;
    if Instance
        .SecretRef
        .as_ref()
        .is_some_and(|Secret| !Service.Engine().Secrets.contains_key(Secret))
    {
        return Err(Fault::New(
            "Research.Credential",
            "Search credential reference is unavailable",
        ));
    }
    Scope::from(Scope).ValidateUrl(&Url)?;
    for Origin in &Scope.AllowedOrigins {
        let Parsed = ParseUrl(Origin)?;
        if Parsed.origin().ascii_serialization() != *Origin {
            return Err(Fault::New(
                "Research.Scope",
                "Allowed destinations must be canonical origins",
            ));
        }
    }
    Service
        .Engine()
        .Networks
        .get(&Scope.EgressRef)
        .ok_or_else(|| {
            Fault::New(
                "Research.EgressMissing",
                "Search network policy is not installed",
            )
        })?;
    Ok(())
}
pub(super) fn Validate<S: Service>(Service: &S, Binding: &ResolvedWebSearch) -> Result<()> {
    ArmillaryProtocol::ValidateDocument(
        "ResolvedWebSearch",
        &serde_json::to_value(Binding).expect("binding"),
    )
    .map_err(|Error| Fault::New("Research.Binding", Error))?;
    if Binding.Instance.Provider != S::Id
        || Binding.Recipe.Instance.Id != Binding.Instance.Id
        || Binding.Instance.Scope.Id != Binding.Scope.Id
    {
        return Err(Fault::New(
            "Research.Binding",
            "Search recipe, instance and scope do not match",
        ));
    }
    ValidateInstance(Service, &Binding.Instance, &Binding.Scope)?;
    if !Binding.Recipe.AllowedDomains.is_empty() && !Binding.Recipe.BlockedDomains.is_empty() {
        return Err(Fault::New(
            "Research.Domains",
            "Allowed and blocked domain filters are mutually exclusive",
        ));
    }
    for Domain in Binding
        .Recipe
        .AllowedDomains
        .iter()
        .chain(&Binding.Recipe.BlockedDomains)
    {
        let Url = ParseUrl(&format!("https://{Domain}/"))?;
        if Url.host_str() != Some(Domain.as_str())
            || Url.path() != "/"
            || Url.port().is_some()
            || Url.query().is_some()
        {
            return Err(Fault::New(
                "Research.Domains",
                "Expected a normalized domain filter",
            ));
        }
    }
    let Parameters = serde_json::to_value(&Binding.Recipe.NativeParameters).expect("map");
    if Parameters.pointer("/Query/q").is_some() {
        return Err(Fault::New(
            "Research.Parameters",
            "Search query belongs to the tool request",
        ));
    }
    let Schema = ParametersSchema::<S>();
    for Path in &Binding.Recipe.AllowedOverrides {
        let Parts: Vec<_> = Path.split('/').collect();
        let Permitted = Parts.len() == 3
            && Parts[0].is_empty()
            && ((Parts[1] == "Query" && Parts[2] != "q")
                || (Parts[1] == "Headers"
                    && Schema["properties"]["Headers"]["properties"]
                        .get(Parts[2])
                        .is_some()));
        if !Permitted {
            return Err(Fault::New(
                "Research.Override",
                "Recipe contains an unsupported override path",
            )
            .Param("Path", Path.clone()));
        }
    }
    ValidateParameters::<S>(&Parameters)
}
pub(super) fn ValidateRequest<S: Service>(
    Service: &S,
    Binding: &ResolvedWebSearch,
    Input: &ResearchSearchRequest,
) -> Result<Value> {
    Validate(Service, Binding)?;
    ArmillaryProtocol::ValidateDocument(
        "ResearchSearchRequest",
        &serde_json::to_value(Input).expect("input"),
    )
    .map_err(|Error| Fault::New("Research.Input", Error))?;
    let mut Effective = EffectiveParameters(Binding, Input)?;
    ValidateParameters::<S>(&Effective)?;
    S::Complete(&mut Effective);
    ValidateParameters::<S>(&Effective)?;
    Ok(Effective)
}
/// The native request: the provider's query string, its authorized headers and
/// its credential. Credentials are read at dispatch and never stored.
async fn Request<S: Service>(
    Service: &S,
    Binding: &ResolvedWebSearch,
    Effective: &Value,
) -> Result<(reqwest::Url, HeaderMap)> {
    let mut Url = ParseUrl(&Binding.Instance.Endpoint)?;
    for (Key, Value) in Effective["Query"].as_object().expect("validated query") {
        S::AppendQuery(&mut Url, Key, Value)?;
    }
    let mut Headers = HeaderMap::new();
    if let Some(Native) = Effective["Headers"].as_object() {
        for (Key, Value) in Native {
            Headers.insert(
                HeaderName::from_bytes(Key.as_bytes())
                    .map_err(|_| Fault::New("Research.Headers", "Invalid native header name"))?,
                HeaderValue::from_str(&HeaderText(Value)?)
                    .map_err(|_| Fault::New("Research.Headers", "Invalid native header value"))?,
            );
        }
    }
    if let Some(Key) = &Binding.Instance.SecretRef {
        let File = tokio::fs::File::open(&Service.Engine().Secrets[Key])
            .await
            .map_err(|_| Fault::New("Research.Credential", "Search credential is unavailable"))?;
        let mut Token = String::new();
        File.take(8193)
            .read_to_string(&mut Token)
            .await
            .map_err(|_| {
                Fault::New("Research.Credential", "Search credential could not be read")
            })?;
        if Token.trim().is_empty() || Token.len() > 8192 {
            return Err(Fault::New(
                "Research.Credential",
                "Search credential is invalid",
            ));
        }
        let (Name, Value) = S::Credential(Token.trim());
        let mut Value = HeaderValue::from_str(&Value)
            .map_err(|_| Fault::New("Research.Credential", "Search credential is invalid"))?;
        Value.set_sensitive(true);
        Headers.insert(Name, Value);
    }
    Ok((Url, Headers))
}
/// Normalized hits of one accepted provider response.
fn Output<S: Service>(
    Binding: &ResolvedWebSearch,
    Effective: Value,
    Response: super::Network::Response,
) -> Result<SearchOutput> {
    let Native: Value = serde_json::from_slice(&Response.Decoded).map_err(|_| {
        Fault::New(
            "Research.ProviderResponse",
            "Search provider returned invalid JSON",
        )
    })?;
    let Items = S::Results(&Native);
    if !Native.is_object()
        || Native.get("error").is_some()
        || Items.is_some_and(|Value| !Value.is_array())
        || !S::Conforms(&Native)
    {
        return Err(Fault::New(
            "Research.ProviderResponse",
            "Search response does not match the provider contract",
        ));
    }
    let mut Results = Vec::new();
    let mut Truncated = false;
    for (Index, Item) in Items
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .enumerate()
    {
        let Some(Url) = Item["url"].as_str() else {
            continue;
        };
        let Ok((_, Parsed)) = DocumentUrl(Url) else {
            continue;
        };
        // A URL without a host matches no domain rule.
        let Host = Parsed.host_str().unwrap_or("");
        let Matches = |Domain: &String| Host == Domain || Host.ends_with(&format!(".{Domain}"));
        if (!Binding.Recipe.AllowedDomains.is_empty()
            && !Binding.Recipe.AllowedDomains.iter().any(Matches))
            || Binding.Recipe.BlockedDomains.iter().any(Matches)
        {
            continue;
        }
        if Results.len() >= Binding.Recipe.MaxResults as usize {
            Truncated = true;
            break;
        }
        // A result without a title keeps an empty one; only its URL is required.
        let Title = crate::OptionalText(&Item["title"]);
        // A result without a snippet keeps an empty one; only its URL is required.
        let Snippet = crate::OptionalText(&Item[S::Snippet]);
        if Title.len() > 16384 || Snippet.len() > 65536 || Index > 10000 {
            Truncated = true;
            continue;
        }
        Results.push(ResearchSearchHit {
            Rank: Results.len() as u64 + 1,
            Title: Title.into(),
            Url: Url.into(),
            Snippet: Snippet.into(),
            NativeIndex: Index as u64,
        });
    }
    let mut PartialErrors = S::PartialErrors(&Native);
    if PartialErrors.len() > 100 {
        PartialErrors.truncate(100);
        Truncated = true;
    }
    Ok(SearchOutput {
        EffectiveParameters: Effective,
        Results,
        PartialErrors,
        Native: Response.Decoded,
        WireBytes: Response.Wire.len() as u64,
        Truncated,
    })
}
/// One search under the scope's total deadline, which includes the wait for a
/// concurrency slot. There is no retry: a response can be lost after a billable request.
pub(super) async fn Search<S: Service>(
    Service: &S,
    Binding: &ResolvedWebSearch,
    Input: &ResearchSearchRequest,
    Cancel: &CancellationToken,
    Dispatch: &dyn DispatchGuard,
) -> Result<SearchOutput> {
    let Work = async {
        let Effective = ValidateRequest(Service, Binding, Input)?;
        let Semaphore = Service.Engine().Limit(
            &format!("{}@{}", Binding.Instance.Id, Binding.Instance.Revision),
            Binding.Instance.MaxConcurrency as usize,
        )?;
        let _Permit = tokio::select! {
            biased;
            _ = Cancel.cancelled() => return Err(Fault::New("Research.Cancelled", "Search was cancelled before dispatch")),
            Permit = Semaphore.acquire() => Permit.map_err(|_| Fault::New("Research.Closed", "Search provider closed"))?,
        };
        let (Url, Headers) = Request(Service, Binding, &Effective).await?;
        let Response = Service
            .Engine()
            .Network(Binding)?
            .GetWithDispatch(
                &Url,
                &Scope::from(&Binding.Scope),
                Headers,
                Cancel,
                Dispatch,
            )
            .await?;
        // Credentials and queries never follow provider redirects.
        if Response.Status != 200 {
            return Err(Fault::New(
                "Research.ProviderStatus",
                "Search provider did not return success",
            )
            .Param("Status", Response.Status as u64));
        }
        Output::<S>(Binding, Effective, Response)
    };
    tokio::select! {
        biased;
        _ = Cancel.cancelled() => Err(Fault::New("Research.Cancelled", "Search was cancelled")),
        Result = tokio::time::timeout(std::time::Duration::from_millis(Binding.Scope.TimeoutMs), Work) => Result.map_err(|_| Fault::New("Research.Timeout", "Search exceeded its total deadline, including queue wait"))?,
    }
}

/// `WebSearchProvider` for one service. The trait belongs to the core crate, so
/// every service states its own implementation; each method is the shared
/// function applied to that service.
macro_rules! ImplementWebSearchProvider {
    ($Service:ty) => {
        impl $Service {
            pub fn New(
                Egress: &std::collections::BTreeMap<String, super::Egress>,
                Secrets: std::collections::BTreeMap<String, std::path::PathBuf>,
            ) -> ArmillaryServerPorts::Result<Self> {
                Ok(Self {
                    Engine: super::Engine::New(Egress, Secrets)?,
                })
            }
            pub fn ValidateParameters(
                &self,
                Parameters: &serde_json::Value,
            ) -> ArmillaryServerPorts::Result<()> {
                super::ValidateParameters::<Self>(Parameters)
            }
        }
        #[async_trait::async_trait]
        impl ArmillaryServerPorts::Research::WebSearchProvider for $Service {
            fn Id(&self) -> &str {
                <Self as super::Service>::Id
            }
            fn ParametersSchema(&self) -> serde_json::Value {
                super::ParametersSchema::<Self>()
            }
            fn ValidateInstance(
                &self,
                Instance: &ArmillaryProtocol::WebSearchInstance,
                Scope: &ArmillaryProtocol::ResearchScope,
            ) -> ArmillaryServerPorts::Result<()> {
                super::ValidateInstance(self, Instance, Scope)
            }
            fn Validate(
                &self,
                Binding: &ArmillaryProtocol::ResolvedWebSearch,
            ) -> ArmillaryServerPorts::Result<()> {
                super::Validate(self, Binding)
            }
            fn ValidateRequest(
                &self,
                Binding: &ArmillaryProtocol::ResolvedWebSearch,
                Input: &ArmillaryProtocol::ResearchSearchRequest,
            ) -> ArmillaryServerPorts::Result<serde_json::Value> {
                super::ValidateRequest(self, Binding, Input)
            }
            async fn SearchWithDispatch(
                &self,
                Binding: &ArmillaryProtocol::ResolvedWebSearch,
                Input: &ArmillaryProtocol::ResearchSearchRequest,
                Cancel: &tokio_util::sync::CancellationToken,
                Dispatch: &dyn ArmillaryServerPorts::Research::DispatchGuard,
            ) -> ArmillaryServerPorts::Result<ArmillaryServerPorts::Research::SearchOutput> {
                super::Search(self, Binding, Input, Cancel, Dispatch).await
            }
        }
    };
}
use ImplementWebSearchProvider;

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn DrainedInstanceLimitsLeaveTheTable() {
        let Search = Engine::New(&BTreeMap::new(), BTreeMap::new()).unwrap();
        let Held = Search.Limit("held@1", 1).unwrap();
        for Revision in 0..2 * MaxActiveInstances {
            Search.Limit(&format!("idle@{Revision}"), 1).unwrap();
        }
        assert_eq!(Search.Limits.lock().unwrap().len(), 2);
        assert!(Arc::ptr_eq(&Held, &Search.Limit("held@1", 1).unwrap()));
        let Active: Vec<_> = (0..MaxActiveInstances - 1)
            .map(|Index| Search.Limit(&format!("busy@{Index}"), 1).unwrap())
            .collect();
        assert_eq!(
            Search.Limit("oneTooMany", 1).unwrap_err().Code,
            "Research.Capacity"
        );
        drop(Active);
        Search.Limit("oneTooMany", 1).unwrap();
    }
}
