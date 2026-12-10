//! Research is a tool capability, independent of model inference and memory.
pub mod ledger;
use crate::{Fault, Result};
use armillaryProtocol::{
    ResearchRedirect, ResearchScope, ResearchSearchHit, ResearchSearchRequest, ResolvedWebSearch,
    WebSearchInstance,
};
use async_trait::async_trait;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

pub struct SearchOutput {
    pub effectiveParameters: Value,
    pub results: Vec<ResearchSearchHit>,
    pub partialErrors: Vec<Value>,
    pub native: Vec<u8>,
    pub wireBytes: u64,
    pub truncated: bool,
}
pub struct PageOutput {
    pub originalUrl: String,
    pub finalUrl: String,
    pub hops: Vec<ResearchRedirect>,
    pub status: u16,
    pub mediaType: String,
    pub contentEncoding: Option<String>,
    pub etag: Option<String>,
    pub lastModified: Option<String>,
    pub raw: Vec<u8>,
    /// Includes redirect response bodies, for shared request/byte accounting.
    pub wireBytes: u64,
    pub decodedBytes: u64,
    pub text: String,
    pub parser: String,
    pub truncated: bool,
    pub unsupportedReason: Option<String>,
}

/// Invoked immediately before sending a provider/page request. Host execution
/// commits its durable dispatch marker here, after queue/DNS/credential work.
/// Page redirects invoke it again to recheck the same execution authority.
#[async_trait]
pub trait DispatchGuard: Send + Sync {
    async fn beforeSend(&self) -> Result<()>;
}
pub struct ProbeDispatch;
#[async_trait]
impl DispatchGuard for ProbeDispatch {
    async fn beforeSend(&self) -> Result<()> {
        Ok(())
    }
}
#[async_trait]
pub trait WebSearchProvider: Send + Sync {
    fn id(&self) -> &str;
    fn parametersSchema(&self) -> Value;
    /// Pure publication validation; must not contact a provider or consume quota.
    fn validateInstance(&self, instance: &WebSearchInstance, scope: &ResearchScope) -> Result<()>;
    fn validate(&self, binding: &ResolvedWebSearch) -> Result<()>;
    /// Pure, complete validation of the actual query and authorized overrides.
    fn validateRequest(
        &self,
        binding: &ResolvedWebSearch,
        input: &ResearchSearchRequest,
    ) -> Result<Value>;
    async fn search(
        &self,
        binding: &ResolvedWebSearch,
        input: &ResearchSearchRequest,
        cancel: &CancellationToken,
    ) -> Result<SearchOutput> {
        self.searchWithDispatch(binding, input, cancel, &ProbeDispatch)
            .await
    }
    async fn searchWithDispatch(
        &self,
        binding: &ResolvedWebSearch,
        input: &ResearchSearchRequest,
        cancel: &CancellationToken,
        dispatch: &dyn DispatchGuard,
    ) -> Result<SearchOutput>;
}
#[async_trait]
pub trait WebDocumentReader: Send + Sync {
    async fn read(
        &self,
        scope: &ResearchScope,
        url: &str,
        cancel: &CancellationToken,
    ) -> Result<PageOutput> {
        self.readWithDispatch(scope, url, cancel, &ProbeDispatch)
            .await
    }
    async fn readWithDispatch(
        &self,
        scope: &ResearchScope,
        url: &str,
        cancel: &CancellationToken,
        dispatch: &dyn DispatchGuard,
    ) -> Result<PageOutput>;
}

/// Override individual native fields only. Endpoint, credentials and transport
/// are not part of this namespace, even when an administrator allows a field.
pub fn effectiveParameters(
    binding: &ResolvedWebSearch,
    input: &ResearchSearchRequest,
) -> Result<Value> {
    let mut parameters = serde_json::to_value(&binding.recipe.nativeParameters).expect("JSON map");
    for (section, fields) in &input.nativeOverrides {
        if !matches!(section.as_str(), "query" | "headers") {
            return Err(Fault::new(
                "research.override",
                "Unsupported native parameter section",
            ));
        }
        let fields = fields.as_object().ok_or_else(|| {
            Fault::new(
                "research.override",
                "Native override section must be an object",
            )
        })?;
        if parameters.get(section).is_none() {
            parameters[section] = json!({});
        }
        for (field, value) in fields {
            let path = format!("/{section}/{field}");
            if field == "q" || !binding.recipe.allowedOverrides.contains(&path) {
                return Err(
                    Fault::new("research.override", "Native override is not authorized")
                        .param("path", path),
                );
            }
            parameters[section][field] = value.clone();
        }
    }
    if parameters.get("query").is_none() {
        parameters["query"] = json!({});
    }
    if !parameters["query"].is_object() {
        return Err(Fault::new(
            "research.parameters",
            "Native query parameters must be an object",
        ));
    }
    parameters["query"]["q"] = Value::String(input.query.clone());
    Ok(parameters)
}
