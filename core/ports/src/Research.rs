//! Research is a tool capability, independent of model inference and memory.
pub mod Ledger;
use crate::{Fault, Result};
use ArmillaryProtocol::{
    ResearchRedirect, ResearchScope, ResearchSearchHit, ResearchSearchRequest, ResolvedWebSearch,
    WebSearchInstance,
};
use async_trait::async_trait;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

pub struct SearchOutput {
    pub EffectiveParameters: Value,
    pub Results: Vec<ResearchSearchHit>,
    pub PartialErrors: Vec<Value>,
    pub Native: Vec<u8>,
    pub WireBytes: u64,
    pub Truncated: bool,
}
pub struct PageOutput {
    pub OriginalUrl: String,
    pub FinalUrl: String,
    pub Hops: Vec<ResearchRedirect>,
    pub Status: u16,
    pub MediaType: String,
    pub ContentEncoding: Option<String>,
    pub Etag: Option<String>,
    pub LastModified: Option<String>,
    pub Raw: Vec<u8>,
    /// Includes redirect response bodies, for shared request/byte accounting.
    pub WireBytes: u64,
    pub DecodedBytes: u64,
    pub Text: String,
    pub Parser: String,
    pub Truncated: bool,
    pub UnsupportedReason: Option<String>,
}

/// Invoked immediately before sending a provider/page request. Host execution
/// commits its durable dispatch marker here, after queue/DNS/credential work.
/// Page redirects invoke it again to recheck the same execution authority.
#[async_trait]
pub trait DispatchGuard: Send + Sync {
    async fn BeforeSend(&self) -> Result<()>;
}
pub struct ProbeDispatch;
#[async_trait]
impl DispatchGuard for ProbeDispatch {
    async fn BeforeSend(&self) -> Result<()> {
        Ok(())
    }
}
#[async_trait]
pub trait WebSearchProvider: Send + Sync {
    fn Id(&self) -> &str;
    fn ParametersSchema(&self) -> Value;
    /// Pure publication validation; must not contact a provider or consume quota.
    fn ValidateInstance(&self, Instance: &WebSearchInstance, Scope: &ResearchScope) -> Result<()>;
    fn Validate(&self, Binding: &ResolvedWebSearch) -> Result<()>;
    /// Pure, complete validation of the actual query and authorized overrides.
    fn ValidateRequest(
        &self,
        Binding: &ResolvedWebSearch,
        Input: &ResearchSearchRequest,
    ) -> Result<Value>;
    async fn Search(
        &self,
        Binding: &ResolvedWebSearch,
        Input: &ResearchSearchRequest,
        Cancel: &CancellationToken,
    ) -> Result<SearchOutput> {
        self.SearchWithDispatch(Binding, Input, Cancel, &ProbeDispatch)
            .await
    }
    async fn SearchWithDispatch(
        &self,
        Binding: &ResolvedWebSearch,
        Input: &ResearchSearchRequest,
        Cancel: &CancellationToken,
        Dispatch: &dyn DispatchGuard,
    ) -> Result<SearchOutput>;
}
#[async_trait]
pub trait WebDocumentReader: Send + Sync {
    async fn Read(
        &self,
        Scope: &ResearchScope,
        Url: &str,
        Cancel: &CancellationToken,
    ) -> Result<PageOutput> {
        self.ReadWithDispatch(Scope, Url, Cancel, &ProbeDispatch)
            .await
    }
    async fn ReadWithDispatch(
        &self,
        Scope: &ResearchScope,
        Url: &str,
        Cancel: &CancellationToken,
        Dispatch: &dyn DispatchGuard,
    ) -> Result<PageOutput>;
}

/// Override individual native fields only. Endpoint, credentials and transport
/// are not part of this namespace, even when an administrator allows a field.
pub fn EffectiveParameters(
    Binding: &ResolvedWebSearch,
    Input: &ResearchSearchRequest,
) -> Result<Value> {
    let mut Parameters = serde_json::to_value(&Binding.Recipe.NativeParameters).expect("JSON map");
    for (Section, Fields) in &Input.NativeOverrides {
        if !matches!(Section.as_str(), "Query" | "Headers") {
            return Err(Fault::New(
                "Research.Override",
                "Unsupported native parameter section",
            ));
        }
        let Fields = Fields.as_object().ok_or_else(|| {
            Fault::New(
                "Research.Override",
                "Native override section must be an object",
            )
        })?;
        if Parameters.get(Section).is_none() {
            Parameters[Section] = json!({});
        }
        for (Field, Value) in Fields {
            let Path = format!("/{Section}/{Field}");
            if Field == "q" || !Binding.Recipe.AllowedOverrides.contains(&Path) {
                return Err(
                    Fault::New("Research.Override", "Native override is not authorized")
                        .Param("Path", Path),
                );
            }
            Parameters[Section][Field] = Value.clone();
        }
    }
    if Parameters.get("Query").is_none() {
        Parameters["Query"] = json!({});
    }
    if !Parameters["Query"].is_object() {
        return Err(Fault::New(
            "Research.Parameters",
            "Native query parameters must be an object",
        ));
    }
    Parameters["Query"]["q"] = Value::String(Input.Query.clone());
    Ok(Parameters)
}
