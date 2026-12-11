//! Provider caches that hold the system text and tools of one Session's
//! requests to one model binding. The driver creates and uses them; the Host
//! records them and deletes them with the Session.
use crate::Result;
use ArmillaryProtocol::VersionRef;
use async_trait::async_trait;

/// The cached content of one Session and binding, as last recorded.
#[derive(Clone, Debug, PartialEq)]
pub struct CachedContent {
    pub SessionId: String,
    /// The binding as `id@revision`.
    pub Binding: String,
    /// The instance the provider cache was created on.
    pub Instance: VersionRef,
    /// Digest of the model, system text, tools and tool configuration it holds.
    pub Digest: String,
    /// The provider's resource name; absent when the content is below the
    /// model's minimum and requests with this digest are sent in full.
    pub Name: Option<String>,
    /// Tokens the provider reports the cached content to hold.
    pub Tokens: u64,
    pub TtlSeconds: u64,
    pub ExpiresAtMs: u64,
}

/// The record of cached contents, kept by the Host's store.
#[async_trait]
pub trait CachedContents: Send + Sync {
    async fn CachedContent(&self, Session: &str, Binding: &str) -> Result<Option<CachedContent>>;
    /// Records `content` as the cached content of its Session and binding.
    async fn RecordCachedContent(&self, Content: &CachedContent) -> Result<()>;
    /// Removes the record of a Session and binding.
    async fn ForgetCachedContent(&self, Session: &str, Binding: &str) -> Result<()>;
}
