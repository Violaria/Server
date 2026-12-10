//! Host-owned credentials are independent of model configuration and call journals.
use crate::Result;
use armillaryProtocol::GatewayCredentialStatus;
use async_trait::async_trait;

#[async_trait]
pub trait CredentialProvider: Send + Sync {
    fn acceptsReference(&self, reference: &str) -> bool;
    async fn value(&self, reference: &str) -> Result<String>;
    async fn status(&self, reference: &str) -> Result<GatewayCredentialStatus>;
}
