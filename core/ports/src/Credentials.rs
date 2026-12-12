//! Host-owned credentials are independent of model configuration and call journals.
use crate::Result;
use ArmillaryProtocol::GatewayCredentialStatus;
use async_trait::async_trait;

#[async_trait]
pub trait CredentialProvider: Send + Sync {
    fn AcceptsReference(&self, Reference: &str) -> bool;
    async fn Value(&self, Reference: &str) -> Result<String>;
    async fn Status(&self, Reference: &str) -> Result<GatewayCredentialStatus>;
}
