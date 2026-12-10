//! Explicit MCP wire adapters. Agent loops, approvals and persistence remain in core/Host.
pub mod Config;
mod Enterprise;
mod Headers;
mod Registry;
mod Resources;
mod Transport;
mod Wire;
pub use Config::{McpBinding, McpConfig, McpTransport};
pub use Enterprise::{EnterpriseIdentity, OauthClient};
pub use Registry::Mcp;
