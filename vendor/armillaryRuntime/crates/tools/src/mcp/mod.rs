//! Explicit MCP wire adapters. Agent loops, approvals and persistence remain in core/Host.
pub mod config;
mod enterprise;
mod headers;
mod registry;
mod resources;
mod transport;
mod wire;
pub use config::{McpBinding, McpConfig, McpTransport};
pub use enterprise::{EnterpriseIdentity, OauthClient};
pub use registry::Mcp;
