//! Bounds this crate enforces on its built-in tools, each named for what it
//! bounds. Equal numbers with different meanings stay separate so that one
//! can change alone.

/// The most bytes one Read call may ask for.
pub(crate) const READ_BYTES: u64 = 65_536;
/// The longest time budget an Exec configuration may grant one command;
/// `CommandPreview.timeoutSeconds` states the same bound in the Protocol
/// schema. It bounds a command, not a workflow leaf, whose deadline is the
/// Protocol limit `workflowLeafSeconds`.
pub(crate) const EXEC_TIMEOUT_SECONDS: u64 = 300;
/// The most retained output an Exec configuration may grant;
/// `CommandPreview.outputLimitBytes` states the same bound in the Protocol schema.
pub(crate) const EXEC_OUTPUT_BYTES: u64 = 65_536;
/// Canonical JSON of the arguments of one Exec call.
pub(crate) const EXEC_ARGUMENTS_BYTES: usize = 16_384;
/// Canonical JSON of one schema an MCP server declares.
pub(crate) const MCP_SCHEMA_BYTES: usize = 65_536;
/// The name of one tool an MCP server declares.
pub(crate) const MCP_TOOL_NAME_BYTES: usize = 256;
/// Canonical JSON of one tool descriptor an MCP server declares.
pub(crate) const MCP_DESCRIPTOR_BYTES: usize = 131_072;
/// The identifier of one configured MCP server.
pub(crate) const MCP_SERVER_ID_BYTES: usize = 64;
/// The longest time budget of one MCP operation;
/// `McpConnectionView.timeoutSeconds` states the same bound in the Protocol schema.
pub(crate) const MCP_TIMEOUT_SECONDS: u64 = 300;
/// Connections one MCP server configuration may hold open.
pub(crate) const MCP_CONNECTIONS: usize = 64;
/// Workspaces one MCP server configuration may serve.
pub(crate) const MCP_WORKSPACES: usize = 128;
/// The identifier of one workspace an MCP server serves.
pub(crate) const MCP_WORKSPACE_ID_BYTES: usize = 128;
/// Arguments of one MCP subprocess.
pub(crate) const MCP_ARGUMENTS: usize = 128;
/// One argument of an MCP subprocess.
pub(crate) const MCP_ARGUMENT_BYTES: usize = 4_096;
/// Files pinned beside one MCP subprocess.
pub(crate) const MCP_PINNED_FILES: usize = 128;
/// The executable or one pinned file of an MCP subprocess.
pub(crate) const MCP_PINNED_FILE_BYTES: u64 = 64 * 1024 * 1024;
/// Environment variables of one MCP subprocess, secret ones included.
pub(crate) const MCP_ENVIRONMENT_VARIABLES: usize = 64;
/// The name of one environment variable of an MCP subprocess.
pub(crate) const MCP_ENVIRONMENT_NAME_BYTES: usize = 128;
/// The value of one environment variable of an MCP subprocess.
pub(crate) const MCP_ENVIRONMENT_VALUE_BYTES: usize = 16_384;
/// The name of one MCP tool binding.
pub(crate) const MCP_BINDING_NAME_BYTES: usize = 128;
/// The description of one MCP tool binding.
pub(crate) const MCP_DESCRIPTION_BYTES: usize = 16_384;
/// One MCP secret file.
pub(crate) const MCP_SECRET_BYTES: u64 = 16_384;
/// The longest time budget one worker invocation may be configured with.
pub(crate) const WORKER_TIMEOUT_SECONDS: u64 = 300;
/// What one hook may print.
pub(crate) const HOOK_OUTPUT_BYTES: u64 = 65_536;
