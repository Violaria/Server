//! Bounds this crate enforces on its built-in tools, each named for what it
//! bounds. Equal numbers with different meanings stay separate so that one
//! can change alone.

/// The most bytes one Read call may ask for.
pub(crate) const ReadBytes: u64 = 65_536;
/// The longest time budget an Exec configuration may grant one command;
/// `CommandPreview.timeoutSeconds` states the same bound in the Protocol
/// schema. It bounds a command, not a workflow leaf, whose deadline is the
/// Protocol limit `workflowLeafSeconds`.
pub(crate) const ExecTimeoutSeconds: u64 = 300;
/// The most retained output an Exec configuration may grant;
/// `CommandPreview.outputLimitBytes` states the same bound in the Protocol schema.
pub(crate) const ExecOutputBytes: u64 = 65_536;
/// Canonical JSON of the arguments of one Exec call.
pub(crate) const ExecArgumentsBytes: usize = 16_384;
/// Canonical JSON of one schema an MCP server declares.
pub(crate) const McpSchemaBytes: usize = 65_536;
/// The name of one tool an MCP server declares.
pub(crate) const McpToolNameBytes: usize = 256;
/// Canonical JSON of one tool descriptor an MCP server declares.
pub(crate) const McpDescriptorBytes: usize = 131_072;
/// The identifier of one configured MCP server.
pub(crate) const McpServerIdBytes: usize = 64;
/// The longest time budget of one MCP operation;
/// `McpConnectionView.timeoutSeconds` states the same bound in the Protocol schema.
pub(crate) const McpTimeoutSeconds: u64 = 300;
/// Connections one MCP server configuration may hold open.
pub(crate) const McpConnections: usize = 64;
/// Workspaces one MCP server configuration may serve.
pub(crate) const McpWorkspaces: usize = 128;
/// The identifier of one workspace an MCP server serves.
pub(crate) const McpWorkspaceIdBytes: usize = 128;
/// Arguments of one MCP subprocess.
pub(crate) const McpArguments: usize = 128;
/// One argument of an MCP subprocess.
pub(crate) const McpArgumentBytes: usize = 4_096;
/// Files pinned beside one MCP subprocess.
pub(crate) const McpPinnedFiles: usize = 128;
/// The executable or one pinned file of an MCP subprocess.
pub(crate) const McpPinnedFileBytes: u64 = 64 * 1024 * 1024;
/// Environment variables of one MCP subprocess, secret ones included.
pub(crate) const McpEnvironmentVariables: usize = 64;
/// The name of one environment variable of an MCP subprocess.
pub(crate) const McpEnvironmentNameBytes: usize = 128;
/// The value of one environment variable of an MCP subprocess.
pub(crate) const McpEnvironmentValueBytes: usize = 16_384;
/// The name of one MCP tool binding.
pub(crate) const McpBindingNameBytes: usize = 128;
/// The description of one MCP tool binding.
pub(crate) const McpDescriptionBytes: usize = 16_384;
/// One MCP secret file.
pub(crate) const McpSecretBytes: u64 = 16_384;
/// The longest time budget one worker invocation may be configured with.
pub(crate) const WorkerTimeoutSeconds: u64 = 300;
/// What one hook may print.
pub(crate) const HookOutputBytes: u64 = 65_536;
