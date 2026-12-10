//! Bounds this Host enforces and, where a client must know them, announces.
//! Each is named for what it bounds; equal numbers with different meanings
//! stay separate so that one can change alone.

/// Canonical JSON of one management request. Announced as `requestBytes`.
pub const REQUEST_BYTES: usize = armillaryProtocol::LIMIT_REQUEST_BYTES as usize;
/// One memory import or contribution request. Announced as `memoryRequestBytes`.
pub const MEMORY_REQUEST_BYTES: usize = armillaryProtocol::LIMIT_MEMORY_REQUEST_BYTES as usize;
/// Events returned by one read. Announced as `eventPage`.
pub const EVENT_PAGE: u32 = armillaryProtocol::LIMIT_EVENT_PAGE as u32;

/// One configured tool or Job description.
pub(crate) const DESCRIPTION_BYTES: usize = 16_384;
/// Output tokens one Recipe budget may grant.
pub(crate) const RECIPE_OUTPUT_TOKENS: u64 = 1_048_576;
/// Canonical JSON of the auxiliary model bindings of one Session.
pub(crate) const MODEL_BINDINGS_BYTES: usize = 65_536;
/// Canonical JSON of the workflow definitions of one Session.
pub(crate) const WORKFLOW_DEFINITIONS_BYTES: usize = 131_072;
/// Canonical JSON of the capability bindings of one Session.
pub(crate) const CAPABILITY_BINDINGS_BYTES: usize = 131_072;
/// Canonical JSON of one capability input.
pub(crate) const CAPABILITY_INPUT_BYTES: usize = 131_072;
/// One capability, instance-parameter or model-parameter schema.
pub(crate) const CAPABILITY_SCHEMA_BYTES: usize = 65_536;
/// The summary a capability driver returns beside its output.
pub(crate) const CAPABILITY_SUMMARY_BYTES: usize = 16_384;
/// Canonical JSON of one Job input.
pub(crate) const JOB_INPUT_BYTES: usize = 32_768;
/// Retained output of one workflow or capability Job.
pub(crate) const JOB_OUTPUT_BYTES: u64 = 16_384;
/// Output tokens of one workflow Agent node.
pub(crate) const NODE_OUTPUT_TOKENS: u64 = 32_768;
/// Output tokens of one turn of a workflow Agent node.
pub(crate) const NODE_TURN_TOKENS: u64 = 16_384;
/// One research tool result as the model sees it.
pub(crate) const RESEARCH_RESULT_BYTES: usize = 65_536;
/// Canonical JSON of the configured research egress.
pub(crate) const RESEARCH_EGRESS_BYTES: usize = 65_536;
/// Canonical JSON of one trigger definition.
pub(crate) const TRIGGER_DEFINITION_BYTES: usize = 65_536;
/// Canonical JSON of one trigger event payload.
pub(crate) const TRIGGER_PAYLOAD_BYTES: usize = 16_384;
/// Evidence read back for one source-context citation.
pub(crate) const CITATION_BYTES: u64 = armillaryCore::limits::MEMORY_CITATION_BYTES;
/// One workflow alias of a Session.
pub(crate) const WORKFLOW_ALIAS_BYTES: usize = 64;
/// Canonical JSON of one prepared workflow plan.
pub(crate) const WORKFLOW_PLAN_BYTES: usize = 122_880;
/// Canonical JSON of one prepared research configuration as the journal holds it.
pub(crate) const RESEARCH_PREVIEW_BYTES: usize = 49_152;
/// Canonical JSON of one reranking request.
pub(crate) const RERANK_INPUT_BYTES: usize = 131_072;
/// The longest foreground wait for an Agent execution.
pub(crate) const AGENT_WAIT_MS: u64 = 30_000;
/// How long a claimed piece of memory work stays leased without renewal.
pub(crate) const MEMORY_LEASE_MS: u64 = 30_000;
/// The largest millisecond timestamp every client number type represents exactly.
pub(crate) const EXACT_TIMESTAMP_MS: u128 = armillaryCore::limits::EXACT_TIMESTAMP_MS as u128;
/// Trigger occurrences that may be active at once.
pub(crate) const TRIGGER_ACTIVE_OCCURRENCES: u64 = 64;
/// Jobs the Host may run at once.
pub(crate) const JOB_CONCURRENCY: usize = 16;
/// Jobs one Session may hold active.
pub(crate) const SESSION_ACTIVE_JOBS: u64 = 64;
