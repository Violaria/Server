//! Bounds this crate enforces on what it admits and persists. Each is named
//! for what it bounds; equal numbers with different meanings stay separate so
//! that one can change alone.

/// The idempotency key of one write; `WorkflowSignalRequest.idempotencyKey`
/// states the same bound in the Protocol schema.
pub(crate) const IDEMPOTENCY_KEY_BYTES: usize = 128;
/// The text of one Session input; `SessionInputRequest.input` states the same
/// bound in the Protocol schema.
pub(crate) const SESSION_INPUT_BYTES: usize = 65_536;
/// The text one Agent is started, continued or messaged with;
/// `AgentStartRequest.input` states the same bound in the Protocol schema.
pub(crate) const AGENT_INPUT_BYTES: usize = 65_536;
/// Canonical JSON of the Skill definitions pinned into one Session.
pub(crate) const SKILL_SNAPSHOT_BYTES: usize = 131_072;
/// Canonical JSON of one research receipt.
pub(crate) const RESEARCH_RECEIPT_BYTES: usize = 1_048_576;
/// The stored messages of one workflow Agent step.
pub(crate) const AGENT_TRANSCRIPT_BYTES: usize = 262_144;
/// Canonical JSON of one memory query checkpoint.
pub(crate) const QUERY_CHECKPOINT_BYTES: usize = 8 * 1024 * 1024;
/// Canonical JSON of one Gateway configuration publish request.
pub(crate) const GATEWAY_CONFIGURATION_BYTES: usize = 262_144;
/// Canonical JSON of one Job plan as its tool preview carries it.
pub(crate) const JOB_PLAN_BYTES: usize = 131_072;
/// Canonical JSON of one Job outcome.
pub(crate) const JOB_OUTCOME_BYTES: usize = 786_432;
/// Inputs one Session may hold pending.
pub(crate) const SESSION_PENDING_INPUTS: i64 = 100;
/// The identifier of one configuration record. Kinds whose Protocol schema
/// states a tighter identifier bound are held to it by their own validation.
pub(crate) const CONFIGURATION_ID_BYTES: usize = 128;
/// Canonical JSON of one call specification, selection, bound request or
/// response record of the Gateway ledger.
pub(crate) const GATEWAY_RECORD_BYTES: usize = 16 * 1024 * 1024;
/// Canonical JSON of the admitted request of one Gateway attempt.
pub(crate) const GATEWAY_ATTEMPT_REQUEST_BYTES: usize = 262_144;
/// Canonical JSON of one Gateway settlement request.
pub(crate) const GATEWAY_SETTLEMENT_BYTES: usize = 65_536;
/// Canonical JSON of one model candidate selection.
pub(crate) const GATEWAY_CANDIDATE_SELECTION_BYTES: usize = 65_536;
/// Canonical JSON of one remote operation record.
pub(crate) const GATEWAY_REMOTE_OPERATION_BYTES: usize = 32_768;
/// Canonical JSON of the usage observed for one Gateway attempt.
pub(crate) const GATEWAY_USAGE_OBSERVATION_BYTES: usize = 32_768;
/// Canonical JSON of one summary program.
pub(crate) const SUMMARY_PROGRAM_BYTES: usize = 16 * 1024 * 1024;
/// Sources one memory index generation may read.
pub(crate) const GENERATION_SOURCES: usize = 10_000;
/// Canonical JSON of the rows staged for one memory index generation.
pub(crate) const GENERATION_STAGED_BYTES: usize = 256 * 1024 * 1024;
/// Items one history or listing read returns; one more row is fetched to
/// tell whether older items remain.
pub(crate) const HISTORY_PAGE: usize = 100;
/// The shortest lease a memory worker may take on a capture, generation or query.
pub(crate) const MEMORY_LEASE_MIN_MS: u64 = 100;
/// The longest lease a memory worker may take on a capture, generation or query.
pub(crate) const MEMORY_LEASE_MAX_MS: u64 = 300_000;
/// Queries one memory archive may hold pending or running.
pub(crate) const MEMORY_ACTIVE_QUERIES: i64 = 128;
