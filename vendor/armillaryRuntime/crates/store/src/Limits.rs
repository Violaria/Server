//! Bounds this crate enforces on what it admits and persists. Each is named
//! for what it bounds; equal numbers with different meanings stay separate so
//! that one can change alone.

/// The idempotency key of one write; `WorkflowSignalRequest.idempotencyKey`
/// states the same bound in the Protocol schema.
pub(crate) const IdempotencyKeyBytes: usize = 128;
/// The text of one Session input; `SessionInputRequest.input` states the same
/// bound in the Protocol schema.
pub(crate) const SessionInputBytes: usize = 65_536;
/// The text one Agent is started, continued or messaged with;
/// `AgentStartRequest.input` states the same bound in the Protocol schema.
pub(crate) const AgentInputBytes: usize = 65_536;
/// Canonical JSON of the Skill definitions pinned into one Session.
pub(crate) const SkillSnapshotBytes: usize = 131_072;
/// Canonical JSON of one research receipt.
pub(crate) const ResearchReceiptBytes: usize = 1_048_576;
/// The stored messages of one workflow Agent step.
pub(crate) const AgentTranscriptBytes: usize = 262_144;
/// Canonical JSON of one memory query checkpoint.
pub(crate) const QueryCheckpointBytes: usize = 8 * 1024 * 1024;
/// Canonical JSON of one Gateway configuration publish request.
pub(crate) const GatewayConfigurationBytes: usize = 262_144;
/// Canonical JSON of one Job plan as its tool preview carries it.
pub(crate) const JobPlanBytes: usize = 131_072;
/// Canonical JSON of one Job outcome.
pub(crate) const JobOutcomeBytes: usize = 786_432;
/// Inputs one Session may hold pending.
pub(crate) const SessionPendingInputs: i64 = 100;
/// The identifier of one configuration record. Kinds whose Protocol schema
/// states a tighter identifier bound are held to it by their own validation.
pub(crate) const ConfigurationIdBytes: usize = 128;
/// Canonical JSON of one call specification, selection, bound request or
/// response record of the Gateway ledger.
pub(crate) const GatewayRecordBytes: usize = 16 * 1024 * 1024;
/// Canonical JSON of the admitted request of one Gateway attempt.
pub(crate) const GatewayAttemptRequestBytes: usize = 262_144;
/// Canonical JSON of one Gateway settlement request.
pub(crate) const GatewaySettlementBytes: usize = 65_536;
/// Canonical JSON of one model candidate selection.
pub(crate) const GatewayCandidateSelectionBytes: usize = 65_536;
/// Canonical JSON of one remote operation record.
pub(crate) const GatewayRemoteOperationBytes: usize = 32_768;
/// Canonical JSON of the usage observed for one Gateway attempt.
pub(crate) const GatewayUsageObservationBytes: usize = 32_768;
/// Canonical JSON of one summary program.
pub(crate) const SummaryProgramBytes: usize = 16 * 1024 * 1024;
/// Sources one memory index generation may read.
pub(crate) const GenerationSources: usize = 10_000;
/// Canonical JSON of the rows staged for one memory index generation.
pub(crate) const GenerationStagedBytes: usize = 256 * 1024 * 1024;
/// Items one history or listing read returns; one more row is fetched to
/// tell whether older items remain.
pub(crate) const HistoryPage: usize = 100;
/// The shortest lease a memory worker may take on a capture, generation or query.
pub(crate) const MemoryLeaseMinMs: u64 = 100;
/// The longest lease a memory worker may take on a capture, generation or query.
pub(crate) const MemoryLeaseMaxMs: u64 = 300_000;
/// Queries one memory archive may hold pending or running.
pub(crate) const MemoryActiveQueries: i64 = 128;
