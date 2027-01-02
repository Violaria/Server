//! Bounds this Host enforces and, where a client must know them, announces.
//! Each is named for what it bounds; equal numbers with different meanings
//! stay separate so that one can change alone.

/// Canonical JSON of one management request. Announced as `requestBytes`.
pub const RequestBytes: usize = ArmillaryProtocol::LimitRequestBytes as usize;
/// One memory import or contribution request. Announced as `memoryRequestBytes`.
pub const MemoryRequestBytes: usize = ArmillaryProtocol::LimitMemoryRequestBytes as usize;
/// Events returned by one read. Announced as `eventPage`.
pub const EventPage: u32 = ArmillaryProtocol::LimitEventPage as u32;

/// How long one request waits for a step of a driven Run.
pub(crate) const StepWait: std::time::Duration = std::time::Duration::from_secs(20);
/// One configured tool or Job description.
pub(crate) const DescriptionBytes: usize = 16_384;
/// Output tokens one Recipe budget may grant.
pub(crate) const RecipeOutputTokens: u64 = 1_048_576;
/// Canonical JSON of the auxiliary model bindings of one Session.
pub(crate) const ModelBindingsBytes: usize = 65_536;
/// Canonical JSON of the workflow definitions of one Session.
pub(crate) const WorkflowDefinitionsBytes: usize = 131_072;
/// Canonical JSON of the capability bindings of one Session.
pub(crate) const CapabilityBindingsBytes: usize = 131_072;
/// Canonical JSON of one capability input.
pub(crate) const CapabilityInputBytes: usize = 131_072;
/// One capability, instance-parameter or model-parameter schema.
pub(crate) const CapabilitySchemaBytes: usize = 65_536;
/// The summary a capability driver returns beside its output.
pub(crate) const CapabilitySummaryBytes: usize = 16_384;
/// Canonical JSON of one Job input.
pub(crate) const JobInputBytes: usize = 32_768;
/// Retained output of one workflow or capability Job.
pub(crate) const JobOutputBytes: u64 = 16_384;
/// Output tokens of one workflow Agent node.
pub(crate) const NodeOutputTokens: u64 = 32_768;
/// Output tokens of one turn of a workflow Agent node.
pub(crate) const NodeTurnTokens: u64 = 16_384;
/// One research tool result as the model sees it.
pub(crate) const ResearchResultBytes: usize = 65_536;
/// Canonical JSON of the configured research egress.
pub(crate) const ResearchEgressBytes: usize = 65_536;
/// Canonical JSON of one trigger definition.
pub(crate) const TriggerDefinitionBytes: usize = 65_536;
/// Canonical JSON of one trigger event payload.
pub(crate) const TriggerPayloadBytes: usize = 16_384;
/// Evidence read back for one source-context citation.
pub(crate) const CitationBytes: u64 = ArmillaryServerPorts::Limits::MemoryCitationBytes;
/// One workflow alias of a Session.
pub(crate) const WorkflowAliasBytes: usize = 64;
/// Canonical JSON of one prepared workflow plan.
pub(crate) const WorkflowPlanBytes: usize = 122_880;
/// Canonical JSON of one prepared research configuration as the journal holds it.
pub(crate) const ResearchPreviewBytes: usize = 49_152;
/// Canonical JSON of one reranking request.
pub(crate) const RerankInputBytes: usize = 131_072;
/// The longest foreground wait for an Agent execution.
pub(crate) const AgentWaitMs: u64 = 30_000;
/// The longest wait of one `GetJob` call for a Job to change.
pub(crate) const JobWaitMs: u64 = 30_000;
/// How long a claimed piece of memory work stays leased without renewal.
pub(crate) const MemoryLeaseMs: u64 = 30_000;
/// The largest millisecond timestamp every client number type represents exactly.
pub(crate) const ExactTimestampMs: u128 = ArmillaryServerPorts::Limits::ExactTimestampMs as u128;
/// Trigger occurrences that may be active at once.
pub(crate) const TriggerActiveOccurrences: u64 = 64;
