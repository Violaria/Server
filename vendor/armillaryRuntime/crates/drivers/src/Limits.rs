//! Bounds this crate enforces on instance parameters and capability inputs.
//! Each is named for what it bounds; equal numbers with different meanings
//! stay separate so that one can change alone.

/// The longest silence an instance may allow between two pieces of a response.
pub(crate) const IdleTimeoutSeconds: u64 = 300;
/// The longest time an instance may ask a provider to keep a model loaded.
pub(crate) const KeepAliveSeconds: u64 = 3_600;
/// The shortest and longest time a Gemini cached content is kept between uses.
pub(crate) const CachedContentTtlSeconds: std::ops::RangeInclusive<u64> = 300..=86_400;
/// GPUs an instance may assign to a model.
pub(crate) const GpuCount: u64 = 64;
/// Characters of one text given to an embedding or reranking capability.
pub(crate) const CapabilityTextCharacters: usize = 8_192;
/// Texts of one embedding or reranking input.
pub(crate) const CapabilityTexts: usize = 64;

/// Passages one retrieval may return.
pub const Passages: u64 = 50;
/// Characters of one passage a retrieval returns.
pub const PassageCharacters: usize = 4_000;
/// What a capability service may answer a probe with.
pub(crate) const ProbeBytes: usize = 1_048_576;
