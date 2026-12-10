//! Bounds this crate enforces on instance parameters and capability inputs.
//! Each is named for what it bounds; equal numbers with different meanings
//! stay separate so that one can change alone.

/// The longest silence an instance may allow between two pieces of a response.
pub(crate) const IDLE_TIMEOUT_SECONDS: u64 = 300;
/// The longest time an instance may ask a provider to keep a model loaded.
pub(crate) const KEEP_ALIVE_SECONDS: u64 = 3_600;
/// GPUs an instance may assign to a model.
pub(crate) const GPU_COUNT: u64 = 64;
/// Characters of one text given to an embedding or reranking capability.
pub(crate) const CAPABILITY_TEXT_CHARACTERS: usize = 8_192;
/// Texts of one embedding or reranking input.
pub(crate) const CAPABILITY_TEXTS: usize = 64;

/// Passages one retrieval may return.
pub const PASSAGES: u64 = 50;
/// Characters of one passage a retrieval returns.
pub const PASSAGE_CHARACTERS: usize = 4_000;
/// What a capability service may answer a probe with.
pub(crate) const PROBE_BYTES: usize = 1_048_576;
