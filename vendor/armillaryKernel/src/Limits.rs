/// Concurrent holders one resource group may admit.
pub const ResourceGroupCapacity: u64 = 64;
/// The name of one resource group.
pub const ResourceGroupNameBytes: usize = 128;
/// Maximum concurrently running Jobs configured on one Host.
pub const ConcurrentJobs: usize = 16;
/// Requests allowed to queue for a busy resource group.
pub const ResourceQueueCapacity: u64 = 4096;
/// Longest wait for one resource permit.
pub const ResourceWaitMs: u64 = 300_000;
/// Maximum number of contiguous read-only tool calls in flight.
pub const MaxParallelReads: usize = 8;
