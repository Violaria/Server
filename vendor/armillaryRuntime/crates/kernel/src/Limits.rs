/// Concurrent holders one resource group may admit.
pub const ResourceGroupCapacity: u64 = 64;
/// The name of one resource group.
pub const ResourceGroupNameBytes: usize = 128;
/// Maximum concurrently running Jobs configured on one Host.
pub const ConcurrentJobs: usize = 16;
/// Maximum active Jobs configured for one Session.
pub const ActiveJobsPerSession: u64 = 64;
