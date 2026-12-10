//! Explicit client-relayed federation. Transient original bytes live only in
//! this bounded process-owned buffer, never in a journal or database manifest.
use crate::*;

const MAX_BUFFER_BYTES: usize = 16 * 1024 * 1024;
const MAX_BUFFER_GRANTS: usize = 128;
pub(crate) struct ContributionBuffer {
    pub receipt: MemoryTransferReceipt,
    pub session: String,
    pub run: Option<String>,
    pub documents: Vec<MemorySourceDocument>,
    bytes: usize,
}
pub(crate) fn nowMs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        // A clock before the epoch reads as zero, which expires every grant.
        .unwrap_or_default()
        .as_millis() as u64
}
pub(crate) fn prune(buffers: &mut BTreeMap<String, ContributionBuffer>) {
    let now = nowMs();
    buffers.retain(|_, buffer| buffer.receipt.expiresAtUnixMs > now);
}
impl Host {
    pub(crate) async fn receiveMemoryTransfer(
        &self,
        archive: &MemoryArchiveDefinition,
        workspace: &str,
        packet: MemorySignedTransfer,
    ) -> Result<MemoryTransferReceipt> {
        let mut buffers = self.memoryContributions.lock().await;
        prune(&mut buffers);
        let transient = packet.payload.mode == "transient";
        let bytes = if transient {
            ArmillaryCore::StableJson::toVec(&packet)
                .map_err(|error| Fault::new("request.invalid", error.to_string()))?
                .len()
        } else {
            0
        };
        if transient && packet.payload.state == "active" {
            let used = buffers
                .iter()
                .filter(|(key, _)| *key != &packet.payload.grantId)
                .map(|(_, buffer)| buffer.bytes)
                .sum::<usize>();
            if used.saturating_add(bytes) > MAX_BUFFER_BYTES
                || (!buffers.contains_key(&packet.payload.grantId)
                    && buffers.len() >= MAX_BUFFER_GRANTS)
            {
                return Err(Fault::new("memory.quota", "Transient Host buffer is full"));
            }
        }
        let receipt = self
            .store
            .receiveMemoryPacket(archive, workspace, &packet, nowMs())
            .await?;
        if transient && receipt.state == "ready" {
            let grant = self
                .store
                .memoryGrant(archive, workspace, &receipt.grantId)
                .await?;
            let documents = packet
                .payload
                .records
                .into_iter()
                .filter_map(|record| match record {
                    MemoryTransferRecord::Active(record) => Some(record.document),
                    _ => None,
                })
                .collect();
            buffers.insert(
                receipt.grantId.clone(),
                ContributionBuffer {
                    receipt: receipt.clone(),
                    session: grant
                        .definition
                        .sessionId
                        .expect("validated transient Session"),
                    run: grant.runId,
                    documents,
                    bytes,
                },
            );
        } else {
            buffers.remove(&receipt.grantId);
        }
        Ok(receipt)
    }
    pub(crate) async fn contributionEvidence(
        &self,
        context: &SessionContext,
        references: &[MemoryContributionRef],
    ) -> Result<Vec<MemoryContributionEvidence>> {
        let mut buffers = self.memoryContributions.lock().await;
        prune(&mut buffers);
        let mut output = vec![];
        for reference in references {
            let result = async {
                let grant = self
                    .store
                    .validateMemoryContribution(
                        &context.sessionId,
                        &context.runId,
                        &context.workspaceId,
                        reference,
                    )
                    .await?;
                let buffer = buffers.get(&reference.grantId).ok_or_else(|| {
                    Fault::new(
                        "memory.contributionUnavailable",
                        "Transient original bytes are no longer in this Host process",
                    )
                })?;
                let receipt = grant.latestReceipt.as_ref().expect("validated ready grant");
                if buffer.session != context.sessionId
                    || buffer.run.as_deref() != Some(&context.runId)
                    || buffer.receipt.evidenceDigest != reference.evidenceDigest
                    || buffer.receipt.sequence != receipt.sequence
                {
                    return Err(Fault::new(
                        "memory.contributionScope",
                        "Transient buffer differs from the accepted grant",
                    ));
                }
                Ok(buffer.documents.clone())
            }
            .await;
            let (documents, state, reason) = match result {
                Ok(documents) => (documents, "ready", None),
                Err(error) if reference.disconnect == "omit" => {
                    (vec![], "unavailable", Some(error.code))
                }
                Err(error) => return Err(error),
            };
            output.push(MemoryContributionEvidence {
                reference: reference.clone(),
                documents,
                state: state.into(),
                reason,
            });
        }
        Ok(output)
    }
    pub(crate) fn startContributionExpiry(self: &Arc<Self>) {
        let host = Arc::downgrade(self);
        let shutdown = self.shutdown.clone();
        let intervals = self.config.intervals;
        self.tasks.spawn(async move {
            loop {
                tokio::select! {biased;_=shutdown.cancelled()=>break,_=tokio::time::sleep(crate::WakeTimers::period(intervals.contributionExpiryMs))=>{}}
                let Some(host) = host.upgrade() else {break;};
                prune(&mut *host.memoryContributions.lock().await);
            }
        });
    }
}
