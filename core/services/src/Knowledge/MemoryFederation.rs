//! Explicit client-relayed federation. Transient original bytes live only in
//! this bounded process-owned buffer, never in a journal or database manifest.
use super::*;

const MaxBufferBytes: usize = 16 * 1024 * 1024;
const MaxBufferGrants: usize = 128;
pub(crate) struct ContributionBuffer {
    pub Receipt: MemoryTransferReceipt,
    pub Session: String,
    pub Run: Option<String>,
    pub Documents: Vec<MemorySourceDocument>,
    Bytes: usize,
}
pub(crate) fn NowMs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        // A clock before the epoch reads as zero, which expires every grant.
        .unwrap_or_default()
        .as_millis() as u64
}
pub(crate) fn Prune(Buffers: &mut BTreeMap<String, ContributionBuffer>) {
    let Now = NowMs();
    Buffers.retain(|_, Buffer| Buffer.Receipt.ExpiresAtUnixMs > Now);
}
/// Keep transient payloads stable from admission until the accepted Run owns
/// them. Dropping a reservation on rejection leaves the payloads unclaimed.
pub(crate) struct Reservation<'a>(
    tokio::sync::MutexGuard<'a, BTreeMap<String, ContributionBuffer>>,
);
impl Reservation<'_> {
    pub(crate) fn Attach(mut self, Run: &str, Snapshot: &SessionSnapshot) {
        for Reference in Snapshot.SourceMemoryContributions.iter().flatten() {
            if let Some(Buffer) = self.0.get_mut(&Reference.GrantId) {
                Buffer.Run = Some(Run.to_owned());
            }
        }
    }
}

impl MemoryService {
    pub(crate) async fn ReserveContributions(
        &self,
        Session: &str,
        Key: &str,
    ) -> Result<Reservation<'_>> {
        // Serialize admission with buffer receive/revoke. No accepted reference
        // can race ahead of the corresponding in-memory payload insertion.
        let mut Contributions = self.MemoryContributions.lock().await;
        Prune(&mut Contributions);
        for Grant in self.Store.PendingMemoryContributions(Session, Key).await? {
            if Grant.Definition.Disconnect == "Error"
                && !Contributions.get(&Grant.Id).is_some_and(|Contribution| {
                    Grant.LatestReceipt.as_ref().is_some_and(|Receipt| {
                        Receipt.State == "Ready"
                            && Contribution.Receipt.PacketDigest == Receipt.PacketDigest
                    })
                })
            {
                return Err(Fault::New(
                    "Memory.ContributionUnavailable",
                    "Required transient contribution is not buffered",
                ));
            }
        }
        Ok(Reservation(Contributions))
    }

    pub(crate) async fn ReceiveMemoryTransfer(
        &self,
        Archive: &MemoryArchiveDefinition,
        Workspace: &str,
        Packet: MemorySignedTransfer,
    ) -> Result<MemoryTransferReceipt> {
        let mut Buffers = self.MemoryContributions.lock().await;
        Prune(&mut Buffers);
        let Transient = Packet.Payload.Mode == "Transient";
        let Bytes = if Transient {
            ArmillaryServerPorts::StableJson::ToVec(&Packet)
                .map_err(|Error| Fault::New("Request.Invalid", Error.to_string()))?
                .len()
        } else {
            0
        };
        if Transient && Packet.Payload.State == "Active" {
            let Used = Buffers
                .iter()
                .filter(|(Key, _)| *Key != &Packet.Payload.GrantId)
                .map(|(_, Buffer)| Buffer.Bytes)
                .sum::<usize>();
            if Used.saturating_add(Bytes) > MaxBufferBytes
                || (!Buffers.contains_key(&Packet.Payload.GrantId)
                    && Buffers.len() >= MaxBufferGrants)
            {
                return Err(Fault::New("Memory.Quota", "Transient Host buffer is full"));
            }
        }
        let Receipt = self
            .Store
            .ReceiveMemoryPacket(Archive, Workspace, &Packet, NowMs())
            .await?;
        if Transient && Receipt.State == "Ready" {
            let Grant = self
                .Store
                .MemoryGrant(Archive, Workspace, &Receipt.GrantId)
                .await?;
            let Documents = Packet
                .Payload
                .Records
                .into_iter()
                .filter_map(|Record| match Record {
                    MemoryTransferRecord::Active(Record) => Some(Record.Document),
                    _ => None,
                })
                .collect();
            Buffers.insert(
                Receipt.GrantId.clone(),
                ContributionBuffer {
                    Receipt: Receipt.clone(),
                    Session: Grant
                        .Definition
                        .SessionId
                        .expect("validated transient Session"),
                    Run: Grant.RunId,
                    Documents,
                    Bytes,
                },
            );
        } else {
            Buffers.remove(&Receipt.GrantId);
        }
        Ok(Receipt)
    }
    pub(crate) async fn ContributionEvidence(
        &self,
        Context: &SessionContext,
        References: &[MemoryContributionRef],
    ) -> Result<Vec<MemoryContributionEvidence>> {
        let mut Buffers = self.MemoryContributions.lock().await;
        Prune(&mut Buffers);
        let mut Output = vec![];
        for Reference in References {
            let Result = async {
                let Grant = self
                    .Store
                    .ValidateMemoryContribution(
                        &Context.SessionId,
                        &Context.RunId,
                        &Context.WorkspaceId,
                        Reference,
                    )
                    .await?;
                let Buffer = Buffers.get(&Reference.GrantId).ok_or_else(|| {
                    Fault::New(
                        "Memory.ContributionUnavailable",
                        "Transient original bytes are no longer in this Host process",
                    )
                })?;
                let Receipt = Grant.LatestReceipt.as_ref().expect("validated ready grant");
                if Buffer.Session != Context.SessionId
                    || Buffer.Run.as_deref() != Some(&Context.RunId)
                    || Buffer.Receipt.EvidenceDigest != Reference.EvidenceDigest
                    || Buffer.Receipt.Sequence != Receipt.Sequence
                {
                    return Err(Fault::New(
                        "Memory.ContributionScope",
                        "Transient buffer differs from the accepted grant",
                    ));
                }
                Ok(Buffer.Documents.clone())
            }
            .await;
            let (Documents, State, Reason) = match Result {
                Ok(Documents) => (Documents, "Ready", None),
                Err(Error) if Reference.Disconnect == "Omit" => {
                    (vec![], "Unavailable", Some(Error.Code))
                }
                Err(Error) => return Err(Error),
            };
            Output.push(MemoryContributionEvidence {
                Reference: Reference.clone(),
                Documents,
                State: State.into(),
                Reason,
            });
        }
        Ok(Output)
    }
    pub(crate) fn StartContributionExpiry(self: &Arc<Self>) {
        let Memory = Arc::downgrade(self);
        let Shutdown = self.Shutdown.clone();
        let Intervals = self.Config.Intervals;
        self.Tasks.spawn(async move {
            loop {
                tokio::select! {biased;_=Shutdown.cancelled()=>break,_=tokio::time::sleep(crate::WakeTimers::Period(Intervals.ContributionExpiryMs))=>{}}
                let Some(Memory) = Memory.upgrade() else {break;};
                Prune(&mut *Memory.MemoryContributions.lock().await);
            }
        });
    }
}
