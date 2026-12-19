use super::*;
use Journal::{Claim, Journal as Ledger};
use SandboxManagerCommand as Command;
use SandboxManagerReply as Reply;

pub enum Outcome {
    Succeeded,
    /// The backend proved that there is no pending effect.
    Failed,
    Unknown,
}

#[async_trait]
pub trait Backend: Send + Sync {
    /// Some backends have no local persistent storage. Disk-backed ones
    /// must prove that their current layers agree with the receipt ledger.
    fn LayerExists(&self, _Target: &SandboxAssignment) -> Result<Option<bool>> {
        Ok(None)
    }
    fn Running(&self, _Target: &SandboxAssignment) -> bool {
        false
    }
    /// Whether no emulator, of this process or an earlier one, can still use
    /// the instance's disk. Only a backend that can prove it answers true.
    fn Idle(&self, _Target: &SandboxAssignment) -> bool {
        false
    }
    fn Supports(&self, Action: &SandboxAction) -> bool;
    async fn Apply(
        &self,
        Target: &SandboxAssignment,
        Intent: &SandboxIntent,
        End: Instant,
    ) -> Outcome;
}

pub fn ParametersDigest(Target: &SandboxAssignment, Action: &SandboxAction) -> Result<String> {
    Ok(Digest(&Encode(&(Target, Action))?))
}

pub struct Manager {
    Id: String,
    Entries: BTreeMap<String, SandboxAssignment>,
    Ledger: Ledger,
    Backend: Option<Arc<dyn Backend>>,
    #[cfg(target_os = "linux")]
    Relays: Option<crate::Relay::Relays>,
}

impl Manager {
    pub async fn Open(
        Id: String,
        Entries: Vec<SandboxAssignment>,
        Database: &Path,
        Backend: Option<Arc<dyn Backend>>,
    ) -> Result<Self> {
        if Entries.len() > LimitSandboxInventoryEntries as usize || Id.is_empty() {
            return Err(Invalid());
        }
        let mut Map = BTreeMap::new();
        let mut Guests = std::collections::BTreeSet::new();
        let mut Names = std::collections::BTreeSet::new();
        for Entry in Entries {
            ValidateDocument("SandboxAssignment", &serde_json::json!(Entry))
                .map_err(|_| Invalid())?;
            let Guest = &Entry.Identity;
            if Guest.ManagerId != Id
                || Guest.TemplateDigest != Entry.Template.Digest
                || !Guests.insert(Guest.DeviceId.clone())
                || !Names.insert(Entry.SandboxId.clone())
                || Map.insert(Guest.InstanceId.clone(), Entry).is_some()
            {
                return Err(Invalid());
            }
        }
        let Ledger = Ledger::Open(Database, &Id).await?;
        if let Some(Driver) = &Backend {
            for Target in Map.values() {
                if let Some(Present) = Driver.LayerExists(Target)? {
                    Ledger.VerifyLayer(Target, Present).await?;
                }
                // A start or stop left unknown by an earlier process is settled
                // once no emulator can still hold the disk: the guest is off.
                if Driver.Idle(Target) {
                    for Receipt in Ledger.UnknownPower(&Target.Identity.InstanceId).await? {
                        let Outcome = match Receipt.Intent.Operation.Action {
                            SandboxAction::Start => "Failed",
                            _ => "Succeeded",
                        };
                        Ledger
                            .Finish(&SandboxReceipt {
                                Intent: Receipt.Intent,
                                Outcome: Outcome.into(),
                            })
                            .await?;
                    }
                }
            }
        }
        Ok(Self {
            Ledger,
            Id,
            Entries: Map,
            Backend,
            #[cfg(target_os = "linux")]
            Relays: None,
        })
    }

    /// Guest device channels are relayed to a Host on another machine. The
    /// manager then owns the sockets under `Root`.
    #[cfg(target_os = "linux")]
    pub fn WithRelay(mut self, Root: PathBuf) -> Result<Self> {
        self.Relays = Some(crate::Relay::Relays::New(Root)?);
        Ok(self)
    }

    /// Only the approved start that is in effect may carry guest channels:
    /// before dispatch while its approval is valid, afterwards while it is
    /// the latest power change and the guest runs.
    #[cfg(target_os = "linux")]
    pub(super) async fn Attach(
        &self,
        Request: &SandboxRelayRequest,
    ) -> Result<Arc<crate::Relay::Ports>> {
        let End = Deadline(Request.ExpiresAtUnixMs)?;
        if Request.ManagerId != self.Id {
            return Err(Absent());
        }
        let Relays = self
            .Relays
            .as_ref()
            .ok_or_else(|| Fault::New("Sandbox.Unsupported", "Relay disabled"))?;
        let Intent = &Request.Intent;
        let Op = &Intent.Operation;
        let Target = self.Entries.get(&Intent.InstanceId).ok_or_else(Absent)?;
        if Target.SandboxId != Op.SandboxId
            || Target.Identity.PrincipalId == Op.PrincipalId
            || Op.Action != SandboxAction::Start
            || Op.State != SandboxOperationState::Approved
            || Intent.Retirement.is_some()
        {
            return Err(Absent());
        }
        if Op.ExpectedGeneration != Target.Identity.Generation {
            return Err(Fault::New(
                "Sandbox.StaleGeneration",
                "Stale sandbox generation",
            ));
        }
        if Op.ParametersDigest
            != ArmillaryServerPorts::Sandboxes::ActionDigest(Target, &Op.Action, None)?
        {
            return Err(Conflict());
        }
        tokio::time::timeout_at(End, async {
            match self.Ledger.Find(&Op.Id).await? {
                None if Intent.ApprovalExpiresAtUnixMs > Now()? => {}
                None => return Err(Fault::New("Sandbox.ApprovalExpired", "Approval expired")),
                Some(Recorded) => {
                    let Current = self.Ledger.LatestPower(&Intent.InstanceId).await?;
                    let Live = Recorded.Outcome == "Unknown"
                        || self
                            .Backend
                            .as_ref()
                            .is_some_and(|Driver| Driver.Running(Target));
                    if &Recorded.Intent != Intent
                        || Recorded.Outcome == "Failed"
                        || Current.as_deref() != Some(Op.Id.as_str())
                        || !Live
                    {
                        return Err(Absent());
                    }
                }
            }
            Relays.Ensure(Target, Intent)
        })
        .await
        .map_err(|_| Expired())?
    }
    fn Check(&self, Intent: &SandboxIntent, End: Instant) -> Result<()> {
        let Op = &Intent.Operation;
        let Target = self.Entries.get(&Intent.InstanceId).ok_or_else(Absent)?;
        if Target.SandboxId != Op.SandboxId || Target.Identity.PrincipalId == Op.PrincipalId {
            return Err(Absent());
        }
        if Op.ExpectedGeneration != Target.Identity.Generation {
            return Err(Fault::New(
                "Sandbox.StaleGeneration",
                "Stale sandbox generation",
            ));
        }
        if Instant::now() >= End {
            return Err(Expired());
        }
        if Intent.ApprovalExpiresAtUnixMs <= Now()? {
            return Err(Fault::New("Sandbox.ApprovalExpired", "Approval expired"));
        }
        if Op.State != SandboxOperationState::Approved
            || Op.ParametersDigest
                != ArmillaryServerPorts::Sandboxes::ActionDigest(
                    Target,
                    &Op.Action,
                    Intent.Retirement.as_ref(),
                )?
        {
            return Err(Conflict());
        }
        if !self
            .Backend
            .as_ref()
            .is_some_and(|Backend| Backend.Supports(&Op.Action))
        {
            return Err(Fault::New("Sandbox.Unsupported", "Operation disabled"));
        }
        Ok(())
    }

    async fn Dispatch(&self, Intent: SandboxIntent, End: Instant) -> Result<SandboxReceipt> {
        let Replacement = if let Some(Next) = Intent
            .Retirement
            .as_ref()
            .and_then(|Plan| Plan.Replacement.as_ref())
        {
            let mut Entry = self
                .Entries
                .get(&Intent.InstanceId)
                .ok_or_else(Absent)?
                .clone();
            if self.Entries.values().any(|Other| {
                Other.Identity.DeviceId == Next.DeviceId
                    || Other.Identity.KeyId == Next.KeyId
                    || Other.Identity.FolderId == Next.FolderId
            }) {
                return Err(Invalid());
            }
            Entry.Identity = Next.clone();
            Some(ParametersDigest(&Entry, &SandboxAction::Create)?)
        } else {
            None
        };
        match self
            .Ledger
            .Claim(&Intent, Replacement, || self.Check(&Intent, End))
            .await?
        {
            Claim::Replay(Recorded) => return Ok(*Recorded),
            Claim::New => {}
        }
        let Backend = self.Backend.as_ref().ok_or_else(Unavailable)?;
        let Target = self.Entries.get(&Intent.InstanceId).ok_or_else(Absent)?;
        let Remaining = Intent
            .ApprovalExpiresAtUnixMs
            .saturating_sub(Now()?)
            .min(LimitSandboxManagerRequestMilliseconds);
        let Until = End.min(Instant::now() + Duration::from_millis(Remaining));
        #[cfg(target_os = "linux")]
        if let Some(Relays) = &self.Relays
            && Intent.Operation.Action == SandboxAction::Start
            && Relays.Ensure(Target, &Intent).is_err()
        {
            let Receipt = SandboxReceipt {
                Intent,
                Outcome: "Failed".into(),
            };
            self.Ledger.Finish(&Receipt).await?;
            return Ok(Receipt);
        }
        let Result = if Instant::now() >= Until {
            Outcome::Failed
        } else {
            match tokio::time::timeout_at(Until, Backend.Apply(Target, &Intent, Until)).await {
                Ok(Outcome) => Outcome,
                Err(_) => Outcome::Unknown,
            }
        };
        let Receipt = SandboxReceipt {
            Intent,
            Outcome: match Result {
                Outcome::Succeeded => "Succeeded",
                Outcome::Failed => "Failed",
                Outcome::Unknown => "Unknown",
            }
            .into(),
        };
        if Receipt.Outcome != "Unknown" {
            self.Ledger.Finish(&Receipt).await?;
        }
        #[cfg(target_os = "linux")]
        if let Some(Relays) = &self.Relays
            && Receipt.Outcome == "Succeeded"
            && Receipt.Intent.Operation.Action != SandboxAction::Start
            && Receipt.Intent.Operation.Action != SandboxAction::Create
        {
            Relays.Close(&Receipt.Intent.InstanceId);
        }
        Ok(Receipt)
    }

    pub(super) async fn Answer(&self, Request: SandboxManagerRequest) -> Result<Reply> {
        let End = Deadline(Request.ExpiresAtUnixMs)?;
        if Request.ManagerId != self.Id {
            return Err(Absent());
        }
        tokio::time::timeout_at(End, async {
            let Receipt = match Request.Command {
                Command::List(_) => {
                    return Ok(Reply::Listed(SandboxListed {
                        Kind: "Listed".into(),
                        Items: self
                            .Entries
                            .values()
                            .map(|Entry| Entry.Identity.clone())
                            .collect(),
                    }));
                }
                Command::Inspect(Request) => {
                    let Entry = self.Entries.get(&Request.InstanceId).ok_or_else(Absent)?;
                    return Ok(Reply::Inspected(SandboxInspected {
                        Kind: "Inspected".into(),
                        Identity: Entry.Identity.clone(),
                        SandboxId: Entry.SandboxId.clone(),
                        ReadyForProbe: self
                            .Backend
                            .as_ref()
                            .is_some_and(|Driver| Driver.Running(Entry))
                            && !self.Ledger.Busy(Entry).await?,
                    }));
                }
                Command::GetReceipt(Request) => self.Ledger.Receipt(&Request.OperationId).await?,
                Command::Dispatch(Request) => self.Dispatch(Request.Intent, End).await?,
            };
            Ok(Reply::Recorded(SandboxRecorded {
                Kind: "Recorded".into(),
                Receipt,
            }))
        })
        .await
        .map_err(|_| Expired())?
    }
}
