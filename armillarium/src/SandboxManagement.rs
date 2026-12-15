//! Sandbox management assembled from the Host configuration: the managers,
//! the operator's confirmations and the guest channels they relay.
use crate::{DeviceEndpoint::Endpoint, SandboxGuest, Service};
use ArmillaryProtocol::{
    DevicePairingIssue, DevicePairingPurpose, LimitSandboxManagerRequestMilliseconds,
    LimitSandboxRelayHandshakeSeconds, SandboxAssignment, SandboxInspected, SandboxIntent,
    SandboxManagedEntry, SandboxManagement, SandboxRelayPort, ValidateDocument,
};
use ArmillarySandboxManager::{Client, Credentials, RelayClient};
use ArmillaryServerCore::{HostExtensions, SandboxRecovery};
use ArmillaryServerPorts::{
    Result,
    Sandboxes::{Boot, Confirmation, Enrollment, Inventory, Management, Policy, Unconfirmed},
};
use std::{
    collections::BTreeMap,
    net::{SocketAddr, ToSocketAddrs},
    sync::{Arc, RwLock},
    time::Duration,
};
use tokio::time::{Instant, sleep};

/// The operator's confirmation is the configuration itself. The pairing a
/// guest enrolled with comes from this Host's own records.
pub struct ConfiguredPolicy {
    Items: BTreeMap<String, SandboxManagedEntry>,
    Pairings: RwLock<BTreeMap<String, String>>,
    /// The configuration stands until the Host stops. An operation compares
    /// the confirmation it began with against the current one, so this
    /// deadline stays fixed for the Host's lifetime.
    Deadline: Instant,
}

impl ConfiguredPolicy {
    fn Pair(&self, Sandbox: &str, Pairing: String) {
        if let Ok(mut Pairings) = self.Pairings.write() {
            Pairings.insert(Sandbox.to_owned(), Pairing);
        }
    }
    fn Paired(&self, Sandbox: &str) -> bool {
        self.Pairings
            .read()
            .is_ok_and(|Pairings| Pairings.contains_key(Sandbox))
    }
}

impl Policy for ConfiguredPolicy {
    fn Management(&self, Id: &str) -> Option<Management> {
        self.Items.get(Id).map(|Entry| Management {
            Mode: Entry.Mode.clone(),
            Retirement: None,
            Reclaim: false,
        })
    }
    fn Confirmed(&self, Id: &str) -> Option<Confirmation> {
        let Entry = self.Items.get(Id)?;
        Some(Confirmation {
            PairingId: self.Pairings.read().ok()?.get(Id).cloned(),
            Target: Entry.Assignment.Identity.clone(),
            Operator: Entry.Operator.clone(),
            Deadline: self.Deadline,
            Grants: Entry.Grants.clone(),
        })
    }
}

/// Inspection goes to the manager that runs the instance.
struct Managers(BTreeMap<String, Arc<Client>>);

#[async_trait::async_trait]
impl Inventory for Managers {
    async fn Inspect(&self, ManagerId: &str, InstanceId: &str) -> Result<SandboxInspected> {
        self.0
            .get(ManagerId)
            .ok_or_else(Unconfirmed)?
            .Inspect(ManagerId, InstanceId)
            .await
    }
}

pub struct Remote {
    Relays: BTreeMap<String, Arc<RelayClient>>,
    Policy: Arc<ConfiguredPolicy>,
}

/// What remains once the Host is open: pairings and running guests.
pub struct Activation {
    Remote: Arc<Remote>,
}

fn Invalid(Why: &str) -> ArmillaryServerPorts::Fault {
    ArmillaryServerPorts::Fault::New("Config.SandboxManagement", Why)
}

fn Address(Text: &str) -> Result<SocketAddr> {
    Text.to_socket_addrs()
        .map_err(|_| Invalid("A manager address cannot be resolved"))?
        .next()
        .ok_or_else(|| Invalid("A manager address cannot be resolved"))
}

/// Builds the extensions a Host needs for the configured managers. Without
/// the section the Host keeps only its read-only inventory.
pub fn Assemble(
    Section: Option<&SandboxManagement>,
) -> Result<Option<(HostExtensions, Activation)>> {
    let Some(Section) = Section else {
        return Ok(None);
    };
    ValidateDocument("SandboxManagement", &serde_json::json!(Section))
        .map_err(|Why| Invalid(&Why))?;
    let mut Clients = BTreeMap::new();
    let mut Relays = BTreeMap::new();
    for Manager in &Section.Managers {
        let Credentials = Credentials {
            Authority: Manager.Credentials.Authority.clone().into(),
            Certificate: Manager.Credentials.Certificate.clone().into(),
            PrivateKey: Manager.Credentials.PrivateKey.clone().into(),
            PeerSha256: Manager.Credentials.PeerSha256.clone(),
        };
        let At = Address(&Manager.Address)?;
        let Control = Client::New(
            At,
            Manager.ServerName.clone(),
            Manager.Id.clone(),
            Credentials.clone(),
            Duration::from_millis(LimitSandboxManagerRequestMilliseconds),
        )?;
        let Relay = RelayClient::New(
            At,
            Manager.ServerName.clone(),
            Manager.Id.clone(),
            Credentials,
        )?;
        if Clients
            .insert(Manager.Id.clone(), Arc::new(Control))
            .is_some()
        {
            return Err(Invalid("A manager is listed twice"));
        }
        Relays.insert(Manager.Id.clone(), Arc::new(Relay));
    }
    let mut Items = BTreeMap::new();
    let mut Recovery = Vec::new();
    for Entry in &Section.Items {
        let Control = Clients
            .get(&Entry.Assignment.Identity.ManagerId)
            .ok_or_else(|| Invalid("An item names an unknown manager"))?;
        if Items
            .insert(Entry.Assignment.SandboxId.clone(), Entry.clone())
            .is_some()
        {
            return Err(Invalid("A sandbox is listed twice"));
        }
        Recovery.push(SandboxRecovery {
            Assignment: Entry.Assignment.clone(),
            Control: Control.clone(),
        });
    }
    let Policy = Arc::new(ConfiguredPolicy {
        Items,
        Pairings: Default::default(),
        Deadline: Instant::now() + Duration::from_secs(100 * 365 * 86400),
    });
    Ok(Some((
        HostExtensions {
            SandboxEnrollment: Some(Enrollment {
                Policy: Policy.clone(),
                Manager: Arc::new(Managers(Clients)),
            }),
            SandboxRecovery: Recovery,
            ..HostExtensions::New(ArmillaryServerOrchestration::Executors())
        },
        Activation {
            Remote: Arc::new(Remote { Relays, Policy }),
        },
    )))
}

impl Activation {
    /// Reads the pairings the guests enrolled with and attaches again to
    /// every guest that was started before this Host did.
    pub async fn Run(self, Service: &Arc<Service>) -> Result<()> {
        let Remote = self.Remote;
        for (Id, Entry) in &Remote.Policy.Items {
            let Guest = &Entry.Assignment.Identity;
            if let Some(Pairing) = Service
                .Host
                .Store
                .DevicePairingOrigin(&Guest.DeviceId, &Guest.KeyId, &Service.Host.HostId)
                .await?
            {
                Remote.Policy.Pair(Id, Pairing);
            }
        }
        Service.AttachRemotePorts(Remote.clone())?;
        for Entry in Remote.Policy.Items.values() {
            if let Some(Intent) = Service
                .Host
                .Store
                .ActiveSandboxStart(&Entry.Assignment)
                .await?
            {
                Remote.Supervise(Service, &Entry.Assignment, &Intent, None)?;
            }
        }
        Ok(())
    }
}

impl Remote {
    /// The manager listens on all three ports before the start is
    /// dispatched. A first start also delivers the guest its pairing.
    pub(crate) async fn Listen(
        &self,
        Service: &Arc<Service>,
        Entry: &SandboxAssignment,
        Intent: &SandboxIntent,
    ) -> Result<()> {
        let Relay = self
            .Relays
            .get(&Entry.Identity.ManagerId)
            .ok_or_else(Unconfirmed)?;
        let Pairing = self.Pairing(Service, Entry).await?;
        let Requests = Relay.Attach(Intent, SandboxRelayPort::Requests).await?;
        let Calls = Relay.Attach(Intent, SandboxRelayPort::Calls).await?;
        if let Some(Pairing) = Pairing {
            let Stream = Relay.Attach(Intent, SandboxRelayPort::Pair).await?;
            let End = SandboxGuest::Deadline(Intent)?;
            let Boot = Boot::Approved(Entry, Intent)?;
            let (Pairing, Delivered) = Pairing;
            let Host = Service.clone();
            let Policy = self.Policy.clone();
            let Sandbox = Entry.SandboxId.clone();
            tokio::spawn(async move {
                let Sent = tokio::time::timeout_at(
                    End,
                    SandboxGuest::Deliver(Stream, &Host, Pairing, End, &Boot),
                )
                .await;
                if matches!(Sent, Ok(Ok(()))) {
                    if let Ok(Id) = Delivered.await {
                        Policy.Pair(&Sandbox, Id);
                    }
                } else {
                    eprintln!("Sandbox.PairingNotDelivered");
                }
            });
        }
        self.Supervise(Service, Entry, Intent, Some((Requests, Calls)))
    }

    /// A pairing for a guest that has none yet, issued by the configured key.
    async fn Pairing(
        &self,
        Service: &Arc<Service>,
        Entry: &SandboxAssignment,
    ) -> Result<
        Option<(
            SandboxGuest::Pairing,
            tokio::sync::oneshot::Receiver<String>,
        )>,
    > {
        if self.Policy.Paired(&Entry.SandboxId) {
            return Ok(None);
        }
        let Some(Key) = self
            .Policy
            .Items
            .get(&Entry.SandboxId)
            .and_then(|Item| Item.PairingKeyId.clone())
        else {
            return Ok(None);
        };
        let (Issuer, _) = Service.Host.KeyCaller(&Key).await?;
        let (Delivered, Receiver) = tokio::sync::oneshot::channel();
        Ok(Some((
            SandboxGuest::Pairing {
                Issuer,
                Target: DevicePairingIssue {
                    Purpose: DevicePairingPurpose::New,
                    Rejoin: None,
                },
                Delivered,
            },
            Receiver,
        )))
    }

    /// Serves both device ports for as long as the start is in effect: after
    /// each disconnection the port is attached again, until the manager
    /// refuses the start or the Host stops.
    fn Supervise(
        &self,
        Service: &Arc<Service>,
        Entry: &SandboxAssignment,
        Intent: &SandboxIntent,
        First: Option<(
            ArmillarySandboxManager::Channel,
            ArmillarySandboxManager::Channel,
        )>,
    ) -> Result<()> {
        let Relay = self
            .Relays
            .get(&Entry.Identity.ManagerId)
            .ok_or_else(Unconfirmed)?
            .clone();
        let Config = Service
            .Config
            .DeviceEndpoint
            .as_ref()
            .ok_or_else(Unconfirmed)?;
        let Boot = Boot::Approved(Entry, Intent)?;
        let Endpoint = Arc::new(Endpoint::New(Service, Config)?.ForGuest(Boot));
        let (Requests, Calls) = match First {
            Some((Requests, Calls)) => (Some(Requests), Some(Calls)),
            None => (None, None),
        };
        for (Port, Stream) in [
            (SandboxRelayPort::Requests, Requests),
            (SandboxRelayPort::Calls, Calls),
        ] {
            tokio::spawn(Serve(
                Service.clone(),
                Relay.clone(),
                Endpoint.clone(),
                Intent.clone(),
                Port,
                Stream,
            ));
        }
        Ok(())
    }
}

/// Faults that end a start for good: the manager no longer recognizes it.
fn Final(Code: &str) -> bool {
    matches!(
        Code,
        "Sandbox.NotFound"
            | "Sandbox.StaleGeneration"
            | "Sandbox.ApprovalExpired"
            | "Sandbox.OperationConflict"
            | "Sandbox.Unsupported"
            | "Sandbox.Invalid"
    )
}

async fn Serve(
    Service: Arc<Service>,
    Relay: Arc<RelayClient>,
    Endpoint: Arc<Endpoint>,
    Intent: SandboxIntent,
    Port: SandboxRelayPort,
    mut Stream: Option<ArmillarySandboxManager::Channel>,
) {
    let Handshake = Duration::from_secs(LimitSandboxRelayHandshakeSeconds);
    loop {
        let Channel = match Stream.take() {
            Some(Channel) => Channel,
            None => {
                let Attached = tokio::select! {
                    _ = Service.Shutdown.cancelled() => return,
                    Attached = Relay.Attach(&Intent, Port.clone()) => Attached,
                };
                match Attached {
                    Ok(Channel) => Channel,
                    Err(Error) if Final(&Error.Code) => return,
                    Err(_) => {
                        tokio::select! {
                            _ = Service.Shutdown.cancelled() => return,
                            _ = sleep(Duration::from_secs(5)) => continue,
                        }
                    }
                }
            }
        };
        tokio::select! {
            _ = Service.Shutdown.cancelled() => return,
            _ = Endpoint.Serve(Channel, Handshake) => {}
        }
        tokio::select! {
            _ = Service.Shutdown.cancelled() => return,
            _ = sleep(Duration::from_secs(1)) => {}
        }
    }
}
