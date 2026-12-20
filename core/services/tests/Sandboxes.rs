use ArmillaryProtocol::*;
use ArmillaryServerCore::{Caller, Host, HostConfig};
use ArmillaryStore::Store;
use serde_json::{Value, json};

fn Operator(Id: &str, Allowed: Vec<Scope>) -> Caller {
    let All = ResourceGrant::All(ResourceGrantAll { Kind: "All".into() });
    Caller::Principal {
        Id: Id.into(),
        KeyId: None,
        Access: Box::new(PrincipalAccess {
            Rate: None,
            Scopes: Allowed,
            Grants: ResourceGrants {
                Phones: None,
                Models: All.clone(),
                Recipes: All.clone(),
                Workspaces: All,
            },
        }),
    }
}

fn Pin(Device: &str) -> Value {
    json!({"Id":"vm","Name":"Sandbox","PrincipalId":"Guest","DeviceId":Device,"FolderId":"folder-work",
        "Grants":[{"PrincipalId":"Observer","Abilities":["Observe"]}]})
}

fn Config(Root: &std::path::Path, Items: Value) -> Value {
    json!({"DataDir":Root.join("data"),"Workspaces":{"work":Root},"ReadDescription":"Read text",
        "SandboxInventory":{"Items":Items}})
}

#[test]
fn RejectsUnrecognizedOrPrivilegedObservationSettings() {
    let Dir = tempfile::tempdir().unwrap();
    let mut Unknown = Pin("device");
    Unknown["Extra"] = json!(true);
    assert!(serde_json::from_value::<HostConfig>(Config(Dir.path(), json!([Unknown]))).is_err());
    let mut Privileged = Pin("device");
    Privileged["Grants"][0]["Abilities"] = json!(["Manage"]);
    let Settings: HostConfig =
        serde_json::from_value(Config(Dir.path(), json!([Privileged]))).unwrap();
    assert!(Settings.Validate().is_err());
    let Duplicate: HostConfig =
        serde_json::from_value(Config(Dir.path(), json!([Pin("device"), Pin("device")]))).unwrap();
    assert!(Duplicate.Validate().is_err());
}

#[tokio::test]
async fn ScopeAndExplicitObserverAreBothRequired() {
    let Dir = tempfile::tempdir().unwrap();
    let Settings = serde_json::from_value(Config(Dir.path(), json!([Pin("device")]))).unwrap();
    let Host = Host::Open(
        Settings,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    let Observer = Operator(
        "Observer",
        vec![Scope::SandboxesUse, Scope::SandboxesManage],
    );
    assert_eq!(
        Host.Sandboxes(&Observer).await.unwrap_err().Code,
        "Auth.ScopeMissing"
    );
}

#[tokio::test]
async fn ObservationDoesNotCrossIntoTheDeviceListOrRevealGuestPaths() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(&Dir.path().join("data")).await.unwrap();
    let Join: DeviceJoin =
        serde_json::from_value(json!({"Name":"Prism","Platform":"Linux"})).unwrap();
    let Guest = Store.JoinDevice("Guest", &Join, None, 90).await.unwrap();
    let Physical = Store.JoinDevice("Observer", &Join, None, 90).await.unwrap();
    Store
        .OpenFolder(
            "folder-work",
            &Guest,
            "/private/work",
            ArmillaryProtocol::FolderMode::ReadWrite,
        )
        .await
        .unwrap();
    drop(Store);
    let Settings = serde_json::from_value(Config(Dir.path(), json!([Pin(&Guest)]))).unwrap();
    let Host = Host::Open(
        Settings,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    let Observer = Operator("Observer", vec![Scope::PrincipalsRead]);
    for Id in ["Guest", "Other"] {
        assert!(
            Host.Sandboxes(&Operator(Id, vec![Scope::PrincipalsRead]))
                .await
                .unwrap()
                .Items
                .is_empty()
        );
    }
    assert_eq!(
        Host.Sandboxes(&Observer).await.unwrap().Items[0].Connection,
        SandboxConnection::Offline
    );
    Host.Store.SetOnline(&Guest, true);
    assert_eq!(
        json!(Host.Sandboxes(&Observer).await.unwrap()),
        json!({"Items":[{"Id":"vm","Name":"Sandbox","PrincipalId":"Guest","Connection":"Online"}]})
    );
    let Devices = Host.Workspace.Devices(&Observer).await.unwrap();
    assert_eq!(Devices.Items.len(), 1);
    assert_eq!(Devices.Items[0].Id, Physical);
    Host.Store.RevokeDevice(&Guest).await.unwrap();
    assert_eq!(
        Host.Sandboxes(&Observer).await.unwrap().Items[0].Connection,
        SandboxConnection::Inactive
    );
    Host.Store
        .UnmountFolder(&Guest, "folder-work")
        .await
        .unwrap();
    assert!(Host.Sandboxes(&Observer).await.unwrap().Items.is_empty());
}

use ArmillaryServerPorts::Sandboxes::{
    Confirmation, Enrollment, Granted, Identity, Inventory, Policy,
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use tokio::time::{Duration, Instant};

struct Manager {
    Ready: std::sync::atomic::AtomicBool,
    Observed: Mutex<Identity>,
    Inspections: AtomicUsize,
}

struct LocalPolicy(Mutex<Confirmation>);

impl Policy for LocalPolicy {
    fn Confirmed(&self, Id: &str) -> Option<Confirmation> {
        (Id == "vm").then(|| self.0.lock().unwrap().clone())
    }
}

#[async_trait::async_trait]
impl Inventory for Manager {
    async fn Inspect(
        &self,
        ManagerId: &str,
        InstanceId: &str,
    ) -> ArmillaryServerCore::Result<SandboxInspected> {
        assert_eq!((ManagerId, InstanceId), ("manager", "vm-instance"));
        self.Inspections.fetch_add(1, Ordering::SeqCst);
        Ok(SandboxInspected {
            Kind: "Inspected".into(),
            SandboxId: "vm".into(),
            ReadyForProbe: self.Ready.load(Ordering::SeqCst),
            Identity: self.Observed.lock().unwrap().clone(),
        })
    }
}

fn Grant(Id: &str, Ability: SandboxAbility) -> SandboxGrant {
    SandboxGrant {
        PrincipalId: Id.into(),
        Abilities: vec![Ability],
    }
}

#[test]
fn ManagingAndUsingRequireDifferentPermissionsOnTheSameSandbox() {
    let Both = Operator("Admin", vec![Scope::SandboxesManage, Scope::SandboxesUse]);
    let Grants = [
        Grant("Admin", SandboxAbility::Manage),
        Grant("Worker", SandboxAbility::Use),
    ];
    assert!(Granted(&Both, &Grants, SandboxAbility::Manage));
    assert!(!Granted(&Both, &Grants, SandboxAbility::Use));
    let Worker = Operator("Worker", vec![Scope::SandboxesUse]);
    assert!(Granted(&Worker, &Grants, SandboxAbility::Use));
    assert!(!Granted(&Worker, &Grants, SandboxAbility::Manage));
    assert!(!Granted(
        &Operator("Admin", vec![Scope::SandboxesUse]),
        &Grants,
        SandboxAbility::Manage
    ));
}

#[tokio::test]
async fn EnrollmentRequiresCurrentIndependentConfirmationsAndAnActiveGuestKey() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(&Dir.path().join("data")).await.unwrap();
    let Guest = Operator("Guest", vec![Scope::DevicesConnect]);
    let Access = Guest.Access().unwrap();
    Store
        .CreatePrincipal(
            &serde_json::from_value(json!({"Id":"Guest","Name":"Guest","Access":Access})).unwrap(),
            None,
        )
        .await
        .unwrap();
    let Join = serde_json::from_value(json!({"Name":"Sandbox","Platform":"Linux"})).unwrap();
    let KeyId = "aaaaaaaaaaaa";
    let DeviceId = Store
        .JoinDevice(
            "Guest",
            &Join,
            Some(ArmillaryStore::DeviceCredential {
                KeyId,
                Verifier: "fixture",
                Access,
            }),
            90,
        )
        .await
        .unwrap();
    Store
        .OpenFolder(
            "folder-work",
            &DeviceId,
            "/work",
            ArmillaryProtocol::FolderMode::ReadWrite,
        )
        .await
        .unwrap();
    Store.Close().await;
    let Target = Identity {
        ManagerId: "manager".into(),
        InstanceId: "vm-instance".into(),
        Generation: 1,
        PrincipalId: "Guest".into(),
        DeviceId: DeviceId.clone(),
        KeyId: KeyId.into(),
        FolderId: "folder-work".into(),
        TemplateDigest: "a".repeat(64),
    };
    let Confirmation = Confirmation {
        PairingId: None,
        Target: Target.clone(),
        Operator: "Admin".into(),
        Deadline: Instant::now() + Duration::from_secs(120),
        Grants: vec![Grant("Admin", SandboxAbility::Manage)],
    };
    let Policy = Arc::new(LocalPolicy(Mutex::new(Confirmation)));
    let Manager = Arc::new(Manager {
        Ready: false.into(),
        Observed: Mutex::new(Target.clone()),
        Inspections: AtomicUsize::new(0),
    });
    let Settings = serde_json::from_value(Config(Dir.path(), json!([]))).unwrap();
    let Host = Host::Open(
        Settings,
        ArmillaryServerCore::HostExtensions {
            SandboxEnrollment: Some(Enrollment {
                Policy: Policy.clone(),
                Manager: Manager.clone(),
            }),
            ..ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors())
        },
    )
    .await
    .unwrap();
    let Admin = Operator("Admin", vec![Scope::SandboxesManage]);
    let Other = Operator("Other", vec![Scope::SandboxesManage]);
    for Caller in [&Guest, &Other] {
        assert!(Host.CheckSandboxEnrollment(Caller, "vm").await.is_err());
    }
    assert_eq!(Manager.Inspections.load(Ordering::SeqCst), 0);
    Host.CheckSandboxEnrollment(&Admin, "vm").await.unwrap();
    Manager.Observed.lock().unwrap().Generation = 2;
    assert_eq!(
        Host.CheckSandboxEnrollment(&Admin, "vm")
            .await
            .unwrap_err()
            .Code,
        "Sandbox.StaleGeneration"
    );
    *Manager.Observed.lock().unwrap() = Identity {
        InstanceId: "another".into(),
        ..Target.clone()
    };
    assert_eq!(
        Host.CheckSandboxEnrollment(&Admin, "vm")
            .await
            .unwrap_err()
            .Code,
        "Sandbox.NotFound"
    );
    *Manager.Observed.lock().unwrap() = Target;
    Host.Store.RevokeDevice(&DeviceId).await.unwrap();
    assert_eq!(
        Host.CheckSandboxEnrollment(&Admin, "vm")
            .await
            .unwrap_err()
            .Code,
        "Sandbox.NotFound"
    );
    Policy.0.lock().unwrap().Deadline = Instant::now();
    assert_eq!(
        Host.CheckSandboxEnrollment(&Admin, "vm")
            .await
            .unwrap_err()
            .Code,
        "Sandbox.ApprovalExpired"
    );
    assert_eq!(Manager.Inspections.load(Ordering::SeqCst), 4);
}

use ArmillaryServerCore::{DeviceChannel, DeviceStream};

struct Lab {
    Host: Arc<Host>,
    Worker: Caller,
    Node: Caller,
    Device: String,
    Policy: Arc<LocalPolicy>,
    Manager: Arc<Manager>,
    _Root: tempfile::TempDir,
}

async fn User(Host: &Host, Id: &str, Allowed: Vec<Scope>) -> Caller {
    let Access = Operator(Id, Allowed).Access().unwrap().clone();
    Host.Identity
        .CreatePrincipal(
            &Caller::LocalOwner,
            PrincipalCreate {
                Id: Id.into(),
                Name: Id.into(),
                Access: Access.clone(),
            },
        )
        .await
        .unwrap();
    let Issued = Host
        .Identity
        .CreateKey(
            &Caller::LocalOwner,
            Id,
            KeyCreate {
                Name: "test".into(),
                Access,
                ExpiresAt: None,
            },
        )
        .await
        .unwrap();
    Host.Identity.Authenticate(&Issued.Secret).await.unwrap().0
}

impl Lab {
    async fn New() -> Self {
        let Root = tempfile::tempdir().unwrap();
        let mut Target = Identity {
            ManagerId: "manager".into(),
            InstanceId: "vm-instance".into(),
            Generation: 1,
            PrincipalId: "Guest".into(),
            DeviceId: String::new(),
            FolderId: String::new(),
            KeyId: String::new(),
            TemplateDigest: "a".repeat(64),
        };
        let Manager = Arc::new(Manager {
            Observed: Mutex::new(Target.clone()),
            Inspections: AtomicUsize::new(0),
            Ready: true.into(),
        });
        let Policy = Arc::new(LocalPolicy(Mutex::new(Confirmation {
            Target: Target.clone(),
            Operator: "Admin".into(),
            PairingId: None,
            Deadline: Instant::now() + Duration::from_secs(120),
            Grants: vec![Grant("Worker", SandboxAbility::Use)],
        })));
        let Settings = serde_json::from_value(Config(Root.path(), json!([]))).unwrap();
        let Host =
            Host::Open(
                Settings,
                ArmillaryServerCore::HostExtensions {
                    SandboxEnrollment: Some(Enrollment {
                        Policy: Policy.clone(),
                        Manager: Manager.clone(),
                    }),
                    ..ArmillaryServerCore::HostExtensions::New(
                        ArmillaryServerOrchestration::Executors(),
                    )
                },
            )
            .await
            .unwrap();
        let Worker = User(&Host, "Worker", vec![Scope::SandboxesUse]).await;
        let Issuer = User(
            &Host,
            "Guest",
            vec![Scope::DevicesJoin, Scope::DevicesConnect],
        )
        .await;
        let Pairing = Host
            .Workspace
            .IssueDevicePairing(
                &Issuer,
                DevicePairingIssue {
                    Purpose: DevicePairingPurpose::New,
                    Rejoin: None,
                },
                60,
            )
            .await
            .unwrap();
        let Join = serde_json::from_value(json!({"Name":"Sandbox","Platform":"Linux"})).unwrap();
        let Joined = Host
            .Workspace
            .RedeemDevicePairing(&Pairing.Credential, &Join)
            .await
            .unwrap();
        let Device = Joined.Device.Id;
        let Key = Joined.Credential.unwrap();
        let Node = Host
            .Identity
            .AuthenticateDevice(&Key, &Device)
            .await
            .unwrap()
            .0;
        assert_eq!(Node.Access().unwrap().Scopes, [Scope::DevicesConnect]);
        assert!(!Node.HasScope(&Scope::SandboxesManage));
        assert!(
            Host.Identity
                .AuthenticateDevice(&Pairing.Credential, &Device)
                .await
                .is_err()
        );
        assert!(
            Host.Workspace
                .RedeemDevicePairing(&Pairing.Credential, &Join)
                .await
                .is_err()
        );
        Target.DeviceId = Device.clone();
        Target.KeyId = ArmillaryServerPorts::Principals::ParseKey(&Key)
            .unwrap()
            .0
            .into();
        Target.FolderId = Host
            .Workspace
            .OpenFolder(
                &Node,
                &Device,
                &FolderOpen {
                    Path: "/work".into(),
                    Mode: None,
                },
            )
            .await
            .unwrap()
            .Id;
        *Manager.Observed.lock().unwrap() = Target.clone();
        {
            let mut Pin = Policy.0.lock().unwrap();
            Pin.Target = Target;
            Pin.PairingId = Some(Pairing.PairingId);
        }
        Self {
            Host,
            Worker,
            Node,
            Device,
            Policy,
            Manager,
            _Root: Root,
        }
    }

    async fn Stream(&self) -> DeviceStream {
        self.Host
            .Workspace
            .DeviceCallsFrom(&self.Node, &self.Device, None, DeviceChannel::Dedicated)
            .await
            .unwrap()
    }

    async fn Check(&self) -> ArmillaryServerCore::Result<()> {
        self.Host.CheckSandboxUse(&self.Worker, "vm").await
    }

    async fn Reply(&self, Id: &str, Body: Value) {
        self.Host
            .Workspace
            .ReplyDeviceCallFrom(
                &self.Node,
                &self.Device,
                Id,
                serde_json::from_value(Body).unwrap(),
                DeviceChannel::Dedicated,
            )
            .await
            .unwrap();
    }
}

async fn Probe(Stream: &mut DeviceStream) -> DeviceCall {
    let Call = tokio::time::timeout(Duration::from_secs(3), Stream.Next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Call.Kind, DeviceCallKind::Describe);
    assert_eq!(Call.Path.as_deref(), Some("/work"));
    assert!(Call.Call.is_none() && Call.Preview.is_none());
    Call
}

#[tokio::test]
async fn SandboxUseRequiresFreshDedicatedFolderEvidence() {
    let Lab = Lab::New().await;
    let Ordinary = Lab
        .Host
        .Workspace
        .DeviceCalls(&Lab.Node, &Lab.Device, None)
        .await
        .unwrap();
    assert!(Lab.Check().await.is_err());
    drop(Ordinary);
    let mut Stream = Lab.Stream().await;
    let (Result, ()) = tokio::join!(Lab.Check(), async {
        let Call = Probe(&mut Stream).await;
        let Body = json!({"Context":{"Instructions":"ignored"}});
        assert!(
            Lab.Host
                .Workspace
                .ReplyDeviceCall(
                    &Lab.Node,
                    &Lab.Device,
                    &Call.Id,
                    serde_json::from_value(Body.clone()).unwrap()
                )
                .await
                .is_err()
        );
        Lab.Reply(&Call.Id, Body).await;
    });
    Result.unwrap();
    let Folder = Lab.Policy.0.lock().unwrap().Target.FolderId.clone();
    assert!(
        Lab.Host
            .Store
            .FolderContext(&Folder)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        Lab.Host
            .Workspace
            .Devices(&Lab.Worker)
            .await
            .unwrap()
            .Items
            .is_empty()
    );
    drop(Stream);
    Lab.Host
        .Store
        .SetFolderContext(
            &Folder,
            &FolderContext {
                Instructions: Some("cached".into()),
                Skills: None,
            },
        )
        .await
        .unwrap();
    assert!(Lab.Check().await.is_err());
}

#[tokio::test]
async fn SandboxUseRefusesWrongPairingUnavailableManagerAndMixedReplies() {
    let Lab = Lab::New().await;
    let mut Stream = Lab.Stream().await;
    let Original = Lab.Policy.0.lock().unwrap().PairingId.take();
    assert!(Lab.Check().await.is_err());
    Lab.Policy.0.lock().unwrap().PairingId = Some("other".into());
    assert!(Lab.Check().await.is_err());
    Lab.Policy.0.lock().unwrap().PairingId = Original;
    Lab.Manager.Ready.store(false, Ordering::SeqCst);
    assert!(Lab.Check().await.is_err());
    Lab.Manager.Ready.store(true, Ordering::SeqCst);
    let (Result, ()) = tokio::join!(Lab.Check(), async {
        let Call = Probe(&mut Stream).await;
        Lab.Reply(&Call.Id, json!({"Context":{},"Running":true}))
            .await;
    });
    assert!(Result.is_err());
}

#[tokio::test]
async fn SandboxProbeIsCancelledOnStreamChangeAndNeverReplayed() {
    let Lab = Lab::New().await;
    let mut First = Lab.Stream().await;
    let (Result, mut Second) = tokio::join!(Lab.Check(), async {
        Probe(&mut First).await;
        Lab.Stream().await
    });
    assert!(Result.is_err());
    assert!(
        tokio::time::timeout(Duration::from_millis(50), Second.Next())
            .await
            .is_err()
    );
    drop(First);
    drop(Second);
    let mut Live = Lab.Stream().await;
    let Old = {
        let Check = Lab.Check();
        tokio::pin!(Check);
        tokio::select! {
            _ = &mut Check => panic!("probe ended before its reply"),
            Call = Probe(&mut Live) => Call,
        }
    };
    let (Result, ()) = tokio::join!(Lab.Check(), async {
        let Call = Probe(&mut Live).await;
        assert_ne!(Call.Id, Old.Id);
        Lab.Reply(&Call.Id, json!({"Context":{}})).await;
    });
    Result.unwrap();
}

#[tokio::test]
async fn SandboxProbeRechecksGenerationAndUserAfterResponse() {
    let Lab = Lab::New().await;
    let mut Stream = Lab.Stream().await;
    let (Result, ()) = tokio::join!(Lab.Check(), async {
        let Call = Probe(&mut Stream).await;
        Lab.Manager.Observed.lock().unwrap().Generation = 2;
        Lab.Reply(&Call.Id, json!({"Context":{}})).await;
    });
    assert_eq!(Result.unwrap_err().Code, "Sandbox.StaleGeneration");
    Lab.Manager.Observed.lock().unwrap().Generation = 1;
    let (Result, ()) = tokio::join!(Lab.Check(), async {
        let Call = Probe(&mut Stream).await;
        let Caller::Principal {
            KeyId: Some(Key), ..
        } = &Lab.Worker
        else {
            panic!()
        };
        Lab.Host
            .Identity
            .RevokeKey(&Caller::LocalOwner, "Worker", Key)
            .await
            .unwrap();
        Lab.Reply(&Call.Id, json!({"Context":{}})).await;
    });
    assert_eq!(Result.unwrap_err().Code, "Auth.KeyRevoked");
}

#[tokio::test]
async fn SandboxPairingBindsTheBootWithoutPreissuingADeviceKey() {
    use ArmillaryServerPorts::Sandboxes::Boot;
    let Lab = Lab::New().await;
    let Host = &Lab.Host;
    let Issuer = User(
        Host,
        "NewGuest",
        vec![Scope::DevicesJoin, Scope::DevicesConnect],
    )
    .await;
    let Target = ArmillaryServerCore::ReserveGuest(
        "manager".into(),
        "first".into(),
        1,
        "NewGuest".into(),
        "a".repeat(64),
        "/work",
    )
    .unwrap();
    let Entry:SandboxAssignment=serde_json::from_value(json!({"SandboxId":"new","Identity":Target,
        "Template":{"Id":"base","Cpus":1,"MemoryMiB":512,"DiskGiB":1,"NetworkProfile":"Isolated","Digest":Target.TemplateDigest}})).unwrap();
    let Digest =
        ArmillaryServerPorts::Digest(&serde_json::to_vec(&(&Entry, SandboxAction::Start)).unwrap());
    let Make = |Id: &str| {
        let Intent:SandboxIntent = serde_json::from_value(json!({
            "InstanceId":"first","ApprovalId":"approved","ApprovalExpiresAtUnixMs":4102444800000_u64,
            "Operation":{"Id":Id,"SandboxId":"new","ExpectedGeneration":1,"Action":"Start","State":"Approved",
            "ParametersDigest":Digest,"PrincipalId":"Operator"}
        })).unwrap();
        Boot::Approved(&Entry, &Intent).unwrap()
    };
    let Boot = Make("first-boot");
    let Other = Make("second-boot");
    let Issue = DevicePairingIssue {
        Purpose: DevicePairingPurpose::New,
        Rejoin: None,
    };
    let Pair = Host
        .Workspace
        .IssuePairingFor(&Issuer, Issue, 60, Some(&Boot))
        .await
        .unwrap();
    assert!(
        Host.Store
            .DeviceStanding(&Target.DeviceId)
            .await
            .unwrap()
            .is_none()
    );
    assert!(Host.Store.Key("NewGuest", &Target.KeyId).await.is_err());
    let Join: DeviceJoin =
        serde_json::from_value(json!({"Platform":"Linux","Name":"node"})).unwrap();
    for Channel in [None, Some(&Other)] {
        let Error = Host
            .Workspace
            .RedeemPairingFor(&Pair.Credential, &Join, Channel)
            .await
            .unwrap_err();
        assert_eq!(Error.Code, "Device.PairingInvalid");
    }
    let Registered = Host
        .Workspace
        .RedeemPairingFor(&Pair.Credential, &Join, Some(&Boot))
        .await
        .unwrap();
    assert_eq!(Registered.Device.Id, Target.DeviceId);
    let Key = Registered.Credential.unwrap();
    assert_eq!(
        ArmillaryServerPorts::Principals::ParseKey(&Key).unwrap().0,
        Target.KeyId
    );
    let (Node, _) = Host
        .Identity
        .AuthenticateDevice(&Key, &Target.DeviceId)
        .await
        .unwrap();
    let Folder = Host
        .Workspace
        .OpenFolder(
            &Node,
            &Target.DeviceId,
            &FolderOpen {
                Path: "/work".into(),
                Mode: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(Folder.Id, Target.FolderId);
    assert!(
        Host.Store
            .MatchesPairedGuest(&Target, &Host.HostId, &Pair.PairingId)
            .await
            .unwrap()
    );
    assert!(
        Host.Workspace
            .RedeemPairingFor(&Pair.Credential, &Join, Some(&Boot))
            .await
            .is_err()
    );
}

#[derive(Default)]
struct LostReply {
    Sent: Mutex<Vec<SandboxIntent>>,
    Reads: AtomicUsize,
}

#[async_trait::async_trait]
impl Inventory for LostReply {
    async fn Inspect(&self, _: &str, _: &str) -> ArmillaryServerCore::Result<SandboxInspected> {
        panic!("receipt recovery must not guess from the running state")
    }
}

#[async_trait::async_trait]
impl ArmillaryServerPorts::Sandboxes::Control for LostReply {
    async fn List(&self) -> ArmillaryServerCore::Result<Vec<Identity>> {
        panic!("unexpected inventory")
    }
    async fn Dispatch(
        &self,
        Intent: &SandboxIntent,
    ) -> ArmillaryServerCore::Result<SandboxReceipt> {
        self.Sent.lock().unwrap().push(Intent.clone());
        Err(ArmillaryServerCore::Fault::New(
            "Sandbox.Unavailable",
            "transport dropped",
        ))
    }
    async fn Receipt(&self, Id: &str) -> ArmillaryServerCore::Result<SandboxReceipt> {
        let mut Intent = self.Sent.lock().unwrap().last().unwrap().clone();
        assert_eq!(Id, Intent.Operation.Id);
        match self.Reads.fetch_add(1, Ordering::SeqCst) {
            0 => {
                return Err(ArmillaryServerCore::Fault::New(
                    "Sandbox.Unavailable",
                    "offline",
                ));
            }
            1 => Intent.ApprovalId = "wrong-approval".into(),
            _ => (),
        }
        Ok(SandboxReceipt {
            Intent,
            Outcome: "Succeeded".into(),
        })
    }
}

fn Assignment(Lab: &Lab) -> SandboxAssignment {
    let Target = Lab.Policy.0.lock().unwrap().Target.clone();
    serde_json::from_value(json!({"SandboxId":"vm","Identity":Target,"Template":{
        "Id":"base","Digest":Target.TemplateDigest,"Cpus":1,"MemoryMiB":512,"DiskGiB":1,"NetworkProfile":"Isolated"
    }})).unwrap()
}

#[tokio::test]
async fn SandboxRecoversOnlyTheExactReceiptAcrossHostRestart() {
    use ArmillaryServerCore::{HostExtensions, SandboxController};
    let Lab = Lab::New().await;
    let Admin = User(
        &Lab.Host,
        "Admin",
        vec![Scope::SandboxesManage, Scope::ApprovalsWrite],
    )
    .await;
    Lab.Policy
        .0
        .lock()
        .unwrap()
        .Grants
        .push(Grant("Admin", SandboxAbility::Manage));
    let Remote = Arc::new(LostReply::default());
    let Target = Assignment(&Lab);
    let Controller =
        SandboxController::New(Lab.Host.clone(), Target.clone(), Remote.clone()).unwrap();
    assert!(
        Controller
            .Request(&Lab.Worker, SandboxAction::Create)
            .await
            .is_err()
    );
    let Pending = Controller
        .Request(&Admin, SandboxAction::Create)
        .await
        .unwrap();
    let mut Changed = Pending.clone();
    Changed.Action = SandboxAction::Reset;
    assert!(
        Controller
            .Approve(&Admin, Changed, Duration::from_secs(30))
            .await
            .is_err()
    );
    let Intent = Controller
        .Approve(&Admin, Pending, Duration::from_secs(30))
        .await
        .unwrap();
    let mut Forged = Intent.clone();
    Forged.ApprovalId = "incorrect".into();
    assert!(Controller.Dispatch(&Admin, &Forged).await.is_err());
    assert!(Remote.Sent.lock().unwrap().is_empty());
    assert_eq!(
        Controller.Dispatch(&Admin, &Intent).await.unwrap().Outcome,
        "Unknown"
    );
    assert!(
        !Lab.Host
            .Store
            .SandboxCanProbe("vm", &Target.Identity)
            .await
            .unwrap()
    );
    assert!(
        Controller
            .Request(&Admin, SandboxAction::Create)
            .await
            .is_err()
    );
    assert_eq!(
        Controller.Dispatch(&Admin, &Intent).await.unwrap().Outcome,
        "Unknown"
    );
    drop(Controller);
    let Settings = serde_json::from_value(Config(Lab._Root.path(), json!([]))).unwrap();
    let Extensions = HostExtensions {
        SandboxRecovery: vec![ArmillaryServerCore::SandboxRecovery {
            Assignment: Target.clone(),
            Control: Remote.clone(),
        }],
        SandboxEnrollment: Some(Enrollment {
            Policy: Lab.Policy.clone(),
            Manager: Lab.Manager.clone(),
        }),
        ..ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors())
    };
    Lab.Host.Store.Close().await;
    drop(Lab.Host);
    let Host = Host::Open(Settings, Extensions).await.unwrap();
    let Controller = SandboxController::New(Host, Target, Remote.clone()).unwrap();
    assert_eq!(Remote.Reads.load(Ordering::SeqCst), 2);
    let Recovered = Controller.Reconcile().await.unwrap();
    assert_eq!(Recovered[0].Outcome, "Succeeded");
    assert_eq!(Recovered[0].Intent, Intent);
    assert!(Controller.Reconcile().await.unwrap().is_empty());
    assert_eq!(
        Controller.Dispatch(&Admin, &Intent).await.unwrap(),
        Recovered[0]
    );
    assert_eq!(Remote.Reads.load(Ordering::SeqCst), 3);
    assert_eq!(Remote.Sent.lock().unwrap().as_slice(), [Intent]);
    let Start = Controller
        .Request(&Admin, SandboxAction::Start)
        .await
        .unwrap();
    Controller.Cancel(&Admin, &Start.Id).await.unwrap();
    assert!(
        Controller
            .Approve(&Admin, Start, Duration::from_secs(1))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn SandboxApprovalNeedsDecisionAuthorityAndCannotOutliveItsDeadline() {
    use ArmillaryServerCore::SandboxController;
    let Lab = Lab::New().await;
    let Admin = User(&Lab.Host, "Admin", vec![Scope::SandboxesManage]).await;
    Lab.Policy
        .0
        .lock()
        .unwrap()
        .Grants
        .push(Grant("Admin", SandboxAbility::Manage));
    let Remote = Arc::new(LostReply::default());
    let Controller =
        SandboxController::New(Lab.Host.clone(), Assignment(&Lab), Remote.clone()).unwrap();
    let Pending = Controller
        .Request(&Admin, SandboxAction::Create)
        .await
        .unwrap();
    assert!(
        Controller
            .Approve(&Admin, Pending.clone(), Duration::from_secs(1))
            .await
            .is_err()
    );
    Controller.Cancel(&Admin, &Pending.Id).await.unwrap();
    let Owner = Caller::LocalOwner;
    {
        let mut Confirmed = Lab.Policy.0.lock().unwrap();
        Confirmed.Operator = Owner.Owner().into();
        Confirmed
            .Grants
            .push(Grant(Owner.Owner(), SandboxAbility::Manage));
    }
    let Pending = Controller
        .Request(&Owner, SandboxAction::Create)
        .await
        .unwrap();
    assert!(
        Controller
            .Approve(&Owner, Pending.clone(), Duration::from_secs(500))
            .await
            .is_err()
    );
    let Intent = Controller
        .Approve(&Owner, Pending, Duration::from_millis(250))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert_eq!(
        Controller.Dispatch(&Owner, &Intent).await.unwrap_err().Code,
        "Sandbox.ApprovalExpired"
    );
    assert!(Remote.Sent.lock().unwrap().is_empty());
    assert!(
        Controller
            .Request(&Owner, SandboxAction::Create)
            .await
            .is_ok()
    );
}

#[path = "Sandboxes/Sessions.rs"]
mod BoundSessions;
#[path = "../../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;

#[path = "Sandboxes/Lifecycle.rs"]
mod Lifecycle;

#[derive(Default)]
struct WakeCount(AtomicUsize);

#[async_trait::async_trait]
impl ArmillaryServerPorts::Orchestration::BackgroundService for WakeCount {
    async fn Wake(
        &self,
        _: tokio_util::sync::CancellationToken,
    ) -> ArmillaryServerCore::Result<()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn FailedRecoveryDropsPendingServicesAndTheSameHostCanReopen() {
    use ArmillaryServerCore::{HostExtensions, SandboxRecovery};
    let Lab = Lab::New().await;
    let Binding = SandboxRecovery {
        Assignment: Assignment(&Lab),
        Control: Arc::new(LostReply::default()),
    };
    let PreviousId = Lab.Host.HostId.clone();
    let Settings: HostConfig = serde_json::from_value(Config(Lab._Root.path(), json!([]))).unwrap();
    Lab.Host.Stop().await;
    drop(Lab.Host);

    let Extensions = || HostExtensions::New(ArmillaryServerOrchestration::Executors());
    let Wake = Arc::new(WakeCount::default());
    let mut Duplicate = Extensions();
    Duplicate.SandboxRecovery = vec![Binding.clone(), Binding.clone()];
    Duplicate
        .Background
        .Register("Pending", Duration::from_secs(60), Wake.clone())
        .unwrap();
    let Error = Host::Open(Settings.clone(), Duplicate)
        .await
        .err()
        .expect("duplicate assignment");
    assert_eq!(Error.Code, "Sandbox.NotFound");
    assert_eq!(Error.Params["StartupPhase"], "SandboxRecovery");
    assert_eq!(Arc::strong_count(&Wake), 1);
    assert_eq!(Wake.0.load(Ordering::SeqCst), 0);

    let mut Corrected = Extensions();
    Corrected.SandboxRecovery = vec![Binding];
    let Host = Host::Open(Settings, Corrected).await.unwrap();
    assert_eq!(Host.HostId, PreviousId);
    Host.Stop().await;
}
