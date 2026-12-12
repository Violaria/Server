use super::*;
use ArmillaryServerCore::{HostExtensions, ReserveGuest, SandboxRecovery};
use ArmillaryServerPorts::{
    Result,
    Sandboxes::{Confirmation, Control, Enrollment, Inventory, Policy},
};
use std::sync::atomic::{AtomicUsize, Ordering};

struct Manager(Confirmation, AtomicUsize);
impl Policy for Manager {
    fn Confirmed(&self, Id: &str) -> Option<Confirmation> {
        (Id == "vm").then(|| self.0.clone())
    }
}
#[async_trait::async_trait]
impl Inventory for Manager {
    async fn Inspect(&self, _: &str, _: &str) -> Result<SandboxInspected> {
        Ok(SandboxInspected {
            Kind: "Inspected".into(),
            Identity: self.0.Target.clone(),
            SandboxId: "vm".into(),
            ReadyForProbe: false,
        })
    }
}
#[async_trait::async_trait]
impl Control for Manager {
    async fn List(&self) -> Result<Vec<SandboxIdentity>> {
        Ok(vec![self.0.Target.clone()])
    }
    async fn Dispatch(&self, Intent: &SandboxIntent) -> Result<SandboxReceipt> {
        assert_eq!(Intent.Operation.Action, SandboxAction::Create);
        self.1.fetch_add(1, Ordering::SeqCst);
        Ok(SandboxReceipt {
            Intent: Intent.clone(),
            Outcome: "Succeeded".into(),
        })
    }
    async fn Receipt(&self, _: &str) -> Result<SandboxReceipt> {
        panic!("no unresolved operations")
    }
}
#[tokio::test]
async fn SandboxHttpApprovesOnlyTheDisplayedOperation() {
    let Directory = tempfile::tempdir().unwrap();
    let mut Config = Config::Initial().unwrap();
    Config.Bind = "127.0.0.1:0".parse().unwrap();
    Config.Host.DataDir = Directory.path().join("data");
    Config.BrowserKeyFile = Directory.path().join("browser.key");
    let Target = ReserveGuest(
        "test".into(),
        "instance".into(),
        1,
        "guest".into(),
        "d".repeat(64),
        "/work",
    )
    .unwrap();
    let Assignment = SandboxAssignment {
        SandboxId: "vm".into(),
        Identity: Target.clone(),
        Template: SandboxTemplate {
            Id: "base".into(),
            Digest: Target.TemplateDigest.clone(),
            Cpus: 1,
            MemoryMiB: 512,
            DiskGiB: 1,
            NetworkProfile: "Isolated".into(),
        },
    };
    let Remote = Arc::new(Manager(
        Confirmation {
            Target,
            PairingId: None,
            Operator: "owner".into(),
            Deadline: tokio::time::Instant::now() + Duration::from_secs(45),
            Grants: vec![SandboxGrant {
                PrincipalId: "owner".into(),
                Abilities: vec![SandboxAbility::Manage],
            }],
        },
        AtomicUsize::new(0),
    ));
    let Service = Service::NewWithExtensions(
        Config,
        HostExtensions {
            SandboxRecovery: vec![SandboxRecovery {
                Assignment,
                Control: Remote.clone(),
            }],
            SandboxEnrollment: Some(Enrollment {
                Policy: Remote.clone(),
                Manager: Remote.clone(),
            }),
            ..HostExtensions::New(ArmillaryServerOrchestration::Executors())
        },
    )
    .await
    .unwrap();
    let Key = OwnerKey(&Service).await;
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Url = format!(
        "http://{}/Api/V3/SandboxControls",
        Listener.local_addr().unwrap()
    );
    let Router = Service.Router().unwrap();
    let Server = tokio::spawn(async move { axum::serve(Listener, Router).await.unwrap() });
    let Client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let Send = |Name: &str, Body: &Value| {
        Client
            .post(format!("{Url}/vm/{Name}"))
            .header("Armillary-Protocol", "3.0")
            .bearer_auth(&Key)
            .json(Body)
            .send()
    };
    let List: SandboxControls = Client
        .get(&Url)
        .header("Armillary-Protocol", "3.0")
        .bearer_auth(&Key)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(List.Items[0].Actions, [SandboxAction::Create]);
    assert!(
        !Send("Requests", &json!({"Generation":2,"Action":"Create"}))
            .await
            .unwrap()
            .status()
            .is_success()
    );
    let Op: Value = Send("Requests", &json!({"Generation":1,"Action":"Create"}))
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let mut Changed = Op.clone();
    Changed["Action"] = json!("Destroy");
    assert!(
        !Send("Approve", &Changed)
            .await
            .unwrap()
            .status()
            .is_success()
    );
    assert_eq!(Remote.1.load(Ordering::SeqCst), 0);
    let ControlView: SandboxControl = Send("Approve", &Op)
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ControlView.State, SandboxState::Stopped);
    assert!(!Send("Approve", &Op).await.unwrap().status().is_success());
    assert_eq!(Remote.1.load(Ordering::SeqCst), 1);
    let Start: Value = Send("Requests", &json!({"Generation":1,"Action":"Start"}))
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!Send("Approve", &Start).await.unwrap().status().is_success());
    let mut Approved = Start;
    Approved["State"] = json!("Approved");
    Send("Cancel", &Approved)
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(Remote.1.load(Ordering::SeqCst), 1);
    Server.abort();
    Service.Stop().await;
}
