use super::*;
use ArmillaryServerCore::{HostExtensions, SandboxController};
use ArmillaryServerPorts::Sandboxes::Management;

struct Retention {
    Approval: Confirmation,
    Plan: Mutex<Option<Management>>,
}
impl Policy for Retention {
    fn Confirmed(&self, Id: &str) -> Option<Confirmation> {
        (Id == "vm").then(|| self.Approval.clone())
    }
    fn Management(&self, Id: &str) -> Option<Management> {
        assert_eq!(Id, "vm");
        self.Plan.lock().unwrap().clone()
    }
}

#[tokio::test]
async fn SandboxRestartAcrossExpiryRetainsUntilApprovedAndNeverRepeatsDestroy() {
    let Lab = Lab::New().await;
    let (User, Request, mut Choice) = BoundSessions::Ready(&Lab, SandboxMode::Exclusive).await;
    let Entry = Assignment(&Lab);
    let mut Stream = Lab.Stream().await;
    let End = chrono::Utc::now().timestamp() as u64 + 4;
    Choice.ExpiresAtUnixSeconds = Some(End);
    let View = BoundSessions::Create(&Lab, &mut Stream, &User, Request, Choice).await;
    drop(Stream);
    let Lease = Lab
        .Host
        .Store
        .SessionSandboxLease(&View.Id)
        .await
        .unwrap()
        .unwrap();
    let mut Approval = Lab.Policy.0.lock().unwrap().clone();
    assert_ne!(Approval.Operator, Caller::LocalOwner.Owner());
    Approval
        .Grants
        .push(Grant(Caller::LocalOwner.Owner(), SandboxAbility::Manage));
    let Rules = Management {
        Mode: SandboxMode::Exclusive,
        Retirement: None,
        Reclaim: false,
    };
    let Policy = Arc::new(Retention {
        Approval,
        Plan: Mutex::new(Some(Rules.clone())),
    });
    let Remote = Arc::new(LostReply::default());
    let Config = serde_json::from_value(Config(Lab._Root.path(), json!([]))).unwrap();
    let Extensions = HostExtensions {
        SandboxEnrollment: Some(Enrollment {
            Policy: Policy.clone(),
            Manager: Lab.Manager.clone(),
        }),
        ..HostExtensions::New(ArmillaryServerOrchestration::Executors())
    };
    Lab.Host.Store.Close().await;
    drop(Lab.Host);
    while chrono::Utc::now().timestamp() < End as i64 {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let Host = Host::Open(Config, Extensions).await.unwrap();
    let Controller = SandboxController::New(Host.clone(), Entry.clone(), Remote.clone()).unwrap();
    assert!(Host.Store.SandboxLeaseDue(&Lease.Id).await.unwrap());
    assert!(
        Controller
            .Request(&Caller::LocalOwner, SandboxAction::Stop)
            .await
            .is_err()
    );
    assert!(Host.Store.SandboxSession(&View.Id).await.is_err());
    // Lost stop reply. An unavailable or mismatched receipt keeps the lease.
    for _ in 0..3 {
        assert!(Controller.Reap().await.is_err());
        assert_eq!(
            Host.Store.SessionSandboxLease(&View.Id).await.unwrap(),
            Some(Lease.clone())
        );
    }
    Controller.Reap().await.unwrap();
    Controller.Reap().await.unwrap();
    assert!(
        Host.Store
            .SessionSandboxLease(&View.Id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(Host.Store.SandboxRetained(&Entry).await.unwrap());
    assert!(
        Controller
            .Request(&Caller::LocalOwner, SandboxAction::Start)
            .await
            .is_err()
    );
    assert_eq!(Remote.Sent.lock().unwrap().len(), 1);
    *Policy.Plan.lock().unwrap() = Some(Management {
        Reclaim: true,
        Retirement: Some(SandboxRetirement {
            Discard: true,
            Replacement: None,
            Saved: None,
        }),
        ..Rules
    });
    let Controller = SandboxController::New(Host.clone(), Entry.clone(), Remote.clone()).unwrap();
    assert!(Controller.Reap().await.is_err());
    Controller.Reap().await.unwrap();
    Controller.Reap().await.unwrap();
    assert!(!Host.Store.SandboxRetained(&Entry).await.unwrap());
    let Actions: Vec<_> = Remote
        .Sent
        .lock()
        .unwrap()
        .iter()
        .map(|I| I.Operation.Action.clone())
        .collect();
    assert_eq!(Actions, [SandboxAction::Stop, SandboxAction::Destroy]);
    assert!(
        !Host
            .Store
            .MatchesSandboxGuest(&Entry.Identity)
            .await
            .unwrap()
    );
    *Policy.Plan.lock().unwrap() = None;
    assert!(
        Controller
            .Request(&Caller::LocalOwner, SandboxAction::Create)
            .await
            .is_err()
    );
    Host.Stop().await;
}
