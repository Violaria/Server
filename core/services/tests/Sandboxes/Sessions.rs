use super::*;

pub(super) async fn Ready(
    Lab: &Lab,
    Mode: SandboxMode,
) -> (Caller, SessionCreate, SandboxSelection) {
    ReadyAt(Lab, Mode, "http://127.0.0.1:1").await
}

async fn ReadyAt(
    Lab: &Lab,
    Mode: SandboxMode,
    Endpoint: &str,
) -> (Caller, SessionCreate, SandboxSelection) {
    let Owner = User(
        &Lab.Host,
        "Tenant",
        vec![
            Scope::SandboxesUse,
            Scope::SessionsWrite,
            Scope::SessionsRead,
            Scope::ApprovalsWrite,
            Scope::DevicesJoin,
            Scope::DevicesConnect,
        ],
    )
    .await;
    Lab.Policy
        .0
        .lock()
        .unwrap()
        .Grants
        .push(Grant("Tenant", SandboxAbility::Use));
    let Entry = Assignment(Lab);
    let Host = &Lab.Host;
    for Action in [SandboxAction::Create, SandboxAction::Start] {
        let mut Operation = SandboxOperation {
            Id: ArmillaryServerPorts::Id(),
            SandboxId: "vm".into(),
            ExpectedGeneration: 1,
            PrincipalId: "Admin".into(),
            Action,
            ParametersDigest: "a".repeat(64),
            State: SandboxOperationState::Pending,
        };
        Host.Store
            .RequestSandboxOperationForMode(&Entry, &Operation, &Mode)
            .await
            .unwrap();
        Operation.State = SandboxOperationState::Approved;
        let Intent = SandboxIntent {
            Operation,
            InstanceId: Entry.Identity.InstanceId.clone(),
            ApprovalId: ArmillaryServerPorts::Id(),
            ApprovalExpiresAtUnixMs: chrono::Utc::now().timestamp_millis() as u64 + 30000,
            Retirement: None,
        };
        Host.Store
            .ApproveSandboxOperation(&Entry, &Intent, "Admin")
            .await
            .unwrap();
        assert!(
            Host.Store
                .ClaimSandboxOperation(&Entry, &Intent)
                .await
                .unwrap()
        );
        Host.Store
            .FinishSandboxOperation(
                &Entry,
                &SandboxReceipt {
                    Intent,
                    Outcome: "Succeeded".into(),
                },
            )
            .await
            .unwrap();
    }
    for (Kind, Body) in [
        (
            "Instances",
            json!({"Id":"local","Revision":1,"Driver":"vLLM","Endpoint":Endpoint,"ResourceGroup":"g","MaxConcurrency":4,"Parameters":{"ContextMeter":"Utf8Estimate"}}),
        ),
        (
            "Bindings",
            json!({"Id":"brain","Revision":1,"Instance":{"Id":"local"},"ProviderModel":"Fixture","ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}}),
        ),
        (
            "Recipes",
            json!({"Id":"Agent","Revision":1,"ModelRoute":{"Id":"brain"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["Read"],"RequireApproval":["Read"]},"Budget":{"MaxTurns":4,"MaxOutputTokens":4096,"TimeoutSeconds":20}}),
        ),
    ] {
        if Kind == "Recipes" {
            crate::ModelRoutes::Single(&Host.Store, "brain", 1).await;
        }
        Host.PublishConfig(&Caller::LocalOwner, Kind, 0, Body)
            .await
            .unwrap();
    }
    let Request: SessionCreate = serde_json::from_value(
        json!({"Recipe":{"Id":"Agent"},"WorkspaceId":Entry.Identity.FolderId}),
    )
    .unwrap();
    let ExpiresAtUnixSeconds =
        (Mode == SandboxMode::Exclusive).then(|| chrono::Utc::now().timestamp() as u64 + 120);
    (
        Owner,
        Request,
        SandboxSelection {
            Id: "vm".into(),
            Generation: 1,
            Mode,
            ExpiresAtUnixSeconds,
            WaitMilliseconds: 0,
        },
    )
}

pub(super) async fn Create(
    Lab: &Lab,
    Stream: &mut DeviceStream,
    Caller: &Caller,
    Request: SessionCreate,
    Choice: SandboxSelection,
) -> SessionView {
    let (Result, ()) = tokio::join!(
        Lab.Host.CreateSandboxSession(Caller, Request, Choice),
        async {
            let Call = Probe(Stream).await;
            Lab.Reply(&Call.Id, json!({"Context":{"Instructions":"guest"}}))
                .await;
        }
    );
    Result.unwrap()
}

#[tokio::test]
async fn ExclusiveSessionNeverFallsBackAndItsLeaseSurvivesClose() {
    let Lab = Lab::New().await;
    let (Caller, Request, Choice) = Ready(&Lab, SandboxMode::Exclusive).await;
    let mut Stream = Lab.Stream().await;
    let Host = &Lab.Host;
    assert!(Host.CreateSession(&Caller, Request.clone()).await.is_err());
    let View = Create(&Lab, &mut Stream, &Caller, Request.clone(), Choice.clone()).await;
    let Lease = Host
        .Store
        .SessionSandboxLease(&View.Id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        Host.Store.SandboxLeaseForInstance("vm").await.unwrap(),
        Some(Lease.clone())
    );
    assert!(!Host.Store.SandboxLeaseDue(&Lease.Id).await.unwrap());
    assert_eq!(Lease.PrincipalId, Caller.Owner());
    assert!(
        Host.Store
            .ReleaseStoppedSandboxLease(&Lease.Id)
            .await
            .is_err()
    );
    let mut Second = Choice.clone();
    Second.WaitMilliseconds = 120;
    let Before = Instant::now();
    let Error = Host
        .CreateSandboxSession(&Caller, Request.clone(), Second.clone())
        .await
        .unwrap_err();
    assert_eq!(Error.Code, "Sandbox.Capacity");
    assert!(Before.elapsed() >= Duration::from_millis(100));
    Second.WaitMilliseconds = 2000;
    assert!(
        tokio::time::timeout(
            Duration::from_millis(40),
            Host.CreateSandboxSession(&Caller, Request, Second)
        )
        .await
        .is_err()
    );
    assert_eq!(Host.Sessions(&Caller).await.unwrap().len(), 1);
    let Branch = SessionBranchRequest {
        ThroughMessageId: "message".into(),
    };
    assert!(
        Host.CreateSessionBranch(&Caller, &View.Id, "branch", Branch.clone())
            .await
            .is_err()
    );
    assert!(
        Host.CreateSandboxBranch(&Caller, &View.Id, "branch", Branch, Choice)
            .await
            .is_err()
    );
    drop(Stream);
    Host.Snapshot(&Caller, &View.Id).await.unwrap();
    // A live ordinary device with the same platform and name must not replace
    // the guest, even for a Recipe without a device allowlist.
    let Physical = Host
        .JoinDevice(
            &Caller,
            &serde_json::from_value(json!({"Name":"Sandbox","Platform":"Linux"})).unwrap(),
        )
        .await
        .unwrap();
    let Node = Host
        .Identity
        .AuthenticateDevice(Physical.Credential.as_deref().unwrap(), &Physical.Device.Id)
        .await
        .unwrap()
        .0;
    let _Other = Host
        .Workspace
        .DeviceCalls(&Node, &Physical.Device.Id, None)
        .await
        .unwrap();
    assert!(Host.Store.Online(&Physical.Device.Id));
    let Visible = Host.Store.SessionDevices(&View.Id).await.unwrap();
    assert_eq!(Visible.len(), 1);
    assert_eq!(Visible[0].Id, Lab.Device);
    assert!(!Visible[0].Online);
    assert!(
        Host.Store
            .RequireOrdinaryTransfer(&View.Id, &Lab.Device, "host")
            .await
            .is_err()
    );
    assert!(Host.Snapshot(&Lab.Node, &View.Id).await.is_err());
    Host.Lifecycle(&Caller, &View.Id, "close").await.unwrap();
    assert!(Host.Store.SandboxLeaseDue(&Lease.Id).await.unwrap());
    assert_eq!(
        Host.Store.SessionSandboxLease(&View.Id).await.unwrap(),
        Some(Lease)
    );
    Host.Stop().await;
}

#[tokio::test]
async fn ResidentSessionsShareTheGuestButNeverAnImplicitGrant() {
    let Lab = Lab::New().await;
    let (User, Request, Choice) = Ready(&Lab, SandboxMode::Resident).await;
    let mut Stream = Lab.Stream().await;
    let First = Create(&Lab, &mut Stream, &User, Request.clone(), Choice.clone()).await;
    let Second = Create(&Lab, &mut Stream, &User, Request, Choice).await;
    assert_ne!(First.Id, Second.Id);
    assert!(
        Lab.Host
            .Store
            .SessionSandboxLease(&First.Id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        Lab.Host
            .Store
            .MessagePeers(&First.Id)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        Lab.Host
            .Store
            .SendSessionMessage(&First.Id, "one", &Second.Id, "hidden", None, 0)
            .await
            .is_err()
    );
    Lab.Policy.0.lock().unwrap().Grants.clear();
    assert!(Lab.Host.Snapshot(&User, &First.Id).await.is_err());
    assert!(Lab.Host.Sessions(&User).await.unwrap().is_empty());
    Lab.Host.Stop().await;
}

#[tokio::test]
async fn RestartReusesOnlyTheRecordedLeaseAndOriginalAuthority() {
    let Lab = Lab::New().await;
    let (User, Request, Choice) = Ready(&Lab, SandboxMode::Exclusive).await;
    let mut Stream = Lab.Stream().await;
    let Session = Create(&Lab, &mut Stream, &User, Request, Choice).await.Id;
    drop(Stream);
    let Lease = Lab
        .Host
        .Store
        .SessionSandboxLease(&Session)
        .await
        .unwrap()
        .unwrap();
    let Settings = serde_json::from_value(Config(Lab._Root.path(), json!([]))).unwrap();
    let Extensions = ArmillaryServerCore::HostExtensions {
        SandboxEnrollment: Some(Enrollment {
            Policy: Lab.Policy.clone(),
            Manager: Lab.Manager.clone(),
        }),
        ..ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors())
    };
    Lab.Host.Store.Close().await;
    drop(Lab.Host);
    let Host = Host::Open(Settings, Extensions).await.unwrap();
    Host.Snapshot(&User, &Session).await.unwrap();
    assert_eq!(
        Host.Store.SessionSandboxLease(&Session).await.unwrap(),
        Some(Lease)
    );
    Lab.Policy.0.lock().unwrap().Target.Generation += 1;
    assert!(Host.Snapshot(&User, &Session).await.is_err());
    Lab.Policy.0.lock().unwrap().Target.Generation -= 1;
    let Caller::Principal {
        KeyId: Some(Key), ..
    } = &User
    else {
        panic!()
    };
    Host.Identity
        .RevokeKey(&Caller::LocalOwner, "Tenant", Key)
        .await
        .unwrap();
    assert!(Host.Store.SandboxSession(&Session).await.is_err());
    assert!(Host.Snapshot(&User, &Session).await.is_err());
    Host.Stop().await;
}

#[tokio::test]
async fn ExplicitResidentBranchKeepsItsGuestAndReplaysWithoutAProbe() {
    let Lab = Lab::New().await;
    let (User, Request, Choice) = Ready(&Lab, SandboxMode::Resident).await;
    let mut Stream = Lab.Stream().await;
    let Session = Create(&Lab, &mut Stream, &User, Request, Choice.clone())
        .await
        .Id;
    let Host = &Lab.Host;
    let Input = serde_json::from_value(json!({"Input":"branch here"})).unwrap();
    assert!(
        Host.Store
            .AcceptRun(&Session, "missing", &Input)
            .await
            .is_err()
    );
    Host.Store
        .AcceptRunSelected(
            &Session,
            "first",
            &Input,
            ArmillaryStore::RunAdmission {
                Actor: Some(&User.Actor()),
                Caller: Some(&User),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let ThroughMessageId = Host
        .SessionHistory(&User, &Session, None, None)
        .await
        .unwrap()
        .Items[0]
        .MessageId
        .clone();
    let Branch = SessionBranchRequest { ThroughMessageId };
    let (Receipt, ()) = tokio::join!(
        Host.CreateSandboxBranch(&User, &Session, "fork", Branch.clone(), Choice.clone()),
        async {
            let Call = Probe(&mut Stream).await;
            Lab.Reply(&Call.Id, json!({"Context":{}})).await;
        }
    );
    let Receipt = Receipt.unwrap();
    assert_ne!(Receipt.Session.Id, Session);
    assert_eq!(Receipt.Lineage.MessageCount, 1);
    assert_eq!(
        Host.Store
            .SandboxSession(&Receipt.Session.Id)
            .await
            .unwrap()
            .unwrap()
            .Identity
            .DeviceId,
        Lab.Device
    );
    drop(Stream);
    let Replay = Host
        .CreateSandboxBranch(&User, &Session, "fork", Branch, Choice)
        .await
        .unwrap();
    assert_eq!(Replay.Session.Id, Receipt.Session.Id);
    assert_eq!(Replay.Lineage, Receipt.Lineage);
    assert!(!Replay.Session.Folder.unwrap().Online);
    assert_eq!(Host.Sessions(&User).await.unwrap().len(), 2);
    Host.Stop().await;
}

async fn ReadOnce(axum::Json(Body): axum::Json<Value>) -> impl axum::response::IntoResponse {
    let Input = Body["messages"].as_array().unwrap().last().unwrap();
    let (Delta, Finish) = if Input["role"] == "user" && Input["content"] == "Read" {
        (
            json!({"tool_calls":[{"index":0,"id":ArmillaryServerPorts::Id(),"type":"function","function":{"name":"Read","arguments":json!({"Path":"input.txt"}).to_string()}}]}),
            "tool_calls",
        )
    } else {
        (json!({"content":"Finished"}), "stop")
    };
    (
        [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":Delta,"finish_reason":Finish}]})
        ),
    )
}

async fn Until(Host: &Host, Id: &str, Expected: RunState) {
    let End = Instant::now() + Duration::from_secs(10);
    loop {
        let View = Host.Store.Run(Id).await.unwrap();
        if View.State == Expected {
            return;
        }
        assert!(
            Instant::now() < End
                && !matches!(
                    View.State,
                    RunState::Interrupted
                        | RunState::Completed
                        | RunState::Failed
                        | RunState::Cancelled
                ),
            "{View:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn ApprovedReadsStayOnTheDedicatedGuestAndOfflineChatContinues() {
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Endpoint = format!("http://{}", Listener.local_addr().unwrap());
    let Model = tokio::spawn(async move {
        axum::serve(
            Listener,
            axum::Router::new().route("/v1/chat/completions", axum::routing::post(ReadOnce)),
        )
        .await
        .unwrap();
    });
    let Lab = Lab::New().await;
    let (User, Request, Choice) = ReadyAt(&Lab, SandboxMode::Exclusive, &Endpoint).await;
    let mut Stream = Lab.Stream().await;
    let Session = Create(&Lab, &mut Stream, &User, Request, Choice).await.Id;
    let Host = &Lab.Host;
    let Ask = |Input: &str| serde_json::from_value(json!({"Input":Input})).unwrap();
    let Run = Host
        .StartRun(&User, &Session, "request", Ask("Read"))
        .await
        .unwrap();
    let Description = Probe(&mut Stream).await;
    Lab.Reply(&Description.Id, json!({"Context":{}})).await;
    Until(Host, &Run.Id, RunState::AwaitingPermission).await;
    let Snapshot = Host.Snapshot(&User, &Session).await.unwrap();
    let Approval = Snapshot["Approvals"][0]["Id"].as_str().unwrap();
    let Grants = std::mem::take(&mut Lab.Policy.0.lock().unwrap().Grants);
    assert!(
        Host.DecideApproval(&User, Approval, "Approve")
            .await
            .is_err()
    );
    Lab.Policy.0.lock().unwrap().Grants = Grants;
    Host.DecideApproval(&User, Approval, "Approve")
        .await
        .unwrap();
    let Call = tokio::time::timeout(Duration::from_secs(5), Stream.Next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Call.Kind, DeviceCallKind::Invoke);
    assert_eq!(Call.Path.as_deref(), Some("/work"));
    let Tool = Call.Call.unwrap();
    let Reply = json!({"Result":{"Name":Tool.Name,"CallId":Tool.Id,"Content":{"Text":"guest"},"IsError":false,"Artifacts":[]}});
    assert!(
        Host.Workspace
            .ReplyDeviceCall(
                &Lab.Node,
                &Lab.Device,
                &Call.Id,
                serde_json::from_value(Reply.clone()).unwrap()
            )
            .await
            .is_err()
    );
    Lab.Reply(&Call.Id, Reply).await;
    Until(Host, &Run.Id, RunState::Completed).await;
    drop(Stream);
    let Chat = Host
        .StartRun(&User, &Session, "offline", Ask("Hello"))
        .await
        .unwrap();
    Until(Host, &Chat.Id, RunState::Completed).await;
    Host.Stop().await;
    Model.abort();
}
