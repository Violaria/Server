use super::*;
use ArmillaryServerPorts::{
    ApprovalJournal, Control, SessionContext, ToolHost, ToolJournal, Workflow::NodeContext,
};
use ArmillaryTools::{Tools, Workers, Workspace};
use std::collections::BTreeMap;

fn Writer(Name: &str) -> Value {
    Node(
        Name,
        "ToolWithEffects",
        json!({"Path":format!("{Name}.txt"),"ExpectedVersion":"Missing","Content":"approved effect 星"}),
        json!({"Tool":"Write"}),
    )
}
async fn Pending(Host: &Host, Session: &str, Count: usize) -> Vec<ApprovalView> {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let Snapshot = Host
                .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, Session)
                .await
                .unwrap();
            let Approvals: Vec<ApprovalView> =
                serde_json::from_value(Snapshot["Approvals"].clone()).unwrap();
            let Approvals: Vec<_> = Approvals
                .into_iter()
                .filter(|Approval| Approval.Status == "Pending" && Approval.Workflow.is_some())
                .collect();
            if Approvals.len() == Count {
                return Approvals;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn ParallelEffectApprovalsAreScopedAndParentRunStaysCompleted() {
    let Fixture = Fixture::New(vec![Writer("left"), Writer("right")]).await;
    let (SessionId, JobId) = Fixture.Launch().await;
    let Approvals = Pending(&Fixture.Host, &SessionId, 2).await;
    assert_eq!(
        Fixture
            .Host
            .Run(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Approvals[0].RunId
            )
            .await
            .unwrap()
            .State,
        RunState::Completed
    );
    assert_ne!(Approvals[0].Workflow, Approvals[1].Workflow);
    for Approval in Approvals {
        let Scope = Approval.Workflow.as_ref().unwrap();
        assert_eq!(Scope.JobId, JobId);
        assert_eq!(Scope.Attempt, 1);
        assert!(
            !Fixture
                .Dir
                .path()
                .join(format!("{}.txt", Scope.StepPath))
                .exists()
        );
        assert!(
            Fixture
                .Host
                .DecidePreparedApproval(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    &Approval.Id,
                    "Approve",
                    Some("wrong")
                )
                .await
                .is_err()
        );
        Fixture
            .Host
            .DecidePreparedApproval(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Approval.Id,
                "Approve",
                Approval.Preview.as_ref().map(|Preview| Preview.Digest()),
            )
            .await
            .unwrap();
    }
    let Done = Fixture.Wait(&SessionId, &JobId, JobState::Completed).await;
    assert_eq!(Done.Preview.Job.SideEffect, SideEffect::Reconcile);
    for Path in ["left", "right"] {
        let Page = Fixture
            .Host
            .WorkflowActivities(
                &ArmillaryServerCore::Caller::LocalOwner,
                &SessionId,
                &JobId,
                Path,
                0,
            )
            .await
            .unwrap();
        assert!(Page.Items[0].Result.as_ref().unwrap()["Receipt"].is_object());
        assert_eq!(Page.Items[0].Approval.as_ref().unwrap().Status, "Approved");
        assert_eq!(
            Page.Items[0]
                .Approval
                .as_ref()
                .unwrap()
                .Decider
                .as_ref()
                .and_then(|D| D.Actor.clone()),
            Some(ArmillaryServerCore::Caller::LocalOwner.Actor())
        );
        assert_ne!(Page.Items[0].ReconciliationRequired, Some(true));
    }
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn DeniedDriftedAndCancelledEffectsNeverReplayOrNeedReconciliation() {
    for Mode in ["Deny", "drift", "Cancel"] {
        let Fixture = Fixture::New(vec![Writer("write")]).await;
        let (SessionId, JobId) = Fixture.Launch().await;
        let Approval = Pending(&Fixture.Host, &SessionId, 1).await.remove(0);
        if Mode == "Cancel" {
            Fixture
                .Host
                .CancelJob(&ArmillaryServerCore::Caller::LocalOwner, &SessionId, &JobId)
                .await
                .unwrap();
            Fixture.Wait(&SessionId, &JobId, JobState::Cancelled).await;
            assert!(!Fixture.Host.Store.HoldsJobPermit(&JobId).await.unwrap());
            assert!(
                Fixture
                    .Host
                    .DecidePreparedApproval(
                        &ArmillaryServerCore::Caller::LocalOwner,
                        &Approval.Id,
                        "Approve",
                        Approval.Preview.as_ref().map(|Preview| Preview.Digest())
                    )
                    .await
                    .is_err()
            );
            let Page = Fixture
                .Host
                .WorkflowActivities(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    &SessionId,
                    &JobId,
                    "write",
                    0,
                )
                .await
                .unwrap();
            assert_eq!(Page.Items[0].Approval.as_ref().unwrap().Status, "Expired");
            assert_ne!(Page.Items[0].ReconciliationRequired, Some(true));
        } else {
            if Mode == "drift" {
                std::fs::write(Fixture.Dir.path().join("write.txt"), "external edit").unwrap();
            }
            Fixture
                .Host
                .DecidePreparedApproval(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    &Approval.Id,
                    if Mode == "Deny" { "Deny" } else { "Approve" },
                    Approval.Preview.as_ref().map(|Preview| Preview.Digest()),
                )
                .await
                .unwrap();
            Fixture.Wait(&SessionId, &JobId, JobState::Failed).await;
            let Before = Fixture
                .Host
                .WorkflowActivities(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    &SessionId,
                    &JobId,
                    "write",
                    0,
                )
                .await
                .unwrap();
            // Terminal journal state precedes supervisor cleanup. The API explicitly
            // reports workflow.busy during that interval; retry only that condition.
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    match Fixture
                        .Host
                        .ResumeWorkflow(
                            &ArmillaryServerCore::Caller::LocalOwner,
                            &SessionId,
                            &JobId,
                        )
                        .await
                    {
                        Ok(_) => break,
                        Err(Error) if Error.Code == "Workflow.Busy" => {
                            tokio::time::sleep(Duration::from_millis(10)).await
                        }
                        Err(Error) => panic!("Unexpected resume failure: {Error:?}"),
                    }
                }
            })
            .await
            .unwrap();
            Fixture.Wait(&SessionId, &JobId, JobState::Failed).await;
            assert_eq!(
                Fixture
                    .Host
                    .WorkflowActivities(
                        &ArmillaryServerCore::Caller::LocalOwner,
                        &SessionId,
                        &JobId,
                        "write",
                        0
                    )
                    .await
                    .unwrap(),
                Before
            );
        }
        if Mode == "drift" {
            assert_eq!(
                std::fs::read_to_string(Fixture.Dir.path().join("write.txt")).unwrap(),
                "external edit"
            );
        } else {
            assert!(!Fixture.Dir.path().join("write.txt").exists());
        }
        Fixture.Host.Stop().await;
    }
}

const EffectExitEnv: &str = "ARMILLARY_WORKFLOW_EFFECT_EXIT";

// Runs in the child process: performs the approved write and exits before the step commits.
async fn ExitProcessAfterTheApprovedEffect(Path: String) {
    let Mode = std::env::var("ARMILLARY_WORKFLOW_EFFECT_MODE").unwrap();
    let Fixture = Fixture::New(vec![Writer("write")]).await;
    let (SessionId, JobId) = Fixture.Launch().await;
    let Approval = Pending(&Fixture.Host, &SessionId, 1).await.remove(0);
    Fixture.Wait(&SessionId, &JobId, JobState::Waiting).await;
    Fixture.Host.Stop().await;
    let Store = &Fixture.Host.Store;
    Store
        .DecidePreparedApproval(
            &Approval.Id,
            "Approve",
            Approval.Preview.as_ref().map(ToolPreview::Digest),
        )
        .await
        .unwrap();
    Store.QueueWorkflowWakeup(&SessionId, &JobId).await.unwrap();
    Store.StartJob(&SessionId, &JobId).await.unwrap();
    let Definition: WorkflowNode = serde_json::from_value(Writer("write")).unwrap();
    let Step = Store
        .BeginWorkflowStep(
            &SessionId,
            &JobId,
            "write",
            &Definition,
            &Definition.Input,
            false,
        )
        .await
        .unwrap();
    let Job = Store.Job(&SessionId, &JobId).await.unwrap();
    let Session = SessionContext {
        WorktreeId: None,
        ModelTools: Default::default(),
        GatewaySelection: None,
        ModelControls: None,
        SessionId: SessionId.clone(),
        RunId: Job.Summary.RunId.clone(),
        WorkspaceId: "work".into(),
        Snapshot: Store.SessionSnapshot(&SessionId).await.unwrap(),
        Control: Arc::new(Control::default()),
    };
    let Context = NodeContext {
        Deadline: tokio::time::Instant::now() + std::time::Duration::from_secs(60),
        Session: Session.clone(),
        WorkflowId: JobId.clone(),
        NodeId: "write".into(),
        StepPath: "write".into(),
        Attempt: Step.Attempt,
    };
    let Journal = Store
        .WorkflowJournal(Context, None, json!({}))
        .await
        .unwrap();
    let Tools = Tools::New(
        BTreeMap::from([("work".into(), Workspace::Open(Fixture.Dir.path()).unwrap())]),
        Workers::default(),
        String::new(),
    )
    .unwrap()
    .WithFileTools(Fixture.Host.Config.ToolDescriptions.clone())
    .unwrap();
    let Call = ToolCall {
        Id: "node".into(),
        Name: "Write".into(),
        Arguments: Definition.Input,
    };
    let Preview = Tools.Prepare(&Session, &Call).await.unwrap().unwrap();
    assert!(
        Journal
            .Approval(
                &Call,
                Some(&Preview),
                &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Call.Name),
                None,
                &Session.Control.Cancel
            )
            .await
            .unwrap()
    );
    Journal
        .BeginPreparedCall(
            &Call,
            &SideEffect::Reconcile,
            Some(&Preview),
            &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Call.Name),
        )
        .await
        .unwrap();
    let Result = Tools
        .InvokePrepared(&Session, &Call, Some(&Preview), Journal.as_ref())
        .await
        .unwrap();
    assert!(!Result.IsError);
    if Mode == "Known" {
        Journal.RecordCallResult(&Result).await.unwrap();
    }
    std::fs::write(
        Path,
        json!({"Config":Fixture.Host.Config,"Session":SessionId,"Job":JobId,"Result":Result})
            .to_string(),
    )
    .unwrap();
    std::process::exit(76);
}

async fn AssertUnknownEffectRequiresOwnedReconciliation(
    Host: &Host,
    Session: &str,
    Job: &str,
    Page: &WorkflowActivityPage,
    Saved: &Value,
) {
    let Sequence = Page.Items[0].Sequence.parse().unwrap();
    assert_eq!(
        Host.Job(&ArmillaryServerCore::Caller::LocalOwner, Session, Job)
            .await
            .unwrap()
            .Summary
            .State,
        JobState::ReconcileRequired
    );
    assert!(
        Host.ResumeWorkflow(&ArmillaryServerCore::Caller::LocalOwner, Session, Job)
            .await
            .is_err()
    );
    assert_eq!(Page.Items[0].ReconciliationRequired, Some(true));
    let mut Request = WorkflowReconcileRequest {
        Result: serde_json::from_value(Saved["Result"].clone()).unwrap(),
        Note: "Verified persisted file and approved receipt".into(),
    };
    let Actual = Request.Result.CallId.clone();
    Request.Result.CallId = "foreign".into();
    assert!(
        Host.ReconcileWorkflowActivity(
            &ArmillaryServerCore::Caller::LocalOwner,
            Session,
            Job,
            Sequence,
            &Request
        )
        .await
        .is_err()
    );
    Request.Result.CallId = Actual;
    assert!(
        Host.ReconcileWorkflowActivity(
            &ArmillaryServerCore::Caller::LocalOwner,
            "foreign",
            Job,
            Sequence,
            &Request
        )
        .await
        .is_err()
    );
    assert!(
        Host.ReconcileJob(
            &ArmillaryServerCore::Caller::LocalOwner,
            Session,
            Job,
            &serde_json::from_value(
                json!({"Outcome":{"Content":{},"IsError":false,"Artifacts":[]},"Note":"bypass"})
            )
            .unwrap()
        )
        .await
        .is_err()
    );
    Host.ReconcileWorkflowActivity(
        &ArmillaryServerCore::Caller::LocalOwner,
        Session,
        Job,
        Sequence,
        &Request,
    )
    .await
    .unwrap();
    assert!(
        Host.Store
            .Events(Session, 0, 1000)
            .await
            .unwrap()
            .iter()
            .any(
                |Event| Event.Actor == Some(ArmillaryServerCore::Caller::LocalOwner.Actor())
                    && Event.Payload["ReconciliationNote"] == Request.Note
            )
    );
    assert!(
        Host.ReconcileWorkflowActivity(
            &ArmillaryServerCore::Caller::LocalOwner,
            Session,
            Job,
            Sequence,
            &Request
        )
        .await
        .is_err()
    );
}

async fn AssertRecoveryAfterEffectExit(Mode: &str) {
    let Dir = tempfile::tempdir().unwrap();
    let Path = Dir.path().join("exit.json");
    let Status = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "WorkflowEffects::ActualEffectExitRequiresInvestigationOrReusesConfirmedResult",
            "--nocapture",
        ])
        .env(EffectExitEnv, &Path)
        .env("ARMILLARY_WORKFLOW_EFFECT_MODE", Mode)
        .status()
        .await
        .unwrap();
    assert_eq!(Status.code(), Some(76));
    let Saved: Value = serde_json::from_slice(&std::fs::read(Path).unwrap()).unwrap();
    let Config: HostConfig = serde_json::from_value(Saved["Config"].clone()).unwrap();
    let Root = Config.DataDir.parent().unwrap().to_owned();
    let Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    let Session = Saved["Session"].as_str().unwrap();
    let Job = Saved["Job"].as_str().unwrap();
    let Page = Host
        .WorkflowActivities(
            &ArmillaryServerCore::Caller::LocalOwner,
            Session,
            Job,
            "write",
            0,
        )
        .await
        .unwrap();
    if Mode == "Unknown" {
        AssertUnknownEffectRequiresOwnedReconciliation(&Host, Session, Job, &Page, &Saved).await;
    }
    assert_eq!(
        Host.Job(&ArmillaryServerCore::Caller::LocalOwner, Session, Job)
            .await
            .unwrap()
            .Summary
            .State,
        JobState::Interrupted
    );
    std::fs::write(Root.join("write.txt"), "later external edit").unwrap();
    Host.ResumeWorkflow(&ArmillaryServerCore::Caller::LocalOwner, Session, Job)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let Shared = Host
                .Job(&ArmillaryServerCore::Caller::LocalOwner, Session, Job)
                .await
                .unwrap()
                .Summary
                .State;
            if Shared == JobState::Completed {
                break;
            }
            assert!(
                matches!(Shared, JobState::Queued | JobState::Running),
                "{Shared:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        std::fs::read_to_string(Root.join("write.txt")).unwrap(),
        "later external edit"
    );
    assert_eq!(
        Host.WorkflowActivities(
            &ArmillaryServerCore::Caller::LocalOwner,
            Session,
            Job,
            "write",
            0
        )
        .await
        .unwrap()
        .Items
        .len(),
        1
    );
    Host.Stop().await;
    drop(Host);
    std::fs::remove_dir_all(Root).unwrap();
}

#[tokio::test]
async fn ActualEffectExitRequiresInvestigationOrReusesConfirmedResult() {
    if let Ok(Path) = std::env::var(EffectExitEnv) {
        ExitProcessAfterTheApprovedEffect(Path).await;
    }
    for Mode in ["Known", "Unknown"] {
        AssertRecoveryAfterEffectExit(Mode).await;
    }
}

#[tokio::test]
async fn EffectAgentContinuesReasoningOnlyAfterOwnedApproval() {
    let mut Node = Agent("Effect");
    Node["Kind"] = json!("AgentWithEffects");
    Node["Config"]["Tools"] = json!(["Write"]);
    let Fixture = Fixture::New(vec![Node]).await;
    let (SessionId, JobId) = Fixture.Launch().await;
    let Approval = Pending(&Fixture.Host, &SessionId, 1).await.remove(0);
    assert!(!Fixture.Dir.path().join("agent.txt").exists());
    assert_eq!(
        Fixture
            .Backend
            .Requests
            .lock()
            .await
            .iter()
            .filter(|Request| Request["model"] == "helper")
            .count(),
        1
    );
    Fixture
        .Host
        .DecidePreparedApproval(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Approval.Id,
            "Approve",
            Approval.Preview.as_ref().map(|Preview| Preview.Digest()),
        )
        .await
        .unwrap();
    let Done = Fixture.Wait(&SessionId, &JobId, JobState::Completed).await;
    assert_eq!(
        Done.WorkflowSteps.unwrap()[0].Output.as_ref().unwrap()["Turns"],
        2
    );
    assert_eq!(
        std::fs::read_to_string(Fixture.Dir.path().join("agent.txt")).unwrap(),
        "agent effect"
    );
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn ConfirmedWorkflowKeepsNodeApprovalSeparateAndExpiresItsPreviewAcrossRestart() {
    let mut Fixture = Fixture::New(vec![Writer("write")]).await;
    let Owner = ArmillaryServerCore::Caller::LocalOwner;
    let Session = Fixture.Session().await.unwrap().Id;
    let mut Selector: WorkflowRunInput =
        serde_json::from_value(json!({"Workflow":"flow","Input":{}})).unwrap();
    let Preview = Fixture
        .Host
        .PreviewWorkflowSubmission(&Owner, &Session, &Selector)
        .await
        .unwrap();
    Selector.ConfirmationDigest = Some(Preview.ConfirmationDigest);
    let Request: RunRequest =
        serde_json::from_value(json!({"Input":"Launch","Workflow":Selector})).unwrap();
    let mut Changed = Request.clone();
    Changed.Workflow.as_mut().unwrap().Input = json!({"updated":true});
    assert_eq!(
        Fixture
            .Host
            .StartRun(&Owner, &Session, "Launch", Changed)
            .await
            .unwrap_err()
            .Code,
        "Workflow.ConfirmationChanged"
    );
    let Run = Fixture
        .Host
        .StartRun(&Owner, &Session, "Launch", Request.clone())
        .await
        .unwrap();
    assert_eq!(Run.Actor, Some(Owner.Actor()));
    let Approval = Pending(&Fixture.Host, &Session, 1).await.remove(0);
    let Effect = Fixture
        .Host
        .RunEffect(
            &Owner,
            &Run.Id,
            ArmillaryServerPorts::RunPolicy::WorkflowSubmission,
        )
        .await
        .unwrap();
    assert_eq!(Effect.Actor, Run.Actor);
    assert_eq!(Effect.Authority.WorkspaceId, "work");
    assert_eq!(Effect.Attempts.len(), 1);
    assert_eq!(Effect.Attempts[0].State, EffectAttemptState::Settled);
    assert!(Effect.Approval.is_none());
    let Snapshot = Fixture.Host.Snapshot(&Owner, &Session).await.unwrap();
    assert!(
        Snapshot["Messages"]
            .as_array()
            .unwrap()
            .iter()
            .all(|M| M["Role"] != "Assistant" && M["Role"] != "Tool")
    );
    let Job = Approval.Workflow.as_ref().unwrap().JobId.clone();
    let Waiting = Fixture.Wait(&Session, &Job, JobState::Waiting).await;
    assert_eq!(Waiting.WorkflowWaits.unwrap()[0].Kind, "Approval");
    let Config = Fixture.Host.Config.clone();
    Fixture.Host.Stop().await;
    drop(Fixture.Host);
    let File = Fixture.Dir.path().join("write.txt");
    std::fs::write(&File, "edited during restart").unwrap();
    Fixture.Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    let Decision = Fixture
        .Host
        .DecidePreparedApproval(
            &Owner,
            &Approval.Id,
            "Approve",
            Approval.Preview.as_ref().map(ToolPreview::Digest),
        )
        .await
        .unwrap();
    assert_eq!(
        Decision.Decider.as_ref().and_then(|D| D.Actor.clone()),
        Some(Owner.Actor())
    );
    Fixture.Wait(&Session, &Job, JobState::Failed).await;
    let Page = Fixture
        .Host
        .WorkflowActivities(&Owner, &Session, &Job, "write", 0)
        .await
        .unwrap();
    assert_ne!(Page.Items[0].ReconciliationRequired, Some(true));
    let Replay = Fixture
        .Host
        .StartRun(&Owner, &Session, "Launch", Request)
        .await
        .unwrap();
    assert_eq!(Replay.Id, Run.Id);
    assert_eq!(
        Fixture
            .Host
            .RunEffect(
                &Owner,
                &Run.Id,
                ArmillaryServerPorts::RunPolicy::WorkflowSubmission
            )
            .await
            .unwrap(),
        Effect
    );
    assert_eq!(
        std::fs::read_to_string(File).unwrap(),
        "edited during restart"
    );
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn ParkedApprovalsReleaseJobCapacityAndCannotOutliveTheIssuingKey() {
    let Fixture = Fixture::New(vec![Writer("write")]).await;
    let Owner = ArmillaryServerCore::Caller::LocalOwner;
    let Access = json!({"Scopes":["Sessions:Read","Sessions:Write"],"Grants":{"Recipes":{"Kind":"All"},"Workspaces":{"Kind":"All"},"Models":{"Kind":"All"}}});
    Fixture
        .Host
        .CreatePrincipal(
            &Owner,
            serde_json::from_value(json!({"Id":"runner","Name":"Runner","Access":Access})).unwrap(),
        )
        .await
        .unwrap();
    let Key = Fixture
        .Host
        .CreateKey(
            &Owner,
            "runner",
            serde_json::from_value(json!({"Name":"Workflow","Access":Access})).unwrap(),
        )
        .await
        .unwrap();
    let (Caller, _) = Fixture.Host.Authenticate(&Key.Secret).await.unwrap();
    let mut Parked = Vec::new();
    // The fixture admits at most two Jobs. All three reach permission waits
    // without any operator having to approve one to free a slot.
    for _ in 0..3 {
        let Session = Fixture.Session().await.unwrap().Id;
        let mut Selector: WorkflowRunInput =
            serde_json::from_value(json!({"Workflow":"flow","Input":{}})).unwrap();
        let Preview = Fixture
            .Host
            .PreviewWorkflowSubmission(&Caller, &Session, &Selector)
            .await
            .unwrap();
        Selector.ConfirmationDigest = Some(Preview.ConfirmationDigest);
        let Request =
            serde_json::from_value(json!({"Input":"Launch","Workflow":Selector})).unwrap();
        let Run = Fixture
            .Host
            .StartRun(&Caller, &Session, "Launch", Request)
            .await
            .unwrap();
        let EffectId = ArmillaryServerPorts::RunPolicy::WorkflowSubmission;
        let Approval = Pending(&Fixture.Host, &Session, 1).await.remove(0);
        let Effect = Fixture
            .Host
            .RunEffect(&Owner, &Run.Id, EffectId)
            .await
            .unwrap();
        assert_eq!(
            Effect.Authority.KeyId.as_deref(),
            Some(Key.Key.KeyId.as_str())
        );
        assert_eq!(Effect.Actor, Some(Caller.Actor()));
        let Job = Approval.Workflow.as_ref().unwrap().JobId.clone();
        Fixture.Wait(&Session, &Job, JobState::Waiting).await;
        assert!(!Fixture.Host.Store.HoldsJobPermit(&Job).await.unwrap());
        Parked.push((Session, Job, Approval));
    }
    Fixture
        .Host
        .RevokeKey(
            &ArmillaryServerCore::Caller::LocalOwner,
            "runner",
            &Key.Key.KeyId,
        )
        .await
        .unwrap();
    for (Session, Job, Approval) in Parked {
        Fixture
            .Host
            .DecidePreparedApproval(
                &Owner,
                &Approval.Id,
                "Approve",
                Approval.Preview.as_ref().map(ToolPreview::Digest),
            )
            .await
            .unwrap();
        let Failed = Fixture.Wait(&Session, &Job, JobState::Failed).await;
        assert_eq!(Failed.Error.unwrap().Code, "Auth.ScopeMissing");
    }
    assert!(!Fixture.Dir.path().join("write.txt").exists());
    Fixture.Host.Stop().await;
}

#[tokio::test]
async fn AutomaticApprovalWakesAParkedNodeAndRecordsTheMode() {
    let Fixture = Fixture::New(vec![Writer("write")]).await;
    let (Session, Job) = Fixture.Launch().await;
    let Approval = Pending(&Fixture.Host, &Session, 1).await.remove(0);
    Fixture.Wait(&Session, &Job, JobState::Waiting).await;
    let Owner = ArmillaryServerCore::Caller::LocalOwner;
    Fixture
        .Host
        .SetApprovalMode(
            &Owner,
            &Session,
            serde_json::from_value(json!({"Mode":"ApproveAll"})).unwrap(),
        )
        .await
        .unwrap();
    Fixture.Wait(&Session, &Job, JobState::Completed).await;
    let Activity = Fixture
        .Host
        .WorkflowActivities(&Owner, &Session, &Job, "write", 0)
        .await
        .unwrap();
    let Decided = Activity.Items[0].Approval.as_ref().unwrap();
    assert_eq!(Decided.Id, Approval.Id);
    let Decider = Decided.Decider.as_ref().unwrap();
    assert_eq!(Decider.Kind, "ApprovalMode");
    assert_eq!(Decider.SetBy, "LocalOwner");
    assert_eq!(
        std::fs::read_to_string(Fixture.Dir.path().join("write.txt")).unwrap(),
        "approved effect 星"
    );
    Fixture.Host.Stop().await;
}
