use super::*;
use ArmillaryTools::{
    Executable, ExecutionConfig,
    Pty::{TerminalConfig, TerminalJobExecutor},
    Tools, Workers, Workspace,
};
use std::{os::unix::process::CommandExt, path::Path};

fn Executable(Path: impl AsRef<Path>) -> Executable {
    Executable {
        Path: Path.as_ref().to_owned(),
        Sha256: ArmillaryServerPorts::Digest(&std::fs::read(Path).unwrap()),
    }
}

fn TerminalManager(Store: &Store, Root: &Path, Seconds: u64) -> Arc<JobManager> {
    TerminalManagerWith(Store, Root, Seconds, false)
}

fn TerminalManagerWith(
    Store: &Store,
    Root: &Path,
    Seconds: u64,
    Supervised: bool,
) -> Arc<JobManager> {
    let Workspace = Root.join("work");
    std::fs::create_dir_all(&Workspace).unwrap();
    let Execution = ExecutionConfig {
        Driver: "Bubblewrap".into(),
        Launcher: Executable("/usr/bin/bwrap"),
        Programs: BTreeMap::from([("bash".into(), Executable("/usr/bin/bash"))]),
        Description: "Approved terminal fixture".into(),
        TimeoutSeconds: Seconds,
        OutputLimitBytes: 4096,
    };
    let Terminal = TerminalConfig {
        Holder: Executable(std::env::var_os("ARMILLARY_PTY_TEST_HOLDER").expect("Build armillaryPty and set ARMILLARY_PTY_TEST_HOLDER before terminal integration tests")),
        InteractionDescription: "Send explicitly approved terminal input or resize".into(),
        Supervised,
    };
    let Tools = Arc::new(
        Tools::New(
            BTreeMap::from([("work".into(), Workspace::Open(&Workspace).unwrap())]),
            Workers::default(),
            "Read".into(),
        )
        .unwrap()
        .WithExecution(Some(Execution.clone()))
        .unwrap(),
    );
    let Executor =
        TerminalJobExecutor::New(Tools, Execution, &Terminal, Root.join("holders")).unwrap();
    let mut Config = Config();
    Config.Terminal = Some(Terminal);
    JobManager::New(Store.clone(), Config, vec![Arc::new(Executor)]).unwrap()
}

async fn Terminal(
    Store: &Store,
    Manager: &Arc<JobManager>,
    Context: &SessionContext,
    Script: &str,
) -> String {
    let Accepted = Submit(Manager, Store, Context, "Terminal", "Terminal", json!({"Command":{"Program":"bash","Arguments":["-c",Script]},"Size":{"Rows":24,"Columns":80}})).await;
    let Id = Accepted.Content["JobId"].as_str().unwrap().to_owned();
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            if Manager.Observe("Session", &Id, "0").await.is_ok() {
                break;
            }
            let Job = Store.Job("Session", &Id).await.unwrap();
            assert!(
                matches!(Job.Summary.State, JobState::Queued | JobState::Running),
                "{Job:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    Id
}

fn Input(Sequence: &str, Data: &str) -> JobInteractionRequest {
    JobInteractionRequest {
        Sequence: Sequence.into(),
        Operation: json!({"Kind":"Input","Data":Data}),
    }
}

async fn Interact(
    Manager: &JobManager,
    Id: &str,
    Request: &JobInteractionRequest,
) -> JobInteractionReceipt {
    let Preview = Manager
        .PrepareInteraction("Session", Id, Request)
        .await
        .unwrap();
    Manager
        .InteractPrepared("Session", Id, "Operator", Request, &Preview)
        .await
        .unwrap()
}

#[tokio::test]
async fn TerminalAdoptionKeepsIdentityAndDoesNotRepeatCommandsOrInput() {
    let Root = tempfile::tempdir().unwrap();
    let Store = Store::Open(&Root.path().join("data")).await.unwrap();
    let Context = Context(&Store).await;
    let Manager = TerminalManager(&Store, Root.path(), 25);
    let Id = Terminal(&Store, &Manager, &Context, "printf 'start\\n' >> started; read -r value; printf '%s\\n' \"$value\" >> inputs; read -r next; stty size; printf '%s\\n' \"$next\"").await;
    let Original = Store.JobBinding("Session", &Id).await.unwrap().unwrap();
    let First = Input("1", "5pif5pyICg==");
    let Receipt = Interact(&Manager, &Id, &First).await;
    Manager.Stop().await;
    WaitJob(&Store, &Id, JobState::ReconcileRequired).await;
    let Manager = TerminalManager(&Store, Root.path(), 25);
    Store.Recover().await.unwrap();
    Manager.RecoverBindings().await.unwrap();
    assert_eq!(
        Store.JobBinding("Session", &Id).await.unwrap().unwrap(),
        Original
    );
    assert_eq!(Interact(&Manager, &Id, &First).await, Receipt);
    let Resize = JobInteractionRequest {
        Sequence: "2".into(),
        Operation: json!({"Kind":"Resize","Size":{"Rows":41,"Columns":99}}),
    };
    Interact(&Manager, &Id, &Resize).await;
    Interact(&Manager, &Id, &Input("3", "ZG9uZQo=")).await;
    let Completed = WaitJob(&Store, &Id, JobState::Completed).await;
    assert!(
        Completed.Outcome.unwrap().Content["Text"]
            .as_str()
            .unwrap()
            .contains("41 99")
    );
    assert_eq!(
        std::fs::read_to_string(Root.path().join("work/started")).unwrap(),
        "start\n"
    );
    assert_eq!(
        std::fs::read_to_string(Root.path().join("work/inputs")).unwrap(),
        "星月\n"
    );
    Manager.Stop().await;
}

#[tokio::test]
async fn PendingInputCanRecoverItsReceiptButCannotAdvanceOrChange() {
    let Root = tempfile::tempdir().unwrap();
    let Store = Store::Open(&Root.path().join("data")).await.unwrap();
    let Context = Context(&Store).await;
    let Manager = TerminalManager(&Store, Root.path(), 20);
    let Id = Terminal(
        &Store,
        &Manager,
        &Context,
        "read -r line; printf '%s\\n' \"$line\" >> inputs; read -r next",
    )
    .await;
    let Request = Input("1", "b25jZQo=");
    let Preview = Manager
        .PrepareInteraction("Session", &Id, &Request)
        .await
        .unwrap();
    let ToolPreview::JobInteraction(ref Prepared) = Preview else {
        panic!()
    };
    assert!(
        Store
            .BeginJobInteraction("Session", "Operator", Prepared)
            .await
            .unwrap()
            .is_none()
    );
    // Simulate loss after holder acceptance but before committing the Store receipt.
    let Binding = Store.JobBinding("Session", &Id).await.unwrap().unwrap();
    let Identity =
        serde_json::from_value(Binding.Value["Launch"]["Ticket"]["Identity"].clone()).unwrap();
    let Client = ArmillaryTools::Pty::PtyClient::New(
        Path::new(Binding.Value["Directory"].as_str().unwrap()),
        Identity,
    );
    Client
        .Request(
            serde_json::from_value(json!({"Kind":"Input","Sequence":"1","Data":"b25jZQo="}))
                .unwrap(),
        )
        .await
        .unwrap();
    let Next = Input("2", "dHdvCg==");
    let NextPreview = Manager
        .PrepareInteraction("Session", &Id, &Next)
        .await
        .unwrap();
    assert_eq!(
        Manager
            .InteractPrepared("Session", &Id, "Operator", &Next, &NextPreview)
            .await
            .unwrap_err()
            .Code,
        "Job.InteractionPending"
    );
    let Changed = Input("1", "Y2hhbmdlZAo=");
    assert_eq!(
        Manager
            .InteractPrepared("Session", &Id, "Operator", &Changed, &Preview)
            .await
            .unwrap_err()
            .Code,
        "Job.PreviewChanged"
    );
    let Recovered = Manager
        .InteractPrepared("Session", &Id, "Operator", &Request, &Preview)
        .await
        .unwrap();
    assert_eq!(Interact(&Manager, &Id, &Request).await, Recovered);
    assert!(
        Manager
            .PrepareInteraction("anotherSession", &Id, &Request)
            .await
            .is_err()
    );
    Manager.Cancel("Session", &Id).await.unwrap();
    WaitJob(&Store, &Id, JobState::Cancelled).await;
    assert_eq!(
        std::fs::read_to_string(Root.path().join("work/inputs")).unwrap(),
        "once\n"
    );
    Manager.Stop().await;
}

// The ticket clock starts before holder verification and sandbox startup.
// Leave room for both and an in-flight read before detaching under load.
const RecoverySeconds: u64 = 10;

#[tokio::test]
async fn MissingHolderIsReconciledAndDoesNotLaunchAgain() {
    let Root = tempfile::tempdir().unwrap();
    let Store = Store::Open(&Root.path().join("data")).await.unwrap();
    let Context = Context(&Store).await;
    let Manager = TerminalManager(&Store, Root.path(), RecoverySeconds);
    let Id = Terminal(
        &Store,
        &Manager,
        &Context,
        "printf 'start\\n' >> started; sleep 20",
    )
    .await;
    Manager.Stop().await;
    std::fs::remove_file(Root.path().join("holders").join(&Id).join("holder.sock")).unwrap();
    let Manager = TerminalManager(&Store, Root.path(), RecoverySeconds);
    Store.Recover().await.unwrap();
    Manager.RecoverBindings().await.unwrap();
    assert_eq!(
        Store.Job("Session", &Id).await.unwrap().Summary.State,
        JobState::ReconcileRequired
    );
    assert_eq!(
        std::fs::read_to_string(Root.path().join("work/started")).unwrap(),
        "start\n"
    );
    Manager.Stop().await;
}

#[tokio::test]
async fn AdoptionDoesNotRenewDeadlineAndClosedOwnerCannotRetryPendingInput() {
    let Root = tempfile::tempdir().unwrap();
    let Store = Store::Open(&Root.path().join("data")).await.unwrap();
    let Context = Context(&Store).await;
    let Manager = TerminalManager(&Store, Root.path(), RecoverySeconds);
    let Id = Terminal(&Store, &Manager, &Context, "read -r line; sleep 20").await;
    let Request = Input("1", "dGVzdAo=");
    let Preview = Manager
        .PrepareInteraction("Session", &Id, &Request)
        .await
        .unwrap();
    let ToolPreview::JobInteraction(ref Prepared) = Preview else {
        panic!()
    };
    Store
        .BeginJobInteraction("Session", "Operator", Prepared)
        .await
        .unwrap();
    Manager.Stop().await;
    let Deadline = Store
        .JobBinding("Session", &Id)
        .await
        .unwrap()
        .unwrap()
        .ExpiresAt;
    let Manager = TerminalManager(&Store, Root.path(), RecoverySeconds);
    Store.Recover().await.unwrap();
    Manager.RecoverBindings().await.unwrap();
    assert_eq!(
        Store
            .JobBinding("Session", &Id)
            .await
            .unwrap()
            .unwrap()
            .ExpiresAt,
        Deadline
    );
    Store
        .SetSessionState("Session", SessionState::Closing)
        .await
        .unwrap();
    assert_eq!(
        Manager
            .InteractPrepared("Session", &Id, "Operator", &Request, &Preview)
            .await
            .unwrap_err()
            .Code,
        "Job.InteractionPending"
    );
    Manager.Cancel("Session", &Id).await.unwrap();
    let Ended = WaitJob(&Store, &Id, JobState::Cancelled).await;
    assert_eq!(Ended.Outcome.unwrap().Content["State"], "Cancelled");
    Manager.Stop().await;
}

#[tokio::test]
async fn DetachedTerminalExpiresAtItsOriginalDeadline() {
    let Root = tempfile::tempdir().unwrap();
    let Store = Store::Open(&Root.path().join("data")).await.unwrap();
    let Context = Context(&Store).await;
    let Manager = TerminalManager(&Store, Root.path(), RecoverySeconds);
    let Id = Terminal(&Store, &Manager, &Context, "sleep 20; touch escaped").await;
    let Original = Store.JobBinding("Session", &Id).await.unwrap().unwrap();
    Manager.Stop().await;
    assert_eq!(
        Store.Job("Session", &Id).await.unwrap().Summary.State,
        JobState::ReconcileRequired
    );
    tokio::time::sleep(Duration::from_secs(2)).await;
    let Manager = TerminalManager(&Store, Root.path(), RecoverySeconds);
    Store.Recover().await.unwrap();
    Manager.RecoverBindings().await.unwrap();
    assert_eq!(
        Store.JobBinding("Session", &Id).await.unwrap().unwrap(),
        Original
    );
    let Ended = WaitJob(&Store, &Id, JobState::Failed).await;
    assert_eq!(Ended.Outcome.unwrap().Content["State"], "TimedOut");
    // Measure settlement, independent of when the test task next gets CPU time.
    let Settled = chrono::DateTime::parse_from_rfc3339(&Ended.Summary.UpdatedAt).unwrap();
    let Late = Settled.timestamp_millis() - Original.ExpiresAt as i64;
    assert!(
        (0..2000).contains(&Late),
        "settled {Late} ms after original expiry"
    );
    assert!(!Root.path().join("work/escaped").exists());
    Manager.Stop().await;
}

#[tokio::test]
async fn TerminalIsAdoptedAfterTheHostProcessExits() {
    const Env: &str = "ARMILLARY_TERMINAL_CRASH_TEST";
    if let Some(Root) = std::env::var_os(Env) {
        let Root = std::path::PathBuf::from(Root);
        let Store = Store::Open(&Root.join("data")).await.unwrap();
        let Context = Context(&Store).await;
        let Manager = TerminalManager(&Store, &Root, 20);
        Terminal(
            &Store,
            &Manager,
            &Context,
            "printf 'start\\n' >> started; read -r line; printf '%s\\n' \"$line\"",
        )
        .await;
        std::process::exit(0);
    }
    let Root = tempfile::tempdir().unwrap();
    let Status = tokio::process::Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("Interactions::TerminalIsAdoptedAfterTheHostProcessExits")
        .arg("--nocapture")
        .env(Env, Root.path())
        .status()
        .await
        .unwrap();
    assert!(Status.success());
    let Store = Store::Open(&Root.path().join("data")).await.unwrap();
    Store.Recover().await.unwrap();
    let Job = Store.Jobs("Session", None).await.unwrap().Items.remove(0);
    assert_eq!(Job.State, JobState::ReconcileRequired);
    let Manager = TerminalManager(&Store, Root.path(), 20);
    Manager.RecoverBindings().await.unwrap();
    Interact(&Manager, &Job.Id, &Input("1", "cmVjb3ZlcmVkCg==")).await;
    let Completed = WaitJob(&Store, &Job.Id, JobState::Completed).await;
    assert!(
        Completed.Outcome.unwrap().Content["Text"]
            .as_str()
            .unwrap()
            .contains("recovered")
    );
    assert_eq!(
        std::fs::read_to_string(Root.path().join("work/started")).unwrap(),
        "start\n"
    );
    Manager.Stop().await;
}

#[tokio::test]
async fn InputReceiptAndAgentResultCommitOrRollBackTogether() {
    let Root = tempfile::tempdir().unwrap();
    let Store = Store::Open(&Root.path().join("data")).await.unwrap();
    let Context = Context(&Store).await;
    let Manager = TerminalManager(&Store, Root.path(), 20);
    let Id = Terminal(&Store, &Manager, &Context, "read -r line; sleep 20").await;
    let Request = Input("1", "b25jZQo=");
    let Preview = Manager
        .PrepareInteraction("Session", &Id, &Request)
        .await
        .unwrap();
    let ToolPreview::JobInteraction(ref Prepared) = Preview else {
        panic!()
    };
    let Call = ToolCall {
        Id: "inputCall".into(),
        Name: "InteractJob".into(),
        Arguments: json!({"JobId":Id,"Request":Request}),
    };
    Store
        .BeginJobInteraction("Session", "Agent", Prepared)
        .await
        .unwrap();
    let Receipt = JobInteractionReceipt {
        Preview: Preview.clone(),
        Value: json!({"confirmed":true}),
    };
    assert_eq!(
        Store
            .FinishJobInteraction("Agent", &Receipt, Some((&Context, &Call)))
            .await
            .unwrap_err()
            .Code,
        "Tool.MissingIntent"
    );
    let Next = Manager
        .PrepareInteraction("Session", &Id, &Input("2", "YQo="))
        .await
        .unwrap();
    let ToolPreview::JobInteraction(Next) = Next else {
        panic!()
    };
    assert_eq!(
        Store
            .BeginJobInteraction("Session", "Agent", &Next)
            .await
            .unwrap_err()
            .Code,
        "Job.InteractionPending"
    );
    let Journal = Store.Journal("Session", &Context.RunId);
    Journal
        .AppendMessage(&Message {
            Id: "inputMessage".into(),
            Role: "Assistant".into(),
            Native: None,
            Skill: None,
            Source: None,
            Blocks: vec![ContentBlock {
                Kind: "ToolCall".into(),
                ToolCall: Some(Call.clone()),
                Text: None,
                ToolResult: None,
                Artifact: None,
                NativeTool: None,
            }],
        })
        .await
        .unwrap();
    Journal
        .BeginPreparedCall(
            &Call,
            &SideEffect::Reconcile,
            Some(&Preview),
            &ArmillaryServerPorts::ToolAttributePolicy::Plain("InteractJob"),
        )
        .await
        .unwrap();
    Store
        .FinishJobInteraction("Agent", &Receipt, Some((&Context, &Call)))
        .await
        .unwrap();
    assert_eq!(
        Journal.SavedCall(&Call).await.unwrap(),
        Some(ArmillaryServerPorts::JobInteractionResult(
            &Call,
            Receipt.clone()
        ))
    );
    assert_eq!(
        Store
            .BeginJobInteraction("Session", "Agent", Prepared)
            .await
            .unwrap(),
        Some(Receipt)
    );
    Manager.Cancel("Session", &Id).await.unwrap();
    WaitJob(&Store, &Id, JobState::Cancelled).await;
    Manager.Stop().await;
}

#[tokio::test]
async fn RecipesCannotExposeTerminalInputWithoutApproval() {
    let Root = tempfile::tempdir().unwrap();
    let Workspace = Root.path().join("work");
    std::fs::create_dir(&Workspace).unwrap();
    let Store = Store::Open(&Root.path().join("data")).await.unwrap();
    Context(&Store).await;
    for (Id, Approvals) in [("unguarded", vec![]), ("guarded", vec!["InteractJob"])] {
        Store.PublishConfig("Recipes", 0, json!({"Id":Id,"Revision":1,"ModelRoute":{"Id":"b"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["InteractJob"],"RequireApproval":Approvals},"Budget":{"MaxTurns":4,"MaxOutputTokens":4096,"TimeoutSeconds":20}})).await.unwrap();
    }
    Store.Close().await;
    let Holder = Executable(std::env::var_os("ARMILLARY_PTY_TEST_HOLDER").unwrap());
    let Config = serde_json::from_value(json!({"DataDir":Root.path().join("data"),"Workspaces":{"work":Workspace},"ReadDescription":"Read",
        "Execution":{"Driver":"Bubblewrap","Launcher":Executable("/usr/bin/bwrap"),"Programs":{"bash":Executable("/usr/bin/bash")},"Description":"Execute","TimeoutSeconds":20,"OutputLimitBytes":4096},
        "Jobs":{"MaxConcurrent":1,"MaxActivePerSession":4,"Descriptions":{"StartJob":"Start","GetJob":"Get","CancelJob":"Cancel"},"Terminal":{"Holder":Holder,"InteractionDescription":"Approved input"}}
    })).unwrap();
    let Host = ArmillaryServerCore::Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    assert!(Host.Meta().Features.contains(&"TerminalJobs".into()));
    let Request = |Id: &str| SessionCreate {
        Anonymous: None,
        ApprovalMode: None,
        Worktree: None,
        Model: None,
        Controls: None,
        Recipe: VersionRef {
            Id: Id.into(),
            Revision: 1,
        }
        .into(),
        WorkspaceId: "work".into(),
    };
    assert_eq!(
        Host.CreateSession(
            &ArmillaryServerCore::Caller::LocalOwner,
            Request("unguarded")
        )
        .await
        .unwrap_err()
        .Code,
        "Permission.JobApproval"
    );
    assert!(
        Host.CreateSession(&ArmillaryServerCore::Caller::LocalOwner, Request("guarded"))
            .await
            .is_ok()
    );
    Host.Stop().await;
}

#[tokio::test]
async fn CancelledRunRejectsInputBeforeItsJobControlReceivesCancellation() {
    let Root = tempfile::tempdir().unwrap();
    let Store = Store::Open(&Root.path().join("data")).await.unwrap();
    let Context = Context(&Store).await;
    let Manager = TerminalManager(&Store, Root.path(), 10);
    let Id = Terminal(&Store, &Manager, &Context, "read -r line; touch unexpected").await;
    Store
        .Journal("Session", &Context.RunId)
        .Transition(RunState::Cancelled, None)
        .await
        .unwrap();
    let Request = Input("1", "dGVzdAo=");
    let Preview = Manager
        .PrepareInteraction("Session", &Id, &Request)
        .await
        .unwrap();
    assert_eq!(
        Manager
            .InteractPrepared("Session", &Id, "Operator", &Request, &Preview)
            .await
            .unwrap_err()
            .Code,
        "Job.InteractionConflict"
    );
    Manager.Cancel("Session", &Id).await.unwrap();
    WaitJob(&Store, &Id, JobState::Cancelled).await;
    assert!(!Root.path().join("work/unexpected").exists());
    Manager.Stop().await;
}

/// A systemd `control-group` stop kills every process the Host started. A
/// supervised holder belongs to the supervisor instead and is adopted afterwards.
#[tokio::test]
async fn SupervisedTerminalSurvivesKillingTheHostProcessGroup() {
    const Env: &str = "ARMILLARY_TERMINAL_GROUP_TEST";
    if let Some(Value) = std::env::var_os(Env) {
        let Value = Value.into_string().unwrap();
        let (Mode, Root) = Value.split_once(':').unwrap();
        let Root = std::path::PathBuf::from(Root);
        let Store = Store::Open(&Root.join("data")).await.unwrap();
        let Context = Context(&Store).await;
        let Manager = TerminalManagerWith(&Store, &Root, 20, Mode == "supervised");
        Terminal(
            &Store,
            &Manager,
            &Context,
            "printf 'start\\n' >> started; read -r line; printf '%s\\n' \"$line\"",
        )
        .await;
        std::process::exit(0);
    }
    for Supervised in [true, false] {
        let Base = tempfile::tempdir().unwrap();
        // Beyond the socket address limit: <root>/holders/<job>/holder.sock.
        let Root = Base.path().join("r".repeat(100));
        std::fs::create_dir(&Root).unwrap();
        let Holder = std::env::var_os("ARMILLARY_PTY_TEST_HOLDER").unwrap();
        let mut Supervisor = Supervised.then(|| {
            std::process::Command::new(&Holder)
                .arg("supervise")
                .arg("--root")
                .arg(Root.join("holders"))
                .process_group(0)
                .spawn()
                .unwrap()
        });
        if Supervised {
            tokio::time::timeout(Duration::from_secs(5), async {
                while !Root.join("holders/supervisor.sock").exists() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
        }
        let Mode = if Supervised { "supervised" } else { "direct" };
        let mut Host = tokio::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("Interactions::SupervisedTerminalSurvivesKillingTheHostProcessGroup")
            .arg("--nocapture")
            .env(Env, format!("{Mode}:{}", Root.display()))
            .process_group(0)
            .spawn()
            .unwrap();
        let Group =
            rustix::process::Pid::from_raw(i32::try_from(Host.id().unwrap()).unwrap()).unwrap();
        // Signal only the Host's own new group: never 1 (every process) or this test's group.
        assert!(Group.as_raw_nonzero().get() > 1);
        assert_ne!(Group, rustix::process::getpgrp());
        assert!(Host.wait().await.unwrap().success());
        // Whatever the Host left in its process group is stopped with it. An empty
        // group (the supervised case) has nothing to signal.
        let _ = rustix::process::kill_process_group(Group, rustix::process::Signal::KILL);
        tokio::time::sleep(Duration::from_millis(300)).await;
        let Store = Store::Open(&Root.join("data")).await.unwrap();
        Store.Recover().await.unwrap();
        let Job = Store.Jobs("Session", None).await.unwrap().Items.remove(0);
        assert_eq!(Job.State, JobState::ReconcileRequired);
        let Manager = TerminalManagerWith(&Store, &Root, 20, Supervised);
        Manager.RecoverBindings().await.unwrap();
        if Supervised {
            Interact(&Manager, &Job.Id, &Input("1", "cmVjb3ZlcmVkCg==")).await;
            let Completed = WaitJob(&Store, &Job.Id, JobState::Completed).await;
            assert!(
                Completed.Outcome.unwrap().Content["Text"]
                    .as_str()
                    .unwrap()
                    .contains("recovered")
            );
        } else {
            assert_eq!(
                Store.Job("Session", &Job.Id).await.unwrap().Summary.State,
                JobState::ReconcileRequired
            );
        }
        assert_eq!(
            std::fs::read_to_string(Root.join("work/started")).unwrap(),
            "start\n"
        );
        Manager.Stop().await;
        if let Some(Supervisor) = Supervisor.as_mut() {
            let _ = Supervisor.kill();
            let _ = Supervisor.wait();
        }
    }
}
