#[path = "../../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryProtocol::*;
use ArmillaryServerCore::{JobConfig, JobManager};
use ArmillaryServerPorts::{
    Control, Fault, JobExecutor, JobExecutorSpec, JobOutput, Result, RunJournal, SessionContext,
    ToolJournal, TranscriptJournal,
};
use ArmillaryStore::Store;
use async_trait::async_trait;
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::Semaphore;
#[path = "Jobs/Interactions.rs"]
mod Interactions;
#[path = "Jobs/Notices.rs"]
mod Notices;
#[path = "Jobs/ResourceRecovery.rs"]
mod ResourceRecovery;

struct Fixture {
    Release: Semaphore,
    Started: Semaphore,
}
#[async_trait]
impl JobExecutor for Fixture {
    fn Specification(&self) -> JobExecutorSpec {
        JobExecutorSpec {
            Kind: "Fixture".into(),
            InputSchema: json!({"type":"object","additionalProperties":false}),
            ImplementationDigest: "fixture-v1".into(),
        }
    }
    async fn Prepare(&self, _: &SessionContext, Input: &Value) -> Result<JobPlan> {
        Ok(JobPlan {
            Kind: "Fixture".into(),
            ExecutorDigest: "fixture-v1".into(),
            Input: Input.clone(),
            Prepared: json!({"fixture":true}),
            SideEffect: SideEffect::None,
            TimeoutSeconds: 10,
            OutputLimitBytes: 1024,
        })
    }
    async fn Execute(
        &self,
        Context: &ArmillaryServerPorts::JobContext,
        _: &JobPlan,
        Output: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        Output.Append("Stdout", "星月 fixture\n", false).await?;
        self.Started.add_permits(1);
        tokio::select! {Permit=self.Release.acquire()=>Permit.unwrap().forget(),_=Context.Control.Cancel.cancelled()=>return Err(Fault::Cancelled())};
        Ok(JobOutcome {
            Content: json!({"Finished":true}),
            IsError: false,
            Artifacts: vec![],
            Receipt: None,
        })
    }
}
fn Config() -> JobConfig {
    JobConfig {
        MaxConcurrent: 1,
        CapabilityDescription: None,
        WorkflowDescription: None,
        DeviceDescription: None,
        TransferDescription: None,
        ListDevicesDescription: None,
        ListPhonesDescription: None,
        PhoneReadouts: Vec::new(),
        Terminal: None,
        MaxActivePerSession: 4,
        MaxRunningPerSession: None,
        MaxRunningPerPrincipal: None,
        Descriptions: ["StartJob", "GetJob", "CancelJob"]
            .map(|Name| (Name.into(), format!("Configured {Name}")))
            .into(),
    }
}
async fn Context(Store: &Store) -> SessionContext {
    for (Kind, Body) in [
        (
            "Instances",
            json!({"Id":"i","Revision":1,"Driver":"vLLM","Endpoint":"http://127.0.0.1:1","ResourceGroup":"g","MaxConcurrency":1,"Parameters":{"ContextMeter":"Utf8Estimate"}}),
        ),
        (
            "Bindings",
            json!({"Id":"b","Revision":1,"Instance":{"Id":"i"},"ProviderModel":"Fixture","ContextTokens":8192,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}}),
        ),
        (
            "Recipes",
            json!({"Id":"r","Revision":1,"ModelRoute":{"Id":"b"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["StartJob"],"RequireApproval":["StartJob"]},"Budget":{"MaxTurns":4,"MaxOutputTokens":4096,"TimeoutSeconds":20}}),
        ),
    ] {
        if Kind == "Recipes" {
            crate::ModelRoutes::Single(Store, "b", 1).await;
        }
        Store.PublishConfig(Kind, 0, Body).await.unwrap();
    }
    let Snapshot = Store
        .Resolve(
            &VersionRef {
                Id: "r".into(),
                Revision: 1,
            },
            &BTreeMap::new(),
        )
        .await
        .unwrap();
    Store
        .CreateSession(
            "Session",
            "work",
            &Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let (Run, _) = Store
        .AcceptRun(
            "Session",
            "Once",
            &RunRequest {
                TimeZone: None,
                CompactionWindow: None,
                Controls: None,
                Compaction: None,
                Skill: None,
                Workflow: None,
                Input: "start".into(),
                AttemptOf: None,
                Driven: None,
                Attachments: None,
            },
        )
        .await
        .unwrap();
    Store
        .Journal("Session", &Run.Id)
        .Transition(RunState::Running, None)
        .await
        .unwrap();
    SessionContext {
        WorktreeId: None,
        ModelTools: Default::default(),
        GatewaySelection: None,
        ModelControls: None,
        SessionId: "Session".into(),
        RunId: Run.Id,
        WorkspaceId: "work".into(),
        Snapshot,
        Control: Arc::new(Control::default()),
    }
}
async fn Submit(
    Manager: &Arc<JobManager>,
    Store: &Store,
    Context: &SessionContext,
    CallId: &str,
    Kind: &str,
    Input: Value,
) -> ToolResult {
    let Request = JobSubmitRequest {
        Kind: Kind.into(),
        Input,
    };
    let Preview = Manager.Prepare(Context, &Request).await.unwrap();
    let Call = ToolCall {
        Id: CallId.into(),
        Name: "StartJob".into(),
        Arguments: json!(Request),
    };
    let Journal = Store.Journal(&Context.SessionId, &Context.RunId);
    Journal
        .AppendMessage(&Message {
            Native: None,
            Skill: None,
            Source: None,
            Id: format!("message-{CallId}"),
            Role: "Assistant".into(),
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
            &SideEffect::Idempotent,
            Some(&Preview),
            &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Call.Name),
        )
        .await
        .unwrap();
    let Result = Manager.Submit(Context, &Call, &Preview).await.unwrap();
    // Runtime's later write is idempotent, including the submission receipt.
    Journal.RecordCallResult(&Result).await.unwrap();
    assert_eq!(
        Manager.Submit(Context, &Call, &Preview).await.unwrap(),
        Result
    );
    Result
}
async fn WaitJob(Store: &Store, Id: &str, State: JobState) -> JobView {
    let mut Last = None;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let Job = Store.Job("Session", Id).await.unwrap();
            if Job.Summary.State == State {
                return Job;
            }
            Last = Some((Job.Summary.State, Job.Error.map(|Error| Error.Code)));
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("Job {Id} expected {State:?}, last state and error code {Last:?}"))
}

#[tokio::test]
async fn QueuedInputWaitsForCancelledParentJobsToSettle() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Context = Context(&Store).await;
    let Executor = Arc::new(Fixture {
        Release: Semaphore::new(0),
        Started: Semaphore::new(0),
    });
    let Manager = JobManager::New(Store.clone(), Config(), vec![Executor.clone()]).unwrap();
    Submit(&Manager, &Store, &Context, "Job", "Fixture", json!({})).await;
    Executor.Started.acquire().await.unwrap().forget();
    Store
        .Journal("Session", &Context.RunId)
        .Transition(RunState::Cancelled, None)
        .await
        .unwrap();
    let Input = Store
        .EnqueueInput(
            "Session",
            "Queued",
            &SessionInputRequest {
                TimeZone: None,
                CompactionWindow: None,
                Skill: None,
                Input: "replacement".into(),
                WhenOnline: None,
                Priority: InputPriority::Now,
                Attachments: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        Store
            .AcceptInputBatch("Session", std::slice::from_ref(&Input))
            .await
            .unwrap_err()
            .Code,
        "Input.Settling"
    );
    assert_eq!(
        Store.Input("Session", &Input.Id).await.unwrap().State,
        InputState::Pending
    );
    let Job = Store.Jobs("Session", None).await.unwrap().Items.remove(0);
    Manager.Cancel("Session", &Job.Id).await.unwrap();
    WaitJob(&Store, &Job.Id, JobState::Cancelled).await;
    let (Run, Accepted) = Store
        .AcceptInputBatch("Session", std::slice::from_ref(&Input))
        .await
        .unwrap();
    assert!(Accepted);
    assert_eq!(
        Store
            .Input("Session", &Input.Id)
            .await
            .unwrap()
            .RunId
            .as_deref(),
        Some(Run.Id.as_str())
    );
    Manager.Stop().await;
}
#[tokio::test]
async fn GenericJobSurvivesParentCompletionAndKeepsAcceptanceSeparate() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Context = Context(&Store).await;
    let Executor = Arc::new(Fixture {
        Release: Semaphore::new(0),
        Started: Semaphore::new(0),
    });
    let Manager = JobManager::New(Store.clone(), Config(), vec![Executor.clone()]).unwrap();
    assert!(
        Manager
            .Prepare(
                &Context,
                &JobSubmitRequest {
                    Kind: "Unknown".into(),
                    Input: json!({})
                }
            )
            .await
            .is_err()
    );
    let Result = Submit(&Manager, &Store, &Context, "First", "Fixture", json!({})).await;
    let Id = Result.Content["JobId"].as_str().unwrap();
    Executor.Started.acquire().await.unwrap().forget();
    let Running = Store.Job("Session", Id).await.unwrap();
    assert!(Running.Outcome.is_none());
    assert_eq!(Running.Summary.State, JobState::Running);
    ValidateDocument("JobView", &json!(Running)).unwrap();
    assert!(Store.Job("another-session", Id).await.is_err());
    Store
        .Journal("Session", &Context.RunId)
        .FinishCall(&Result)
        .await
        .unwrap();
    Store
        .Journal("Session", &Context.RunId)
        .Transition(RunState::Completed, None)
        .await
        .unwrap();
    assert_eq!(
        Store.Job("Session", Id).await.unwrap().Summary.State,
        JobState::Running
    );
    let Output = Store.JobOutput("Session", Id, 0).await.unwrap();
    assert_eq!(Output.Entries[0].Text, "星月 fixture\n");
    assert!(!Output.Complete);
    Executor.Release.add_permits(1);
    let Complete = WaitJob(&Store, Id, JobState::Completed).await;
    assert!(Complete.Outcome.is_some());
    assert!(Store.JobOutput("Session", Id, 1).await.unwrap().Complete);
    let Snapshot = Store.Snapshot("Session").await.unwrap();
    assert_eq!(Snapshot["Jobs"][0]["Id"], Id);
    let Events = Store.Events("Session", 0, 256).await.unwrap();
    for Event in Events {
        ValidateDocument("Event", &json!(Event)).unwrap();
    }
    Manager.Stop().await;
}
#[tokio::test]
async fn QueuedCancellationPauseCapacityAndShutdownAreOwned() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Context = Context(&Store).await;
    let Executor = Arc::new(Fixture {
        Release: Semaphore::new(0),
        Started: Semaphore::new(0),
    });
    let Manager = JobManager::New(Store.clone(), Config(), vec![Executor.clone()]).unwrap();
    let FirstResult = Submit(&Manager, &Store, &Context, "a", "Fixture", json!({})).await;
    let FirstJob = FirstResult.Content["JobId"].as_str().unwrap();
    Executor.Started.acquire().await.unwrap().forget();
    let SecondResult = Submit(&Manager, &Store, &Context, "b", "Fixture", json!({})).await;
    let SecondJob = SecondResult.Content["JobId"].as_str().unwrap();
    assert_eq!(
        Store.Job("Session", SecondJob).await.unwrap().Summary.State,
        JobState::Queued
    );
    assert_eq!(
        Manager
            .Cancel("Session", SecondJob)
            .await
            .unwrap()
            .Summary
            .State,
        JobState::Cancelled
    );
    let ThirdResult = Submit(&Manager, &Store, &Context, "c", "Fixture", json!({})).await;
    let ThirdJob = ThirdResult.Content["JobId"].as_str().unwrap();
    Store
        .SetSessionState("Session", SessionState::Paused)
        .await
        .unwrap();
    Executor.Release.add_permits(1);
    WaitJob(&Store, FirstJob, JobState::Completed).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        Store.Job("Session", ThirdJob).await.unwrap().Summary.State,
        JobState::Queued
    );
    Store
        .SetSessionState("Session", SessionState::Active)
        .await
        .unwrap();
    Executor.Started.acquire().await.unwrap().forget();
    Manager.Cancel("Session", ThirdJob).await.unwrap();
    WaitJob(&Store, ThirdJob, JobState::Cancelled).await;
    let FourthResult = Submit(&Manager, &Store, &Context, "d", "Fixture", json!({})).await;
    let FourthJob = FourthResult.Content["JobId"].as_str().unwrap();
    Executor.Started.acquire().await.unwrap().forget();
    Manager.Stop().await;
    WaitJob(&Store, FourthJob, JobState::Cancelled).await;
    assert!(Store.ActiveJobs(None, None).await.unwrap().is_empty());
}

#[tokio::test]
async fn BoundedOutputRecoveryReconciliationAndNoReplay() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Context = Context(&Store).await;
    let Plan = JobPlan {
        Kind: "Fixture".into(),
        ExecutorDigest: "fixture-v1".into(),
        Input: json!({}),
        Prepared: json!({}),
        SideEffect: SideEffect::Reconcile,
        TimeoutSeconds: 10,
        OutputLimitBytes: 65536,
    };
    let Preview = ArmillaryServerPorts::JobPreview(Plan);
    let ToolPreview::Job(JobPreview) = &Preview else {
        unreachable!()
    };
    let Call = ToolCall {
        Id: "Unknown".into(),
        Name: "StartJob".into(),
        Arguments: json!({"Kind":"Fixture","Input":{}}),
    };
    let Journal = Store.Journal("Session", &Context.RunId);
    Journal
        .BeginPreparedCall(
            &Call,
            &SideEffect::Idempotent,
            Some(&Preview),
            &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Call.Name),
        )
        .await
        .unwrap();
    let (Job, Receipt, _) = Store
        .AcceptRegisteredJob(
            &Context,
            &Call,
            JobPreview,
            2,
            ArmillaryServerPorts::ExecutionClass::Task,
        )
        .await
        .unwrap();
    let Id = &Job.Summary.Id;
    Store.StartJob("Session", Id).await.unwrap();
    for _ in 0..300 {
        Store
            .AppendJobOutput(
                "Session",
                Id,
                "Stdout",
                "星\u{0000}".repeat(1024).as_str(),
                false,
            )
            .await
            .unwrap();
    }
    let mut Cursor = 0;
    let mut Length = 0;
    loop {
        let Page = Store.JobOutput("Session", Id, Cursor).await.unwrap();
        ValidateDocument("JobOutputPage", &json!(Page)).unwrap();
        assert!(Page.Truncated);
        assert!(
            ArmillaryServerPorts::StableJson::ToVec(&Page)
                .unwrap()
                .len()
                < 66000
        );
        Length += Page
            .Entries
            .iter()
            .map(|Entry| Entry.Text.len())
            .sum::<usize>();
        Cursor = Page.NextCursor.parse().unwrap();
        if !Page.HasMore {
            break;
        }
    }
    assert!(Length <= 393216);
    assert!(Cursor <= 256);
    Journal.FinishCall(&Receipt).await.unwrap();
    Journal.Transition(RunState::Completed, None).await.unwrap();
    Store.Close().await;
    let Recovered = Store::Open(Dir.path()).await.unwrap();
    Recovered.Recover().await.unwrap();
    let Job = Recovered.Job("Session", Id).await.unwrap();
    assert_eq!(Job.Summary.State, JobState::ReconcileRequired);
    ValidateDocument("JobView", &json!(Job)).unwrap();
    assert_eq!(
        Recovered
            .AcceptRun(
                "Session",
                "new",
                &RunRequest {
                    TimeZone: None,
                    CompactionWindow: None,
                    Controls: None,
                    Compaction: None,
                    Skill: None,
                    Workflow: None,
                    Input: "Next".into(),
                    AttemptOf: None,
                    Driven: None,
                    Attachments: None,
                }
            )
            .await
            .unwrap_err()
            .Code,
        "Job.ReconcileRequired"
    );
    assert!(!Recovered.StartJob("Session", Id).await.unwrap());
    Recovered
        .ReconcileJob(
            "Session",
            Id,
            &JobReconcileRequest {
                Outcome: JobOutcome {
                    Content: json!({"observed":"fixture effect checked"}),
                    IsError: false,
                    Artifacts: vec![],
                    Receipt: None,
                },
                Note: "Verified existing state; did not execute again".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        Recovered.Run(&Context.RunId).await.unwrap().State,
        RunState::Completed
    );
    Recovered
        .AcceptRun(
            "Session",
            "new",
            &RunRequest {
                TimeZone: None,
                CompactionWindow: None,
                Controls: None,
                Compaction: None,
                Skill: None,
                Workflow: None,
                Input: "Next".into(),
                AttemptOf: None,
                Driven: None,
                Attachments: None,
            },
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn ActualCommandJobSurvivesHostProcessExitWithoutReexecution() {
    const Env: &str = "ARMILLARY_JOB_CRASH_TEST";
    if let Some(Path) = std::env::var_os(Env) {
        let Root = std::path::PathBuf::from(Path);
        let Store = Store::Open(&Root.join("data")).await.unwrap();
        let Context = Context(&Store).await;
        let Executable = |Path: &str| ArmillaryTools::Executable {
            Path: Path.into(),
            Sha256: ArmillaryServerPorts::Digest(&std::fs::read(Path).unwrap()),
        };
        let Tools = Arc::new(
            ArmillaryTools::Tools::New(
                BTreeMap::from([(
                    "work".into(),
                    ArmillaryTools::Workspace::Open(&Root).unwrap(),
                )]),
                ArmillaryTools::Workers::default(),
                String::new(),
            )
            .unwrap()
            .WithExecution(Some(ArmillaryTools::ExecutionConfig {
                Driver: "Bubblewrap".into(),
                Launcher: Executable("/usr/bin/bwrap"),
                Programs: BTreeMap::from([("bash".into(), Executable("/usr/bin/bash"))]),
                Description: "Approved command fixture".into(),
                TimeoutSeconds: 10,
                OutputLimitBytes: 1024,
            }))
            .unwrap(),
        );
        let Executor = ArmillaryTools::CommandJobExecutor::New(Tools).unwrap();
        let Manager = JobManager::New(Store.clone(), Config(), vec![Arc::new(Executor)]).unwrap();
        let Result=Submit(&Manager,&Store,&Context,"Command","Command",json!({"Program":"bash","Arguments":["-c","printf 'effect once' >> proof.txt; printf 'started'; sleep 8"]})).await;
        let Id = Result.Content["JobId"].as_str().unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if Root.join("proof.txt").exists()
                    && !Store
                        .JobOutput("Session", Id, 0)
                        .await
                        .unwrap()
                        .Entries
                        .is_empty()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        })
        .await
        .unwrap();
        Store
            .Journal("Session", &Context.RunId)
            .FinishCall(&Result)
            .await
            .unwrap();
        Store
            .Journal("Session", &Context.RunId)
            .Transition(RunState::Completed, None)
            .await
            .unwrap();
        std::process::exit(73);
    }
    let Dir = tempfile::tempdir().unwrap();
    let Status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "ActualCommandJobSurvivesHostProcessExitWithoutReexecution",
            "--nocapture",
        ])
        .env(Env, Dir.path())
        .status()
        .unwrap();
    assert_eq!(Status.code(), Some(73));
    let Store = Store::Open(&Dir.path().join("data")).await.unwrap();
    Store.Recover().await.unwrap();
    let Job = Store.Jobs("Session", None).await.unwrap().Items.remove(0);
    assert_eq!(Job.State, JobState::ReconcileRequired);
    assert_eq!(
        std::fs::read_to_string(Dir.path().join("proof.txt")).unwrap(),
        "effect once"
    );
    assert_eq!(
        Store.Run(&Job.RunId).await.unwrap().State,
        RunState::Completed
    );
    let Page = Store.JobOutput("Session", &Job.Id, 0).await.unwrap();
    assert!(!Page.Complete);
    assert!(Page.Truncated);
    let Backup = Dir.path().join("backup");
    Store.Backup(&Backup).await.unwrap();
    let Restored = Dir.path().join("restored");
    Store::Restore(&Backup, &Restored).await.unwrap();
    let Restored = Store::Open(&Restored).await.unwrap();
    assert_eq!(
        Restored.Job("Session", &Job.Id).await.unwrap(),
        Store.Job("Session", &Job.Id).await.unwrap()
    );
}

#[tokio::test]
async fn ConcurrentSubmissionIsSingleAndCapacityRejectionCreatesNoJob() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Context = Context(&Store).await;
    let Executor = Arc::new(Fixture {
        Release: Semaphore::new(0),
        Started: Semaphore::new(0),
    });
    let mut JobConfig = Config();
    JobConfig.MaxActivePerSession = 1;
    let Manager = JobManager::New(Store.clone(), JobConfig, vec![Executor.clone()]).unwrap();
    let Request = JobSubmitRequest {
        Kind: "Fixture".into(),
        Input: json!({}),
    };
    let Preview = Manager.Prepare(&Context, &Request).await.unwrap();
    let Call = ToolCall {
        Id: "one".into(),
        Name: "StartJob".into(),
        Arguments: json!(Request),
    };
    Store
        .Journal("Session", &Context.RunId)
        .BeginPreparedCall(
            &Call,
            &SideEffect::Idempotent,
            Some(&Preview),
            &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Call.Name),
        )
        .await
        .unwrap();
    let (First, Second) = tokio::join!(
        Manager.Submit(&Context, &Call, &Preview),
        Manager.Submit(&Context, &Call, &Preview)
    );
    assert_eq!(First.unwrap(), Second.unwrap());
    Executor.Started.acquire().await.unwrap().forget();
    assert_eq!(Store.Jobs("Session", None).await.unwrap().Items.len(), 1);
    let Second = ToolCall {
        Id: "two".into(),
        ..Call
    };
    Store
        .Journal("Session", &Context.RunId)
        .BeginPreparedCall(
            &Second,
            &SideEffect::Idempotent,
            Some(&Preview),
            &ArmillaryServerPorts::ToolAttributePolicy::Plain(&Second.Name),
        )
        .await
        .unwrap();
    assert_eq!(
        Manager
            .Submit(&Context, &Second, &Preview)
            .await
            .unwrap_err()
            .Code,
        "Job.Capacity"
    );
    assert_eq!(Store.Jobs("Session", None).await.unwrap().Items.len(), 1);
    Manager.Stop().await;
    assert!(Store.ActiveJobs(None, None).await.unwrap().is_empty());
}

struct Panicking;
#[async_trait]
impl JobExecutor for Panicking {
    fn Specification(&self) -> JobExecutorSpec {
        JobExecutorSpec {
            Kind: "panicking".into(),
            InputSchema: json!({"type":"object","additionalProperties":false}),
            ImplementationDigest: "panicking-v1".into(),
        }
    }
    async fn Prepare(&self, _: &SessionContext, Input: &Value) -> Result<JobPlan> {
        Ok(JobPlan {
            Kind: "panicking".into(),
            ExecutorDigest: "panicking-v1".into(),
            Input: Input.clone(),
            Prepared: json!({"fixture":true}),
            SideEffect: SideEffect::None,
            TimeoutSeconds: 10,
            OutputLimitBytes: 1024,
        })
    }
    async fn Execute(
        &self,
        _: &ArmillaryServerPorts::JobContext,
        Plan: &JobPlan,
        _: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        assert_ne!(Plan.Kind, "panicking", "Fixture executor panic");
        Err(Fault::New("Fixture.Unreachable", "Executor must panic"))
    }
}
#[tokio::test]
async fn APanickingExecutorSettlesItsJobAndFreesTheScheduler() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Context = Context(&Store).await;
    let Executor = Arc::new(Fixture {
        Release: Semaphore::new(1),
        Started: Semaphore::new(0),
    });
    let Manager = JobManager::New(
        Store.clone(),
        Config(),
        vec![Arc::new(Panicking), Executor.clone()],
    )
    .unwrap();
    Submit(&Manager, &Store, &Context, "boom", "panicking", json!({})).await;
    let Panicked = Store.Jobs("Session", None).await.unwrap().Items.remove(0);
    let Settled = WaitJob(&Store, &Panicked.Id, JobState::Interrupted).await;
    assert_eq!(Settled.Error.unwrap().Code, "Task.Panic");
    // The single execution slot and the Job's control were released.
    Submit(&Manager, &Store, &Context, "Next", "Fixture", json!({})).await;
    let Next = Store
        .Jobs("Session", None)
        .await
        .unwrap()
        .Items
        .into_iter()
        .find(|Job| Job.Id != Panicked.Id)
        .unwrap();
    WaitJob(&Store, &Next.Id, JobState::Completed).await;
    Manager.Stop().await;
}

/// Changes the Session's workspace: the scheduler holds it for the Job.
struct Claiming {
    Inner: Fixture,
}
struct OneWorkspace(String);
impl ArmillaryServerPorts::WorkspaceGate for OneWorkspace {
    fn Key(&self) -> String {
        self.0.clone()
    }
    fn TryHold(
        &self,
        _: bool,
    ) -> Result<
        std::result::Result<
            ArmillaryServerPorts::WorkspaceHold,
            ArmillaryServerPorts::WorkspaceBusy,
        >,
    > {
        Ok(Ok(Box::new(())))
    }
}
#[async_trait]
impl JobExecutor for Claiming {
    fn Specification(&self) -> JobExecutorSpec {
        JobExecutorSpec {
            Kind: "claim".into(),
            ..self.Inner.Specification()
        }
    }
    fn WorkspaceGate(
        &self,
        Context: &SessionContext,
    ) -> Result<Option<Arc<dyn ArmillaryServerPorts::WorkspaceGate>>> {
        Ok(Some(Arc::new(OneWorkspace(Context.WorkspaceId.clone()))))
    }
    async fn Prepare(&self, Context: &SessionContext, Input: &Value) -> Result<JobPlan> {
        Ok(JobPlan {
            Kind: "claim".into(),
            ..self.Inner.Prepare(Context, Input).await?
        })
    }
    async fn Execute(
        &self,
        Context: &ArmillaryServerPorts::JobContext,
        Plan: &JobPlan,
        Output: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        self.Inner.Execute(Context, Plan, Output).await
    }
}

#[tokio::test]
async fn AJobWaitingForItsWorkspaceHoldsNoSlotAndShowsWhy() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Context = Context(&Store).await;
    let Fixture = || Fixture {
        Release: Semaphore::new(0),
        Started: Semaphore::new(0),
    };
    let Claiming = Arc::new(Claiming { Inner: Fixture() });
    let Plain = Arc::new(Fixture());
    let Manager = JobManager::New(
        Store.clone(),
        JobConfig {
            MaxConcurrent: 2,
            ..Config()
        },
        vec![Claiming.clone(), Plain.clone()],
    )
    .unwrap();
    let Id = |Result: ToolResult| Result.Content["JobId"].as_str().unwrap().to_string();
    let First = Id(Submit(&Manager, &Store, &Context, "First", "claim", json!({})).await);
    Claiming.Inner.Started.acquire().await.unwrap().forget();
    let Second = Id(Submit(&Manager, &Store, &Context, "Second", "claim", json!({})).await);
    let Waiting = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let Job = Store.Job("Session", &Second).await.unwrap();
            if let Some(Admission) = Job.Summary.Admission {
                return Admission;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(Waiting.WaitingFor, JobAdmissionWait::Workspace);
    assert_eq!(Waiting.Holder, Some(JobAdmissionHolder::Job));
    assert_eq!(Waiting.HolderJobId.as_deref(), Some(First.as_str()));
    let Listed = Store.Jobs("Session", None).await.unwrap().Items;
    assert!(
        Listed
            .iter()
            .any(|Job| Job.Id == Second && Job.Admission.is_some())
    );
    // The waiting Job holds no slot: a Job that changes no workspace starts.
    let Third = Id(Submit(&Manager, &Store, &Context, "third", "Fixture", json!({})).await);
    Plain.Started.acquire().await.unwrap().forget();
    assert_eq!(
        Store.Job("Session", &Second).await.unwrap().Summary.State,
        JobState::Queued
    );
    Claiming.Inner.Release.add_permits(1);
    WaitJob(&Store, &First, JobState::Completed).await;
    Claiming.Inner.Started.acquire().await.unwrap().forget();
    let Started = Store.Job("Session", &Second).await.unwrap().Summary;
    assert_eq!(Started.State, JobState::Running);
    assert_eq!(Started.Admission, None);
    Claiming.Inner.Release.add_permits(1);
    Plain.Release.add_permits(1);
    WaitJob(&Store, &Second, JobState::Completed).await;
    WaitJob(&Store, &Third, JobState::Completed).await;
    Manager.Stop().await;
}

struct AlternateWorkflow;

#[async_trait]
impl JobExecutor for AlternateWorkflow {
    fn RegisteredClass(&self) -> ArmillaryServerPorts::ExecutionClass {
        ArmillaryServerPorts::ExecutionClass::Workflow
    }
    fn Specification(&self) -> JobExecutorSpec {
        JobExecutorSpec {
            Kind: "alternateFlow".into(),
            InputSchema: json!({"type":"object"}),
            ImplementationDigest: "alternate-v1".into(),
        }
    }
    async fn Prepare(&self, _: &SessionContext, Input: &Value) -> Result<JobPlan> {
        Ok(JobPlan {
            Kind: self.Specification().Kind,
            ExecutorDigest: self.Specification().ImplementationDigest,
            Input: Input.clone(),
            Prepared: json!({"WorkflowBudget":{"MaxTurns":2,"MaxOutputTokens":20}}),
            SideEffect: SideEffect::None,
            TimeoutSeconds: 10,
            OutputLimitBytes: 1024,
        })
    }
    async fn Execute(
        &self,
        _: &ArmillaryServerPorts::JobContext,
        _: &JobPlan,
        _: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        Ok(JobOutcome {
            Content: json!({"Finished":true}),
            IsError: false,
            Artifacts: vec![],
            Receipt: None,
        })
    }
}

#[tokio::test]
async fn RegisteredWorkflowKeepsItsBudgetAndClassAfterReopen() {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Context = Context(&Store).await;
    let Manager =
        JobManager::New(Store.clone(), Config(), vec![Arc::new(AlternateWorkflow)]).unwrap();
    let Receipt = Submit(
        &Manager,
        &Store,
        &Context,
        "alternate-start",
        "alternateFlow",
        json!({}),
    )
    .await;
    let Id = Receipt.Content["JobId"].as_str().unwrap();
    let Job = WaitJob(&Store, Id, JobState::Completed).await;
    assert!(Job.WorkflowBudget.is_some());
    Manager.Stop().await;
    drop(Manager);
    drop(Store);
    let Reopened = ArmillaryStore::Store::Open(Dir.path()).await.unwrap();
    assert_eq!(
        Reopened.JobClass("Session", Id).await.unwrap(),
        ArmillaryServerPorts::ExecutionClass::Workflow
    );
    assert!(
        Reopened
            .Job("Session", Id)
            .await
            .unwrap()
            .WorkflowSteps
            .is_some()
    );
}
