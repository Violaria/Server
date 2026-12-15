use super::*;
use ArmillaryServerPorts::{InferenceJournal, SamplingJournal, TranscriptJournal};

pub(super) async fn Setup(Policy: Value) -> (tempfile::TempDir, Arc<Host>, Arc<Evidence>, String) {
    SetupBudget(Policy, 4, 512).await
}
pub(super) async fn SetupBudget(
    Policy: Value,
    Turns: u64,
    Tokens: u64,
) -> (tempfile::TempDir, Arc<Host>, Arc<Evidence>, String) {
    SetupInner(Policy, Turns, Tokens, None).await
}
pub(super) async fn SetupSelector(
    Answer: &str,
    Turns: u64,
    Tokens: u64,
) -> (tempfile::TempDir, Arc<Host>, Arc<Evidence>, String) {
    SetupInner(
        json!({"Kind":"Model","Binding":{"Id":"judge"},"Prompt":{"Id":"judge"}}),
        Turns,
        Tokens,
        Some(Answer),
    )
    .await
}
async fn SetupInner(
    Policy: Value,
    Turns: u64,
    Tokens: u64,
    Answer: Option<&str>,
) -> (tempfile::TempDir, Arc<Host>, Arc<Evidence>, String) {
    let Dir = tempfile::tempdir().unwrap();
    std::fs::write(Dir.path().join("evidence.txt"), "selected source").unwrap();
    std::fs::write(Dir.path().join("unselected.txt"), "must never be read").unwrap();
    let Config: HostConfig = serde_json::from_value(json!({"DataDir":Dir.path().join("data"),"Workspaces":{"w":Dir.path()},"ReadDescription":"Read text.","ToolDescriptions":{"AgentStart":"Delegate."},"Jobs":{"WorkflowDescription":"Run workflow.","MaxConcurrent":2,"MaxActivePerSession":4,"Descriptions":{"StartJob":"Submit.","GetJob":"Inspect.","CancelJob":"Cancel."}}})).unwrap();
    let Evidence = Arc::new(Evidence::default());
    let Host = Host::Open(Config, Extensions(&Evidence)).await.unwrap();
    *Evidence.Responses.lock().await = Some(Arc::new(
        ArmillaryServerPorts::Native::NativeResponses::New(Arc::new(Host.Store.clone())),
    ));
    Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Instances",0,json!({"Id":"main","Revision":1,"Driver":"fixtureMain","Endpoint":"http://127.0.0.1:1","ResourceGroup":"shared","MaxConcurrency":1,"Parameters":{}})).await.unwrap();
    if let Some(Answer) = Answer {
        Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Instances",0,json!({"Id":"judge","Revision":1,"Driver":"fixtureChild","Endpoint":"http://127.0.0.1:1","ResourceGroup":"shared","MaxConcurrency":1,"Parameters":{}})).await.unwrap();
        Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Bindings",0,json!({"Id":"judge","Revision":1,"Instance":{"Id":"judge"},"ProviderModel":"judge","ContextTokens":32768,"MaxOutputTokens":16,"Capabilities":["Chat"],"Parameters":{"Answer":Answer},"Recipe":{"Version":"1","Profile":"Agent"}})).await.unwrap();
        Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Prompts",0,json!({"Id":"judge","Revision":1,"Content":"External selector instructions.","Variables":[]})).await.unwrap();
    }
    let ModelRecipe = if Policy.is_null() {
        json!({"Version":"1","Profile":"Background"})
    } else {
        json!({"Version":"1","Profile":"Candidates","CandidateSelection":Policy})
    };
    Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Bindings",0,json!({"Id":"main","Revision":1,"Instance":{"Id":"main"},"ProviderModel":"main","ContextTokens":32768,"MaxOutputTokens":128,"Capabilities":["Chat"],"Parameters":{},"Recipe":ModelRecipe})).await.unwrap();
    crate::ModelRoutes::Single(&Host.Store, "main", 1).await;
    Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Agents",0,json!({"Id":"helper","Revision":1,"ModelRoute":{"Id":"main"},"Prompt":{"Mode":"None"},"Tools":["Read"],"Delegates":[],"Budget":{"MaxTurns":Turns,"MaxOutputTokens":Tokens,"MaxTokensPerTurn":128,"TimeoutSeconds":30}})).await.unwrap();
    Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Workflows",0,json!({"Id":"flow","Revision":1,"InputSchema":{"type":"object"},"OutputSchema":{},"Nodes":[{"Id":"Review","Kind":"Agent","Config":{"Model":"reviewer","Tools":["Read"],"MaxTurns":Turns,"MaxOutputTokens":Tokens.min(128),"MaxTokensPerTurn":32},"Input":"Read evidence.","DependsOn":[],"TimeoutSeconds":30,"MaxAttempts":if Policy.is_null(){2}else{1}}],"Output":{"$Step":"Review","Pointer":""},"MaxConcurrent":1,"TimeoutSeconds":60})).await.unwrap();
    let mut ModelRoutes = vec![json!({"ModelBinding":{"Id":"main"},"Route":{"Id":"main"}})];
    if Answer.is_some() {
        crate::ModelRoutes::Single(&Host.Store, "judge", 1).await;
        ModelRoutes.push(json!({"ModelBinding":{"Id":"judge"},"Route":{"Id":"judge"}}));
    }
    Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Recipes",0,json!({"Id":"r","Revision":1,"ModelRoute":{"Id":"main"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["Read","AgentStart","StartJob","GetJob","CancelJob"],"RequireApproval":["StartJob"]},"Budget":{"MaxTurns":Turns,"MaxOutputTokens":Tokens,"TimeoutSeconds":30},"ModelRoutes":ModelRoutes,"ModelBindings":{"reviewer":{"Id":"main"}},"WorkflowBindings":{"flow":{"Id":"flow"}},"Agents":{"Bindings":{"helper":{"Id":"helper"}},"MaxAgents":4,"MaxActiveExecutions":2,"MaxDepth":2,"MaxExecutions":8,"MaxInboxMessages":8,"MaxInboxBytes":16384,"MaxTranscriptBytes":65536}})).await.unwrap();
    let Session = Host
        .CreateSession(
            &ArmillaryServerCore::Caller::LocalOwner,
            serde_json::from_value(json!({"Recipe":{"Id":"r","Revision":1},"WorkspaceId":"w"}))
                .unwrap(),
        )
        .await
        .unwrap()
        .Id;
    (Dir, Host, Evidence, Session)
}

pub(super) async fn Pending(Host: &Host, Session: &str, After: u64) -> Event {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(Event) = Host
                .Events(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    Session,
                    After,
                    256,
                )
                .await
                .unwrap()
                .into_iter()
                .find(|Event| Event.Type == "Extension.Model.SelectionRequired")
            {
                return Event;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

pub(super) async fn AssertSelected(Host: &Host, Session: &str, Run: &str, Evidence: &Evidence) {
    let Messages = Host.Store.Journal(Session, Run).Messages().await.unwrap();
    assert!(!json!(Messages).to_string().contains("unselected-tool"));
    let Calls = Evidence.Calls.lock().await;
    let Inference: Vec<_> = Calls
        .iter()
        .filter(|Call| Call["Kind"] == "infer")
        .collect();
    assert_eq!(Inference.len(), 2);
    assert!(!Inference[1]["Messages"].to_string().contains("unselected"));
    assert!(
        Inference[1]["Messages"]
            .to_string()
            .contains("selected source")
    );
    assert_eq!(
        Host.Store
            .Journal(Session, Run)
            .BudgetState()
            .await
            .unwrap()
            .OwnTokens,
        16
    );
    let Events = Host
        .Events(&ArmillaryServerCore::Caller::LocalOwner, Session, 0, 256)
        .await
        .unwrap();
    assert!(
        !Events
            .iter()
            .any(|Event| Event.Payload.to_string().contains("unselected-tool"))
    );
    let Page = Host
        .Store
        .GatewayUsage(
            &serde_json::from_value(
                json!({"FromUnixMs":0,"UntilUnixMs":9007199254740991_u64,"Limit":200}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    for Entry in Page
        .Items
        .iter()
        .filter(|Entry| Entry.Call.Purpose == GatewayPurpose::Generate)
    {
        let Saved = Host
            .Store
            .GatewayResponse(&Entry.Attempt.AttemptId)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            Saved.Payload["Result"]["Candidates"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        assert!(Saved.Payload.to_string().contains("unselected-tool"));
        assert_eq!(Entry.Attempt.State, GatewayAttemptState::Settled);
    }
}

#[tokio::test]
async fn ExplicitIndexExecutesOnlyTheSelectedToolBranch() {
    let (_Dir, Host, Evidence, Session) = Setup(json!({"Kind":"Index","Index":1})).await;
    let Run = Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            "Index",
            serde_json::from_value(json!({"Input":"Read source."})).unwrap(),
        )
        .await
        .unwrap();
    Wait(&Host, &Session, &Run.Id, false).await;
    AssertSelected(&Host, &Session, &Run.Id, &Evidence).await;
    Host.Stop().await;
}

#[tokio::test]
async fn ManualCandidatesWaitWithoutToolsAndContinueOnceAfterEachDurableChoice() {
    let (_Dir, Host, Evidence, Session) = Setup(json!({"Kind":"Manual"})).await;
    let Run = Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            "Manual",
            serde_json::from_value(json!({"Input":"Read source."})).unwrap(),
        )
        .await
        .unwrap();
    let Authority = Host
        .Store
        .Journal(&Session, &Run.Id)
        .InferenceAuthority()
        .unwrap();
    let mut After = 0;
    for Turn in 0..2 {
        let Event = Pending(&Host, &Session, After).await;
        After = Event.Sequence.parse().unwrap();
        if Turn == 0 {
            let Messages = Host
                .Store
                .Journal(&Session, &Run.Id)
                .Messages()
                .await
                .unwrap();
            assert!(
                !Messages
                    .iter()
                    .any(|Message| Message.Role == "Assistant" || Message.Role == "Tool")
            );
            assert_eq!(
                Evidence
                    .Calls
                    .lock()
                    .await
                    .iter()
                    .filter(|Call| Call["Kind"] == "infer")
                    .count(),
                1
            );
        }
        let Payload = &Event.Payload;
        let Selected = Host
            .Store
            .ChooseCandidate(
                Payload["AttemptId"].as_str().unwrap(),
                Payload["ResultDigest"].as_str().unwrap(),
                "chosen",
                &Authority,
            )
            .await
            .unwrap();
        assert_eq!(Selected.CandidateId.as_deref(), Some("chosen"));
    }
    Wait(&Host, &Session, &Run.Id, false).await;
    AssertSelected(&Host, &Session, &Run.Id, &Evidence).await;
    Host.Stop().await;
}

#[tokio::test]
async fn StoppingAWaitingHostNeverExecutesACandidateOrResamples() {
    let (_Dir, Host, Evidence, Session) = Setup(json!({"Kind":"Manual"})).await;
    let Run = Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            "Stop",
            serde_json::from_value(json!({"Input":"Read source."})).unwrap(),
        )
        .await
        .unwrap();
    let Event = Pending(&Host, &Session, 0).await;
    Host.Stop().await;
    let Config = Host.Config.clone();
    drop(Host);
    let Reopened = Host::Open(Config, Extensions(&Evidence)).await.unwrap();
    assert_eq!(
        Reopened
            .Run(&ArmillaryServerCore::Caller::LocalOwner, &Run.Id)
            .await
            .unwrap()
            .State,
        RunState::Interrupted
    );
    let Messages = Reopened
        .Store
        .Journal(&Session, &Run.Id)
        .Messages()
        .await
        .unwrap();
    assert!(
        !Messages
            .iter()
            .any(|Message| Message.Role == "Assistant" || Message.Role == "Tool")
    );
    assert_eq!(
        Evidence
            .Calls
            .lock()
            .await
            .iter()
            .filter(|Call| Call["Kind"] == "infer")
            .count(),
        1
    );
    assert!(
        Reopened
            .Store
            .GatewayResponse(Event.Payload["AttemptId"].as_str().unwrap())
            .await
            .unwrap()
            .is_some()
    );
    Reopened.Stop().await;
}

#[tokio::test]
async fn ChildAndWorkflowJournalsCommitOnlyTheDurableSelectedBranch() {
    let (_Dir, Host, Evidence, Session) = Setup(json!({"Kind":"Index","Index":1})).await;
    let Child = Host.StartAgent(&ArmillaryServerCore::Caller::LocalOwner, &Session,"Child",&serde_json::from_value(json!({"Agent":"helper","Input":"Read evidence.","Origin":{"Kind":"Host"},"ContextMode":"Empty","Mode":"Background","Budget":{"MaxTurns":4,"MaxOutputTokens":512,"MaxTokensPerTurn":128,"TimeoutSeconds":30}})).unwrap()).await.unwrap();
    let Finished = Host
        .WaitAgent(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            &Child.AgentId,
            &Child.ExecutionId,
            5000,
        )
        .await
        .unwrap();
    assert_eq!(
        Finished.State,
        AgentExecutionState::Completed,
        "{Finished:?}"
    );
    let Transcript = Host
        .AgentTranscript(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            &Child.AgentId,
            &Child.ExecutionId,
            0,
        )
        .await
        .unwrap();
    assert!(!json!(Transcript).to_string().contains("unselected"));
    assert!(json!(Transcript).to_string().contains("selected source"));
    let Workflow = Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            "Workflow",
            serde_json::from_value(
                json!({"Input":"Review.","Workflow":{"Workflow":"flow","Input":{}}}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    Wait(&Host, &Session, &Workflow.Id, true).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let Jobs = Host
                .Jobs(&ArmillaryServerCore::Caller::LocalOwner, &Session, None)
                .await
                .unwrap();
            if Jobs
                .Items
                .first()
                .is_some_and(|Jobs| Jobs.State == JobState::Completed)
            {
                break;
            }
            assert!(
                !Jobs.Items.iter().any(|Job| Job.State == JobState::Failed),
                "{Jobs:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let Calls = Evidence.Calls.lock().await;
    let Calls: Vec<_> = Calls
        .iter()
        .filter(|Call| Call["Kind"] == "infer")
        .collect();
    assert_eq!(Calls.len(), 4);
    for Call in Calls {
        assert!(!Call["Messages"].to_string().contains("unselected"));
    }
    let Page = Host
        .Store
        .GatewayUsage(
            &serde_json::from_value(
                json!({"FromUnixMs":0,"UntilUnixMs":9007199254740991_u64,"Limit":200}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let Calls: Vec<_> = Page
        .Items
        .iter()
        .filter(|Entry| Entry.Call.Purpose == GatewayPurpose::Generate)
        .collect();
    assert_eq!(Calls.len(), 4);
    assert!(
        Calls
            .iter()
            .any(|Call| matches!(Call.Call.Owner, GatewayCallOwner::Agent(_)))
    );
    assert!(
        Calls
            .iter()
            .any(|Call| matches!(Call.Call.Owner, GatewayCallOwner::Workflow(_)))
    );
    assert!(
        Calls
            .iter()
            .all(|Call| Call.Attempt.State == GatewayAttemptState::Settled)
    );
    Host.Stop().await;
}

#[tokio::test]
async fn RecoveredChildReusesPendingCandidatesAndRejectsThePreviousWorkerEpoch() {
    let (_Dir, Host, Evidence, Session) = Setup(json!({"Kind":"Manual"})).await;
    let Child = Host.StartAgent(&ArmillaryServerCore::Caller::LocalOwner, &Session,"recover-child",&serde_json::from_value(json!({"Agent":"helper","Input":"Read evidence.","Origin":{"Kind":"Host"},"ContextMode":"Empty","Mode":"Background","Budget":{"MaxTurns":4,"MaxOutputTokens":512,"MaxTokensPerTurn":128,"TimeoutSeconds":30}})).unwrap()).await.unwrap();
    let Event = Pending(&Host, &Session, 0).await;
    let Old = Host
        .Store
        .AgentJournal(
            &Session,
            &Child.AgentId,
            &Child.ExecutionId,
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap()
        .InferenceAuthority()
        .unwrap();
    let Config = Host.Config.clone();
    Host.Stop().await;
    drop(Host);
    let Host = Host::Open(Config, Extensions(&Evidence)).await.unwrap();
    *Evidence.Responses.lock().await = Some(Arc::new(
        ArmillaryServerPorts::Native::NativeResponses::New(Arc::new(Host.Store.clone())),
    ));
    Host.RecoverAgent(
        &ArmillaryServerCore::Caller::LocalOwner,
        &Session,
        &Child.AgentId,
        &Child.ExecutionId,
        "resume-candidates",
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let State = Host
                .AgentExecution(
                    &ArmillaryServerCore::Caller::LocalOwner,
                    &Session,
                    &Child.AgentId,
                    &Child.ExecutionId,
                )
                .await
                .unwrap();
            if State.State == AgentExecutionState::Running {
                break;
            }
            assert_eq!(State.State, AgentExecutionState::Queued, "{State:?}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let Authority = Host
        .Store
        .AgentJournal(
            &Session,
            &Child.AgentId,
            &Child.ExecutionId,
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap()
        .InferenceAuthority()
        .unwrap();
    assert_ne!(Old.Fence, Authority.Fence);
    let Payload = &Event.Payload;
    assert_eq!(
        Host.Store
            .ChooseCandidate(
                Payload["AttemptId"].as_str().unwrap(),
                Payload["ResultDigest"].as_str().unwrap(),
                "chosen",
                &Old
            )
            .await
            .unwrap_err()
            .Code,
        "Gateway.ExecutionFence"
    );
    assert_eq!(
        Evidence
            .Calls
            .lock()
            .await
            .iter()
            .filter(|Call| Call["Kind"] == "infer")
            .count(),
        1
    );
    Host.Store
        .ChooseCandidate(
            Payload["AttemptId"].as_str().unwrap(),
            Payload["ResultDigest"].as_str().unwrap(),
            "chosen",
            &Authority,
        )
        .await
        .unwrap();
    let Second = Pending(&Host, &Session, Event.Sequence.parse().unwrap()).await;
    assert_ne!(Second.Payload["AttemptId"], Payload["AttemptId"]);
    let Payload = &Second.Payload;
    Host.Store
        .ChooseCandidate(
            Payload["AttemptId"].as_str().unwrap(),
            Payload["ResultDigest"].as_str().unwrap(),
            "chosen",
            &Authority,
        )
        .await
        .unwrap();
    let Finished = Host
        .WaitAgent(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            &Child.AgentId,
            &Child.ExecutionId,
            5000,
        )
        .await
        .unwrap();
    assert_eq!(
        Finished.State,
        AgentExecutionState::Completed,
        "{Finished:?}"
    );
    assert_eq!(
        Evidence
            .Calls
            .lock()
            .await
            .iter()
            .filter(|Call| Call["Kind"] == "infer")
            .count(),
        2
    );
    let Transcript = Host
        .AgentTranscript(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            &Child.AgentId,
            &Child.ExecutionId,
            0,
        )
        .await
        .unwrap();
    assert!(!json!(Transcript).to_string().contains("unselected"));
    Host.Stop().await;
}
