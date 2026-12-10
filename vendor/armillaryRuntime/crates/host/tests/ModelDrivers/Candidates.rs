use super::*;
use ArmillaryCore::Journal;

pub(super) async fn setup(policy: Value) -> (tempfile::TempDir, Arc<Host>, Arc<Evidence>, String) {
    setupBudget(policy, 4, 512).await
}
pub(super) async fn setupBudget(
    policy: Value,
    turns: u64,
    tokens: u64,
) -> (tempfile::TempDir, Arc<Host>, Arc<Evidence>, String) {
    setupInner(policy, turns, tokens, None).await
}
pub(super) async fn setupSelector(
    answer: &str,
    turns: u64,
    tokens: u64,
) -> (tempfile::TempDir, Arc<Host>, Arc<Evidence>, String) {
    setupInner(json!({"kind":"model","binding":{"id":"judge","revision":1},"prompt":{"id":"judge","revision":1}}), turns, tokens, Some(answer)).await
}
async fn setupInner(
    policy: Value,
    turns: u64,
    tokens: u64,
    answer: Option<&str>,
) -> (tempfile::TempDir, Arc<Host>, Arc<Evidence>, String) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("evidence.txt"), "selected source").unwrap();
    std::fs::write(dir.path().join("unselected.txt"), "must never be read").unwrap();
    let config: HostConfig = serde_json::from_value(json!({"dataDir":dir.path().join("data"),"workspaces":{"w":dir.path()},"readDescription":"Read text.","toolDescriptions":{"AgentStart":"Delegate."},"jobs":{"workflowDescription":"Run workflow.","maxConcurrent":2,"maxActivePerSession":4,"descriptions":{"StartJob":"Submit.","GetJob":"Inspect.","CancelJob":"Cancel."}}})).unwrap();
    let evidence = Arc::new(Evidence::default());
    let host = Host::open(config, extensions(&evidence)).await.unwrap();
    *evidence.responses.lock().await = Some(Arc::new(ArmillaryCore::Native::NativeResponses::new(
        Arc::new(host.store.clone()),
    )));
    host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "instances",0,json!({"id":"main","revision":1,"driver":"fixtureMain","endpoint":"http://127.0.0.1:1","resourceGroup":"shared","maxConcurrency":1,"parameters":{}})).await.unwrap();
    if let Some(answer) = answer {
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "instances",0,json!({"id":"judge","revision":1,"driver":"fixtureChild","endpoint":"http://127.0.0.1:1","resourceGroup":"shared","maxConcurrency":1,"parameters":{}})).await.unwrap();
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "bindings",0,json!({"id":"judge","revision":1,"instance":{"id":"judge","revision":1},"providerModel":"judge","contextTokens":32768,"maxOutputTokens":16,"capabilities":["chat"],"parameters":{"answer":answer},"recipe":{"version":"1","profile":"agent"}})).await.unwrap();
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "prompts",0,json!({"id":"judge","revision":1,"content":"External selector instructions.","variables":[]})).await.unwrap();
    }
    let modelRecipe = if policy.is_null() {
        json!({"version":"1","profile":"background"})
    } else {
        json!({"version":"1","profile":"candidates","candidateSelection":policy})
    };
    host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "bindings",0,json!({"id":"main","revision":1,"instance":{"id":"main","revision":1},"providerModel":"main","contextTokens":32768,"maxOutputTokens":128,"capabilities":["chat"],"parameters":{},"recipe":modelRecipe})).await.unwrap();
    crate::ModelRoutes::single(&host.store, "main", 1).await;
    host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "agents",0,json!({"id":"helper","revision":1,"modelRoute":{"id":"main","revision":1},"prompt":{"mode":"none"},"tools":["Read"],"delegates":[],"budget":{"maxTurns":turns,"maxOutputTokens":tokens,"maxTokensPerTurn":128,"timeoutSeconds":30}})).await.unwrap();
    host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "workflows",0,json!({"id":"flow","revision":1,"inputSchema":{"type":"object"},"outputSchema":{},"nodes":[{"id":"review","kind":"agent","config":{"model":"reviewer","tools":["Read"],"maxTurns":turns,"maxOutputTokens":tokens.min(128),"maxTokensPerTurn":32},"input":"Read evidence.","dependsOn":[],"timeoutSeconds":30,"maxAttempts":if policy.is_null(){2}else{1}}],"output":{"$step":"review","pointer":""},"maxConcurrent":1,"timeoutSeconds":60})).await.unwrap();
    let mut modelRoutes =
        vec![json!({"modelBinding":{"id":"main","revision":1},"route":{"id":"main","revision":1}})];
    if answer.is_some() {
        crate::ModelRoutes::single(&host.store, "judge", 1).await;
        modelRoutes.push(
            json!({"modelBinding":{"id":"judge","revision":1},"route":{"id":"judge","revision":1}}),
        );
    }
    host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "recipes",0,json!({"id":"r","revision":1,"modelRoute":{"id":"main","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":["Read","AgentStart","StartJob","GetJob","CancelJob"],"requireApproval":["StartJob"]},"budget":{"maxTurns":turns,"maxOutputTokens":tokens,"timeoutSeconds":30},"modelRoutes":modelRoutes,"modelBindings":{"reviewer":{"id":"main","revision":1}},"workflowBindings":{"flow":{"id":"flow","revision":1}},"agents":{"bindings":{"helper":{"id":"helper","revision":1}},"maxAgents":4,"maxActiveExecutions":2,"maxDepth":2,"maxExecutions":8,"maxInboxMessages":8,"maxInboxBytes":16384,"maxTranscriptBytes":65536}})).await.unwrap();
    let session = host
        .createSession(
            &ArmillaryHost::Caller::LocalOwner,
            serde_json::from_value(json!({"recipe":{"id":"r","revision":1},"workspaceId":"w"}))
                .unwrap(),
        )
        .await
        .unwrap()
        .id;
    (dir, host, evidence, session)
}

pub(super) async fn pending(host: &Host, session: &str, after: u64) -> Event {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(event) = host
                .events(&ArmillaryHost::Caller::LocalOwner, session, after, 256)
                .await
                .unwrap()
                .into_iter()
                .find(|event| event.r#type == "extension.model.selectionRequired")
            {
                return event;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

pub(super) async fn assertSelected(host: &Host, session: &str, run: &str, evidence: &Evidence) {
    let messages = host.store.journal(session, run).messages().await.unwrap();
    assert!(!json!(messages).to_string().contains("unselected-tool"));
    let calls = evidence.calls.lock().await;
    let inference: Vec<_> = calls
        .iter()
        .filter(|call| call["kind"] == "infer")
        .collect();
    assert_eq!(inference.len(), 2);
    assert!(!inference[1]["messages"].to_string().contains("unselected"));
    assert!(
        inference[1]["messages"]
            .to_string()
            .contains("selected source")
    );
    assert_eq!(
        host.store
            .journal(session, run)
            .budgetState()
            .await
            .unwrap()
            .ownTokens,
        16
    );
    let events = host
        .events(&ArmillaryHost::Caller::LocalOwner, session, 0, 256)
        .await
        .unwrap();
    assert!(
        !events
            .iter()
            .any(|event| event.payload.to_string().contains("unselected-tool"))
    );
    let page = host
        .store
        .gatewayUsage(
            &serde_json::from_value(
                json!({"fromUnixMs":0,"untilUnixMs":9007199254740991_u64,"limit":200}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    for entry in page
        .items
        .iter()
        .filter(|entry| entry.call.purpose == GatewayPurpose::Generate)
    {
        let saved = host
            .store
            .gatewayResponse(&entry.attempt.attemptId)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            saved.payload["result"]["candidates"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        assert!(saved.payload.to_string().contains("unselected-tool"));
        assert_eq!(entry.attempt.state, GatewayAttemptState::Settled);
    }
}

#[tokio::test]
async fn explicitIndexExecutesOnlyTheSelectedToolBranch() {
    let (_dir, host, evidence, session) = setup(json!({"kind":"index","index":1})).await;
    let run = host
        .startRun(
            &ArmillaryHost::Caller::LocalOwner,
            &session,
            "index",
            serde_json::from_value(json!({"input":"Read source."})).unwrap(),
        )
        .await
        .unwrap();
    wait(&host, &session, &run.id, false).await;
    assertSelected(&host, &session, &run.id, &evidence).await;
    host.stop().await;
}

#[tokio::test]
async fn manualCandidatesWaitWithoutToolsAndContinueOnceAfterEachDurableChoice() {
    let (_dir, host, evidence, session) = setup(json!({"kind":"manual"})).await;
    let run = host
        .startRun(
            &ArmillaryHost::Caller::LocalOwner,
            &session,
            "manual",
            serde_json::from_value(json!({"input":"Read source."})).unwrap(),
        )
        .await
        .unwrap();
    let authority = host
        .store
        .journal(&session, &run.id)
        .inferenceAuthority()
        .unwrap();
    let mut after = 0;
    for turn in 0..2 {
        let event = pending(&host, &session, after).await;
        after = event.sequence.parse().unwrap();
        if turn == 0 {
            let messages = host
                .store
                .journal(&session, &run.id)
                .messages()
                .await
                .unwrap();
            assert!(
                !messages
                    .iter()
                    .any(|message| message.role == "assistant" || message.role == "tool")
            );
            assert_eq!(
                evidence
                    .calls
                    .lock()
                    .await
                    .iter()
                    .filter(|call| call["kind"] == "infer")
                    .count(),
                1
            );
        }
        let payload = &event.payload;
        let selected = host
            .store
            .chooseCandidate(
                payload["attemptId"].as_str().unwrap(),
                payload["resultDigest"].as_str().unwrap(),
                "chosen",
                &authority,
            )
            .await
            .unwrap();
        assert_eq!(selected.candidateId.as_deref(), Some("chosen"));
    }
    wait(&host, &session, &run.id, false).await;
    assertSelected(&host, &session, &run.id, &evidence).await;
    host.stop().await;
}

#[tokio::test]
async fn stoppingAWaitingHostNeverExecutesACandidateOrResamples() {
    let (_dir, host, evidence, session) = setup(json!({"kind":"manual"})).await;
    let run = host
        .startRun(
            &ArmillaryHost::Caller::LocalOwner,
            &session,
            "stop",
            serde_json::from_value(json!({"input":"Read source."})).unwrap(),
        )
        .await
        .unwrap();
    let event = pending(&host, &session, 0).await;
    host.stop().await;
    let config = host.config.clone();
    drop(host);
    let reopened = Host::open(config, extensions(&evidence)).await.unwrap();
    assert_eq!(
        reopened
            .run(&ArmillaryHost::Caller::LocalOwner, &run.id)
            .await
            .unwrap()
            .state,
        RunState::Interrupted
    );
    let messages = reopened
        .store
        .journal(&session, &run.id)
        .messages()
        .await
        .unwrap();
    assert!(
        !messages
            .iter()
            .any(|message| message.role == "assistant" || message.role == "tool")
    );
    assert_eq!(
        evidence
            .calls
            .lock()
            .await
            .iter()
            .filter(|call| call["kind"] == "infer")
            .count(),
        1
    );
    assert!(
        reopened
            .store
            .gatewayResponse(event.payload["attemptId"].as_str().unwrap())
            .await
            .unwrap()
            .is_some()
    );
    reopened.stop().await;
}

#[tokio::test]
async fn childAndWorkflowJournalsCommitOnlyTheDurableSelectedBranch() {
    let (_dir, host, evidence, session) = setup(json!({"kind":"index","index":1})).await;
    let child = host.startAgent(&ArmillaryHost::Caller::LocalOwner, &session,"child",&serde_json::from_value(json!({"agent":"helper","input":"Read evidence.","origin":{"kind":"host"},"contextMode":"empty","mode":"background","budget":{"maxTurns":4,"maxOutputTokens":512,"maxTokensPerTurn":128,"timeoutSeconds":30}})).unwrap()).await.unwrap();
    let finished = host
        .waitAgent(
            &ArmillaryHost::Caller::LocalOwner,
            &session,
            &child.agentId,
            &child.executionId,
            5000,
        )
        .await
        .unwrap();
    assert_eq!(
        finished.state,
        AgentExecutionState::Completed,
        "{finished:?}"
    );
    let transcript = host
        .agentTranscript(
            &ArmillaryHost::Caller::LocalOwner,
            &session,
            &child.agentId,
            &child.executionId,
            0,
        )
        .await
        .unwrap();
    assert!(!json!(transcript).to_string().contains("unselected"));
    assert!(json!(transcript).to_string().contains("selected source"));
    let workflow = host
        .startRun(
            &ArmillaryHost::Caller::LocalOwner,
            &session,
            "workflow",
            serde_json::from_value(
                json!({"input":"Review.","workflow":{"workflow":"flow","input":{}}}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    wait(&host, &session, &workflow.id, true).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let jobs = host
                .jobs(&ArmillaryHost::Caller::LocalOwner, &session, None)
                .await
                .unwrap();
            if jobs
                .items
                .first()
                .is_some_and(|jobs| jobs.state == JobState::Completed)
            {
                break;
            }
            assert!(
                !jobs.items.iter().any(|job| job.state == JobState::Failed),
                "{jobs:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let calls = evidence.calls.lock().await;
    let calls: Vec<_> = calls
        .iter()
        .filter(|call| call["kind"] == "infer")
        .collect();
    assert_eq!(calls.len(), 4);
    for call in calls {
        assert!(!call["messages"].to_string().contains("unselected"));
    }
    let page = host
        .store
        .gatewayUsage(
            &serde_json::from_value(
                json!({"fromUnixMs":0,"untilUnixMs":9007199254740991_u64,"limit":200}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let calls: Vec<_> = page
        .items
        .iter()
        .filter(|entry| entry.call.purpose == GatewayPurpose::Generate)
        .collect();
    assert_eq!(calls.len(), 4);
    assert!(
        calls
            .iter()
            .any(|call| matches!(call.call.owner, GatewayCallOwner::Agent(_)))
    );
    assert!(
        calls
            .iter()
            .any(|call| matches!(call.call.owner, GatewayCallOwner::Workflow(_)))
    );
    assert!(
        calls
            .iter()
            .all(|call| call.attempt.state == GatewayAttemptState::Settled)
    );
    host.stop().await;
}

#[tokio::test]
async fn recoveredChildReusesPendingCandidatesAndRejectsThePreviousWorkerEpoch() {
    let (_dir, host, evidence, session) = setup(json!({"kind":"manual"})).await;
    let child = host.startAgent(&ArmillaryHost::Caller::LocalOwner, &session,"recover-child",&serde_json::from_value(json!({"agent":"helper","input":"Read evidence.","origin":{"kind":"host"},"contextMode":"empty","mode":"background","budget":{"maxTurns":4,"maxOutputTokens":512,"maxTokensPerTurn":128,"timeoutSeconds":30}})).unwrap()).await.unwrap();
    let event = pending(&host, &session, 0).await;
    let old = host
        .store
        .agentJournal(
            &session,
            &child.agentId,
            &child.executionId,
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap()
        .inferenceAuthority()
        .unwrap();
    let config = host.config.clone();
    host.stop().await;
    drop(host);
    let host = Host::open(config, extensions(&evidence)).await.unwrap();
    *evidence.responses.lock().await = Some(Arc::new(ArmillaryCore::Native::NativeResponses::new(
        Arc::new(host.store.clone()),
    )));
    host.recoverAgent(
        &ArmillaryHost::Caller::LocalOwner,
        &session,
        &child.agentId,
        &child.executionId,
        "resume-candidates",
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state = host
                .agentExecution(
                    &ArmillaryHost::Caller::LocalOwner,
                    &session,
                    &child.agentId,
                    &child.executionId,
                )
                .await
                .unwrap();
            if state.state == AgentExecutionState::Running {
                break;
            }
            assert_eq!(state.state, AgentExecutionState::Queued, "{state:?}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let authority = host
        .store
        .agentJournal(
            &session,
            &child.agentId,
            &child.executionId,
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap()
        .inferenceAuthority()
        .unwrap();
    assert_ne!(old.fence, authority.fence);
    let payload = &event.payload;
    assert_eq!(
        host.store
            .chooseCandidate(
                payload["attemptId"].as_str().unwrap(),
                payload["resultDigest"].as_str().unwrap(),
                "chosen",
                &old
            )
            .await
            .unwrap_err()
            .code,
        "gateway.executionFence"
    );
    assert_eq!(
        evidence
            .calls
            .lock()
            .await
            .iter()
            .filter(|call| call["kind"] == "infer")
            .count(),
        1
    );
    host.store
        .chooseCandidate(
            payload["attemptId"].as_str().unwrap(),
            payload["resultDigest"].as_str().unwrap(),
            "chosen",
            &authority,
        )
        .await
        .unwrap();
    let second = pending(&host, &session, event.sequence.parse().unwrap()).await;
    assert_ne!(second.payload["attemptId"], payload["attemptId"]);
    let payload = &second.payload;
    host.store
        .chooseCandidate(
            payload["attemptId"].as_str().unwrap(),
            payload["resultDigest"].as_str().unwrap(),
            "chosen",
            &authority,
        )
        .await
        .unwrap();
    let finished = host
        .waitAgent(
            &ArmillaryHost::Caller::LocalOwner,
            &session,
            &child.agentId,
            &child.executionId,
            5000,
        )
        .await
        .unwrap();
    assert_eq!(
        finished.state,
        AgentExecutionState::Completed,
        "{finished:?}"
    );
    assert_eq!(
        evidence
            .calls
            .lock()
            .await
            .iter()
            .filter(|call| call["kind"] == "infer")
            .count(),
        2
    );
    let transcript = host
        .agentTranscript(
            &ArmillaryHost::Caller::LocalOwner,
            &session,
            &child.agentId,
            &child.executionId,
            0,
        )
        .await
        .unwrap();
    assert!(!json!(transcript).to_string().contains("unselected"));
    host.stop().await;
}
