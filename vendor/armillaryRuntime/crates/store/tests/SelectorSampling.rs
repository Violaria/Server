//! Real SQLite transactions for generation/selector paired reservations.
use ArmillaryCore::{
    AgentJournal, Journal, SamplingKind, SamplingReservation, ModelResults::Selectors,
};
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use serde_json::json;
use tokio_util::sync::CancellationToken;

fn snapshot(tokens: u64) -> SessionSnapshot {
    let mut snapshot: SessionSnapshot =
        serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
    snapshot.recipe.budget.maxOutputTokens = tokens;
    snapshot.recipe.budget.maxTurns = 1;
    snapshot.binding.maxOutputTokens = 100;
    let mut selector = snapshot.binding.clone();
    selector.id = "selector".into();
    selector.maxOutputTokens = 40;
    selector.recipe =
        Some(serde_json::from_value(json!({"version":"1","profile":"agent"})).unwrap());
    snapshot.binding.recipe = Some(serde_json::from_value(json!({"version":"1","profile":"candidates","candidateSelection":{"kind":"model","binding":{"id":"selector","revision":1},"prompt":{"id":"judge","revision":1}}})).unwrap());
    snapshot
        .agentDefinitions
        .as_mut()
        .unwrap()
        .get_mut("research")
        .unwrap()
        .model
        .binding = snapshot.binding.clone();
    snapshot
        .agentDefinitions
        .as_mut()
        .unwrap()
        .get_mut("research")
        .unwrap()
        .definition
        .budget
        .maxTokensPerTurn = 100;
    let content = "Choose one candidate; return its candidateId.";
    snapshot.modelSelectors = Some(std::collections::BTreeMap::from([("model@1".into(), ModelSelectorSnapshot {
        sourceBinding: VersionRef { id: "model".into(), revision: 1 },
        model: ResolvedModel { binding: selector, instance: snapshot.instance.clone() },
        prompt: serde_json::from_value(json!({"reference":{"id":"judge","revision":1},"content":content,"variables":{},"sha256":ArmillaryCore::digest(content.as_bytes())})).unwrap(),
    })]));
    Selectors::validate(&snapshot).unwrap();
    snapshot
}
async fn seed(snapshot: &SessionSnapshot) -> (tempfile::TempDir, Store, RunView) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).await.unwrap();
    store
        .createSession(
            "s",
            "w",
            snapshot,
            &ArmillaryStore::SessionTerms::persistent(),
        )
        .await
        .unwrap();
    let (run, _) = store
        .acceptRun(
            "s",
            "root",
            &serde_json::from_value(json!({"input":"root"})).unwrap(),
        )
        .await
        .unwrap();
    store
        .journal("s", &run.id)
        .transition(RunState::Running, None)
        .await
        .unwrap();
    (dir, store, run)
}
async fn database(dir: &std::path::Path) -> sqlx::SqlitePool {
    sqlx::SqlitePool::connect(&format!(
        "sqlite:{}",
        dir.join("armillarium.sqlite3").display()
    ))
    .await
    .unwrap()
}

#[tokio::test]
async fn lastTurnKeepsIndependentSelectorIdentityAndAllowanceAcrossReopen() {
    let snapshot = snapshot(100);
    let (dir, store, run) = seed(&snapshot).await;
    let journal = store.journal("s", &run.id);
    let tokens = Selectors::generationAllowance(&snapshot, 100, 100).unwrap();
    assert_eq!(tokens, 60);
    let parent = journal
        .reserveSampling(SamplingKind::Main, tokens)
        .await
        .unwrap();
    let saved = journal.selectorSampling(&parent).await.unwrap();
    assert_ne!(saved.id, parent.id);
    assert_eq!(saved.tokens, 40);
    assert_eq!(
        saved.selector,
        snapshot.modelSelectors.as_ref().unwrap()["model@1"]
    );
    let budget = journal.budgetState().await.unwrap();
    assert_eq!(
        (
            budget.turns,
            budget.reservedTokens,
            budget.remainingTokens()
        ),
        (1, 100, 0)
    );
    assert_eq!(
        saved.deadlineUnixMs,
        budget.deadlineAt.timestamp_millis() as u64
    );
    assert!(Selectors::generationAllowance(&snapshot, 40, 100).is_err());
    assert_eq!(
        journal
            .selectorSampling(&SamplingReservation {
                id: parent.id.clone(),
                tokens: 59
            })
            .await
            .unwrap_err()
            .code,
        "model.selectorReservation"
    );
    drop(journal);
    store.close().await;
    let store = Store::open(dir.path()).await.unwrap();
    let journal = store.journal("s", &run.id);
    for _ in 0..3 {
        assert_eq!(
            journal.selectorSampling(&parent).await.unwrap(),
            saved.clone()
        );
    }
    assert_eq!(journal.budgetState().await.unwrap().reservedTokens, 100);
    assert!(
        journal
            .messages()
            .await
            .unwrap()
            .iter()
            .all(|message| message.role != "assistant")
    );
    journal.transition(RunState::Cancelled, None).await.unwrap();
    assert!(journal.selectorSampling(&parent).await.is_err());
    assert_eq!(journal.budgetState().await.unwrap().chargedTokens(), 100);
}

#[tokio::test]
async fn insufficientPairRollsBackMainTurnAndSample() {
    let (dir, store, run) = seed(&snapshot(100)).await;
    let journal = store.journal("s", &run.id);
    assert_eq!(
        journal
            .reserveSampling(SamplingKind::Main, 61)
            .await
            .unwrap_err()
            .code,
        "budget.output"
    );
    let budget = journal.budgetState().await.unwrap();
    assert_eq!((budget.turns, budget.reservedTokens), (0, 0));
    let pool = database(dir.path()).await;
    for table in ["budgetSamples", "modelSelectorSamples"] {
        assert_eq!(
            sqlx::query_scalar::<_, i64>(&format!("SELECT COUNT(*) FROM {table}"))
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
    }
    pool.close().await;
    journal
        .reserveSampling(SamplingKind::Main, 60)
        .await
        .unwrap();
}

#[tokio::test]
async fn concurrentPairsCannotBorrowTheSameSelectorAllowance() {
    let mut snapshot = snapshot(100);
    snapshot.recipe.budget.maxTurns = 4;
    let (_dir, store, run) = seed(&snapshot).await;
    let journal = store.journal("s", &run.id);
    let (first, second) = tokio::join!(
        journal.reserveSampling(SamplingKind::Main, 30),
        journal.reserveSampling(SamplingKind::Main, 30)
    );
    assert_eq!(usize::from(first.is_ok()) + usize::from(second.is_ok()), 1);
    let budget = journal.budgetState().await.unwrap();
    assert_eq!((budget.turns, budget.reservedTokens), (1, 70));
}

#[tokio::test]
async fn persistedSelectorDeadlineCannotBeRefreshedByLookup() {
    let (dir, store, run) = seed(&snapshot(100)).await;
    let journal = store.journal("s", &run.id);
    let parent = journal
        .reserveSampling(SamplingKind::Main, 60)
        .await
        .unwrap();
    let pool = database(dir.path()).await;
    sqlx::query("UPDATE ModelSelectorSamples SET Body=json_set(Body,'$.deadlineUnixMs',1)")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    assert_eq!(
        journal.selectorSampling(&parent).await.unwrap_err().code,
        "budget.timeout"
    );
    assert_eq!(journal.budgetState().await.unwrap().reservedTokens, 100);
}

#[tokio::test]
async fn agentPairSharesParentEnvelopeAndObeysEpochFencing() {
    let (dir, store, run) = seed(&snapshot(100)).await;
    let request = serde_json::from_value(json!({"agent":"research","input":"work","origin":{"kind":"run","runId":run.id},"budget":{"maxTurns":1,"maxOutputTokens":100,"maxTokensPerTurn":100,"timeoutSeconds":300},"contextMode":"empty","mode":"background"})).unwrap();
    let child = store.acceptAgent("s", "child", &request).await.unwrap();
    store
        .claimAgentExecution("s", &child.agentId, &child.executionId)
        .await
        .unwrap();
    let journal = store
        .agentJournal(
            "s",
            &child.agentId,
            &child.executionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        journal.reserveModel(61).await.unwrap_err().code,
        "budget.output"
    );
    assert_eq!(journal.state().await.unwrap().turns, 0);
    let parent = SamplingReservation {
        id: journal.reserveModel(60).await.unwrap(),
        tokens: 60,
    };
    let saved = journal.selectorSampling(&parent).await.unwrap();
    assert_eq!(journal.budgetState().await.unwrap().reservedTokens, 100);
    assert_eq!(journal.state().await.unwrap().chargedTokens, 100);
    assert_eq!(
        store
            .journal("s", &run.id)
            .budgetState()
            .await
            .unwrap()
            .delegatedTokens,
        100
    );
    let pool = database(dir.path()).await;
    sqlx::query("UPDATE AgentExecutions SET Epoch=Epoch+1 WHERE Id=?")
        .bind(&child.executionId)
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    assert_eq!(
        journal.selectorSampling(&parent).await.unwrap_err().code,
        "agent.staleExecution"
    );
    let current = store
        .agentJournal(
            "s",
            &child.agentId,
            &child.executionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(current.selectorSampling(&parent).await.unwrap(), saved);
    current
        .finishExecution(AgentExecutionState::Cancelled, None)
        .await
        .unwrap();
    assert_eq!(
        store
            .journal("s", &run.id)
            .budgetState()
            .await
            .unwrap()
            .delegatedTokens,
        100
    );
    assert!(current.selectorSampling(&parent).await.is_err());
}

#[tokio::test]
async fn workflowPairIsAtomicAndChargesRootRunBudget() {
    use ArmillaryCore::{Control, SessionContext, Workflow::NodeContext};
    let (dir, store, run) = seed(&snapshot(100)).await;
    let pool = database(dir.path()).await;
    sqlx::query(
        "INSERT INTO Calls(RunId,CallId,Intent,Effect,Capture) VALUES(?,'workflow-call','{}','none',1)",
    )
    .bind(&run.id)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO Jobs(Id,SessionId,RunId,CallId,Kind,ExecutionClass,State,Preview) VALUES('job','s',?,'workflow-call','escapement','Workflow','running','{}')").bind(&run.id).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO WorkflowBudgets(JobId,MaxTurns,MaxOutputTokens) VALUES('job',8,100)")
        .execute(&pool)
        .await
        .unwrap();
    let node = serde_json::from_value(json!({"id":"brain","kind":"agent","config":{},"input":{"kind":"literal","value":null},"dependsOn":[],"timeoutSeconds":30,"maxAttempts":1})).unwrap();
    let step = store
        .beginWorkflowStep("s", "job", "nested/brain", &node, &json!(null), false)
        .await
        .unwrap();
    let context = NodeContext {
        session: SessionContext {
            worktreeId: None,
            modelTools: Default::default(),
            gatewaySelection: None,
            modelControls: None,
            sessionId: "s".into(),
            runId: run.id.clone(),
            workspaceId: "w".into(),
            snapshot: snapshot(100),
            control: std::sync::Arc::new(Control::default()),
        },
        workflowId: "job".into(),
        nodeId: "brain".into(),
        stepPath: "nested/brain".into(),
        attempt: step.attempt,
        deadline: tokio::time::Instant::now() + std::time::Duration::from_secs(30),
    };
    let journal = store
        .workflowJournal(context.clone(), None, json!({}))
        .await
        .unwrap();
    assert_eq!(
        journal.reserveModel(61).await.unwrap_err().code,
        "budget.output"
    );
    assert_eq!(journal.state().await.unwrap().turns, 0);
    let parent = SamplingReservation {
        id: journal.reserveModel(60).await.unwrap(),
        tokens: 60,
    };
    let saved = journal.selectorSampling(&parent).await.unwrap();
    let usage = journal.state().await.unwrap();
    assert_eq!((usage.turns, usage.chargedTokens), (1, 100));
    assert_eq!(
        store
            .journal("s", &run.id)
            .budgetState()
            .await
            .unwrap()
            .chargedTokens(),
        100
    );
    sqlx::query(
        "UPDATE WorkflowSteps SET Attempt=Attempt+1 WHERE JobId='job' AND StepPath='nested/brain'",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(journal.selectorSampling(&parent).await.is_err());
    let mut next = context;
    next.attempt += 1;
    next.deadline += std::time::Duration::from_secs(60);
    let current = store.workflowJournal(next, None, json!({})).await.unwrap();
    assert_eq!(current.selectorSampling(&parent).await.unwrap(), saved);
    pool.close().await;
}

#[tokio::test]
async fn concurrentLoopPathsShareGenerationAndSelectorBudget() {
    parallelWorkflowReservations(false).await;
}

#[tokio::test]
async fn siblingWorkflowJobsCompeteForTheSameRunAccount() {
    parallelWorkflowReservations(true).await;
}

async fn parallelWorkflowReservations(siblings: bool) {
    use ArmillaryCore::{Control, SessionContext, Workflow::NodeContext};
    let mut config = snapshot(150);
    config.recipe.budget.maxTurns = 4;
    let (dir, store, run) = seed(&config).await;
    let pool = database(dir.path()).await;
    let jobs = if siblings {
        vec!["root", "sibling"]
    } else {
        vec!["root"]
    };
    for job in &jobs {
        sqlx::query(
            "INSERT INTO Calls(RunId,CallId,Intent,Effect,Capture) VALUES(?,?,'{}','none',1)",
        )
        .bind(&run.id)
        .bind(job)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO Jobs(Id,SessionId,RunId,CallId,Kind,ExecutionClass,State,Preview) VALUES(?,'s',?,?,'escapement','Workflow','running','{}')")
            .bind(job).bind(&run.id).bind(job).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO WorkflowBudgets(JobId,MaxTurns,MaxOutputTokens) VALUES(?,4,150)")
            .bind(job)
            .execute(&pool)
            .await
            .unwrap();
    }
    let node = serde_json::from_value(json!({"id":"brain","kind":"agent","config":{},"input":null,"dependsOn":[],"timeoutSeconds":30,"maxAttempts":2})).unwrap();
    let mut journals = Vec::new();
    for index in 0..2 {
        let job = jobs[index % jobs.len()];
        let path = format!("refine/iterations/{index}/brain");
        let step = store
            .beginWorkflowStep("s", job, &path, &node, &json!(null), false)
            .await
            .unwrap();
        journals.push(
            store
                .workflowJournal(
                    NodeContext {
                        session: SessionContext {
                            worktreeId: None,
                            sessionId: "s".into(),
                            runId: run.id.clone(),
                            workspaceId: "w".into(),
                            snapshot: config.clone(),
                            control: std::sync::Arc::new(Control::default()),
                            modelTools: Default::default(),
                            gatewaySelection: None,
                            modelControls: None,
                        },
                        workflowId: job.into(),
                        nodeId: "brain".into(),
                        stepPath: path,
                        attempt: step.attempt,
                        deadline: tokio::time::Instant::now() + std::time::Duration::from_secs(30),
                    },
                    None,
                    json!({}),
                )
                .await
                .unwrap(),
        );
    }
    let (first, second) = tokio::join!(journals[0].reserveModel(60), journals[1].reserveModel(60));
    assert_ne!(first.is_ok(), second.is_ok());
    let (winner, loser, id) = match (first, second) {
        (Ok(id), Err(error)) => {
            assert_eq!(error.code, "workflow.budget");
            (0, 1, id)
        }
        (Err(error), Ok(id)) => {
            assert_eq!(error.code, "workflow.budget");
            (1, 0, id)
        }
        _ => unreachable!(),
    };
    let usage = store
        .workflowBudget("s", jobs[winner % jobs.len()])
        .await
        .unwrap()
        .unwrap();
    assert_eq!((usage.turns, usage.chargedTokens), (1, 100));
    assert_eq!(journals[loser].state().await.unwrap().turns, 0);
    // Confirming five output tokens releases only the generation excess; the selector remains held.
    journals[winner]
        .commitModel(
            &id,
            &ArmillaryCore::ModelOutput {
                message: ArmillaryCore::textMessage("assistant", "confirmed"),
                outputTokens: 5,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .workflowBudget("s", jobs[winner % jobs.len()])
            .await
            .unwrap()
            .unwrap()
            .chargedTokens,
        45
    );
    journals[loser].reserveModel(60).await.unwrap();
    let reopened = Store::open(dir.path()).await.unwrap();
    let parent = reopened.journal("s", &run.id).budgetState().await.unwrap();
    assert_eq!((parent.turns, parent.chargedTokens()), (2, 145));
    assert!(store.workflowBudget("other", "root").await.is_err());
    pool.close().await;
}

#[tokio::test]
async fn runningStepsOfOneJobAreInterruptedTogether() {
    let (dir, store, run) = seed(&snapshot(100)).await;
    let pool = database(dir.path()).await;
    for job in ["job", "other"] {
        sqlx::query(
            "INSERT INTO Calls(RunId,CallId,Intent,Effect,Capture) VALUES(?,?,'{}','none',1)",
        )
        .bind(&run.id)
        .bind(job)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO Jobs(Id,SessionId,RunId,CallId,Kind,ExecutionClass,State,Preview) VALUES(?,'s',?,?,'escapement','Workflow','running','{}')").bind(job).bind(&run.id).bind(job).execute(&pool).await.unwrap();
    }
    let node = |id: &str| -> WorkflowNode {
        serde_json::from_value(json!({"id":id,"kind":"agent","config":{},"input":{"kind":"literal","value":null},"dependsOn":[],"timeoutSeconds":30,"maxAttempts":1})).unwrap()
    };
    let mut steps = store
        .subscribe(ArmillaryStore::Topic::WorkflowSteps)
        .await
        .unwrap();
    for (job, id) in [("job", "a"), ("job", "b"), ("job", "done"), ("other", "a")] {
        store
            .beginWorkflowStep("s", job, id, &node(id), &json!(null), false)
            .await
            .unwrap();
    }
    tokio::time::timeout(std::time::Duration::from_secs(3), steps.changed())
        .await
        .unwrap();
    store
        .finishWorkflowStep("s", "job", "done", 1, &Ok(json!("kept")))
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), steps.changed())
        .await
        .unwrap();
    assert_eq!(
        store
            .interruptWorkflowSteps("elsewhere", "job", "ended")
            .await
            .unwrap_err()
            .code,
        "job.notFound"
    );
    let events = store.events("s", 0, 256).await.unwrap().len();
    let interrupted = store
        .interruptWorkflowSteps("s", "job", "ended")
        .await
        .unwrap();
    assert_eq!(
        interrupted
            .iter()
            .map(|step| (step.nodeId.as_str(), step.state.clone()))
            .collect::<Vec<_>>(),
        [
            ("a", WorkflowStepState::Interrupted),
            ("b", WorkflowStepState::Interrupted)
        ]
    );
    let error = interrupted[0].error.as_ref().unwrap();
    assert_eq!(
        (error.code.as_str(), error.message.as_str()),
        ("workflow.interrupted", "ended")
    );
    assert_eq!(store.events("s", 0, 256).await.unwrap().len(), events + 2);
    let states = |job: &'static str| {
        let store = store.clone();
        async move {
            store
                .workflowSteps("s", job)
                .await
                .unwrap()
                .into_iter()
                .map(|step| (step.nodeId, step.state))
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(
        states("job").await,
        [
            ("a".into(), WorkflowStepState::Interrupted),
            ("b".into(), WorkflowStepState::Interrupted),
            ("done".into(), WorkflowStepState::Completed)
        ]
    );
    assert_eq!(
        states("other").await,
        [("a".into(), WorkflowStepState::Running)]
    );
    assert!(
        store
            .interruptWorkflowSteps("s", "job", "ended")
            .await
            .unwrap()
            .is_empty()
    );
    pool.close().await;
}
