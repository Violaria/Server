//! Real SQLite transactions for generation/selector paired reservations.
use ArmillaryProtocol::*;
use ArmillaryServerPorts::{
    AgentJournal, InferenceJournal, ModelResults::Selectors, RunJournal, SamplingJournal,
    SamplingKind, SamplingReservation, TranscriptJournal,
};
use ArmillaryStore::Store;
use serde_json::json;
use tokio_util::sync::CancellationToken;

fn Snapshot(Tokens: u64) -> SessionSnapshot {
    let mut Snapshot: SessionSnapshot =
        serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
    Snapshot.Recipe.Budget.MaxOutputTokens = Tokens;
    Snapshot.Recipe.Budget.MaxTurns = 1;
    Snapshot.Binding.MaxOutputTokens = 100;
    let mut Selector = Snapshot.Binding.clone();
    Selector.Id = "selector".into();
    Selector.MaxOutputTokens = 40;
    Selector.Recipe =
        Some(serde_json::from_value(json!({"Version":"1","Profile":"Agent"})).unwrap());
    Snapshot.Binding.Recipe = Some(serde_json::from_value(json!({"Version":"1","Profile":"Candidates","CandidateSelection":{"Kind":"Model","Binding":{"Id":"selector","Revision":1},"Prompt":{"Id":"judge","Revision":1}}})).unwrap());
    Snapshot
        .AgentDefinitions
        .as_mut()
        .unwrap()
        .get_mut("research")
        .unwrap()
        .Model
        .Binding = Snapshot.Binding.clone();
    Snapshot
        .AgentDefinitions
        .as_mut()
        .unwrap()
        .get_mut("research")
        .unwrap()
        .Definition
        .Budget
        .MaxTokensPerTurn = 100;
    let Content = "Choose one candidate; return its candidateId.";
    Snapshot.ModelSelectors = Some(std::collections::BTreeMap::from([("model@1".into(), ModelSelectorSnapshot {
        SourceBinding: VersionRef { Id: "model".into(), Revision: 1 },
        Model: ResolvedModel { Binding: Selector, Instance: Snapshot.Instance.clone() },
        Prompt: serde_json::from_value(json!({"Reference":{"Id":"judge","Revision":1},"Content":Content,"Variables":{},"Sha256":ArmillaryServerPorts::Digest(Content.as_bytes())})).unwrap(),
    })]));
    Selectors::Validate(&Snapshot).unwrap();
    Snapshot
}
async fn Seed(Snapshot: &SessionSnapshot) -> (tempfile::TempDir, Store, RunView) {
    let Dir = tempfile::tempdir().unwrap();
    let Store = Store::Open(Dir.path()).await.unwrap();
    Store
        .CreateSession(
            "s",
            "w",
            Snapshot,
            &ArmillaryStore::SessionTerms::Persistent(),
        )
        .await
        .unwrap();
    let (Run, _) = Store
        .AcceptRun(
            "s",
            "root",
            &serde_json::from_value(json!({"Input":"root"})).unwrap(),
        )
        .await
        .unwrap();
    Store
        .Journal("s", &Run.Id)
        .Transition(RunState::Running, None)
        .await
        .unwrap();
    (Dir, Store, Run)
}
async fn Database(Dir: &std::path::Path) -> sqlx::SqlitePool {
    sqlx::SqlitePool::connect(&format!(
        "sqlite:{}",
        Dir.join("armillarium.sqlite3").display()
    ))
    .await
    .unwrap()
}

#[tokio::test]
async fn LastTurnKeepsIndependentSelectorIdentityAndAllowanceAcrossReopen() {
    let Snapshot = Snapshot(100);
    let (Dir, Store, Run) = Seed(&Snapshot).await;
    let Journal = Store.Journal("s", &Run.Id);
    let Tokens = Selectors::GenerationAllowance(&Snapshot, 100, 100).unwrap();
    assert_eq!(Tokens, 60);
    let Parent = Journal
        .ReserveSampling(SamplingKind::Main, Tokens)
        .await
        .unwrap();
    let Saved = Journal.SelectorSampling(&Parent).await.unwrap();
    assert_ne!(Saved.Id, Parent.Id);
    assert_eq!(Saved.Tokens, 40);
    assert_eq!(
        Saved.Selector,
        Snapshot.ModelSelectors.as_ref().unwrap()["model@1"]
    );
    let Budget = Journal.BudgetState().await.unwrap();
    assert_eq!(
        (
            Budget.Turns,
            Budget.ReservedTokens,
            Budget.RemainingTokens()
        ),
        (1, 100, 0)
    );
    assert_eq!(
        Saved.DeadlineUnixMs,
        Budget.DeadlineAt.timestamp_millis() as u64
    );
    assert!(Selectors::GenerationAllowance(&Snapshot, 40, 100).is_err());
    assert_eq!(
        Journal
            .SelectorSampling(&SamplingReservation {
                Id: Parent.Id.clone(),
                Tokens: 59
            })
            .await
            .unwrap_err()
            .Code,
        "Model.SelectorReservation"
    );
    drop(Journal);
    Store.Close().await;
    let Store = Store::Open(Dir.path()).await.unwrap();
    let Journal = Store.Journal("s", &Run.Id);
    for _ in 0..3 {
        assert_eq!(
            Journal.SelectorSampling(&Parent).await.unwrap(),
            Saved.clone()
        );
    }
    assert_eq!(Journal.BudgetState().await.unwrap().ReservedTokens, 100);
    assert!(
        Journal
            .Messages()
            .await
            .unwrap()
            .iter()
            .all(|Message| Message.Role != "Assistant")
    );
    Journal.Transition(RunState::Cancelled, None).await.unwrap();
    assert!(Journal.SelectorSampling(&Parent).await.is_err());
    assert_eq!(Journal.BudgetState().await.unwrap().ChargedTokens(), 100);
}

#[tokio::test]
async fn InsufficientPairRollsBackMainTurnAndSample() {
    let (Dir, Store, Run) = Seed(&Snapshot(100)).await;
    let Journal = Store.Journal("s", &Run.Id);
    assert_eq!(
        Journal
            .ReserveSampling(SamplingKind::Main, 61)
            .await
            .unwrap_err()
            .Code,
        "Budget.Output"
    );
    let Budget = Journal.BudgetState().await.unwrap();
    assert_eq!((Budget.Turns, Budget.ReservedTokens), (0, 0));
    let Pool = Database(Dir.path()).await;
    for Table in ["budgetSamples", "modelSelectorSamples"] {
        assert_eq!(
            sqlx::query_scalar::<_, i64>(&format!("SELECT COUNT(*) FROM {Table}"))
                .fetch_one(&Pool)
                .await
                .unwrap(),
            0
        );
    }
    Pool.close().await;
    Journal
        .ReserveSampling(SamplingKind::Main, 60)
        .await
        .unwrap();
}

#[tokio::test]
async fn ConcurrentPairsCannotBorrowTheSameSelectorAllowance() {
    let mut Snapshot = Snapshot(100);
    Snapshot.Recipe.Budget.MaxTurns = 4;
    let (_Dir, Store, Run) = Seed(&Snapshot).await;
    let Journal = Store.Journal("s", &Run.Id);
    let (First, Second) = tokio::join!(
        Journal.ReserveSampling(SamplingKind::Main, 30),
        Journal.ReserveSampling(SamplingKind::Main, 30)
    );
    assert_eq!(usize::from(First.is_ok()) + usize::from(Second.is_ok()), 1);
    let Budget = Journal.BudgetState().await.unwrap();
    assert_eq!((Budget.Turns, Budget.ReservedTokens), (1, 70));
}

#[tokio::test]
async fn PersistedSelectorDeadlineCannotBeRefreshedByLookup() {
    let (Dir, Store, Run) = Seed(&Snapshot(100)).await;
    let Journal = Store.Journal("s", &Run.Id);
    let Parent = Journal
        .ReserveSampling(SamplingKind::Main, 60)
        .await
        .unwrap();
    let Pool = Database(Dir.path()).await;
    sqlx::query("UPDATE ModelSelectorSamples SET Body=json_set(Body,'$.DeadlineUnixMs',1)")
        .execute(&Pool)
        .await
        .unwrap();
    Pool.close().await;
    assert_eq!(
        Journal.SelectorSampling(&Parent).await.unwrap_err().Code,
        "Budget.Timeout"
    );
    assert_eq!(Journal.BudgetState().await.unwrap().ReservedTokens, 100);
}

#[tokio::test]
async fn AgentPairSharesParentEnvelopeAndObeysEpochFencing() {
    let (Dir, Store, Run) = Seed(&Snapshot(100)).await;
    let Request = serde_json::from_value(json!({"Agent":"research","Input":"work","Origin":{"Kind":"Run","RunId":Run.Id},"Budget":{"MaxTurns":1,"MaxOutputTokens":100,"MaxTokensPerTurn":100,"TimeoutSeconds":300},"ContextMode":"Empty","Mode":"Background"})).unwrap();
    let Child = Store.AcceptAgent("s", "Child", &Request).await.unwrap();
    Store
        .ClaimAgentExecution("s", &Child.AgentId, &Child.ExecutionId)
        .await
        .unwrap();
    let Journal = Store
        .AgentJournal(
            "s",
            &Child.AgentId,
            &Child.ExecutionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        Journal.ReserveModel(61).await.unwrap_err().Code,
        "Budget.Output"
    );
    assert_eq!(Journal.State().await.unwrap().Turns, 0);
    let Parent = SamplingReservation {
        Id: Journal.ReserveModel(60).await.unwrap(),
        Tokens: 60,
    };
    let Saved = Journal.SelectorSampling(&Parent).await.unwrap();
    assert_eq!(Journal.BudgetState().await.unwrap().ReservedTokens, 100);
    assert_eq!(Journal.State().await.unwrap().ChargedTokens, 100);
    assert_eq!(
        Store
            .Journal("s", &Run.Id)
            .BudgetState()
            .await
            .unwrap()
            .DelegatedTokens,
        100
    );
    let Pool = Database(Dir.path()).await;
    sqlx::query("UPDATE AgentExecutions SET Epoch=Epoch+1 WHERE Id=?")
        .bind(&Child.ExecutionId)
        .execute(&Pool)
        .await
        .unwrap();
    Pool.close().await;
    assert_eq!(
        Journal.SelectorSampling(&Parent).await.unwrap_err().Code,
        "Agent.StaleExecution"
    );
    let Current = Store
        .AgentJournal(
            "s",
            &Child.AgentId,
            &Child.ExecutionId,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(Current.SelectorSampling(&Parent).await.unwrap(), Saved);
    Current
        .FinishExecution(AgentExecutionState::Cancelled, None)
        .await
        .unwrap();
    assert_eq!(
        Store
            .Journal("s", &Run.Id)
            .BudgetState()
            .await
            .unwrap()
            .DelegatedTokens,
        100
    );
    assert!(Current.SelectorSampling(&Parent).await.is_err());
}

#[tokio::test]
async fn WorkflowPairIsAtomicAndChargesRootRunBudget() {
    use ArmillaryServerPorts::{Control, SessionContext, Workflow::NodeContext};
    let (Dir, Store, Run) = Seed(&Snapshot(100)).await;
    let Pool = Database(Dir.path()).await;
    sqlx::query(
        "INSERT INTO Calls(RunId,CallId,Intent,Effect,Capture) VALUES(?,'workflow-call','{}','None',1)",
    )
    .bind(&Run.Id)
    .execute(&Pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO Jobs(Id,SessionId,RunId,CallId,Kind,ExecutionClass,State,Preview) VALUES('Job','s',?,'workflow-call','Escapement','Workflow','Running','{}')").bind(&Run.Id).execute(&Pool).await.unwrap();
    sqlx::query("INSERT INTO WorkflowBudgets(JobId,MaxTurns,MaxOutputTokens) VALUES('Job',8,100)")
        .execute(&Pool)
        .await
        .unwrap();
    let Node = serde_json::from_value(json!({"Id":"brain","Kind":"Agent","Config":{},"Input":{"Kind":"Literal","Value":null},"DependsOn":[],"TimeoutSeconds":30,"MaxAttempts":1})).unwrap();
    let Step = Store
        .BeginWorkflowStep("s", "Job", "nested/brain", &Node, &json!(null), false)
        .await
        .unwrap();
    let Context = NodeContext {
        Session: SessionContext {
            WorktreeId: None,
            ModelTools: Default::default(),
            GatewaySelection: None,
            ModelControls: None,
            SessionId: "s".into(),
            RunId: Run.Id.clone(),
            WorkspaceId: "w".into(),
            Snapshot: Snapshot(100),
            Control: std::sync::Arc::new(Control::default()),
        },
        WorkflowId: "Job".into(),
        NodeId: "brain".into(),
        StepPath: "nested/brain".into(),
        Attempt: Step.Attempt,
        Deadline: tokio::time::Instant::now() + std::time::Duration::from_secs(30),
    };
    let Journal = Store
        .WorkflowJournal(Context.clone(), None, json!({}))
        .await
        .unwrap();
    assert_eq!(
        Journal.ReserveModel(61).await.unwrap_err().Code,
        "Budget.Output"
    );
    assert_eq!(Journal.State().await.unwrap().Turns, 0);
    let Parent = SamplingReservation {
        Id: Journal.ReserveModel(60).await.unwrap(),
        Tokens: 60,
    };
    let Saved = Journal.SelectorSampling(&Parent).await.unwrap();
    let Usage = Journal.State().await.unwrap();
    assert_eq!((Usage.Turns, Usage.ChargedTokens), (1, 100));
    assert_eq!(
        Store
            .Journal("s", &Run.Id)
            .BudgetState()
            .await
            .unwrap()
            .ChargedTokens(),
        100
    );
    sqlx::query(
        "UPDATE WorkflowSteps SET Attempt=Attempt+1 WHERE JobId='Job' AND StepPath='nested/brain'",
    )
    .execute(&Pool)
    .await
    .unwrap();
    assert!(Journal.SelectorSampling(&Parent).await.is_err());
    let mut Next = Context;
    Next.Attempt += 1;
    Next.Deadline += std::time::Duration::from_secs(60);
    let Current = Store.WorkflowJournal(Next, None, json!({})).await.unwrap();
    assert_eq!(Current.SelectorSampling(&Parent).await.unwrap(), Saved);
    Pool.close().await;
}

#[tokio::test]
async fn ConcurrentLoopPathsShareGenerationAndSelectorBudget() {
    ParallelWorkflowReservations(false).await;
}

#[tokio::test]
async fn SiblingWorkflowJobsCompeteForTheSameRunAccount() {
    ParallelWorkflowReservations(true).await;
}

async fn ParallelWorkflowReservations(Siblings: bool) {
    use ArmillaryServerPorts::{Control, SessionContext, Workflow::NodeContext};
    let mut Config = Snapshot(150);
    Config.Recipe.Budget.MaxTurns = 4;
    let (Dir, Store, Run) = Seed(&Config).await;
    let Pool = Database(Dir.path()).await;
    let Jobs = if Siblings {
        vec!["root", "sibling"]
    } else {
        vec!["root"]
    };
    for Job in &Jobs {
        sqlx::query(
            "INSERT INTO Calls(RunId,CallId,Intent,Effect,Capture) VALUES(?,?,'{}','None',1)",
        )
        .bind(&Run.Id)
        .bind(Job)
        .execute(&Pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO Jobs(Id,SessionId,RunId,CallId,Kind,ExecutionClass,State,Preview) VALUES(?,'s',?,?,'Escapement','Workflow','Running','{}')")
            .bind(Job).bind(&Run.Id).bind(Job).execute(&Pool).await.unwrap();
        sqlx::query("INSERT INTO WorkflowBudgets(JobId,MaxTurns,MaxOutputTokens) VALUES(?,4,150)")
            .bind(Job)
            .execute(&Pool)
            .await
            .unwrap();
    }
    let Node = serde_json::from_value(json!({"Id":"brain","Kind":"Agent","Config":{},"Input":null,"DependsOn":[],"TimeoutSeconds":30,"MaxAttempts":2})).unwrap();
    let mut Journals = Vec::new();
    for Index in 0..2 {
        let Job = Jobs[Index % Jobs.len()];
        let Path = format!("refine/iterations/{Index}/brain");
        let Step = Store
            .BeginWorkflowStep("s", Job, &Path, &Node, &json!(null), false)
            .await
            .unwrap();
        Journals.push(
            Store
                .WorkflowJournal(
                    NodeContext {
                        Session: SessionContext {
                            WorktreeId: None,
                            SessionId: "s".into(),
                            RunId: Run.Id.clone(),
                            WorkspaceId: "w".into(),
                            Snapshot: Config.clone(),
                            Control: std::sync::Arc::new(Control::default()),
                            ModelTools: Default::default(),
                            GatewaySelection: None,
                            ModelControls: None,
                        },
                        WorkflowId: Job.into(),
                        NodeId: "brain".into(),
                        StepPath: Path,
                        Attempt: Step.Attempt,
                        Deadline: tokio::time::Instant::now() + std::time::Duration::from_secs(30),
                    },
                    None,
                    json!({}),
                )
                .await
                .unwrap(),
        );
    }
    let (First, Second) = tokio::join!(Journals[0].ReserveModel(60), Journals[1].ReserveModel(60));
    assert_ne!(First.is_ok(), Second.is_ok());
    let (Winner, Loser, Id) = match (First, Second) {
        (Ok(Id), Err(Error)) => {
            assert_eq!(Error.Code, "Workflow.Budget");
            (0, 1, Id)
        }
        (Err(Error), Ok(Id)) => {
            assert_eq!(Error.Code, "Workflow.Budget");
            (1, 0, Id)
        }
        _ => unreachable!(),
    };
    let Usage = Store
        .WorkflowBudget("s", Jobs[Winner % Jobs.len()])
        .await
        .unwrap()
        .unwrap();
    assert_eq!((Usage.Turns, Usage.ChargedTokens), (1, 100));
    assert_eq!(Journals[Loser].State().await.unwrap().Turns, 0);
    // Confirming five output tokens releases only the generation excess; the selector remains held.
    Journals[Winner]
        .CommitModel(
            &Id,
            &ArmillaryServerPorts::ModelOutput {
                Message: ArmillaryServerPorts::TextMessage("Assistant", "Confirmed"),
                OutputTokens: 5,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        Store
            .WorkflowBudget("s", Jobs[Winner % Jobs.len()])
            .await
            .unwrap()
            .unwrap()
            .ChargedTokens,
        45
    );
    Journals[Loser].ReserveModel(60).await.unwrap();
    let Reopened = Store::Open(Dir.path()).await.unwrap();
    let Parent = Reopened.Journal("s", &Run.Id).BudgetState().await.unwrap();
    assert_eq!((Parent.Turns, Parent.ChargedTokens()), (2, 145));
    assert!(Store.WorkflowBudget("other", "root").await.is_err());
    Pool.close().await;
}

#[tokio::test]
async fn RunningStepsOfOneJobAreInterruptedTogether() {
    let (Dir, Store, Run) = Seed(&Snapshot(100)).await;
    let Pool = Database(Dir.path()).await;
    for Job in ["Job", "other"] {
        sqlx::query(
            "INSERT INTO Calls(RunId,CallId,Intent,Effect,Capture) VALUES(?,?,'{}','None',1)",
        )
        .bind(&Run.Id)
        .bind(Job)
        .execute(&Pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO Jobs(Id,SessionId,RunId,CallId,Kind,ExecutionClass,State,Preview) VALUES(?,'s',?,?,'Escapement','Workflow','Running','{}')").bind(Job).bind(&Run.Id).bind(Job).execute(&Pool).await.unwrap();
    }
    let Node = |Id: &str| -> WorkflowNode {
        serde_json::from_value(json!({"Id":Id,"Kind":"Agent","Config":{},"Input":{"Kind":"Literal","Value":null},"DependsOn":[],"TimeoutSeconds":30,"MaxAttempts":1})).unwrap()
    };
    let mut Steps = Store
        .Subscribe(ArmillaryStore::Topic::WorkflowSteps)
        .await
        .unwrap();
    for (Job, Id) in [("Job", "a"), ("Job", "b"), ("Job", "done"), ("other", "a")] {
        Store
            .BeginWorkflowStep("s", Job, Id, &Node(Id), &json!(null), false)
            .await
            .unwrap();
    }
    tokio::time::timeout(std::time::Duration::from_secs(3), Steps.Changed())
        .await
        .unwrap();
    Store
        .FinishWorkflowStep("s", "Job", "done", 1, &Ok(json!("kept")))
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), Steps.Changed())
        .await
        .unwrap();
    assert_eq!(
        Store
            .InterruptWorkflowSteps("elsewhere", "Job", "ended")
            .await
            .unwrap_err()
            .Code,
        "Job.NotFound"
    );
    let Events = Store.Events("s", 0, 256).await.unwrap().len();
    let Interrupted = Store
        .InterruptWorkflowSteps("s", "Job", "ended")
        .await
        .unwrap();
    assert_eq!(
        Interrupted
            .iter()
            .map(|Step| (Step.NodeId.as_str(), Step.State.clone()))
            .collect::<Vec<_>>(),
        [
            ("a", WorkflowStepState::Interrupted),
            ("b", WorkflowStepState::Interrupted)
        ]
    );
    let Error = Interrupted[0].Error.as_ref().unwrap();
    assert_eq!(
        (Error.Code.as_str(), Error.Message.as_str()),
        ("Workflow.Interrupted", "ended")
    );
    assert_eq!(Store.Events("s", 0, 256).await.unwrap().len(), Events + 2);
    let States = |Job: &'static str| {
        let Store = Store.clone();
        async move {
            Store
                .WorkflowSteps("s", Job)
                .await
                .unwrap()
                .into_iter()
                .map(|Step| (Step.NodeId, Step.State))
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(
        States("Job").await,
        [
            ("a".into(), WorkflowStepState::Interrupted),
            ("b".into(), WorkflowStepState::Interrupted),
            ("done".into(), WorkflowStepState::Completed)
        ]
    );
    assert_eq!(
        States("other").await,
        [("a".into(), WorkflowStepState::Running)]
    );
    assert!(
        Store
            .InterruptWorkflowSteps("s", "Job", "ended")
            .await
            .unwrap()
            .is_empty()
    );
    Pool.close().await;
}
