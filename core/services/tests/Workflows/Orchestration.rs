use super::*;

fn DataNode(Id: &str, Kind: &str, Input: Value, Config: Value) -> Value {
    let mut Value = Node(Id, Input, Config);
    Value["Kind"] = json!(Kind);
    Value
}
#[tokio::test]
async fn ModelWriteReviewAndStrictHandoffCompleteOnSecondIteration() {
    let Serialized = json!({"Expression":{"Kind":"Json","Arguments":[{"Kind":"Input","Pointer":""}]},"InputSchema":{},"OutputSchema":{"type":"string"}});
    let Agent = |Role: &str, Input: &str| {
        DataNode(
            Role,
            "Agent",
            json!({"$Step":Input,"Pointer":""}),
            json!({"Prompt":Role,"Tools":[],"MaxTurns":1,"MaxOutputTokens":32,"MaxTokensPerTurn":32}),
        )
    };
    let Child = ChildFlow(
        "body",
        vec![
            DataNode(
                "writeInput",
                "Transform",
                json!({"$Input":"/State"}),
                Serialized.clone(),
            ),
            Agent("write", "writeInput"),
            DataNode(
                "reviewInput",
                "Transform",
                json!({"Iteration":{"$Input":"/Iteration"},"Draft":{"$Step":"write","Pointer":"/Text"}}),
                Serialized,
            ),
            Agent("review", "reviewInput"),
            DataNode(
                "check",
                "ValidateResult",
                json!({"Kind":"JsonText","Text":{"$Step":"review","Pointer":"/Text"}}),
                json!({"Schema":{"type":"object","properties":{"Approved":{"type":"boolean"},"revisionRequests":{"type":"array","items":{"type":"string"}}},"required":["Approved","revisionRequests"],"additionalProperties":false}}),
            ),
        ],
        json!({"State":{"Draft":{"$Step":"write","Pointer":"/Text"},"revisionRequests":{"$Step":"check","Pointer":"/revisionRequests"}},"Done":{"$Step":"check","Pointer":"/Approved"},"Result":{"$Step":"write","Pointer":"/Text"}}),
    );
    let Fixture = Fixture::WithChildren(
        Definition(vec![LoopNode(3)], json!({"$Step":"refine","Pointer":""})),
        vec![Child],
    )
    .await;
    let (Session, Job) = Fixture.Launch().await;
    let View = Fixture.Wait(&Session, &Job, JobState::Completed).await;
    let Output = FlowOutput(&Fixture, &Session, &View).await;
    assert_eq!(Output["Status"], "Completed");
    assert_eq!(Output["Iterations"], 2);
    assert_eq!(Output["State"]["revisionRequests"], json!([]));
    let Budget = View.WorkflowBudget.unwrap();
    assert_eq!((Budget.Turns, Budget.ChargedTokens), (4, 28));
    assert_eq!(View.WorkflowSteps.unwrap().len(), 11);
    Fixture.Finish().await;
}

fn LoopNode(MaxIterations: u64) -> Value {
    json!({"Id":"refine","Kind":"Loop","Config":{"Workflow":"body","MaxIterations":MaxIterations,"StateSchema":{"type":"object"}},
        "Input":{"$Input":""},"DependsOn":[],"TimeoutSeconds":60,"MaxAttempts":3})
}
fn Body(Done: Value) -> Value {
    ChildFlow(
        "body",
        vec![Node("write", json!({"$Input":"/State"}), json!({}))],
        json!({"State":{"$Step":"write","Pointer":""},"Done":Done,"Result":{"$Input":"/Iteration"}}),
    )
}

#[tokio::test]
async fn LoopCommitsEachRoundAndDistinguishesExhaustion() {
    for (Done, Expected, Count) in [(true, "Completed", 1), (false, "Exhausted", 3)] {
        let Fixture = Fixture::WithChildren(
            Definition(vec![LoopNode(3)], json!({"$Step":"refine","Pointer":""})),
            vec![Body(json!(Done))],
        )
        .await;
        let (Session, Job) = Fixture.Launch().await;
        let View = Fixture.Wait(&Session, &Job, JobState::Completed).await;
        let Output = FlowOutput(&Fixture, &Session, &View).await;
        assert_eq!(Output["Status"], Expected);
        assert_eq!(Output["Iterations"], Count);
        assert_eq!(Output["Result"], Count - 1);
        let Iterations = View.WorkflowIterations.unwrap();
        assert_eq!(Iterations.len(), Count as usize);
        assert!(
            Iterations
                .iter()
                .all(|Value| Value.State == "Completed" && Value.Done == Some(Done))
        );
        assert_eq!(Fixture.Probe.Calls.lock().await.len(), Count as usize);
        let Budget = View.WorkflowBudget.unwrap();
        assert_eq!((Budget.Turns, Budget.ChargedTokens), (0, 0));
        for Step in View
            .WorkflowSteps
            .unwrap()
            .iter()
            .filter(|Step| Step.NodeId == "write")
        {
            assert_eq!(Step.LoopPath.as_deref(), Some("refine"));
            assert!(Step.Iteration.is_some());
        }
        Fixture.Finish().await;
    }
}

#[tokio::test]
async fn LoopWaitRestartsWithoutRepeatingConfirmedChildren() {
    let mut Child = Body(json!(false));
    Child["Nodes"].as_array_mut().unwrap().push(json!({"Id":"gate","Kind":"Wait","Config":{"Signal":"Continue"},"Input":{"$Step":"write","Pointer":""},"DependsOn":[],"TimeoutSeconds":60,"MaxAttempts":1}));
    let mut Fixture = Fixture::WithChildren(
        Definition(vec![LoopNode(2)], json!({"$Step":"refine","Pointer":""})),
        vec![Child],
    )
    .await;
    let (Session, Job) = Fixture.Launch().await;
    Fixture.Wait(&Session, &Job, JobState::Waiting).await;
    let Config = Fixture.Host.Config.clone();
    Fixture.Host.Stop().await;
    drop(Fixture.Host);
    Fixture.Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions {
            WorkflowNodes: vec![Fixture.Probe.clone()],
            ..ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors())
        },
    )
    .await
    .unwrap();
    for Iteration in 0..2 {
        let Path = format!("refine/Iterations/{Iteration}/gate");
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let View = Fixture
                    .Host
                    .Job(&ArmillaryServerCore::Caller::LocalOwner, &Session, &Job)
                    .await
                    .unwrap();
                if View.Summary.State == JobState::Waiting
                    && View
                        .WorkflowWaits
                        .unwrap()
                        .iter()
                        .any(|Wait| Wait.StepPath == Path && Wait.State == "Waiting")
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        Fixture
            .Host
            .SignalWorkflow(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session,
                &Job,
                &WorkflowSignalRequest {
                    StepPath: Path,
                    Signal: "Continue".into(),
                    IdempotencyKey: format!("round{Iteration}"),
                    Payload: json!(null),
                },
            )
            .await
            .unwrap();
    }
    let View = Fixture.Wait(&Session, &Job, JobState::Completed).await;
    assert_eq!(
        FlowOutput(&Fixture, &Session, &View).await["Status"],
        "Exhausted"
    );
    assert!(
        Fixture
            .Probe
            .Calls
            .lock()
            .await
            .values()
            .all(|Count| *Count == 1)
    );
    assert!(
        View.WorkflowSteps
            .unwrap()
            .iter()
            .all(|Step| Step.Attempt == 1)
    );
    Fixture.Finish().await;
}

#[tokio::test]
async fn LoopRecoveryReusesChildrenAcrossBothDecisionCommitWindows() {
    for AfterDecision in [false, true] {
        let Fixture = Fixture::WithChildren(
            Definition(vec![LoopNode(3)], json!({"$Step":"refine","Pointer":""})),
            vec![Body(json!(false))],
        )
        .await;
        let Pool = sqlx::SqlitePool::connect(&format!(
            "sqlite:{}",
            Fixture
                ._Dir
                .path()
                .join("data/armillarium.sqlite3")
                .display()
        ))
        .await
        .unwrap();
        let Trigger = if AfterDecision {
            "CREATE TRIGGER injectDecisionWindow BEFORE INSERT ON WorkflowIterations WHEN NEW.Iteration=1 BEGIN SELECT RAISE(ABORT,'injected after decision'); END"
        } else {
            "CREATE TRIGGER injectDecisionWindow BEFORE UPDATE ON WorkflowIterations WHEN NEW.State='Completed' BEGIN SELECT RAISE(ABORT,'injected before decision'); END"
        };
        sqlx::query(Trigger).execute(&Pool).await.unwrap();
        let (Session, Job) = Fixture.Launch().await;
        let Failed = Fixture.Wait(&Session, &Job, JobState::Failed).await;
        let Iterations = Failed.WorkflowIterations.unwrap();
        assert_eq!(Iterations.len(), 1);
        assert_eq!(
            Iterations[0].State,
            if AfterDecision {
                "Completed"
            } else {
                "Running"
            }
        );
        assert_eq!(
            Fixture.Probe.Calls.lock().await["refine/Iterations/0/write"],
            1
        );
        sqlx::query("DROP TRIGGER injectDecisionWindow")
            .execute(&Pool)
            .await
            .unwrap();
        Fixture
            .Host
            .ResumeWorkflow(&ArmillaryServerCore::Caller::LocalOwner, &Session, &Job)
            .await
            .unwrap();
        let Completed = Fixture.Wait(&Session, &Job, JobState::Completed).await;
        assert_eq!(
            FlowOutput(&Fixture, &Session, &Completed).await["Iterations"],
            3
        );
        assert!(
            Fixture
                .Probe
                .Calls
                .lock()
                .await
                .values()
                .all(|Count| *Count == 1)
        );
        assert_eq!(Completed.WorkflowIterations.unwrap().len(), 3);
        Pool.close().await;
        Fixture.Finish().await;
    }
}

struct RetryProbe {
    Known: bool,
    Calls: std::sync::atomic::AtomicUsize,
}
#[async_trait]
impl NodeExecutor for RetryProbe {
    fn Specification(&self) -> NodeSpec {
        NodeSpec {
            Kind: "retryProbe".into(),
            ImplementationDigest: Digest(b"retryProbe"),
            ConfigSchema: json!({"type":"object"}),
            InputSchema: json!({}),
            OutputSchema: json!({}),
            SideEffect: SideEffect::None,
        }
    }
    fn Resolve(&self, _: &Value) -> Result<WorkflowResolvedNode> {
        let Spec = self.Specification();
        Ok(WorkflowResolvedNode {
            Kind: Spec.Kind,
            ImplementationDigest: Spec.ImplementationDigest,
            InputSchema: Spec.InputSchema,
            OutputSchema: Spec.OutputSchema,
            RetrySafety: WorkflowRetrySafety::ReadOnly,
        })
    }
    async fn FailureCertainty(
        &self,
        _: &NodeContext,
        _: &Fault,
    ) -> Result<WorkflowExecutionCertainty> {
        Ok(if self.Known {
            WorkflowExecutionCertainty::Failed
        } else {
            WorkflowExecutionCertainty::Unknown
        })
    }
    async fn Execute(&self, Context: &NodeContext, Config: &Value, Input: &Value) -> Result<Value> {
        self.Calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if Context.Attempt == 1 || Config["alwaysFail"] == true {
            return Err(Fault::New(
                "Model.Http",
                "Fixture temporary upstream failure",
            ));
        }
        Ok(Input.clone())
    }
}

fn RetryNode(Delay: u64, AlwaysFail: bool) -> Value {
    let mut Value = DataNode(
        "Retry",
        "retryProbe",
        json!(42),
        json!({"alwaysFail":AlwaysFail}),
    );
    Value["FailurePolicy"] = json!({"Mode":"Retry","RetryOn":["Upstream"],"InitialDelayMilliseconds":Delay,"MaxDelayMilliseconds":Delay});
    Value
}

#[tokio::test]
async fn DueRetryRunsWhileSiblingIsActiveAndFinalFailureDrainsIt() {
    let Probe = Arc::new(RetryProbe {
        Known: true,
        Calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let Fixture = Fixture::WithNodes(
        Definition(
            vec![
                RetryNode(50, true),
                Node("sibling", json!(1), json!({"wait":true})),
            ],
            json!({"$Step":"Retry","Pointer":""}),
        ),
        vec![],
        vec![Probe.clone()],
    )
    .await;
    let (Session, Job) = Fixture.Launch().await;
    let View = Fixture.Wait(&Session, &Job, JobState::Failed).await;
    assert_eq!(Probe.Calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert_eq!(Fixture.Probe.Calls.lock().await["sibling"], 1);
    assert!(
        View.WorkflowSteps
            .unwrap()
            .iter()
            .all(|Step| Step.State != WorkflowStepState::Running)
    );
    assert_eq!(
        Fixture
            .Host
            .ResumeWorkflow(&ArmillaryServerCore::Caller::LocalOwner, &Session, &Job)
            .await
            .unwrap_err()
            .Code,
        "Workflow.Attempts"
    );
    Fixture.Finish().await;
}

#[tokio::test]
async fn RetryCannotDispatchAfterPauseAndCloseOrFailedDecisionCommit() {
    for FailCommit in [false, true] {
        let Probe = Arc::new(RetryProbe {
            Known: true,
            Calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let Fixture = Fixture::WithNodes(
            Definition(
                vec![RetryNode(1000, false)],
                json!({"$Step":"Retry","Pointer":""}),
            ),
            vec![],
            vec![Probe.clone()],
        )
        .await;
        let Pool = sqlx::SqlitePool::connect(&format!(
            "sqlite:{}",
            Fixture
                ._Dir
                .path()
                .join("data/armillarium.sqlite3")
                .display()
        ))
        .await
        .unwrap();
        if FailCommit {
            sqlx::query("CREATE TRIGGER rejectRetry BEFORE INSERT ON WorkflowWaits WHEN NEW.Kind='Retry' BEGIN SELECT RAISE(ABORT,'injected retry failure'); END").execute(&Pool).await.unwrap();
        }
        let (Session, Job) = Fixture.Launch().await;
        if FailCommit {
            let View = Fixture.Wait(&Session, &Job, JobState::Failed).await;
            assert!(View.WorkflowWaits.unwrap().is_empty());
        } else {
            Fixture.Wait(&Session, &Job, JobState::Waiting).await;
            Fixture
                .Host
                .Lifecycle(&ArmillaryServerCore::Caller::LocalOwner, &Session, "pause")
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(1100)).await;
            assert_eq!(Probe.Calls.load(std::sync::atomic::Ordering::SeqCst), 1);
            Fixture
                .Host
                .Lifecycle(&ArmillaryServerCore::Caller::LocalOwner, &Session, "close")
                .await
                .unwrap();
            Fixture.Wait(&Session, &Job, JobState::Cancelled).await;
        }
        assert_eq!(Probe.Calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        Pool.close().await;
        Fixture.Finish().await;
    }
}
#[tokio::test]
async fn RetryParksReleasesSiblingsAndNeverRepeatsUnknownOutcomes() {
    for Known in [true, false] {
        let Probe = Arc::new(RetryProbe {
            Known,
            Calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let mut Retry = Node("Retry", json!(42), json!({}));
        Retry["Kind"] = json!("retryProbe");
        Retry["FailurePolicy"] = json!({"Mode":"Retry","RetryOn":["Upstream"],"InitialDelayMilliseconds":1000,"MaxDelayMilliseconds":2000});
        let mut Fixture = Fixture::WithNodes(
            Definition(
                vec![Retry, Node("sibling", json!(1), json!({}))],
                json!({"$Step":"Retry","Pointer":""}),
            ),
            vec![],
            vec![Probe.clone()],
        )
        .await;
        let (Session, Job) = Fixture.Launch().await;
        if Known {
            let View = Fixture.Wait(&Session, &Job, JobState::Waiting).await;
            assert_eq!(Fixture.Probe.Calls.lock().await["sibling"], 1);
            let Attempt = View
                .WorkflowSteps
                .unwrap()
                .into_iter()
                .find(|Step| Step.NodeId == "Retry")
                .unwrap();
            assert_eq!(Attempt.State, WorkflowStepState::Failed);
            assert_eq!(Attempt.Retry.unwrap().FailedAttempt, 1);
            let Config = Fixture.Host.Config.clone();
            Fixture.Host.Stop().await;
            drop(Fixture.Host);
            Fixture.Host = Host::Open(
                Config,
                ArmillaryServerCore::HostExtensions {
                    WorkflowNodes: vec![Fixture.Probe.clone(), Probe.clone()],
                    ..ArmillaryServerCore::HostExtensions::New(
                        ArmillaryServerOrchestration::Executors(),
                    )
                },
            )
            .await
            .unwrap();
            let View = Fixture.Wait(&Session, &Job, JobState::Completed).await;
            assert_eq!(FlowOutput(&Fixture, &Session, &View).await, json!(42));
            assert_eq!(Probe.Calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        } else {
            let View = Fixture.Wait(&Session, &Job, JobState::Failed).await;
            assert!(View.WorkflowWaits.unwrap().is_empty());
            assert_eq!(Probe.Calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        }
        Fixture.Finish().await;
    }
}

#[tokio::test]
async fn ExplicitRecoverySupersedesARetryExpiredByASiblingTimeout() {
    let Probe = Arc::new(RetryProbe {
        Known: true,
        Calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let mut Retry = Node("Retry", json!(42), json!({}));
    Retry["Kind"] = json!("retryProbe");
    Retry["MaxAttempts"] = json!(3);
    Retry["FailurePolicy"] = json!({"Mode":"Retry","RetryOn":["Upstream"],"InitialDelayMilliseconds":5000,"MaxDelayMilliseconds":5000});
    let mut Sibling = Node("sibling", json!(1), json!({"wait":true}));
    Sibling["TimeoutSeconds"] = json!(1);
    let Fixture = Fixture::WithNodes(
        Definition(vec![Retry, Sibling], json!({"$Step":"Retry","Pointer":""})),
        vec![],
        vec![Probe.clone()],
    )
    .await;
    let (Session, Job) = Fixture.Launch().await;
    let Failed = Fixture.Wait(&Session, &Job, JobState::Failed).await;
    assert_eq!(Failed.Error.unwrap().Code, "Workflow.StepTimeout");
    assert_eq!(Probe.Calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    // Recovery claims the expired retry instead of refusing it. The sibling
    // keeps its original deadline, so it times out again on its own.
    Fixture
        .Host
        .ResumeWorkflow(&ArmillaryServerCore::Caller::LocalOwner, &Session, &Job)
        .await
        .unwrap();
    let View = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let View = Fixture
                .Host
                .Job(&ArmillaryServerCore::Caller::LocalOwner, &Session, &Job)
                .await
                .unwrap();
            if View.Summary.State == JobState::Failed
                && View.Summary.UpdatedAt != Failed.Summary.UpdatedAt
            {
                break View;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let Steps = View.WorkflowSteps.unwrap();
    let Retried = Steps
        .iter()
        .find(|Step| Step.NodeId == "Retry" && Step.Attempt == 2)
        .unwrap();
    assert_eq!(Retried.State, WorkflowStepState::Completed);
    assert_eq!(Retried.Output, Some(json!(42)));
    assert!(Steps.iter().all(|Step| {
        Step.Error
            .as_ref()
            .is_none_or(|Error| Error.Code != "Workflow.RetryConflict")
    }));
    assert_eq!(View.Error.unwrap().Code, "Workflow.StepTimeout");
    assert_eq!(Probe.Calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    Fixture.Finish().await;
}

#[tokio::test]
async fn RecoveringAnInterruptedLoopStepNeedsASecondAttempt() {
    for MaxAttempts in [1, 2] {
        let mut Child = Body(json!(true));
        Child["Nodes"][0]["Config"] = json!({"wait":true});
        Child["Nodes"][0]["MaxAttempts"] = json!(MaxAttempts);
        let mut Refine = LoopNode(1);
        Refine["MaxAttempts"] = json!(MaxAttempts);
        let mut Fixture = Fixture::WithChildren(
            Definition(vec![Refine], json!({"$Step":"refine","Pointer":""})),
            vec![Child],
        )
        .await;
        let (Session, Job) = Fixture.Launch().await;
        let Running = |View: &JobView| {
            View.WorkflowSteps.as_ref().is_some_and(|Steps| {
                Steps
                    .iter()
                    .any(|Step| Step.NodeId == "write" && Step.State == WorkflowStepState::Running)
            })
        };
        tokio::time::timeout(Duration::from_secs(15), async {
            while !Running(
                &Fixture
                    .Host
                    .Job(&ArmillaryServerCore::Caller::LocalOwner, &Session, &Job)
                    .await
                    .unwrap(),
            ) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        // The Host stops while the loop body's step is executing.
        let Config = Fixture.Host.Config.clone();
        Fixture.Host.Stop().await;
        drop(Fixture.Host);
        Fixture.Host =
            Host::Open(
                Config,
                ArmillaryServerCore::HostExtensions {
                    WorkflowNodes: vec![Fixture.Probe.clone()],
                    ..ArmillaryServerCore::HostExtensions::New(
                        ArmillaryServerOrchestration::Executors(),
                    )
                },
            )
            .await
            .unwrap();
        let Interrupted = Fixture
            .Host
            .Job(&ArmillaryServerCore::Caller::LocalOwner, &Session, &Job)
            .await
            .unwrap();
        assert_eq!(Interrupted.Summary.State, JobState::Interrupted);
        Fixture.Probe.Release.add_permits(1);
        let Resumed = Fixture
            .Host
            .ResumeWorkflow(&ArmillaryServerCore::Caller::LocalOwner, &Session, &Job)
            .await;
        if MaxAttempts == 1 {
            let Code = match Resumed {
                Err(Error) => Error.Code,
                Ok(_) => tokio::time::timeout(Duration::from_secs(15), async {
                    loop {
                        let View = Fixture
                            .Host
                            .Job(&ArmillaryServerCore::Caller::LocalOwner, &Session, &Job)
                            .await
                            .unwrap();
                        if View.Summary.State == JobState::Failed {
                            break View.Error.unwrap().Code;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap(),
            };
            assert_eq!(Code, "Workflow.Attempts");
        } else {
            Resumed.unwrap();
            let View = Fixture.Wait(&Session, &Job, JobState::Completed).await;
            assert_eq!(
                FlowOutput(&Fixture, &Session, &View).await["Status"],
                "Completed"
            );
        }
        Fixture.Finish().await;
    }
}
