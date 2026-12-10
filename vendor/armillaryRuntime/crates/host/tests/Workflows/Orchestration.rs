use super::*;

fn dataNode(id: &str, kind: &str, input: Value, config: Value) -> Value {
    let mut value = node(id, input, config);
    value["kind"] = json!(kind);
    value
}
#[tokio::test]
async fn modelWriteReviewAndStrictHandoffCompleteOnSecondIteration() {
    let serialized = json!({"expression":{"kind":"json","arguments":[{"kind":"input","pointer":""}]},"inputSchema":{},"outputSchema":{"type":"string"}});
    let agent = |role: &str, input: &str| {
        dataNode(
            role,
            "agent",
            json!({"$step":input,"pointer":""}),
            json!({"prompt":role,"tools":[],"maxTurns":1,"maxOutputTokens":32,"maxTokensPerTurn":32}),
        )
    };
    let child = childFlow(
        "body",
        vec![
            dataNode(
                "writeInput",
                "transform",
                json!({"$input":"/state"}),
                serialized.clone(),
            ),
            agent("write", "writeInput"),
            dataNode(
                "reviewInput",
                "transform",
                json!({"iteration":{"$input":"/iteration"},"draft":{"$step":"write","pointer":"/text"}}),
                serialized,
            ),
            agent("review", "reviewInput"),
            dataNode(
                "check",
                "validateResult",
                json!({"kind":"jsonText","text":{"$step":"review","pointer":"/text"}}),
                json!({"schema":{"type":"object","properties":{"approved":{"type":"boolean"},"revisionRequests":{"type":"array","items":{"type":"string"}}},"required":["approved","revisionRequests"],"additionalProperties":false}}),
            ),
        ],
        json!({"state":{"draft":{"$step":"write","pointer":"/text"},"revisionRequests":{"$step":"check","pointer":"/revisionRequests"}},"done":{"$step":"check","pointer":"/approved"},"result":{"$step":"write","pointer":"/text"}}),
    );
    let fixture = Fixture::withChildren(
        definition(vec![loopNode(3)], json!({"$step":"refine","pointer":""})),
        vec![child],
    )
    .await;
    let (session, job) = fixture.launch().await;
    let view = fixture.wait(&session, &job, JobState::Completed).await;
    let output = flowOutput(&fixture, &session, &view).await;
    assert_eq!(output["status"], "completed");
    assert_eq!(output["iterations"], 2);
    assert_eq!(output["state"]["revisionRequests"], json!([]));
    let budget = view.workflowBudget.unwrap();
    assert_eq!((budget.turns, budget.chargedTokens), (4, 28));
    assert_eq!(view.workflowSteps.unwrap().len(), 11);
    fixture.finish().await;
}

fn loopNode(maxIterations: u64) -> Value {
    json!({"id":"refine","kind":"loop","config":{"workflow":"body","maxIterations":maxIterations,"stateSchema":{"type":"object"}},
        "input":{"$input":""},"dependsOn":[],"timeoutSeconds":60,"maxAttempts":3})
}
fn body(done: Value) -> Value {
    childFlow(
        "body",
        vec![node("write", json!({"$input":"/state"}), json!({}))],
        json!({"state":{"$step":"write","pointer":""},"done":done,"result":{"$input":"/iteration"}}),
    )
}

#[tokio::test]
async fn loopCommitsEachRoundAndDistinguishesExhaustion() {
    for (done, expected, count) in [(true, "completed", 1), (false, "exhausted", 3)] {
        let fixture = Fixture::withChildren(
            definition(vec![loopNode(3)], json!({"$step":"refine","pointer":""})),
            vec![body(json!(done))],
        )
        .await;
        let (session, job) = fixture.launch().await;
        let view = fixture.wait(&session, &job, JobState::Completed).await;
        let output = flowOutput(&fixture, &session, &view).await;
        assert_eq!(output["status"], expected);
        assert_eq!(output["iterations"], count);
        assert_eq!(output["result"], count - 1);
        let iterations = view.workflowIterations.unwrap();
        assert_eq!(iterations.len(), count as usize);
        assert!(
            iterations
                .iter()
                .all(|value| value.state == "completed" && value.done == Some(done))
        );
        assert_eq!(fixture.probe.calls.lock().await.len(), count as usize);
        let budget = view.workflowBudget.unwrap();
        assert_eq!((budget.turns, budget.chargedTokens), (0, 0));
        for step in view
            .workflowSteps
            .unwrap()
            .iter()
            .filter(|step| step.nodeId == "write")
        {
            assert_eq!(step.loopPath.as_deref(), Some("refine"));
            assert!(step.iteration.is_some());
        }
        fixture.finish().await;
    }
}

#[tokio::test]
async fn loopWaitRestartsWithoutRepeatingConfirmedChildren() {
    let mut child = body(json!(false));
    child["nodes"].as_array_mut().unwrap().push(json!({"id":"gate","kind":"wait","config":{"signal":"continue"},"input":{"$step":"write","pointer":""},"dependsOn":[],"timeoutSeconds":60,"maxAttempts":1}));
    let mut fixture = Fixture::withChildren(
        definition(vec![loopNode(2)], json!({"$step":"refine","pointer":""})),
        vec![child],
    )
    .await;
    let (session, job) = fixture.launch().await;
    fixture.wait(&session, &job, JobState::Waiting).await;
    let config = fixture.host.config.clone();
    fixture.host.stop().await;
    drop(fixture.host);
    fixture.host = Host::open(
        config,
        ArmillaryHost::HostExtensions {
            workflowNodes: vec![fixture.probe.clone()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    for iteration in 0..2 {
        let path = format!("refine/iterations/{iteration}/gate");
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let view = fixture
                    .host
                    .job(&ArmillaryHost::Caller::LocalOwner, &session, &job)
                    .await
                    .unwrap();
                if view.summary.state == JobState::Waiting
                    && view
                        .workflowWaits
                        .unwrap()
                        .iter()
                        .any(|wait| wait.stepPath == path && wait.state == "waiting")
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        fixture
            .host
            .signalWorkflow(
                &ArmillaryHost::Caller::LocalOwner,
                &session,
                &job,
                &WorkflowSignalRequest {
                    stepPath: path,
                    signal: "continue".into(),
                    idempotencyKey: format!("round{iteration}"),
                    payload: json!(null),
                },
            )
            .await
            .unwrap();
    }
    let view = fixture.wait(&session, &job, JobState::Completed).await;
    assert_eq!(
        flowOutput(&fixture, &session, &view).await["status"],
        "exhausted"
    );
    assert!(
        fixture
            .probe
            .calls
            .lock()
            .await
            .values()
            .all(|count| *count == 1)
    );
    assert!(
        view.workflowSteps
            .unwrap()
            .iter()
            .all(|step| step.attempt == 1)
    );
    fixture.finish().await;
}

#[tokio::test]
async fn loopRecoveryReusesChildrenAcrossBothDecisionCommitWindows() {
    for afterDecision in [false, true] {
        let fixture = Fixture::withChildren(
            definition(vec![loopNode(3)], json!({"$step":"refine","pointer":""})),
            vec![body(json!(false))],
        )
        .await;
        let pool = sqlx::SqlitePool::connect(&format!(
            "sqlite:{}",
            fixture
                ._dir
                .path()
                .join("data/armillarium.sqlite3")
                .display()
        ))
        .await
        .unwrap();
        let trigger = if afterDecision {
            "CREATE TRIGGER injectDecisionWindow BEFORE INSERT ON WorkflowIterations WHEN NEW.Iteration=1 BEGIN SELECT RAISE(ABORT,'injected after decision'); END"
        } else {
            "CREATE TRIGGER injectDecisionWindow BEFORE UPDATE ON WorkflowIterations WHEN NEW.State='completed' BEGIN SELECT RAISE(ABORT,'injected before decision'); END"
        };
        sqlx::query(trigger).execute(&pool).await.unwrap();
        let (session, job) = fixture.launch().await;
        let failed = fixture.wait(&session, &job, JobState::Failed).await;
        let iterations = failed.workflowIterations.unwrap();
        assert_eq!(iterations.len(), 1);
        assert_eq!(
            iterations[0].state,
            if afterDecision {
                "completed"
            } else {
                "running"
            }
        );
        assert_eq!(
            fixture.probe.calls.lock().await["refine/iterations/0/write"],
            1
        );
        sqlx::query("DROP TRIGGER injectDecisionWindow")
            .execute(&pool)
            .await
            .unwrap();
        fixture
            .host
            .resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, &session, &job)
            .await
            .unwrap();
        let completed = fixture.wait(&session, &job, JobState::Completed).await;
        assert_eq!(
            flowOutput(&fixture, &session, &completed).await["iterations"],
            3
        );
        assert!(
            fixture
                .probe
                .calls
                .lock()
                .await
                .values()
                .all(|count| *count == 1)
        );
        assert_eq!(completed.workflowIterations.unwrap().len(), 3);
        pool.close().await;
        fixture.finish().await;
    }
}

struct RetryProbe {
    known: bool,
    calls: std::sync::atomic::AtomicUsize,
}
#[async_trait]
impl NodeExecutor for RetryProbe {
    fn specification(&self) -> NodeSpec {
        NodeSpec {
            kind: "retryProbe".into(),
            implementationDigest: digest(b"retryProbe"),
            configSchema: json!({"type":"object"}),
            inputSchema: json!({}),
            outputSchema: json!({}),
            sideEffect: SideEffect::None,
        }
    }
    fn resolve(&self, _: &Value) -> Result<WorkflowResolvedNode> {
        let spec = self.specification();
        Ok(WorkflowResolvedNode {
            kind: spec.kind,
            implementationDigest: spec.implementationDigest,
            inputSchema: spec.inputSchema,
            outputSchema: spec.outputSchema,
            retrySafety: WorkflowRetrySafety::ReadOnly,
        })
    }
    async fn failureCertainty(
        &self,
        _: &NodeContext,
        _: &Fault,
    ) -> Result<WorkflowExecutionCertainty> {
        Ok(if self.known {
            WorkflowExecutionCertainty::Failed
        } else {
            WorkflowExecutionCertainty::Unknown
        })
    }
    async fn execute(&self, context: &NodeContext, config: &Value, input: &Value) -> Result<Value> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if context.attempt == 1 || config["alwaysFail"] == true {
            return Err(Fault::new(
                "model.http",
                "Fixture temporary upstream failure",
            ));
        }
        Ok(input.clone())
    }
}

fn retryNode(delay: u64, alwaysFail: bool) -> Value {
    let mut value = dataNode(
        "retry",
        "retryProbe",
        json!(42),
        json!({"alwaysFail":alwaysFail}),
    );
    value["failurePolicy"] = json!({"mode":"retry","retryOn":["upstream"],"initialDelayMilliseconds":delay,"maxDelayMilliseconds":delay});
    value
}

#[tokio::test]
async fn dueRetryRunsWhileSiblingIsActiveAndFinalFailureDrainsIt() {
    let probe = Arc::new(RetryProbe {
        known: true,
        calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let fixture = Fixture::withNodes(
        definition(
            vec![
                retryNode(50, true),
                node("sibling", json!(1), json!({"wait":true})),
            ],
            json!({"$step":"retry","pointer":""}),
        ),
        vec![],
        vec![probe.clone()],
    )
    .await;
    let (session, job) = fixture.launch().await;
    let view = fixture.wait(&session, &job, JobState::Failed).await;
    assert_eq!(probe.calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert_eq!(fixture.probe.calls.lock().await["sibling"], 1);
    assert!(
        view.workflowSteps
            .unwrap()
            .iter()
            .all(|step| step.state != WorkflowStepState::Running)
    );
    assert_eq!(
        fixture
            .host
            .resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, &session, &job)
            .await
            .unwrap_err()
            .code,
        "workflow.attempts"
    );
    fixture.finish().await;
}

#[tokio::test]
async fn retryCannotDispatchAfterPauseAndCloseOrFailedDecisionCommit() {
    for failCommit in [false, true] {
        let probe = Arc::new(RetryProbe {
            known: true,
            calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let fixture = Fixture::withNodes(
            definition(
                vec![retryNode(1000, false)],
                json!({"$step":"retry","pointer":""}),
            ),
            vec![],
            vec![probe.clone()],
        )
        .await;
        let pool = sqlx::SqlitePool::connect(&format!(
            "sqlite:{}",
            fixture
                ._dir
                .path()
                .join("data/armillarium.sqlite3")
                .display()
        ))
        .await
        .unwrap();
        if failCommit {
            sqlx::query("CREATE TRIGGER rejectRetry BEFORE INSERT ON WorkflowWaits WHEN NEW.Kind='retry' BEGIN SELECT RAISE(ABORT,'injected retry failure'); END").execute(&pool).await.unwrap();
        }
        let (session, job) = fixture.launch().await;
        if failCommit {
            let view = fixture.wait(&session, &job, JobState::Failed).await;
            assert!(view.workflowWaits.unwrap().is_empty());
        } else {
            fixture.wait(&session, &job, JobState::Waiting).await;
            fixture
                .host
                .lifecycle(&ArmillaryHost::Caller::LocalOwner, &session, "pause")
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(1100)).await;
            assert_eq!(probe.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
            fixture
                .host
                .lifecycle(&ArmillaryHost::Caller::LocalOwner, &session, "close")
                .await
                .unwrap();
            fixture.wait(&session, &job, JobState::Cancelled).await;
        }
        assert_eq!(probe.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        pool.close().await;
        fixture.finish().await;
    }
}
#[tokio::test]
async fn retryParksReleasesSiblingsAndNeverRepeatsUnknownOutcomes() {
    for known in [true, false] {
        let probe = Arc::new(RetryProbe {
            known,
            calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let mut retry = node("retry", json!(42), json!({}));
        retry["kind"] = json!("retryProbe");
        retry["failurePolicy"] = json!({"mode":"retry","retryOn":["upstream"],"initialDelayMilliseconds":1000,"maxDelayMilliseconds":2000});
        let mut fixture = Fixture::withNodes(
            definition(
                vec![retry, node("sibling", json!(1), json!({}))],
                json!({"$step":"retry","pointer":""}),
            ),
            vec![],
            vec![probe.clone()],
        )
        .await;
        let (session, job) = fixture.launch().await;
        if known {
            let view = fixture.wait(&session, &job, JobState::Waiting).await;
            assert_eq!(fixture.probe.calls.lock().await["sibling"], 1);
            let attempt = view
                .workflowSteps
                .unwrap()
                .into_iter()
                .find(|step| step.nodeId == "retry")
                .unwrap();
            assert_eq!(attempt.state, WorkflowStepState::Failed);
            assert_eq!(attempt.retry.unwrap().failedAttempt, 1);
            let config = fixture.host.config.clone();
            fixture.host.stop().await;
            drop(fixture.host);
            fixture.host = Host::open(
                config,
                ArmillaryHost::HostExtensions {
                    workflowNodes: vec![fixture.probe.clone(), probe.clone()],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            let view = fixture.wait(&session, &job, JobState::Completed).await;
            assert_eq!(flowOutput(&fixture, &session, &view).await, json!(42));
            assert_eq!(probe.calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        } else {
            let view = fixture.wait(&session, &job, JobState::Failed).await;
            assert!(view.workflowWaits.unwrap().is_empty());
            assert_eq!(probe.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        }
        fixture.finish().await;
    }
}

#[tokio::test]
async fn explicitRecoverySupersedesARetryExpiredByASiblingTimeout() {
    let probe = Arc::new(RetryProbe {
        known: true,
        calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let mut retry = node("retry", json!(42), json!({}));
    retry["kind"] = json!("retryProbe");
    retry["maxAttempts"] = json!(3);
    retry["failurePolicy"] = json!({"mode":"retry","retryOn":["upstream"],"initialDelayMilliseconds":5000,"maxDelayMilliseconds":5000});
    let mut sibling = node("sibling", json!(1), json!({"wait":true}));
    sibling["timeoutSeconds"] = json!(1);
    let fixture = Fixture::withNodes(
        definition(vec![retry, sibling], json!({"$step":"retry","pointer":""})),
        vec![],
        vec![probe.clone()],
    )
    .await;
    let (session, job) = fixture.launch().await;
    let failed = fixture.wait(&session, &job, JobState::Failed).await;
    assert_eq!(failed.error.unwrap().code, "workflow.stepTimeout");
    assert_eq!(probe.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    // Recovery claims the expired retry instead of refusing it. The sibling
    // keeps its original deadline, so it times out again on its own.
    fixture
        .host
        .resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, &session, &job)
        .await
        .unwrap();
    let view = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let view = fixture
                .host
                .job(&ArmillaryHost::Caller::LocalOwner, &session, &job)
                .await
                .unwrap();
            if view.summary.state == JobState::Failed
                && view.summary.updatedAt != failed.summary.updatedAt
            {
                break view;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let steps = view.workflowSteps.unwrap();
    let retried = steps
        .iter()
        .find(|step| step.nodeId == "retry" && step.attempt == 2)
        .unwrap();
    assert_eq!(retried.state, WorkflowStepState::Completed);
    assert_eq!(retried.output, Some(json!(42)));
    assert!(steps.iter().all(|step| {
        step.error
            .as_ref()
            .is_none_or(|error| error.code != "workflow.retryConflict")
    }));
    assert_eq!(view.error.unwrap().code, "workflow.stepTimeout");
    assert_eq!(probe.calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    fixture.finish().await;
}

#[tokio::test]
async fn recoveringAnInterruptedLoopStepNeedsASecondAttempt() {
    for maxAttempts in [1, 2] {
        let mut child = body(json!(true));
        child["nodes"][0]["config"] = json!({"wait":true});
        child["nodes"][0]["maxAttempts"] = json!(maxAttempts);
        let mut refine = loopNode(1);
        refine["maxAttempts"] = json!(maxAttempts);
        let mut fixture = Fixture::withChildren(
            definition(vec![refine], json!({"$step":"refine","pointer":""})),
            vec![child],
        )
        .await;
        let (session, job) = fixture.launch().await;
        let running = |view: &JobView| {
            view.workflowSteps.as_ref().is_some_and(|steps| {
                steps
                    .iter()
                    .any(|step| step.nodeId == "write" && step.state == WorkflowStepState::Running)
            })
        };
        tokio::time::timeout(Duration::from_secs(15), async {
            while !running(
                &fixture
                    .host
                    .job(&ArmillaryHost::Caller::LocalOwner, &session, &job)
                    .await
                    .unwrap(),
            ) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        // The Host stops while the loop body's step is executing.
        let config = fixture.host.config.clone();
        fixture.host.stop().await;
        drop(fixture.host);
        fixture.host = Host::open(
            config,
            ArmillaryHost::HostExtensions {
                workflowNodes: vec![fixture.probe.clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let interrupted = fixture
            .host
            .job(&ArmillaryHost::Caller::LocalOwner, &session, &job)
            .await
            .unwrap();
        assert_eq!(interrupted.summary.state, JobState::Interrupted);
        fixture.probe.release.add_permits(1);
        let resumed = fixture
            .host
            .resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, &session, &job)
            .await;
        if maxAttempts == 1 {
            let code = match resumed {
                Err(error) => error.code,
                Ok(_) => tokio::time::timeout(Duration::from_secs(15), async {
                    loop {
                        let view = fixture
                            .host
                            .job(&ArmillaryHost::Caller::LocalOwner, &session, &job)
                            .await
                            .unwrap();
                        if view.summary.state == JobState::Failed {
                            break view.error.unwrap().code;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap(),
            };
            assert_eq!(code, "workflow.attempts");
        } else {
            resumed.unwrap();
            let view = fixture.wait(&session, &job, JobState::Completed).await;
            assert_eq!(
                flowOutput(&fixture, &session, &view).await["status"],
                "completed"
            );
        }
        fixture.finish().await;
    }
}
