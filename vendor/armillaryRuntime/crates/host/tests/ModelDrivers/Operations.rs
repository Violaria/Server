use super::*;
use ArmillaryCore::Gateway::Operations::{
    RemoteCompletion, RemoteOperationResult, RemoteTermination,
};
impl ExternalModel {
    pub(super) async fn remoteResult(
        &self,
        context: &ArmillaryCore::InferenceContext<'_>,
        operation: &ModelOperationResult,
        events: &dyn EventSink,
    ) -> Result<RemoteOperationResult> {
        assert_eq!(
            operation.origin,
            ArmillaryCore::Native::origin(context, "fixture.native")?
        );
        if self
            .evidence
            .remoteBlocked
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            let mut operation = operation.clone();
            operation.state = "running".into();
            return Ok(RemoteOperationResult::Pending {
                operation,
                response: "{\"state\":\"running\"}".into(),
            });
        }
        let mut remote = self.evidence.remote.lock().await;
        let (message, tokens, polled) = remote
            .get_mut(&operation.remoteId)
            .expect("existing remote job");
        if !*polled {
            *polled = true;
            let mut operation = operation.clone();
            operation.state = "running".into();
            return Ok(RemoteOperationResult::Pending {
                operation,
                response: "{\"state\":\"running\"}".into(),
            });
        }
        if self
            .evidence
            .remoteLoseReply
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(Fault::new("model.unavailable", "Fixture lost a GET reply"));
        }
        let usage = serde_json::from_value(json!({"quantities":[{"metric":"output","unit":"token","quantity":tokens.to_string(),"provenance":"reported"}]})).unwrap();
        events.usage(&usage).await?;
        Ok(RemoteOperationResult::Completed(Box::new(
            RemoteCompletion {
                output: ModelOutput {
                    message: message.clone(),
                    outputTokens: *tokens,
                },
                receipt: RemoteTermination {
                    origin: operation.origin.clone(),
                    remoteId: operation.remoteId.clone(),
                    state: "completed".into(),
                    response: "{\"fixture\":\"complete\"}".into(),
                    usage,
                },
            },
        )))
    }
}
#[tokio::test]
async fn backgroundMainChildSummaryAndWorkflowUseOriginalSampling() {
    exerciseNativeLoops(false, "background").await;
}
#[tokio::test]
async fn backgroundRoutedLoopsKeepTheFrozenTargetAndNativeToolContinuation() {
    exerciseNativeLoops(true, "background").await;
}

#[tokio::test]
async fn restartResumesOnlyKnownRemoteIdentityOnOriginalRunAndBudget() {
    use ArmillaryCore::Journal;
    use std::sync::atomic::Ordering;
    for known in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("evidence.txt"),
            "remote source survives Host restart",
        )
        .unwrap();
        let config: HostConfig = serde_json::from_value(json!({"dataDir":dir.path().join("data"),"workspaces":{"w":dir.path()},"readDescription":"Read text."})).unwrap();
        let evidence = Arc::new(Evidence::default());
        evidence.remoteBlocked.store(true, Ordering::SeqCst);
        evidence
            .remoteWithoutReceipt
            .store(!known, Ordering::SeqCst);
        let host = Host::open(config.clone(), extensions(&evidence))
            .await
            .unwrap();
        *evidence.responses.lock().await = Some(Arc::new(
            ArmillaryCore::Native::NativeResponses::new(Arc::new(host.store.clone())),
        ));
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "instances",0,json!({"id":"main","revision":1,"driver":"fixtureMain","endpoint":"http://127.0.0.1:1","resourceGroup":"shared","maxConcurrency":1,"parameters":{}})).await.unwrap();
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "bindings",0,json!({"id":"main","revision":1,"instance":{"id":"main","revision":1},"providerModel":"main","contextTokens":32768,"maxOutputTokens":128,"capabilities":["chat"],"parameters":{"native":{"exact":true}},"recipe":{"version":"1","profile":"background"}})).await.unwrap();
        crate::ModelRoutes::single(&host.store, "main", 1).await;
        host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "recipes",0,json!({"id":"r","revision":1,"modelRoute":{"id":"main","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":["Read"],"requireApproval":[]},"budget":{"maxTurns":4,"maxOutputTokens":512,"timeoutSeconds":60}})).await.unwrap();
        let session = host
            .createSession(
                &ArmillaryHost::Caller::LocalOwner,
                serde_json::from_value(json!({"recipe":{"id":"r","revision":1},"workspaceId":"w"}))
                    .unwrap(),
            )
            .await
            .unwrap()
            .id;
        let run = host
            .startRun(
                &ArmillaryHost::Caller::LocalOwner,
                &session,
                "original",
                serde_json::from_value(json!({"input":"Read source."})).unwrap(),
            )
            .await
            .unwrap();
        let attempt = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let page = host
                    .store
                    .gatewayUsage(
                        &serde_json::from_value(
                            json!({"fromUnixMs":0,"untilUnixMs":9007199254740991_u64,"limit":100}),
                        )
                        .unwrap(),
                    )
                    .await
                    .unwrap();
                if let Some(entry) = page
                    .items
                    .iter()
                    .find(|entry| entry.call.purpose == GatewayPurpose::Generate)
                    && !evidence.remote.lock().await.is_empty()
                    && (!known
                        || host
                            .store
                            .gatewayOperation(&entry.attempt.attemptId)
                            .await
                            .unwrap()
                            .is_some())
                {
                    break entry.attempt.attemptId.clone();
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let before = host
            .store
            .journal(&session, &run.id)
            .budgetState()
            .await
            .unwrap();
        host.stop().await;
        drop(host);
        let host = Host::open(config, extensions(&evidence)).await.unwrap();
        *evidence.responses.lock().await = Some(Arc::new(
            ArmillaryCore::Native::NativeResponses::new(Arc::new(host.store.clone())),
        ));
        evidence.remoteBlocked.store(false, Ordering::SeqCst);
        if known {
            tokio::time::timeout(Duration::from_secs(5), async {
                while host
                    .run(&ArmillaryHost::Caller::LocalOwner, &run.id)
                    .await
                    .unwrap()
                    .state
                    == RunState::Interrupted
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            wait(&host, &session, &run.id, false).await;
            let after = host
                .store
                .journal(&session, &run.id)
                .budgetState()
                .await
                .unwrap();
            assert_eq!(before.deadlineAt, after.deadlineAt);
            assert_eq!(after.turns, 2);
            assert_eq!(after.ownTokens, 8);
            assert!(
                host.store
                    .gatewayResponse(&attempt)
                    .await
                    .unwrap()
                    .is_some()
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
        } else {
            tokio::time::sleep(Duration::from_millis(250)).await;
            assert_eq!(
                host.run(&ArmillaryHost::Caller::LocalOwner, &run.id)
                    .await
                    .unwrap()
                    .state,
                RunState::Interrupted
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
                host.store
                    .gatewayOperation(&attempt)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert_eq!(
                host.store.gatewayAttempt(&attempt).await.unwrap().state,
                GatewayAttemptState::Uncertain
            );
        }
        host.stop().await;
    }
}

#[tokio::test]
async fn childAndWorkflowRecoveryReuseOriginalRemoteSamplingUnderNewEpoch() {
    use std::sync::atomic::Ordering;
    for childMode in [true, false] {
        let (_dir, host, evidence, session) = Candidates::setup(Value::Null).await;
        evidence.remoteBlocked.store(true, Ordering::SeqCst);
        let child = if childMode {
            Some(host.startAgent(&ArmillaryHost::Caller::LocalOwner, &session,"remote-child",&serde_json::from_value(json!({"agent":"helper","input":"Read evidence.","origin":{"kind":"host"},"contextMode":"empty","mode":"background","budget":{"maxTurns":4,"maxOutputTokens":512,"maxTokensPerTurn":128,"timeoutSeconds":30}})).unwrap()).await.unwrap())
        } else {
            let run = host
                .startRun(
                    &ArmillaryHost::Caller::LocalOwner,
                    &session,
                    "remote-flow",
                    serde_json::from_value(
                        json!({"input":"Run review.","workflow":{"workflow":"flow","input":{}}}),
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
            wait(&host, &session, &run.id, true).await;
            None
        };
        let entry = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let page = host
                    .store
                    .gatewayUsage(
                        &serde_json::from_value(
                            json!({"fromUnixMs":0,"untilUnixMs":9007199254740991_u64,"limit":100}),
                        )
                        .unwrap(),
                    )
                    .await
                    .unwrap();
                if let Some(entry) = page
                    .items
                    .into_iter()
                    .find(|entry| entry.call.purpose == GatewayPurpose::Generate)
                    && host
                        .store
                        .gatewayOperation(&entry.attempt.attemptId)
                        .await
                        .unwrap()
                        .is_some()
                {
                    break entry;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let old = ArmillaryCore::Gateway::Ledger::DispatchAuthority {
            owner: entry.call.owner.clone(),
            fence: entry.call.executionFence.clone(),
        };
        let config = host.config.clone();
        host.stop().await;
        drop(host);
        let host = Host::open(config, extensions(&evidence)).await.unwrap();
        *evidence.responses.lock().await = Some(Arc::new(
            ArmillaryCore::Native::NativeResponses::new(Arc::new(host.store.clone())),
        ));
        if let Some(child) = &child {
            host.recoverAgent(
                &ArmillaryHost::Caller::LocalOwner,
                &session,
                &child.agentId,
                &child.executionId,
                "resume-remote",
            )
            .await
            .unwrap();
        } else {
            let GatewayCallOwner::Workflow(owner) = &entry.call.owner else {
                panic!("workflow owner")
            };
            host.resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, &session, &owner.jobId)
                .await
                .unwrap();
        }
        assert!(
            host.store
                .authorizeGatewayOperation(&entry.attempt.attemptId, &old)
                .await
                .is_err()
        );
        evidence.remoteBlocked.store(false, Ordering::SeqCst);
        if let Some(child) = &child {
            let completed = host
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
                completed.state,
                AgentExecutionState::Completed,
                "{completed:?}"
            );
        } else {
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let jobs = host
                        .jobs(&ArmillaryHost::Caller::LocalOwner, &session, None)
                        .await
                        .unwrap();
                    if jobs.items[0].state == JobState::Completed {
                        break;
                    }
                    assert!(
                        !matches!(jobs.items[0].state, JobState::Failed | JobState::Cancelled),
                        "{:?}",
                        jobs.items[0]
                    );
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
        }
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
        let saved = host
            .store
            .gatewayAttempt(&entry.attempt.attemptId)
            .await
            .unwrap();
        assert_eq!(saved.executionBudget, entry.attempt.executionBudget);
        assert_eq!(saved.workflowBudget, entry.attempt.workflowBudget);
        assert_eq!(saved.state, GatewayAttemptState::Settled);
        host.stop().await;
    }
}

#[tokio::test]
async fn cancelledRemoteJobRetriesCleanupAfterRestartWithoutPublishingTools() {
    use ArmillaryCore::Journal;
    use std::sync::atomic::Ordering;
    let (_dir, host, evidence, session) = Candidates::setup(Value::Null).await;
    evidence.remoteBlocked.store(true, Ordering::SeqCst);
    evidence.cancelFailures.store(1, Ordering::SeqCst);
    let run = host
        .startRun(
            &ArmillaryHost::Caller::LocalOwner,
            &session,
            "cancel-remote",
            serde_json::from_value(json!({"input":"Read source."})).unwrap(),
        )
        .await
        .unwrap();
    let attempt = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let page = host
                .store
                .gatewayUsage(
                    &serde_json::from_value(
                        json!({"fromUnixMs":0,"untilUnixMs":9007199254740991_u64,"limit":100}),
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
            if let Some(entry) = page
                .items
                .into_iter()
                .find(|entry| entry.call.purpose == GatewayPurpose::Generate)
                && host
                    .store
                    .gatewayOperation(&entry.attempt.attemptId)
                    .await
                    .unwrap()
                    .is_some()
            {
                break entry.attempt.attemptId;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    host.cancel(&ArmillaryHost::Caller::LocalOwner, &run.id)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if host
                .store
                .gatewayAttempt(&attempt)
                .await
                .unwrap()
                .errorCode
                .as_deref()
                == Some("model.cleanupPending")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let config = host.config.clone();
    host.stop().await;
    drop(host);
    let host = Host::open(config, extensions(&evidence)).await.unwrap();
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            if host.store.gatewayAttempt(&attempt).await.unwrap().state
                == GatewayAttemptState::Settled
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let response = host.store.gatewayResponse(&attempt).await.unwrap().unwrap();
    assert_eq!(response.payload["remoteTermination"]["state"], "cancelled");
    let journal = host.store.journal(&session, &run.id);
    assert!(
        journal
            .messages()
            .await
            .unwrap()
            .iter()
            .all(|message| message.role != "assistant" && message.role != "tool")
    );
    let budget = journal.budgetState().await.unwrap();
    assert_eq!((budget.ownTokens, budget.reservedTokens), (4, 0));
    assert_eq!(
        host.run(&ArmillaryHost::Caller::LocalOwner, &run.id)
            .await
            .unwrap()
            .state,
        RunState::Cancelled
    );
    let calls = evidence.calls.lock().await;
    assert_eq!(
        calls.iter().filter(|call| call["kind"] == "infer").count(),
        1
    );
    assert_eq!(
        calls.iter().filter(|call| call["kind"] == "cancel").count(),
        2
    );
    drop(calls);
    host.stop().await;
}

#[tokio::test]
async fn aRecoveryRefusedForADisabledInstanceProceedsOnceItIsEnabled() {
    use ArmillaryCore::Journal;
    use std::sync::atomic::Ordering;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("evidence.txt"),
        "remote source survives Host restart",
    )
    .unwrap();
    let config: HostConfig = serde_json::from_value(json!({"dataDir":dir.path().join("data"),"workspaces":{"w":dir.path()},"readDescription":"Read text."})).unwrap();
    let evidence = Arc::new(Evidence::default());
    evidence.remoteBlocked.store(true, Ordering::SeqCst);
    evidence.remoteWithoutReceipt.store(false, Ordering::SeqCst);
    let host = Host::open(config.clone(), extensions(&evidence))
        .await
        .unwrap();
    *evidence.responses.lock().await = Some(Arc::new(ArmillaryCore::Native::NativeResponses::new(
        Arc::new(host.store.clone()),
    )));
    host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "instances",0,json!({"id":"main","revision":1,"driver":"fixtureMain","endpoint":"http://127.0.0.1:1","resourceGroup":"shared","maxConcurrency":1,"parameters":{}})).await.unwrap();
    Routes::publish(&host,"instancePolicies",json!({"id":"main","revision":1,"instance":{"id":"main","revision":1},"enabled":true})).await;
    host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "bindings",0,json!({"id":"main","revision":1,"instance":{"id":"main","revision":1},"providerModel":"main","contextTokens":32768,"maxOutputTokens":128,"capabilities":["chat"],"parameters":{"native":{"exact":true}},"recipe":{"version":"1","profile":"background"}})).await.unwrap();
    crate::ModelRoutes::single(&host.store, "main", 1).await;
    host.publishConfig(&ArmillaryHost::Caller::LocalOwner, "recipes",0,json!({"id":"r","revision":1,"modelRoute":{"id":"main","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":["Read"],"requireApproval":[]},"budget":{"maxTurns":4,"maxOutputTokens":512,"timeoutSeconds":60}})).await.unwrap();
    let session = host
        .createSession(
            &ArmillaryHost::Caller::LocalOwner,
            serde_json::from_value(json!({"recipe":{"id":"r","revision":1},"workspaceId":"w"}))
                .unwrap(),
        )
        .await
        .unwrap()
        .id;
    let run = host
        .startRun(
            &ArmillaryHost::Caller::LocalOwner,
            &session,
            "original",
            serde_json::from_value(json!({"input":"Read source."})).unwrap(),
        )
        .await
        .unwrap();
    let attempt = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let page = host
                .store
                .gatewayUsage(
                    &serde_json::from_value(
                        json!({"fromUnixMs":0,"untilUnixMs":9007199254740991_u64,"limit":100}),
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
            if let Some(entry) = page
                .items
                .iter()
                .find(|entry| entry.call.purpose == GatewayPurpose::Generate)
                && !evidence.remote.lock().await.is_empty()
                && (false
                    || host
                        .store
                        .gatewayOperation(&entry.attempt.attemptId)
                        .await
                        .unwrap()
                        .is_some())
            {
                break entry.attempt.attemptId.clone();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let before = host
        .store
        .journal(&session, &run.id)
        .budgetState()
        .await
        .unwrap();
    host.stop().await;
    drop(host);
    let _ = (attempt, before);
    // The instance is disabled while no Host runs, so the first recovery scan
    // after the restart already finds it disabled.
    let store = ArmillaryStore::Store::open(&config.dataDir).await.unwrap();
    {
        use ArmillaryCore::Gateway::GatewayConfigurationStore;
        store.publishGatewayConfiguration(&serde_json::from_value(json!({"operationId":id(),"expectedRevision":1,"configuration":{"kind":"instancePolicies","value":{"id":"main","revision":2,"instance":{"id":"main","revision":1},"enabled":false}}})).unwrap()).await.unwrap();
    }
    store.close().await;
    let host = Host::open(config, extensions(&evidence)).await.unwrap();
    *evidence.responses.lock().await = Some(Arc::new(ArmillaryCore::Native::NativeResponses::new(
        Arc::new(host.store.clone()),
    )));
    evidence.remoteBlocked.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        host.run(&ArmillaryHost::Caller::LocalOwner, &run.id)
            .await
            .unwrap()
            .state,
        RunState::Interrupted
    );
    // Enabling the instance is the only change: no Run or remote operation moves.
    Routes::publish(&host,"instancePolicies",json!({"id":"main","revision":3,"instance":{"id":"main","revision":1},"enabled":true})).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while host
            .run(&ArmillaryHost::Caller::LocalOwner, &run.id)
            .await
            .unwrap()
            .state
            == RunState::Interrupted
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the enabled instance must let the refused recovery proceed");
    wait(&host, &session, &run.id, false).await;
    host.stop().await;
}
