use super::*;
use ArmillaryCore::{Control, Journal, SessionContext, ToolHost, Workflow::NodeContext};
use ArmillaryTools::{Tools, Workers, Workspace};
use std::collections::BTreeMap;

fn writer(name: &str) -> Value {
    node(
        name,
        "toolWithEffects",
        json!({"path":format!("{name}.txt"),"expectedVersion":"missing","content":"approved effect 星"}),
        json!({"tool":"Write"}),
    )
}
async fn pending(host: &Host, session: &str, count: usize) -> Vec<ApprovalView> {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let snapshot = host
                .snapshot(&ArmillaryHost::Caller::LocalOwner, session)
                .await
                .unwrap();
            let approvals: Vec<ApprovalView> =
                serde_json::from_value(snapshot["approvals"].clone()).unwrap();
            let approvals: Vec<_> = approvals
                .into_iter()
                .filter(|approval| approval.status == "pending" && approval.workflow.is_some())
                .collect();
            if approvals.len() == count {
                return approvals;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn parallelEffectApprovalsAreScopedAndParentRunStaysCompleted() {
    let fixture = Fixture::new(vec![writer("left"), writer("right")]).await;
    let (sessionId, jobId) = fixture.launch().await;
    let approvals = pending(&fixture.host, &sessionId, 2).await;
    assert_eq!(
        fixture
            .host
            .run(&ArmillaryHost::Caller::LocalOwner, &approvals[0].runId)
            .await
            .unwrap()
            .state,
        RunState::Completed
    );
    assert_ne!(approvals[0].workflow, approvals[1].workflow);
    for approval in approvals {
        let scope = approval.workflow.as_ref().unwrap();
        assert_eq!(scope.jobId, jobId);
        assert_eq!(scope.attempt, 1);
        assert!(
            !fixture
                .dir
                .path()
                .join(format!("{}.txt", scope.stepPath))
                .exists()
        );
        assert!(
            fixture
                .host
                .decidePreparedApproval(
                    &ArmillaryHost::Caller::LocalOwner,
                    &approval.id,
                    "approve",
                    Some("wrong")
                )
                .await
                .is_err()
        );
        fixture
            .host
            .decidePreparedApproval(
                &ArmillaryHost::Caller::LocalOwner,
                &approval.id,
                "approve",
                approval.preview.as_ref().map(|preview| preview.Digest()),
            )
            .await
            .unwrap();
    }
    let done = fixture.wait(&sessionId, &jobId, JobState::Completed).await;
    assert_eq!(done.preview.job.sideEffect, SideEffect::Reconcile);
    for path in ["left", "right"] {
        let page = fixture
            .host
            .workflowActivities(
                &ArmillaryHost::Caller::LocalOwner,
                &sessionId,
                &jobId,
                path,
                0,
            )
            .await
            .unwrap();
        assert!(page.items[0].result.as_ref().unwrap()["receipt"].is_object());
        assert_eq!(page.items[0].approval.as_ref().unwrap().status, "approved");
        assert_eq!(
            page.items[0]
                .approval
                .as_ref()
                .unwrap()
                .decider
                .as_ref()
                .and_then(|d| d.actor.clone()),
            Some(ArmillaryHost::Caller::LocalOwner.actor())
        );
        assert_ne!(page.items[0].reconciliationRequired, Some(true));
    }
    fixture.host.stop().await;
}

#[tokio::test]
async fn deniedDriftedAndCancelledEffectsNeverReplayOrNeedReconciliation() {
    for mode in ["deny", "drift", "cancel"] {
        let fixture = Fixture::new(vec![writer("write")]).await;
        let (sessionId, jobId) = fixture.launch().await;
        let approval = pending(&fixture.host, &sessionId, 1).await.remove(0);
        if mode == "cancel" {
            fixture
                .host
                .cancelJob(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId)
                .await
                .unwrap();
            fixture.wait(&sessionId, &jobId, JobState::Cancelled).await;
            assert!(!fixture.host.store.holdsJobPermit(&jobId).await.unwrap());
            assert!(
                fixture
                    .host
                    .decidePreparedApproval(
                        &ArmillaryHost::Caller::LocalOwner,
                        &approval.id,
                        "approve",
                        approval.preview.as_ref().map(|preview| preview.Digest())
                    )
                    .await
                    .is_err()
            );
            let page = fixture
                .host
                .workflowActivities(
                    &ArmillaryHost::Caller::LocalOwner,
                    &sessionId,
                    &jobId,
                    "write",
                    0,
                )
                .await
                .unwrap();
            assert_eq!(page.items[0].approval.as_ref().unwrap().status, "expired");
            assert_ne!(page.items[0].reconciliationRequired, Some(true));
        } else {
            if mode == "drift" {
                std::fs::write(fixture.dir.path().join("write.txt"), "external edit").unwrap();
            }
            fixture
                .host
                .decidePreparedApproval(
                    &ArmillaryHost::Caller::LocalOwner,
                    &approval.id,
                    if mode == "deny" { "deny" } else { "approve" },
                    approval.preview.as_ref().map(|preview| preview.Digest()),
                )
                .await
                .unwrap();
            fixture.wait(&sessionId, &jobId, JobState::Failed).await;
            let before = fixture
                .host
                .workflowActivities(
                    &ArmillaryHost::Caller::LocalOwner,
                    &sessionId,
                    &jobId,
                    "write",
                    0,
                )
                .await
                .unwrap();
            // Terminal journal state precedes supervisor cleanup. The API explicitly
            // reports workflow.busy during that interval; retry only that condition.
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    match fixture
                        .host
                        .resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, &sessionId, &jobId)
                        .await
                    {
                        Ok(_) => break,
                        Err(error) if error.code == "workflow.busy" => {
                            tokio::time::sleep(Duration::from_millis(10)).await
                        }
                        Err(error) => panic!("Unexpected resume failure: {error:?}"),
                    }
                }
            })
            .await
            .unwrap();
            fixture.wait(&sessionId, &jobId, JobState::Failed).await;
            assert_eq!(
                fixture
                    .host
                    .workflowActivities(
                        &ArmillaryHost::Caller::LocalOwner,
                        &sessionId,
                        &jobId,
                        "write",
                        0
                    )
                    .await
                    .unwrap(),
                before
            );
        }
        if mode == "drift" {
            assert_eq!(
                std::fs::read_to_string(fixture.dir.path().join("write.txt")).unwrap(),
                "external edit"
            );
        } else {
            assert!(!fixture.dir.path().join("write.txt").exists());
        }
        fixture.host.stop().await;
    }
}

const EFFECT_EXIT_ENV: &str = "ARMILLARY_WORKFLOW_EFFECT_EXIT";

// Runs in the child process: performs the approved write and exits before the step commits.
async fn exitProcessAfterTheApprovedEffect(path: String) {
    let mode = std::env::var("ARMILLARY_WORKFLOW_EFFECT_MODE").unwrap();
    let fixture = Fixture::new(vec![writer("write")]).await;
    let (sessionId, jobId) = fixture.launch().await;
    let approval = pending(&fixture.host, &sessionId, 1).await.remove(0);
    fixture.wait(&sessionId, &jobId, JobState::Waiting).await;
    fixture.host.stop().await;
    let store = &fixture.host.store;
    store
        .decidePreparedApproval(
            &approval.id,
            "approve",
            approval.preview.as_ref().map(ToolPreview::Digest),
        )
        .await
        .unwrap();
    store.queueWorkflowWakeup(&sessionId, &jobId).await.unwrap();
    store.startJob(&sessionId, &jobId).await.unwrap();
    let definition: WorkflowNode = serde_json::from_value(writer("write")).unwrap();
    let step = store
        .beginWorkflowStep(
            &sessionId,
            &jobId,
            "write",
            &definition,
            &definition.input,
            false,
        )
        .await
        .unwrap();
    let job = store.job(&sessionId, &jobId).await.unwrap();
    let session = SessionContext {
        worktreeId: None,
        modelTools: Default::default(),
        gatewaySelection: None,
        modelControls: None,
        sessionId: sessionId.clone(),
        runId: job.summary.runId.clone(),
        workspaceId: "work".into(),
        snapshot: store.sessionSnapshot(&sessionId).await.unwrap(),
        control: Arc::new(Control::default()),
    };
    let context = NodeContext {
        deadline: tokio::time::Instant::now() + std::time::Duration::from_secs(60),
        session: session.clone(),
        workflowId: jobId.clone(),
        nodeId: "write".into(),
        stepPath: "write".into(),
        attempt: step.attempt,
    };
    let journal = store
        .workflowJournal(context, None, json!({}))
        .await
        .unwrap();
    let tools = Tools::new(
        BTreeMap::from([("work".into(), Workspace::open(fixture.dir.path()).unwrap())]),
        Workers::default(),
        String::new(),
    )
    .unwrap()
    .withFileTools(fixture.host.config.toolDescriptions.clone())
    .unwrap();
    let call = ToolCall {
        id: "node".into(),
        name: "Write".into(),
        arguments: definition.input,
    };
    let preview = tools.prepare(&session, &call).await.unwrap().unwrap();
    assert!(
        journal
            .approval(
                &call,
                Some(&preview),
                &ArmillaryCore::ToolAttributePolicy::plain(&call.name),
                None,
                &session.control.cancel
            )
            .await
            .unwrap()
    );
    journal
        .beginPreparedCall(
            &call,
            &SideEffect::Reconcile,
            Some(&preview),
            &ArmillaryCore::ToolAttributePolicy::plain(&call.name),
        )
        .await
        .unwrap();
    let result = tools
        .invokePrepared(&session, &call, Some(&preview), journal.as_ref())
        .await
        .unwrap();
    assert!(!result.isError);
    if mode == "known" {
        journal.recordCallResult(&result).await.unwrap();
    }
    std::fs::write(
        path,
        json!({"config":fixture.host.config,"session":sessionId,"job":jobId,"result":result})
            .to_string(),
    )
    .unwrap();
    std::process::exit(76);
}

async fn assertUnknownEffectRequiresOwnedReconciliation(
    host: &Host,
    session: &str,
    job: &str,
    page: &WorkflowActivityPage,
    saved: &Value,
) {
    let sequence = page.items[0].sequence.parse().unwrap();
    assert_eq!(
        host.job(&ArmillaryHost::Caller::LocalOwner, session, job)
            .await
            .unwrap()
            .summary
            .state,
        JobState::ReconcileRequired
    );
    assert!(
        host.resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, session, job)
            .await
            .is_err()
    );
    assert_eq!(page.items[0].reconciliationRequired, Some(true));
    let mut request = WorkflowReconcileRequest {
        result: serde_json::from_value(saved["result"].clone()).unwrap(),
        note: "Verified persisted file and approved receipt".into(),
    };
    let actual = request.result.callId.clone();
    request.result.callId = "foreign".into();
    assert!(
        host.reconcileWorkflowActivity(
            &ArmillaryHost::Caller::LocalOwner,
            session,
            job,
            sequence,
            &request
        )
        .await
        .is_err()
    );
    request.result.callId = actual;
    assert!(
        host.reconcileWorkflowActivity(
            &ArmillaryHost::Caller::LocalOwner,
            "foreign",
            job,
            sequence,
            &request
        )
        .await
        .is_err()
    );
    assert!(
        host.reconcileJob(
            &ArmillaryHost::Caller::LocalOwner,
            session,
            job,
            &serde_json::from_value(
                json!({"outcome":{"content":{},"isError":false,"artifacts":[]},"note":"bypass"})
            )
            .unwrap()
        )
        .await
        .is_err()
    );
    host.reconcileWorkflowActivity(
        &ArmillaryHost::Caller::LocalOwner,
        session,
        job,
        sequence,
        &request,
    )
    .await
    .unwrap();
    assert!(
        host.store
            .events(session, 0, 1000)
            .await
            .unwrap()
            .iter()
            .any(
                |event| event.actor == Some(ArmillaryHost::Caller::LocalOwner.actor())
                    && event.payload["reconciliationNote"] == request.note
            )
    );
    assert!(
        host.reconcileWorkflowActivity(
            &ArmillaryHost::Caller::LocalOwner,
            session,
            job,
            sequence,
            &request
        )
        .await
        .is_err()
    );
}

async fn assertRecoveryAfterEffectExit(mode: &str) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("exit.json");
    let status = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "WorkflowEffects::actualEffectExitRequiresInvestigationOrReusesConfirmedResult",
            "--nocapture",
        ])
        .env(EFFECT_EXIT_ENV, &path)
        .env("ARMILLARY_WORKFLOW_EFFECT_MODE", mode)
        .status()
        .await
        .unwrap();
    assert_eq!(status.code(), Some(76));
    let saved: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let config: HostConfig = serde_json::from_value(saved["config"].clone()).unwrap();
    let root = config.dataDir.parent().unwrap().to_owned();
    let host = Host::open(config, ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    let session = saved["session"].as_str().unwrap();
    let job = saved["job"].as_str().unwrap();
    let page = host
        .workflowActivities(&ArmillaryHost::Caller::LocalOwner, session, job, "write", 0)
        .await
        .unwrap();
    if mode == "unknown" {
        assertUnknownEffectRequiresOwnedReconciliation(&host, session, job, &page, &saved).await;
    }
    assert_eq!(
        host.job(&ArmillaryHost::Caller::LocalOwner, session, job)
            .await
            .unwrap()
            .summary
            .state,
        JobState::Interrupted
    );
    std::fs::write(root.join("write.txt"), "later external edit").unwrap();
    host.resumeWorkflow(&ArmillaryHost::Caller::LocalOwner, session, job)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let state = host
                .job(&ArmillaryHost::Caller::LocalOwner, session, job)
                .await
                .unwrap()
                .summary
                .state;
            if state == JobState::Completed {
                break;
            }
            assert!(
                matches!(state, JobState::Queued | JobState::Running),
                "{state:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        std::fs::read_to_string(root.join("write.txt")).unwrap(),
        "later external edit"
    );
    assert_eq!(
        host.workflowActivities(&ArmillaryHost::Caller::LocalOwner, session, job, "write", 0)
            .await
            .unwrap()
            .items
            .len(),
        1
    );
    host.stop().await;
    drop(host);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn actualEffectExitRequiresInvestigationOrReusesConfirmedResult() {
    if let Ok(path) = std::env::var(EFFECT_EXIT_ENV) {
        exitProcessAfterTheApprovedEffect(path).await;
    }
    for mode in ["known", "unknown"] {
        assertRecoveryAfterEffectExit(mode).await;
    }
}

#[tokio::test]
async fn effectAgentContinuesReasoningOnlyAfterOwnedApproval() {
    let mut node = agent("effect");
    node["kind"] = json!("agentWithEffects");
    node["config"]["tools"] = json!(["Write"]);
    let fixture = Fixture::new(vec![node]).await;
    let (sessionId, jobId) = fixture.launch().await;
    let approval = pending(&fixture.host, &sessionId, 1).await.remove(0);
    assert!(!fixture.dir.path().join("agent.txt").exists());
    assert_eq!(
        fixture
            .backend
            .requests
            .lock()
            .await
            .iter()
            .filter(|request| request["model"] == "helper")
            .count(),
        1
    );
    fixture
        .host
        .decidePreparedApproval(
            &ArmillaryHost::Caller::LocalOwner,
            &approval.id,
            "approve",
            approval.preview.as_ref().map(|preview| preview.Digest()),
        )
        .await
        .unwrap();
    let done = fixture.wait(&sessionId, &jobId, JobState::Completed).await;
    assert_eq!(
        done.workflowSteps.unwrap()[0].output.as_ref().unwrap()["turns"],
        2
    );
    assert_eq!(
        std::fs::read_to_string(fixture.dir.path().join("agent.txt")).unwrap(),
        "agent effect"
    );
    fixture.host.stop().await;
}

#[tokio::test]
async fn confirmedWorkflowKeepsNodeApprovalSeparateAndExpiresItsPreviewAcrossRestart() {
    let mut fixture = Fixture::new(vec![writer("write")]).await;
    let owner = ArmillaryHost::Caller::LocalOwner;
    let session = fixture.session().await.unwrap().id;
    let mut selector: WorkflowRunInput =
        serde_json::from_value(json!({"workflow":"flow","input":{}})).unwrap();
    let preview = fixture
        .host
        .previewWorkflowSubmission(&owner, &session, &selector)
        .await
        .unwrap();
    selector.confirmationDigest = Some(preview.confirmationDigest);
    let request: RunRequest =
        serde_json::from_value(json!({"input":"launch","workflow":selector})).unwrap();
    let mut changed = request.clone();
    changed.workflow.as_mut().unwrap().input = json!({"updated":true});
    assert_eq!(
        fixture
            .host
            .startRun(&owner, &session, "launch", changed)
            .await
            .unwrap_err()
            .code,
        "workflow.confirmationChanged"
    );
    let run = fixture
        .host
        .startRun(&owner, &session, "launch", request.clone())
        .await
        .unwrap();
    assert_eq!(run.actor, Some(owner.actor()));
    let approval = pending(&fixture.host, &session, 1).await.remove(0);
    let effect = fixture
        .host
        .runEffect(&owner, &run.id, ArmillaryCore::Engine::WORKFLOW_SUBMISSION)
        .await
        .unwrap();
    assert_eq!(effect.actor, run.actor);
    assert_eq!(effect.authority.workspaceId, "work");
    assert_eq!(effect.attempts.len(), 1);
    assert_eq!(effect.attempts[0].state, EffectAttemptState::Settled);
    assert!(effect.approval.is_none());
    let snapshot = fixture.host.snapshot(&owner, &session).await.unwrap();
    assert!(
        snapshot["messages"]
            .as_array()
            .unwrap()
            .iter()
            .all(|m| m["role"] != "assistant" && m["role"] != "tool")
    );
    let job = approval.workflow.as_ref().unwrap().jobId.clone();
    let waiting = fixture.wait(&session, &job, JobState::Waiting).await;
    assert_eq!(waiting.workflowWaits.unwrap()[0].kind, "approval");
    let config = fixture.host.config.clone();
    fixture.host.stop().await;
    drop(fixture.host);
    let file = fixture.dir.path().join("write.txt");
    std::fs::write(&file, "edited during restart").unwrap();
    fixture.host = Host::open(config, Default::default()).await.unwrap();
    let decision = fixture
        .host
        .decidePreparedApproval(
            &owner,
            &approval.id,
            "approve",
            approval.preview.as_ref().map(ToolPreview::Digest),
        )
        .await
        .unwrap();
    assert_eq!(
        decision.decider.as_ref().and_then(|d| d.actor.clone()),
        Some(owner.actor())
    );
    fixture.wait(&session, &job, JobState::Failed).await;
    let page = fixture
        .host
        .workflowActivities(&owner, &session, &job, "write", 0)
        .await
        .unwrap();
    assert_ne!(page.items[0].reconciliationRequired, Some(true));
    let replay = fixture
        .host
        .startRun(&owner, &session, "launch", request)
        .await
        .unwrap();
    assert_eq!(replay.id, run.id);
    assert_eq!(
        fixture
            .host
            .runEffect(&owner, &run.id, ArmillaryCore::Engine::WORKFLOW_SUBMISSION)
            .await
            .unwrap(),
        effect
    );
    assert_eq!(
        std::fs::read_to_string(file).unwrap(),
        "edited during restart"
    );
    fixture.host.stop().await;
}

#[tokio::test]
async fn parkedApprovalsReleaseJobCapacityAndCannotOutliveTheIssuingKey() {
    let fixture = Fixture::new(vec![writer("write")]).await;
    let owner = ArmillaryHost::Caller::LocalOwner;
    let access = json!({"scopes":["sessions:read","sessions:write"],"grants":{"recipes":{"kind":"all"},"workspaces":{"kind":"all"},"models":{"kind":"all"}}});
    fixture
        .host
        .createPrincipal(
            &owner,
            serde_json::from_value(json!({"id":"runner","name":"Runner","access":access})).unwrap(),
        )
        .await
        .unwrap();
    let key = fixture
        .host
        .createKey(
            &owner,
            "runner",
            serde_json::from_value(json!({"name":"workflow","access":access})).unwrap(),
        )
        .await
        .unwrap();
    let (caller, _) = fixture.host.authenticate(&key.secret).await.unwrap();
    let mut parked = Vec::new();
    // The fixture admits at most two Jobs. All three reach permission waits
    // without any operator having to approve one to free a slot.
    for _ in 0..3 {
        let session = fixture.session().await.unwrap().id;
        let mut selector: WorkflowRunInput =
            serde_json::from_value(json!({"workflow":"flow","input":{}})).unwrap();
        let preview = fixture
            .host
            .previewWorkflowSubmission(&caller, &session, &selector)
            .await
            .unwrap();
        selector.confirmationDigest = Some(preview.confirmationDigest);
        let request =
            serde_json::from_value(json!({"input":"launch","workflow":selector})).unwrap();
        let run = fixture
            .host
            .startRun(&caller, &session, "launch", request)
            .await
            .unwrap();
        let effectId = ArmillaryCore::Engine::WORKFLOW_SUBMISSION;
        let approval = pending(&fixture.host, &session, 1).await.remove(0);
        let effect = fixture
            .host
            .runEffect(&owner, &run.id, effectId)
            .await
            .unwrap();
        assert_eq!(
            effect.authority.keyId.as_deref(),
            Some(key.key.keyId.as_str())
        );
        assert_eq!(effect.actor, Some(caller.actor()));
        let job = approval.workflow.as_ref().unwrap().jobId.clone();
        fixture.wait(&session, &job, JobState::Waiting).await;
        assert!(!fixture.host.store.holdsJobPermit(&job).await.unwrap());
        parked.push((session, job, approval));
    }
    fixture
        .host
        .revokeKey(&ArmillaryHost::Caller::LocalOwner, "runner", &key.key.keyId)
        .await
        .unwrap();
    for (session, job, approval) in parked {
        fixture
            .host
            .decidePreparedApproval(
                &owner,
                &approval.id,
                "approve",
                approval.preview.as_ref().map(ToolPreview::Digest),
            )
            .await
            .unwrap();
        let failed = fixture.wait(&session, &job, JobState::Failed).await;
        assert_eq!(failed.error.unwrap().code, "auth.scopeMissing");
    }
    assert!(!fixture.dir.path().join("write.txt").exists());
    fixture.host.stop().await;
}

#[tokio::test]
async fn automaticApprovalWakesAParkedNodeAndRecordsTheMode() {
    let fixture = Fixture::new(vec![writer("write")]).await;
    let (session, job) = fixture.launch().await;
    let approval = pending(&fixture.host, &session, 1).await.remove(0);
    fixture.wait(&session, &job, JobState::Waiting).await;
    let owner = ArmillaryHost::Caller::LocalOwner;
    fixture
        .host
        .setApprovalMode(
            &owner,
            &session,
            serde_json::from_value(json!({"mode":"approveAll"})).unwrap(),
        )
        .await
        .unwrap();
    fixture.wait(&session, &job, JobState::Completed).await;
    let activity = fixture
        .host
        .workflowActivities(&owner, &session, &job, "write", 0)
        .await
        .unwrap();
    let decided = activity.items[0].approval.as_ref().unwrap();
    assert_eq!(decided.id, approval.id);
    let decider = decided.decider.as_ref().unwrap();
    assert_eq!(decider.kind, "approvalMode");
    assert_eq!(decider.setBy, "localOwner");
    assert_eq!(
        std::fs::read_to_string(fixture.dir.path().join("write.txt")).unwrap(),
        "approved effect 星"
    );
    fixture.host.stop().await;
}
