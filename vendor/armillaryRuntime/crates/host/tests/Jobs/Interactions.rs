use super::*;
use ArmillaryTools::{
    Executable, ExecutionConfig, Tools, Workers, Workspace,
    Pty::{TerminalConfig, TerminalJobExecutor},
};
use std::{os::unix::process::CommandExt, path::Path};

fn executable(path: impl AsRef<Path>) -> Executable {
    Executable {
        path: path.as_ref().to_owned(),
        sha256: ArmillaryCore::digest(&std::fs::read(path).unwrap()),
    }
}

fn terminalManager(store: &Store, root: &Path, seconds: u64) -> Arc<JobManager> {
    terminalManagerWith(store, root, seconds, false)
}

fn terminalManagerWith(
    store: &Store,
    root: &Path,
    seconds: u64,
    supervised: bool,
) -> Arc<JobManager> {
    let workspace = root.join("work");
    std::fs::create_dir_all(&workspace).unwrap();
    let execution = ExecutionConfig {
        driver: "bubblewrap".into(),
        launcher: executable("/usr/bin/bwrap"),
        programs: BTreeMap::from([("bash".into(), executable("/usr/bin/bash"))]),
        description: "Approved terminal fixture".into(),
        timeoutSeconds: seconds,
        outputLimitBytes: 4096,
    };
    let terminal = TerminalConfig {
        holder: executable(std::env::var_os("ARMILLARY_PTY_TEST_HOLDER").expect("Build armillaryPty and set ARMILLARY_PTY_TEST_HOLDER before terminal integration tests")),
        interactionDescription: "Send explicitly approved terminal input or resize".into(),
        supervised,
    };
    let tools = Arc::new(
        Tools::new(
            BTreeMap::from([("work".into(), Workspace::open(&workspace).unwrap())]),
            Workers::default(),
            "Read".into(),
        )
        .unwrap()
        .withExecution(Some(execution.clone()))
        .unwrap(),
    );
    let executor =
        TerminalJobExecutor::new(tools, execution, &terminal, root.join("holders")).unwrap();
    let mut config = config();
    config.terminal = Some(terminal);
    JobManager::new(store.clone(), config, vec![Arc::new(executor)]).unwrap()
}

async fn terminal(
    store: &Store,
    manager: &Arc<JobManager>,
    context: &SessionContext,
    script: &str,
) -> String {
    let accepted = submit(manager, store, context, "terminal", "terminal", json!({"command":{"program":"bash","arguments":["-c",script]},"size":{"rows":24,"columns":80}})).await;
    let id = accepted.content["jobId"].as_str().unwrap().to_owned();
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            if manager.observe("session", &id, "0").await.is_ok() {
                break;
            }
            let job = store.job("session", &id).await.unwrap();
            assert!(
                matches!(job.summary.state, JobState::Queued | JobState::Running),
                "{job:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    id
}

fn input(sequence: &str, data: &str) -> JobInteractionRequest {
    JobInteractionRequest {
        sequence: sequence.into(),
        operation: json!({"kind":"input","data":data}),
    }
}

async fn interact(
    manager: &JobManager,
    id: &str,
    request: &JobInteractionRequest,
) -> JobInteractionReceipt {
    let preview = manager
        .prepareInteraction("session", id, request)
        .await
        .unwrap();
    manager
        .interactPrepared("session", id, "operator", request, &preview)
        .await
        .unwrap()
}

#[tokio::test]
async fn terminalAdoptionKeepsIdentityAndDoesNotRepeatCommandsOrInput() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(&root.path().join("data")).await.unwrap();
    let context = context(&store).await;
    let manager = terminalManager(&store, root.path(), 25);
    let id = terminal(&store, &manager, &context, "printf 'start\\n' >> started; read -r value; printf '%s\\n' \"$value\" >> inputs; read -r next; stty size; printf '%s\\n' \"$next\"").await;
    let original = store.jobBinding("session", &id).await.unwrap().unwrap();
    let first = input("1", "5pif5pyICg==");
    let receipt = interact(&manager, &id, &first).await;
    manager.stop().await;
    waitJob(&store, &id, JobState::ReconcileRequired).await;
    let manager = terminalManager(&store, root.path(), 25);
    store.recover().await.unwrap();
    manager.recoverBindings().await.unwrap();
    assert_eq!(
        store.jobBinding("session", &id).await.unwrap().unwrap(),
        original
    );
    assert_eq!(interact(&manager, &id, &first).await, receipt);
    let resize = JobInteractionRequest {
        sequence: "2".into(),
        operation: json!({"kind":"resize","size":{"rows":41,"columns":99}}),
    };
    interact(&manager, &id, &resize).await;
    interact(&manager, &id, &input("3", "ZG9uZQo=")).await;
    let completed = waitJob(&store, &id, JobState::Completed).await;
    assert!(
        completed.outcome.unwrap().content["text"]
            .as_str()
            .unwrap()
            .contains("41 99")
    );
    assert_eq!(
        std::fs::read_to_string(root.path().join("work/started")).unwrap(),
        "start\n"
    );
    assert_eq!(
        std::fs::read_to_string(root.path().join("work/inputs")).unwrap(),
        "星月\n"
    );
    manager.stop().await;
}

#[tokio::test]
async fn pendingInputCanRecoverItsReceiptButCannotAdvanceOrChange() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(&root.path().join("data")).await.unwrap();
    let context = context(&store).await;
    let manager = terminalManager(&store, root.path(), 20);
    let id = terminal(
        &store,
        &manager,
        &context,
        "read -r line; printf '%s\\n' \"$line\" >> inputs; read -r next",
    )
    .await;
    let request = input("1", "b25jZQo=");
    let preview = manager
        .prepareInteraction("session", &id, &request)
        .await
        .unwrap();
    let ToolPreview::JobInteraction(ref prepared) = preview else {
        panic!()
    };
    assert!(
        store
            .beginJobInteraction("session", "operator", prepared)
            .await
            .unwrap()
            .is_none()
    );
    // Simulate loss after holder acceptance but before committing the Store receipt.
    let binding = store.jobBinding("session", &id).await.unwrap().unwrap();
    let identity =
        serde_json::from_value(binding.value["launch"]["ticket"]["identity"].clone()).unwrap();
    let client = ArmillaryTools::Pty::PtyClient::new(
        Path::new(binding.value["directory"].as_str().unwrap()),
        identity,
    );
    client
        .request(
            serde_json::from_value(json!({"kind":"input","sequence":"1","data":"b25jZQo="}))
                .unwrap(),
        )
        .await
        .unwrap();
    let next = input("2", "dHdvCg==");
    let nextPreview = manager
        .prepareInteraction("session", &id, &next)
        .await
        .unwrap();
    assert_eq!(
        manager
            .interactPrepared("session", &id, "operator", &next, &nextPreview)
            .await
            .unwrap_err()
            .code,
        "job.interactionPending"
    );
    let changed = input("1", "Y2hhbmdlZAo=");
    assert_eq!(
        manager
            .interactPrepared("session", &id, "operator", &changed, &preview)
            .await
            .unwrap_err()
            .code,
        "job.previewChanged"
    );
    let recovered = manager
        .interactPrepared("session", &id, "operator", &request, &preview)
        .await
        .unwrap();
    assert_eq!(interact(&manager, &id, &request).await, recovered);
    assert!(
        manager
            .prepareInteraction("anotherSession", &id, &request)
            .await
            .is_err()
    );
    manager.cancel("session", &id).await.unwrap();
    waitJob(&store, &id, JobState::Cancelled).await;
    assert_eq!(
        std::fs::read_to_string(root.path().join("work/inputs")).unwrap(),
        "once\n"
    );
    manager.stop().await;
}

#[tokio::test]
async fn missingHolderIsReconciledAndDoesNotLaunchAgain() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(&root.path().join("data")).await.unwrap();
    let context = context(&store).await;
    let manager = terminalManager(&store, root.path(), 4);
    let id = terminal(
        &store,
        &manager,
        &context,
        "printf 'start\\n' >> started; sleep 20",
    )
    .await;
    manager.stop().await;
    std::fs::remove_file(root.path().join("holders").join(&id).join("holder.sock")).unwrap();
    let manager = terminalManager(&store, root.path(), 4);
    store.recover().await.unwrap();
    manager.recoverBindings().await.unwrap();
    assert_eq!(
        store.job("session", &id).await.unwrap().summary.state,
        JobState::ReconcileRequired
    );
    assert_eq!(
        std::fs::read_to_string(root.path().join("work/started")).unwrap(),
        "start\n"
    );
    manager.stop().await;
}

#[tokio::test]
async fn adoptionDoesNotRenewDeadlineAndClosedOwnerCannotRetryPendingInput() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(&root.path().join("data")).await.unwrap();
    let context = context(&store).await;
    let manager = terminalManager(&store, root.path(), 4);
    let id = terminal(&store, &manager, &context, "read -r line; sleep 20").await;
    let request = input("1", "dGVzdAo=");
    let preview = manager
        .prepareInteraction("session", &id, &request)
        .await
        .unwrap();
    let ToolPreview::JobInteraction(ref prepared) = preview else {
        panic!()
    };
    store
        .beginJobInteraction("session", "operator", prepared)
        .await
        .unwrap();
    manager.stop().await;
    let deadline = store
        .jobBinding("session", &id)
        .await
        .unwrap()
        .unwrap()
        .expiresAt;
    let manager = terminalManager(&store, root.path(), 4);
    store.recover().await.unwrap();
    manager.recoverBindings().await.unwrap();
    assert_eq!(
        store
            .jobBinding("session", &id)
            .await
            .unwrap()
            .unwrap()
            .expiresAt,
        deadline
    );
    store
        .setSessionState("session", SessionState::Closing)
        .await
        .unwrap();
    assert_eq!(
        manager
            .interactPrepared("session", &id, "operator", &request, &preview)
            .await
            .unwrap_err()
            .code,
        "job.interactionPending"
    );
    manager.cancel("session", &id).await.unwrap();
    waitJob(&store, &id, JobState::Cancelled).await;
    manager.stop().await;
}

#[tokio::test]
async fn detachedTerminalExpiresAtItsOriginalDeadline() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(&root.path().join("data")).await.unwrap();
    let context = context(&store).await;
    let manager = terminalManager(&store, root.path(), 3);
    let started = tokio::time::Instant::now();
    let id = terminal(&store, &manager, &context, "sleep 20; touch escaped").await;
    manager.stop().await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let manager = terminalManager(&store, root.path(), 3);
    store.recover().await.unwrap();
    manager.recoverBindings().await.unwrap();
    let ended = waitJob(&store, &id, JobState::Failed).await;
    assert_eq!(ended.outcome.unwrap().content["state"], "timedOut");
    assert!(started.elapsed() < Duration::from_secs(6));
    assert!(!root.path().join("work/escaped").exists());
    manager.stop().await;
}

#[tokio::test]
async fn terminalIsAdoptedAfterTheHostProcessExits() {
    const ENV: &str = "ARMILLARY_TERMINAL_CRASH_TEST";
    if let Some(root) = std::env::var_os(ENV) {
        let root = std::path::PathBuf::from(root);
        let store = Store::open(&root.join("data")).await.unwrap();
        let context = context(&store).await;
        let manager = terminalManager(&store, &root, 20);
        terminal(
            &store,
            &manager,
            &context,
            "printf 'start\\n' >> started; read -r line; printf '%s\\n' \"$line\"",
        )
        .await;
        std::process::exit(0);
    }
    let root = tempfile::tempdir().unwrap();
    let status = tokio::process::Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("Interactions::terminalIsAdoptedAfterTheHostProcessExits")
        .arg("--nocapture")
        .env(ENV, root.path())
        .status()
        .await
        .unwrap();
    assert!(status.success());
    let store = Store::open(&root.path().join("data")).await.unwrap();
    store.recover().await.unwrap();
    let job = store.jobs("session", None).await.unwrap().items.remove(0);
    assert_eq!(job.state, JobState::ReconcileRequired);
    let manager = terminalManager(&store, root.path(), 20);
    manager.recoverBindings().await.unwrap();
    interact(&manager, &job.id, &input("1", "cmVjb3ZlcmVkCg==")).await;
    let completed = waitJob(&store, &job.id, JobState::Completed).await;
    assert!(
        completed.outcome.unwrap().content["text"]
            .as_str()
            .unwrap()
            .contains("recovered")
    );
    assert_eq!(
        std::fs::read_to_string(root.path().join("work/started")).unwrap(),
        "start\n"
    );
    manager.stop().await;
}

#[tokio::test]
async fn inputReceiptAndAgentResultCommitOrRollBackTogether() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(&root.path().join("data")).await.unwrap();
    let context = context(&store).await;
    let manager = terminalManager(&store, root.path(), 20);
    let id = terminal(&store, &manager, &context, "read -r line; sleep 20").await;
    let request = input("1", "b25jZQo=");
    let preview = manager
        .prepareInteraction("session", &id, &request)
        .await
        .unwrap();
    let ToolPreview::JobInteraction(ref prepared) = preview else {
        panic!()
    };
    let call = ToolCall {
        id: "inputCall".into(),
        name: "InteractJob".into(),
        arguments: json!({"jobId":id,"request":request}),
    };
    store
        .beginJobInteraction("session", "agent", prepared)
        .await
        .unwrap();
    let receipt = JobInteractionReceipt {
        preview: preview.clone(),
        value: json!({"confirmed":true}),
    };
    assert_eq!(
        store
            .finishJobInteraction("agent", &receipt, Some((&context, &call)))
            .await
            .unwrap_err()
            .code,
        "tool.missingIntent"
    );
    let next = manager
        .prepareInteraction("session", &id, &input("2", "YQo="))
        .await
        .unwrap();
    let ToolPreview::JobInteraction(next) = next else {
        panic!()
    };
    assert_eq!(
        store
            .beginJobInteraction("session", "agent", &next)
            .await
            .unwrap_err()
            .code,
        "job.interactionPending"
    );
    let journal = store.journal("session", &context.runId);
    journal
        .appendMessage(&Message {
            id: "inputMessage".into(),
            role: "assistant".into(),
            native: None,
            skill: None,
            source: None,
            blocks: vec![ContentBlock {
                kind: "toolCall".into(),
                toolCall: Some(call.clone()),
                text: None,
                toolResult: None,
                artifact: None,
                nativeTool: None,
            }],
        })
        .await
        .unwrap();
    journal
        .beginPreparedCall(
            &call,
            &SideEffect::Reconcile,
            Some(&preview),
            &ArmillaryCore::ToolAttributePolicy::plain("InteractJob"),
        )
        .await
        .unwrap();
    store
        .finishJobInteraction("agent", &receipt, Some((&context, &call)))
        .await
        .unwrap();
    assert_eq!(
        journal.savedCall(&call).await.unwrap(),
        Some(ArmillaryCore::jobInteractionResult(&call, receipt.clone()))
    );
    assert_eq!(
        store
            .beginJobInteraction("session", "agent", prepared)
            .await
            .unwrap(),
        Some(receipt)
    );
    manager.cancel("session", &id).await.unwrap();
    waitJob(&store, &id, JobState::Cancelled).await;
    manager.stop().await;
}

#[tokio::test]
async fn recipesCannotExposeTerminalInputWithoutApproval() {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("work");
    std::fs::create_dir(&workspace).unwrap();
    let store = Store::open(&root.path().join("data")).await.unwrap();
    context(&store).await;
    for (id, approvals) in [("unguarded", vec![]), ("guarded", vec!["InteractJob"])] {
        store.publishConfig("recipes", 0, json!({"id":id,"revision":1,"modelRoute":{"id":"b","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":["InteractJob"],"requireApproval":approvals},"budget":{"maxTurns":4,"maxOutputTokens":4096,"timeoutSeconds":20}})).await.unwrap();
    }
    store.close().await;
    let holder = executable(std::env::var_os("ARMILLARY_PTY_TEST_HOLDER").unwrap());
    let config = serde_json::from_value(json!({"dataDir":root.path().join("data"),"workspaces":{"work":workspace},"readDescription":"Read",
        "execution":{"driver":"bubblewrap","launcher":executable("/usr/bin/bwrap"),"programs":{"bash":executable("/usr/bin/bash")},"description":"Execute","timeoutSeconds":20,"outputLimitBytes":4096},
        "jobs":{"maxConcurrent":1,"maxActivePerSession":4,"descriptions":{"StartJob":"Start","GetJob":"Get","CancelJob":"Cancel"},"terminal":{"holder":holder,"interactionDescription":"Approved input"}}
    })).unwrap();
    let host = ArmillaryHost::Host::open(config, ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    assert!(host.meta().features.contains(&"terminalJobs".into()));
    let request = |id: &str| SessionCreate {
        anonymous: None,
        approvalMode: None,
        worktree: None,
        model: None,
        controls: None,
        recipe: VersionRef {
            id: id.into(),
            revision: 1,
        }
        .into(),
        workspaceId: "work".into(),
    };
    assert_eq!(
        host.createSession(&ArmillaryHost::Caller::LocalOwner, request("unguarded"))
            .await
            .unwrap_err()
            .code,
        "permission.jobApproval"
    );
    assert!(
        host.createSession(&ArmillaryHost::Caller::LocalOwner, request("guarded"))
            .await
            .is_ok()
    );
    host.stop().await;
}

#[tokio::test]
async fn cancelledRunRejectsInputBeforeItsJobControlReceivesCancellation() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(&root.path().join("data")).await.unwrap();
    let context = context(&store).await;
    let manager = terminalManager(&store, root.path(), 10);
    let id = terminal(&store, &manager, &context, "read -r line; touch unexpected").await;
    store
        .journal("session", &context.runId)
        .transition(RunState::Cancelled, None)
        .await
        .unwrap();
    let request = input("1", "dGVzdAo=");
    let preview = manager
        .prepareInteraction("session", &id, &request)
        .await
        .unwrap();
    assert_eq!(
        manager
            .interactPrepared("session", &id, "operator", &request, &preview)
            .await
            .unwrap_err()
            .code,
        "job.interactionConflict"
    );
    manager.cancel("session", &id).await.unwrap();
    waitJob(&store, &id, JobState::Cancelled).await;
    assert!(!root.path().join("work/unexpected").exists());
    manager.stop().await;
}

/// A systemd `control-group` stop kills every process the Host started. A
/// supervised holder belongs to the supervisor instead and is adopted afterwards.
#[tokio::test]
async fn supervisedTerminalSurvivesKillingTheHostProcessGroup() {
    const ENV: &str = "ARMILLARY_TERMINAL_GROUP_TEST";
    if let Some(value) = std::env::var_os(ENV) {
        let value = value.into_string().unwrap();
        let (mode, root) = value.split_once(':').unwrap();
        let root = std::path::PathBuf::from(root);
        let store = Store::open(&root.join("data")).await.unwrap();
        let context = context(&store).await;
        let manager = terminalManagerWith(&store, &root, 20, mode == "supervised");
        terminal(
            &store,
            &manager,
            &context,
            "printf 'start\\n' >> started; read -r line; printf '%s\\n' \"$line\"",
        )
        .await;
        std::process::exit(0);
    }
    for supervised in [true, false] {
        let base = tempfile::tempdir().unwrap();
        // Beyond the socket address limit: <root>/holders/<job>/holder.sock.
        let root = base.path().join("r".repeat(100));
        std::fs::create_dir(&root).unwrap();
        let holder = std::env::var_os("ARMILLARY_PTY_TEST_HOLDER").unwrap();
        let mut supervisor = supervised.then(|| {
            std::process::Command::new(&holder)
                .arg("supervise")
                .arg("--root")
                .arg(root.join("holders"))
                .process_group(0)
                .spawn()
                .unwrap()
        });
        if supervised {
            tokio::time::timeout(Duration::from_secs(5), async {
                while !root.join("holders/supervisor.sock").exists() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
        }
        let mode = if supervised { "supervised" } else { "direct" };
        let mut host = tokio::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("Interactions::supervisedTerminalSurvivesKillingTheHostProcessGroup")
            .arg("--nocapture")
            .env(ENV, format!("{mode}:{}", root.display()))
            .process_group(0)
            .spawn()
            .unwrap();
        let group =
            rustix::process::Pid::from_raw(i32::try_from(host.id().unwrap()).unwrap()).unwrap();
        // Signal only the Host's own new group: never 1 (every process) or this test's group.
        assert!(group.as_raw_nonzero().get() > 1);
        assert_ne!(group, rustix::process::getpgrp());
        assert!(host.wait().await.unwrap().success());
        // Whatever the Host left in its process group is stopped with it. An empty
        // group (the supervised case) has nothing to signal.
        let _ = rustix::process::kill_process_group(group, rustix::process::Signal::KILL);
        tokio::time::sleep(Duration::from_millis(300)).await;
        let store = Store::open(&root.join("data")).await.unwrap();
        store.recover().await.unwrap();
        let job = store.jobs("session", None).await.unwrap().items.remove(0);
        assert_eq!(job.state, JobState::ReconcileRequired);
        let manager = terminalManagerWith(&store, &root, 20, supervised);
        manager.recoverBindings().await.unwrap();
        if supervised {
            interact(&manager, &job.id, &input("1", "cmVjb3ZlcmVkCg==")).await;
            let completed = waitJob(&store, &job.id, JobState::Completed).await;
            assert!(
                completed.outcome.unwrap().content["text"]
                    .as_str()
                    .unwrap()
                    .contains("recovered")
            );
        } else {
            assert_eq!(
                store.job("session", &job.id).await.unwrap().summary.state,
                JobState::ReconcileRequired
            );
        }
        assert_eq!(
            std::fs::read_to_string(root.join("work/started")).unwrap(),
            "start\n"
        );
        manager.stop().await;
        if let Some(supervisor) = supervisor.as_mut() {
            let _ = supervisor.kill();
            let _ = supervisor.wait();
        }
    }
}
