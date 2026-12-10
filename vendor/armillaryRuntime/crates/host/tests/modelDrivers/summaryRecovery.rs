use super::*;
use armillaryCore::Journal;
use std::sync::atomic::Ordering;
async fn summaryFixture(
    chunked: bool,
    automatic: bool,
) -> (tempfile::TempDir, Arc<Host>, Arc<Evidence>, String) {
    let dir = tempfile::tempdir().unwrap();
    let config: HostConfig = serde_json::from_value(json!({"dataDir":dir.path().join("data"),"workspaces":{"w":dir.path()},"readDescription":"Read."})).unwrap();
    let evidence = Arc::new(Evidence::default());
    evidence
        .summaryBlockAfter
        .store(if chunked { 2 } else { 1 }, Ordering::SeqCst);
    let host = Host::open(config, extensions(&evidence)).await.unwrap();
    let mut policy = json!({"keepRecentRounds":if automatic {1} else {0},"maxSummaryTokens":128});
    if chunked {
        policy["chunked"] =
            json!({"maxCalls":32,"maxTotalOutputTokens":1024,"maxSourceBytes":32768});
    }
    if automatic {
        policy["automatic"] =
            json!({"headroomTokens":128,"maxAttemptsPerRun":2,"maxConsecutiveFailures":2});
    }
    let prompt = json!({"reference":{"id":"summary","revision":1},"sha256":digest(b"Summarize evidence."),"content":"Summarize evidence.","variables":{}});
    let snapshot: SessionSnapshot = serde_json::from_value(json!({
        "recipe":{"id":"r","revision":1,"modelRoute":{"id":"main","revision":1},"prompts":{"system":{"mode":"none"},"compact":{"mode":"reference","reference":{"id":"summary","revision":1}},"compactChunk":{"mode":"reference","reference":{"id":"summary","revision":1}}},"permissions":{"allowedTools":[],"requireApproval":[]},"budget":{"maxTurns":if automatic {1} else {4},"maxOutputTokens":4096,"timeoutSeconds":60},"compaction":policy},
        "binding":{"id":"main","revision":1,"instance":{"id":"main","revision":1},"providerModel":"main","contextTokens":if chunked {1024} else {32768},"maxOutputTokens":128,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"background"}},
        "instance":{"id":"main","revision":1,"driver":"fixtureMain","endpoint":"http://127.0.0.1:1","resourceGroup":"shared","maxConcurrency":1,"parameters":{}},
        "prompts":{"compact":prompt,"compactChunk":prompt},"toolDefinitions":[]
    })).unwrap();
    host.publishConfig(
        &armillaryHost::Caller::LocalOwner,
        "instances",
        0,
        json!(snapshot.instance),
    )
    .await
    .unwrap();
    host.publishConfig(
        &armillaryHost::Caller::LocalOwner,
        "bindings",
        0,
        json!(snapshot.binding),
    )
    .await
    .unwrap();
    host.publishConfig(
        &armillaryHost::Caller::LocalOwner,
        "prompts",
        0,
        json!({"id":"summary","revision":1,"content":"Summarize evidence.","variables":[]}),
    )
    .await
    .unwrap();
    crate::modelRoutes::single(&host.store, "main", 1).await;
    host.publishConfig(
        &armillaryHost::Caller::LocalOwner,
        "recipes",
        0,
        json!(snapshot.recipe),
    )
    .await
    .unwrap();
    let session = host
        .createSession(
            &armillaryHost::Caller::LocalOwner,
            serde_json::from_value(json!({"recipe":{"id":"r","revision":1},"workspaceId":"w"}))
                .unwrap(),
        )
        .await
        .unwrap()
        .id;
    let (seed, _) = host
        .store
        .acceptRun(
            &session,
            "seed",
            &serde_json::from_value(
                json!({"input":"original evidence 星 ".repeat(if chunked {400} else {100})}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let journal = host.store.journal(&session, &seed.id);
    journal
        .appendMessage(&textMessage("assistant", "Previously inspected evidence."))
        .await
        .unwrap();
    journal.transition(RunState::Completed, None).await.unwrap();
    (dir, host, evidence, session)
}
async fn pendingSummary(
    host: &Host,
    evidence: &Evidence,
    session: &str,
    run: &str,
    count: usize,
) -> armillaryCore::SummaryProgram {
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            if evidence.summaryCalls.load(Ordering::SeqCst) >= count
                && let Ok(Some(program)) = host
                    .store
                    .journal(session, run)
                    .pendingSummaryProgram()
                    .await
                && program.pending.is_some()
                && evidence.remote.lock().await.len() >= count
            {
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
                if let Some(attempt) = page.items.iter().find(|items| {
                    items
                        .attempt
                        .executionBudget
                        .as_ref()
                        .is_some_and(|budget| {
                            budget.reservationId == program.pending.as_ref().unwrap().sampleId
                        })
                }) && host
                    .store
                    .gatewayOperation(&attempt.attempt.attemptId)
                    .await
                    .unwrap()
                    .is_some()
                {
                    return program;
                }
            }
            let view = host
                .run(&armillaryHost::Caller::LocalOwner, run)
                .await
                .unwrap();
            assert!(
                !matches!(view.state, RunState::Failed | RunState::Cancelled),
                "{:?}",
                view.error
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap()
}
#[tokio::test]
async fn backgroundSummaryRecoversOriginalPendingSampleAndCompletedChunks() {
    for (chunked, automatic) in [(false, false), (true, false), (true, true)] {
        let (_dir, host, evidence, session) = summaryFixture(chunked, automatic).await;
        let request = if automatic {
            json!({"input":"Continue from the inspected evidence."})
        } else {
            json!({"input":"/compact","compaction":{}})
        };
        let run = host
            .startRun(
                &armillaryHost::Caller::LocalOwner,
                &session,
                "summary",
                serde_json::from_value(request).unwrap(),
            )
            .await
            .unwrap();
        let before = pendingSummary(
            &host,
            &evidence,
            &session,
            &run.id,
            if chunked { 2 } else { 1 },
        )
        .await;
        assert_eq!(before.steps.len(), usize::from(chunked));
        assert_eq!(before.used, if chunked { 4 } else { 0 });
        let sample = before.pending.as_ref().unwrap().sampleId.clone();
        let budget = host
            .store
            .journal(&session, &run.id)
            .budgetState()
            .await
            .unwrap();
        let config = host.config.clone();
        host.stop().await;
        assert_eq!(
            host.run(&armillaryHost::Caller::LocalOwner, &run.id)
                .await
                .unwrap()
                .state,
            RunState::Interrupted
        );
        drop(host);
        evidence.remoteBlocked.store(false, Ordering::SeqCst);
        let host = Host::open(config, extensions(&evidence)).await.unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let view = host
                    .run(&armillaryHost::Caller::LocalOwner, &run.id)
                    .await
                    .unwrap();
                if view.state == RunState::Completed {
                    break;
                }
                assert!(
                    !matches!(view.state, RunState::Failed | RunState::Cancelled),
                    "{:?}",
                    view.error
                );
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap();
        let after = host
            .store
            .journal(&session, &run.id)
            .budgetState()
            .await
            .unwrap();
        assert_eq!(after.deadlineAt, budget.deadlineAt);
        assert_eq!(after.turns, u64::from(automatic));
        let messages = host
            .store
            .journal(&session, &run.id)
            .messages()
            .await
            .unwrap();
        assert_eq!(messages[0].id, format!("compaction:{}", before.id));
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
        let summaries = page
            .items
            .iter()
            .filter(|items| items.call.purpose == GatewayPurpose::Summarize)
            .collect::<Vec<_>>();
        assert!(summaries.iter().any(|index| {
            index
                .attempt
                .executionBudget
                .as_ref()
                .is_some_and(|budget| budget.reservationId == sample)
        }));
        assert_eq!(
            summaries.len(),
            evidence.summaryCalls.load(Ordering::SeqCst)
        );
        assert!(
            summaries
                .iter()
                .all(|index| index.attempt.state == GatewayAttemptState::Settled)
        );
        assert_eq!(after.reservedTokens, 0);
        assert_eq!(
            after.ownTokens + after.delegatedTokens,
            (summaries.len() as u64 + u64::from(automatic)) * 4
        );
        host.stop().await;
    }
}
async fn database(dir: &tempfile::TempDir) -> sqlx::SqlitePool {
    sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(dir.path().join("data/armillarium.sqlite3")),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn summaryRecoveryRejectsCancelExpirySourceDriftLaterRunAndUnknownCreation() {
    for condition in ["cancel", "expiry", "source", "later", "unknown"] {
        let (dir, host, evidence, session) = summaryFixture(false, false).await;
        let run = host
            .startRun(
                &armillaryHost::Caller::LocalOwner,
                &session,
                "summary",
                serde_json::from_value(json!({"input":"/compact","compaction":{}})).unwrap(),
            )
            .await
            .unwrap();
        let program = pendingSummary(&host, &evidence, &session, &run.id, 1).await;
        host.stop().await;
        let pool = database(&dir).await;
        match condition {
            "cancel" => host.store.requestRunCancel(&run.id).await.unwrap(),
            "expiry" => {
                sqlx::query("UPDATE agentBudgetAccounts SET deadlineAt='2000-01-01T00:00:00Z'")
                    .execute(&pool)
                    .await
                    .unwrap();
            }
            "source" => host
                .store
                .journal(&session, &run.id)
                .appendMessage(&textMessage("user", "changed original evidence"))
                .await
                .unwrap(),
            "later" => {
                host.store
                    .acceptRun(
                        &session,
                        "later",
                        &serde_json::from_value(
                            json!({"input":"/compact","compaction":{},"attemptOf":run.id}),
                        )
                        .unwrap(),
                    )
                    .await
                    .unwrap();
            }
            "unknown" => {
                sqlx::query("DELETE FROM gatewayRemoteOperations WHERE attemptId IN (SELECT id FROM gatewayAttempts WHERE budgetSample=?)").bind(&program.pending.unwrap().sampleId).execute(&pool).await.unwrap();
            }
            _ => unreachable!(),
        }
        assert!(
            host.store
                .recoverRemoteRun(&session, &run.id)
                .await
                .is_err(),
            "{condition}"
        );
        assert_eq!(
            evidence.summaryCalls.load(Ordering::SeqCst),
            1,
            "{condition}"
        );
        assert_eq!(
            host.run(&armillaryHost::Caller::LocalOwner, &run.id)
                .await
                .unwrap()
                .state,
            RunState::Interrupted
        );
        pool.close().await;
    }
}

#[tokio::test]
async fn summaryStepCostAndProgressRollbackTogetherAndStaleCommitIsRejected() {
    let (dir, host, evidence, session) = summaryFixture(false, false).await;
    let run = host
        .startRun(
            &armillaryHost::Caller::LocalOwner,
            &session,
            "summary",
            serde_json::from_value(json!({"input":"/compact","compaction":{}})).unwrap(),
        )
        .await
        .unwrap();
    let program = pendingSummary(&host, &evidence, &session, &run.id, 1).await;
    host.stop().await;
    host.store
        .recoverRemoteRun(&session, &run.id)
        .await
        .unwrap();
    let journal = host.store.journal(&session, &run.id);
    journal.transition(RunState::Running, None).await.unwrap();
    let before = journal.budgetState().await.unwrap();
    let output = {
        let remote = evidence.remote.lock().await;
        let (message, tokens, _) = remote.values().next().unwrap();
        ModelOutput {
            message: message.clone(),
            outputTokens: *tokens,
        }
    };
    let pool = database(&dir).await;
    sqlx::raw_sql("CREATE TRIGGER failSummaryUpdate BEFORE UPDATE OF body ON summaryPrograms BEGIN SELECT RAISE(ABORT, 'injected summary checkpoint failure'); END;").execute(&pool).await.unwrap();
    assert_eq!(
        journal
            .commitSummaryStep(&program, &output)
            .await
            .unwrap_err()
            .code,
        "storage.failure"
    );
    assert_eq!(
        journal.pendingSummaryProgram().await.unwrap(),
        Some(program.clone())
    );
    let rolledBack = journal.budgetState().await.unwrap();
    assert_eq!(rolledBack.ownTokens, before.ownTokens);
    assert_eq!(rolledBack.reservedTokens, before.reservedTokens);
    sqlx::raw_sql("DROP TRIGGER failSummaryUpdate")
        .execute(&pool)
        .await
        .unwrap();
    let saved = journal.commitSummaryStep(&program, &output).await.unwrap();
    assert!(saved.done && saved.pending.is_none());
    assert_eq!(saved.used, 4);
    assert_eq!(
        journal
            .commitSummaryStep(&program, &output)
            .await
            .unwrap_err()
            .code,
        "compaction.program"
    );
    let after = journal.budgetState().await.unwrap();
    assert_eq!(after.ownTokens, before.ownTokens + 4);
    assert_eq!(
        after.reservedTokens,
        before.reservedTokens - program.pending.as_ref().unwrap().tokens
    );
    assert!(
        !journal
            .messages()
            .await
            .unwrap()
            .iter()
            .any(|message| message.id.starts_with("compaction:"))
    );
    assert_eq!(evidence.summaryCalls.load(Ordering::SeqCst), 1);
    pool.close().await;
}
