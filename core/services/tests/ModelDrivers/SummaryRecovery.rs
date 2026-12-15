use super::*;
use ArmillaryServerPorts::{RunJournal, SamplingJournal, SummaryProgramJournal, TranscriptJournal};
use std::sync::atomic::Ordering;
async fn SummaryFixture(
    Chunked: bool,
    Automatic: bool,
) -> (tempfile::TempDir, Arc<Host>, Arc<Evidence>, String) {
    let Dir = tempfile::tempdir().unwrap();
    let Config: HostConfig = serde_json::from_value(json!({"DataDir":Dir.path().join("data"),"Workspaces":{"w":Dir.path()},"ReadDescription":"Read."})).unwrap();
    let Evidence = Arc::new(Evidence::default());
    Evidence
        .SummaryBlockAfter
        .store(if Chunked { 2 } else { 1 }, Ordering::SeqCst);
    let Host = Host::Open(Config, Extensions(&Evidence)).await.unwrap();
    let mut Policy = json!({"KeepRecentRounds":if Automatic {1} else {0},"MaxSummaryTokens":128});
    if Chunked {
        Policy["Chunked"] =
            json!({"MaxCalls":32,"MaxTotalOutputTokens":1024,"MaxSourceBytes":32768});
    }
    if Automatic {
        Policy["Automatic"] =
            json!({"HeadroomTokens":128,"MaxAttemptsPerRun":2,"MaxConsecutiveFailures":2});
    }
    let Prompt = json!({"Reference":{"Id":"Summary","Revision":1},"Sha256":Digest(b"Summarize evidence."),"Content":"Summarize evidence.","Variables":{}});
    let Snapshot: SessionSnapshot = serde_json::from_value(json!({
        "Recipe":{"Id":"r","Revision":1,"ModelRoute":{"Id":"main"},"Prompts":{"System":{"Mode":"None"},"Compact":{"Mode":"Reference","Reference":{"Id":"Summary"}},"CompactChunk":{"Mode":"Reference","Reference":{"Id":"Summary"}}},"Permissions":{"AllowedTools":[],"RequireApproval":[]},"Budget":{"MaxTurns":if Automatic {1} else {4},"MaxOutputTokens":4096,"TimeoutSeconds":60},"Compaction":Policy},
        "Binding":{"Id":"main","Revision":1,"Instance":{"Id":"main"},"ProviderModel":"main","ContextTokens":if Chunked {1024} else {32768},"MaxOutputTokens":128,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Background"}},
        "Instance":{"Id":"main","Revision":1,"Driver":"fixtureMain","Endpoint":"http://127.0.0.1:1","ResourceGroup":"shared","MaxConcurrency":1,"Parameters":{}},
        "Prompts":{"Compact":Prompt,"CompactChunk":Prompt},"ToolDefinitions":[]
    })).unwrap();
    Host.PublishConfig(
        &ArmillaryServerCore::Caller::LocalOwner,
        "Instances",
        0,
        json!(Snapshot.Instance),
    )
    .await
    .unwrap();
    Host.PublishConfig(
        &ArmillaryServerCore::Caller::LocalOwner,
        "Bindings",
        0,
        json!(Snapshot.Binding),
    )
    .await
    .unwrap();
    Host.PublishConfig(
        &ArmillaryServerCore::Caller::LocalOwner,
        "Prompts",
        0,
        json!({"Id":"Summary","Revision":1,"Content":"Summarize evidence.","Variables":[]}),
    )
    .await
    .unwrap();
    crate::ModelRoutes::Single(&Host.Store, "main", 1).await;
    Host.PublishConfig(
        &ArmillaryServerCore::Caller::LocalOwner,
        "Recipes",
        0,
        json!(Snapshot.Recipe),
    )
    .await
    .unwrap();
    let Session = Host
        .CreateSession(
            &ArmillaryServerCore::Caller::LocalOwner,
            serde_json::from_value(json!({"Recipe":{"Id":"r","Revision":1},"WorkspaceId":"w"}))
                .unwrap(),
        )
        .await
        .unwrap()
        .Id;
    let (Seed, _) = Host
        .Store
        .AcceptRun(
            &Session,
            "seed",
            &serde_json::from_value(
                json!({"Input":"original evidence 星 ".repeat(if Chunked {400} else {100})}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let Journal = Host.Store.Journal(&Session, &Seed.Id);
    Journal
        .AppendMessage(&TextMessage("Assistant", "Previously inspected evidence."))
        .await
        .unwrap();
    Journal.Transition(RunState::Completed, None).await.unwrap();
    (Dir, Host, Evidence, Session)
}
async fn PendingSummary(
    Host: &Host,
    Evidence: &Evidence,
    Session: &str,
    Run: &str,
    Count: usize,
) -> ArmillaryServerPorts::SummaryProgram {
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            if Evidence.SummaryCalls.load(Ordering::SeqCst) >= Count
                && let Ok(Some(Program)) = Host
                    .Store
                    .Journal(Session, Run)
                    .PendingSummaryProgram()
                    .await
                && Program.Pending.is_some()
                && Evidence.Remote.lock().await.len() >= Count
            {
                let Page = Host
                    .Store
                    .GatewayUsage(
                        &serde_json::from_value(
                            json!({"FromUnixMs":0,"UntilUnixMs":9007199254740991_u64,"Limit":100}),
                        )
                        .unwrap(),
                    )
                    .await
                    .unwrap();
                if let Some(Attempt) = Page.Items.iter().find(|Items| {
                    Items
                        .Attempt
                        .ExecutionBudget
                        .as_ref()
                        .is_some_and(|Budget| {
                            Budget.ReservationId == Program.Pending.as_ref().unwrap().SampleId
                        })
                }) && Host
                    .Store
                    .GatewayOperation(&Attempt.Attempt.AttemptId)
                    .await
                    .unwrap()
                    .is_some()
                {
                    return Program;
                }
            }
            let View = Host
                .Run(&ArmillaryServerCore::Caller::LocalOwner, Run)
                .await
                .unwrap();
            assert!(
                !matches!(View.State, RunState::Failed | RunState::Cancelled),
                "{:?}",
                View.Error
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap()
}
#[tokio::test]
async fn BackgroundSummaryRecoversOriginalPendingSampleAndCompletedChunks() {
    for (Chunked, Automatic) in [(false, false), (true, false), (true, true)] {
        let (_Dir, Host, Evidence, Session) = SummaryFixture(Chunked, Automatic).await;
        let Request = if Automatic {
            json!({"Input":"Continue from the inspected evidence."})
        } else {
            json!({"Input":"/compact","Compaction":{}})
        };
        let Run = Host
            .StartRun(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session,
                "Summary",
                serde_json::from_value(Request).unwrap(),
            )
            .await
            .unwrap();
        let Before = PendingSummary(
            &Host,
            &Evidence,
            &Session,
            &Run.Id,
            if Chunked { 2 } else { 1 },
        )
        .await;
        assert_eq!(Before.Steps.len(), usize::from(Chunked));
        assert_eq!(Before.Used, if Chunked { 4 } else { 0 });
        let Sample = Before.Pending.as_ref().unwrap().SampleId.clone();
        let Budget = Host
            .Store
            .Journal(&Session, &Run.Id)
            .BudgetState()
            .await
            .unwrap();
        let Config = Host.Config.clone();
        Host.Stop().await;
        assert_eq!(
            Host.Run(&ArmillaryServerCore::Caller::LocalOwner, &Run.Id)
                .await
                .unwrap()
                .State,
            RunState::Interrupted
        );
        drop(Host);
        Evidence.RemoteBlocked.store(false, Ordering::SeqCst);
        let Host = Host::Open(Config, Extensions(&Evidence)).await.unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let View = Host
                    .Run(&ArmillaryServerCore::Caller::LocalOwner, &Run.Id)
                    .await
                    .unwrap();
                if View.State == RunState::Completed {
                    break;
                }
                assert!(
                    !matches!(View.State, RunState::Failed | RunState::Cancelled),
                    "{:?}",
                    View.Error
                );
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap();
        let After = Host
            .Store
            .Journal(&Session, &Run.Id)
            .BudgetState()
            .await
            .unwrap();
        assert_eq!(After.DeadlineAt, Budget.DeadlineAt);
        assert_eq!(After.Turns, u64::from(Automatic));
        let Messages = Host
            .Store
            .Journal(&Session, &Run.Id)
            .Messages()
            .await
            .unwrap();
        assert_eq!(Messages[0].Id, format!("compaction:{}", Before.Id));
        let Page = Host
            .Store
            .GatewayUsage(
                &serde_json::from_value(
                    json!({"FromUnixMs":0,"UntilUnixMs":9007199254740991_u64,"Limit":100}),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let Summaries = Page
            .Items
            .iter()
            .filter(|Items| Items.Call.Purpose == GatewayPurpose::Summarize)
            .collect::<Vec<_>>();
        assert!(Summaries.iter().any(|Index| {
            Index
                .Attempt
                .ExecutionBudget
                .as_ref()
                .is_some_and(|Budget| Budget.ReservationId == Sample)
        }));
        assert_eq!(
            Summaries.len(),
            Evidence.SummaryCalls.load(Ordering::SeqCst)
        );
        assert!(
            Summaries
                .iter()
                .all(|Index| Index.Attempt.State == GatewayAttemptState::Settled)
        );
        assert_eq!(After.ReservedTokens, 0);
        assert_eq!(
            After.OwnTokens + After.DelegatedTokens,
            (Summaries.len() as u64 + u64::from(Automatic)) * 4
        );
        Host.Stop().await;
    }
}
async fn Database(Dir: &tempfile::TempDir) -> sqlx::SqlitePool {
    sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(Dir.path().join("data/armillarium.sqlite3")),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn SummaryRecoveryRejectsCancelExpirySourceDriftLaterRunAndUnknownCreation() {
    for Condition in ["Cancel", "expiry", "source", "Later", "Unknown"] {
        let (Dir, Host, Evidence, Session) = SummaryFixture(false, false).await;
        let Run = Host
            .StartRun(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session,
                "Summary",
                serde_json::from_value(json!({"Input":"/compact","Compaction":{}})).unwrap(),
            )
            .await
            .unwrap();
        let Program = PendingSummary(&Host, &Evidence, &Session, &Run.Id, 1).await;
        Host.Stop().await;
        let Pool = Database(&Dir).await;
        match Condition {
            "Cancel" => Host.Store.RequestRunCancel(&Run.Id).await.unwrap(),
            "expiry" => {
                sqlx::query("UPDATE AgentBudgetAccounts SET DeadlineAt='2000-01-01T00:00:00Z'")
                    .execute(&Pool)
                    .await
                    .unwrap();
            }
            "source" => Host
                .Store
                .Journal(&Session, &Run.Id)
                .AppendMessage(&TextMessage("User", "changed original evidence"))
                .await
                .unwrap(),
            "Later" => {
                Host.Store
                    .AcceptRun(
                        &Session,
                        "Later",
                        &serde_json::from_value(
                            json!({"Input":"/compact","Compaction":{},"AttemptOf":Run.Id}),
                        )
                        .unwrap(),
                    )
                    .await
                    .unwrap();
            }
            "Unknown" => {
                sqlx::query("DELETE FROM GatewayRemoteOperations WHERE AttemptId IN (SELECT Id FROM GatewayAttempts WHERE BudgetSample=?)").bind(&Program.Pending.unwrap().SampleId).execute(&Pool).await.unwrap();
            }
            _ => unreachable!(),
        }
        assert!(
            Host.Store
                .RecoverRemoteRun(&Session, &Run.Id)
                .await
                .is_err(),
            "{Condition}"
        );
        assert_eq!(
            Evidence.SummaryCalls.load(Ordering::SeqCst),
            1,
            "{Condition}"
        );
        assert_eq!(
            Host.Run(&ArmillaryServerCore::Caller::LocalOwner, &Run.Id)
                .await
                .unwrap()
                .State,
            RunState::Interrupted
        );
        Pool.close().await;
    }
}

#[tokio::test]
async fn SummaryStepCostAndProgressRollbackTogetherAndStaleCommitIsRejected() {
    let (Dir, Host, Evidence, Session) = SummaryFixture(false, false).await;
    let Run = Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            "Summary",
            serde_json::from_value(json!({"Input":"/compact","Compaction":{}})).unwrap(),
        )
        .await
        .unwrap();
    let Program = PendingSummary(&Host, &Evidence, &Session, &Run.Id, 1).await;
    Host.Stop().await;
    Host.Store
        .RecoverRemoteRun(&Session, &Run.Id)
        .await
        .unwrap();
    let Journal = Host.Store.Journal(&Session, &Run.Id);
    Journal.Transition(RunState::Running, None).await.unwrap();
    let Before = Journal.BudgetState().await.unwrap();
    let Output = {
        let Remote = Evidence.Remote.lock().await;
        let (Message, Tokens, _) = Remote.values().next().unwrap();
        ModelOutput {
            Message: Message.clone(),
            OutputTokens: *Tokens,
        }
    };
    let Pool = Database(&Dir).await;
    sqlx::raw_sql("CREATE TRIGGER failSummaryUpdate BEFORE UPDATE OF Body ON SummaryPrograms BEGIN SELECT RAISE(ABORT, 'injected summary checkpoint failure'); END;").execute(&Pool).await.unwrap();
    assert_eq!(
        Journal
            .CommitSummaryStep(&Program, &Output)
            .await
            .unwrap_err()
            .Code,
        "Storage.Failure"
    );
    assert_eq!(
        Journal.PendingSummaryProgram().await.unwrap(),
        Some(Program.clone())
    );
    let RolledBack = Journal.BudgetState().await.unwrap();
    assert_eq!(RolledBack.OwnTokens, Before.OwnTokens);
    assert_eq!(RolledBack.ReservedTokens, Before.ReservedTokens);
    sqlx::raw_sql("DROP TRIGGER failSummaryUpdate")
        .execute(&Pool)
        .await
        .unwrap();
    let Saved = Journal.CommitSummaryStep(&Program, &Output).await.unwrap();
    assert!(Saved.Done && Saved.Pending.is_none());
    assert_eq!(Saved.Used, 4);
    assert_eq!(
        Journal
            .CommitSummaryStep(&Program, &Output)
            .await
            .unwrap_err()
            .Code,
        "Compaction.Program"
    );
    let After = Journal.BudgetState().await.unwrap();
    assert_eq!(After.OwnTokens, Before.OwnTokens + 4);
    assert_eq!(
        After.ReservedTokens,
        Before.ReservedTokens - Program.Pending.as_ref().unwrap().Tokens
    );
    assert!(
        !Journal
            .Messages()
            .await
            .unwrap()
            .iter()
            .any(|Message| Message.Id.starts_with("compaction:"))
    );
    assert_eq!(Evidence.SummaryCalls.load(Ordering::SeqCst), 1);
    Pool.close().await;
}
