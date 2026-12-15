use super::Candidates::{AssertSelected, Pending, Setup, SetupBudget};
use super::*;
use ArmillaryServerPorts::{SamplingJournal, TranscriptJournal};

fn Choice(Event: &Event) -> ModelCandidateDecision {
    ModelCandidateDecision {
        ResultDigest: Event.Payload["ResultDigest"].as_str().unwrap().into(),
        CandidateId: "chosen".into(),
    }
}
fn Recovery(Event: &Event) -> RunCandidateRecoveryRequest {
    RunCandidateRecoveryRequest {
        ResultDigest: Choice(Event).ResultDigest,
        AttemptId: Event.Payload["AttemptId"].as_str().unwrap().into(),
    }
}
async fn Choose(Host: &Host, Session: &str, Event: &Event) -> ModelSelectionSummary {
    Host.DecideModelCandidate(
        &ArmillaryServerCore::Caller::LocalOwner,
        Session,
        Event.Payload["AttemptId"].as_str().unwrap(),
        &Choice(Event),
    )
    .await
    .unwrap()
}
async fn Reopened(Host: Arc<Host>, Evidence: &Arc<Evidence>) -> Arc<Host> {
    let Config = Host.Config.clone();
    Host.Stop().await;
    drop(Host);
    let Host = Host::Open(Config, Extensions(Evidence)).await.unwrap();
    *Evidence.Responses.lock().await = Some(Arc::new(
        ArmillaryServerPorts::Native::NativeResponses::New(Arc::new(Host.Store.clone())),
    ));
    Host
}
async fn Running(Host: &Host, Run: &str) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let Run = Host
                .Run(&ArmillaryServerCore::Caller::LocalOwner, Run)
                .await
                .unwrap();
            if Run.State == RunState::Running {
                break;
            }
            assert_eq!(Run.State, RunState::Queued, "{Run:?}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn PublicCandidateApiIsScopedNeutralAndReplaysAfterCompletion() {
    let (_Dir, Host, Evidence, Session) = Setup(json!({"Kind":"Manual"})).await;
    let Run = Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            "api",
            serde_json::from_value(json!({"Input":"Read."})).unwrap(),
        )
        .await
        .unwrap();
    let First = Pending(&Host, &Session, 0).await;
    let Attempt = First.Payload["AttemptId"].as_str().unwrap();
    let List = Host
        .ModelCandidateSelections(&ArmillaryServerCore::Caller::LocalOwner, &Session, 0)
        .await
        .unwrap();
    assert_eq!(List.Items.len(), 1);
    assert!(List.NextSequence.is_none());
    assert!(
        Host.ModelCandidateSelections(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            List.Items[0].Sequence
        )
        .await
        .unwrap()
        .Items
        .is_empty()
    );
    let Detail = Host
        .ModelCandidateDetail(&ArmillaryServerCore::Caller::LocalOwner, &Session, Attempt)
        .await
        .unwrap();
    assert_eq!(Detail.Candidates.len(), 2);
    assert_eq!(Detail.OutputTokens, 8);
    assert!(!json!(Detail).to_string().contains("opaque-test-signature"));
    assert!(!json!(Detail).to_string().contains("native"));
    let Foreign = Host
        .CreateSession(
            &ArmillaryServerCore::Caller::LocalOwner,
            serde_json::from_value(json!({"Recipe":{"Id":"r","Revision":1},"WorkspaceId":"w"}))
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(
        Host.ModelCandidateSelections(&ArmillaryServerCore::Caller::LocalOwner, &Foreign.Id, 0)
            .await
            .unwrap()
            .Items
            .is_empty()
    );
    assert_eq!(
        Host.ModelCandidateDetail(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Foreign.Id,
            Attempt
        )
        .await
        .unwrap_err()
        .Code,
        "Model.SelectionNotFound"
    );
    assert_eq!(
        Host.DecideModelCandidate(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Foreign.Id,
            Attempt,
            &Choice(&First)
        )
        .await
        .unwrap_err()
        .Code,
        "Model.SelectionNotFound"
    );
    let mut Wrong = Choice(&First);
    Wrong.ResultDigest = "f".repeat(64);
    assert_eq!(
        Host.DecideModelCandidate(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            Attempt,
            &Wrong
        )
        .await
        .unwrap_err()
        .Code,
        "Model.SelectionConflict"
    );
    let Accepted = Choose(&Host, &Session, &First).await;
    let Second = Pending(&Host, &Session, First.Sequence.parse().unwrap()).await;
    Choose(&Host, &Session, &Second).await;
    Wait(&Host, &Session, &Run.Id, false).await;
    assert_eq!(Choose(&Host, &Session, &First).await, Accepted);
    let Host = Reopened(Host, &Evidence).await;
    assert_eq!(Choose(&Host, &Session, &First).await, Accepted);
    Wrong = Choice(&First);
    Wrong.CandidateId = "reject".into();
    assert_eq!(
        Host.DecideModelCandidate(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            Attempt,
            &Wrong
        )
        .await
        .unwrap_err()
        .Code,
        "Model.SelectionConflict"
    );
    AssertSelected(&Host, &Session, &Run.Id, &Evidence).await;
    Host.Stop().await;
}

#[tokio::test]
async fn MainRecoveryReusesFinalReservedTurnWithoutRepeatingPreviousToolsOrRefillingBudget() {
    let (_Dir, Host, Evidence, Session) = SetupBudget(json!({"Kind":"Manual"}), 2, 128).await;
    let Run = Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            "bounded",
            serde_json::from_value(json!({"Input":"Read."})).unwrap(),
        )
        .await
        .unwrap();
    let First = Pending(&Host, &Session, 0).await;
    Choose(&Host, &Session, &First).await;
    let Second = Pending(&Host, &Session, First.Sequence.parse().unwrap()).await;
    let Budget = Host
        .Store
        .Journal(&Session, &Run.Id)
        .BudgetState()
        .await
        .unwrap();
    assert_eq!(Budget.Turns, 2);
    assert_eq!(Budget.RemainingTokens(), 0);
    let Before = Host
        .Store
        .Journal(&Session, &Run.Id)
        .Messages()
        .await
        .unwrap();
    let Host = Reopened(Host, &Evidence).await;
    let Request = Recovery(&Second);
    assert_eq!(
        Host.Run(&ArmillaryServerCore::Caller::LocalOwner, &Run.Id)
            .await
            .unwrap()
            .State,
        RunState::Interrupted
    );
    assert!(
        Host.DecideModelCandidate(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            &Request.AttemptId,
            &Choice(&Second)
        )
        .await
        .is_err()
    );
    let Accepted = Host
        .RecoverRunCandidates(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            &Run.Id,
            "recover-final",
            &Request,
        )
        .await
        .unwrap();
    assert_eq!(Accepted.Id, Run.Id);
    assert_eq!(
        Host.RecoverRunCandidates(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            &Run.Id,
            "recover-final",
            &Request
        )
        .await
        .unwrap(),
        Accepted
    );
    Running(&Host, &Run.Id).await;
    let Resumed = Host
        .Store
        .Journal(&Session, &Run.Id)
        .BudgetState()
        .await
        .unwrap();
    assert_eq!(Resumed.Turns, Budget.Turns);
    assert_eq!(Resumed.DeadlineAt, Budget.DeadlineAt);
    assert_eq!(Resumed.ChargedTokens(), Budget.ChargedTokens());
    Choose(&Host, &Session, &Second).await;
    Wait(&Host, &Session, &Run.Id, false).await;
    AssertSelected(&Host, &Session, &Run.Id, &Evidence).await;
    let After = Host
        .Store
        .Journal(&Session, &Run.Id)
        .Messages()
        .await
        .unwrap();
    assert_eq!(&After[..Before.len()], Before.as_slice());
    assert_eq!(After.len(), Before.len() + 1);
    assert_eq!(
        Host.RecoverRunCandidates(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            &Run.Id,
            "recover-final",
            &Request
        )
        .await
        .unwrap(),
        Accepted
    );
    let mut Changed = Request.clone();
    Changed.ResultDigest = "f".repeat(64);
    assert_eq!(
        Host.RecoverRunCandidates(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            &Run.Id,
            "recover-final",
            &Changed
        )
        .await
        .unwrap_err()
        .Code,
        "Idempotency.Conflict"
    );
    Host.Stop().await;
}

#[tokio::test]
async fn MainRecoveryRejectsContextDriftLaterRunsExpiryAndForeignReceipts() {
    for Condition in ["Context", "Later", "Expired", "digest", "Cancelled"] {
        let (Dir, Host, Evidence, Session) = Setup(json!({"Kind":"Manual"})).await;
        let Run = Host
            .StartRun(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session,
                "Pending",
                serde_json::from_value(json!({"Input":"Read."})).unwrap(),
            )
            .await
            .unwrap();
        let First = Pending(&Host, &Session, 0).await;
        let Host = Reopened(Host, &Evidence).await;
        let mut Request = Recovery(&First);
        match Condition {
            "Context" => Host
                .Store
                .Journal(&Session, &Run.Id)
                .AppendMessage(&TextMessage("User", "new input"))
                .await
                .unwrap(),
            "Later" => {
                Host.Store
                    .AcceptRun(
                        &Session,
                        "Later",
                        &serde_json::from_value(json!({"Input":"new turn","AttemptOf":Run.Id}))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
            }
            "Expired" => {
                let Pool = sqlx::SqlitePool::connect_with(
                    sqlx::sqlite::SqliteConnectOptions::new()
                        .filename(Dir.path().join("data/armillarium.sqlite3")),
                )
                .await
                .unwrap();
                sqlx::query("UPDATE AgentBudgetAccounts SET DeadlineAt='2000-01-01T00:00:00Z'")
                    .execute(&Pool)
                    .await
                    .unwrap();
                Pool.close().await;
            }
            "Cancelled" => {
                Host.Store.RequestSessionRunCancel(&Session).await.unwrap();
            }
            _ => Request.ResultDigest = "f".repeat(64),
        }
        assert!(
            Host.RecoverRunCandidates(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session,
                &Run.Id,
                "invalid-recovery",
                &Request
            )
            .await
            .is_err(),
            "{Condition}"
        );
        assert_eq!(
            Evidence
                .Calls
                .lock()
                .await
                .iter()
                .filter(|Call| Call["Kind"] == "infer")
                .count(),
            1
        );
        Host.Stop().await;
    }
}
