//! The attention projection follows its sources in the same transaction,
//! keeps seen cursors per principal and Session, and equals a rebuild.
use ArmillaryProtocol::*;
use ArmillaryStore::{SessionTerms, Store};
use serde_json::json;
use sqlx::SqlitePool;

fn snapshot() -> SessionSnapshot {
    serde_json::from_value(json!({
        "recipe":{"id":"r","revision":1,"modelBinding":{"id":"b","revision":1},"prompts":{"system":{"mode":"none"}},"permissions":{"allowedTools":[],"requireApproval":[]},"budget":{"maxTurns":4,"maxOutputTokens":1024,"timeoutSeconds":10}},
        "binding":{"id":"b","revision":1,"instance":{"id":"i","revision":1},"providerModel":"m","contextTokens":32768,"maxOutputTokens":512,"capabilities":["chat"],"parameters":{},"recipe":{"version":"1","profile":"agent"}},
        "instance":{"id":"i","revision":1,"driver":"vLLM","endpoint":"http://localhost:1","resourceGroup":"g","maxConcurrency":1,"parameters":{}},
        "prompts":{},"toolDefinitions":[]
    }))
    .unwrap()
}

struct Fixture {
    _dir: tempfile::TempDir,
    store: Store,
    /// A second connection that writes source rows the way any Store path would.
    raw: SqlitePool,
    run: String,
}
impl Fixture {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).await.unwrap();
        store
            .createSession("s", "w", &snapshot(), &SessionTerms::persistent())
            .await
            .unwrap();
        let request: RunRequest = serde_json::from_value(json!({"input":"hello"})).unwrap();
        let (run, _) = store.acceptRun("s", "first", &request).await.unwrap();
        let raw = SqlitePool::connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(dir.path().join("armillarium.sqlite3")),
        )
        .await
        .unwrap();
        Self {
            _dir: dir,
            store,
            raw,
            run: run.id,
        }
    }
    async fn sql(&self, statement: &str) {
        sqlx::raw_sql(statement).execute(&self.raw).await.unwrap();
    }
    /// The (id, kind, reason) of every item a principal has not seen.
    async fn items(&self, principal: &str) -> Vec<(String, String, String)> {
        let (entries, _) = self.store.attentionItems(principal).await.unwrap();
        entries
            .into_iter()
            .map(|entry| {
                let kind = serde_json::to_value(entry.item.kind).unwrap();
                (
                    entry.item.id,
                    kind.as_str().unwrap().to_owned(),
                    entry.item.reason,
                )
            })
            .collect()
    }
    async fn activity(&self) -> SessionActivity {
        self.store.session("s").await.unwrap().activity
    }
}
fn item(id: &str, kind: &str, reason: &str) -> (String, String, String) {
    (id.into(), kind.into(), reason.into())
}

#[tokio::test]
async fn jobNoticeIsScopedAndDurableUnderConcurrentRetries() {
    let fixture = Fixture::new().await;
    fixture.sql(&format!(
        "INSERT INTO Calls(RunId,CallId,Intent,Effect,Capture) VALUES('{}','notice','{{}}','{{}}',0);
        INSERT INTO Jobs(Id,SessionId,RunId,CallId,Kind,State,Preview) VALUES('completed-job','s','{}','notice','exec','running','{{}}');",
        fixture.run, fixture.run,
    )).await;
    let s = &fixture.store;
    let actor = ArmillaryCore::Principals::Caller::LocalOwner;
    assert_eq!(
        s.enqueueJobNotice("s", "completed-job", 100, &actor)
            .await
            .unwrap_err()
            .code,
        "job.state"
    );
    assert_eq!(
        s.enqueueJobNotice("other", "completed-job", 100, &actor)
            .await
            .unwrap_err()
            .code,
        "job.notFound"
    );
    fixture
        .sql("UPDATE Jobs SET State='completed' WHERE Id='completed-job'")
        .await;
    let (first, second) = tokio::join!(
        s.enqueueJobNotice("s", "completed-job", 101, &actor),
        s.enqueueJobNotice("s", "completed-job", 102, &actor),
    );
    let first = first.unwrap();
    assert_eq!(second.unwrap(), first);
    assert_eq!(first.source.as_ref().unwrap().kind, "jobNotice");
    assert_eq!(
        s.inputs("s").await.unwrap().pending,
        std::slice::from_ref(&first)
    );
    assert_eq!(
        s.withdrawInput("s", &first.id).await.unwrap_err().code,
        "input.notEditable"
    );
    assert_eq!(
        s.enqueueJobNotice("s", "completed-job", 103, &actor)
            .await
            .unwrap(),
        first
    );
}

#[tokio::test]
async fn approvalsAndOutcomesFollowTheirRunAndSessionActivity() {
    let fixture = Fixture::new().await;
    let run = &fixture.run;
    assert!(fixture.items("p").await.is_empty());
    assert_eq!(fixture.activity().await, SessionActivity::Working);
    fixture
        .sql(&format!(
            "INSERT INTO ExecutionApprovals(OwnerKind,Id,SessionId,RunId,CallId,Body,State) VALUES('run','a1','s','{run}','c1','{{}}','pending');\
             UPDATE Runs SET State='awaitingPermission' WHERE Id='{run}'"
        ))
        .await;
    assert_eq!(
        fixture.items("p").await,
        [item("approval:a1", "approval", "approval.pending")]
    );
    assert_eq!(fixture.activity().await, SessionActivity::Waiting);
    let (entries, _) = fixture.store.attentionItems("p").await.unwrap();
    assert_eq!(
        json!(entries[0].item.subject),
        json!({"kind":"approval","sessionId":"s","approvalId":"a1","runId":run})
    );
    assert_eq!(entries[0].place.workspaceId.as_deref(), Some("w"));
    assert_eq!(entries[0].place.recipeId.as_deref(), Some("r"));
    // Ending the Run ends the approval it waited on.
    fixture
        .sql(&format!(
            "UPDATE Runs SET State='completed' WHERE Id='{run}'"
        ))
        .await;
    let completed = format!("run:{run}");
    assert_eq!(
        fixture.items("p").await,
        [item(&completed, "completed", "run.completed")]
    );
    assert_eq!(fixture.activity().await, SessionActivity::Idle);
    let changes = fixture.store.attentionEvents("p", 0, 100).await.unwrap();
    let kinds: Vec<_> = changes
        .iter()
        .map(|change| (change.event.kind.as_str(), change.event.itemId.as_str()))
        .collect();
    assert_eq!(
        kinds,
        [
            ("attention.upserted", "approval:a1"),
            // One transaction: the Run's own item, then the approval it ended.
            ("attention.upserted", completed.as_str()),
            ("attention.removed", "approval:a1"),
        ]
    );
    assert_eq!(fixture.store.attentionSequence().await.unwrap(), 3);
}

#[tokio::test]
async fn seenCursorsBelongToAPrincipalAndOnlyMoveForward() {
    let fixture = Fixture::new().await;
    let run = &fixture.run;
    fixture
        .sql(&format!("UPDATE Runs SET State='failed' WHERE Id='{run}'"))
        .await;
    let (entries, _) = fixture.store.attentionItems("p").await.unwrap();
    let sequence: u64 = entries[0]
        .item
        .sessionSequence
        .as_ref()
        .unwrap()
        .parse()
        .unwrap();
    let current: u64 = fixture
        .store
        .session("s")
        .await
        .unwrap()
        .cursor
        .parse()
        .unwrap();
    assert_eq!(
        fixture
            .store
            .markSessionSeen("p", "s", current + 1)
            .await
            .unwrap_err()
            .code,
        "attention.cursorAhead"
    );
    let before = fixture.store.attentionSequence().await.unwrap();
    assert_eq!(
        fixture
            .store
            .markSessionSeen("p", "s", sequence)
            .await
            .unwrap(),
        sequence
    );
    assert!(fixture.items("p").await.is_empty());
    // Another principal still sees the failure, and does not see p's removal.
    assert_eq!(fixture.items("q").await.len(), 1);
    let ofP = fixture
        .store
        .attentionEvents("p", before, 10)
        .await
        .unwrap();
    assert_eq!(ofP.len(), 1);
    assert_eq!(ofP[0].event.kind, "attention.removed");
    assert!(
        fixture
            .store
            .attentionEvents("q", before, 10)
            .await
            .unwrap()
            .is_empty()
    );
    // The earlier upsert no longer reaches p; it still reaches q.
    assert!(
        fixture
            .store
            .attentionEvents("p", 0, 10)
            .await
            .unwrap()
            .iter()
            .all(|change| change.event.kind == "attention.removed")
    );
    // A smaller cursor leaves the cursor in force.
    assert_eq!(
        fixture.store.markSessionSeen("p", "s", 0).await.unwrap(),
        sequence
    );
}

#[tokio::test]
async fn decisionsOfTriggersCronsAndInterruptionsAppearAndClear() {
    let fixture = Fixture::new().await;
    let run = &fixture.run;
    let definition =
        json!({"id":"t","revision":1,"recipe":{"id":"nightly","revision":3},"workspaceId":"ops"})
            .to_string();
    fixture
        .sql(&format!(
            "INSERT INTO Triggers(Id,Revision,Version,State) VALUES('t',1,1,'enabled');\
             INSERT INTO TriggerDefinitions(TriggerId,Revision,Body,DependencyDigest,TzdbVersion) VALUES('t',1,'{definition}','d','2026a');\
             INSERT INTO TriggerFires(Id,TriggerId,Revision,OccurrenceKey,RequestHash,Payload,State,NominalMs,SessionKey) \
             VALUES('f','t',1,'o','h','{{}}','missed',0,'k');\
             UPDATE Runs SET State='interrupted' WHERE Id='{run}'"
        ))
        .await;
    let (entries, _) = fixture.store.attentionItems("p").await.unwrap();
    let ids: Vec<_> = entries.iter().map(|entry| entry.item.id.as_str()).collect();
    // A decision ranks above an interruption.
    assert_eq!(ids, ["triggerFire:f", format!("run:{run}").as_str()]);
    assert_eq!(
        json!(entries[0].item.subject),
        json!({"kind":"triggerFire","triggerId":"t","fireId":"f"})
    );
    assert_eq!(entries[0].place.workspaceId.as_deref(), Some("ops"));
    assert_eq!(entries[0].item.recipe.as_ref().unwrap().revision, 3);
    // Deciding the fire and retrying the Run clear both.
    fixture
        .sql("UPDATE TriggerFires SET State='skipped' WHERE Id='f'")
        .await;
    let request: RunRequest =
        serde_json::from_value(json!({"input":"again","attemptOf":run})).unwrap();
    fixture
        .store
        .acceptRun("s", "retry", &request)
        .await
        .unwrap();
    assert!(fixture.items("p").await.is_empty());
}

#[tokio::test]
async fn anItemFollowsItsSourceToAnotherKind() {
    let fixture = Fixture::new().await;
    let run = &fixture.run;
    let id = format!("run:{run}");
    for (state, kind) in [("reconcileRequired", "reconcile"), ("failed", "failed")] {
        fixture
            .sql(&format!("UPDATE Runs SET State='{state}' WHERE Id='{run}'"))
            .await;
        assert_eq!(
            fixture.items("p").await,
            [item(&id, kind, &format!("run.{state}"))]
        );
    }
    assert_eq!(fixture.activity().await, SessionActivity::Idle);
}

#[tokio::test]
async fn aRebuildCorrectsDriftAndChangesNothingOnAConsistentProjection() {
    let fixture = Fixture::new().await;
    let run = &fixture.run;
    fixture
        .sql(&format!(
            "UPDATE Runs SET State='reconcileRequired' WHERE Id='{run}'"
        ))
        .await;
    let before = fixture.items("p").await;
    let sequence = fixture.store.attentionSequence().await.unwrap();
    fixture.store.rebuildAttention().await.unwrap();
    assert_eq!(fixture.items("p").await, before);
    assert_eq!(fixture.store.attentionSequence().await.unwrap(), sequence);
    // An item lost outside the projection returns with the rebuild.
    fixture.sql("DELETE FROM AttentionItems").await;
    fixture.store.rebuildAttention().await.unwrap();
    assert_eq!(fixture.items("p").await, before);
    assert_eq!(fixture.activity().await, SessionActivity::Waiting);
}

#[tokio::test]
async fn aCursorOlderThanTheRetainedEventsMustListAgain() {
    let fixture = Fixture::new().await;
    let run = &fixture.run;
    fixture
        .sql(&format!(
            "UPDATE Runs SET State='completed' WHERE Id='{run}'"
        ))
        .await;
    assert_eq!(fixture.store.attentionEvents("p", 1, 10).await.unwrap(), []);
    fixture.sql("DELETE FROM AttentionEvents").await;
    assert_eq!(
        fixture
            .store
            .attentionEvents("p", 0, 10)
            .await
            .unwrap_err()
            .code,
        "events.resetRequired"
    );
    assert_eq!(
        fixture
            .store
            .attentionEvents("p", 9, 10)
            .await
            .unwrap_err()
            .code,
        "events.invalidCursor"
    );
}

/// How a case's item leaves: a write of its source, or the principal seeing its Session.
enum Clear {
    Write(&'static str),
    Seen,
}
/// One source of the projection: the rows that make it want an item, the item, and what clears it.
struct Source {
    setup: &'static str,
    id: &'static str,
    kind: &'static str,
    reason: &'static str,
    clear: Clear,
}

/// Every source of the projection with each state that wants an item.
fn sources() -> Vec<Source> {
    let agent = "INSERT INTO Agents(Id,SessionId,Body,Snapshot) VALUES('g','s','{}','{}');";
    let job = "INSERT INTO Calls(RunId,CallId,Intent,Effect,Capture) VALUES('RUN','c9','{}','{}',0);\
               INSERT INTO Jobs(Id,SessionId,RunId,CallId,Kind,State,Preview) VALUES('j','s','RUN','c9','exec','running','{}');";
    let definition =
        json!({"id":"t","revision":1,"recipe":{"id":"nightly","revision":3},"workspaceId":"ops"})
            .to_string();
    let trigger = format!(
        "INSERT INTO Triggers(Id,Revision,Version,State) VALUES('t',1,1,'enabled');\
         INSERT INTO TriggerDefinitions(TriggerId,Revision,Body,DependencyDigest,TzdbVersion) VALUES('t',1,'{definition}','d','2026a');\
         INSERT INTO TriggerFires(Id,TriggerId,Revision,OccurrenceKey,RequestHash,Payload,State,NominalMs,SessionKey) \
         VALUES('f','t',1,'o','h','{{}}','missed',0,'k');"
    );
    let trigger: &'static str = Box::leak(trigger.into_boxed_str());
    let with = |first: &str, second: &str| -> &'static str {
        Box::leak(format!("{first}{second}").into_boxed_str())
    };
    vec![
        Source {
            setup: "UPDATE Runs SET State='awaitingPermission' WHERE Id='RUN';\
                    INSERT INTO ExecutionApprovals(OwnerKind,Id,SessionId,RunId,CallId,Body,State) VALUES('run','a','s','RUN','c1','{}','pending');",
            id: "approval:a",
            kind: "approval",
            reason: "approval.pending",
            clear: Clear::Write("UPDATE ExecutionApprovals SET State='approved' WHERE OwnerKind='run' AND Id='a'"),
        },
        Source {
            setup: with(
                agent,
                "INSERT INTO AgentExecutions(Id,AgentId,SessionId,State,OriginKind,Body) VALUES('e','g','s','waitingApproval','tool','{}');\
                 INSERT INTO ExecutionApprovals(OwnerKind,Id,SessionId,AgentId,ExecutionId,Epoch,CallId,Body,State) VALUES('agent','aa','s','g','e',1,'c','{}','pending');",
            ),
            id: "agentApproval:aa",
            kind: "approval",
            reason: "agentApproval.pending",
            clear: Clear::Write("UPDATE ExecutionApprovals SET Consumed=1 WHERE OwnerKind='agent' AND Id='aa'"),
        },
        Source {
            setup: with(
                "UPDATE Runs SET State='running' WHERE Id='RUN';",
                with(
                    job,
                    "INSERT INTO ExecutionApprovals(OwnerKind,Id,SessionId,RunId,JobId,StepPath,Attempt,CallId,Body,State) VALUES('workflow','wa','s','RUN','j','p',1,'c','{}','pending');",
                ),
            ),
            id: "workflowApproval:wa",
            kind: "approval",
            reason: "workflowApproval.pending",
            clear: Clear::Write("UPDATE ExecutionApprovals SET State='denied' WHERE OwnerKind='workflow' AND Id='wa'"),
        },
        Source {
            setup: trigger,
            id: "triggerFire:f",
            kind: "decision",
            reason: "triggerFire.missed",
            clear: Clear::Write("UPDATE TriggerFires SET State='skipped' WHERE Id='f'"),
        },
        Source {
            setup: "INSERT INTO SessionCrons(Id,SessionId,IdemKey,Request,State,Recurring,Durable,Fold,ExpiresMs,CreatedMs,TzdbVersion) \
                    VALUES('cr','s','k','{}','missed',0,1,'{}',0,0,'2026a');",
            id: "sessionCron:cr",
            kind: "decision",
            reason: "sessionCron.missed",
            clear: Clear::Write("UPDATE SessionCrons SET Decision='skip' WHERE Id='cr'"),
        },
        Source {
            // The selection's gateway attempt is beside the point: its rows are left out.
            setup: "PRAGMA foreign_keys=OFF; UPDATE Runs SET State='running' WHERE Id='RUN';\
                    INSERT INTO ModelCandidateSelections(AttemptId,Body) VALUES('m','{\"policy\":{\"kind\":\"manual\"}}');\
                    INSERT INTO ModelCandidateRunAnchors(AttemptId,RunId,SourceDigest) VALUES('m','RUN','d');",
            id: "modelSelection:m",
            kind: "decision",
            reason: "modelSelection.pending",
            clear: Clear::Write(
                "UPDATE ModelCandidateSelections SET Body=json_set(Body,'$.candidateId','c') WHERE AttemptId='m'",
            ),
        },
        Source {
            setup: "UPDATE Runs SET State='reconcileRequired' WHERE Id='RUN';",
            id: "run:RUN",
            kind: "reconcile",
            reason: "run.reconcileRequired",
            clear: Clear::Write("UPDATE Runs SET State='cancelled' WHERE Id='RUN'"),
        },
        Source {
            setup: "UPDATE Runs SET State='interrupted' WHERE Id='RUN';",
            id: "run:RUN",
            kind: "interrupted",
            reason: "run.interrupted",
            clear: Clear::Write("UPDATE Sessions SET State='closed' WHERE Id='s'"),
        },
        Source {
            setup: "UPDATE Runs SET State='failed' WHERE Id='RUN';",
            id: "run:RUN",
            kind: "failed",
            reason: "run.failed",
            clear: Clear::Seen,
        },
        Source {
            setup: "UPDATE Runs SET State='completed' WHERE Id='RUN';",
            id: "run:RUN",
            kind: "completed",
            reason: "run.completed",
            clear: Clear::Seen,
        },
        Source {
            setup: with(
                agent,
                "INSERT INTO AgentExecutions(Id,AgentId,SessionId,State,OriginKind,Body) VALUES('e','g','s','reconcileRequired','tool','{}');",
            ),
            id: "agentExecution:e",
            kind: "reconcile",
            reason: "agentExecution.reconcileRequired",
            clear: Clear::Write("UPDATE AgentExecutions SET State='cancelled' WHERE Id='e'"),
        },
        Source {
            setup: with(
                agent,
                "INSERT INTO AgentExecutions(Id,AgentId,SessionId,State,OriginKind,Body) VALUES('e','g','s','interrupted','tool','{}');",
            ),
            id: "agentExecution:e",
            kind: "interrupted",
            reason: "agentExecution.interrupted",
            clear: Clear::Write("UPDATE Sessions SET State='closed' WHERE Id='s'"),
        },
        Source {
            setup: with(
                agent,
                "INSERT INTO AgentExecutions(Id,AgentId,SessionId,State,OriginKind,Body) VALUES('e','g','s','failed','tool','{}');",
            ),
            id: "agentExecution:e",
            kind: "failed",
            reason: "agentExecution.failed",
            clear: Clear::Seen,
        },
        Source {
            setup: with(
                agent,
                "INSERT INTO AgentExecutions(Id,AgentId,SessionId,State,OriginKind,Body) VALUES('e','g','s','completed','tool','{}');",
            ),
            id: "agentExecution:e",
            kind: "completed",
            reason: "agentExecution.completed",
            clear: Clear::Seen,
        },
        Source {
            setup: with(
                job,
                "UPDATE Jobs SET State='reconcileRequired' WHERE Id='j';",
            ),
            id: "job:j",
            kind: "reconcile",
            reason: "job.reconcileRequired",
            clear: Clear::Write("UPDATE Jobs SET State='cancelled' WHERE Id='j'"),
        },
        Source {
            setup: with(job, "UPDATE Jobs SET State='interrupted' WHERE Id='j';"),
            id: "job:j",
            kind: "interrupted",
            reason: "job.interrupted",
            clear: Clear::Write("UPDATE Sessions SET State='closed' WHERE Id='s'"),
        },
        Source {
            setup: with(job, "UPDATE Jobs SET State='failed' WHERE Id='j';"),
            id: "job:j",
            kind: "failed",
            reason: "job.failed",
            clear: Clear::Seen,
        },
        Source {
            setup: with(job, "UPDATE Jobs SET State='completed' WHERE Id='j';"),
            id: "job:j",
            kind: "completed",
            reason: "job.completed",
            clear: Clear::Seen,
        },
    ]
}

#[tokio::test]
async fn everySourceKindAppearsEqualsARebuildAndClears() {
    for source in sources() {
        let fixture = Fixture::new().await;
        let run = fixture.run.clone();
        let id = source.id.replace("RUN", &run);
        fixture.sql(&source.setup.replace("RUN", &run)).await;
        let listed: Vec<_> = fixture
            .items("p")
            .await
            .into_iter()
            .filter(|(listed, _, _)| *listed == id)
            .collect();
        assert_eq!(listed, [item(&id, source.kind, source.reason)], "{id}");
        // A restart rebuilds the projection from durable state; it changes nothing.
        let before = fixture.items("p").await;
        let sequence = fixture.store.attentionSequence().await.unwrap();
        fixture.store.rebuildAttention().await.unwrap();
        assert_eq!(fixture.items("p").await, before, "{id}");
        assert_eq!(
            fixture.store.attentionSequence().await.unwrap(),
            sequence,
            "{id}"
        );
        match source.clear {
            Clear::Write(statement) => fixture.sql(&statement.replace("RUN", &run)).await,
            Clear::Seen => {
                let seen = fixture.store.session("s").await.unwrap().cursor;
                fixture
                    .store
                    .markSessionSeen("p", "s", seen.parse().unwrap())
                    .await
                    .unwrap();
                // Another principal still has it.
                assert!(
                    fixture
                        .items("q")
                        .await
                        .iter()
                        .any(|(listed, _, _)| *listed == id)
                );
            }
        }
        assert!(
            !fixture
                .items("p")
                .await
                .iter()
                .any(|(listed, _, _)| *listed == id),
            "{id} clears"
        );
    }
}

#[tokio::test]
async fn filingPreservesHistoryAndDeletionRemovesOnlyTheClosedSession() {
    let fixture = Fixture::new().await;
    let store = &fixture.store;
    store
        .createSession("other", "w", &snapshot(), &SessionTerms::persistent())
        .await
        .unwrap();
    let before = store.snapshot("s").await.unwrap();
    assert_eq!(
        store.fileSession("s", true).await.unwrap().archived,
        Some(true)
    );
    assert_eq!(store.snapshot("s").await.unwrap()["runs"], before["runs"]);
    assert_eq!(
        store.deleteSession("s").await.unwrap_err().code,
        "session.invalidTransition"
    );
    assert_eq!(
        store.fileSession("s", false).await.unwrap().archived,
        Some(false)
    );
    fixture.sql("UPDATE Runs SET State='completed' WHERE SessionId='s'; UPDATE Sessions SET State='closed' WHERE Id='s';").await;
    store.deleteSession("s").await.unwrap();
    assert_eq!(
        store.snapshot("s").await.unwrap_err().code,
        "session.notFound"
    );
    assert!(!store.sessionExists("s").await.unwrap());
    assert!(store.sessionExists("other").await.unwrap());
    assert!(store.attentionItems("owner").await.unwrap().0.is_empty());
}
