//! The attention projection follows its sources in the same transaction,
//! keeps seen cursors per principal and Session, and equals a rebuild.
use ArmillaryProtocol::*;
use ArmillaryStore::{SessionTerms, Store};
use serde_json::json;
use sqlx::SqlitePool;

fn Snapshot() -> SessionSnapshot {
    serde_json::from_value(json!({
        "Recipe":{"Id":"r","Revision":1,"ModelBinding":{"Id":"b","Revision":1},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":[],"RequireApproval":[]},"Budget":{"MaxTurns":4,"MaxOutputTokens":1024,"TimeoutSeconds":10}},
        "Binding":{"Id":"b","Revision":1,"Instance":{"Id":"i","Revision":1},"ProviderModel":"m","ContextTokens":32768,"MaxOutputTokens":512,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}},
        "Instance":{"Id":"i","Revision":1,"Driver":"vLLM","Endpoint":"http://localhost:1","ResourceGroup":"g","MaxConcurrency":1,"Parameters":{}},
        "Prompts":{},"ToolDefinitions":[]
    }))
    .unwrap()
}

struct Fixture {
    _Dir: tempfile::TempDir,
    Store: Store,
    /// A second connection that writes source rows the way any Store path would.
    Raw: SqlitePool,
    Run: String,
}
impl Fixture {
    async fn New() -> Self {
        let Dir = tempfile::tempdir().unwrap();
        let Store = Store::Open(Dir.path()).await.unwrap();
        Store
            .CreateSession("s", "w", &Snapshot(), &SessionTerms::Persistent())
            .await
            .unwrap();
        let Request: RunRequest = serde_json::from_value(json!({"Input":"hello"})).unwrap();
        let (Run, _) = Store.AcceptRun("s", "First", &Request).await.unwrap();
        let Raw = SqlitePool::connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(Dir.path().join("armillarium.sqlite3")),
        )
        .await
        .unwrap();
        Self {
            _Dir: Dir,
            Store,
            Raw,
            Run: Run.Id,
        }
    }
    async fn Sql(&self, Statement: &str) {
        sqlx::raw_sql(Statement).execute(&self.Raw).await.unwrap();
    }
    /// The (id, kind, reason) of every item a principal has not seen.
    async fn Items(&self, Principal: &str) -> Vec<(String, String, String)> {
        let (Entries, _) = self.Store.AttentionItems(Principal).await.unwrap();
        Entries
            .into_iter()
            .map(|Entry| {
                let Kind = serde_json::to_value(Entry.Item.Kind).unwrap();
                (
                    Entry.Item.Id,
                    Kind.as_str().unwrap().to_owned(),
                    Entry.Item.Reason,
                )
            })
            .collect()
    }
    async fn Activity(&self) -> SessionActivity {
        self.Store.Session("s").await.unwrap().Activity
    }
}
fn Item(Id: &str, Kind: &str, Reason: &str) -> (String, String, String) {
    (Id.into(), Kind.into(), Reason.into())
}

#[tokio::test]
async fn JobNoticeIsScopedAndDurableUnderConcurrentRetries() {
    let Fixture = Fixture::New().await;
    Fixture.Sql(&format!(
        "INSERT INTO Calls(RunId,CallId,Intent,Effect,Capture) VALUES('{}','notice','{{}}','{{}}',0);
        INSERT INTO Jobs(Id,SessionId,RunId,CallId,Kind,State,Preview) VALUES('completed-job','s','{}','notice','exec','Running','{{}}');",
        Fixture.Run, Fixture.Run,
    )).await;
    let S = &Fixture.Store;
    let Actor = ArmillaryCore::Principals::Caller::LocalOwner;
    assert_eq!(
        S.EnqueueJobNotice("s", "completed-job", 100, &Actor)
            .await
            .unwrap_err()
            .Code,
        "Job.State"
    );
    assert_eq!(
        S.EnqueueJobNotice("other", "completed-job", 100, &Actor)
            .await
            .unwrap_err()
            .Code,
        "Job.NotFound"
    );
    Fixture
        .Sql("UPDATE Jobs SET State='Completed' WHERE Id='completed-job'")
        .await;
    let (First, Second) = tokio::join!(
        S.EnqueueJobNotice("s", "completed-job", 101, &Actor),
        S.EnqueueJobNotice("s", "completed-job", 102, &Actor),
    );
    let First = First.unwrap();
    assert_eq!(Second.unwrap(), First);
    assert_eq!(First.Source.as_ref().unwrap().Kind, "JobNotice");
    assert_eq!(
        S.Inputs("s").await.unwrap().Pending,
        std::slice::from_ref(&First)
    );
    assert_eq!(
        S.WithdrawInput("s", &First.Id).await.unwrap_err().Code,
        "Input.NotEditable"
    );
    assert_eq!(
        S.EnqueueJobNotice("s", "completed-job", 103, &Actor)
            .await
            .unwrap(),
        First
    );
}

#[tokio::test]
async fn ApprovalsAndOutcomesFollowTheirRunAndSessionActivity() {
    let Fixture = Fixture::New().await;
    let Run = &Fixture.Run;
    assert!(Fixture.Items("p").await.is_empty());
    assert_eq!(Fixture.Activity().await, SessionActivity::Working);
    Fixture
        .Sql(&format!(
            "INSERT INTO ExecutionApprovals(OwnerKind,Id,SessionId,RunId,CallId,Body,State) VALUES('Run','a1','s','{Run}','c1','{{}}','Pending');\
             UPDATE Runs SET State='AwaitingPermission' WHERE Id='{Run}'"
        ))
        .await;
    assert_eq!(
        Fixture.Items("p").await,
        [Item("approval:a1", "Approval", "Approval.Pending")]
    );
    assert_eq!(Fixture.Activity().await, SessionActivity::Waiting);
    let (Entries, _) = Fixture.Store.AttentionItems("p").await.unwrap();
    assert_eq!(
        json!(Entries[0].Item.Subject),
        json!({"Kind":"Approval","SessionId":"s","ApprovalId":"a1","RunId":Run})
    );
    assert_eq!(Entries[0].Place.WorkspaceId.as_deref(), Some("w"));
    assert_eq!(Entries[0].Place.RecipeId.as_deref(), Some("r"));
    // Ending the Run ends the approval it waited on.
    Fixture
        .Sql(&format!(
            "UPDATE Runs SET State='Completed' WHERE Id='{Run}'"
        ))
        .await;
    let Completed = format!("run:{Run}");
    assert_eq!(
        Fixture.Items("p").await,
        [Item(&Completed, "Completed", "Run.Completed")]
    );
    assert_eq!(Fixture.Activity().await, SessionActivity::Idle);
    let Changes = Fixture.Store.AttentionEvents("p", 0, 100).await.unwrap();
    let Kinds: Vec<_> = Changes
        .iter()
        .map(|Change| (Change.Event.Kind.as_str(), Change.Event.ItemId.as_str()))
        .collect();
    assert_eq!(
        Kinds,
        [
            ("Attention.Upserted", "approval:a1"),
            // One transaction: the Run's own item, then the approval it ended.
            ("Attention.Upserted", Completed.as_str()),
            ("Attention.Removed", "approval:a1"),
        ]
    );
    assert_eq!(Fixture.Store.AttentionSequence().await.unwrap(), 3);
}

#[tokio::test]
async fn SeenCursorsBelongToAPrincipalAndOnlyMoveForward() {
    let Fixture = Fixture::New().await;
    let Run = &Fixture.Run;
    Fixture
        .Sql(&format!("UPDATE Runs SET State='Failed' WHERE Id='{Run}'"))
        .await;
    let (Entries, _) = Fixture.Store.AttentionItems("p").await.unwrap();
    let Sequence: u64 = Entries[0]
        .Item
        .SessionSequence
        .as_ref()
        .unwrap()
        .parse()
        .unwrap();
    let Current: u64 = Fixture
        .Store
        .Session("s")
        .await
        .unwrap()
        .Cursor
        .parse()
        .unwrap();
    assert_eq!(
        Fixture
            .Store
            .MarkSessionSeen("p", "s", Current + 1)
            .await
            .unwrap_err()
            .Code,
        "Attention.CursorAhead"
    );
    let Before = Fixture.Store.AttentionSequence().await.unwrap();
    assert_eq!(
        Fixture
            .Store
            .MarkSessionSeen("p", "s", Sequence)
            .await
            .unwrap(),
        Sequence
    );
    assert!(Fixture.Items("p").await.is_empty());
    // Another principal still sees the failure, and does not see p's removal.
    assert_eq!(Fixture.Items("q").await.len(), 1);
    let OfP = Fixture
        .Store
        .AttentionEvents("p", Before, 10)
        .await
        .unwrap();
    assert_eq!(OfP.len(), 1);
    assert_eq!(OfP[0].Event.Kind, "Attention.Removed");
    assert!(
        Fixture
            .Store
            .AttentionEvents("q", Before, 10)
            .await
            .unwrap()
            .is_empty()
    );
    // The earlier upsert no longer reaches p; it still reaches q.
    assert!(
        Fixture
            .Store
            .AttentionEvents("p", 0, 10)
            .await
            .unwrap()
            .iter()
            .all(|Change| Change.Event.Kind == "Attention.Removed")
    );
    // A smaller cursor leaves the cursor in force.
    assert_eq!(
        Fixture.Store.MarkSessionSeen("p", "s", 0).await.unwrap(),
        Sequence
    );
}

#[tokio::test]
async fn DecisionsOfTriggersCronsAndInterruptionsAppearAndClear() {
    let Fixture = Fixture::New().await;
    let Run = &Fixture.Run;
    let Definition =
        json!({"Id":"t","Revision":1,"Recipe":{"Id":"nightly","Revision":3},"WorkspaceId":"ops"})
            .to_string();
    Fixture
        .Sql(&format!(
            "INSERT INTO Triggers(Id,Revision,Version,State) VALUES('t',1,1,'Enabled');\
             INSERT INTO TriggerDefinitions(TriggerId,Revision,Body,DependencyDigest,TzdbVersion) VALUES('t',1,'{Definition}','d','2026a');\
             INSERT INTO TriggerFires(Id,TriggerId,Revision,OccurrenceKey,RequestHash,Payload,State,NominalMs,SessionKey) \
             VALUES('f','t',1,'o','h','{{}}','Missed',0,'k');\
             UPDATE Runs SET State='Interrupted' WHERE Id='{Run}'"
        ))
        .await;
    let (Entries, _) = Fixture.Store.AttentionItems("p").await.unwrap();
    let Ids: Vec<_> = Entries.iter().map(|Entry| Entry.Item.Id.as_str()).collect();
    // A decision ranks above an interruption.
    assert_eq!(Ids, ["triggerFire:f", format!("run:{Run}").as_str()]);
    assert_eq!(
        json!(Entries[0].Item.Subject),
        json!({"Kind":"TriggerFire","TriggerId":"t","FireId":"f"})
    );
    assert_eq!(Entries[0].Place.WorkspaceId.as_deref(), Some("ops"));
    assert_eq!(Entries[0].Item.Recipe.as_ref().unwrap().Revision, 3);
    // Deciding the fire and retrying the Run clear both.
    Fixture
        .Sql("UPDATE TriggerFires SET State='Skipped' WHERE Id='f'")
        .await;
    let Request: RunRequest =
        serde_json::from_value(json!({"Input":"again","AttemptOf":Run})).unwrap();
    Fixture
        .Store
        .AcceptRun("s", "Retry", &Request)
        .await
        .unwrap();
    assert!(Fixture.Items("p").await.is_empty());
}

#[tokio::test]
async fn AnItemFollowsItsSourceToAnotherKind() {
    let Fixture = Fixture::New().await;
    let Run = &Fixture.Run;
    let Id = format!("run:{Run}");
    for (State, Kind) in [("ReconcileRequired", "Reconcile"), ("Failed", "Failed")] {
        Fixture
            .Sql(&format!("UPDATE Runs SET State='{State}' WHERE Id='{Run}'"))
            .await;
        assert_eq!(
            Fixture.Items("p").await,
            [Item(&Id, Kind, &format!("run.{State}"))]
        );
    }
    assert_eq!(Fixture.Activity().await, SessionActivity::Idle);
}

#[tokio::test]
async fn ARebuildCorrectsDriftAndChangesNothingOnAConsistentProjection() {
    let Fixture = Fixture::New().await;
    let Run = &Fixture.Run;
    Fixture
        .Sql(&format!(
            "UPDATE Runs SET State='ReconcileRequired' WHERE Id='{Run}'"
        ))
        .await;
    let Before = Fixture.Items("p").await;
    let Sequence = Fixture.Store.AttentionSequence().await.unwrap();
    Fixture.Store.RebuildAttention().await.unwrap();
    assert_eq!(Fixture.Items("p").await, Before);
    assert_eq!(Fixture.Store.AttentionSequence().await.unwrap(), Sequence);
    // An item lost outside the projection returns with the rebuild.
    Fixture.Sql("DELETE FROM AttentionItems").await;
    Fixture.Store.RebuildAttention().await.unwrap();
    assert_eq!(Fixture.Items("p").await, Before);
    assert_eq!(Fixture.Activity().await, SessionActivity::Waiting);
}

#[tokio::test]
async fn ACursorOlderThanTheRetainedEventsMustListAgain() {
    let Fixture = Fixture::New().await;
    let Run = &Fixture.Run;
    Fixture
        .Sql(&format!(
            "UPDATE Runs SET State='Completed' WHERE Id='{Run}'"
        ))
        .await;
    assert_eq!(Fixture.Store.AttentionEvents("p", 1, 10).await.unwrap(), []);
    Fixture.Sql("DELETE FROM AttentionEvents").await;
    assert_eq!(
        Fixture
            .Store
            .AttentionEvents("p", 0, 10)
            .await
            .unwrap_err()
            .Code,
        "Events.ResetRequired"
    );
    assert_eq!(
        Fixture
            .Store
            .AttentionEvents("p", 9, 10)
            .await
            .unwrap_err()
            .Code,
        "Events.InvalidCursor"
    );
}

/// How a case's item leaves: a write of its source, or the principal seeing its Session.
enum Clear {
    Write(&'static str),
    Seen,
}
/// One source of the projection: the rows that make it want an item, the item, and what clears it.
struct Source {
    Setup: &'static str,
    Id: &'static str,
    Kind: &'static str,
    Reason: &'static str,
    Clear: Clear,
}

/// Every source of the projection with each state that wants an item.
fn Sources() -> Vec<Source> {
    let Agent = "INSERT INTO Agents(Id,SessionId,Body,Snapshot) VALUES('g','s','{}','{}');";
    let Job = "INSERT INTO Calls(RunId,CallId,Intent,Effect,Capture) VALUES('RUN','c9','{}','{}',0);\
               INSERT INTO Jobs(Id,SessionId,RunId,CallId,Kind,State,Preview) VALUES('j','s','RUN','c9','exec','Running','{}');";
    let Definition =
        json!({"Id":"t","Revision":1,"Recipe":{"Id":"nightly","Revision":3},"WorkspaceId":"ops"})
            .to_string();
    let Trigger = format!(
        "INSERT INTO Triggers(Id,Revision,Version,State) VALUES('t',1,1,'Enabled');\
         INSERT INTO TriggerDefinitions(TriggerId,Revision,Body,DependencyDigest,TzdbVersion) VALUES('t',1,'{Definition}','d','2026a');\
         INSERT INTO TriggerFires(Id,TriggerId,Revision,OccurrenceKey,RequestHash,Payload,State,NominalMs,SessionKey) \
         VALUES('f','t',1,'o','h','{{}}','Missed',0,'k');"
    );
    let Trigger: &'static str = Box::leak(Trigger.into_boxed_str());
    let With = |First: &str, Second: &str| -> &'static str {
        Box::leak(format!("{First}{Second}").into_boxed_str())
    };
    vec![
        Source {
            Setup: "UPDATE Runs SET State='AwaitingPermission' WHERE Id='RUN';\
                    INSERT INTO ExecutionApprovals(OwnerKind,Id,SessionId,RunId,CallId,Body,State) VALUES('Run','a','s','RUN','c1','{}','Pending');",
            Id: "approval:a",
            Kind: "Approval",
            Reason: "Approval.Pending",
            Clear: Clear::Write(
                "UPDATE ExecutionApprovals SET State='Approved' WHERE OwnerKind='Run' AND Id='a'",
            ),
        },
        Source {
            Setup: With(
                Agent,
                "INSERT INTO AgentExecutions(Id,AgentId,SessionId,State,OriginKind,Body) VALUES('e','g','s','WaitingApproval','Tool','{}');\
                 INSERT INTO ExecutionApprovals(OwnerKind,Id,SessionId,AgentId,ExecutionId,Epoch,CallId,Body,State) VALUES('Agent','aa','s','g','e',1,'c','{}','Pending');",
            ),
            Id: "agentApproval:aa",
            Kind: "Approval",
            Reason: "AgentApproval.Pending",
            Clear: Clear::Write(
                "UPDATE ExecutionApprovals SET Consumed=1 WHERE OwnerKind='Agent' AND Id='aa'",
            ),
        },
        Source {
            Setup: With(
                "UPDATE Runs SET State='Running' WHERE Id='RUN';",
                With(
                    Job,
                    "INSERT INTO ExecutionApprovals(OwnerKind,Id,SessionId,RunId,JobId,StepPath,Attempt,CallId,Body,State) VALUES('Workflow','wa','s','RUN','j','p',1,'c','{}','Pending');",
                ),
            ),
            Id: "workflowApproval:wa",
            Kind: "Approval",
            Reason: "WorkflowApproval.Pending",
            Clear: Clear::Write(
                "UPDATE ExecutionApprovals SET State='Denied' WHERE OwnerKind='Workflow' AND Id='wa'",
            ),
        },
        Source {
            Setup: Trigger,
            Id: "triggerFire:f",
            Kind: "Decision",
            Reason: "TriggerFire.Missed",
            Clear: Clear::Write("UPDATE TriggerFires SET State='Skipped' WHERE Id='f'"),
        },
        Source {
            Setup: "INSERT INTO SessionCrons(Id,SessionId,IdemKey,Request,State,Recurring,Durable,Fold,ExpiresMs,CreatedMs,TzdbVersion) \
                    VALUES('cr','s','k','{}','Missed',0,1,'{}',0,0,'2026a');",
            Id: "sessionCron:cr",
            Kind: "Decision",
            Reason: "SessionCron.Missed",
            Clear: Clear::Write("UPDATE SessionCrons SET Decision='Skip' WHERE Id='cr'"),
        },
        Source {
            // The selection's gateway attempt is beside the point: its rows are left out.
            Setup: "PRAGMA foreign_keys=OFF; UPDATE Runs SET State='Running' WHERE Id='RUN';\
                    INSERT INTO ModelCandidateSelections(AttemptId,Body) VALUES('m','{\"policy\":{\"kind\":\"manual\"}}');\
                    INSERT INTO ModelCandidateRunAnchors(AttemptId,RunId,SourceDigest) VALUES('m','RUN','d');",
            Id: "modelSelection:m",
            Kind: "Decision",
            Reason: "ModelSelection.Pending",
            Clear: Clear::Write(
                "UPDATE ModelCandidateSelections SET Body=json_set(Body,'$.CandidateId','c') WHERE AttemptId='m'",
            ),
        },
        Source {
            Setup: "UPDATE Runs SET State='ReconcileRequired' WHERE Id='RUN';",
            Id: "run:RUN",
            Kind: "Reconcile",
            Reason: "Run.ReconcileRequired",
            Clear: Clear::Write("UPDATE Runs SET State='Cancelled' WHERE Id='RUN'"),
        },
        Source {
            Setup: "UPDATE Runs SET State='Interrupted' WHERE Id='RUN';",
            Id: "run:RUN",
            Kind: "Interrupted",
            Reason: "Run.Interrupted",
            Clear: Clear::Write("UPDATE Sessions SET State='Closed' WHERE Id='s'"),
        },
        Source {
            Setup: "UPDATE Runs SET State='Failed' WHERE Id='RUN';",
            Id: "run:RUN",
            Kind: "Failed",
            Reason: "Run.Failed",
            Clear: Clear::Seen,
        },
        Source {
            Setup: "UPDATE Runs SET State='Completed' WHERE Id='RUN';",
            Id: "run:RUN",
            Kind: "Completed",
            Reason: "Run.Completed",
            Clear: Clear::Seen,
        },
        Source {
            Setup: With(
                Agent,
                "INSERT INTO AgentExecutions(Id,AgentId,SessionId,State,OriginKind,Body) VALUES('e','g','s','ReconcileRequired','Tool','{}');",
            ),
            Id: "agentExecution:e",
            Kind: "Reconcile",
            Reason: "AgentExecution.ReconcileRequired",
            Clear: Clear::Write("UPDATE AgentExecutions SET State='Cancelled' WHERE Id='e'"),
        },
        Source {
            Setup: With(
                Agent,
                "INSERT INTO AgentExecutions(Id,AgentId,SessionId,State,OriginKind,Body) VALUES('e','g','s','Interrupted','Tool','{}');",
            ),
            Id: "agentExecution:e",
            Kind: "Interrupted",
            Reason: "AgentExecution.Interrupted",
            Clear: Clear::Write("UPDATE Sessions SET State='Closed' WHERE Id='s'"),
        },
        Source {
            Setup: With(
                Agent,
                "INSERT INTO AgentExecutions(Id,AgentId,SessionId,State,OriginKind,Body) VALUES('e','g','s','Failed','Tool','{}');",
            ),
            Id: "agentExecution:e",
            Kind: "Failed",
            Reason: "AgentExecution.Failed",
            Clear: Clear::Seen,
        },
        Source {
            Setup: With(
                Agent,
                "INSERT INTO AgentExecutions(Id,AgentId,SessionId,State,OriginKind,Body) VALUES('e','g','s','Completed','Tool','{}');",
            ),
            Id: "agentExecution:e",
            Kind: "Completed",
            Reason: "AgentExecution.Completed",
            Clear: Clear::Seen,
        },
        Source {
            Setup: With(
                Job,
                "UPDATE Jobs SET State='ReconcileRequired' WHERE Id='j';",
            ),
            Id: "job:j",
            Kind: "Reconcile",
            Reason: "Job.ReconcileRequired",
            Clear: Clear::Write("UPDATE Jobs SET State='Cancelled' WHERE Id='j'"),
        },
        Source {
            Setup: With(Job, "UPDATE Jobs SET State='Interrupted' WHERE Id='j';"),
            Id: "job:j",
            Kind: "Interrupted",
            Reason: "Job.Interrupted",
            Clear: Clear::Write("UPDATE Sessions SET State='Closed' WHERE Id='s'"),
        },
        Source {
            Setup: With(Job, "UPDATE Jobs SET State='Failed' WHERE Id='j';"),
            Id: "job:j",
            Kind: "Failed",
            Reason: "Job.Failed",
            Clear: Clear::Seen,
        },
        Source {
            Setup: With(Job, "UPDATE Jobs SET State='Completed' WHERE Id='j';"),
            Id: "job:j",
            Kind: "Completed",
            Reason: "Job.Completed",
            Clear: Clear::Seen,
        },
    ]
}

#[tokio::test]
async fn EverySourceKindAppearsEqualsARebuildAndClears() {
    for Source in Sources() {
        let Fixture = Fixture::New().await;
        let Run = Fixture.Run.clone();
        let Id = Source.Id.replace("RUN", &Run);
        Fixture.Sql(&Source.Setup.replace("RUN", &Run)).await;
        let Listed: Vec<_> = Fixture
            .Items("p")
            .await
            .into_iter()
            .filter(|(Listed, _, _)| *Listed == Id)
            .collect();
        assert_eq!(Listed, [Item(&Id, Source.Kind, Source.Reason)], "{Id}");
        // A restart rebuilds the projection from durable state; it changes nothing.
        let Before = Fixture.Items("p").await;
        let Sequence = Fixture.Store.AttentionSequence().await.unwrap();
        Fixture.Store.RebuildAttention().await.unwrap();
        assert_eq!(Fixture.Items("p").await, Before, "{Id}");
        assert_eq!(
            Fixture.Store.AttentionSequence().await.unwrap(),
            Sequence,
            "{Id}"
        );
        match Source.Clear {
            Clear::Write(Statement) => Fixture.Sql(&Statement.replace("RUN", &Run)).await,
            Clear::Seen => {
                let Seen = Fixture.Store.Session("s").await.unwrap().Cursor;
                Fixture
                    .Store
                    .MarkSessionSeen("p", "s", Seen.parse().unwrap())
                    .await
                    .unwrap();
                // Another principal still has it.
                assert!(
                    Fixture
                        .Items("q")
                        .await
                        .iter()
                        .any(|(Listed, _, _)| *Listed == Id)
                );
            }
        }
        assert!(
            !Fixture
                .Items("p")
                .await
                .iter()
                .any(|(Listed, _, _)| *Listed == Id),
            "{Id} clears"
        );
    }
}

#[tokio::test]
async fn FilingPreservesHistoryAndDeletionRemovesOnlyTheClosedSession() {
    let Fixture = Fixture::New().await;
    let Store = &Fixture.Store;
    Store
        .CreateSession("other", "w", &Snapshot(), &SessionTerms::Persistent())
        .await
        .unwrap();
    let Before = Store.Snapshot("s").await.unwrap();
    assert_eq!(
        Store.FileSession("s", true).await.unwrap().Archived,
        Some(true)
    );
    assert_eq!(Store.Snapshot("s").await.unwrap()["Runs"], Before["Runs"]);
    assert_eq!(
        Store.DeleteSession("s").await.unwrap_err().Code,
        "Session.InvalidTransition"
    );
    assert_eq!(
        Store.FileSession("s", false).await.unwrap().Archived,
        Some(false)
    );
    Fixture.Sql("UPDATE Runs SET State='Completed' WHERE SessionId='s'; UPDATE Sessions SET State='Closed' WHERE Id='s';").await;
    Store.DeleteSession("s").await.unwrap();
    assert_eq!(
        Store.Snapshot("s").await.unwrap_err().Code,
        "Session.NotFound"
    );
    assert!(!Store.SessionExists("s").await.unwrap());
    assert!(Store.SessionExists("other").await.unwrap());
    assert!(Store.AttentionItems("owner").await.unwrap().0.is_empty());
}
