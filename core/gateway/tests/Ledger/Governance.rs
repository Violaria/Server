use super::*;

#[tokio::test]
async fn RetrievalLeaseExpiryAndArchiveRevocationFenceTheDriverBoundary() {
    use ArmillaryMemoryIndex::StructureChunker;
    use ArmillaryServerPorts::{
        Digest,
        MemoryArchiveAccess::MemoryArchive,
        MemoryChunks::{Chunking, SourceChunker},
        MemoryIndexContracts::{IndexRow, IndexSnapshot, IndexSpec},
    };
    let (Dir, Store, Snapshot) = Setup("Priority", false).await;
    let Archive:MemoryArchiveDefinition=serde_json::from_value(json!({"Id":"archive","Identity":{"Authority":"Host","SpaceId":"Space"},"Revision":1,"Scope":{"Kind":"Project","Key":"p"},"WorkspaceIds":["w"],"MaxSourceBytes":4096,"MaxTotalBytes":16384,"MaxVersions":100})).unwrap();
    Store
        .PublishConfig("MemoryArchives", 0, json!(Archive))
        .await
        .unwrap();
    let Write:MemorySourceWrite=serde_json::from_value(json!({"OperationId":"source","SourceId":"doc","ExpectedRevision":0,"Actor":"User","Provenance":{"Kind":"Document","RecordId":"d"},"MediaType":"text/plain","Content":"port 7315"})).unwrap();
    Store.WriteSource(&Archive, "w", &Write).await.unwrap();
    let Build = Store
        .RequestMemoryGeneration(
            &Archive,
            "w",
            "rebuild",
            &IndexSpec {
                Chunking: Chunking::default(),
                Embedding: None,
            },
            None,
        )
        .await
        .unwrap();
    let Now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let Generation = Store
        .ClaimMemoryGeneration(Now, 10000)
        .await
        .unwrap()
        .unwrap();
    let Doc = Store
        .NextGenerationSource(&Generation, Now)
        .await
        .unwrap()
        .unwrap();
    let Rows: Vec<_> = StructureChunker
        .Chunk(&Doc, &Chunking::default())
        .unwrap()
        .Chunks
        .into_iter()
        .map(|Chunk| IndexRow {
            Chunk: Chunk.Reference,
            Text: Chunk.Text,
            Kind: Doc.Version.Provenance.Kind.clone(),
            Actor: Doc.Version.Actor.clone(),
            Vector: None,
            Terms: None,
        })
        .collect();
    Store
        .PrepareGenerationSource(&Generation, Now, &Doc, &Rows, &StructureChunker)
        .await
        .unwrap();
    Store
        .AcknowledgeGenerationBatch(&Generation, Now, &Rows)
        .await
        .unwrap();
    let Manifest: std::collections::BTreeMap<_, _> = Rows
        .iter()
        .map(|Row| (Row.Chunk.Id.clone(), Row.Digest()))
        .collect();
    Store
        .PublishMemoryGeneration(
            &Generation,
            Now,
            &IndexSnapshot {
                Target: Build.Target,
                Version: 1,
                Rows: Rows.len() as u64,
                ManifestDigest: Digest(
                    &ArmillaryServerPorts::StableJson::ToVec(&Manifest).unwrap(),
                ),
            },
        )
        .await
        .unwrap();
    let Request:MemoryRecallRequest=serde_json::from_value(json!({"OperationId":"recall","Query":"7315","Plan":{"LexicalCandidates":20,"DenseCandidates":0,"ResultLimit":20,"RankConstant":60,"LexicalWeight":1,"DenseWeight":0,"VectorFailure":"Error","RerankFailure":"Error","RerankCandidates":0,"ExpandParent":false,"NeighborChunks":0,"MaxEvidenceBytes":4096}})).unwrap();
    Store
        .RequestMemoryQuery(&Archive, "w", &Request, None)
        .await
        .unwrap();
    let Lease = Store.ClaimMemoryQuery(Now, 10000).await.unwrap().unwrap();
    let mut Call = Spec(&Snapshot, "query");
    Call.Intent.Purpose = GatewayPurpose::Rerank;
    Call.Intent.Owner = serde_json::from_value(
        json!({"Kind":"SpaceJob","Authority":"Host","SpaceId":"Space","JobId":Lease.Id}),
    )
    .unwrap();
    Call.Intent.ExecutionFence = Some(GatewayExecutionFence {
        Kind: "MemoryQuery".into(),
        Epoch: Lease.Epoch,
    });
    let Attempt = Prepare(&Store, &Call, None, None).await.unwrap();
    let Pool = Database(Dir.path()).await;
    sqlx::query("UPDATE MemoryQueries SET LeaseUntil=0 WHERE Id=?")
        .bind(&Lease.Id)
        .execute(&Pool)
        .await
        .unwrap();
    assert_eq!(
        Store
            .DispatchGatewayAttempt(&Attempt.AttemptId, 1100)
            .await
            .unwrap_err()
            .Code,
        "Memory.QueryStale"
    );
    Store
        .CancelPreparedGatewayAttempt(&Attempt.AttemptId, "Memory.QueryStale", 1200)
        .await
        .unwrap();
    let Fresh = Store.ClaimMemoryQuery(Now, 10000).await.unwrap().unwrap();
    Call.Intent.CallId = "stale-query-worker".into();
    assert!(Store.AcceptGatewayCall(&Call).await.is_err());
    Call.Intent.CallId = "fresh-query-worker".into();
    Call.Intent.ExecutionFence.as_mut().unwrap().Epoch = Fresh.Epoch;
    let Attempt = Prepare(&Store, &Call, None, None).await.unwrap();
    Store
        .DispatchGatewayAttempt(&Attempt.AttemptId, 1300)
        .await
        .unwrap();
    Store
        .CheckGatewayDispatch(&Attempt.AttemptId)
        .await
        .unwrap();
    let mut Revoked = Archive;
    Revoked.Revision = 2;
    Revoked.WorkspaceIds = vec!["elsewhere".into()];
    Store
        .PublishConfig("MemoryArchives", 1, json!(Revoked))
        .await
        .unwrap();
    assert!(
        Store
            .CheckGatewayDispatch(&Attempt.AttemptId)
            .await
            .is_err()
    );
}

fn Quota(Id: &str, Scope: Value) -> GatewayPublishRequest {
    Publish(
        Id,
        "Quotas",
        json!({"Id":Id,"Revision":1,"Enabled":true,"Scope":Scope,"Limits":[{"Id":"Output","Metric":"Output","Unit":"Token","Limit":"100","PeriodSeconds":60,"PeriodAnchorUnixMs":0,"TimeZone":"UTC"}]}),
    )
}
async fn Scoped(
    Store: &Store,
    Call: &CallSpec,
    Groups: &[&str],
    Reserve: bool,
) -> ArmillaryServerPorts::Result<GatewayAttempt> {
    let Execution = Reserve.then_some(ExecutionReservation::ReserveRun {
        Kind: SamplingKind::Main,
        Tokens: 60,
    });
    ScopedExecution(Store, Call, Groups, Execution).await
}
async fn ScopedExecution(
    Store: &Store,
    Call: &CallSpec,
    Groups: &[&str],
    Execution: Option<ExecutionReservation>,
) -> ArmillaryServerPorts::Result<GatewayAttempt> {
    PrepareRoutedCall(
        Store,
        Call,
        RoutedAdmission {
            Bound: None,
            AttemptId: &format!("attempt:{}", Call.Intent.CallId),
            Candidates: &Admissions(),
            Estimates: Groups
                .iter()
                .map(|Id| QuotaEstimate {
                    Group: VersionRef {
                        Id: (*Id).into(),
                        Revision: 1,
                    },
                    LimitId: "Output".into(),
                    Quantity: "60".into(),
                })
                .collect(),
            Execution,
            NowUnixMs: Call.Intent.CreatedAtUnixMs,
            EffectiveRequestDigests: Default::default(),
        },
    )
    .await
}
fn Owned(Snapshot: &GatewayRouteSnapshot, Id: &str, Run: &str) -> CallSpec {
    let mut Call = Spec(Snapshot, Id);
    Call.Intent.Owner =
        serde_json::from_value(json!({"Kind":"Run","SessionId":"s","RunId":Run})).unwrap();
    Call
}

#[tokio::test]
async fn AllScopesAreMandatoryAndParallelAdmissionRollsBackBothBudgets() {
    let (Dir, Store, Snapshot) = Setup("RoundRobin", true).await;
    let Run = Run(&Store).await;
    for (Id, Scope) in [
        ("Host", json!({"Kind":"Host"})),
        ("Workspace", json!({"Kind":"Workspace","WorkspaceId":"w"})),
        ("Consumer", json!({"Kind":"Consumer","Consumer":"main"})),
        (
            "unrelated",
            json!({"Kind":"Workspace","WorkspaceId":"another"}),
        ),
    ] {
        Store
            .PublishGatewayConfiguration(&Quota(Id, Scope))
            .await
            .unwrap();
    }
    let Call = Owned(&Snapshot, "missing", &Run.Id);
    assert_eq!(
        Scoped(&Store, &Call, &["shared", "Host", "Consumer"], true)
            .await
            .unwrap_err()
            .Code,
        "Gateway.QuotaRequired"
    );
    assert_eq!(
        Store
            .Journal("s", &Run.Id)
            .BudgetState()
            .await
            .unwrap()
            .ChargedTokens(),
        0
    );
    let Outside = Owned(&Snapshot, "wrong-quota-owner", &Run.Id);
    assert_eq!(
        Scoped(
            &Store,
            &Outside,
            &["shared", "Host", "Workspace", "Consumer", "unrelated"],
            true
        )
        .await
        .unwrap_err()
        .Code,
        "Gateway.QuotaScope"
    );
    let Other = Store::Open(Dir.path()).await.unwrap();
    let FirstCall = Owned(&Snapshot, "parallel-a", &Run.Id);
    let SecondCall = Owned(&Snapshot, "parallel-b", &Run.Id);
    let Groups = ["shared", "Host", "Workspace", "Consumer"];
    let (AResult, BResult) = tokio::join!(
        Scoped(&Store, &FirstCall, &Groups, true),
        Scoped(&Other, &SecondCall, &Groups, true)
    );
    assert_ne!(AResult.is_ok(), BResult.is_ok());
    let (Winner, Loser, Failed) = match (AResult, BResult) {
        (Ok(Winner), Err(Error)) => (Winner, SecondCall, Error),
        (Err(Error), Ok(Winner)) => (Winner, FirstCall, Error),
        _ => panic!(),
    };
    assert_eq!(Failed.Code, "Gateway.QuotaExceeded");
    assert_eq!(Winner.Reservations.len(), 4);
    assert_eq!(
        Store
            .GatewayQuotaRequirements(&Winner.Decision)
            .await
            .unwrap()
            .len(),
        4
    );
    assert_eq!(
        Store
            .GatewayCall(&Winner.CallId)
            .await
            .unwrap()
            .WorkspaceId
            .as_deref(),
        Some("w")
    );
    assert_eq!(
        Store
            .Journal("s", &Run.Id)
            .BudgetState()
            .await
            .unwrap()
            .ChargedTokens(),
        60
    );
    assert!(
        Store
            .CancelPreparedGatewayAttempt(&Winner.AttemptId, "Run.Cancelled", 1100)
            .await
            .unwrap()
    );
    assert!(
        !Other
            .CancelPreparedGatewayAttempt(&Winner.AttemptId, "Run.Cancelled", 1101)
            .await
            .unwrap()
    );
    assert_eq!(
        Store
            .Journal("s", &Run.Id)
            .BudgetState()
            .await
            .unwrap()
            .ChargedTokens(),
        0
    );
    let Next = Scoped(&Other, &Loser, &Groups, true).await.unwrap();
    assert!(
        Store
            .DispatchGatewayAttempt(&Next.AttemptId, 1200)
            .await
            .unwrap()
    );
    assert!(
        !Store
            .CancelPreparedGatewayAttempt(&Next.AttemptId, "Run.Cancelled", 1300)
            .await
            .unwrap()
    );
    assert_eq!(
        Store
            .Journal("s", &Run.Id)
            .BudgetState()
            .await
            .unwrap()
            .ChargedTokens(),
        60
    );
}

#[tokio::test]
async fn AddingScopeBeforeDispatchBlocksSendAndScopeCannotBeReassigned() {
    let (_Dir, Store, Snapshot) = Setup("Priority", false).await;
    let Attempt = Prepare(&Store, &Spec(&Snapshot, "Prepared"), None, None)
        .await
        .unwrap();
    Store
        .PublishGatewayConfiguration(&Quota("Global", json!({"Kind":"Host"})))
        .await
        .unwrap();
    assert_eq!(
        Store
            .DispatchGatewayAttempt(&Attempt.AttemptId, 1100)
            .await
            .unwrap_err()
            .Code,
        "Gateway.QuotaRequired"
    );
    assert_eq!(
        Store
            .GatewayAttempt(&Attempt.AttemptId)
            .await
            .unwrap()
            .State,
        GatewayAttemptState::Prepared
    );
    let mut Changed = serde_json::to_value(Quota(
        "Global",
        json!({"Kind":"Consumer","Consumer":"different"}),
    ))
    .unwrap();
    Changed["OperationId"] = json!("change-scope");
    Changed["ExpectedRevision"] = json!(1);
    Changed["Configuration"]["Value"]["Revision"] = json!(2);
    assert!(
        Store
            .PublishGatewayConfiguration(&serde_json::from_value(Changed).unwrap())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn NewScopeCannotInventZeroForUnaccountedHistoryAndSurvivesBackup() {
    let (_Dir, Store, Snapshot) = Setup("Priority", false).await;
    let Attempt = Prepare(&Store, &Spec(&Snapshot, "old"), None, None)
        .await
        .unwrap();
    Store
        .DispatchGatewayAttempt(&Attempt.AttemptId, 1050)
        .await
        .unwrap();
    let Receipt = Response(&Attempt, json!({"Result":"saved"}), Some("20"));
    Store.AcceptGatewayResponse(&Receipt).await.unwrap();
    Store
        .SettleGatewayAttempt(&Receipt.Settlement)
        .await
        .unwrap();
    let Uncertain = Prepare(&Store, &Spec(&Snapshot, "old-cancelled"), None, None)
        .await
        .unwrap();
    Store
        .DispatchGatewayAttempt(&Uncertain.AttemptId, 1050)
        .await
        .unwrap();
    let mut Cancelled = Response(&Uncertain, json!({}), None).Settlement;
    Cancelled.State = "Cancelled".into();
    Cancelled.DispatchEvidence = GatewayDispatchEvidence::MayHaveExecuted;
    Cancelled.ResultDigest = None;
    Store.SettleGatewayAttempt(&Cancelled).await.unwrap();
    Store
        .PublishGatewayConfiguration(&Quota("Global", json!({"Kind":"Host"})))
        .await
        .unwrap();
    assert_eq!(
        Scoped(&Store, &Spec(&Snapshot, "new"), &["Global"], false)
            .await
            .unwrap_err()
            .Code,
        "Gateway.QuotaHistoryMissing"
    );
    let mut NextPeriod = Spec(&Snapshot, "new-period");
    NextPeriod.Intent.CreatedAtUnixMs = 61000;
    assert_eq!(
        Scoped(&Store, &NextPeriod, &["Global"], false)
            .await
            .unwrap_err()
            .Code,
        "Gateway.QuotaHistoryMissing"
    );
    let Backup = tempfile::tempdir().unwrap();
    let Target = Backup.path().join("backup");
    Store.Backup(&Target).await.unwrap();
    let Restored = tempfile::tempdir().unwrap();
    let Target = Restored.path().join("data");
    Store::Restore(&Backup.path().join("backup"), &Target)
        .await
        .unwrap();
    let Reopened = Store::Open(&Target).await.unwrap();
    assert_eq!(
        Scoped(
            &Reopened,
            &Spec(&Snapshot, "after-restore"),
            &["Global"],
            false
        )
        .await
        .unwrap_err()
        .Code,
        "Gateway.QuotaHistoryMissing"
    );
}

#[tokio::test]
async fn WorkspaceRebindingAndBudgetDeadlineAreRecheckedBeforeSend() {
    let (Dir, Store, Snapshot) = Setup("Priority", false).await;
    let Run = Run(&Store).await;
    let Attempt = Scoped(&Store, &Owned(&Snapshot, "Workspace", &Run.Id), &[], true)
        .await
        .unwrap();
    let Pool = Database(Dir.path()).await;
    sqlx::query("UPDATE Sessions SET WorkspaceId='different' WHERE Id='s'")
        .execute(&Pool)
        .await
        .unwrap();
    assert_eq!(
        Store
            .DispatchGatewayAttempt(&Attempt.AttemptId, 1100)
            .await
            .unwrap_err()
            .Code,
        "Gateway.WorkspaceChanged"
    );
    sqlx::query("UPDATE Sessions SET WorkspaceId='w' WHERE Id='s'")
        .execute(&Pool)
        .await
        .unwrap();
    sqlx::query("UPDATE AgentBudgetAccounts SET DeadlineAt='2000-01-01T00:00:00Z' WHERE Id=?")
        .bind(&Attempt.ExecutionBudget.as_ref().unwrap().AccountId)
        .execute(&Pool)
        .await
        .unwrap();
    assert!(
        Store
            .DispatchGatewayAttempt(&Attempt.AttemptId, 1100)
            .await
            .is_err()
    );
    assert!(
        Store
            .CancelPreparedGatewayAttempt(&Attempt.AttemptId, "Budget.Deadline", 1200)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn AgentEpochIsTakenFromTheJournalAndAStaleWorkerCannotSend() {
    use ArmillaryServerPorts::AgentJournal;
    let (Dir, Store, Snapshot) = Setup("Priority", false).await;
    let Run = Run(&Store).await;
    let Request:AgentStartRequest=serde_json::from_value(json!({"Agent":"research","Input":"work","Origin":{"Kind":"Run","RunId":Run.Id},"Budget":{"MaxTurns":4,"MaxOutputTokens":100,"MaxTokensPerTurn":60,"TimeoutSeconds":300},"ContextMode":"Empty","Mode":"Background"})).unwrap();
    let Agent = Store
        .AcceptAgent("s", "child-fenced", &Request)
        .await
        .unwrap();
    Store
        .ClaimAgentExecution("s", &Agent.AgentId, &Agent.ExecutionId)
        .await
        .unwrap();
    let Journal = Store
        .AgentJournal("s", &Agent.AgentId, &Agent.ExecutionId, Default::default())
        .await
        .unwrap();
    let Authority = Journal.GatewayAuthority();
    let mut Call = Spec(&Snapshot, "epoch");
    Call.Intent.Owner = Authority.Owner;
    Call.Intent.ExecutionFence = Authority.Fence;
    let Reservation = Journal.ReserveModel(50).await.unwrap();
    let Attempt = Prepare(
        &Store,
        &Call,
        None,
        Some(ExecutionReservation::Account(GatewayExecutionBudgetRef {
            AccountId: format!("agent:{}", Agent.ExecutionId),
            ReservationId: Reservation,
            ReservedOutputTokens: 50,
        })),
    )
    .await
    .unwrap();
    let Pool = Database(Dir.path()).await;
    sqlx::query("UPDATE AgentExecutions SET Epoch=Epoch+1 WHERE Id=?")
        .bind(&Agent.ExecutionId)
        .execute(&Pool)
        .await
        .unwrap();
    assert_eq!(
        Store
            .DispatchGatewayAttempt(&Attempt.AttemptId, 1100)
            .await
            .unwrap_err()
            .Code,
        "Gateway.ExecutionFence"
    );
    Call.Intent.CallId = "stale-new-call".into();
    assert_eq!(
        Store.AcceptGatewayCall(&Call).await.unwrap_err().Code,
        "Gateway.ExecutionFence"
    );
    assert!(
        Store
            .CancelPreparedGatewayAttempt(&Attempt.AttemptId, "Gateway.ExecutionFence", 1200)
            .await
            .unwrap()
    );
    assert_eq!(
        Store
            .GatewayAttempt(&Attempt.AttemptId)
            .await
            .unwrap()
            .State,
        GatewayAttemptState::Cancelled
    );
}

#[tokio::test]
async fn RealMemoryGenerationLeaseAndSpaceScopesAreCheckedWithoutASession() {
    use ArmillaryServerPorts::{
        MemoryArchiveAccess::MemoryArchive, MemoryChunks::Chunking, MemoryIndexContracts::IndexSpec,
    };
    let (_Dir, Store, Snapshot) = Setup("Priority", false).await;
    let Archive:MemoryArchiveDefinition=serde_json::from_value(json!({"Id":"archive","Identity":{"Authority":"Host","SpaceId":"Space"},"Revision":1,"Scope":{"Kind":"Project","Key":"p"},"WorkspaceIds":["w"],"MaxSourceBytes":4096,"MaxTotalBytes":16384,"MaxVersions":100})).unwrap();
    let Write:MemorySourceWrite=serde_json::from_value(json!({"OperationId":"source","SourceId":"doc","ExpectedRevision":0,"Actor":"User","Provenance":{"Kind":"Document","RecordId":"d"},"MediaType":"text/plain","Content":"evidence"})).unwrap();
    Store.WriteSource(&Archive, "w", &Write).await.unwrap();
    Store
        .RequestMemoryGeneration(
            &Archive,
            "w",
            "rebuild",
            &IndexSpec {
                Chunking: Chunking::default(),
                Embedding: None,
            },
            None,
        )
        .await
        .unwrap();
    let Now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let Lease = Store
        .ClaimMemoryGeneration(Now, 10000)
        .await
        .unwrap()
        .unwrap();
    Store
        .PublishGatewayConfiguration(&Quota(
            "Space",
            json!({"Kind":"Space","Authority":"Host","SpaceId":"Space"}),
        ))
        .await
        .unwrap();
    Store
        .PublishGatewayConfiguration(&Quota(
            "Workspace",
            json!({"Kind":"Workspace","WorkspaceId":"w"}),
        ))
        .await
        .unwrap();
    let mut Call = Spec(&Snapshot, "memory-job");
    Call.Intent.Purpose = GatewayPurpose::Embed;
    Call.Intent.Owner = serde_json::from_value(
        json!({"Kind":"SpaceJob","Authority":"Host","SpaceId":"Space","JobId":Lease.Id}),
    )
    .unwrap();
    Call.Intent.ExecutionFence = Some(GatewayExecutionFence {
        Kind: "MemoryGeneration".into(),
        Epoch: Lease.Epoch,
    });
    let Attempt = Scoped(&Store, &Call, &["Space", "Workspace"], false)
        .await
        .unwrap();
    assert_eq!(
        Store
            .GatewayCall(&Call.Intent.CallId)
            .await
            .unwrap()
            .WorkspaceId
            .as_deref(),
        Some("w")
    );
    let Reclaimed = Store
        .ClaimMemoryGeneration(Now + 10001, 10000)
        .await
        .unwrap()
        .unwrap();
    assert!(Reclaimed.Epoch > Lease.Epoch);
    assert!(
        Store
            .DispatchGatewayAttempt(&Attempt.AttemptId, 1100)
            .await
            .is_err()
    );
    assert!(
        Store
            .CancelPreparedGatewayAttempt(&Attempt.AttemptId, "Memory.IndexStale", 1200)
            .await
            .unwrap()
    );
    Call.Intent.CallId = "fresh-memory-job".into();
    Call.Intent.ExecutionFence.as_mut().unwrap().Epoch = Reclaimed.Epoch;
    let Fresh = Scoped(&Store, &Call, &["Space", "Workspace"], false)
        .await
        .unwrap();
    assert!(
        Store
            .DispatchGatewayAttempt(&Fresh.AttemptId, 1300)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn OnePrincipalQuotaFollowsCallsAcrossSessionsAndRestart() {
    let (Dir, Store, Snapshot) = Setup("Priority", false).await;
    let First = SessionRun(&Store, "First", Some("Operator")).await;
    let Second = SessionRun(&Store, "Second", Some("Operator")).await;
    Store
        .PublishGatewayConfiguration(&Quota(
            "owner",
            json!({"Kind":"Principal","PrincipalId":"Operator"}),
        ))
        .await
        .unwrap();
    let SessionCall = |Session: &str, Run: &str, Id: &str| {
        let mut Call = Spec(&Snapshot, Id);
        Call.Intent.Owner =
            serde_json::from_value(json!({"Kind":"Run","SessionId":Session,"RunId":Run})).unwrap();
        Call
    };
    let Call = SessionCall("First", &First.Id, "first-call");
    let Attempt = Scoped(&Store, &Call, &["owner"], true).await.unwrap();
    assert_eq!(Attempt.Reservations.len(), 1);
    let Other = Store::Open(Dir.path()).await.unwrap();
    use ArmillaryServerPorts::AgentJournal;
    let Node = WorkflowNode(&Other, Dir.path(), "Second", &Second).await;
    let Journal = Other.WorkflowJournal(Node, None, json!({})).await.unwrap();
    let Reservation = Journal.ReserveModel(50).await.unwrap();
    let mut Request = Spec(&Snapshot, "second-call");
    Request.Intent.Owner = serde_json::from_value(
        json!({"Kind":"Workflow","SessionId":"Second","JobId":"Job","StepId":"nested/brain"}),
    )
    .unwrap();
    Request.Intent.ExecutionFence = Journal.GatewayAuthority().Fence;
    let Execution = || {
        Some(ExecutionReservation::Workflow(GatewayWorkflowBudgetRef {
            SessionId: "Second".into(),
            JobId: "Job".into(),
            StepId: "nested/brain".into(),
            ReservationId: Reservation.clone(),
            ReservedOutputTokens: 50,
        }))
    };
    assert_eq!(
        ScopedExecution(&Other, &Request, &[], Execution())
            .await
            .unwrap_err()
            .Code,
        "Gateway.QuotaRequired"
    );
    assert_eq!(
        ScopedExecution(&Other, &Request, &["owner"], Execution())
            .await
            .unwrap_err()
            .Code,
        "Gateway.QuotaExceeded"
    );
    let Pool = Database(Dir.path()).await;
    let Calls: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM GatewayAttempts a JOIN GatewayCalls c ON c.Id=a.CallId WHERE c.AccountingPrincipal='Operator'",
    )
    .fetch_one(&Pool)
    .await
    .unwrap();
    assert_eq!(Calls, 1);
    assert_eq!(
        Other
            .Journal("Second", &Second.Id)
            .BudgetState()
            .await
            .unwrap()
            .ChargedTokens(),
        50
    );
}

#[tokio::test]
async fn RateFollowsTheStoredPrincipalAcrossSessionsAndAccessEdits() {
    let (_Dir, Store, Snapshot) = Setup("Priority", false).await;
    let mut Account: PrincipalCreate = serde_json::from_value(json!({
        "Id":"Operator","Name":"Operator","Access":{"Scopes":[],
        "Grants":{"Models":{"Kind":"All"},"Recipes":{"Kind":"All"},"Workspaces":{"Kind":"All"}},
        "Rate":{"Concurrent":4}}
    }))
    .unwrap();
    Store.CreatePrincipal(&Account, None).await.unwrap();
    for Session in ["First", "Second"] {
        let Run = SessionRun(&Store, Session, Some("Operator")).await;
        let mut Call = Spec(&Snapshot, Session);
        Call.Intent.Owner =
            serde_json::from_value(json!({"Kind":"Run","SessionId":Session,"RunId":Run.Id}))
                .unwrap();
        Store.AcceptGatewayCall(&Call).await.unwrap();
        assert_eq!(
            Store.GatewayPrincipalRate(Session).await.unwrap(),
            Some(("Operator".into(), Account.Access.Rate.clone().unwrap()))
        );
    }
    Account.Access.Rate = None;
    Store
        .SetPrincipalAccess("Operator", &Account.Access)
        .await
        .unwrap();
    assert_eq!(Store.GatewayPrincipalRate("First").await.unwrap(), None);
}
