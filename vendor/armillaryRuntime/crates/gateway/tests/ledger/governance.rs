use super::*;

#[tokio::test]
async fn retrievalLeaseExpiryAndArchiveRevocationFenceTheDriverBoundary() {
    use armillaryCore::{
        digest,
        memoryArchive::MemoryArchive,
        memoryChunks::{Chunking, SourceChunker},
        memoryIndex::{IndexRow, IndexSnapshot, IndexSpec},
    };
    use armillaryMemoryIndex::StructureChunker;
    let (dir, store, snapshot) = setup("priority", false).await;
    let archive:MemoryArchiveDefinition=serde_json::from_value(json!({"id":"archive","identity":{"authority":"host","spaceId":"space"},"revision":1,"scope":{"kind":"project","key":"p"},"workspaceIds":["w"],"maxSourceBytes":4096,"maxTotalBytes":16384,"maxVersions":100})).unwrap();
    store
        .publishConfig("memoryArchives", 0, json!(archive))
        .await
        .unwrap();
    let write:MemorySourceWrite=serde_json::from_value(json!({"operationId":"source","sourceId":"doc","expectedRevision":0,"actor":"user","provenance":{"kind":"document","recordId":"d"},"mediaType":"text/plain","content":"port 7315"})).unwrap();
    store.writeSource(&archive, "w", &write).await.unwrap();
    let build = store
        .requestMemoryGeneration(
            &archive,
            "w",
            "rebuild",
            &IndexSpec {
                chunking: Chunking::default(),
                embedding: None,
            },
            None,
        )
        .await
        .unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let generation = store
        .claimMemoryGeneration(now, 10000)
        .await
        .unwrap()
        .unwrap();
    let doc = store
        .nextGenerationSource(&generation, now)
        .await
        .unwrap()
        .unwrap();
    let rows: Vec<_> = StructureChunker
        .chunk(&doc, &Chunking::default())
        .unwrap()
        .chunks
        .into_iter()
        .map(|chunk| IndexRow {
            chunk: chunk.reference,
            text: chunk.text,
            kind: doc.version.provenance.kind.clone(),
            actor: doc.version.actor.clone(),
            vector: None,
        })
        .collect();
    store
        .prepareGenerationSource(&generation, now, &doc, &rows, &StructureChunker)
        .await
        .unwrap();
    store
        .acknowledgeGenerationBatch(&generation, now, &rows)
        .await
        .unwrap();
    let manifest: std::collections::BTreeMap<_, _> = rows
        .iter()
        .map(|row| (row.chunk.id.clone(), row.digest()))
        .collect();
    store
        .publishMemoryGeneration(
            &generation,
            now,
            &IndexSnapshot {
                target: build.target,
                version: 1,
                rows: rows.len() as u64,
                manifestDigest: digest(&armillaryCore::stableJson::toVec(&manifest).unwrap()),
            },
        )
        .await
        .unwrap();
    let request:MemoryRecallRequest=serde_json::from_value(json!({"operationId":"recall","query":"7315","plan":{"lexicalCandidates":20,"denseCandidates":0,"resultLimit":20,"rankConstant":60,"lexicalWeight":1,"denseWeight":0,"vectorFailure":"error","rerankFailure":"error","rerankCandidates":0,"expandParent":false,"neighborChunks":0,"maxEvidenceBytes":4096}})).unwrap();
    store
        .requestMemoryQuery(&archive, "w", &request, None)
        .await
        .unwrap();
    let lease = store.claimMemoryQuery(now, 10000).await.unwrap().unwrap();
    let mut call = spec(&snapshot, "query");
    call.intent.purpose = GatewayPurpose::Rerank;
    call.intent.owner = serde_json::from_value(
        json!({"kind":"spaceJob","authority":"host","spaceId":"space","jobId":lease.id}),
    )
    .unwrap();
    call.intent.executionFence = Some(GatewayExecutionFence {
        kind: "memoryQuery".into(),
        epoch: lease.epoch,
    });
    let attempt = prepare(&store, &call, None, None).await.unwrap();
    let pool = database(dir.path()).await;
    sqlx::query("UPDATE memoryQueries SET leaseUntil=0 WHERE id=?")
        .bind(&lease.id)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        store
            .dispatchGatewayAttempt(&attempt.attemptId, 1100)
            .await
            .unwrap_err()
            .code,
        "memory.queryStale"
    );
    store
        .cancelPreparedGatewayAttempt(&attempt.attemptId, "memory.queryStale", 1200)
        .await
        .unwrap();
    let fresh = store.claimMemoryQuery(now, 10000).await.unwrap().unwrap();
    call.intent.callId = "stale-query-worker".into();
    assert!(store.acceptGatewayCall(&call).await.is_err());
    call.intent.callId = "fresh-query-worker".into();
    call.intent.executionFence.as_mut().unwrap().epoch = fresh.epoch;
    let attempt = prepare(&store, &call, None, None).await.unwrap();
    store
        .dispatchGatewayAttempt(&attempt.attemptId, 1300)
        .await
        .unwrap();
    store
        .checkGatewayDispatch(&attempt.attemptId)
        .await
        .unwrap();
    let mut revoked = archive;
    revoked.revision = 2;
    revoked.workspaceIds = vec!["elsewhere".into()];
    store
        .publishConfig("memoryArchives", 1, json!(revoked))
        .await
        .unwrap();
    assert!(
        store
            .checkGatewayDispatch(&attempt.attemptId)
            .await
            .is_err()
    );
}

fn quota(id: &str, scope: Value) -> GatewayPublishRequest {
    publish(
        id,
        "quotas",
        json!({"id":id,"revision":1,"enabled":true,"scope":scope,"limits":[{"id":"output","metric":"output","unit":"token","limit":"100","periodSeconds":60,"periodAnchorUnixMs":0,"timeZone":"UTC"}]}),
    )
}
async fn scoped(
    store: &Store,
    call: &CallSpec,
    groups: &[&str],
    reserve: bool,
) -> armillaryCore::Result<GatewayAttempt> {
    prepareRoutedCall(
        store,
        call,
        RoutedAdmission {
            attemptId: &format!("attempt:{}", call.intent.callId),
            candidates: &admissions(),
            estimates: groups
                .iter()
                .map(|id| QuotaEstimate {
                    group: VersionRef {
                        id: (*id).into(),
                        revision: 1,
                    },
                    limitId: "output".into(),
                    quantity: "60".into(),
                })
                .collect(),
            execution: reserve.then_some(ExecutionReservation::ReserveRun {
                kind: SamplingKind::Main,
                tokens: 60,
            }),
            nowUnixMs: call.intent.createdAtUnixMs,
            effectiveRequestDigests: Default::default(),
        },
    )
    .await
}
fn owned(snapshot: &GatewayRouteSnapshot, id: &str, run: &str) -> CallSpec {
    let mut call = spec(snapshot, id);
    call.intent.owner =
        serde_json::from_value(json!({"kind":"run","sessionId":"s","runId":run})).unwrap();
    call
}

#[tokio::test]
async fn allScopesAreMandatoryAndParallelAdmissionRollsBackBothBudgets() {
    let (dir, store, snapshot) = setup("roundRobin", true).await;
    let run = run(&store).await;
    for (id, scope) in [
        ("host", json!({"kind":"host"})),
        ("workspace", json!({"kind":"workspace","workspaceId":"w"})),
        ("consumer", json!({"kind":"consumer","consumer":"main"})),
        (
            "unrelated",
            json!({"kind":"workspace","workspaceId":"another"}),
        ),
    ] {
        store
            .publishGatewayConfiguration(&quota(id, scope))
            .await
            .unwrap();
    }
    let call = owned(&snapshot, "missing", &run.id);
    assert_eq!(
        scoped(&store, &call, &["shared", "host", "consumer"], true)
            .await
            .unwrap_err()
            .code,
        "gateway.quotaRequired"
    );
    assert_eq!(
        store
            .journal("s", &run.id)
            .budgetState()
            .await
            .unwrap()
            .chargedTokens(),
        0
    );
    let outside = owned(&snapshot, "wrong-quota-owner", &run.id);
    assert_eq!(
        scoped(
            &store,
            &outside,
            &["shared", "host", "workspace", "consumer", "unrelated"],
            true
        )
        .await
        .unwrap_err()
        .code,
        "gateway.quotaScope"
    );
    let other = Store::open(dir.path()).await.unwrap();
    let firstCall = owned(&snapshot, "parallel-a", &run.id);
    let secondCall = owned(&snapshot, "parallel-b", &run.id);
    let groups = ["shared", "host", "workspace", "consumer"];
    let (aResult, bResult) = tokio::join!(
        scoped(&store, &firstCall, &groups, true),
        scoped(&other, &secondCall, &groups, true)
    );
    assert_ne!(aResult.is_ok(), bResult.is_ok());
    let (winner, loser, failed) = match (aResult, bResult) {
        (Ok(winner), Err(error)) => (winner, secondCall, error),
        (Err(error), Ok(winner)) => (winner, firstCall, error),
        _ => panic!(),
    };
    assert_eq!(failed.code, "gateway.quotaExceeded");
    assert_eq!(winner.reservations.len(), 4);
    assert_eq!(
        store
            .gatewayQuotaRequirements(&winner.decision)
            .await
            .unwrap()
            .len(),
        4
    );
    assert_eq!(
        store
            .gatewayCall(&winner.callId)
            .await
            .unwrap()
            .workspaceId
            .as_deref(),
        Some("w")
    );
    assert_eq!(
        store
            .journal("s", &run.id)
            .budgetState()
            .await
            .unwrap()
            .chargedTokens(),
        60
    );
    assert!(
        store
            .cancelPreparedGatewayAttempt(&winner.attemptId, "run.cancelled", 1100)
            .await
            .unwrap()
    );
    assert!(
        !other
            .cancelPreparedGatewayAttempt(&winner.attemptId, "run.cancelled", 1101)
            .await
            .unwrap()
    );
    assert_eq!(
        store
            .journal("s", &run.id)
            .budgetState()
            .await
            .unwrap()
            .chargedTokens(),
        0
    );
    let next = scoped(&other, &loser, &groups, true).await.unwrap();
    assert!(
        store
            .dispatchGatewayAttempt(&next.attemptId, 1200)
            .await
            .unwrap()
    );
    assert!(
        !store
            .cancelPreparedGatewayAttempt(&next.attemptId, "run.cancelled", 1300)
            .await
            .unwrap()
    );
    assert_eq!(
        store
            .journal("s", &run.id)
            .budgetState()
            .await
            .unwrap()
            .chargedTokens(),
        60
    );
}

#[tokio::test]
async fn addingScopeBeforeDispatchBlocksSendAndScopeCannotBeReassigned() {
    let (_dir, store, snapshot) = setup("priority", false).await;
    let attempt = prepare(&store, &spec(&snapshot, "prepared"), None, None)
        .await
        .unwrap();
    store
        .publishGatewayConfiguration(&quota("global", json!({"kind":"host"})))
        .await
        .unwrap();
    assert_eq!(
        store
            .dispatchGatewayAttempt(&attempt.attemptId, 1100)
            .await
            .unwrap_err()
            .code,
        "gateway.quotaRequired"
    );
    assert_eq!(
        store
            .gatewayAttempt(&attempt.attemptId)
            .await
            .unwrap()
            .state,
        GatewayAttemptState::Prepared
    );
    let mut changed = serde_json::to_value(quota(
        "global",
        json!({"kind":"consumer","consumer":"different"}),
    ))
    .unwrap();
    changed["operationId"] = json!("change-scope");
    changed["expectedRevision"] = json!(1);
    changed["configuration"]["value"]["revision"] = json!(2);
    assert!(
        store
            .publishGatewayConfiguration(&serde_json::from_value(changed).unwrap())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn newScopeCannotInventZeroForUnaccountedHistoryAndSurvivesBackup() {
    let (_dir, store, snapshot) = setup("priority", false).await;
    let attempt = prepare(&store, &spec(&snapshot, "old"), None, None)
        .await
        .unwrap();
    store
        .dispatchGatewayAttempt(&attempt.attemptId, 1050)
        .await
        .unwrap();
    let receipt = response(&attempt, json!({"result":"saved"}), Some("20"));
    store.acceptGatewayResponse(&receipt).await.unwrap();
    store
        .settleGatewayAttempt(&receipt.settlement)
        .await
        .unwrap();
    let uncertain = prepare(&store, &spec(&snapshot, "old-cancelled"), None, None)
        .await
        .unwrap();
    store
        .dispatchGatewayAttempt(&uncertain.attemptId, 1050)
        .await
        .unwrap();
    let mut cancelled = response(&uncertain, json!({}), None).settlement;
    cancelled.state = "cancelled".into();
    cancelled.dispatchEvidence = GatewayDispatchEvidence::MayHaveExecuted;
    cancelled.resultDigest = None;
    store.settleGatewayAttempt(&cancelled).await.unwrap();
    store
        .publishGatewayConfiguration(&quota("global", json!({"kind":"host"})))
        .await
        .unwrap();
    assert_eq!(
        scoped(&store, &spec(&snapshot, "new"), &["global"], false)
            .await
            .unwrap_err()
            .code,
        "gateway.quotaHistoryMissing"
    );
    let mut nextPeriod = spec(&snapshot, "new-period");
    nextPeriod.intent.createdAtUnixMs = 61000;
    assert_eq!(
        scoped(&store, &nextPeriod, &["global"], false)
            .await
            .unwrap_err()
            .code,
        "gateway.quotaHistoryMissing"
    );
    let backup = tempfile::tempdir().unwrap();
    let target = backup.path().join("backup");
    store.backup(&target).await.unwrap();
    let restored = tempfile::tempdir().unwrap();
    let target = restored.path().join("data");
    Store::restore(&backup.path().join("backup"), &target)
        .await
        .unwrap();
    let reopened = Store::open(&target).await.unwrap();
    assert_eq!(
        scoped(
            &reopened,
            &spec(&snapshot, "after-restore"),
            &["global"],
            false
        )
        .await
        .unwrap_err()
        .code,
        "gateway.quotaHistoryMissing"
    );
}

#[tokio::test]
async fn workspaceRebindingAndBudgetDeadlineAreRecheckedBeforeSend() {
    let (dir, store, snapshot) = setup("priority", false).await;
    let run = run(&store).await;
    let attempt = scoped(&store, &owned(&snapshot, "workspace", &run.id), &[], true)
        .await
        .unwrap();
    let pool = database(dir.path()).await;
    sqlx::query("UPDATE sessions SET workspaceId='different' WHERE id='s'")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        store
            .dispatchGatewayAttempt(&attempt.attemptId, 1100)
            .await
            .unwrap_err()
            .code,
        "gateway.workspaceChanged"
    );
    sqlx::query("UPDATE sessions SET workspaceId='w' WHERE id='s'")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE agentBudgetAccounts SET deadlineAt='2000-01-01T00:00:00Z' WHERE id=?")
        .bind(&attempt.executionBudget.as_ref().unwrap().accountId)
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        store
            .dispatchGatewayAttempt(&attempt.attemptId, 1100)
            .await
            .is_err()
    );
    assert!(
        store
            .cancelPreparedGatewayAttempt(&attempt.attemptId, "budget.deadline", 1200)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn agentEpochIsTakenFromTheJournalAndAStaleWorkerCannotSend() {
    use armillaryCore::AgentJournal;
    let (dir, store, snapshot) = setup("priority", false).await;
    let run = run(&store).await;
    let request:AgentStartRequest=serde_json::from_value(json!({"agent":"research","input":"work","origin":{"kind":"run","runId":run.id},"budget":{"maxTurns":4,"maxOutputTokens":100,"maxTokensPerTurn":60,"timeoutSeconds":300},"contextMode":"empty","mode":"background"})).unwrap();
    let agent = store
        .acceptAgent("s", "child-fenced", &request)
        .await
        .unwrap();
    store
        .claimAgentExecution("s", &agent.agentId, &agent.executionId)
        .await
        .unwrap();
    let journal = store
        .agentJournal("s", &agent.agentId, &agent.executionId, Default::default())
        .await
        .unwrap();
    let authority = journal.gatewayAuthority();
    let mut call = spec(&snapshot, "epoch");
    call.intent.owner = authority.owner;
    call.intent.executionFence = authority.fence;
    let reservation = journal.reserveModel(50).await.unwrap();
    let attempt = prepare(
        &store,
        &call,
        None,
        Some(ExecutionReservation::Account(GatewayExecutionBudgetRef {
            accountId: format!("agent:{}", agent.executionId),
            reservationId: reservation,
            reservedOutputTokens: 50,
        })),
    )
    .await
    .unwrap();
    let pool = database(dir.path()).await;
    sqlx::query("UPDATE agentExecutions SET epoch=epoch+1 WHERE id=?")
        .bind(&agent.executionId)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        store
            .dispatchGatewayAttempt(&attempt.attemptId, 1100)
            .await
            .unwrap_err()
            .code,
        "gateway.executionFence"
    );
    call.intent.callId = "stale-new-call".into();
    assert_eq!(
        store.acceptGatewayCall(&call).await.unwrap_err().code,
        "gateway.executionFence"
    );
    assert!(
        store
            .cancelPreparedGatewayAttempt(&attempt.attemptId, "gateway.executionFence", 1200)
            .await
            .unwrap()
    );
    assert_eq!(
        store
            .gatewayAttempt(&attempt.attemptId)
            .await
            .unwrap()
            .state,
        GatewayAttemptState::Cancelled
    );
}

#[tokio::test]
async fn realMemoryGenerationLeaseAndSpaceScopesAreCheckedWithoutASession() {
    use armillaryCore::{
        memoryArchive::MemoryArchive, memoryChunks::Chunking, memoryIndex::IndexSpec,
    };
    let (_dir, store, snapshot) = setup("priority", false).await;
    let archive:MemoryArchiveDefinition=serde_json::from_value(json!({"id":"archive","identity":{"authority":"host","spaceId":"space"},"revision":1,"scope":{"kind":"project","key":"p"},"workspaceIds":["w"],"maxSourceBytes":4096,"maxTotalBytes":16384,"maxVersions":100})).unwrap();
    let write:MemorySourceWrite=serde_json::from_value(json!({"operationId":"source","sourceId":"doc","expectedRevision":0,"actor":"user","provenance":{"kind":"document","recordId":"d"},"mediaType":"text/plain","content":"evidence"})).unwrap();
    store.writeSource(&archive, "w", &write).await.unwrap();
    store
        .requestMemoryGeneration(
            &archive,
            "w",
            "rebuild",
            &IndexSpec {
                chunking: Chunking::default(),
                embedding: None,
            },
            None,
        )
        .await
        .unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let lease = store
        .claimMemoryGeneration(now, 10000)
        .await
        .unwrap()
        .unwrap();
    store
        .publishGatewayConfiguration(&quota(
            "space",
            json!({"kind":"space","authority":"host","spaceId":"space"}),
        ))
        .await
        .unwrap();
    store
        .publishGatewayConfiguration(&quota(
            "workspace",
            json!({"kind":"workspace","workspaceId":"w"}),
        ))
        .await
        .unwrap();
    let mut call = spec(&snapshot, "memory-job");
    call.intent.purpose = GatewayPurpose::Embed;
    call.intent.owner = serde_json::from_value(
        json!({"kind":"spaceJob","authority":"host","spaceId":"space","jobId":lease.id}),
    )
    .unwrap();
    call.intent.executionFence = Some(GatewayExecutionFence {
        kind: "memoryGeneration".into(),
        epoch: lease.epoch,
    });
    let attempt = scoped(&store, &call, &["space", "workspace"], false)
        .await
        .unwrap();
    assert_eq!(
        store
            .gatewayCall(&call.intent.callId)
            .await
            .unwrap()
            .workspaceId
            .as_deref(),
        Some("w")
    );
    let reclaimed = store
        .claimMemoryGeneration(now + 10001, 10000)
        .await
        .unwrap()
        .unwrap();
    assert!(reclaimed.epoch > lease.epoch);
    assert!(
        store
            .dispatchGatewayAttempt(&attempt.attemptId, 1100)
            .await
            .is_err()
    );
    assert!(
        store
            .cancelPreparedGatewayAttempt(&attempt.attemptId, "memory.indexStale", 1200)
            .await
            .unwrap()
    );
    call.intent.callId = "fresh-memory-job".into();
    call.intent.executionFence.as_mut().unwrap().epoch = reclaimed.epoch;
    let fresh = scoped(&store, &call, &["space", "workspace"], false)
        .await
        .unwrap();
    assert!(
        store
            .dispatchGatewayAttempt(&fresh.attemptId, 1300)
            .await
            .unwrap()
    );
}
