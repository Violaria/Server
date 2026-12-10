use ArmillaryCore::MemoryArchiveAccess::MemoryArchive;
use ArmillaryProtocol::*;
use ArmillaryStore::Store;
use serde_json::json;

const ORIGINAL: &str = "原始观测：relay port 49157. Saturnus memoriam servat.";

#[tokio::test]
async fn authorizedDurableCopyRetainsWebProvenanceWithExactSourceText() {
    let pair = Pair::new("durable", "retain").await;
    let mut source = original("page", 1, ORIGINAL);
    source.provenance.web = Some(
        serde_json::from_value(json!({
            "evidenceArtifactId":"page-evidence", "originalUrl":"https://example.org/old",
            "finalUrl":"https://example.org/source", "retrievedAt":123456789,
            "mediaType":"text/html", "parser":"htmlText", "rawSha256":"a".repeat(64),
            "textSha256":"b".repeat(64), "truncated":true, "contentEncoding":"gzip"
        }))
        .unwrap(),
    );
    pair.left
        .writeSource(&pair.leftArchive, "w", &source)
        .await
        .unwrap();
    let packet = pair.packet("page-export").await;
    let receipt = pair.send(&packet).await;
    let copied = receipt.items[0].source.as_ref().unwrap();
    let doc = pair
        .right
        .readSource(&pair.rightArchive, "w", copied)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(doc.content, ORIGINAL);
    assert_eq!(doc.version.provenance.web, source.provenance.web);
    assert_eq!(
        doc.version.provenance.origin,
        Some(pair.leftArchive.identity.clone())
    );
}
struct Pair {
    leftDir: tempfile::TempDir,
    rightDir: tempfile::TempDir,
    left: Store,
    right: Store,
    leftArchive: MemoryArchiveDefinition,
    rightArchive: MemoryArchiveDefinition,
    receive: MemoryFederationGrantView,
    export: MemoryFederationGrantView,
    now: u64,
}
fn archive(authority: &str) -> MemoryArchiveDefinition {
    serde_json::from_value(json!({"id":"archive","revision":1,"identity":{"authority":authority,"spaceId":"personal"},"scope":{"kind":"personal","key":"owner"},"workspaceIds":["w"],"maxSourceBytes":4096,"maxTotalBytes":65536,"maxVersions":100})).unwrap()
}
fn original(operation: &str, revision: u64, content: &str) -> MemorySourceWrite {
    serde_json::from_value(json!({"operationId":operation,"sourceId":"original","expectedRevision":revision,"actor":"user","provenance":{"kind":"document","recordId":"record"},"mediaType":"text/plain","content":content})).unwrap()
}
impl Pair {
    async fn new(mode: &str, disconnect: &str) -> Self {
        let leftDir = tempfile::tempdir().unwrap();
        let rightDir = tempfile::tempdir().unwrap();
        let left = Store::open(leftDir.path()).await.unwrap();
        let right = Store::open(rightDir.path()).await.unwrap();
        let leftArchive = archive("left");
        let rightArchive = archive("right");
        left.publishConfig("memoryArchives", 0, json!(leftArchive))
            .await
            .unwrap();
        right
            .publishConfig("memoryArchives", 0, json!(rightArchive))
            .await
            .unwrap();
        left.writeSource(&leftArchive, "w", &original("initial", 0, ORIGINAL))
            .await
            .unwrap();
        let leftIdentity = left.memoryFederationIdentity("left").await.unwrap();
        let rightIdentity = right.memoryFederationIdentity("right").await.unwrap();
        let now: chrono::DateTime<chrono::Utc> = std::time::SystemTime::now().into();
        let now = now.timestamp_millis() as u64;
        let mut definition:MemoryFederationGrantRequest=serde_json::from_value(json!({"operationId":"receive","kind":"receive","peer":leftIdentity,"sourceSpace":leftArchive.identity,"destinationSpace":rightArchive.identity,"mode":mode,"sourceIds":["original"],"maxBytes":4096,"expiresAtUnixMs":now+3600000,"leaseSeconds":60,"disconnect":disconnect})).unwrap();
        if mode == "transient" {
            let mut snapshot: SessionSnapshot =
                serde_json::from_str(include_str!("../../../fixtures/agents/session.json"))
                    .unwrap();
            snapshot.recipe.sourceMemory = Some(serde_json::from_value(json!({"bindings":{},"contributions":{"maxBytes":4096,"maxSources":4,"onUnavailable":disconnect},"context":{"maxBytes":8192,"historyMode":"full","keepRecentRounds":1,"preserveInitialUser":true,"pinnedMessageIds":[]}})).unwrap());
            snapshot.memoryArchives = Some(Default::default());
            snapshot.recipe.prompts.insert(
                "sourceMemory".into(),
                serde_json::from_value(json!({"mode":"none"})).unwrap(),
            );
            right
                .createSession(
                    "session",
                    "w",
                    &snapshot,
                    &ArmillaryStore::SessionTerms::persistent(),
                )
                .await
                .unwrap();
            definition.sessionId = Some("session".into());
            definition.submissionKey = Some("submission".into());
        }
        let receive = right
            .createMemoryGrant(&rightArchive, "w", &definition, now)
            .await
            .unwrap();
        definition.kind = "export".into();
        definition.operationId = "export".into();
        definition.peer = rightIdentity;
        definition.destinationGrantId = Some(receive.id.clone());
        let export = left
            .createMemoryGrant(&leftArchive, "w", &definition, now)
            .await
            .unwrap();
        Self {
            leftDir,
            rightDir,
            left,
            right,
            leftArchive,
            rightArchive,
            receive,
            export,
            now,
        }
    }
    async fn packet(&self, operation: &str) -> MemorySignedTransfer {
        self.left
            .exportMemoryPacket(
                &self.leftArchive,
                "w",
                &self.export.id,
                operation,
                self.now + 1,
            )
            .await
            .unwrap()
    }
    async fn send(&self, packet: &MemorySignedTransfer) -> MemoryTransferReceipt {
        self.right
            .receiveMemoryPacket(&self.rightArchive, "w", packet, self.now + 2)
            .await
            .unwrap()
    }
    async fn expireLocalLease(&self) {
        let pool = sqlx::SqlitePool::connect(&format!(
            "sqlite:{}",
            self.rightDir.path().join("armillarium.sqlite3").display()
        ))
        .await
        .unwrap();
        sqlx::query("UPDATE MemoryFederationGrants SET Body=json_set(Body,'$.latestReceipt.expiresAtUnixMs',1) WHERE Id=?").bind(&self.receive.id).execute(&pool).await.unwrap();
        pool.close().await;
    }
}

#[tokio::test]
async fn durableCopyHasForeignProvenanceAtomicReceiptsAndMonotonicWithdrawal() {
    let pair = Pair::new("durable", "retain").await;
    let packet = pair.packet("one").await;
    assert_eq!(pair.packet("one").await, packet);
    let first = pair.send(&packet).await;
    assert_eq!(pair.send(&packet).await, first);
    let copied = first.items[0].source.as_ref().unwrap();
    let doc = pair
        .right
        .readSource(&pair.rightArchive, "w", copied)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(doc.content, ORIGINAL);
    assert_eq!(doc.version.actor, MemorySourceActor::External);
    assert_eq!(
        doc.version.provenance.origin.as_ref(),
        Some(&first.items[0].origin.space)
    );
    assert!(
        doc.version.provenance.sessionId.is_none() && doc.version.provenance.execution.is_none()
    );
    pair.left
        .writeSource(
            &pair.leftArchive,
            "w",
            &original("correction", 1, "Corrected observation 66219"),
        )
        .await
        .unwrap();
    assert_eq!(
        pair.left
            .exportMemoryPacket(&pair.leftArchive, "w", &pair.export.id, "one", pair.now + 2)
            .await
            .unwrap_err()
            .code,
        "memory.exportChanged"
    );
    let second = pair.send(&pair.packet("two").await).await;
    assert_eq!(
        second.items[0].source.as_ref().unwrap().sourceId,
        copied.sourceId
    );
    assert_eq!(second.items[0].source.as_ref().unwrap().revision, 2);
    pair.left
        .deleteSource(
            &pair.leftArchive,
            "w",
            &MemorySourceDelete {
                operationId: "delete-origin".into(),
                sourceId: "original".into(),
                expectedRevision: 2,
            },
        )
        .await
        .unwrap();
    let deletion = pair.packet("three").await;
    let deleted = pair.send(&deletion).await;
    assert_eq!(deleted.items[0].state, "deleted");
    assert!(
        pair.right
            .readSource(&pair.rightArchive, "w", copied)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        pair.right
            .receiveMemoryPacket(&pair.rightArchive, "w", &packet, pair.now + 3)
            .await
            .unwrap_err()
            .code,
        "memory.packetStale"
    );
    assert_eq!(pair.send(&deletion).await, deleted);
    pair.left
        .writeSource(
            &pair.leftArchive,
            "w",
            &original(
                "new-after-delete",
                3,
                "A new epoch must not resurrect this receiving grant",
            ),
        )
        .await
        .unwrap();
    let later = pair.send(&pair.packet("four").await).await;
    assert_eq!(later.items[0].state, "deleted");
    assert!(
        pair.right
            .readSource(
                &pair.rightArchive,
                "w",
                later.items[0].source.as_ref().unwrap()
            )
            .await
            .unwrap()
            .is_none()
    );
}
#[tokio::test]
async fn localDeleteAndSourceAclRevocationCannotBeBypassedBySignedRefresh() {
    let pair = Pair::new("durable", "retain").await;
    let first = pair.send(&pair.packet("one").await).await;
    let copied = first.items[0].source.as_ref().unwrap();
    pair.right
        .deleteSource(
            &pair.rightArchive,
            "w",
            &MemorySourceDelete {
                operationId: "local-delete".into(),
                sourceId: copied.sourceId.clone(),
                expectedRevision: copied.revision,
            },
        )
        .await
        .unwrap();
    pair.left
        .writeSource(
            &pair.leftArchive,
            "w",
            &original("later", 1, "still deleted locally"),
        )
        .await
        .unwrap();
    assert_eq!(
        pair.send(&pair.packet("two").await).await.items[0].state,
        "deleted"
    );
    let mut revoked = pair.leftArchive.clone();
    revoked.revision = 2;
    revoked.workspaceIds = vec!["other".into()];
    pair.left
        .publishConfig("memoryArchives", 1, json!(revoked))
        .await
        .unwrap();
    let withdrawal = pair.packet("withdraw-after-acl").await;
    assert_eq!(withdrawal.payload.state, "revoked");
    assert!(withdrawal.payload.records.is_empty());
    assert_eq!(pair.send(&withdrawal).await.state, "revoked");
}
#[tokio::test]
async fn disconnectPoliciesAreExplicitAndRenewalDoesNotDuplicateOriginalVersions() {
    for policy in ["error", "omit", "retain"] {
        let pair = Pair::new("durable", policy).await;
        let first = pair.send(&pair.packet("one").await).await;
        let source = first.items[0].source.as_ref().unwrap();
        pair.expireLocalLease().await;
        let read = pair.right.readSource(&pair.rightArchive, "w", source).await;
        match policy {
            "error" => assert_eq!(read.unwrap_err().code, "memory.disconnected"),
            "omit" => assert!(read.unwrap().is_none()),
            _ => assert_eq!(read.unwrap().unwrap().content, ORIGINAL),
        }
        let renewed = pair.send(&pair.packet("renew").await).await;
        assert_eq!(renewed.items[0].source.as_ref(), Some(source));
        assert_eq!(
            pair.right
                .readSource(&pair.rightArchive, "w", source)
                .await
                .unwrap()
                .unwrap()
                .content,
            ORIGINAL
        );
    }
}
#[tokio::test]
async fn transientReceiptAndExportManifestNeverStoreOriginalPayload() {
    let pair = Pair::new("transient", "omit").await;
    let packet = pair.packet("one").await;
    let receipt = pair.send(&packet).await;
    assert!(receipt.items[0].source.is_none());
    let inventory = pair
        .right
        .memorySourceList(
            &pair.rightArchive,
            "w",
            &MemorySourceListRequest {
                afterId: None,
                limit: 100,
            },
        )
        .await
        .unwrap();
    assert!(inventory.items.is_empty());
    for dir in [&pair.leftDir, &pair.rightDir] {
        let pool = sqlx::SqlitePool::connect(&format!(
            "sqlite:{}",
            dir.path().join("armillarium.sqlite3").display()
        ))
        .await
        .unwrap();
        let bodies:Vec<String>=sqlx::query_scalar("SELECT Body FROM MemoryFederationPackets UNION ALL SELECT Body FROM MemoryFederationGrants").fetch_all(&pool).await.unwrap();
        assert!(!bodies.join("\n").contains(ORIGINAL));
        pool.close().await;
    }
    let backup = pair.rightDir.path().join("backup");
    pair.right.backup(&backup).await.unwrap();
    let restored = pair.rightDir.path().join("restore");
    Store::restore(&backup, &restored).await.unwrap();
    let restored = Store::open(&restored).await.unwrap();
    assert_eq!(
        restored.memoryFederationIdentity("right").await.unwrap(),
        pair.right.memoryFederationIdentity("right").await.unwrap()
    );
}
#[tokio::test]
async fn forgedPacketsWrongWorkspacesAndChangedSequencesNeverCommitCopies() {
    let pair = Pair::new("durable", "retain").await;
    let packet = pair.packet("one").await;
    let mut tampered = packet.clone();
    tampered.payload.destinationSpace.spaceId = "other".into();
    assert_eq!(
        pair.right
            .receiveMemoryPacket(&pair.rightArchive, "w", &tampered, pair.now + 2)
            .await
            .unwrap_err()
            .code,
        "memory.signature"
    );
    assert_eq!(
        pair.right
            .receiveMemoryPacket(&pair.rightArchive, "other", &packet, pair.now + 2)
            .await
            .unwrap_err()
            .code,
        "memory.grantNotFound"
    );
    assert!(
        pair.right
            .memorySourceList(
                &pair.rightArchive,
                "w",
                &MemorySourceListRequest {
                    afterId: None,
                    limit: 100
                }
            )
            .await
            .unwrap()
            .items
            .is_empty()
    );
    let grant = pair
        .right
        .memoryGrant(&pair.rightArchive, "w", &pair.receive.id)
        .await
        .unwrap();
    assert_eq!(grant.latestSequence, 0);
    pair.send(&packet).await;
    let grant = pair
        .right
        .memoryGrant(&pair.rightArchive, "w", &pair.receive.id)
        .await
        .unwrap();
    let revoked = pair
        .right
        .revokeMemoryGrant(&pair.rightArchive, "w", &grant.id, grant.revision)
        .await
        .unwrap();
    assert_eq!(
        pair.right
            .revokeMemoryGrant(&pair.rightArchive, "w", &grant.id, grant.revision)
            .await
            .unwrap(),
        revoked
    );
    assert_eq!(pair.send(&packet).await.state, "revoked");
    assert_eq!(
        pair.right
            .receiveMemoryPacket(
                &pair.rightArchive,
                "w",
                &pair.packet("later").await,
                pair.now + 2
            )
            .await
            .unwrap_err()
            .code,
        "memory.grantRevoked"
    );
}

#[tokio::test]
async fn restartMarksTransientReceiptsUnavailableAndCannotRehydrateAcceptedRuns() {
    let pair = Pair::new("transient", "error").await;
    let packet = pair.packet("first").await;
    let receipt = pair.send(&packet).await;
    let request: RunRequest =
        serde_json::from_value(json!({"input":"Use supplied original"})).unwrap();
    let (run, accepted) = pair
        .right
        .acceptRun("session", "submission", &request)
        .await
        .unwrap();
    assert!(accepted);
    let snapshot = pair.right.runSnapshot(&run.id).await.unwrap();
    let reference = &snapshot.sourceMemoryContributions.as_ref().unwrap()[0];
    assert_eq!(reference.evidenceDigest, receipt.evidenceDigest);
    pair.right
        .validateMemoryContribution("session", &run.id, "w", reference)
        .await
        .unwrap();
    let recovered = pair.right.recover().await.unwrap();
    assert_eq!(recovered[0].id, run.id);
    assert_eq!(
        pair.right
            .validateMemoryContribution("session", &run.id, "w", reference)
            .await
            .unwrap_err()
            .code,
        "memory.contributionUnavailable"
    );
    assert_eq!(pair.send(&packet).await.state, "unavailable");
    assert_eq!(
        pair.right
            .receiveMemoryPacket(
                &pair.rightArchive,
                "w",
                &pair.packet("new-after-restart").await,
                pair.now + 2
            )
            .await
            .unwrap_err()
            .code,
        "memory.grantRevoked"
    );
    assert!(
        !serde_json::to_string(&pair.right.runSnapshot(&run.id).await.unwrap())
            .unwrap()
            .contains(ORIGINAL)
    );
}
#[tokio::test]
async fn expiredTransferCannotFeedIndexingAndOmissionIsVisibleInANewGeneration() {
    use ArmillaryCore::MemoryIndexContracts::IndexSpec;
    let pair = Pair::new("durable", "omit").await;
    let receipt = pair.send(&pair.packet("first").await).await;
    let spec = IndexSpec {
        chunking: Default::default(),
        embedding: None,
    };
    let build = pair
        .right
        .requestMemoryGeneration(&pair.rightArchive, "w", "first-index", &spec, None)
        .await
        .unwrap();
    let lease = pair
        .right
        .claimMemoryGeneration(pair.now + 5, 30000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lease.id, build.target.generation);
    assert_eq!(
        pair.right
            .nextGenerationSource(&lease, pair.now + 6)
            .await
            .unwrap()
            .unwrap()
            .version
            .source,
        receipt.items[0].source.clone().unwrap()
    );
    pair.expireLocalLease().await;
    assert_eq!(
        pair.right
            .nextGenerationSource(&lease, pair.now + 7)
            .await
            .unwrap_err()
            .code,
        "memory.disconnected"
    );
    pair.right
        .requestMemoryGeneration(&pair.rightArchive, "w", "without-expired", &spec, None)
        .await
        .unwrap();
    let next = pair
        .right
        .claimMemoryGeneration(pair.now + 8, 30000)
        .await
        .unwrap()
        .unwrap();
    assert!(
        pair.right
            .nextGenerationSource(&next, pair.now + 9)
            .await
            .unwrap()
            .is_none()
    );
}
#[tokio::test]
async fn fullMetadataQuotaCannotPreventTerminalWithdrawal() {
    let pair = Pair::new("durable", "retain").await;
    let original = pair.send(&pair.packet("first").await).await.items[0]
        .source
        .clone()
        .unwrap();
    for (dir, grant) in [
        (&pair.leftDir, &pair.export.id),
        (&pair.rightDir, &pair.receive.id),
    ] {
        let pool = sqlx::SqlitePool::connect(&format!(
            "sqlite:{}",
            dir.path().join("armillarium.sqlite3").display()
        ))
        .await
        .unwrap();
        sqlx::query("WITH RECURSIVE n(x) AS (SELECT 10000 UNION ALL SELECT x+1 FROM n WHERE x<14095) INSERT INTO MemoryFederationPackets(GrantId,Sequence,PacketDigest,Body) SELECT ?,x,'quota','{}' FROM n")
            .bind(grant).execute(&pool).await.unwrap();
        pool.close().await;
    }
    assert_eq!(
        pair.left
            .exportMemoryPacket(
                &pair.leftArchive,
                "w",
                &pair.export.id,
                "quota",
                pair.now + 2
            )
            .await
            .unwrap_err()
            .code,
        "memory.quota"
    );
    let grant = pair
        .left
        .memoryGrant(&pair.leftArchive, "w", &pair.export.id)
        .await
        .unwrap();
    pair.left
        .revokeMemoryGrant(&pair.leftArchive, "w", &grant.id, grant.revision)
        .await
        .unwrap();
    let withdrawal = pair.packet("withdraw").await;
    assert_eq!(
        withdrawal,
        pair.packet("another-withdrawal-operation").await
    );
    let receipt = pair.send(&withdrawal).await;
    assert_eq!(receipt.state, "revoked");
    assert_eq!(receipt, pair.send(&withdrawal).await);
    assert!(
        pair.right
            .readSource(&pair.rightArchive, "w", &original)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn expiredExportGrantRefusesPacketsWithoutRevokingItself() {
    let pair = Pair::new("durable", "retain").await;
    let expiry = pair.export.definition.expiresAtUnixMs;
    for operation in ["late", "late"] {
        assert_eq!(
            pair.left
                .exportMemoryPacket(&pair.leftArchive, "w", &pair.export.id, operation, expiry)
                .await
                .unwrap_err()
                .code,
            "memory.grantExpired"
        );
    }
    let grant = pair
        .left
        .memoryGrant(&pair.leftArchive, "w", &pair.export.id)
        .await
        .unwrap();
    assert_eq!(grant.state, "active");
    assert_eq!(grant.revision, pair.export.revision);
    assert_eq!(grant.latestSequence, 0);
    // The grant is intact, so a clock that reads before expiry again can export.
    let packet = pair.packet("in-time").await;
    assert_eq!(packet.payload.state, "active");
    assert_eq!(packet.payload.sequence, 1);
    assert_eq!(pair.send(&packet).await.state, "ready");
}
