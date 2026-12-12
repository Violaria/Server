use ArmillaryProtocol::*;
use ArmillaryServerPorts::MemoryArchiveAccess::MemoryArchive;
use ArmillaryStore::Store;
use serde_json::json;

const OriginalText: &str = "原始观测：relay port 49157. Saturnus memoriam servat.";

#[tokio::test]
async fn AuthorizedDurableCopyRetainsWebProvenanceWithExactSourceText() {
    let Pair = Pair::New("Durable", "Retain").await;
    let mut Source = Original("page", 1, OriginalText);
    Source.Provenance.Web = Some(
        serde_json::from_value(json!({
            "EvidenceArtifactId":"page-evidence", "OriginalUrl":"https://example.org/old",
            "FinalUrl":"https://example.org/source", "RetrievedAt":123456789,
            "MediaType":"text/html", "Parser":"htmlText", "RawSha256":"a".repeat(64),
            "TextSha256":"b".repeat(64), "Truncated":true, "ContentEncoding":"gzip"
        }))
        .unwrap(),
    );
    Pair.Left
        .WriteSource(&Pair.LeftArchive, "w", &Source)
        .await
        .unwrap();
    let Packet = Pair.Packet("page-export").await;
    let Receipt = Pair.Send(&Packet).await;
    let Copied = Receipt.Items[0].Source.as_ref().unwrap();
    let Doc = Pair
        .Right
        .ReadSource(&Pair.RightArchive, "w", Copied)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Doc.Content, OriginalText);
    assert_eq!(Doc.Version.Provenance.Web, Source.Provenance.Web);
    assert_eq!(
        Doc.Version.Provenance.Origin,
        Some(Pair.LeftArchive.Identity.clone())
    );
}
struct Pair {
    LeftDir: tempfile::TempDir,
    RightDir: tempfile::TempDir,
    Left: Store,
    Right: Store,
    LeftArchive: MemoryArchiveDefinition,
    RightArchive: MemoryArchiveDefinition,
    Receive: MemoryFederationGrantView,
    Export: MemoryFederationGrantView,
    Now: u64,
}
fn Archive(Authority: &str) -> MemoryArchiveDefinition {
    serde_json::from_value(json!({"Id":"archive","Revision":1,"Identity":{"Authority":Authority,"SpaceId":"Personal"},"Scope":{"Kind":"Personal","Key":"owner"},"WorkspaceIds":["w"],"MaxSourceBytes":4096,"MaxTotalBytes":65536,"MaxVersions":100})).unwrap()
}
fn Original(Operation: &str, Revision: u64, Content: &str) -> MemorySourceWrite {
    serde_json::from_value(json!({"OperationId":Operation,"SourceId":"original","ExpectedRevision":Revision,"Actor":"User","Provenance":{"Kind":"Document","RecordId":"record"},"MediaType":"text/plain","Content":Content})).unwrap()
}
impl Pair {
    async fn New(Mode: &str, Disconnect: &str) -> Self {
        let LeftDir = tempfile::tempdir().unwrap();
        let RightDir = tempfile::tempdir().unwrap();
        let Left = Store::Open(LeftDir.path()).await.unwrap();
        let Right = Store::Open(RightDir.path()).await.unwrap();
        let LeftArchive = Archive("left");
        let RightArchive = Archive("right");
        Left.PublishConfig("MemoryArchives", 0, json!(LeftArchive))
            .await
            .unwrap();
        Right
            .PublishConfig("MemoryArchives", 0, json!(RightArchive))
            .await
            .unwrap();
        Left.WriteSource(&LeftArchive, "w", &Original("initial", 0, OriginalText))
            .await
            .unwrap();
        let LeftIdentity = Left.MemoryFederationIdentity("left").await.unwrap();
        let RightIdentity = Right.MemoryFederationIdentity("right").await.unwrap();
        let Now: chrono::DateTime<chrono::Utc> = std::time::SystemTime::now().into();
        let Now = Now.timestamp_millis() as u64;
        let mut Definition:MemoryFederationGrantRequest=serde_json::from_value(json!({"OperationId":"Receive","Kind":"Receive","Peer":LeftIdentity,"SourceSpace":LeftArchive.Identity,"DestinationSpace":RightArchive.Identity,"Mode":Mode,"SourceIds":["original"],"MaxBytes":4096,"ExpiresAtUnixMs":Now+3600000,"LeaseSeconds":60,"Disconnect":Disconnect})).unwrap();
        if Mode == "Transient" {
            let mut Snapshot: SessionSnapshot =
                serde_json::from_str(include_str!("../../../fixtures/agents/session.json"))
                    .unwrap();
            Snapshot.Recipe.SourceMemory = Some(serde_json::from_value(json!({"Bindings":{},"Contributions":{"MaxBytes":4096,"MaxSources":4,"OnUnavailable":Disconnect},"Context":{"MaxBytes":8192,"HistoryMode":"Full","KeepRecentRounds":1,"PreserveInitialUser":true,"PinnedMessageIds":[]}})).unwrap());
            Snapshot.MemoryArchives = Some(Default::default());
            Snapshot.Recipe.Prompts.insert(
                "SourceMemory".into(),
                serde_json::from_value(json!({"Mode":"None"})).unwrap(),
            );
            Right
                .CreateSession(
                    "Session",
                    "w",
                    &Snapshot,
                    &ArmillaryStore::SessionTerms::Persistent(),
                )
                .await
                .unwrap();
            Definition.SessionId = Some("Session".into());
            Definition.SubmissionKey = Some("submission".into());
        }
        let Receive = Right
            .CreateMemoryGrant(&RightArchive, "w", &Definition, Now)
            .await
            .unwrap();
        Definition.Kind = "Export".into();
        Definition.OperationId = "Export".into();
        Definition.Peer = RightIdentity;
        Definition.DestinationGrantId = Some(Receive.Id.clone());
        let Export = Left
            .CreateMemoryGrant(&LeftArchive, "w", &Definition, Now)
            .await
            .unwrap();
        Self {
            LeftDir,
            RightDir,
            Left,
            Right,
            LeftArchive,
            RightArchive,
            Receive,
            Export,
            Now,
        }
    }
    async fn Packet(&self, Operation: &str) -> MemorySignedTransfer {
        self.Left
            .ExportMemoryPacket(
                &self.LeftArchive,
                "w",
                &self.Export.Id,
                Operation,
                self.Now + 1,
            )
            .await
            .unwrap()
    }
    async fn Send(&self, Packet: &MemorySignedTransfer) -> MemoryTransferReceipt {
        self.Right
            .ReceiveMemoryPacket(&self.RightArchive, "w", Packet, self.Now + 2)
            .await
            .unwrap()
    }
    async fn ExpireLocalLease(&self) {
        let Pool = sqlx::SqlitePool::connect(&format!(
            "sqlite:{}",
            self.RightDir.path().join("armillarium.sqlite3").display()
        ))
        .await
        .unwrap();
        sqlx::query("UPDATE MemoryFederationGrants SET Body=json_set(Body,'$.LatestReceipt.ExpiresAtUnixMs',1) WHERE Id=?").bind(&self.Receive.Id).execute(&Pool).await.unwrap();
        Pool.close().await;
    }
}

#[tokio::test]
async fn DurableCopyHasForeignProvenanceAtomicReceiptsAndMonotonicWithdrawal() {
    let Pair = Pair::New("Durable", "Retain").await;
    let Packet = Pair.Packet("one").await;
    assert_eq!(Pair.Packet("one").await, Packet);
    let First = Pair.Send(&Packet).await;
    assert_eq!(Pair.Send(&Packet).await, First);
    let Copied = First.Items[0].Source.as_ref().unwrap();
    let Doc = Pair
        .Right
        .ReadSource(&Pair.RightArchive, "w", Copied)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Doc.Content, OriginalText);
    assert_eq!(Doc.Version.Actor, MemorySourceActor::External);
    assert_eq!(
        Doc.Version.Provenance.Origin.as_ref(),
        Some(&First.Items[0].Origin.Space)
    );
    assert!(
        Doc.Version.Provenance.SessionId.is_none() && Doc.Version.Provenance.Execution.is_none()
    );
    Pair.Left
        .WriteSource(
            &Pair.LeftArchive,
            "w",
            &Original("correction", 1, "Corrected observation 66219"),
        )
        .await
        .unwrap();
    assert_eq!(
        Pair.Left
            .ExportMemoryPacket(&Pair.LeftArchive, "w", &Pair.Export.Id, "one", Pair.Now + 2)
            .await
            .unwrap_err()
            .Code,
        "Memory.ExportChanged"
    );
    let Second = Pair.Send(&Pair.Packet("two").await).await;
    assert_eq!(
        Second.Items[0].Source.as_ref().unwrap().SourceId,
        Copied.SourceId
    );
    assert_eq!(Second.Items[0].Source.as_ref().unwrap().Revision, 2);
    Pair.Left
        .DeleteSource(
            &Pair.LeftArchive,
            "w",
            &MemorySourceDelete {
                OperationId: "delete-origin".into(),
                SourceId: "original".into(),
                ExpectedRevision: 2,
            },
        )
        .await
        .unwrap();
    let Deletion = Pair.Packet("three").await;
    let Deleted = Pair.Send(&Deletion).await;
    assert_eq!(Deleted.Items[0].State, "Deleted");
    assert!(
        Pair.Right
            .ReadSource(&Pair.RightArchive, "w", Copied)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        Pair.Right
            .ReceiveMemoryPacket(&Pair.RightArchive, "w", &Packet, Pair.Now + 3)
            .await
            .unwrap_err()
            .Code,
        "Memory.PacketStale"
    );
    assert_eq!(Pair.Send(&Deletion).await, Deleted);
    Pair.Left
        .WriteSource(
            &Pair.LeftArchive,
            "w",
            &Original(
                "new-after-delete",
                3,
                "A new epoch must not resurrect this receiving grant",
            ),
        )
        .await
        .unwrap();
    let Later = Pair.Send(&Pair.Packet("four").await).await;
    assert_eq!(Later.Items[0].State, "Deleted");
    assert!(
        Pair.Right
            .ReadSource(
                &Pair.RightArchive,
                "w",
                Later.Items[0].Source.as_ref().unwrap()
            )
            .await
            .unwrap()
            .is_none()
    );
}
#[tokio::test]
async fn LocalDeleteAndSourceAclRevocationCannotBeBypassedBySignedRefresh() {
    let Pair = Pair::New("Durable", "Retain").await;
    let First = Pair.Send(&Pair.Packet("one").await).await;
    let Copied = First.Items[0].Source.as_ref().unwrap();
    Pair.Right
        .DeleteSource(
            &Pair.RightArchive,
            "w",
            &MemorySourceDelete {
                OperationId: "local-delete".into(),
                SourceId: Copied.SourceId.clone(),
                ExpectedRevision: Copied.Revision,
            },
        )
        .await
        .unwrap();
    Pair.Left
        .WriteSource(
            &Pair.LeftArchive,
            "w",
            &Original("Later", 1, "still deleted locally"),
        )
        .await
        .unwrap();
    assert_eq!(
        Pair.Send(&Pair.Packet("two").await).await.Items[0].State,
        "Deleted"
    );
    let mut Revoked = Pair.LeftArchive.clone();
    Revoked.Revision = 2;
    Revoked.WorkspaceIds = vec!["other".into()];
    Pair.Left
        .PublishConfig("MemoryArchives", 1, json!(Revoked))
        .await
        .unwrap();
    let Withdrawal = Pair.Packet("withdraw-after-acl").await;
    assert_eq!(Withdrawal.Payload.State, "Revoked");
    assert!(Withdrawal.Payload.Records.is_empty());
    assert_eq!(Pair.Send(&Withdrawal).await.State, "Revoked");
}
#[tokio::test]
async fn DisconnectPoliciesAreExplicitAndRenewalDoesNotDuplicateOriginalVersions() {
    for Policy in ["Error", "Omit", "Retain"] {
        let Pair = Pair::New("Durable", Policy).await;
        let First = Pair.Send(&Pair.Packet("one").await).await;
        let Source = First.Items[0].Source.as_ref().unwrap();
        Pair.ExpireLocalLease().await;
        let Read = Pair.Right.ReadSource(&Pair.RightArchive, "w", Source).await;
        match Policy {
            "Error" => assert_eq!(Read.unwrap_err().Code, "Memory.Disconnected"),
            "Omit" => assert!(Read.unwrap().is_none()),
            _ => assert_eq!(Read.unwrap().unwrap().Content, OriginalText),
        }
        let Renewed = Pair.Send(&Pair.Packet("renew").await).await;
        assert_eq!(Renewed.Items[0].Source.as_ref(), Some(Source));
        assert_eq!(
            Pair.Right
                .ReadSource(&Pair.RightArchive, "w", Source)
                .await
                .unwrap()
                .unwrap()
                .Content,
            OriginalText
        );
    }
}
#[tokio::test]
async fn TransientReceiptAndExportManifestNeverStoreOriginalPayload() {
    let Pair = Pair::New("Transient", "Omit").await;
    let Packet = Pair.Packet("one").await;
    let Receipt = Pair.Send(&Packet).await;
    assert!(Receipt.Items[0].Source.is_none());
    let Inventory = Pair
        .Right
        .MemorySourceList(
            &Pair.RightArchive,
            "w",
            &MemorySourceListRequest {
                AfterId: None,
                Limit: 100,
            },
        )
        .await
        .unwrap();
    assert!(Inventory.Items.is_empty());
    for Dir in [&Pair.LeftDir, &Pair.RightDir] {
        let Pool = sqlx::SqlitePool::connect(&format!(
            "sqlite:{}",
            Dir.path().join("armillarium.sqlite3").display()
        ))
        .await
        .unwrap();
        let Bodies:Vec<String>=sqlx::query_scalar("SELECT Body FROM MemoryFederationPackets UNION ALL SELECT Body FROM MemoryFederationGrants").fetch_all(&Pool).await.unwrap();
        assert!(!Bodies.join("\n").contains(OriginalText));
        Pool.close().await;
    }
    let Backup = Pair.RightDir.path().join("backup");
    Pair.Right.Backup(&Backup).await.unwrap();
    let Restored = Pair.RightDir.path().join("restore");
    Store::Restore(&Backup, &Restored).await.unwrap();
    let Restored = Store::Open(&Restored).await.unwrap();
    assert_eq!(
        Restored.MemoryFederationIdentity("right").await.unwrap(),
        Pair.Right.MemoryFederationIdentity("right").await.unwrap()
    );
}
#[tokio::test]
async fn ForgedPacketsWrongWorkspacesAndChangedSequencesNeverCommitCopies() {
    let Pair = Pair::New("Durable", "Retain").await;
    let Packet = Pair.Packet("one").await;
    let mut Tampered = Packet.clone();
    Tampered.Payload.DestinationSpace.SpaceId = "other".into();
    assert_eq!(
        Pair.Right
            .ReceiveMemoryPacket(&Pair.RightArchive, "w", &Tampered, Pair.Now + 2)
            .await
            .unwrap_err()
            .Code,
        "Memory.Signature"
    );
    assert_eq!(
        Pair.Right
            .ReceiveMemoryPacket(&Pair.RightArchive, "other", &Packet, Pair.Now + 2)
            .await
            .unwrap_err()
            .Code,
        "Memory.GrantNotFound"
    );
    assert!(
        Pair.Right
            .MemorySourceList(
                &Pair.RightArchive,
                "w",
                &MemorySourceListRequest {
                    AfterId: None,
                    Limit: 100
                }
            )
            .await
            .unwrap()
            .Items
            .is_empty()
    );
    let Grant = Pair
        .Right
        .MemoryGrant(&Pair.RightArchive, "w", &Pair.Receive.Id)
        .await
        .unwrap();
    assert_eq!(Grant.LatestSequence, 0);
    Pair.Send(&Packet).await;
    let Grant = Pair
        .Right
        .MemoryGrant(&Pair.RightArchive, "w", &Pair.Receive.Id)
        .await
        .unwrap();
    let Revoked = Pair
        .Right
        .RevokeMemoryGrant(&Pair.RightArchive, "w", &Grant.Id, Grant.Revision)
        .await
        .unwrap();
    assert_eq!(
        Pair.Right
            .RevokeMemoryGrant(&Pair.RightArchive, "w", &Grant.Id, Grant.Revision)
            .await
            .unwrap(),
        Revoked
    );
    assert_eq!(Pair.Send(&Packet).await.State, "Revoked");
    assert_eq!(
        Pair.Right
            .ReceiveMemoryPacket(
                &Pair.RightArchive,
                "w",
                &Pair.Packet("Later").await,
                Pair.Now + 2
            )
            .await
            .unwrap_err()
            .Code,
        "Memory.GrantRevoked"
    );
}

#[tokio::test]
async fn RestartMarksTransientReceiptsUnavailableAndCannotRehydrateAcceptedRuns() {
    let Pair = Pair::New("Transient", "Error").await;
    let Packet = Pair.Packet("First").await;
    let Receipt = Pair.Send(&Packet).await;
    let Request: RunRequest =
        serde_json::from_value(json!({"Input":"Use supplied original"})).unwrap();
    let (Run, Accepted) = Pair
        .Right
        .AcceptRun("Session", "submission", &Request)
        .await
        .unwrap();
    assert!(Accepted);
    let Snapshot = Pair.Right.RunSnapshot(&Run.Id).await.unwrap();
    let Reference = &Snapshot.SourceMemoryContributions.as_ref().unwrap()[0];
    assert_eq!(Reference.EvidenceDigest, Receipt.EvidenceDigest);
    Pair.Right
        .ValidateMemoryContribution("Session", &Run.Id, "w", Reference)
        .await
        .unwrap();
    let Recovered = Pair.Right.Recover().await.unwrap();
    assert_eq!(Recovered[0].Id, Run.Id);
    assert_eq!(
        Pair.Right
            .ValidateMemoryContribution("Session", &Run.Id, "w", Reference)
            .await
            .unwrap_err()
            .Code,
        "Memory.ContributionUnavailable"
    );
    assert_eq!(Pair.Send(&Packet).await.State, "Unavailable");
    assert_eq!(
        Pair.Right
            .ReceiveMemoryPacket(
                &Pair.RightArchive,
                "w",
                &Pair.Packet("new-after-restart").await,
                Pair.Now + 2
            )
            .await
            .unwrap_err()
            .Code,
        "Memory.GrantRevoked"
    );
    assert!(
        !serde_json::to_string(&Pair.Right.RunSnapshot(&Run.Id).await.unwrap())
            .unwrap()
            .contains(OriginalText)
    );
}
#[tokio::test]
async fn ExpiredTransferCannotFeedIndexingAndOmissionIsVisibleInANewGeneration() {
    use ArmillaryServerPorts::MemoryIndexContracts::IndexSpec;
    let Pair = Pair::New("Durable", "Omit").await;
    let Receipt = Pair.Send(&Pair.Packet("First").await).await;
    let Spec = IndexSpec {
        Chunking: Default::default(),
        Embedding: None,
    };
    let Build = Pair
        .Right
        .RequestMemoryGeneration(&Pair.RightArchive, "w", "first-index", &Spec, None)
        .await
        .unwrap();
    let Lease = Pair
        .Right
        .ClaimMemoryGeneration(Pair.Now + 5, 30000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Lease.Id, Build.Target.Generation);
    assert_eq!(
        Pair.Right
            .NextGenerationSource(&Lease, Pair.Now + 6)
            .await
            .unwrap()
            .unwrap()
            .Version
            .Source,
        Receipt.Items[0].Source.clone().unwrap()
    );
    Pair.ExpireLocalLease().await;
    assert_eq!(
        Pair.Right
            .NextGenerationSource(&Lease, Pair.Now + 7)
            .await
            .unwrap_err()
            .Code,
        "Memory.Disconnected"
    );
    Pair.Right
        .RequestMemoryGeneration(&Pair.RightArchive, "w", "without-expired", &Spec, None)
        .await
        .unwrap();
    let Next = Pair
        .Right
        .ClaimMemoryGeneration(Pair.Now + 8, 30000)
        .await
        .unwrap()
        .unwrap();
    assert!(
        Pair.Right
            .NextGenerationSource(&Next, Pair.Now + 9)
            .await
            .unwrap()
            .is_none()
    );
}
#[tokio::test]
async fn FullMetadataQuotaCannotPreventTerminalWithdrawal() {
    let Pair = Pair::New("Durable", "Retain").await;
    let Original = Pair.Send(&Pair.Packet("First").await).await.Items[0]
        .Source
        .clone()
        .unwrap();
    for (Dir, Grant) in [
        (&Pair.LeftDir, &Pair.Export.Id),
        (&Pair.RightDir, &Pair.Receive.Id),
    ] {
        let Pool = sqlx::SqlitePool::connect(&format!(
            "sqlite:{}",
            Dir.path().join("armillarium.sqlite3").display()
        ))
        .await
        .unwrap();
        sqlx::query("WITH RECURSIVE n(x) AS (SELECT 10000 UNION ALL SELECT x+1 FROM n WHERE x<14095) INSERT INTO MemoryFederationPackets(GrantId,Sequence,PacketDigest,Body) SELECT ?,x,'Quota','{}' FROM n")
            .bind(Grant).execute(&Pool).await.unwrap();
        Pool.close().await;
    }
    assert_eq!(
        Pair.Left
            .ExportMemoryPacket(
                &Pair.LeftArchive,
                "w",
                &Pair.Export.Id,
                "Quota",
                Pair.Now + 2
            )
            .await
            .unwrap_err()
            .Code,
        "Memory.Quota"
    );
    let Grant = Pair
        .Left
        .MemoryGrant(&Pair.LeftArchive, "w", &Pair.Export.Id)
        .await
        .unwrap();
    Pair.Left
        .RevokeMemoryGrant(&Pair.LeftArchive, "w", &Grant.Id, Grant.Revision)
        .await
        .unwrap();
    let Withdrawal = Pair.Packet("withdraw").await;
    assert_eq!(
        Withdrawal,
        Pair.Packet("another-withdrawal-operation").await
    );
    let Receipt = Pair.Send(&Withdrawal).await;
    assert_eq!(Receipt.State, "Revoked");
    assert_eq!(Receipt, Pair.Send(&Withdrawal).await);
    assert!(
        Pair.Right
            .ReadSource(&Pair.RightArchive, "w", &Original)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn ExpiredExportGrantRefusesPacketsWithoutRevokingItself() {
    let Pair = Pair::New("Durable", "Retain").await;
    let Expiry = Pair.Export.Definition.ExpiresAtUnixMs;
    for Operation in ["late", "late"] {
        assert_eq!(
            Pair.Left
                .ExportMemoryPacket(&Pair.LeftArchive, "w", &Pair.Export.Id, Operation, Expiry)
                .await
                .unwrap_err()
                .Code,
            "Memory.GrantExpired"
        );
    }
    let Grant = Pair
        .Left
        .MemoryGrant(&Pair.LeftArchive, "w", &Pair.Export.Id)
        .await
        .unwrap();
    assert_eq!(Grant.State, "Active");
    assert_eq!(Grant.Revision, Pair.Export.Revision);
    assert_eq!(Grant.LatestSequence, 0);
    // The grant is intact, so a clock that reads before expiry again can export.
    let Packet = Pair.Packet("in-time").await;
    assert_eq!(Packet.Payload.State, "Active");
    assert_eq!(Packet.Payload.Sequence, 1);
    assert_eq!(Pair.Send(&Packet).await.State, "Ready");
}
