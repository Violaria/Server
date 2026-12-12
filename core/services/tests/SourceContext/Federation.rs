use super::*;
const Transient: &str =
    "Original transient observation 98261: memoria extra hospitem non servatur.";
struct Relay {
    _Dir: tempfile::TempDir,
    Source: Arc<Host>,
    Archive: VersionRef,
    Export: MemoryFederationGrantView,
    Receive: MemoryFederationGrantView,
}
async fn Op(Host: &Host, Archive: &VersionRef, Operation: &str, Extra: Value) -> Value {
    let mut Input = json!({"Archive":Archive,"WorkspaceId":"w"});
    Input
        .as_object_mut()
        .unwrap()
        .extend(Extra.as_object().unwrap().clone());
    Host.MemoryOperation(&ArmillaryServerCore::Caller::LocalOwner, Operation, Input)
        .await
        .unwrap()
}
impl Relay {
    async fn New(Fixture: &Fixture, Session: &str, Key: &str, Disconnect: &str) -> Self {
        let Dir = tempfile::tempdir().unwrap();
        let Config: HostConfig = serde_json::from_value(
            json!({"DataDir":Dir.path().join("data"),"Workspaces":{"w":Dir.path()}}),
        )
        .unwrap();
        let Source = Host::Open(
            Config,
            ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
        )
        .await
        .unwrap();
        Source.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "MemoryArchives",0,json!({"Id":"archive","Revision":1,"Identity":{"Authority":Source.HostId,"SpaceId":"Personal"},"Scope":{"Kind":"Personal","Key":"owner"},"WorkspaceIds":["w"],"MaxSourceBytes":4096,"MaxTotalBytes":65536,"MaxVersions":100})).await.unwrap();
        let Archive = VersionRef {
            Id: "archive".into(),
            Revision: 1,
        };
        Op(&Source,&Archive,"Sources/Import",json!({"Source":{"OperationId":"Import","SourceId":"Transient","ExpectedRevision":0,"Actor":"User","Provenance":{"Kind":"Document","RecordId":"observation"},"MediaType":"text/plain","Content":Transient}})).await;
        let Left = Op(&Source, &Archive, "Federation/Identity", json!({})).await;
        let Right = Op(
            &Fixture.Host,
            &Fixture.Archive,
            "Federation/Identity",
            json!({}),
        )
        .await;
        let Now = chrono::Utc::now().timestamp_millis() as u64;
        let mut Grant = json!({"OperationId":format!("receive-{Key}"),"Kind":"Receive","Peer":Left,"SourceSpace":{"Authority":Source.HostId,"SpaceId":"Personal"},"DestinationSpace":{"Authority":Fixture.Host.HostId,"SpaceId":"Project"},"Mode":"Transient","SourceIds":["Transient"],"SessionId":Session,"SubmissionKey":Key,"MaxBytes":4096,"ExpiresAtUnixMs":Now+3600000,"LeaseSeconds":60,"Disconnect":Disconnect});
        let Receive: MemoryFederationGrantView = serde_json::from_value(
            Op(
                &Fixture.Host,
                &Fixture.Archive,
                "Federation/Grants/Create",
                json!({"Grant":Grant}),
            )
            .await,
        )
        .unwrap();
        Grant["OperationId"] = json!(format!("export-{Key}"));
        Grant["Kind"] = json!("Export");
        Grant["Peer"] = Right;
        Grant["DestinationGrantId"] = json!(Receive.Id);
        let Export = serde_json::from_value(
            Op(
                &Source,
                &Archive,
                "Federation/Grants/Create",
                json!({"Grant":Grant}),
            )
            .await,
        )
        .unwrap();
        Self {
            _Dir: Dir,
            Source,
            Archive,
            Export,
            Receive,
        }
    }
    async fn Packet(&self, Operation: &str) -> Value {
        Op(
            &self.Source,
            &self.Archive,
            "Federation/Export",
            json!({"GrantId":self.Export.Id,"OperationId":Operation}),
        )
        .await
    }
    async fn Send(&self, Target: &Host, Archive: &VersionRef, Operation: &str) -> Value {
        let Packet = self.Packet(Operation).await;
        Op(
            Target,
            Archive,
            "Federation/Receive",
            json!({"Packet":Packet}),
        )
        .await
    }
    async fn Change(&self) {
        Op(&self.Source,&self.Archive,"Sources/Import",json!({"Source":{"OperationId":"changed","SourceId":"Transient","ExpectedRevision":1,"Actor":"User","Provenance":{"Kind":"Document","RecordId":"observation"},"MediaType":"text/plain","Content":"replacement must never substitute accepted evidence"}})).await;
    }
}
async fn Session(Fixture: &Fixture, Policy: &str) -> String {
    let mut Recipe = Fixture.Host.Config("Recipes", "Agent", 1).await.unwrap();
    Recipe["Revision"] = json!(2);
    Recipe["SourceMemory"]["Bindings"] = json!({});
    Recipe["SourceMemory"]["Contributions"] =
        json!({"MaxBytes":4096,"MaxSources":4,"OnUnavailable":Policy});
    Fixture
        .Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Recipes",
            1,
            Recipe,
        )
        .await
        .unwrap();
    Fixture
        .Host
        .CreateSession(
            &ArmillaryServerCore::Caller::LocalOwner,
            SessionCreate {
                Anonymous: None,
                ApprovalMode: None,
                Worktree: None,
                Model: None,
                Controls: None,
                Recipe: VersionRef {
                    Id: "Agent".into(),
                    Revision: 2,
                }
                .into(),
                WorkspaceId: "w".into(),
            },
        )
        .await
        .unwrap()
        .Id
}
fn RunRequest() -> RunRequest {
    serde_json::from_value(json!({"Input":"Examine external observation two-turn"})).unwrap()
}
async fn StartHeld(Fixture: &Fixture, Session: &str) -> RunView {
    Fixture.Backend.Hold.store(true, Ordering::SeqCst);
    let Run = Fixture
        .Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            Session,
            "contribution",
            RunRequest(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), Fixture.Backend.Started.notified())
        .await
        .unwrap();
    Run
}
async fn Terminal(Fixture: &Fixture, Run: &str) -> RunView {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let View = Fixture.Host.Store.Run(Run).await.unwrap();
            if matches!(
                View.State,
                RunState::Completed | RunState::Failed | RunState::Cancelled
            ) {
                break View;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn TransientOriginalsAreMeasuredOutsideJournalAndSameEvidenceRenews() {
    let Fixture = Fixture::New(false).await;
    let Session = Session(&Fixture, "Error").await;
    let Relay = Relay::New(&Fixture, &Session, "contribution", "Error").await;
    let First = Relay.Send(&Fixture.Host, &Fixture.Archive, "First").await;
    assert_eq!(First["State"], "Ready");
    let Run = StartHeld(&Fixture, &Session).await;
    let Frozen = Fixture.Host.Store.RunSnapshot(&Run.Id).await.unwrap();
    assert!(Frozen.SourceMemoryContributions.is_some());
    assert!(!serde_json::to_string(&Frozen).unwrap().contains(Transient));
    let Renewed = Relay.Send(&Fixture.Host, &Fixture.Archive, "renew").await;
    assert_eq!(Renewed["EvidenceDigest"], First["EvidenceDigest"]);
    assert_ne!(Renewed["Sequence"], First["Sequence"]);
    Fixture.Backend.Release.notify_one();
    assert_eq!(Terminal(&Fixture, &Run.Id).await.State, RunState::Completed);
    let Requests = Fixture.Backend.Requests.lock().await;
    assert_eq!(Requests.len(), 2);
    for Request in Requests.iter() {
        let Frame = Evidence(Request);
        assert!(Frame["Items"].as_array().unwrap().is_empty());
        assert_eq!(
            Frame["Contributions"][0]["Documents"][0]["Content"],
            Transient
        );
        assert_eq!(
            Frame["Contributions"][0]["Reference"]["AcceptedSequence"],
            First["Sequence"]
        );
    }
    drop(Requests);
    let Target = Fixture
        .Host
        .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &Session)
        .await
        .unwrap();
    assert!(!Target.to_string().contains(Transient));
    assert_eq!(Target["SourceMemoryContext"]["RunId"], Run.Id);
    assert_eq!(
        Target["SourceMemoryContext"]["Contributions"][0]["EvidenceDigest"],
        First["EvidenceDigest"]
    );
    let Backup = Fixture._Dir.path().join("contribution-backup");
    Fixture.Host.Store.Backup(&Backup).await.unwrap();
    fn NoPlaintext(Path: &std::path::Path) {
        if Path.is_dir() {
            for Entry in std::fs::read_dir(Path).unwrap() {
                NoPlaintext(&Entry.unwrap().path());
            }
        } else {
            assert!(
                !std::fs::read(Path)
                    .unwrap()
                    .windows(Transient.len())
                    .any(|Window| Window == Transient.as_bytes()),
                "transient bytes in {}",
                Path.display()
            );
        }
    }
    NoPlaintext(&Backup);
    let Second = Fixture
        .Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session,
            "contribution",
            RunRequest(),
        )
        .await
        .unwrap();
    assert_eq!(Run.Id, Second.Id);
    let Inventory = Op(
        &Fixture.Host,
        &Fixture.Archive,
        "Sources/List",
        json!({"Page":{"Limit":100}}),
    )
    .await;
    assert_eq!(Inventory["Items"].as_array().unwrap().len(), 1); // only target's original seed
}
#[tokio::test]
async fn ChangedOrRevokedContributionIsNeverSubstitutedOnTheNextModelTurn() {
    for Policy in ["Omit", "Error"] {
        let Fixture = Fixture::New(false).await;
        let Session = Session(&Fixture, Policy).await;
        let Relay = Relay::New(&Fixture, &Session, "contribution", Policy).await;
        Relay.Send(&Fixture.Host, &Fixture.Archive, "First").await;
        let Run = StartHeld(&Fixture, &Session).await;
        Relay.Change().await;
        let Receipt = Relay.Send(&Fixture.Host, &Fixture.Archive, "changed").await;
        assert_eq!(Receipt["State"], "Unavailable");
        Fixture.Backend.Release.notify_one();
        let Done = Terminal(&Fixture, &Run.Id).await;
        let Requests = Fixture.Backend.Requests.lock().await;
        if Policy == "Omit" {
            assert_eq!(Done.State, RunState::Completed);
            let Frame = Evidence(Requests.last().unwrap());
            assert_eq!(Frame["Contributions"][0]["State"], "Unavailable");
            assert!(
                Frame["Contributions"][0]["Documents"]
                    .as_array()
                    .unwrap()
                    .is_empty()
            );
        } else {
            assert_eq!(Done.State, RunState::Failed);
            assert_eq!(Requests.len(), 1);
        }
        assert!(
            !Requests
                .iter()
                .any(|Request| Request.to_string().contains("replacement must never"))
        );
    }
}
#[tokio::test]
async fn MissingPayloadCannotBeAcceptedUnderRequiredPolicyOrAddedAfterAcceptance() {
    let Fixture = Fixture::New(false).await;
    let Session = Session(&Fixture, "Error").await;
    let Relay = Relay::New(&Fixture, &Session, "contribution", "Error").await;
    // Store acceptance alone is metadata; only the Host receive route can hold bytes.
    let Packet: MemorySignedTransfer = serde_json::from_value(Relay.Packet("First").await).unwrap();
    let Archive: MemoryArchiveDefinition = serde_json::from_value(
        Fixture
            .Host
            .Config("MemoryArchives", "archive", 1)
            .await
            .unwrap(),
    )
    .unwrap();
    Fixture
        .Host
        .Store
        .ReceiveMemoryPacket(
            &Archive,
            "w",
            &Packet,
            chrono::Utc::now().timestamp_millis() as u64,
        )
        .await
        .unwrap();
    assert_eq!(
        Fixture
            .Host
            .StartRun(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session,
                "contribution",
                RunRequest()
            )
            .await
            .unwrap_err()
            .Code,
        "Memory.ContributionUnavailable"
    );
    Op(
        &Fixture.Host,
        &Fixture.Archive,
        "Federation/Receive",
        json!({"Packet":Packet}),
    )
    .await;
    let Run = StartHeld(&Fixture, &Session).await;
    let mut Definition = Relay.Receive.Definition.clone();
    Definition.OperationId = "late".into();
    let Failure = Fixture
        .Host
        .MemoryOperation(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Federation/Grants/Create",
            json!({"Archive":Fixture.Archive,"WorkspaceId":"w","Grant":Definition}),
        )
        .await
        .unwrap_err();
    assert_eq!(Failure.Code, "Memory.ContributionScope");
    let Wrong = Fixture
        .Host
        .Store
        .ValidateMemoryContribution(
            &Session,
            "different-run",
            "w",
            &Fixture
                .Host
                .Store
                .RunSnapshot(&Run.Id)
                .await
                .unwrap()
                .SourceMemoryContributions
                .unwrap()[0],
        )
        .await
        .unwrap_err();
    assert_eq!(Wrong.Code, "Memory.ContributionScope");
    let Status = Op(
        &Fixture.Host,
        &Fixture.Archive,
        "Federation/Grants/Status",
        json!({"GrantId":Relay.Receive.Id}),
    )
    .await;
    Op(
        &Fixture.Host,
        &Fixture.Archive,
        "Federation/Grants/Revoke",
        json!({"GrantId":Relay.Receive.Id,"ExpectedRevision":Status["Revision"]}),
    )
    .await;
    Fixture.Backend.Release.notify_one();
    assert_eq!(Terminal(&Fixture, &Run.Id).await.State, RunState::Failed);
}

#[tokio::test]
async fn RestartingHostNeverRestoresTransientOriginalsFromReceipts() {
    let mut Fixture = Fixture::New(false).await;
    let Session = Session(&Fixture, "Error").await;
    let Relay = Relay::New(&Fixture, &Session, "contribution", "Error").await;
    let Packet = Relay.Packet("First").await;
    Op(
        &Fixture.Host,
        &Fixture.Archive,
        "Federation/Receive",
        json!({"Packet":Packet}),
    )
    .await;
    let Config = Fixture.Host.Config.clone();
    Fixture.Host.Stop().await;
    // Fixture implements Drop, so replace its Arc before dropping the old Host.
    let Replacement: HostConfig = serde_json::from_value(
        json!({"DataDir":Fixture._Dir.path().join("temporary-host"),"Workspaces":{"w":Fixture._Dir.path()}}),
    )
    .unwrap();
    let Old = std::mem::replace(
        &mut Fixture.Host,
        Host::Open(
            Replacement,
            ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
        )
        .await
        .unwrap(),
    );
    drop(Old);
    let Restored = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    Fixture.Host.Stop().await;
    Fixture.Host = Restored;
    let Receipt = Op(
        &Fixture.Host,
        &Fixture.Archive,
        "Federation/Receive",
        json!({"Packet":Packet}),
    )
    .await;
    assert_eq!(Receipt["State"], "Unavailable");
    assert_eq!(
        Fixture
            .Host
            .StartRun(
                &ArmillaryServerCore::Caller::LocalOwner,
                &Session,
                "contribution",
                RunRequest()
            )
            .await
            .unwrap_err()
            .Code,
        "Memory.ContributionUnavailable"
    );
    assert!(Fixture.Backend.Requests.lock().await.is_empty());
    Fixture.Host.Stop().await;
}
