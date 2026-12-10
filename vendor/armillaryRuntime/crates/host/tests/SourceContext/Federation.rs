use super::*;
const TRANSIENT: &str =
    "Original transient observation 98261: memoria extra hospitem non servatur.";
struct Relay {
    _dir: tempfile::TempDir,
    source: Arc<Host>,
    archive: VersionRef,
    export: MemoryFederationGrantView,
    receive: MemoryFederationGrantView,
}
async fn op(host: &Host, archive: &VersionRef, operation: &str, extra: Value) -> Value {
    let mut input = json!({"archive":archive,"workspaceId":"w"});
    input
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    host.memoryOperation(&ArmillaryHost::Caller::LocalOwner, operation, input)
        .await
        .unwrap()
}
impl Relay {
    async fn new(fixture: &Fixture, session: &str, key: &str, disconnect: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let config: HostConfig = serde_json::from_value(
            json!({"dataDir":dir.path().join("data"),"workspaces":{"w":dir.path()}}),
        )
        .unwrap();
        let source = Host::open(config, ArmillaryHost::HostExtensions::default())
            .await
            .unwrap();
        source.publishConfig(&ArmillaryHost::Caller::LocalOwner, "memoryArchives",0,json!({"id":"archive","revision":1,"identity":{"authority":source.hostId,"spaceId":"personal"},"scope":{"kind":"personal","key":"owner"},"workspaceIds":["w"],"maxSourceBytes":4096,"maxTotalBytes":65536,"maxVersions":100})).await.unwrap();
        let archive = VersionRef {
            id: "archive".into(),
            revision: 1,
        };
        op(&source,&archive,"sources/import",json!({"source":{"operationId":"import","sourceId":"transient","expectedRevision":0,"actor":"user","provenance":{"kind":"document","recordId":"observation"},"mediaType":"text/plain","content":TRANSIENT}})).await;
        let left = op(&source, &archive, "federation/identity", json!({})).await;
        let right = op(
            &fixture.host,
            &fixture.archive,
            "federation/identity",
            json!({}),
        )
        .await;
        let now = chrono::Utc::now().timestamp_millis() as u64;
        let mut grant = json!({"operationId":format!("receive-{key}"),"kind":"receive","peer":left,"sourceSpace":{"authority":source.hostId,"spaceId":"personal"},"destinationSpace":{"authority":fixture.host.hostId,"spaceId":"project"},"mode":"transient","sourceIds":["transient"],"sessionId":session,"submissionKey":key,"maxBytes":4096,"expiresAtUnixMs":now+3600000,"leaseSeconds":60,"disconnect":disconnect});
        let receive: MemoryFederationGrantView = serde_json::from_value(
            op(
                &fixture.host,
                &fixture.archive,
                "federation/grants/create",
                json!({"grant":grant}),
            )
            .await,
        )
        .unwrap();
        grant["operationId"] = json!(format!("export-{key}"));
        grant["kind"] = json!("export");
        grant["peer"] = right;
        grant["destinationGrantId"] = json!(receive.id);
        let export = serde_json::from_value(
            op(
                &source,
                &archive,
                "federation/grants/create",
                json!({"grant":grant}),
            )
            .await,
        )
        .unwrap();
        Self {
            _dir: dir,
            source,
            archive,
            export,
            receive,
        }
    }
    async fn packet(&self, operation: &str) -> Value {
        op(
            &self.source,
            &self.archive,
            "federation/export",
            json!({"grantId":self.export.id,"operationId":operation}),
        )
        .await
    }
    async fn send(&self, target: &Host, archive: &VersionRef, operation: &str) -> Value {
        let packet = self.packet(operation).await;
        op(
            target,
            archive,
            "federation/receive",
            json!({"packet":packet}),
        )
        .await
    }
    async fn change(&self) {
        op(&self.source,&self.archive,"sources/import",json!({"source":{"operationId":"changed","sourceId":"transient","expectedRevision":1,"actor":"user","provenance":{"kind":"document","recordId":"observation"},"mediaType":"text/plain","content":"replacement must never substitute accepted evidence"}})).await;
    }
}
async fn session(fixture: &Fixture, policy: &str) -> String {
    let mut recipe = fixture.host.config("recipes", "agent", 1).await.unwrap();
    recipe["revision"] = json!(2);
    recipe["sourceMemory"]["bindings"] = json!({});
    recipe["sourceMemory"]["contributions"] =
        json!({"maxBytes":4096,"maxSources":4,"onUnavailable":policy});
    fixture
        .host
        .publishConfig(&ArmillaryHost::Caller::LocalOwner, "recipes", 1, recipe)
        .await
        .unwrap();
    fixture
        .host
        .createSession(
            &ArmillaryHost::Caller::LocalOwner,
            SessionCreate {
                anonymous: None,
                approvalMode: None,
                worktree: None,
                model: None,
                controls: None,
                recipe: VersionRef {
                    id: "agent".into(),
                    revision: 2,
                }
                .into(),
                workspaceId: "w".into(),
            },
        )
        .await
        .unwrap()
        .id
}
fn runRequest() -> RunRequest {
    serde_json::from_value(json!({"input":"Examine external observation two-turn"})).unwrap()
}
async fn startHeld(fixture: &Fixture, session: &str) -> RunView {
    fixture.backend.hold.store(true, Ordering::SeqCst);
    let run = fixture
        .host
        .startRun(
            &ArmillaryHost::Caller::LocalOwner,
            session,
            "contribution",
            runRequest(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), fixture.backend.started.notified())
        .await
        .unwrap();
    run
}
async fn terminal(fixture: &Fixture, run: &str) -> RunView {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let view = fixture.host.store.run(run).await.unwrap();
            if matches!(
                view.state,
                RunState::Completed | RunState::Failed | RunState::Cancelled
            ) {
                break view;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn transientOriginalsAreMeasuredOutsideJournalAndSameEvidenceRenews() {
    let fixture = Fixture::new(false).await;
    let session = session(&fixture, "error").await;
    let relay = Relay::new(&fixture, &session, "contribution", "error").await;
    let first = relay.send(&fixture.host, &fixture.archive, "first").await;
    assert_eq!(first["state"], "ready");
    let run = startHeld(&fixture, &session).await;
    let frozen = fixture.host.store.runSnapshot(&run.id).await.unwrap();
    assert!(frozen.sourceMemoryContributions.is_some());
    assert!(!serde_json::to_string(&frozen).unwrap().contains(TRANSIENT));
    let renewed = relay.send(&fixture.host, &fixture.archive, "renew").await;
    assert_eq!(renewed["evidenceDigest"], first["evidenceDigest"]);
    assert_ne!(renewed["sequence"], first["sequence"]);
    fixture.backend.release.notify_one();
    assert_eq!(terminal(&fixture, &run.id).await.state, RunState::Completed);
    let requests = fixture.backend.requests.lock().await;
    assert_eq!(requests.len(), 2);
    for request in requests.iter() {
        let frame = evidence(request);
        assert!(frame["items"].as_array().unwrap().is_empty());
        assert_eq!(
            frame["contributions"][0]["documents"][0]["content"],
            TRANSIENT
        );
        assert_eq!(
            frame["contributions"][0]["reference"]["acceptedSequence"],
            first["sequence"]
        );
    }
    drop(requests);
    let target = fixture
        .host
        .snapshot(&ArmillaryHost::Caller::LocalOwner, &session)
        .await
        .unwrap();
    assert!(!target.to_string().contains(TRANSIENT));
    assert_eq!(target["sourceMemoryContext"]["runId"], run.id);
    assert_eq!(
        target["sourceMemoryContext"]["contributions"][0]["evidenceDigest"],
        first["evidenceDigest"]
    );
    let backup = fixture._dir.path().join("contribution-backup");
    fixture.host.store.backup(&backup).await.unwrap();
    fn noPlaintext(path: &std::path::Path) {
        if path.is_dir() {
            for entry in std::fs::read_dir(path).unwrap() {
                noPlaintext(&entry.unwrap().path());
            }
        } else {
            assert!(
                !std::fs::read(path)
                    .unwrap()
                    .windows(TRANSIENT.len())
                    .any(|window| window == TRANSIENT.as_bytes()),
                "transient bytes in {}",
                path.display()
            );
        }
    }
    noPlaintext(&backup);
    let second = fixture
        .host
        .startRun(
            &ArmillaryHost::Caller::LocalOwner,
            &session,
            "contribution",
            runRequest(),
        )
        .await
        .unwrap();
    assert_eq!(run.id, second.id);
    let inventory = op(
        &fixture.host,
        &fixture.archive,
        "sources/list",
        json!({"page":{"limit":100}}),
    )
    .await;
    assert_eq!(inventory["items"].as_array().unwrap().len(), 1); // only target's original seed
}
#[tokio::test]
async fn changedOrRevokedContributionIsNeverSubstitutedOnTheNextModelTurn() {
    for policy in ["omit", "error"] {
        let fixture = Fixture::new(false).await;
        let session = session(&fixture, policy).await;
        let relay = Relay::new(&fixture, &session, "contribution", policy).await;
        relay.send(&fixture.host, &fixture.archive, "first").await;
        let run = startHeld(&fixture, &session).await;
        relay.change().await;
        let receipt = relay.send(&fixture.host, &fixture.archive, "changed").await;
        assert_eq!(receipt["state"], "unavailable");
        fixture.backend.release.notify_one();
        let done = terminal(&fixture, &run.id).await;
        let requests = fixture.backend.requests.lock().await;
        if policy == "omit" {
            assert_eq!(done.state, RunState::Completed);
            let frame = evidence(requests.last().unwrap());
            assert_eq!(frame["contributions"][0]["state"], "unavailable");
            assert!(
                frame["contributions"][0]["documents"]
                    .as_array()
                    .unwrap()
                    .is_empty()
            );
        } else {
            assert_eq!(done.state, RunState::Failed);
            assert_eq!(requests.len(), 1);
        }
        assert!(
            !requests
                .iter()
                .any(|request| request.to_string().contains("replacement must never"))
        );
    }
}
#[tokio::test]
async fn missingPayloadCannotBeAcceptedUnderRequiredPolicyOrAddedAfterAcceptance() {
    let fixture = Fixture::new(false).await;
    let session = session(&fixture, "error").await;
    let relay = Relay::new(&fixture, &session, "contribution", "error").await;
    // Store acceptance alone is metadata; only the Host receive route can hold bytes.
    let packet: MemorySignedTransfer = serde_json::from_value(relay.packet("first").await).unwrap();
    let archive: MemoryArchiveDefinition = serde_json::from_value(
        fixture
            .host
            .config("memoryArchives", "archive", 1)
            .await
            .unwrap(),
    )
    .unwrap();
    fixture
        .host
        .store
        .receiveMemoryPacket(
            &archive,
            "w",
            &packet,
            chrono::Utc::now().timestamp_millis() as u64,
        )
        .await
        .unwrap();
    assert_eq!(
        fixture
            .host
            .startRun(
                &ArmillaryHost::Caller::LocalOwner,
                &session,
                "contribution",
                runRequest()
            )
            .await
            .unwrap_err()
            .code,
        "memory.contributionUnavailable"
    );
    op(
        &fixture.host,
        &fixture.archive,
        "federation/receive",
        json!({"packet":packet}),
    )
    .await;
    let run = startHeld(&fixture, &session).await;
    let mut definition = relay.receive.definition.clone();
    definition.operationId = "late".into();
    let failure = fixture
        .host
        .memoryOperation(
            &ArmillaryHost::Caller::LocalOwner,
            "federation/grants/create",
            json!({"archive":fixture.archive,"workspaceId":"w","grant":definition}),
        )
        .await
        .unwrap_err();
    assert_eq!(failure.code, "memory.contributionScope");
    let wrong = fixture
        .host
        .store
        .validateMemoryContribution(
            &session,
            "different-run",
            "w",
            &fixture
                .host
                .store
                .runSnapshot(&run.id)
                .await
                .unwrap()
                .sourceMemoryContributions
                .unwrap()[0],
        )
        .await
        .unwrap_err();
    assert_eq!(wrong.code, "memory.contributionScope");
    let status = op(
        &fixture.host,
        &fixture.archive,
        "federation/grants/status",
        json!({"grantId":relay.receive.id}),
    )
    .await;
    op(
        &fixture.host,
        &fixture.archive,
        "federation/grants/revoke",
        json!({"grantId":relay.receive.id,"expectedRevision":status["revision"]}),
    )
    .await;
    fixture.backend.release.notify_one();
    assert_eq!(terminal(&fixture, &run.id).await.state, RunState::Failed);
}

#[tokio::test]
async fn restartingHostNeverRestoresTransientOriginalsFromReceipts() {
    let mut fixture = Fixture::new(false).await;
    let session = session(&fixture, "error").await;
    let relay = Relay::new(&fixture, &session, "contribution", "error").await;
    let packet = relay.packet("first").await;
    op(
        &fixture.host,
        &fixture.archive,
        "federation/receive",
        json!({"packet":packet}),
    )
    .await;
    let config = fixture.host.config.clone();
    fixture.host.stop().await;
    // Fixture implements Drop, so replace its Arc before dropping the old Host.
    let replacement: HostConfig = serde_json::from_value(
        json!({"dataDir":fixture._dir.path().join("temporary-host"),"workspaces":{"w":fixture._dir.path()}}),
    )
    .unwrap();
    let old = std::mem::replace(
        &mut fixture.host,
        Host::open(replacement, ArmillaryHost::HostExtensions::default())
            .await
            .unwrap(),
    );
    drop(old);
    let restored = Host::open(config, ArmillaryHost::HostExtensions::default())
        .await
        .unwrap();
    fixture.host.stop().await;
    fixture.host = restored;
    let receipt = op(
        &fixture.host,
        &fixture.archive,
        "federation/receive",
        json!({"packet":packet}),
    )
    .await;
    assert_eq!(receipt["state"], "unavailable");
    assert_eq!(
        fixture
            .host
            .startRun(
                &ArmillaryHost::Caller::LocalOwner,
                &session,
                "contribution",
                runRequest()
            )
            .await
            .unwrap_err()
            .code,
        "memory.contributionUnavailable"
    );
    assert!(fixture.backend.requests.lock().await.is_empty());
    fixture.host.stop().await;
}
