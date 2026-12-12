//! Transfers between devices: the relay resumes from the chunks not yet
//! confirmed, chunks and files that differ are refused, uploads beyond
//! `TransferQuotaBytes` wait until the destination takes chunks, transfers
//! past 24 hours end as expired and lose their staging, and a direct
//! connection that fails goes on through the relay.
#[path = "../../../fixtures/ModelRoutes.rs"]
mod ModelRoutes;
use ArmillaryProtocol::*;
use ArmillaryServerCore::{Caller, DeviceStream, Host};
use ArmillaryStore::TransferRecord;
use axum::{Json, Router, http::header, response::IntoResponse, routing::post};
use serde_json::{Value, json};
use std::{
    future::Future,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

/// The size of every chunk but the last of a file.
const ChunkBytes: usize = 8 << 20;
const Owner: Caller = Caller::LocalOwner;

/// A user message is the input of `StartJob`; after the tool result the
/// model answers.
async fn Chat(Json(Body): Json<Value>) -> impl IntoResponse {
    let Last = Body["messages"].as_array().unwrap().last().unwrap().clone();
    let (Delta, Finish) = match (Last["role"].as_str(), Last["content"].as_str()) {
        (Some("user"), Some(Input)) => (
            json!({"tool_calls":[{"index":0,"id":"start-a","type":"function","function":{"name":"StartJob","arguments":Input}}]}),
            "tool_calls",
        ),
        _ => (json!({"content":"Done"}), "stop"),
    };
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":Delta,"finish_reason":Finish}]}),
            json!({"choices":[],"usage":{"completion_tokens":4}})
        ),
    )
}

/// A Host with Jobs; with a model endpoint, also a Recipe that starts Jobs.
async fn Open(Dir: &Path, Quota: u64, Endpoint: Option<&str>) -> Arc<Host> {
    let Config = serde_json::from_value(json!({
        "DataDir": Dir.join("data"),
        "Workspaces": {"work": Dir},
        "ReadDescription": "Read text",
        "TransferQuotaBytes": Quota,
        "Jobs": {
            "MaxConcurrent": 4,
            "MaxActivePerSession": 4,
            "Descriptions": {"StartJob": "Start a Job", "GetJob": "Read a Job", "CancelJob": "Cancel a Job"},
            "TransferDescription": "Copy files between devices"
        }
    }))
    .unwrap();
    let Host = Host::Open(
        Config,
        ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors()),
    )
    .await
    .unwrap();
    let Some(Endpoint) = Endpoint else {
        return Host;
    };
    for (Kind, Body) in [
        (
            "Instances",
            json!({"Id":"local","Revision":1,"Driver":"vLLM","Endpoint":Endpoint,"ResourceGroup":"g","MaxConcurrency":4,"Parameters":{"ContextMeter":"Utf8Estimate"}}),
        ),
        (
            "Bindings",
            json!({"Id":"brain","Revision":1,"Instance":{"Id":"local"},"ProviderModel":"fixture","ContextTokens":32768,"MaxOutputTokens":1024,"Capabilities":["Chat"],"Parameters":{},"Recipe":{"Version":"1","Profile":"Agent"}}),
        ),
        (
            "Recipes",
            json!({"Id":"Agent","Revision":1,"ModelRoute":{"Id":"brain"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["StartJob","GetJob"],"RequireApproval":["StartJob"]},"Budget":{"MaxTurns":4,"MaxOutputTokens":4096,"TimeoutSeconds":20}}),
        ),
    ] {
        if Kind == "Recipes" {
            crate::ModelRoutes::Single(&Host.Store, "brain", 1).await;
        }
        Host.PublishConfig(&Owner, Kind, 0, Body).await.unwrap();
    }
    Host
}

/// Serves the fixture model; the server stops when the handle is aborted.
async fn Model() -> (String, tokio::task::JoinHandle<()>) {
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Endpoint = format!("http://{}", Listener.local_addr().unwrap());
    let Server = tokio::spawn(async move {
        axum::serve(
            Listener,
            Router::new().route("/v1/chat/completions", post(Chat)),
        )
        .await
        .unwrap();
    });
    (Endpoint, Server)
}

/// Joins a device of the owner and returns its ID.
async fn Join(Host: &Host, Name: &str) -> String {
    Host.JoinDevice(
        &Owner,
        &serde_json::from_value(json!({"Name": Name, "Platform": "Linux"})).unwrap(),
    )
    .await
    .unwrap()
    .Device
    .Id
}

fn Manifest(Files: &[&[u8]]) -> TransferManifest {
    TransferManifest {
        Name: "pack".into(),
        Directory: true,
        Files: Files
            .iter()
            .enumerate()
            .map(|(Index, Bytes)| TransferFile {
                Path: format!("file-{Index}"),
                Bytes: Bytes.len() as u64,
                Sha256: ArmillaryServerPorts::Digest(Bytes),
            })
            .collect(),
        Bytes: Files.iter().map(|Bytes| Bytes.len() as u64).sum(),
    }
}

/// Records a running transfer as the Job does when it starts.
async fn Create(
    Host: &Host,
    Id: &str,
    Source: &str,
    Target: &str,
    Files: &[&[u8]],
    Mode: TransferMode,
    Hours: u32,
) {
    Host.Store
        .CreateTransfer(
            &TransferRecord {
                Id: Id.into(),
                SessionId: "session".into(),
                Principal: Owner.Owner().into(),
                SourceDevice: Source.into(),
                SourcePath: "/source/pack".into(),
                TargetDevice: Target.into(),
                TargetPath: "/target/pack".into(),
                Manifest: Manifest(Files),
                Mode: Mode.clone(),
                Endpoint: None,
                Ticket: (Mode == TransferMode::Direct).then(|| "ticket".into()),
                Key: (Mode == TransferMode::Direct).then(|| ArmillaryServerPorts::Digest(b"key")),
                Offer: None,
                State: TransferState::Running,
            },
            Hours,
        )
        .await
        .unwrap();
}

/// The bytes of chunk `index` of a file.
fn Slice(Bytes: &[u8], Index: u64) -> Vec<u8> {
    let Start = (Index as usize * ChunkBytes).min(Bytes.len());
    Bytes[Start..(Start + ChunkBytes).min(Bytes.len())].to_vec()
}

fn Receipt(Bytes: &[u8]) -> TransferChunkReceipt {
    TransferChunkReceipt {
        Bytes: Bytes.len() as u64,
        Sha256: ArmillaryServerPorts::Digest(Bytes),
    }
}

fn Staging(Dir: &Path, Id: &str) -> std::path::PathBuf {
    Dir.join("data").join("transfers").join(Id)
}

fn Report(Offer: Option<&str>, Endpoint: Option<&str>, Relay: bool) -> TransferReport {
    TransferReport {
        Offer: Offer.map(|Endpoint| TransferOffer {
            Endpoints: vec![Endpoint.into()],
        }),
        Endpoint: Endpoint.map(Into::into),
        Relay: Relay.then_some(true),
    }
}

fn Chunks(Progress: &TransferProgress) -> Vec<(u64, u64, TransferChunkState)> {
    Progress
        .Chunks
        .iter()
        .map(|Chunk| (Chunk.File, Chunk.Index, Chunk.State.clone()))
        .collect()
}

/// Waits up to ten seconds for `check` to give a value.
async fn Eventually<T, F, Fut>(mut Check: F) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<T>>,
{
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(Value) = Check().await {
                return Value;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the condition holds within ten seconds")
}

fn Reply() -> DeviceReply {
    DeviceReply {
        Preview: None,
        Result: None,
        Fault: None,
        Context: None,
        Running: None,
        Transfer: None,
        Shell: None,
        Shells: None,
    }
}
fn Done(Content: Value) -> DeviceReply {
    DeviceReply {
        Result: Some(ToolResult {
            CallId: "transfer".into(),
            Name: "Transfer".into(),
            Content,
            IsError: false,
            Artifacts: vec![],
            Receipt: None,
            Skill: None,
        }),
        ..Reply()
    }
}
fn Refused(Code: &str, Message: &str) -> DeviceReply {
    DeviceReply {
        Fault: Some(DeviceFault {
            Code: Code.into(),
            Message: Message.into(),
            Unknown: None,
        }),
        ..Reply()
    }
}

/// Answers the calls a device gets for a transfer: `prepared` for its end in
/// the preview, `run` for the run with its arguments; a cancelled call is
/// answered as cancelled.
fn Serve<F, Fut>(
    Host: Arc<Host>,
    Device: String,
    mut Stream: DeviceStream,
    Prepared: TransferSide,
    Run: F,
) -> tokio::task::JoinHandle<()>
where
    F: Fn(Value) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = DeviceReply> + Send + 'static,
{
    let Run = Arc::new(Run);
    tokio::spawn(async move {
        while let Some(Call) = Stream.Next().await {
            let Answer = match Call.Kind {
                DeviceCallKind::Prepare => DeviceReply {
                    Transfer: Some(Prepared.clone()),
                    ..Reply()
                },
                DeviceCallKind::Run => {
                    let (Host, Device, Run) = (Host.clone(), Device.clone(), Run.clone());
                    tokio::spawn(async move {
                        let Answer = Run(Call.Call.unwrap().Arguments).await;
                        let _ = Host
                            .ReplyDeviceCall(&Owner, &Device, &Call.Id, Answer)
                            .await;
                    });
                    continue;
                }
                DeviceCallKind::Cancel => Refused("Run.Cancelled", "The call was cancelled"),
                _ => continue,
            };
            let _ = Host
                .ReplyDeviceCall(&Owner, &Device, &Call.Id, Answer)
                .await;
        }
    })
}

/// Starts a Session in approveAll that asks for a transfer from `source` to
/// `target`; returns the Session and the transfer once it is recorded.
async fn Start(Host: &Arc<Host>) -> (String, String) {
    let Session = Host
        .CreateSession(
            &Owner,
            serde_json::from_value(json!({"Recipe":{"Id":"Agent","Revision":1},"WorkspaceId":"work","ApprovalMode":"ApproveAll"}))
                .unwrap(),
        )
        .await
        .unwrap();
    let Input = json!({"Kind":"Transfer","Input":{"From":{"Device":"source","Path":"/source/pack"},"To":{"Device":"target","Path":"/target"}}});
    Host.StartRun(
        &Owner,
        &Session.Id,
        "transfer",
        serde_json::from_value(json!({"Input": Input.to_string()})).unwrap(),
    )
    .await
    .unwrap();
    let Transfer = Eventually(|| async {
        Host.ListTransfers(&Owner)
            .await
            .unwrap()
            .Items
            .first()
            .map(|View| View.Id.clone())
    })
    .await;
    (Session.Id, Transfer)
}

/// Waits for the Job of a transfer to end and returns it.
async fn Ended(Host: &Host, Session: &str, Id: &str, Seconds: u64) -> JobView {
    tokio::time::timeout(Duration::from_secs(Seconds), async {
        loop {
            let Job = Host.Store.Job(Session, Id).await.unwrap();
            if Job.Outcome.is_some() {
                return Job;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the transfer Job ends in time")
}

#[tokio::test]
async fn TheRelayResumesFromTheChunksNotYetConfirmedAfterTheHostRestarts() {
    let Dir = tempfile::tempdir().unwrap();
    let Host = Open(Dir.path(), 20 << 30, None).await;
    let Source = Join(&Host, "source").await;
    let Target = Join(&Host, "target").await;
    // Two chunks for the first file, one for the second.
    let Large: Vec<u8> = (0..ChunkBytes + 5)
        .map(|Index| (Index % 251) as u8)
        .collect();
    let Small = b"tail".to_vec();
    Create(
        &Host,
        "resume",
        &Source,
        &Target,
        &[&Large, &Small],
        TransferMode::Relay,
        24,
    )
    .await;
    for Index in 0..2 {
        let Staged = Host
            .UploadTransferChunk(&Owner, &Source, "resume", 0, Index, Slice(&Large, Index))
            .await
            .unwrap();
        assert_eq!(Staged.State, TransferChunkState::Staged);
    }
    let (Chunk, Bytes) = Host
        .DownloadTransferChunk(&Owner, &Target, "resume", 0, 0)
        .await
        .unwrap();
    assert_eq!(Bytes, Slice(&Large, 0));
    assert_eq!(Chunk.Sha256, ArmillaryServerPorts::Digest(&Bytes));
    Host.AcknowledgeTransferChunk(&Owner, &Target, "resume", 0, 0, &Receipt(&Bytes))
        .await
        .unwrap();
    // The Host removes a chunk once the destination confirms it.
    assert!(!Staging(Dir.path(), "resume").join("0-0").exists());
    assert!(Staging(Dir.path(), "resume").join("0-1").exists());

    // Both ends go away and the Host restarts.
    Host.Stop().await;
    drop(Host);
    let Host = Open(Dir.path(), 20 << 30, None).await;
    let Progress = Host
        .TransferProgress(&Owner, &Target, "resume")
        .await
        .unwrap();
    assert_eq!(
        Chunks(&Progress),
        [
            (0, 0, TransferChunkState::Delivered),
            (0, 1, TransferChunkState::Staged)
        ]
    );
    assert_eq!(Progress.Transfer.State, TransferState::Running);
    assert_eq!(Progress.Transfer.DeliveredBytes, ChunkBytes as u64);
    assert_eq!(Progress.Transfer.StagedBytes, 5);

    // A confirmed chunk the source sends again is not staged again.
    let Again = Host
        .UploadTransferChunk(&Owner, &Source, "resume", 0, 0, Slice(&Large, 0))
        .await
        .unwrap();
    assert_eq!(Again.State, TransferChunkState::Delivered);
    assert!(!Staging(Dir.path(), "resume").join("0-0").exists());
    // The destination gets only the chunks it lacks.
    assert_eq!(
        Host.DownloadTransferChunk(&Owner, &Target, "resume", 0, 0)
            .await
            .unwrap_err()
            .Code,
        "Transfer.NotFound"
    );
    Host.UploadTransferChunk(&Owner, &Source, "resume", 1, 0, Small.clone())
        .await
        .unwrap();
    for (File, Index) in [(0, 1), (1, 0)] {
        let (_, Bytes) = Host
            .DownloadTransferChunk(&Owner, &Target, "resume", File, Index)
            .await
            .unwrap();
        Host.AcknowledgeTransferChunk(&Owner, &Target, "resume", File, Index, &Receipt(&Bytes))
            .await
            .unwrap();
    }
    let View = Host.GetTransfer(&Owner, "resume").await.unwrap();
    assert_eq!(View.DeliveredBytes, View.Bytes);
    assert_eq!(View.StagedBytes, 0);
    assert_eq!(
        std::fs::read_dir(Staging(Dir.path(), "resume"))
            .unwrap()
            .count(),
        0
    );
    Host.Stop().await;
}

#[tokio::test]
async fn ChunksThatDifferFromTheManifestOrFromTheStagedCopyAreRefused() {
    let Dir = tempfile::tempdir().unwrap();
    let Host = Open(Dir.path(), 20 << 30, None).await;
    let Source = Join(&Host, "source").await;
    let Target = Join(&Host, "target").await;
    let Content = b"the content of the file".to_vec();
    Create(
        &Host,
        "check",
        &Source,
        &Target,
        &[&Content],
        TransferMode::Relay,
        24,
    )
    .await;
    // A chunk of another size than the manifest gives is not staged.
    let Short = Host
        .UploadTransferChunk(&Owner, &Source, "check", 0, 0, Content[1..].to_vec())
        .await
        .unwrap_err();
    assert_eq!(Short.Code, "Transfer.Mismatch");
    assert!(Host.Store.TransferChunks("check").await.unwrap().is_empty());
    for (File, Index) in [(0, 1), (1, 0)] {
        assert_eq!(
            Host.UploadTransferChunk(&Owner, &Source, "check", File, Index, Content.clone())
                .await
                .unwrap_err()
                .Code,
            "Transfer.NotFound"
        );
    }
    // Only the source uploads and only the destination confirms.
    assert_eq!(
        Host.UploadTransferChunk(&Owner, &Target, "check", 0, 0, Content.clone())
            .await
            .unwrap_err()
            .Code,
        "Transfer.NotFound"
    );
    Host.UploadTransferChunk(&Owner, &Source, "check", 0, 0, Content.clone())
        .await
        .unwrap();
    assert_eq!(
        Host.AcknowledgeTransferChunk(&Owner, &Source, "check", 0, 0, &Receipt(&Content))
            .await
            .unwrap_err()
            .Code,
        "Transfer.NotFound"
    );
    // A confirmation whose digest or size differs from the staged chunk is
    // refused, and the chunk stays staged for another try.
    let mut Corrupt = Content.clone();
    Corrupt[0] ^= 1;
    assert_eq!(
        Host.AcknowledgeTransferChunk(&Owner, &Target, "check", 0, 0, &Receipt(&Corrupt))
            .await
            .unwrap_err()
            .Code,
        "Transfer.Mismatch"
    );
    assert_eq!(
        Host.AcknowledgeTransferChunk(&Owner, &Target, "check", 0, 0, &Receipt(&Content[1..]))
            .await
            .unwrap_err()
            .Code,
        "Transfer.Mismatch"
    );
    let Chunks = Host.Store.TransferChunks("check").await.unwrap();
    assert_eq!(Chunks.len(), 1);
    assert_eq!(Chunks[0].State, TransferChunkState::Staged);
    assert!(Staging(Dir.path(), "check").join("0-0").exists());
    let (_, Bytes) = Host
        .DownloadTransferChunk(&Owner, &Target, "check", 0, 0)
        .await
        .unwrap();
    let Delivered = Host
        .AcknowledgeTransferChunk(&Owner, &Target, "check", 0, 0, &Receipt(&Bytes))
        .await
        .unwrap();
    assert_eq!(Delivered.State, TransferChunkState::Delivered);
    Host.Stop().await;
}

#[tokio::test]
async fn UploadsBeyondTheQuotaWaitUntilTheDestinationTakesChunks() {
    let Dir = tempfile::tempdir().unwrap();
    // Room for one chunk of 60 bytes.
    let Host = Open(Dir.path(), 100, None).await;
    let Source = Join(&Host, "source").await;
    let Target = Join(&Host, "target").await;
    let First = vec![1u8; 60];
    let Second = vec![2u8; 60];
    Create(
        &Host,
        "first",
        &Source,
        &Target,
        &[&First, &First],
        TransferMode::Relay,
        24,
    )
    .await;
    Create(
        &Host,
        "second",
        &Source,
        &Target,
        &[&Second],
        TransferMode::Relay,
        24,
    )
    .await;
    Host.UploadTransferChunk(&Owner, &Source, "first", 0, 0, First.clone())
        .await
        .unwrap();
    // The new transfer waits: its upload is refused with a fault to retry.
    let Full = Host
        .UploadTransferChunk(&Owner, &Source, "second", 0, 0, Second.clone())
        .await
        .unwrap_err();
    assert_eq!(Full.Code, "Transfer.QuotaFull");
    assert!(
        Host.Store
            .TransferChunks("second")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(!Staging(Dir.path(), "second").join("0-0").exists());
    // A chunk staged before is answered as it is, even at the quota.
    assert_eq!(
        Host.UploadTransferChunk(&Owner, &Source, "first", 0, 0, First.clone())
            .await
            .unwrap()
            .State,
        TransferChunkState::Staged
    );
    // The destination takes the chunk; the waiting upload goes in.
    Host.AcknowledgeTransferChunk(&Owner, &Target, "first", 0, 0, &Receipt(&First))
        .await
        .unwrap();
    assert_eq!(Host.Store.StagedTransferBytes().await.unwrap(), 0);
    Host.UploadTransferChunk(&Owner, &Source, "second", 0, 0, Second.clone())
        .await
        .unwrap();
    assert_eq!(
        Host.UploadTransferChunk(&Owner, &Source, "first", 1, 0, First.clone())
            .await
            .unwrap_err()
            .Code,
        "Transfer.QuotaFull"
    );
    // What an ended transfer staged no longer counts.
    Host.Store
        .FinishTransfer("second", TransferState::Cancelled)
        .await
        .unwrap();
    Host.UploadTransferChunk(&Owner, &Source, "first", 1, 0, First.clone())
        .await
        .unwrap();
    assert_eq!(Host.Store.StagedTransferBytes().await.unwrap(), 60);
    Host.Stop().await;
}

#[tokio::test]
async fn TransfersPast24HoursEndAsExpiredAndLoseTheirStaging() {
    let Dir = tempfile::tempdir().unwrap();
    let Host = Open(Dir.path(), 20 << 30, None).await;
    let Source = Join(&Host, "source").await;
    let Target = Join(&Host, "target").await;
    let Content = b"staged".to_vec();
    // A deadline of no hours has passed when it is read.
    for (Id, Hours) in [("old", 0), ("fresh", 24), ("done", 24)] {
        Create(
            &Host,
            Id,
            &Source,
            &Target,
            &[&Content],
            TransferMode::Relay,
            Hours,
        )
        .await;
        if Hours == 0 {
            let Error = Host
                .UploadTransferChunk(&Owner, &Source, Id, 0, 0, Content.clone())
                .await
                .unwrap_err();
            assert_eq!(Error.Code, "Transfer.Ended");
            assert!(!Staging(Dir.path(), Id).exists());
            assert!(Host.PrepareBridge(&Owner, &Source, Id).await.is_err());
            assert!(
                Host.ReportTransfer(&Owner, &Target, Id, &Report(None, None, true))
                    .await
                    .is_err()
            );
            continue;
        }
        Host.UploadTransferChunk(&Owner, &Source, Id, 0, 0, Content.clone())
            .await
            .unwrap();
    }
    assert!(Host.Store.TransferExpired("old").await.unwrap());
    assert!(!Host.Store.TransferExpired("fresh").await.unwrap());
    // A transfer that completed and left a chunk behind.
    Host.Store
        .FinishTransfer("done", TransferState::Completed)
        .await
        .unwrap();

    // Simulate a staged file left on disk when the deadline passed.
    let Left = Staging(Dir.path(), "old");
    std::fs::create_dir_all(&Left).unwrap();
    std::fs::write(Left.join("0-0"), &Content).unwrap();

    // The sweep runs when the Host starts, and then every hour.
    Host.Stop().await;
    drop(Host);
    let Host = Open(Dir.path(), 20 << 30, None).await;
    Eventually(|| async {
        let Old = Host.Store.Transfer("old").await.unwrap().unwrap();
        (Old.State == TransferState::Expired
            && !Staging(Dir.path(), "old").exists()
            && !Staging(Dir.path(), "done").exists())
        .then_some(())
    })
    .await;
    let View = Host.GetTransfer(&Owner, "old").await.unwrap();
    assert_eq!(View.State, TransferState::Expired);
    assert!(View.FinishedAt.is_some());
    assert_eq!(
        Host.Store.Transfer("done").await.unwrap().unwrap().State,
        TransferState::Completed
    );
    // Neither end goes on with an expired transfer.
    assert_eq!(
        Host.UploadTransferChunk(&Owner, &Source, "old", 0, 0, Content.clone())
            .await
            .unwrap_err()
            .Code,
        "Transfer.Ended"
    );
    assert_eq!(
        Host.AcknowledgeTransferChunk(&Owner, &Target, "old", 0, 0, &Receipt(&Content))
            .await
            .unwrap_err()
            .Code,
        "Transfer.Ended"
    );
    // The transfer within its deadline keeps running with its staging.
    assert_eq!(
        Host.Store.Transfer("fresh").await.unwrap().unwrap().State,
        TransferState::Running
    );
    assert!(Staging(Dir.path(), "fresh").join("0-0").exists());
    assert_eq!(
        Host.Store.StagedTransferBytes().await.unwrap(),
        Content.len() as u64
    );
    Host.Stop().await;
}

#[tokio::test]
async fn ADirectConnectionRecordsItsAddressAndFallsBackToTheRelay() {
    let Dir = tempfile::tempdir().unwrap();
    let Host = Open(Dir.path(), 20 << 30, None).await;
    let Source = Join(&Host, "source").await;
    let Target = Join(&Host, "target").await;
    let (First, Second) = (b"first".to_vec(), b"second".to_vec());
    Create(
        &Host,
        "direct",
        &Source,
        &Target,
        &[&First, &Second],
        TransferMode::Direct,
        24,
    )
    .await;
    // Even a caller inside the service cannot partly apply a mixed-role report.
    let Both = Report(Some("192.0.2.7:7100"), Some("192.0.2.7:7100"), false);
    let Error = Host
        .ReportTransfer(&Owner, &Source, "direct", &Both)
        .await
        .unwrap_err();
    assert_eq!(Error.Code, "Transfer.NotFound");
    assert!(
        Host.Store
            .Transfer("direct")
            .await
            .unwrap()
            .unwrap()
            .Offer
            .is_none()
    );
    // The source offers its addresses; the destination learns them.
    assert_eq!(
        Host.ReportTransfer(
            &Owner,
            &Target,
            "direct",
            &Report(Some("192.0.2.7:7100"), None, false)
        )
        .await
        .unwrap_err()
        .Code,
        "Transfer.NotFound"
    );
    Host.ReportTransfer(
        &Owner,
        &Source,
        "direct",
        &Report(Some("192.0.2.7:7100"), None, false),
    )
    .await
    .unwrap();
    let Progress = Host
        .TransferProgress(&Owner, &Target, "direct")
        .await
        .unwrap();
    assert_eq!(
        Progress.Offer.unwrap().Endpoints,
        ["192.0.2.7:7100".to_string()]
    );
    // The destination reaches the source and says at which address.
    assert_eq!(
        Host.ReportTransfer(
            &Owner,
            &Source,
            "direct",
            &Report(None, Some("192.0.2.7:7100"), false)
        )
        .await
        .unwrap_err()
        .Code,
        "Transfer.NotFound"
    );
    Host.ReportTransfer(
        &Owner,
        &Target,
        "direct",
        &Report(None, Some("192.0.2.7:7100"), false),
    )
    .await
    .unwrap();
    let View = Host.GetTransfer(&Owner, "direct").await.unwrap();
    assert_eq!(View.Mode, TransferMode::Direct);
    assert_eq!(View.Endpoint.as_deref(), Some("192.0.2.7:7100"));
    // A chunk received directly is confirmed like a staged one.
    Host.AcknowledgeTransferChunk(&Owner, &Target, "direct", 0, 0, &Receipt(&First))
        .await
        .unwrap();

    // The connection breaks: the rest goes through the Host.
    Host.ReportTransfer(&Owner, &Target, "direct", &Report(None, None, true))
        .await
        .unwrap();
    let Progress = Host
        .TransferProgress(&Owner, &Source, "direct")
        .await
        .unwrap();
    assert_eq!(Progress.Transfer.Mode, TransferMode::Relay);
    assert_eq!(Progress.Transfer.Endpoint, None);
    assert_eq!(Chunks(&Progress), [(0, 0, TransferChunkState::Delivered)]);
    // The source stages only the missing chunk; the delivered one stays so.
    assert_eq!(
        Host.UploadTransferChunk(&Owner, &Source, "direct", 0, 0, First.clone())
            .await
            .unwrap()
            .State,
        TransferChunkState::Delivered
    );
    assert!(!Staging(Dir.path(), "direct").join("0-0").exists());
    Host.UploadTransferChunk(&Owner, &Source, "direct", 1, 0, Second.clone())
        .await
        .unwrap();
    let (_, Bytes) = Host
        .DownloadTransferChunk(&Owner, &Target, "direct", 1, 0)
        .await
        .unwrap();
    Host.AcknowledgeTransferChunk(&Owner, &Target, "direct", 1, 0, &Receipt(&Bytes))
        .await
        .unwrap();
    // An address reported after the fallback is not recorded.
    Host.ReportTransfer(
        &Owner,
        &Target,
        "direct",
        &Report(None, Some("192.0.2.7:7100"), false),
    )
    .await
    .unwrap();
    let View = Host.GetTransfer(&Owner, "direct").await.unwrap();
    assert_eq!(View.Mode, TransferMode::Relay);
    assert_eq!(View.Endpoint, None);
    assert_eq!(View.DeliveredBytes, View.Bytes);
    Host.Stop().await;
}

/// The files of the end-to-end transfers and the two ends' answers to the
/// preview.
fn Pack() -> (Vec<Vec<u8>>, TransferSide, TransferSide) {
    let Files = vec![b"alpha".to_vec(), b"bravo bravo".to_vec()];
    let Borrowed: Vec<&[u8]> = Files.iter().map(Vec::as_slice).collect();
    (
        Files.clone(),
        TransferSide {
            Path: "/source/pack".into(),
            Manifest: Some(Manifest(&Borrowed)),
        },
        TransferSide {
            Path: "/target/pack".into(),
            Manifest: None,
        },
    )
}

#[tokio::test]
async fn ATransferJobTriesDirectWithOneTicketAndFinishesThroughTheRelay() {
    let Dir = tempfile::tempdir().unwrap();
    let (Endpoint, Server) = Model().await;
    let Host = Open(Dir.path(), 20 << 30, Some(&Endpoint)).await;
    let Source = Join(&Host, "source").await;
    let Target = Join(&Host, "target").await;
    let (Files, Sent, Received) = Pack();
    let Directs = Arc::new(Mutex::new(Vec::<Value>::new()));
    let Uploaded = Arc::new(Mutex::new(Vec::<(u64, u64)>::new()));
    let Reached = Arc::new(Mutex::new(None::<TransferView>));

    let SourceServer = {
        let (Host, Device, Files) = (Host.clone(), Source.clone(), Files.clone());
        let (Directs, Uploaded) = (Directs.clone(), Uploaded.clone());
        Serve(
            Host.clone(),
            Source.clone(),
            Host.DeviceCalls(&Owner, &Source, Some("source"))
                .await
                .unwrap(),
            Sent,
            move |Arguments| {
                let (Host, Device, Files) = (Host.clone(), Device.clone(), Files.clone());
                let (Directs, Uploaded) = (Directs.clone(), Uploaded.clone());
                async move {
                    Directs.lock().unwrap().push(Arguments["Direct"].clone());
                    let Id = Arguments["Transfer"].as_str().unwrap().to_owned();
                    Host.ReportTransfer(
                        &Owner,
                        &Device,
                        &Id,
                        &Report(Some("192.0.2.7:7100"), None, false),
                    )
                    .await
                    .unwrap();
                    // The source uploads what the destination lacks once the
                    // transfer goes through the Host.
                    let Progress = Eventually(|| async {
                        let Progress = Host.TransferProgress(&Owner, &Device, &Id).await.unwrap();
                        (Progress.Transfer.Mode == TransferMode::Relay).then_some(Progress)
                    })
                    .await;
                    for (File, Bytes) in Files.iter().enumerate() {
                        let File = File as u64;
                        if Progress.Chunks.iter().any(|Chunk| Chunk.File == File) {
                            continue;
                        }
                        Host.UploadTransferChunk(&Owner, &Device, &Id, File, 0, Bytes.clone())
                            .await
                            .unwrap();
                        Uploaded.lock().unwrap().push((File, 0));
                    }
                    Done(json!({"Sent": true}))
                }
            },
        )
    };
    let TargetServer = {
        let (Host, Device, Files) = (Host.clone(), Target.clone(), Files.clone());
        let (Directs, Reached) = (Directs.clone(), Reached.clone());
        Serve(
            Host.clone(),
            Target.clone(),
            Host.DeviceCalls(&Owner, &Target, Some("target"))
                .await
                .unwrap(),
            Received,
            move |Arguments| {
                let (Host, Device, Files) = (Host.clone(), Device.clone(), Files.clone());
                let (Directs, Reached) = (Directs.clone(), Reached.clone());
                async move {
                    Directs.lock().unwrap().push(Arguments["Direct"].clone());
                    let Id = Arguments["Transfer"].as_str().unwrap().to_owned();
                    let Offered = Eventually(|| async {
                        Host.TransferProgress(&Owner, &Device, &Id)
                            .await
                            .unwrap()
                            .Offer
                    })
                    .await;
                    // The first file comes over the direct connection.
                    Host.ReportTransfer(
                        &Owner,
                        &Device,
                        &Id,
                        &Report(None, Some(&Offered.Endpoints[0]), false),
                    )
                    .await
                    .unwrap();
                    Host.AcknowledgeTransferChunk(&Owner, &Device, &Id, 0, 0, &Receipt(&Files[0]))
                        .await
                        .unwrap();
                    *Reached.lock().unwrap() = Some(Host.GetTransfer(&Owner, &Id).await.unwrap());
                    // Then the connection breaks.
                    Host.ReportTransfer(&Owner, &Device, &Id, &Report(None, None, true))
                        .await
                        .unwrap();
                    Eventually(|| async {
                        let Progress = Host.TransferProgress(&Owner, &Device, &Id).await.unwrap();
                        for Chunk in &Progress.Chunks {
                            if Chunk.State == TransferChunkState::Staged {
                                let (_, Bytes) = Host
                                    .DownloadTransferChunk(
                                        &Owner,
                                        &Device,
                                        &Id,
                                        Chunk.File,
                                        Chunk.Index,
                                    )
                                    .await
                                    .unwrap();
                                assert_eq!(ArmillaryServerPorts::Digest(&Bytes), Chunk.Sha256);
                                Host.AcknowledgeTransferChunk(
                                    &Owner,
                                    &Device,
                                    &Id,
                                    Chunk.File,
                                    Chunk.Index,
                                    &Receipt(&Bytes),
                                )
                                .await
                                .unwrap();
                            }
                        }
                        let View = Host.GetTransfer(&Owner, &Id).await.unwrap();
                        (View.DeliveredBytes == View.Bytes).then_some(())
                    })
                    .await;
                    Done(json!({"Path": "/target/pack"}))
                }
            },
        )
    };

    let (Session, Id) = Start(&Host).await;
    let Job = Ended(&Host, &Session, &Id, 30).await;
    let Outcome = Job.Outcome.unwrap();
    assert!(!Outcome.IsError, "{}", Outcome.Content);
    assert_eq!(Outcome.Content["Path"], "/target/pack");

    // Both ends got the same ticket and key for the direct attempt.
    let Directs = Directs.lock().unwrap().clone();
    assert_eq!(Directs.len(), 2);
    assert_eq!(Directs[0], Directs[1]);
    assert!(
        Directs[0]["Ticket"]
            .as_str()
            .is_some_and(|Ticket| Ticket.len() >= 32)
    );
    assert_eq!(Directs[0]["Key"].as_str().unwrap().len(), 64);
    // The record named the address while the connection held.
    let Reached = Reached.lock().unwrap().clone().unwrap();
    assert_eq!(Reached.Mode, TransferMode::Direct);
    assert_eq!(Reached.Endpoint.as_deref(), Some("192.0.2.7:7100"));
    // The relay carried only the chunk the direct connection had not.
    assert_eq!(*Uploaded.lock().unwrap(), [(1, 0)]);
    let View = Host.GetTransfer(&Owner, &Id).await.unwrap();
    assert_eq!(View.State, TransferState::Completed);
    assert_eq!(View.Mode, TransferMode::Relay);
    assert_eq!(View.Endpoint, None);
    assert_eq!(View.DeliveredBytes, View.Bytes);
    assert!(!Staging(Dir.path(), &Id).exists());
    Host.Stop().await;
    SourceServer.abort();
    TargetServer.abort();
    Server.abort();
}

#[tokio::test]
async fn AFileWhoseDigestDiffersFromTheManifestFailsTheTransfer() {
    let Dir = tempfile::tempdir().unwrap();
    let (Endpoint, Server) = Model().await;
    let Host = Open(Dir.path(), 20 << 30, Some(&Endpoint)).await;
    let Source = Join(&Host, "source").await;
    let Target = Join(&Host, "target").await;
    let (Files, Sent, Received) = Pack();

    let SourceServer = {
        let (Host, Device, Files) = (Host.clone(), Source.clone(), Files.clone());
        Serve(
            Host.clone(),
            Source.clone(),
            Host.DeviceCalls(&Owner, &Source, Some("source"))
                .await
                .unwrap(),
            Sent,
            move |Arguments| {
                let (Host, Device, Files) = (Host.clone(), Device.clone(), Files.clone());
                async move {
                    let Id = Arguments["Transfer"].as_str().unwrap().to_owned();
                    for (File, Bytes) in Files.iter().enumerate() {
                        Host.UploadTransferChunk(
                            &Owner,
                            &Device,
                            &Id,
                            File as u64,
                            0,
                            Bytes.clone(),
                        )
                        .await
                        .unwrap();
                    }
                    Done(json!({"Sent": true}))
                }
            },
        )
    };
    let TargetServer = {
        let (Host, Device) = (Host.clone(), Target.clone());
        Serve(
            Host.clone(),
            Target.clone(),
            Host.DeviceCalls(&Owner, &Target, Some("target"))
                .await
                .unwrap(),
            Received,
            move |Arguments| {
                let (Host, Device) = (Host.clone(), Device.clone());
                async move {
                    let Id = Arguments["Transfer"].as_str().unwrap().to_owned();
                    Host.ReportTransfer(&Owner, &Device, &Id, &Report(None, None, true))
                        .await
                        .unwrap();
                    // The written file's digest differs from the manifest's:
                    // the destination does not put it in place.
                    Eventually(|| async {
                        (Host
                            .TransferProgress(&Owner, &Device, &Id)
                            .await
                            .unwrap()
                            .Chunks
                            .len()
                            == 2)
                            .then_some(())
                    })
                    .await;
                    Refused(
                        "Transfer.Mismatch",
                        "The SHA-256 of file-1 differs from the manifest",
                    )
                }
            },
        )
    };

    let (Session, Id) = Start(&Host).await;
    let Job = Ended(&Host, &Session, &Id, 30).await;
    let Outcome = Job.Outcome.unwrap();
    assert!(Outcome.IsError);
    assert_eq!(Outcome.Content["Code"], "Transfer.Mismatch");
    let View = Host.GetTransfer(&Owner, &Id).await.unwrap();
    assert_eq!(View.State, TransferState::Failed);
    // The chunks the Host staged go with the transfer.
    assert!(!Staging(Dir.path(), &Id).exists());
    assert_eq!(
        Host.UploadTransferChunk(&Owner, &Source, &Id, 0, 0, Files[0].clone())
            .await
            .unwrap_err()
            .Code,
        "Transfer.Ended"
    );
    Host.Stop().await;
    SourceServer.abort();
    TargetServer.abort();
    Server.abort();
}

#[tokio::test]
async fn AnOfflineDestinationIsAwaitedUntilTheTransferExpires() {
    let Dir = tempfile::tempdir().unwrap();
    let (Endpoint, Server) = Model().await;
    let Host = Open(Dir.path(), 20 << 30, Some(&Endpoint)).await;
    let Source = Join(&Host, "source").await;
    let Target = Join(&Host, "target").await;
    let (Files, Sent, Received) = Pack();

    // The source stages the first file and waits.
    let SourceServer = {
        let (Host, Device, Files) = (Host.clone(), Source.clone(), Files.clone());
        Serve(
            Host.clone(),
            Source.clone(),
            Host.DeviceCalls(&Owner, &Source, Some("source"))
                .await
                .unwrap(),
            Sent,
            move |Arguments| {
                let (Host, Device, Files) = (Host.clone(), Device.clone(), Files.clone());
                async move {
                    let Id = Arguments["Transfer"].as_str().unwrap().to_owned();
                    Host.UploadTransferChunk(&Owner, &Device, &Id, 0, 0, Files[0].clone())
                        .await
                        .unwrap();
                    std::future::pending::<DeviceReply>().await
                }
            },
        )
    };
    // The destination answers the preview, and goes offline once its end of
    // the transfer starts.
    let TargetServer = {
        let Host = Host.clone();
        let mut Stream = Host
            .DeviceCalls(&Owner, &Target, Some("target"))
            .await
            .unwrap();
        let Target = Target.clone();
        tokio::spawn(async move {
            while let Some(Call) = Stream.Next().await {
                match Call.Kind {
                    DeviceCallKind::Prepare => Host
                        .ReplyDeviceCall(
                            &Owner,
                            &Target,
                            &Call.Id,
                            DeviceReply {
                                Transfer: Some(Received.clone()),
                                ..Reply()
                            },
                        )
                        .await
                        .unwrap(),
                    DeviceCallKind::Run => return,
                    _ => {}
                }
            }
        })
    };

    let (Session, Id) = Start(&Host).await;
    TargetServer.await.unwrap();
    Eventually(|| async { Staging(Dir.path(), &Id).join("0-0").exists().then_some(()) }).await;
    assert_eq!(
        Host.GetTransfer(&Owner, &Id).await.unwrap().State,
        TransferState::Running
    );
    // 24 hours pass.
    let Pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(Dir.path().join("data").join("armillarium.sqlite3")),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE Transfers SET ExpiresAt='2000-01-01T00:00:00.000Z' WHERE Id=?")
        .bind(&Id)
        .execute(&Pool)
        .await
        .unwrap();
    // The Host waits a minute for a device that left with a call, then
    // looks for it until the transfer expires.
    let Job = Ended(&Host, &Session, &Id, 120).await;
    let Outcome = Job.Outcome.unwrap();
    assert!(Outcome.IsError);
    assert_eq!(Outcome.Content["Code"], "Transfer.Expired");
    let View = Host.GetTransfer(&Owner, &Id).await.unwrap();
    assert_eq!(View.State, TransferState::Expired);
    assert!(!Staging(Dir.path(), &Id).exists());
    assert_eq!(Host.Store.StagedTransferBytes().await.unwrap(), 0);
    Pool.close().await;
    Host.Stop().await;
    SourceServer.abort();
    Server.abort();
}

#[tokio::test]
async fn ConcurrentStagingSharesQuotaAndNeverChangesARecordedDigest() {
    let Dir = tempfile::tempdir().unwrap();
    let Host = Open(Dir.path(), 4, None).await;
    let Source = Join(&Host, "source").await;
    let Target = Join(&Host, "target").await;
    Create(
        &Host,
        "quota",
        &Source,
        &Target,
        &[b"one!", b"two!"],
        TransferMode::Relay,
        24,
    )
    .await;
    let Upload =
        |File, Bytes: Vec<u8>| Host.UploadTransferChunk(&Owner, &Source, "quota", File, 0, Bytes);
    let (First, Second) = tokio::join!(Upload(0, b"one!".to_vec()), Upload(1, b"two!".to_vec()));
    let (File, Content) = match (First, Second) {
        (Ok(_), Err(Error)) if Error.Code == "Transfer.QuotaFull" => (0, b"one!"),
        (Err(Error), Ok(_)) if Error.Code == "Transfer.QuotaFull" => (1, b"two!"),
        _ => panic!("exactly one upload must fit"),
    };
    assert_eq!(Host.Store.StagedTransferBytes().await.unwrap(), 4);
    let Error = Upload(File, b"bad!".to_vec()).await.unwrap_err();
    assert_eq!(Error.Code, "Transfer.Mismatch");
    let (Staged, Bytes) = Host
        .DownloadTransferChunk(&Owner, &Target, "quota", File, 0)
        .await
        .unwrap();
    assert_eq!(Bytes, Content);
    assert_eq!(Staged.Sha256, ArmillaryServerPorts::Digest(Content));
    Host.Stop().await;
}

#[tokio::test]
async fn OnlyOppositeEndsOfOneHostMeetAndEitherEndCanLeave() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let A = tempfile::tempdir().unwrap();
    let B = tempfile::tempdir().unwrap();
    let First = Open(A.path(), 1024, None).await;
    let Second = Open(B.path(), 1024, None).await;
    let mut Devices = vec![];
    for Host in [&First, &Second] {
        let From = Join(Host, "from").await;
        let To = Join(Host, "to").await;
        Create(
            Host,
            "same",
            &From,
            &To,
            &[b"file"],
            TransferMode::Direct,
            24,
        )
        .await;
        Devices.push((From, To));
    }
    async fn Enter(
        Host: &Arc<Host>,
        Device: &str,
    ) -> (tokio::io::DuplexStream, tokio::task::JoinHandle<()>) {
        let Side = Host.PrepareBridge(&Owner, Device, "same").await.unwrap();
        let (Client, Server) = tokio::io::duplex(64);
        let RelayHost = Host.clone();
        (
            Client,
            tokio::spawn(async move { RelayHost.Bridge(Side, Box::new(Server)).await }),
        )
    }
    let (mut Source, Waiting) = Enter(&First, &Devices[0].0).await;
    let (mut Other, Disjoint) = Enter(&Second, &Devices[1].1).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(100), Other.read_u8())
            .await
            .is_err()
    );
    let (mut Destination, Connected) = Enter(&First, &Devices[0].1).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        assert_eq!(Source.read_u8().await.unwrap(), b'!');
        assert_eq!(Destination.read_u8().await.unwrap(), b'!');
        Source.write_all(b"T").await.unwrap();
        assert_eq!(Destination.read_u8().await.unwrap(), b'T');
        Connected.abort();
        Waiting.await.unwrap();
        assert!(Source.read_u8().await.is_err());
        assert!(Destination.read_u8().await.is_err());
        Second.Stop().await;
        Disjoint.await.unwrap();
        assert!(Other.read_u8().await.is_err());
    })
    .await
    .unwrap();
    First.Stop().await;
}
