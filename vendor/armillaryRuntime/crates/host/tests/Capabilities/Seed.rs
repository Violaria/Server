use super::*;

const VideoModel: &str = "dreamina-seedance-2-5-260628";

async fn ConfigureVideo(Host: &Host, Base: &str) {
    Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, "Instances",0,json!({"Id":"seed","Revision":1,"Driver":"Seed","Endpoint":format!("{Base}/api/v3"),"ResourceGroup":"cloud","MaxConcurrency":2,"Parameters":{"contextMeter":"Utf8Estimate"}})).await.unwrap();
    Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, "Capabilities",0,json!({"Id":"Video.Generate","Revision":1,"Version":"1.0.0","Streaming":false,"SideEffect":"None","InputSchema":{"type":"object"},"ParametersSchema":{"type":"object"},"OutputSchema":{"type":"object"}})).await.unwrap();
    Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, "CapabilityBindings",0,json!({"Id":"clip","Revision":1,"Instance":{"Id":"seed","Revision":1},"Driver":"Seed-Video","Capability":{"Id":"Video.Generate","Revision":1},"Model":VideoModel,"TimeoutSeconds":20,"MaxOutputBytes":4096,"Parameters":{}})).await.unwrap();
    let mut Recipe = Host.Config("Recipes", "Agent", 1).await.unwrap();
    Recipe["Revision"] = json!(2);
    Recipe["CapabilityBindings"]["clip"] = json!({"Id":"clip","Revision":1});
    Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, "Recipes", 1, Recipe)
        .await
        .unwrap();
}

#[tokio::test]
async fn SeedMediaRetainsItsAttemptAfterDownloadFailureAndNeverResubmits() {
    use axum::routing::get;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let Fixture = Fixture::New().await;
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Base = format!("http://{}", Listener.local_addr().unwrap());
    let Submissions = Arc::new(AtomicUsize::new(0));
    let Created = Submissions.clone();
    let Downloads = Arc::new(AtomicUsize::new(0));
    let Served = Downloads.clone();
    let VideoUrl = format!("{Base}/clip.mp4");
    let App=Router::new()
        .route("/api/v3/contents/generations/tasks",post(move |Json(Body):Json<Value>|{
            Created.fetch_add(1,Ordering::SeqCst);
            async move {
                assert_eq!(Body["Model"],VideoModel);
                assert_eq!(Body["ratio"],"16:9");
                if Body["Content"][0]["Text"]=="lost" {
                    (StatusCode::OK,"{").into_response()
                } else {Json(json!({"Id":"task-safe"})).into_response()}
            }
        }))
        .route("/api/v3/contents/generations/tasks/task-safe",get(move ||{
            let Url=VideoUrl.clone();
            async move{Json(json!({"Id":"task-safe","Status":"succeeded","Model":VideoModel,"Content":{"video_url":Url},"Usage":{"completion_tokens":12345}}))}
        }))
        .route("/clip.mp4",get(move |Headers:axum::http::HeaderMap|{
            let Index=Served.fetch_add(1,Ordering::SeqCst);
            async move{
                assert!(!Headers.contains_key(header::AUTHORIZATION));
                if Index==0 {(StatusCode::FORBIDDEN,"Expired").into_response()}
                else {include_bytes!("../fixtures/seedClip.mp4").as_slice().into_response()}
            }
        }));
    let Server = tokio::spawn(async move {
        axum::serve(Listener, App).await.unwrap();
    });
    let Host = &Fixture.Host;
    ConfigureVideo(Host, &Base).await;
    let Session = Fixture.Running(&Fixture.SessionAt(2).await).await;
    let Request = |Prompt: &str| CapabilityCall {
        Binding: "clip".into(),
        Input: json!({"Prompt":Prompt,"durationSeconds":5}),
    };
    let Call = |Id: &'static str, Input: CapabilityCall| {
        let Session = &Session;
        async move { Host.Capabilities.Call(Session, Id, &Input).await }
    };
    assert_eq!(
        Call("video", Request("waves")).await.unwrap_err().Code,
        "Capability.Download"
    );
    Host.Store
        .RecoverGatewayAttempts(chrono::Utc::now().timestamp_millis() as u64)
        .await
        .unwrap();
    let Result = Call("video", Request("waves")).await.unwrap();
    let Replay = Call("video", Request("waves")).await.unwrap();
    assert_eq!(Result.Artifacts, Replay.Artifacts);
    assert_eq!(Result.Usage["Provider"]["completion_tokens"], 12345);
    assert_eq!(Submissions.load(Ordering::SeqCst), 1);
    assert_eq!(Downloads.load(Ordering::SeqCst), 2);
    assert!(Call("Unknown", Request("lost")).await.is_err());
    assert_eq!(
        Call("Unknown", Request("lost")).await.unwrap_err().Code,
        "Gateway.ReconcileRequired"
    );
    assert_eq!(Submissions.load(Ordering::SeqCst), 2);
    Server.abort();
    Host.Stop().await;
}

#[tokio::test]
async fn SeedVideoJobIsAdoptedByAReopenedHost() {
    use ArmillaryHost::Caller::LocalOwner;
    use axum::routing::get;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let Fixture = Fixture::New().await;
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Base = format!("http://{}", Listener.local_addr().unwrap());
    let Submissions = Arc::new(AtomicUsize::new(0));
    let Created = Submissions.clone();
    let Polled = Arc::new(tokio::sync::Notify::new());
    let Observed = Polled.clone();
    let Ready = Arc::new(AtomicBool::new(false));
    let Finished = Ready.clone();
    let Url = format!("{Base}/clip.mp4");
    let App = Router::new().route("/api/v3/contents/generations/tasks", post(move || {
        Created.fetch_add(1, Ordering::SeqCst);
        async { Json(json!({"Id":"task-restart"})) }
    })).route("/api/v3/contents/generations/tasks/task-restart", get(move || {
        let Result = if Finished.load(Ordering::SeqCst) {
            json!({"Id":"task-restart","Model":VideoModel,"Status":"succeeded","Content":{"video_url":Url},"Usage":{"completion_tokens":900}})
        } else {
            Observed.notify_one();
            json!({"Id":"task-restart","Model":VideoModel,"Status":"Running"})
        };
        async move { Json(Result) }
    })).route("/clip.mp4", get(|| async { include_bytes!("../fixtures/seedClip.mp4").as_slice() }));
    let Server = tokio::spawn(async move { axum::serve(Listener, App).await.unwrap() });
    ConfigureVideo(&Fixture.Host, &Base).await;
    let Session = Fixture.SessionAt(2).await.SessionId;
    let Request = json!({"Tool":"StartJob","Arguments":{"Kind":"Capability","Input":{"Binding":"clip","Input":{"Prompt":"waves","durationSeconds":5}}}});
    Fixture
        .Host
        .StartRun(
            &LocalOwner,
            &Session,
            &Id(),
            serde_json::from_value(json!({"Input":Request.to_string()})).unwrap(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let Snapshot = Fixture.Host.Snapshot(&LocalOwner, &Session).await.unwrap();
            if let Some(Approval) = Snapshot["Approvals"]
                .as_array()
                .unwrap()
                .iter()
                .find(|Item| Item["Status"] == "Pending")
            {
                Fixture
                    .Host
                    .DecidePreparedApproval(
                        &LocalOwner,
                        Approval["Id"].as_str().unwrap(),
                        "Approve",
                        Approval["Preview"]["Digest"].as_str(),
                    )
                    .await
                    .unwrap();
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Polled.notified().await;
    })
    .await
    .expect("the original Host must checkpoint and poll the remote task");
    let Job = Fixture
        .Host
        .Jobs(&LocalOwner, &Session, None)
        .await
        .unwrap()
        .Items
        .remove(0);
    // Take a consistent snapshot while the upstream task is still running.
    let Data = Fixture._Dir.path().join("interrupted");
    Fixture.Host.Store.Backup(&Data).await.unwrap();
    Fixture.Host.Stop().await;
    Ready.store(true, Ordering::SeqCst);
    let Reopened = Host::Open(
        HostConfig {
            DataDir: Data,
            ..Fixture.Host.Config.clone()
        },
        ArmillaryHost::HostExtensions {
            CapabilityDrivers: vec![Arc::new(Custom)],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let View = Reopened.Job(&LocalOwner, &Session, &Job.Id).await.unwrap();
            if View.Summary.State == JobState::Completed {
                let Output: CapabilityResult =
                    serde_json::from_value(View.Outcome.unwrap().Content).unwrap();
                assert_eq!(Output.Artifacts.unwrap().len(), 1);
                assert_eq!(Output.Usage["Provider"]["completion_tokens"], 900);
                break;
            }
            assert!(
                matches!(View.Summary.State, JobState::Running | JobState::Queued),
                "{:?}: {:?}",
                View.Summary.State,
                View.Error
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the reopened Host must finish the original Job");
    assert_eq!(Submissions.load(Ordering::SeqCst), 1);
    Reopened.Stop().await;
    Server.abort();
}

#[tokio::test]
async fn SeedImageEditChargesTheReferenceAndOutputTierOnce() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let Fixture = Fixture::New().await;
    let Requests = Arc::new(AtomicUsize::new(0));
    let Seen = Requests.clone();
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Endpoint = format!("http://{}/api/v3", Listener.local_addr().unwrap());
    let App=Router::new().route("/api/v3/images/generations",post(move |Json(Body):Json<Value>| {
        Seen.fetch_add(1,Ordering::SeqCst);
        async move {
            assert_eq!(Body["background"],"transparent");
            assert_eq!(Body["Size"],"1280x720");
            assert_eq!(Body["output_format"],"png");
            let Original=Body["image"][0].as_str().unwrap().strip_prefix("data:image/png;base64,").unwrap();
            Json(json!({"Data":[{"b64_json":if Body["Prompt"]=="invalid"{"broken!"}else{Original}}],"Usage":{"generated_images":1}}))
        }
    }));
    let Server = tokio::spawn(async move { axum::serve(Listener, App).await.unwrap() });
    let Host = &Fixture.Host;
    Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, "Instances",0,json!({"Id":"seed","Revision":1,"Driver":"Seed","Endpoint":Endpoint,"ResourceGroup":"cloud","MaxConcurrency":1,"Parameters":{"contextMeter":"Utf8Estimate"}})).await.unwrap();
    Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, "Capabilities",0,json!({"Id":"Image.Generate","Revision":1,"Version":"1.0.0","Streaming":false,"SideEffect":"None","InputSchema":{"type":"object"},"OutputSchema":{"type":"object"},"ParametersSchema":{"type":"object"}})).await.unwrap();
    let Model = "dola-seedream-5-5-261028";
    Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, "CapabilityBindings",0,json!({"Id":"Image","Revision":1,"Instance":{"Id":"seed","Revision":1},"Driver":"Seed-Images","Capability":{"Id":"Image.Generate","Revision":1},"Model":Model,"TimeoutSeconds":20,"MaxOutputBytes":65536,"Parameters":{}})).await.unwrap();
    let mut Recipe = Host.Config("Recipes", "Agent", 1).await.unwrap();
    Recipe["Revision"] = json!(2);
    Recipe["CapabilityBindings"]["image"] = json!({"Id":"Image","Revision":1});
    Host.PublishConfig(&ArmillaryHost::Caller::LocalOwner, "Recipes", 1, Recipe)
        .await
        .unwrap();
    let Session = Fixture.Running(&Fixture.SessionAt(2).await).await;
    let Png = include_bytes!("../fixtures/seedImage.png");
    let Reference = Host
        .ImportSessionAttachment(
            &ArmillaryHost::Caller::LocalOwner,
            &Session.SessionId,
            Png.to_vec(),
        )
        .await
        .unwrap();
    let Edit = CapabilityCall {
        Binding: "Image".into(),
        Input: json!({"Prompt":"Edit","references":[Reference.Id],"Size":"1280x720","background":"transparent"}),
    };
    let ForeignSession = Fixture.SessionAt(2).await;
    let Foreign = Host
        .ImportSessionAttachment(
            &ArmillaryHost::Caller::LocalOwner,
            &ForeignSession.SessionId,
            Png.to_vec(),
        )
        .await
        .unwrap();
    for Changes in [
        json!({"references":[Foreign.Id]}),
        json!({"references":(0..11).map(|N|format!("ref-{N}")).collect::<Vec<_>>()}),
        json!({"Format":"jpeg"}),
    ] {
        let mut Invalid = Edit.clone();
        Invalid
            .Input
            .as_object_mut()
            .unwrap()
            .extend(Changes.as_object().unwrap().clone());
        assert!(
            Host.Capabilities
                .Call(&Session, "bad-reference", &Invalid)
                .await
                .is_err()
        );
    }
    assert_eq!(Requests.load(Ordering::SeqCst), 0);
    let Inst = json!({"Id":"seed","Revision":1});
    let Quota = json!({"Kind":"Quotas","Value":{"Id":"image-cost","Revision":1,"Enabled":true,"Scope":{"Kind":"Consumer","Consumer":"Deferent.Capability"},"Limits":[{"Id":"usd","Metric":"Cost","Unit":"Currency","Currency":"USD","Limit":"0.030","PeriodSeconds":86400,"PeriodAnchorUnixMs":0,"TimeZone":"UTC"}]}});
    let Publish = |Id: &'static str, Value: Value| async move {
        Host.Store
            .PublishGatewayConfiguration(
                &serde_json::from_value(
                    json!({"OperationId":Id,"ExpectedRevision":0,"Configuration":Value}),
                )
                .unwrap(),
            )
            .await
            .unwrap();
    };
    Publish("Quota", Quota.clone()).await;
    for (Metric, Rate) in [
        ("imageOutputSmall", "0.020"),
        ("imageOutputMedium", "0.035"),
        ("imageOutputLarge", "0.079"),
        ("ImageInput", "0.008"),
    ] {
        if Metric == "ImageInput" {
            assert!(
                Host.Capabilities
                    .Call(&Session, "unpriced", &Edit)
                    .await
                    .is_err()
            );
            assert_eq!(Requests.load(Ordering::SeqCst), 0);
        }
        Publish(Metric,json!({"Kind":"Prices","Value":{"Id":Metric,"Revision":1,"Instance":Inst,"Model":Model,"Metric":Metric,"Unit":"Image","Currency":"USD","PricePerUnit":Rate,"EffectiveFromUnixMs":0}})).await;
    }
    let Result = Host
        .Capabilities
        .Call(&Session, "paid", &Edit)
        .await
        .unwrap();
    let Replay = Host
        .Capabilities
        .Call(&Session, "paid", &Edit)
        .await
        .unwrap();
    assert_eq!(Result.Artifacts, Replay.Artifacts);
    let Artifact = &Result.Artifacts.as_ref().unwrap()[0];
    assert_eq!(Artifact.Owner.Id, Session.SessionId);
    assert_eq!(Artifact.Sha256, Reference.Sha256);
    assert_ne!(Artifact.Id, Reference.Id);
    assert_eq!(Result.Usage["Images"]["imageOutputSmall"], 1);
    assert_eq!(Result.Usage["Images"]["imageInput"], 1);
    assert!(
        Host.Capabilities
            .Call(&Session, "over-budget", &Edit)
            .await
            .is_err()
    );
    assert_eq!(Requests.load(Ordering::SeqCst), 1);
    let Owner = GatewayCallOwner::Run(GatewayRunOwner {
        Kind: "Run".into(),
        SessionId: Session.SessionId.clone(),
        RunId: Session.RunId.clone(),
        AgentExecutionId: None,
    });
    let Id = ArmillaryCore::Gateway::Ledger::CapabilityCallId(&Owner, "paid");
    let Attempt = Host.Store.GatewayAttempt(&format!("{Id}:1")).await.unwrap();
    assert_eq!(Attempt.Costs.unwrap()[0].Amount.as_deref(), Some("0.028"));
    let mut Raised = Quota;
    Raised["Value"]["Limits"][0]["Limit"] = json!("1");
    Raised["Value"]["Revision"] = json!(2);
    Host.Store
        .PublishGatewayConfiguration(
            &serde_json::from_value(
                json!({"OperationId":"raise-quota","Configuration":Raised,"ExpectedRevision":1}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let mut Invalid = Edit.clone();
    Invalid.Input["Prompt"] = json!("Invalid");
    assert_eq!(
        Host.Capabilities
            .Call(&Session, "bad-output", &Invalid)
            .await
            .unwrap_err()
            .Code,
        "Capability.Output"
    );
    assert_eq!(Requests.load(Ordering::SeqCst), 2);
    Server.abort();
    Host.Stop().await;
}
