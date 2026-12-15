use super::*;

const VideoModel: &str = "dreamina-seedance-2-5-260628";

async fn ConfigureVideo(Host: &Host, Base: &str, Gemini: bool) {
    Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Instances",0,json!({"Id":"seed","Revision":1,"Driver":if Gemini {"Gemini"}else{"Seed"},"Endpoint":if Gemini {Base.to_owned()}else{format!("{Base}/api/v3")},"ResourceGroup":"cloud","MaxConcurrency":2,"Parameters":{"ContextMeter":"Utf8Estimate"}})).await.unwrap();
    Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Capabilities",0,json!({"Id":"Video.Generate","Revision":1,"Version":"1.0.0","Streaming":false,"SideEffect":"None","InputSchema":{"type":"object"},"ParametersSchema":{"type":"object"},"OutputSchema":{"type":"object"}})).await.unwrap();
    Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "CapabilityBindings",0,json!({"Id":"clip","Revision":1,"Instance":{"Id":"seed"},"Capability":{"Id":"Video.Generate"},"Model":if Gemini {"gemini-omni-1.2-flash"}else{VideoModel},"TimeoutSeconds":20,"MaxOutputBytes":4096,"Parameters":{}})).await.unwrap();
    let mut Recipe = Host.Config("Recipes", "Agent", 1).await.unwrap();
    Recipe["Revision"] = json!(2);
    Recipe["CapabilityBindings"]["clip"] = json!({"Id":"clip"});
    Host.PublishConfig(
        &ArmillaryServerCore::Caller::LocalOwner,
        "Recipes",
        1,
        Recipe,
    )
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
                assert_eq!(Body["model"],VideoModel);
                assert_eq!(Body["ratio"],"16:9");
                if Body["content"][0]["text"]=="lost" {
                    (StatusCode::OK,"{").into_response()
                } else {Json(json!({"id":"task-safe"})).into_response()}
            }
        }))
        .route("/api/v3/contents/generations/tasks/task-safe",get(move ||{
            let Url=VideoUrl.clone();
            async move{Json(json!({"id":"task-safe","status":"succeeded","model":VideoModel,"content":{"video_url":Url},"usage":{"completion_tokens":12345}}))}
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
    ConfigureVideo(Host, &Base, false).await;
    let Session = Fixture.Running(&Fixture.SessionAt(2).await).await;
    let Request = |Prompt: &str| CapabilityCall {
        Binding: "clip".into(),
        Input: json!({"Prompt":Prompt,"DurationSeconds":5}),
    };
    let Call = |Id: &'static str, Input: CapabilityCall| {
        let Session = &Session;
        async move { Host.Tooling.Capabilities.Call(Session, Id, &Input).await }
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
    RestartVideo(false).await;
}
#[tokio::test]
async fn GeminiInteractionIsAdoptedByAReopenedHost() {
    RestartVideo(true).await;
}
async fn RestartVideo(Gemini: bool) {
    use ArmillaryServerCore::Caller::LocalOwner;
    use axum::routing::get;
    use base64::{Engine, engine::general_purpose::STANDARD};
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
    let App = if Gemini {
        Router::new().route("/v1beta/interactions",post(move |Json(Body):Json<Value>| {
            assert_eq!(Body["model"],"gemini-omni-1.2-flash");
            assert_eq!(Body["input"][0]["text"],"waves");
            assert_eq!(Body["store"],true);
            Created.fetch_add(1,Ordering::SeqCst);
            async {Json(json!({"id":"task-restart","status":"in_progress"}))}
        })).route("/v1beta/interactions/task-restart", get(move ||{
            let Interaction=if Finished.load(Ordering::SeqCst){
                json!({"id":"task-restart","status":"completed","usage":{"total_input_tokens":1,"total_output_tokens":900},
                    "steps":[{"type":"model_output","content":[{"type":"video","data":STANDARD.encode(include_bytes!("../fixtures/seedClip.mp4"))}]}]})
            }else{
                Observed.notify_one();
                json!({"id":"task-restart","status":"in_progress"})
            };
            async move {Json(Interaction)}
        }).delete(||async{StatusCode::NO_CONTENT}))
    } else {
        Router::new().route("/api/v3/contents/generations/tasks", post(move || {
        Created.fetch_add(1, Ordering::SeqCst);
        async { Json(json!({"id":"task-restart"})) }
    })).route("/api/v3/contents/generations/tasks/task-restart", get(move || {
        let Result = if Finished.load(Ordering::SeqCst) {
            json!({"id":"task-restart","model":VideoModel,"status":"succeeded","content":{"video_url":Url},"usage":{"completion_tokens":900}})
        } else {
            Observed.notify_one();
            json!({"id":"task-restart","model":VideoModel,"status":"running"})
        };
        async move { Json(Result) }
    })).route("/clip.mp4", get(|| async { include_bytes!("../fixtures/seedClip.mp4").as_slice() }))
    };
    let Server = tokio::spawn(async move { axum::serve(Listener, App).await.unwrap() });
    ConfigureVideo(&Fixture.Host, &Base, Gemini).await;
    if Gemini {
        for (Metric, Rate, Exclude) in [
            ("Input", "0.001", vec![]),
            ("Output", "0.002", vec!["VideoOutputTokens"]),
            ("VideoOutputTokens", "0.003", vec![]),
        ] {
            let Price = json!({"Id":Metric,"Revision":1,"Instance":{"Id":"seed"},"Metric":Metric,
                "Unit":"Token","Currency":"USD","PricePerUnit":Rate,"EffectiveFromUnixMs":0,"ExcludeMetrics":Exclude});
            Fixture.Host.Store.PublishGatewayConfiguration(&serde_json::from_value(
                json!({"OperationId":Metric,"ExpectedRevision":0,"Configuration":{"Kind":"Prices","Value":Price}})
            ).unwrap()).await.unwrap();
        }
    }
    let Session = Fixture.SessionAt(2).await.SessionId;
    let Request = json!({"Tool":"StartJob","Arguments":{"Kind":"Capability","Input":{"Binding":"clip","Input":{"Prompt":"waves","DurationSeconds":5}}}});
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
        ArmillaryServerCore::HostExtensions {
            CapabilityDrivers: vec![Arc::new(Custom)],
            ..ArmillaryServerCore::HostExtensions::New(ArmillaryServerOrchestration::Executors())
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
                assert_eq!(
                    if Gemini {
                        &Output.Usage["total_output_tokens"]
                    } else {
                        &Output.Usage["Provider"]["completion_tokens"]
                    },
                    900
                );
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
    if Gemini {
        let Page=Reopened.Store.GatewayUsage(&serde_json::from_value(json!({
            "FromUnixMs":0,"UntilUnixMs":9007199254740991_u64,"Limit":100,"InstanceId":"seed"
        })).unwrap()).await.unwrap();
        assert_eq!(Page.Items.len(), 1);
        let Cost = &Page.Items[0].Attempt.Costs.as_ref().unwrap()[0];
        assert_eq!(Cost.Provenance, "Estimated");
        assert_eq!(Cost.Amount.as_deref(), Some("2.701"));
    }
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
            assert_eq!(Body["size"],"1280x720");
            assert_eq!(Body["output_format"],"png");
            let Original=Body["image"][0].as_str().unwrap().strip_prefix("data:image/png;base64,").unwrap();
            Json(json!({"data":[{"b64_json":if Body["prompt"]=="invalid"{"broken!"}else{Original}}],"usage":{"generated_images":1}}))
        }
    }));
    let Server = tokio::spawn(async move { axum::serve(Listener, App).await.unwrap() });
    let Host = &Fixture.Host;
    Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Instances",0,json!({"Id":"seed","Revision":1,"Driver":"Seed","Endpoint":Endpoint,"ResourceGroup":"cloud","MaxConcurrency":1,"Parameters":{"ContextMeter":"Utf8Estimate"}})).await.unwrap();
    Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "Capabilities",0,json!({"Id":"Image.Generate","Revision":1,"Version":"1.0.0","Streaming":false,"SideEffect":"None","InputSchema":{"type":"object"},"OutputSchema":{"type":"object"},"ParametersSchema":{"type":"object"}})).await.unwrap();
    let Model = "dola-seedream-5-5-261028";
    Host.PublishConfig(&ArmillaryServerCore::Caller::LocalOwner, "CapabilityBindings",0,json!({"Id":"Image","Revision":1,"Instance":{"Id":"seed"},"Capability":{"Id":"Image.Generate"},"Model":Model,"TimeoutSeconds":20,"MaxOutputBytes":65536,"Parameters":{}})).await.unwrap();
    let mut Recipe = Host.Config("Recipes", "Agent", 1).await.unwrap();
    Recipe["Revision"] = json!(2);
    Recipe["CapabilityBindings"]["image"] = json!({"Id":"Image"});
    Host.PublishConfig(
        &ArmillaryServerCore::Caller::LocalOwner,
        "Recipes",
        1,
        Recipe,
    )
    .await
    .unwrap();
    let Session = Fixture.Running(&Fixture.SessionAt(2).await).await;
    let Png = include_bytes!("../fixtures/seedImage.png");
    let Reference = Host
        .ImportSessionAttachment(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session.SessionId,
            Png.to_vec(),
        )
        .await
        .unwrap();
    let Edit = CapabilityCall {
        Binding: "image".into(),
        Input: json!({"Prompt":"Edit","References":[Reference.Id],"Size":"1280x720","Background":"transparent"}),
    };
    let ForeignSession = Fixture.SessionAt(2).await;
    let Foreign = Host
        .ImportSessionAttachment(
            &ArmillaryServerCore::Caller::LocalOwner,
            &ForeignSession.SessionId,
            Png.to_vec(),
        )
        .await
        .unwrap();
    for Changes in [
        json!({"References":[Foreign.Id]}),
        json!({"References":(0..11).map(|N|format!("ref-{N}")).collect::<Vec<_>>()}),
        json!({"Format":"jpeg"}),
    ] {
        let mut Invalid = Edit.clone();
        Invalid
            .Input
            .as_object_mut()
            .unwrap()
            .extend(Changes.as_object().unwrap().clone());
        assert!(
            Host.Tooling
                .Capabilities
                .Call(&Session, "bad-reference", &Invalid)
                .await
                .is_err()
        );
    }
    assert_eq!(Requests.load(Ordering::SeqCst), 0);
    let Inst = json!({"Id":"seed"});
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
    let Directory = Host.Configuration.Services().await.unwrap();
    assert!(
        Directory
            .SpecializedInference
            .Items
            .iter()
            .any(|Item| Item.Id == "seed")
    );
    assert!(
        !Directory
            .LanguageModels
            .Items
            .iter()
            .any(|Item| Item.Id == "seed")
    );
    // One small output plus the published reference rate costs 0.031, over the quota.
    // The negotiated reference rate brings that same edit to 0.028.
    for (Metric, Rate) in [
        ("ImageOutputSmall", "0.023"),
        ("ImageOutputMedium", "0.035"),
        ("ImageOutputLarge", "0.079"),
        ("ImageInput", "0.005"),
    ] {
        if Metric == "ImageInput" {
            assert!(
                Host.Tooling
                    .Capabilities
                    .Call(&Session, "above-limit-at-list-price", &Edit)
                    .await
                    .is_err()
            );
            assert_eq!(Requests.load(Ordering::SeqCst), 0);
        }
        Publish(Metric,json!({"Kind":"Prices","Value":{"Id":Metric,"Revision":1,"Instance":Inst,"Model":Model,"Metric":Metric,"Unit":"Image","Currency":"USD","PricePerUnit":Rate,"EffectiveFromUnixMs":0}})).await;
    }
    let Result = Host
        .Tooling
        .Capabilities
        .Call(&Session, "paid", &Edit)
        .await
        .unwrap();
    let Replay = Host
        .Tooling
        .Capabilities
        .Call(&Session, "paid", &Edit)
        .await
        .unwrap();
    assert_eq!(Result.Artifacts, Replay.Artifacts);
    let Artifact = &Result.Artifacts.as_ref().unwrap()[0];
    assert_eq!(Artifact.Owner.Id, Session.SessionId);
    assert_eq!(Artifact.Sha256, Reference.Sha256);
    assert_ne!(Artifact.Id, Reference.Id);
    assert_eq!(Result.Usage["Images"]["ImageOutputSmall"], 1);
    assert_eq!(Result.Usage["Images"]["ImageInput"], 1);
    assert!(
        Host.Tooling
            .Capabilities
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
    let Id = ArmillaryServerPorts::Gateway::Ledger::CapabilityCallId(&Owner, "paid");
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
    Invalid.Input["Prompt"] = json!("invalid");
    assert_eq!(
        Host.Tooling
            .Capabilities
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
