use super::*;

const VIDEO_MODEL: &str = "dreamina-seedance-2-5-260628";

async fn configureVideo(host: &Host, base: &str) {
    host.publishConfig(&armillaryHost::Caller::LocalOwner, "instances",0,json!({"id":"seed","revision":1,"driver":"Seed","endpoint":format!("{base}/api/v3"),"resourceGroup":"cloud","maxConcurrency":2,"parameters":{"contextMeter":"utf8Estimate"}})).await.unwrap();
    host.publishConfig(&armillaryHost::Caller::LocalOwner, "capabilities",0,json!({"id":"video.generate","revision":1,"version":"1.0.0","streaming":false,"sideEffect":"none","inputSchema":{"type":"object"},"parametersSchema":{"type":"object"},"outputSchema":{"type":"object"}})).await.unwrap();
    host.publishConfig(&armillaryHost::Caller::LocalOwner, "capabilityBindings",0,json!({"id":"clip","revision":1,"instance":{"id":"seed","revision":1},"driver":"Seed-Video","capability":{"id":"video.generate","revision":1},"model":VIDEO_MODEL,"timeoutSeconds":20,"maxOutputBytes":4096,"parameters":{}})).await.unwrap();
    let mut recipe = host.config("recipes", "agent", 1).await.unwrap();
    recipe["revision"] = json!(2);
    recipe["capabilityBindings"]["clip"] = json!({"id":"clip","revision":1});
    host.publishConfig(&armillaryHost::Caller::LocalOwner, "recipes", 1, recipe).await.unwrap();
}

#[tokio::test]
async fn seedMediaRetainsItsAttemptAfterDownloadFailureAndNeverResubmits() {
    use axum::routing::get;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let fixture = Fixture::new().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let submissions = Arc::new(AtomicUsize::new(0));
    let created = submissions.clone();
    let downloads = Arc::new(AtomicUsize::new(0));
    let served = downloads.clone();
    let videoUrl = format!("{base}/clip.mp4");
    let app=Router::new()
        .route("/api/v3/contents/generations/tasks",post(move |Json(body):Json<Value>|{
            created.fetch_add(1,Ordering::SeqCst);
            async move {
                assert_eq!(body["model"],VIDEO_MODEL);
                assert_eq!(body["ratio"],"16:9");
                if body["content"][0]["text"]=="lost" {
                    (StatusCode::OK,"{").into_response()
                } else {Json(json!({"id":"task-safe"})).into_response()}
            }
        }))
        .route("/api/v3/contents/generations/tasks/task-safe",get(move ||{
            let url=videoUrl.clone();
            async move{Json(json!({"id":"task-safe","status":"succeeded","model":VIDEO_MODEL,"content":{"video_url":url},"usage":{"completion_tokens":12345}}))}
        }))
        .route("/clip.mp4",get(move |headers:axum::http::HeaderMap|{
            let index=served.fetch_add(1,Ordering::SeqCst);
            async move{
                assert!(!headers.contains_key(header::AUTHORIZATION));
                if index==0 {(StatusCode::FORBIDDEN,"expired").into_response()}
                else {include_bytes!("../fixtures/seedClip.mp4").as_slice().into_response()}
            }
        }));
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let host = &fixture.host;
    configureVideo(host, &base).await;
    let session = fixture.running(&fixture.sessionAt(2).await).await;
    let request = |prompt: &str| CapabilityCall {
        binding: "clip".into(),
        input: json!({"prompt":prompt,"durationSeconds":5}),
    };
    let call = |id: &'static str, input: CapabilityCall| {
        let session = &session;
        async move { host.capabilities.call(session, id, &input).await }
    };
    assert_eq!(
        call("video", request("waves")).await.unwrap_err().code,
        "capability.download"
    );
    host.store
        .recoverGatewayAttempts(chrono::Utc::now().timestamp_millis() as u64)
        .await
        .unwrap();
    let result = call("video", request("waves")).await.unwrap();
    let replay = call("video", request("waves")).await.unwrap();
    assert_eq!(result.artifacts, replay.artifacts);
    assert_eq!(result.usage["provider"]["completion_tokens"], 12345);
    assert_eq!(submissions.load(Ordering::SeqCst), 1);
    assert_eq!(downloads.load(Ordering::SeqCst), 2);
    assert!(call("unknown", request("lost")).await.is_err());
    assert_eq!(
        call("unknown", request("lost")).await.unwrap_err().code,
        "gateway.reconcileRequired"
    );
    assert_eq!(submissions.load(Ordering::SeqCst), 2);
    server.abort();
    host.stop().await;
}

#[tokio::test]
async fn seedVideoJobIsAdoptedByAReopenedHost() {
    use armillaryHost::Caller::LocalOwner;
    use axum::routing::get;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let fixture = Fixture::new().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let submissions = Arc::new(AtomicUsize::new(0));
    let created = submissions.clone();
    let polled = Arc::new(tokio::sync::Notify::new());
    let observed = polled.clone();
    let ready = Arc::new(AtomicBool::new(false));
    let finished = ready.clone();
    let url = format!("{base}/clip.mp4");
    let app = Router::new().route("/api/v3/contents/generations/tasks", post(move || {
        created.fetch_add(1, Ordering::SeqCst);
        async { Json(json!({"id":"task-restart"})) }
    })).route("/api/v3/contents/generations/tasks/task-restart", get(move || {
        let result = if finished.load(Ordering::SeqCst) {
            json!({"id":"task-restart","model":VIDEO_MODEL,"status":"succeeded","content":{"video_url":url},"usage":{"completion_tokens":900}})
        } else {
            observed.notify_one();
            json!({"id":"task-restart","model":VIDEO_MODEL,"status":"running"})
        };
        async move { Json(result) }
    })).route("/clip.mp4", get(|| async { include_bytes!("../fixtures/seedClip.mp4").as_slice() }));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    configureVideo(&fixture.host, &base).await;
    let session = fixture.sessionAt(2).await.sessionId;
    let request = json!({"tool":"StartJob","arguments":{"kind":"capability","input":{"binding":"clip","input":{"prompt":"waves","durationSeconds":5}}}});
    fixture
        .host
        .startRun(
            &LocalOwner,
            &session,
            &id(),
            serde_json::from_value(json!({"input":request.to_string()})).unwrap(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let snapshot = fixture.host.snapshot(&LocalOwner, &session).await.unwrap();
            if let Some(approval) = snapshot["approvals"]
                .as_array()
                .unwrap()
                .iter()
                .find(|item| item["status"] == "pending")
            {
                fixture
                    .host
                    .decidePreparedApproval(
                        &LocalOwner,
                        approval["id"].as_str().unwrap(),
                        "approve",
                        approval["preview"]["digest"].as_str(),
                    )
                    .await
                    .unwrap();
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        polled.notified().await;
    })
    .await
    .expect("the original Host must checkpoint and poll the remote task");
    let job = fixture
        .host
        .jobs(&LocalOwner, &session, None)
        .await
        .unwrap()
        .items
        .remove(0);
    // Take a consistent snapshot while the upstream task is still running.
    let data = fixture._dir.path().join("interrupted");
    fixture.host.store.backup(&data).await.unwrap();
    fixture.host.stop().await;
    ready.store(true, Ordering::SeqCst);
    let reopened = Host::open(
        HostConfig {
            dataDir: data,
            ..fixture.host.config.clone()
        },
        armillaryHost::HostExtensions {
            capabilityDrivers: vec![Arc::new(Custom)],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let view = reopened.job(&LocalOwner, &session, &job.id).await.unwrap();
            if view.summary.state == JobState::Completed {
                let output: CapabilityResult =
                    serde_json::from_value(view.outcome.unwrap().content).unwrap();
                assert_eq!(output.artifacts.unwrap().len(), 1);
                assert_eq!(output.usage["provider"]["completion_tokens"], 900);
                break;
            }
            assert!(
                matches!(view.summary.state, JobState::Running | JobState::Queued),
                "{:?}: {:?}",
                view.summary.state,
                view.error
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the reopened Host must finish the original Job");
    assert_eq!(submissions.load(Ordering::SeqCst), 1);
    reopened.stop().await;
    server.abort();
}

#[tokio::test]
async fn seedImageEditChargesTheReferenceAndOutputTierOnce() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let fixture = Fixture::new().await;
    let requests = Arc::new(AtomicUsize::new(0));
    let seen = requests.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/api/v3", listener.local_addr().unwrap());
    let app=Router::new().route("/api/v3/images/generations",post(move |Json(body):Json<Value>| {
        seen.fetch_add(1,Ordering::SeqCst);
        async move {
            assert_eq!(body["background"],"transparent");
            assert_eq!(body["size"],"1280x720");
            assert_eq!(body["output_format"],"png");
            let original=body["image"][0].as_str().unwrap().strip_prefix("data:image/png;base64,").unwrap();
            Json(json!({"data":[{"b64_json":if body["prompt"]=="invalid"{"broken!"}else{original}}],"usage":{"generated_images":1}}))
        }
    }));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let host = &fixture.host;
    host.publishConfig(&armillaryHost::Caller::LocalOwner, "instances",0,json!({"id":"seed","revision":1,"driver":"Seed","endpoint":endpoint,"resourceGroup":"cloud","maxConcurrency":1,"parameters":{"contextMeter":"utf8Estimate"}})).await.unwrap();
    host.publishConfig(&armillaryHost::Caller::LocalOwner, "capabilities",0,json!({"id":"image.generate","revision":1,"version":"1.0.0","streaming":false,"sideEffect":"none","inputSchema":{"type":"object"},"outputSchema":{"type":"object"},"parametersSchema":{"type":"object"}})).await.unwrap();
    let model = "dola-seedream-5-5-261028";
    host.publishConfig(&armillaryHost::Caller::LocalOwner, "capabilityBindings",0,json!({"id":"image","revision":1,"instance":{"id":"seed","revision":1},"driver":"Seed-Images","capability":{"id":"image.generate","revision":1},"model":model,"timeoutSeconds":20,"maxOutputBytes":65536,"parameters":{}})).await.unwrap();
    let mut recipe = host.config("recipes", "agent", 1).await.unwrap();
    recipe["revision"] = json!(2);
    recipe["capabilityBindings"]["image"] = json!({"id":"image","revision":1});
    host.publishConfig(&armillaryHost::Caller::LocalOwner, "recipes", 1, recipe).await.unwrap();
    let session = fixture.running(&fixture.sessionAt(2).await).await;
    let png = include_bytes!("../fixtures/seedImage.png");
    let reference = host
        .importSessionAttachment(
            &armillaryHost::Caller::LocalOwner,
            &session.sessionId,
            png.to_vec(),
        )
        .await
        .unwrap();
    let edit = CapabilityCall {
        binding: "image".into(),
        input: json!({"prompt":"edit","references":[reference.id],"size":"1280x720","background":"transparent"}),
    };
    let foreign_session = fixture.sessionAt(2).await;
    let foreign = host
        .importSessionAttachment(
            &armillaryHost::Caller::LocalOwner,
            &foreign_session.sessionId,
            png.to_vec(),
        )
        .await
        .unwrap();
    for changes in [
        json!({"references":[foreign.id]}),
        json!({"references":(0..11).map(|n|format!("ref-{n}")).collect::<Vec<_>>()}),
        json!({"format":"jpeg"}),
    ] {
        let mut invalid = edit.clone();
        invalid
            .input
            .as_object_mut()
            .unwrap()
            .extend(changes.as_object().unwrap().clone());
        assert!(
            host.capabilities
                .call(&session, "bad-reference", &invalid)
                .await
                .is_err()
        );
    }
    assert_eq!(requests.load(Ordering::SeqCst), 0);
    let inst = json!({"id":"seed","revision":1});
    let quota = json!({"kind":"quotas","value":{"id":"image-cost","revision":1,"enabled":true,"scope":{"kind":"consumer","consumer":"deferent.capability"},"limits":[{"id":"usd","metric":"cost","unit":"currency","currency":"USD","limit":"0.030","periodSeconds":86400,"periodAnchorUnixMs":0,"timeZone":"UTC"}]}});
    let publish = |id: &'static str, value: Value| async move {
        host.store
            .publishGatewayConfiguration(
                &serde_json::from_value(
                    json!({"operationId":id,"expectedRevision":0,"configuration":value}),
                )
                .unwrap(),
            )
            .await
            .unwrap();
    };
    publish("quota", quota.clone()).await;
    for (metric, rate) in [
        ("imageOutputSmall", "0.020"),
        ("imageOutputMedium", "0.035"),
        ("imageOutputLarge", "0.079"),
        ("imageInput", "0.008"),
    ] {
        if metric == "imageInput" {
            assert!(
                host.capabilities
                    .call(&session, "unpriced", &edit)
                    .await
                    .is_err()
            );
            assert_eq!(requests.load(Ordering::SeqCst), 0);
        }
        publish(metric,json!({"kind":"prices","value":{"id":metric,"revision":1,"instance":inst,"model":model,"metric":metric,"unit":"image","currency":"USD","pricePerUnit":rate,"effectiveFromUnixMs":0}})).await;
    }
    let result = host
        .capabilities
        .call(&session, "paid", &edit)
        .await
        .unwrap();
    let replay = host
        .capabilities
        .call(&session, "paid", &edit)
        .await
        .unwrap();
    assert_eq!(result.artifacts, replay.artifacts);
    let artifact = &result.artifacts.as_ref().unwrap()[0];
    assert_eq!(artifact.owner.id, session.sessionId);
    assert_eq!(artifact.sha256, reference.sha256);
    assert_ne!(artifact.id, reference.id);
    assert_eq!(result.usage["images"]["imageOutputSmall"], 1);
    assert_eq!(result.usage["images"]["imageInput"], 1);
    assert!(
        host.capabilities
            .call(&session, "over-budget", &edit)
            .await
            .is_err()
    );
    assert_eq!(requests.load(Ordering::SeqCst), 1);
    let owner = GatewayCallOwner::Run(GatewayRunOwner {
        kind: "run".into(),
        sessionId: session.sessionId.clone(),
        runId: session.runId.clone(),
        agentExecutionId: None,
    });
    let id = armillaryCore::gateway::ledger::capabilityCallId(&owner, "paid");
    let attempt = host.store.gatewayAttempt(&format!("{id}:1")).await.unwrap();
    assert_eq!(attempt.costs.unwrap()[0].amount.as_deref(), Some("0.028"));
    let mut raised = quota;
    raised["value"]["limits"][0]["limit"] = json!("1");
    raised["value"]["revision"] = json!(2);
    host.store
        .publishGatewayConfiguration(
            &serde_json::from_value(
                json!({"operationId":"raise-quota","configuration":raised,"expectedRevision":1}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let mut invalid = edit.clone();
    invalid.input["prompt"] = json!("invalid");
    assert_eq!(
        host.capabilities
            .call(&session, "bad-output", &invalid)
            .await
            .unwrap_err()
            .code,
        "capability.output"
    );
    assert_eq!(requests.load(Ordering::SeqCst), 2);
    server.abort();
    host.stop().await;
}
