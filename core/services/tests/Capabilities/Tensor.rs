use super::*;
use ArmillaryServerCore::Caller::LocalOwner;
use axum::{body::Bytes, http::HeaderMap, routing::get};
use std::sync::atomic::{AtomicUsize, Ordering};

async fn Infer(
    State(Count): State<Arc<AtomicUsize>>,
    Headers: HeaderMap,
    Body: Bytes,
) -> impl IntoResponse {
    Count.fetch_add(1, Ordering::Relaxed);
    let Split: usize = Headers["Inference-Header-Content-Length"]
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    let Header: Value = serde_json::from_slice(&Body[..Split]).unwrap();
    assert_eq!(
        Header,
        json!({"inputs":[{"name":"data_0","datatype":"FP32","shape":[3,224,224],"parameters":{"binary_data_size":602112}}],"outputs":[{"name":"fc6_1","parameters":{"binary_data":true}}]})
    );
    assert_eq!(Body.len(), Split + 602112);
    (
        [("Inference-Header-Content-Length", "151")],
        &include_bytes!("../../../../fixtures/triton/densenet.bin")[..],
    )
}

#[tokio::test]
async fn TensorTrialChecksBeforeDispatchAndChargesOneRequest() {
    let Fixture = Fixture::New().await;
    let Host = &Fixture.Host;
    let Session = Fixture.Session().await.SessionId;
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Base = format!("http://{}", Listener.local_addr().unwrap());
    let Count = Arc::new(AtomicUsize::new(0));
    let Router = Router::new()
        .route("/v2/health/ready", get(|| async { StatusCode::OK }))
        .route(
            "/v2/repository/index",
            post(|| async { Json(json!([{"name":"densenet_onnx","state":"READY"}])) }),
        )
        .route(
            "/v2/models/densenet_onnx",
            get(|| async { include_str!("../../../../fixtures/triton/metadata.json") }),
        )
        .route("/v2/models/densenet_onnx/infer", post(Infer))
        .with_state(Count.clone());
    let Server = tokio::spawn(async move { axum::serve(Listener, Router).await.unwrap() });
    Host.PublishConfig(&LocalOwner,"Instances",0,json!({"Id":"vision","Revision":1,"Driver":"Triton","Endpoint":Base,"ResourceGroup":"gpu","MaxConcurrency":1,"Parameters":{}})).await.unwrap();
    Host.PublishConfig(&LocalOwner,"Capabilities",0,json!({"Id":"Tensor.Infer","Revision":1,"Version":"1.0.0","Streaming":false,"SideEffect":"None","InputSchema":{"type":"object"},"ParametersSchema":{"type":"object"},"OutputSchema":{"type":"object"}})).await.unwrap();
    for (Kind, Value) in [
        (
            "InstancePolicies",
            json!({"Id":"vision","Revision":1,"Instance":{"Id":"vision"},"Enabled":true,"Probe":{"Enabled":true,"IntervalSeconds":60}}),
        ),
        (
            "Prices",
            json!({"Id":"per-inference","Revision":1,"Instance":{"Id":"vision"},"Metric":"Request","Unit":"Request","Currency":"USD","PricePerUnit":"0.02","EffectiveFromUnixMs":0,"Precision":6}),
        ),
    ] {
        Host.Store.PublishGatewayConfiguration(&serde_json::from_value(json!({"OperationId":Kind,"ExpectedRevision":0,"Configuration":{"Kind":Kind,"Value":Value}})).unwrap()).await.unwrap();
    }
    let Probe = Host.Probe("vision", 1).await.unwrap();
    let Contract = &Probe["ModelDetails"]["densenet_onnx"]["Tensor"];
    assert_eq!(Contract["Inputs"][0]["Shape"], json!([3, 224, 224]));
    Host.PublishConfig(&LocalOwner,"CapabilityBindings",0,json!({"Id":"classifier","Revision":1,"Instance":{"Id":"vision"},"Capability":{"Id":"Tensor.Infer"},"Model":"densenet_onnx","TimeoutSeconds":15,"MaxOutputBytes":1048576,"Parameters":{"Contract":Contract}})).await.unwrap();
    let Request = |Artifact: &str| -> CapabilityTrialRequest {
        serde_json::from_value(json!({"Binding":{"Id":"classifier","Revision":1},"OperationId":Id(),"Input":{"Inputs":[{"Name":"data_0","Datatype":"FP32","Shape":[3,224,224],"ArtifactId":Artifact}],"Outputs":["fc6_1"]}})).unwrap()
    };
    let Bad = Host
        .ImportTensor(&LocalOwner, &Session, &[0])
        .await
        .unwrap();
    let Error = Host
        .TrialCapability(&LocalOwner, &Session, Request(&Bad.Id))
        .await
        .unwrap_err();
    assert_eq!(Error.Code, "Tensor.ByteCount", "{Error:?}");
    assert!(format!("{Error:?}").contains("data_0"));
    assert_eq!(Count.load(Ordering::Relaxed), 0);
    let Good = Host
        .ImportTensor(&LocalOwner, &Session, &vec![0; 602112])
        .await
        .unwrap();
    let Other = Fixture.Session().await.SessionId;
    assert!(
        Host.TrialCapability(&LocalOwner, &Other, Request(&Good.Id))
            .await
            .is_err()
    );
    assert_eq!(Count.load(Ordering::Relaxed), 0);
    let Trial: CapabilityTrialRequest = Request(&Good.Id);
    let Output = Host
        .TrialCapability(&LocalOwner, &Session, Trial.clone())
        .await
        .unwrap();
    assert_eq!(Count.load(Ordering::Relaxed), 1);
    let Replay = Host
        .TrialCapability(&LocalOwner, &Session, Trial)
        .await
        .unwrap();
    assert_eq!(Output, Replay);
    assert_eq!(Count.load(Ordering::Relaxed), 1);
    let Tensors: TensorOutput = serde_json::from_value(Output.Data.clone()).unwrap();
    assert_eq!(Tensors.Outputs[0].Shape, vec![1000]);
    assert_eq!(Output.Artifacts[0].Id, Tensors.Outputs[0].ArtifactId);
    assert_eq!(
        Host.Artifact(&LocalOwner, &Session, &Tensors.Outputs[0].ArtifactId)
            .await
            .unwrap()
            .1
            .len(),
        4000
    );
    let Ledger=Host.Store.GatewayUsage(&serde_json::from_value(json!({"FromUnixMs":0,"UntilUnixMs":9007199254740991_u64,"Limit":100,"Consumer":"Host.Capability"})).unwrap()).await.unwrap();
    assert_eq!(Ledger.Items.len(), 1);
    assert!(
        matches!(&Ledger.Items[0].Call.Owner,GatewayCallOwner::Host(Owner) if Owner.SessionId.as_ref()==Some(&Session))
    );
    let Attempt = Ledger
        .Items
        .iter()
        .find(|I| I.Attempt.State == GatewayAttemptState::Settled)
        .unwrap()
        .Attempt
        .clone();
    let Quantities = Attempt.Usage.unwrap().Quantities;
    assert_eq!(Quantities.len(), 1);
    assert_eq!(Quantities[0].Metric, "Request");
    assert_eq!(Quantities[0].Quantity.as_deref(), Some("1"));
    assert_eq!(Attempt.Costs.unwrap()[0].Amount.as_deref(), Some("0.02"));
    Server.abort();
}
