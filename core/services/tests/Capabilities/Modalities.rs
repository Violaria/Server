use super::*;
use ArmillaryServerCore::Caller::LocalOwner;
use base64::{Engine, engine::general_purpose::STANDARD};
use std::sync::atomic::{AtomicUsize, Ordering};

/// A chat server that answers each decision question from its prompt: the
/// refund question with Yes, the team question with B, anything else in words.
async fn Decide(
    State(Count): State<Arc<AtomicUsize>>,
    Json(Body): Json<Value>,
) -> impl IntoResponse {
    Count.fetch_add(1, Ordering::Relaxed);
    assert_eq!(Body["max_tokens"], 1);
    assert_eq!(Body["logprobs"], true);
    let Prompt = Body["messages"][1]["content"][0]["text"].as_str().unwrap();
    assert!(Prompt.starts_with("State:\n<<<\nI was charged twice"));
    let Top: Vec<(&str, f64)> = if Prompt.contains("ask for a refund") {
        assert_eq!(Body["structured_outputs"]["choice"], json!(["Yes", "No"]));
        vec![("Yes", 0.9), ("No", 0.1)]
    } else if Prompt.contains("Which team") {
        assert!(Prompt.contains("A. Shipping\nB. Billing: Charges and refunds\n"));
        vec![("B", 0.75), ("A", 0.25)]
    } else {
        vec![("I", 0.95), ("0", 0.05)]
    };
    Json(json!({
        "model":"decider",
        "choices":[{"message":{"role":"assistant","content":Top[0].0},"finish_reason":"length","logprobs":{"content":[{
            "token":Top[0].0,"logprob":Top[0].1.ln(),
            "top_logprobs":Top.iter().map(|(Token,P)|json!({"token":Token,"logprob":P.ln()})).collect::<Vec<_>>()
        }]}}],
        "usage":{"prompt_tokens":100,"completion_tokens":1}
    }))
}

async fn Serve(Router: Router) -> (String, tokio::task::JoinHandle<()>) {
    let Listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let Base = format!("http://{}", Listener.local_addr().unwrap());
    (
        Base,
        tokio::spawn(async move { axum::serve(Listener, Router).await.unwrap() }),
    )
}

async fn Publish(Host: &Host, Kind: &str, Value: Value) {
    Host.PublishConfig(&LocalOwner, Kind, 0, Value)
        .await
        .unwrap();
}

async fn Gateway(Host: &Host, Kind: &str, Value: Value) {
    Host.Store.PublishGatewayConfiguration(&serde_json::from_value(json!({"OperationId":Kind.to_owned()+&Value["Id"].as_str().unwrap(),"ExpectedRevision":0,"Configuration":{"Kind":Kind,"Value":Value}})).unwrap()).await.unwrap();
}

fn Trial(Binding: &str, Input: Value) -> CapabilityTrialRequest {
    serde_json::from_value(
        json!({"Binding":{"Id":Binding,"Revision":1},"OperationId":Id(),"Input":Input}),
    )
    .unwrap()
}

async fn Settled(Host: &Host, Session: &str) -> Vec<GatewayUsageQuantity> {
    let Ledger=Host.Store.GatewayUsage(&serde_json::from_value(json!({"FromUnixMs":0,"UntilUnixMs":9007199254740991_u64,"Limit":100,"Consumer":"Host.Capability"})).unwrap()).await.unwrap();
    Ledger
        .Items
        .iter()
        .filter(|Item| matches!(&Item.Call.Owner, GatewayCallOwner::Host(Owner) if Owner.SessionId.as_deref() == Some(Session)))
        .find(|Item| Item.Attempt.State == GatewayAttemptState::Settled)
        .unwrap()
        .Attempt
        .Usage
        .clone()
        .unwrap()
        .Quantities
}

fn Quantity<'a>(Quantities: &'a [GatewayUsageQuantity], Metric: &str) -> Option<&'a str> {
    Quantities
        .iter()
        .find(|Quantity| Quantity.Metric == Metric)
        .and_then(|Quantity| Quantity.Quantity.as_deref())
}

/// The only candidate refused the input before any provider request.
fn InputRefused(Error: &ArmillaryServerCore::Fault) {
    assert_eq!(Error.Code, "Gateway.CandidateRejected", "{Error:?}");
    assert_eq!(Error.Params["Cause"], "Capability.Input", "{Error:?}");
}

#[tokio::test]
async fn DecisionsAnswerEachQuestionAndRefuseWithoutFailingTheOthers() {
    let Fixture = Fixture::New().await;
    let Host = &Fixture.Host;
    let Session = Fixture.Session().await.SessionId;
    let Count = Arc::new(AtomicUsize::new(0));
    let (Base, Server) = Serve(
        Router::new()
            .route("/v1/chat/completions", post(Decide))
            .route(
                "/v1/models",
                axum::routing::get(|| async { Json(json!({"data":[{"id":"decider"}]})) }),
            )
            .with_state(Count.clone()),
    )
    .await;
    Publish(Host,"Instances",json!({"Id":"local","Revision":1,"Driver":"vLLM","Endpoint":Base,"ResourceGroup":"gpu","MaxConcurrency":1,"Parameters":{"ContextMeter":"Utf8Estimate"}})).await;
    Publish(Host,"Instances",json!({"Id":"cloud","Revision":1,"Driver":"DeepSeek","Endpoint":Base,"ResourceGroup":"gpu","MaxConcurrency":1,"Parameters":{"ContextMeter":"Utf8Estimate"}})).await;
    Publish(Host,"Capabilities",json!({"Id":"Text.Decide","Revision":1,"Version":"1.0.0","Streaming":false,"SideEffect":"None","InputSchema":{"type":"object"},"ParametersSchema":{"type":"object"},"OutputSchema":{"type":"object"}})).await;
    for Instance in ["local", "cloud"] {
        Gateway(Host,"InstancePolicies",json!({"Id":Instance,"Revision":1,"Instance":{"Id":Instance},"Enabled":true,"Probe":{"Enabled":false,"IntervalSeconds":60}})).await;
        Publish(Host,"CapabilityBindings",json!({"Id":Instance,"Revision":1,"Instance":{"Id":Instance},"Capability":{"Id":"Text.Decide"},"Model":"decider","TimeoutSeconds":15,"MaxOutputBytes":1048576,"Parameters":{}})).await;
    }
    Gateway(Host,"Prices",json!({"Id":"per-question","Revision":1,"Instance":{"Id":"local"},"Metric":"Decisions","Unit":"Question","Currency":"USD","PricePerUnit":"0.001","EffectiveFromUnixMs":0,"Precision":6})).await;
    let Input = json!({"State":"I was charged twice for one order.","Questions":[
        {"Name":"Refund","Kind":"Binary","Question":"Does the customer ask for a refund?"},
        {"Name":"Team","Kind":"Choice","Question":"Which team handles it?","Options":[{"Name":"Shipping"},{"Name":"Billing","Description":"Charges and refunds"}]},
        {"Name":"Mood","Kind":"Score","Question":"How calm is the writer?","Options":[{"Name":"Angry"},{"Name":"Calm"}]}
    ]});
    let Box = json!({"State":"I was charged twice","Images":["missing"],"Questions":[{"Name":"Face","Kind":"Box","Question":"The face"}]});
    let Error = Host
        .TrialCapability(&LocalOwner, &Session, Trial("cloud", Box))
        .await
        .unwrap_err();
    InputRefused(&Error);
    assert_eq!(Count.load(Ordering::Relaxed), 0);
    let Output = Host
        .TrialCapability(&LocalOwner, &Session, Trial("local", Input))
        .await
        .unwrap();
    assert_eq!(Count.load(Ordering::Relaxed), 3);
    let Answers: DecisionOutput = serde_json::from_value(Output.Data).unwrap();
    let [Refund, Team, Mood] = &Answers.Answers[..] else {
        panic!("{Answers:?}")
    };
    assert_eq!(Refund.Outcome, DecisionOutcome::Answered);
    assert!((Refund.Probability.unwrap() - 0.9).abs() < 1e-9);
    assert_eq!(Team.Choice.as_deref(), Some("Billing"));
    let Shares = Team.Probabilities.as_ref().unwrap();
    assert_eq!(
        (Shares[0].Name.as_str(), Shares[1].Name.as_str()),
        ("Shipping", "Billing")
    );
    assert!((Shares[1].Probability - 0.75).abs() < 1e-9);
    assert_eq!(Mood.Outcome, DecisionOutcome::Refused);
    let Quantities = Settled(Host, &Session).await;
    assert_eq!(Quantity(&Quantities, "Decisions"), Some("3"));
    assert_eq!(Quantity(&Quantities, "Input"), Some("300"));
    Server.abort();
}

/// An MPEG-1 Layer III stream of `frames` frames at 44.1 kHz, stereo.
fn Mpeg(Frames: usize) -> Vec<u8> {
    let mut Bytes = Vec::new();
    for _ in 0..Frames {
        Bytes.extend_from_slice(&[0xFF, 0xFB, 0x90, 0x44]);
        Bytes.resize(Bytes.len() + 413, 0);
    }
    Bytes
}

async fn Compose(
    State(Count): State<Arc<AtomicUsize>>,
    Json(Body): Json<Value>,
) -> impl IntoResponse {
    Count.fetch_add(1, Ordering::Relaxed);
    let Text = Body["contents"][0]["parts"][0]["text"].as_str().unwrap();
    assert_eq!(
        Text,
        "Starry piano\nDuration: about 30 seconds.\nInstrumental only, without vocals."
    );
    Json(json!({"candidates":[{"content":{"role":"model","parts":[
        {"text":"<instrumental>"},
        {"inlineData":{"mimeType":"audio/mpeg","data":STANDARD.encode(Mpeg(1149))}}
    ]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":24,"candidatesTokenCount":312,"totalTokenCount":336}}))
}

#[tokio::test]
async fn MusicBecomesASessionArtifactPricedPerRequest() {
    let Fixture = Fixture::New().await;
    let Host = &Fixture.Host;
    let Session = Fixture.Session().await.SessionId;
    let Count = Arc::new(AtomicUsize::new(0));
    let (Base, Server) = Serve(
        Router::new()
            .route("/v1beta/models/{model}", post(Compose))
            .with_state(Count.clone()),
    )
    .await;
    Publish(Host,"Instances",json!({"Id":"gemini","Revision":1,"Driver":"Gemini","Endpoint":Base+"/v1beta","ResourceGroup":"gpu","MaxConcurrency":1,"Parameters":{"ContextMeter":"Utf8Estimate"}})).await;
    Publish(Host,"Capabilities",json!({"Id":"Audio.Generate","Revision":1,"Version":"1.0.0","Streaming":false,"SideEffect":"None","InputSchema":{"type":"object"},"ParametersSchema":{"type":"object"},"OutputSchema":{"type":"object"}})).await;
    Gateway(Host,"InstancePolicies",json!({"Id":"gemini","Revision":1,"Instance":{"Id":"gemini"},"Enabled":true,"Probe":{"Enabled":false,"IntervalSeconds":60}})).await;
    Publish(Host,"CapabilityBindings",json!({"Id":"music","Revision":1,"Instance":{"Id":"gemini"},"Capability":{"Id":"Audio.Generate"},"Model":"lyria-3-clip-preview","TimeoutSeconds":30,"MaxOutputBytes":16777216,"Parameters":{}})).await;
    Gateway(Host,"Prices",json!({"Id":"per-song","Revision":1,"Instance":{"Id":"gemini"},"Metric":"Request","Unit":"Request","Currency":"USD","PricePerUnit":"0.04","EffectiveFromUnixMs":0,"Precision":6})).await;
    let Error = Host
        .TrialCapability(
            &LocalOwner,
            &Session,
            Trial(
                "music",
                json!({"Prompt":"x","Instrumental":true,"Lyrics":"y"}),
            ),
        )
        .await
        .unwrap_err();
    InputRefused(&Error);
    let Output = Host
        .TrialCapability(
            &LocalOwner,
            &Session,
            Trial(
                "music",
                json!({"Prompt":"Starry piano","Instrumental":true,"DurationSeconds":30}),
            ),
        )
        .await
        .unwrap();
    assert_eq!(Count.load(Ordering::Relaxed), 1);
    let Piece: AudioGenerationOutput = serde_json::from_value(Output.Data).unwrap();
    assert_eq!((Piece.SampleRate, Piece.Channels), (44100, 2));
    assert!((Piece.DurationSeconds - 1149.0 * 1152.0 / 44100.0).abs() < 0.01);
    assert_eq!(Piece.Text.as_deref(), Some("<instrumental>"));
    let Artifact = &Output.Artifacts[0];
    assert_eq!(
        (Artifact.Id.as_str(), Artifact.MediaType.as_str()),
        (Piece.AudioArtifactId.as_str(), "audio/mpeg")
    );
    let Quantities = Settled(Host, &Session).await;
    assert_eq!(Quantity(&Quantities, "Request"), Some("1"));
    assert_eq!(Quantity(&Quantities, "AudioSeconds"), Some("31"));
    Server.abort();
}
